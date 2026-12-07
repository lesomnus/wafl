package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// statsFresh is how old, in milliseconds, the counters of an open observer
// may be before scale-down waits for newer ones. It is also the hold after a
// replica starts leading and the minimum age of an observer the leader closes.
const statsFresh = 5000

// forgotten is how many successful scrapes in a row must miss an observer
// before the leader closes it.
const forgotten = 3

// One observer in GET /stats of a proxy. 64-bit counters are JSON strings.
type gateSample struct {
	ID      string `json:"id"`
	Active  uint32 `json:"active"`
	Started uint64 `json:"started,string"`
	BusyMs  uint64 `json:"busyMs,string"`
	Closed  bool   `json:"closed"`
}
type proxyStats struct {
	Session   string       `json:"session"`
	Observers []gateSample `json:"observers"`
	Apps      []struct {
		App struct {
			ID string `json:"id"`
		} `json:"app"`
		Waiting uint32 `json:"waiting"`
	} `json:"apps"`
}

// One proxy Pod, by UID. series holds the last sample of each gate of the
// current session; a new session is a new process whose counters restart.
type proxyTarget struct {
	name, err       string
	success, failed int64 // last successful scrape; first failure since then
	streak          int   // successful scrapes in a row
	session         string
	series          map[string]gateSample // by observer ID
	waiting         map[string]uint32     // cold-start requests by base64 App ID
	missing         map[string]int        // successful scrapes in a row without an open observer
}

// Counters of one observer accumulated over its series. Only increases within
// a series are added, so a proxy restart neither subtracts nor spikes. floor
// is the highest value handed to scaling, which never sees a counter go back.
type gateTotal struct {
	busy, started, floor uint64
}

// scraper is the leader's in-memory view of proxy counters. Only lifecycle
// transitions of an observer reach the API; its load never does.
type scraper struct {
	mu      sync.Mutex
	client  *http.Client
	targets map[types.UID]*proxyTarget
	totals  map[string]*gateTotal // by observer ID
	logged  int64
}

func controlPort(p *core.Pod) int32 {
	for _, c := range p.Spec.Containers {
		for _, port := range c.Ports {
			if port.Name == "control" {
				return port.ContainerPort
			}
		}
	}
	return 8085
}
func podReady(p *core.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == core.PodReady {
			return c.Status == core.ConditionTrue
		}
	}
	return false
}

func (c *Controller) pull(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		c.scrape(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// scrape reads every proxy Pod that may hold an open gate: those owning an
// observer that is not final, ready or not, because a terminating proxy still
// serves its streams, and every ready proxy, which may register one at any
// moment. Requests run concurrently and are bounded by a short timeout, so a
// pass takes about a second at most and never involves the reconcile worker.
func (c *Controller) scrape(ctx context.Context) {
	records, e := c.cache.traffic(labels.Set{Kind: "traffic"})
	if e != nil {
		slog.Error("proxy statistics", "error", e)
		return
	}
	pods, e := c.cache.system.Pods(c.Namespace).List(proxies)
	if e != nil {
		slog.Error("proxy statistics", "error", e)
		return
	}
	type result struct {
		uid           types.UID
		name, address string
		owner         bool // of an observer that is not final
		stats         *proxyStats
		err           error
		at            int64
	}
	byUID := map[types.UID]*core.Pod{}
	results := []*result{}
	for _, p := range pods {
		byUID[p.UID] = p
		if podReady(p) {
			results = append(results, &result{uid: p.UID})
		}
	}
	for _, r := range records {
		uid := types.UID(r.value.ProxyPodUid)
		if uid == "" || final(r.value) {
			continue
		}
		if i := slices.IndexFunc(results, func(t *result) bool { return t.uid == uid }); i >= 0 {
			results[i].owner = true
		} else {
			results = append(results, &result{uid: uid, name: r.value.ProxyPod, owner: true})
		}
	}
	client := c.stats.client
	if client == nil {
		client = &http.Client{Timeout: 900 * time.Millisecond}
	}
	var wg sync.WaitGroup
	for _, r := range results {
		p := byUID[r.uid]
		if p == nil {
			r.err = fmt.Errorf("proxy Pod %s is not in the cache", r.name)
			continue
		}
		r.name = p.Name
		if p.Status.PodIP == "" {
			r.err = fmt.Errorf("proxy Pod %s has no IP", r.name)
			continue
		}
		r.address = net.JoinHostPort(p.Status.PodIP, strconv.Itoa(int(controlPort(p))))
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.stats, r.err = fetchStats(ctx, client, r.address)
			r.at = time.Now().UnixMilli()
		}()
	}
	wg.Wait()
	now := time.Now().UnixMilli()
	type closure struct {
		id    []byte
		owner string
	}
	closures := []closure{}
	s := &c.stats
	s.mu.Lock()
	if s.targets == nil {
		s.targets, s.totals = map[types.UID]*proxyTarget{}, map[string]*gateTotal{}
	}
	targets := map[types.UID]*proxyTarget{}
	for _, r := range results {
		t := s.targets[r.uid]
		if t == nil {
			t = &proxyTarget{}
		}
		targets[r.uid], t.name = t, r.name
		if r.err != nil {
			t.err, t.streak = r.err.Error(), 0
			if t.failed == 0 {
				t.failed = now
			}
			continue
		}
		next := s.apply(t, r.stats, r.at)
		missing := map[string]int{}
		for _, record := range records {
			v := record.value
			if record.observer == nil || types.UID(v.ProxyPodUid) != r.uid || final(v) || v.Activation {
				continue
			}
			id := B64(v.Id)
			if _, present := next[id]; present || r.at-record.observer.GetCreationTimestamp().UnixMilli() <= statsFresh {
				continue
			}
			if missing[id] = t.missing[id] + 1; missing[id] >= forgotten {
				closures = append(closures, closure{v.Id, v.ProxyPodUid})
			}
		}
		t.missing = missing
	}
	s.targets = targets
	live := map[string]bool{}
	for _, r := range records {
		live[B64(r.value.Id)] = true
	}
	for id := range s.totals {
		if !live[id] {
			delete(s.totals, id)
		}
	}
	// Logged at most every 30s. An owner that keeps failing holds scale-down
	// of the Apps it observes for as long as it fails.
	holding, idle := []string{}, []string{}
	for _, r := range results {
		if t := targets[r.uid]; t.failed > 0 && now-t.failed >= statsFresh {
			if r.owner {
				holding = append(holding, t.name+": "+t.err)
			} else {
				idle = append(idle, t.name+": "+t.err)
			}
		}
	}
	report := len(holding)+len(idle) > 0 && now-s.logged >= 30000
	if report {
		s.logged = now
	}
	s.mu.Unlock()
	if report && len(holding) > 0 {
		slog.Error("proxy statistics unavailable; scale-down is held for the Apps their open observers serve", "targets", holding)
	}
	if report && len(idle) > 0 {
		slog.Warn("proxy statistics unavailable from ready proxies without open observers", "targets", idle)
	}
	// A proxy keeps every gate whose closure it has not seen acknowledged and
	// lists each registered one in /stats. An open observer missing from
	// several successful answers of its owner is therefore one the owning
	// process no longer has, for example after its container restarted while
	// the Pod object stayed. That is an answer from the proxy itself, not an
	// expired heartbeat: a failed or slow scrape never counts. The age bound
	// covers registration: the proxy lists a gate once Add has answered, and
	// it uses that answer only within its 2s RPC timeout; a later answer is
	// replaced by a Get, which would see the closure and close the gate.
	// Waiting observers never appear in /stats.
	for _, f := range closures {
		_, e := c.Traffic.update(ctx, f.id, func(r *trafficRecord) error {
			if v := r.value; !final(v) && !v.Activation && v.ProxyPodUid == f.owner {
				v.Closed, v.Active = true, 0
			}
			return nil
		})
		if e != nil && !apierrors.IsNotFound(e) {
			slog.Error("close observer forgotten by its proxy", "observer", UUID(f.id), "error", e)
		} else if e == nil {
			slog.Info("closed observer forgotten by its proxy", "observer", UUID(f.id))
		}
	}
}

func fetchStats(ctx context.Context, client *http.Client, address string) (*proxyStats, error) {
	request, e := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/stats", nil)
	if e != nil {
		return nil, e
	}
	response, e := client.Do(request)
	if e != nil {
		return nil, e
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /stats: %s", response.Status)
	}
	var stats proxyStats
	if e = json.NewDecoder(io.LimitReader(response.Body, 64<<20)).Decode(&stats); e != nil {
		return nil, e
	}
	if stats.Session == "" {
		return nil, fmt.Errorf("GET /stats: no session")
	}
	return &stats, nil
}

// apply records one successful scrape. Series are keyed by (Pod UID, session,
// observer ID) and increases are taken within a key only. The first scrape of
// a session is a baseline: its counters may span any time before it. A gate
// that appears in a later scrape of a known session started after the
// previous one, so its counters count from zero.
func (s *scraper) apply(t *proxyTarget, stats *proxyStats, at int64) map[string]gateSample {
	known := t.success > 0 && t.session == stats.Session
	if !known {
		t.series = nil
	}
	next := map[string]gateSample{}
	for _, g := range stats.Observers {
		next[g.ID] = g
		total := s.totals[g.ID]
		if total == nil {
			total = &gateTotal{}
			s.totals[g.ID] = total
		}
		prev, ok := t.series[g.ID]
		if ok || known {
			total.busy += g.BusyMs - min(prev.BusyMs, g.BusyMs)
			total.started += g.Started - min(prev.Started, g.Started)
		}
	}
	t.series, t.session, t.success, t.failed, t.err = next, stats.Session, at, 0, ""
	t.streak++
	t.waiting = map[string]uint32{}
	for _, a := range stats.Apps {
		t.waiting[a.App.ID] += a.Waiting
	}
	return next
}

// observations returns what scaling evaluates. An observer owned by a proxy
// Pod takes its counters from that proxy's statistics and is as fresh as the
// owner's last successful scrape, so an unreachable owner holds scale-down
// through the freshness rule. Busy time is carried forward from the scrape at
// the current concurrency, as the proxy integrates it, so the one-second
// scaling and scraping periods do not beat against each other. Observers
// without an owner, and records only an older controller wrote, keep the
// counters Report stored. Waiting observers are not in /stats; they take the
// owner's freshness and the cold-start requests it reports for their App, and
// no busy time.
func (s *scraper) observations(values []*wf.Traffic, now int64) []*wf.Traffic {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A proxy registers one waiting observer per App and reports the requests
	// queued behind it; an older proxy registers one per request and reports
	// how many it has open. Each open waiting observer keeps the stored 1, and
	// the first of an owner's for an App takes whatever the owner reports
	// beyond them, so one observer counts every queued request while one per
	// request is never multiplied. Without a scrape the stored 1 stays.
	queued := map[string]uint32{}
	for _, v := range values {
		if v.Activation && !v.Closed && v.ProxyPodUid != "" {
			queued[v.ProxyPodUid+"/"+B64(v.App.GetId())]++
		}
	}
	out := make([]*wf.Traffic, len(values))
	for i, v := range values {
		if out[i] = v; v.ProxyPodUid == "" {
			continue
		}
		o := clone(v)
		out[i] = o
		t := s.targets[types.UID(v.ProxyPodUid)]
		o.DateSeen = 0
		if t != nil {
			o.DateSeen = uint64(max(0, t.success))
		}
		if v.Activation {
			// Its stored busy time moves only on a lifecycle transition, by the
			// whole wait at once; as a rate that is a spike, not load. While
			// open, active already counts the waiting requests.
			o.BusyMs = 0
			key := v.ProxyPodUid + "/" + B64(v.App.GetId())
			if n, open := queued[key]; open && !v.Closed && n > 0 && t != nil && t.success > 0 {
				if reported := t.waiting[B64(v.App.GetId())]; reported > n {
					o.Active = max(o.Active, 1) + reported - n
				}
				queued[key] = 0
			}
			continue
		}
		id := B64(v.Id)
		total := s.totals[id]
		o.Started, o.BusyMs = 0, 0
		if total != nil {
			o.Started, o.BusyMs = total.started, total.busy
		}
		if t == nil || t.success == 0 {
			// Not scraped yet: the stored count is all there is.
			continue
		}
		o.Active = 0
		if g, ok := t.series[id]; ok {
			o.Active, o.Closed = g.Active, o.Closed || g.Closed
			o.BusyMs += uint64(g.Active) * uint64(min(max(0, now-t.success), statsFresh))
		}
		if total != nil {
			total.floor = max(total.floor, o.BusyMs)
			o.BusyMs = total.floor
		}
	}
	return out
}

// waiting is the number of cold-start requests that recently scraped proxies
// hold for an App.
func (s *scraper) waiting(app []byte, now int64) uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := uint32(0)
	for _, t := range s.targets {
		if t.success > 0 && now-t.success <= statsFresh {
			n += t.waiting[B64(app)]
		}
	}
	return n
}
