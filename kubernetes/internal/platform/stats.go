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

	"connectrpc.com/connect"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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
// An activation gate names no placement.
type gateSample struct {
	ID        string `json:"id"`
	Placement *struct {
		ID string `json:"id"`
	} `json:"placement"`
	App struct {
		ID string `json:"id"`
	} `json:"app"`
	Active  uint32 `json:"active"`
	Started uint64 `json:"started,string"`
	BusyMs  uint64 `json:"busyMs,string"`
	Closed  bool   `json:"closed"`
}

// statsListsAll is the /stats version from which a proxy lists every gate it
// has registered, activation gates included, until a while after its last
// stream ended. An older proxy lists placement gates only.
const statsListsAll = 2

type proxyStats struct {
	Version   int          `json:"version"`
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
	version         int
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

// Counters of one App over every proxy, for metrics. They only increase while
// this replica leads.
type appTotal struct {
	busy, started uint64
}

// scraper is the leader's in-memory view of proxy counters. Only lifecycle
// transitions of an observer reach the API; its load never does.
type scraper struct {
	mu      sync.Mutex
	client  *http.Client
	targets map[types.UID]*proxyTarget
	totals  map[string]*gateTotal // by observer ID
	apps    map[string]*appTotal  // by base64 App ID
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
		if uid == "" || r.final() {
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
		record *trafficRecord
		reason string
	}
	closures := []closure{}
	s := &c.stats
	s.mu.Lock()
	s.init()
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
			if types.UID(v.ProxyPodUid) != r.uid || record.final() {
				continue
			}
			id := B64(v.Id)
			if g, present := next[id]; present {
				if g.Closed && g.Active == 0 {
					closures = append(closures, closure{record, "closed by its proxy"})
				}
				continue
			}
			// An older proxy never lists activation gates.
			if v.Activation && r.stats.Version < statsListsAll || r.at-record.observer.GetCreationTimestamp().UnixMilli() <= statsFresh {
				continue
			}
			if missing[id] = t.missing[id] + 1; missing[id] >= forgotten {
				closures = append(closures, closure{record, "forgotten by its proxy"})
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
	// Per-App totals are exported counters, so they outlive the observers that
	// fed them and go only with their App.
	apps := map[string]bool{}
	for _, o := range c.cache.apps.GetStore().List() {
		if a, ok := o.(*unstructured.Unstructured); ok {
			apps[B64(ID(10, string(a.GetUID())))] = true
		}
	}
	for id := range s.apps {
		if !apps[id] {
			delete(s.apps, id)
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
	// A proxy keeps every gate it registered until a while after its last
	// stream ended, and lists each in /stats; an older proxy lists placement
	// gates until it has seen their closure acknowledged. An answer listing a
	// gate closed with no active stream is the proxy's own account that the
	// gate admits nothing and serves nothing: closure is irreversible there.
	// An open observer missing from several successful answers of its owner
	// is one the owning process no longer has, for example after its container
	// restarted while the Pod object stayed. Both are answers from the proxy
	// itself, not an expired heartbeat: a failed or slow scrape never counts.
	// The age bound covers registration: the proxy lists a gate once Add has
	// answered, and it uses that answer only within its 2s RPC timeout; a
	// later answer is replaced by a Get, which would see the closure and close
	// the gate. Closures are written by a few workers so that a proxy shutting
	// down many gates at once does not hold up the next scrape for long.
	work := make(chan closure)
	var writers sync.WaitGroup
	for range min(len(closures), 8) {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for f := range work {
				owner := f.record.value.ProxyPodUid
				_, e := c.Traffic.update(ctx, f.record.value.Id, f.record.observer, func(r *trafficRecord) {
					if r.value.ProxyPodUid == owner {
						closeRecord(r)
					}
				})
				if e != nil && connect.CodeOf(e) != connect.CodeNotFound {
					slog.Error("close observer", "observer", UUID(f.record.value.Id), "reason", f.reason, "error", e)
				} else if e == nil && f.reason != "closed by its proxy" {
					slog.Info("closed observer", "observer", UUID(f.record.value.Id), "reason", f.reason)
				}
			}
		}()
	}
	for _, f := range closures {
		work <- f
	}
	close(work)
	writers.Wait()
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
func (s *scraper) init() {
	if s.targets == nil {
		s.targets, s.totals, s.apps = map[types.UID]*proxyTarget{}, map[string]*gateTotal{}, map[string]*appTotal{}
	}
}
func (s *scraper) apply(t *proxyTarget, stats *proxyStats, at int64) map[string]gateSample {
	s.init()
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
			busy, started := g.BusyMs-min(prev.BusyMs, g.BusyMs), g.Started-min(prev.Started, g.Started)
			total.busy += busy
			total.started += started
			if g.Placement != nil {
				app := s.apps[g.App.ID]
				if app == nil {
					app = &appTotal{}
					s.apps[g.App.ID] = app
				}
				app.busy += busy
				app.started += started
			}
		}
	}
	t.series, t.session, t.version, t.success, t.failed, t.err = next, stats.Session, stats.Version, at, 0, ""
	t.streak++
	t.waiting = map[string]uint32{}
	for _, a := range stats.Apps {
		t.waiting[a.App.ID] += a.Waiting
	}
	return next
}

// gateLoad is what scaling evaluates of one observer: its load and how
// recent that is (seen, Unix ms). closed observers are no longer awaited.
type gateLoad struct {
	active          uint32
	started, busyMs uint64
	closed          bool
	seen            int64
}

// observations returns what scaling evaluates. An observer owned by a proxy
// Pod takes its counters from that proxy's statistics and is as fresh as the
// owner's last successful scrape, so an unreachable owner holds scale-down
// through the freshness rule. Busy time is carried forward from the scrape at
// the current concurrency, as the proxy integrates it, so the one-second
// scaling and scraping periods do not beat against each other. An open
// observer without an owner was registered by a controller released before
// owners were required: nothing reports it, so it is never fresh and holds
// scale-down until it is closed. An activation observer counts the cold-start
// requests its owner reports for its App, at least one, and no busy time.
func (s *scraper) observations(items []*trafficRecord, now int64) []gateLoad {
	s.mu.Lock()
	defer s.mu.Unlock()
	// The owner's latest answer may already list the gate closed; its closure
	// is being recorded.
	closed := func(r *trafficRecord) bool {
		if r.final() {
			return true
		}
		t := s.targets[types.UID(r.value.ProxyPodUid)]
		if t == nil || t.success == 0 {
			return false
		}
		g, ok := t.series[B64(r.value.Id)]
		return ok && g.Closed && g.Active == 0
	}
	// A proxy registers one activation observer per App and reports the
	// requests queued behind it; an older one registered one per request and
	// reports how many it has open. Each open activation observer counts one,
	// and the first of an owner's for an App takes whatever the owner reports
	// beyond them, so one observer counts every queued request while one per
	// request is never multiplied. Without a scrape each counts one.
	queued := map[string]uint32{}
	for _, r := range items {
		if v := r.value; v.Activation && v.ProxyPodUid != "" && !closed(r) {
			queued[v.ProxyPodUid+"/"+B64(v.App.GetId())]++
		}
	}
	out := make([]gateLoad, len(items))
	for i, r := range items {
		v, o := r.value, &out[i]
		o.closed = closed(r)
		if v.ProxyPodUid == "" {
			if v.Activation && !o.closed {
				o.active = 1
			}
			continue
		}
		t := s.targets[types.UID(v.ProxyPodUid)]
		if t != nil {
			o.seen = max(0, t.success)
		}
		if v.Activation {
			// Its busy time is the whole wait; as a rate that is a spike, not
			// load. While open, active already counts the waiting requests.
			if o.closed {
				continue
			}
			o.active = 1
			key := v.ProxyPodUid + "/" + B64(v.App.GetId())
			if n := queued[key]; n > 0 && t != nil && t.success > 0 {
				if reported := t.waiting[B64(v.App.GetId())]; reported > n {
					o.active += reported - n
				}
				queued[key] = 0
			}
			continue
		}
		id := B64(v.Id)
		total := s.totals[id]
		if total != nil {
			o.started, o.busyMs = total.started, total.busy
		}
		if t == nil || t.success == 0 {
			// Not scraped yet: never fresh, so scale-down waits.
			continue
		}
		if g, ok := t.series[id]; ok {
			o.active = g.Active
			o.busyMs += uint64(g.Active) * uint64(min(max(0, now-t.success), statsFresh))
		}
		if total != nil {
			total.floor = max(total.floor, o.busyMs)
			o.busyMs = total.floor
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
