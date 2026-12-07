package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// fakeProxy serves GET /stats from a settable answer, or fails.
type fakeProxy struct {
	mu        sync.Mutex
	session   string
	observers []gateSample
	waiting   map[string]uint32
	fail      bool
	hits      int
	server    *httptest.Server
	pod       *core.Pod
}

func newFakeProxy(t *testing.T, name string, uid types.UID, ready bool) *fakeProxy {
	f := &fakeProxy{session: "first"}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.hits++
		if f.fail || r.URL.Path != "/stats" {
			http.Error(w, "unavailable", 503)
			return
		}
		apps := []map[string]any{}
		for app, n := range f.waiting {
			apps = append(apps, map[string]any{"tenant": "demo", "app": map[string]any{"id": app}, "waiting": n})
		}
		observers := []map[string]any{}
		for _, g := range f.observers {
			observers = append(observers, map[string]any{"id": g.ID, "placement": map[string]any{"id": "x"}, "tenant": "demo", "app": map[string]any{"id": "x"}, "active": g.Active, "started": strconv.FormatUint(g.Started, 10), "busyMs": strconv.FormatUint(g.BusyMs, 10), "closed": g.Closed})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"session": f.session, "observers": observers, "apps": apps})
	}))
	t.Cleanup(f.server.Close)
	host, port, _ := net.SplitHostPort(f.server.Listener.Addr().String())
	n, _ := strconv.Atoi(port)
	condition := core.ConditionFalse
	if ready {
		condition = core.ConditionTrue
	}
	f.pod = &core.Pod{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: "wafl-system", UID: uid, Labels: map[string]string{"app.kubernetes.io/part-of": "wafl", "app.kubernetes.io/component": "proxy"}}, Spec: core.PodSpec{Containers: []core.Container{{Name: "proxy", Ports: []core.ContainerPort{{Name: "web", ContainerPort: 8080}, {Name: "control", ContainerPort: int32(n)}}}}}, Status: core.PodStatus{PodIP: host, Conditions: []core.PodCondition{{Type: core.PodReady, Status: condition}}}}
	return f
}
func (f *fakeProxy) set(session string, observers ...gateSample) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.session, f.observers = session, observers
}
func (f *fakeProxy) failing(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = fail
}
func (f *fakeProxy) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits
}

type pullHarness struct {
	c       *Controller
	kube    *fake.Clientset
	dynamic *dynamicfake.FakeDynamicClient
	app     *unstructured.Unstructured
}

// pullFixture is a leader with an autoscaled App at the given replicas and a
// persisted scale sample, so evaluations write only on a replica change.
func pullFixture(t *testing.T, replicas int32, scaling map[string]any, proxies ...*fakeProxy) *pullHarness {
	a, _ := fixture()
	a.Object["spec"].(map[string]any)["scaling"] = scaling
	old := time.Now().Add(-time.Hour).UnixMilli()
	d := &apps.Deployment{ObjectMeta: meta.ObjectMeta{Name: appName(a), Namespace: "demo", Annotations: map[string]string{Group + "/scale": fmt.Sprintf(`{"Date":%d,"Activity":%d,"Change":%d}`, old, old, old)}}, Spec: apps.DeploymentSpec{Replicas: Ptr(replicas)}}
	kube := fake.NewClientset(d)
	for _, p := range proxies {
		if e := kube.Tracker().Add(p.pod); e != nil {
			t.Fatal(e)
		}
	}
	dynamic := fakeDynamic()
	c := &Controller{Clients: &Clients{Kube: kube, Dynamic: dynamic}, Namespace: "wafl-system"}
	c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
	cached(t, c, true)
	eventually(t, "proxy Pods not cached", func() bool {
		pods, _ := c.cache.system.Pods(c.Namespace).List(labels.Everything())
		return len(pods) == len(proxies)
	})
	return &pullHarness{c: c, kube: kube, dynamic: dynamic, app: a}
}

// observe registers an observer of the App as Add stores it. A nil proxy
// registers it without an owner, as an older proxy does.
func (h *pullHarness) observe(t *testing.T, name string, proxy *fakeProxy, created time.Time, activation bool, status *wf.Traffic) []byte {
	t.Helper()
	uid := string(h.app.GetUID())
	v := &wf.Traffic{Id: ID(13, name), Session: "gateway", Tenant: &wf.Tenant{Id: ID(1, "demo")}, App: &wf.App{Id: ID(10, uid)}, Activation: activation}
	var owners []meta.OwnerReference
	if proxy != nil {
		owners = []meta.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: proxy.pod.Name, UID: proxy.pod.UID, BlockOwnerDeletion: Ptr(false)}}
	}
	var cm *core.ConfigMap
	if activation {
		cm = waitingRecord(h.c.Namespace, "demo", h.app.GetName(), uid, v, owners)
	} else {
		v.Placement = &wf.Placement{Id: ID(11, name)}
		cm = legacyRecord(h.c.Namespace, v, map[string]string{Managed: "true", Kind: "traffic", PodUID: "execution-" + name, AppUID: uid}, map[string]string{"namespace": "demo", "pod": "execution-" + name}, owners)
	}
	o := observerObject(cm, v)
	o.SetCreationTimestamp(meta.NewTime(created))
	if status != nil {
		_ = unstructured.SetNestedField(o.Object, observerStatus(status), "status")
	}
	ctx := context.Background()
	if _, e := h.kube.CoreV1().ConfigMaps(h.c.Namespace).Create(ctx, cm, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	if _, e := h.dynamic.Resource(Observers).Namespace(h.c.Namespace).Create(ctx, o, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	eventually(t, "observer not cached", func() bool {
		_, found, _ := h.c.cache.observers.GetStore().GetByKey(h.c.Namespace + "/" + trafficName(v.Id))
		return found
	})
	return v.Id
}
func (h *pullHarness) replicas(t *testing.T) int32 {
	t.Helper()
	d, e := h.kube.AppsV1().Deployments("demo").Get(context.Background(), appName(h.app), meta.GetOptions{})
	if e != nil {
		t.Fatal(e)
	}
	return *d.Spec.Replicas
}

// evaluate runs one scale pass as the periodic reconcile does.
func (h *pullHarness) evaluate(t *testing.T) int32 {
	t.Helper()
	d, e := h.kube.AppsV1().Deployments("demo").Get(context.Background(), appName(h.app), meta.GetOptions{})
	if e != nil {
		t.Fatal(e)
	}
	age(h.c)
	if e = h.c.scale(context.Background(), h.app, d); e != nil {
		t.Fatal(e)
	}
	return h.replicas(t)
}
func writes(fakes ...*ktesting.Fake) []ktesting.Action {
	out := []ktesting.Action{}
	for _, f := range fakes {
		for _, a := range f.Actions() {
			switch a.GetVerb() {
			case "get", "list", "watch":
			default:
				out = append(out, a)
			}
		}
	}
	return out
}

var proxyUID = types.UID("33333333-3333-4333-8333-333333333333")

// With an owned open observer, scraping, scaling and the proxy's Report make
// no API write while nothing changes.
func TestPulledCountersSteadyStateMakesNoWrites(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	h := pullFixture(t, 1, map[string]any{"min": int64(0), "max": int64(3), "target": int64(1), "idleMs": int64(60000)}, proxy)
	id := h.observe(t, "steady", proxy, time.Now().Add(-time.Minute), false, nil)
	// Report checks the execution Pod; a ready one is no transition.
	execution := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "execution-steady", Namespace: "demo", UID: "execution-steady", Annotations: map[string]string{Endpoint: "127.0.0.1:20000"}}, Status: core.PodStatus{Phase: core.PodRunning, Conditions: []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}}}
	if e := h.kube.Tracker().Add(execution); e != nil {
		t.Fatal(e)
	}
	h.kube.ClearActions()
	h.dynamic.ClearActions()
	for n := uint64(1); n <= 4; n++ {
		proxy.set("first", gateSample{ID: B64(id), Active: 1, Started: 1, BusyMs: 1000 * n})
		h.c.scrape(ctx)
		if _, e := h.c.Traffic.Report(ctx, report(id, n, 1, 1, 1000*n, false)); e != nil {
			t.Fatal(e)
		}
		if r := h.evaluate(t); r != 1 {
			t.Fatalf("one active stream at target 1 scaled to %d", r)
		}
	}
	if w := writes(&h.kube.Fake, &h.dynamic.Fake); len(w) != 0 {
		t.Fatalf("steady owned observer made API writes: %v", w)
	}
	got, e := h.c.Traffic.Get(ctx, connect.NewRequest(&wf.TrafficGetRequest{Ref: &wf.TrafficRef{Key: &wf.TrafficRef_Id{Id: id}}}))
	if e != nil || got.Msg.BusyMs != 0 || got.Msg.Closed {
		t.Fatal("stored counters of an owned observer", got, e)
	}
}

// Observers without an owner are evaluated from the counters Report stores.
func TestUnownedObserverScalesFromStoredCounters(t *testing.T) {
	ctx := context.Background()
	h := pullFixture(t, 1, map[string]any{"min": int64(1), "max": int64(3), "target": int64(1)})
	id := h.observe(t, "unowned", nil, time.Now(), false, nil)
	if _, e := h.c.Traffic.Report(ctx, report(id, 1, 3, 3, 100, false)); e != nil {
		t.Fatal(e)
	}
	o, _ := h.dynamic.Resource(Observers).Namespace(h.c.Namespace).Get(ctx, trafficName(id), meta.GetOptions{})
	if active, _, _ := unstructured.NestedInt64(o.Object, "status", "active"); active != 3 {
		t.Fatal("Report did not store the counters of an unowned observer", o.Object["status"])
	}
	eventually(t, "status not cached", func() bool {
		items, _ := h.c.cache.traffic(labels.Set{Kind: "traffic"})
		return len(items) == 1 && items[0].value.Active == 3
	})
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("three stored active streams scaled to %d", r)
	}
}

// An owner that cannot be scraped holds scale-down of the Apps it observes;
// scale-up proceeds on the counters other proxies answer.
func TestScrapeFailureHoldsScaleDownOnly(t *testing.T) {
	ctx := context.Background()
	healthy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	broken := newFakeProxy(t, "wafl-proxy-1", "44444444-4444-4444-8444-444444444444", true)
	h := pullFixture(t, 2, map[string]any{"min": int64(1), "max": int64(4), "target": int64(1), "downMs": int64(1)}, healthy, broken)
	idle := h.observe(t, "idle", healthy, time.Now().Add(-time.Minute), false, nil)
	held := h.observe(t, "held", broken, time.Now().Add(-time.Minute), false, nil)
	healthy.set("first", gateSample{ID: B64(idle)})
	broken.set("first", gateSample{ID: B64(held)})
	broken.failing(true)
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("scaled down to %d while an owner was never scraped", r)
	}
	// The broken proxy answered once, then fails for longer than the window.
	broken.failing(false)
	h.c.scrape(ctx)
	broken.failing(true)
	h.c.stats.mu.Lock()
	h.c.stats.targets[broken.pod.UID].success -= statsFresh + 1000
	h.c.stats.mu.Unlock()
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("scaled down to %d on stale counters", r)
	}
	healthy.set("first", gateSample{ID: B64(idle), Active: 4, Started: 4})
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 3 {
		t.Fatalf("scale-up waited for a failing proxy: %d", r)
	}
	healthy.set("first", gateSample{ID: B64(idle), Started: 4})
	broken.failing(false)
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("scale-down did not resume once every owner answered: %d", r)
	}
}

// A new leader has no scrape history; it scales up but not down at first.
func TestLeaderStartHoldsScaleDown(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	h := pullFixture(t, 2, map[string]any{"min": int64(1), "max": int64(4), "target": int64(1), "downMs": int64(1)}, proxy)
	id := h.observe(t, "gate", proxy, time.Now().Add(-time.Minute), false, nil)
	proxy.set("first", gateSample{ID: B64(id)})
	h.c.leading = time.Now().UnixMilli()
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("new leader scaled down to %d", r)
	}
	proxy.set("first", gateSample{ID: B64(id), Active: 3, Started: 3})
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 3 {
		t.Fatalf("new leader did not scale up: %d", r)
	}
	h.c.leading -= statsFresh
	proxy.set("first", gateSample{ID: B64(id), Started: 3})
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("scale-down still held after the window: %d", r)
	}
}

// Series are keyed by session: a restarted proxy's counters start over and
// neither subtract from nor jump the load. A gate that appears in a known
// session counts from zero; the first answer of a session is a baseline.
func TestSessionChangeNeitherSubtractsNorSpikes(t *testing.T) {
	s := &scraper{targets: map[types.UID]*proxyTarget{}, totals: map[string]*gateTotal{}}
	a, b := B64(ID(13, "a")), B64(ID(13, "b"))
	t0 := time.Now().UnixMilli()
	values := []*wf.Traffic{{Id: ID(13, "a"), ProxyPodUid: string(proxyUID)}, {Id: ID(13, "b"), ProxyPodUid: string(proxyUID)}}
	target := &proxyTarget{}
	s.targets[proxyUID] = target
	steps := []struct {
		session string
		gates   []gateSample
		bound   uint64 // largest acceptable busy increase over the previous step
	}{
		{"one", []gateSample{{ID: a, Active: 1, Started: 9, BusyMs: 900_000}}, 0},
		{"one", []gateSample{{ID: a, Active: 1, Started: 9, BusyMs: 901_000}}, 1000},
		// b appears with a full second of its own work after a was baselined.
		{"one", []gateSample{{ID: a, Active: 1, Started: 9, BusyMs: 902_000}, {ID: b, Active: 1, Started: 1, BusyMs: 800}}, 1800},
		// Restart: counters reset, and the new process has run for a while.
		{"two", []gateSample{{ID: a, Active: 2, Started: 50, BusyMs: 700_000}}, 0},
		{"two", []gateSample{{ID: a, Active: 2, Started: 51, BusyMs: 702_000}}, 2000},
	}
	last := uint64(0)
	for n, step := range steps {
		at := t0 + int64(n)*1000
		s.apply(target, &proxyStats{Session: step.session, Observers: step.gates}, at)
		sum := uint64(0)
		for _, o := range s.observations(values, at) {
			sum += o.BusyMs
		}
		if sum < last || sum-last > step.bound {
			t.Fatalf("step %d: busy %d after %d (bound %d)", n, sum, last, step.bound)
		}
		last = sum
	}
	// Between scrapes, busy time follows the reported concurrency.
	if o := s.observations(values[:1], t0+4500); o[0].BusyMs != 5000 {
		t.Fatalf("busy between scrapes: %d", o[0].BusyMs)
	}
	// An answer lower than that estimate never moves the value back.
	s.apply(target, &proxyStats{Session: "two", Observers: []gateSample{{ID: a, BusyMs: 702_100}}}, t0+5000)
	if o := s.observations(values[:1], t0+5000); o[0].BusyMs != 5000 || o[0].Active != 0 {
		t.Fatalf("busy moved back: %d", o[0].BusyMs)
	}
}

// The same counters stored by Report and pulled from the owner produce the
// same decisions: target, upMs, downMs and idleMs keep their meaning.
func TestPulledAndStoredCountersScaleAlike(t *testing.T) {
	spec := &wf.Scaling{Min: 0, Max: 4, Target: 2, UpMs: 2000, DownMs: 3000, IdleMs: 4000}
	s := &scraper{targets: map[types.UID]*proxyTarget{proxyUID: {}}, totals: map[string]*gateTotal{}}
	id := ID(13, "gate")
	t0 := time.Now().UnixMilli()
	stored, pulled := scaleState{Date: t0, Activity: t0, Change: t0}, scaleState{Date: t0, Activity: t0, Change: t0}
	storedReplicas, pulledReplicas := int32(0), int32(0)
	active := []uint32{0, 1, 3, 5, 5, 6, 6, 6, 2, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	busy, started := uint64(0), uint64(0)
	history := []int32{}
	for n, a := range active {
		now := t0 + int64(n+1)*1000
		busy += uint64(a) * 1000
		if a > 0 {
			started++
		}
		s.apply(s.targets[proxyUID], &proxyStats{Session: "one", Observers: []gateSample{{ID: B64(id), Active: a, Started: started, BusyMs: busy}}}, now)
		fromStore := []*wf.Traffic{{Id: id, Active: a, Started: started, BusyMs: busy, DateSeen: uint64(now)}}
		fromProxy := s.observations([]*wf.Traffic{{Id: id, ProxyPodUid: string(proxyUID)}}, now)
		var d1, d2 int32
		d1, stored = evaluate(spec, stored, fromStore, storedReplicas, now, false)
		d2, pulled = evaluate(spec, pulled, fromProxy, pulledReplicas, now, false)
		if d1 != d2 || stored != pulled {
			t.Fatalf("step %d: stored %d %+v, pulled %d %+v", n, d1, stored, d2, pulled)
		}
		storedReplicas, pulledReplicas = d1, d2
		history = append(history, d1)
	}
	if storedReplicas != 0 || peak(history) < 3 {
		t.Fatalf("sequence did not exercise scaling: %v", history)
	}
}
func peak(history []int32) int32 {
	top := int32(0)
	for _, r := range history {
		top = max(top, r)
	}
	return top
}

// An open observer its owner no longer lists is closed once it is old enough
// and three successful answers in a row miss it. Young observers, waiting
// observers and failed scrapes never close one.
func TestForgottenObserverIsClosed(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	h := pullFixture(t, 1, map[string]any{"min": int64(1), "max": int64(2), "target": int64(1)}, proxy)
	old := time.Now().Add(-time.Minute)
	forgottenID := h.observe(t, "forgotten", proxy, old, false, nil)
	listed := h.observe(t, "listed", proxy, old, false, nil)
	young := h.observe(t, "young", proxy, time.Now(), false, nil)
	waiting := h.observe(t, "waiting", proxy, old, true, nil)
	unowned := h.observe(t, "unowned", nil, old, false, nil)
	proxy.set("first", gateSample{ID: B64(listed), Active: 1, Started: 1})
	closed := func(id []byte) bool {
		r, e := h.c.Traffic.get(ctx, id)
		if e != nil {
			t.Fatal(e)
		}
		return final(r.value)
	}
	h.c.scrape(ctx)
	h.c.scrape(ctx)
	// Failed scrapes neither count nor reset.
	proxy.failing(true)
	for range 5 {
		h.c.scrape(ctx)
	}
	if closed(forgottenID) {
		t.Fatal("closed before three successful scrapes")
	}
	// A restarted proxy does not have it either.
	proxy.failing(false)
	proxy.set("second", gateSample{ID: B64(listed), Active: 1, Started: 1})
	h.c.scrape(ctx)
	if !closed(forgottenID) || !oldDrained(t, h.kube, "execution-forgotten") {
		t.Fatal("forgotten observer was not closed for every reader")
	}
	for name, id := range map[string][]byte{"listed": listed, "young": young, "waiting": waiting, "unowned": unowned} {
		if closed(id) {
			t.Fatalf("%s observer was closed", name)
		}
	}
	// Listing it again resets the count.
	proxy.set("second")
	h.c.scrape(ctx)
	h.c.scrape(ctx)
	proxy.set("second", gateSample{ID: B64(listed)})
	h.c.scrape(ctx)
	proxy.set("second")
	h.c.scrape(ctx)
	h.c.scrape(ctx)
	if closed(listed) {
		t.Fatal("absences separated by a listing were counted together")
	}
	h.c.scrape(ctx)
	if !closed(listed) {
		t.Fatal("observer missing from three answers in a row stayed open")
	}
}

// Proxies holding an open observer are scraped even when not ready; ready
// proxies are always scraped; others are not.
func TestScrapeTargets(t *testing.T) {
	ctx := context.Background()
	ready := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	draining := newFakeProxy(t, "wafl-proxy-1", "44444444-4444-4444-8444-444444444444", false)
	idle := newFakeProxy(t, "wafl-proxy-2", "55555555-5555-4555-8555-555555555555", false)
	h := pullFixture(t, 1, map[string]any{"min": int64(1), "max": int64(2), "target": int64(1)}, ready, draining, idle)
	h.observe(t, "gate", draining, time.Now(), false, nil)
	ready.mu.Lock()
	ready.waiting = map[string]uint32{B64(ID(10, string(h.app.GetUID()))): 2}
	ready.mu.Unlock()
	h.c.scrape(ctx)
	if ready.count() != 1 || draining.count() != 1 || idle.count() != 0 {
		t.Fatalf("scraped ready %d, draining %d, idle %d", ready.count(), draining.count(), idle.count())
	}
	now := time.Now().UnixMilli()
	if n := h.c.stats.waiting(ID(10, string(h.app.GetUID())), now); n != 2 {
		t.Fatalf("waiting %d", n)
	}
	if n := h.c.stats.waiting(ID(10, string(h.app.GetUID())), now+statsFresh+1000); n != 0 {
		t.Fatalf("stale waiting %d", n)
	}
}

// A waiting observer counts the cold-start requests its owner reports for the
// App, at least the stored one. Owners that registered one observer per
// request report as many requests as they hold observers, and those are not
// multiplied: the observers together count what the owner reports, never
// less than one each. Without a scrape each keeps the stored one.
func TestWaitingObserversTakeQueuedRequests(t *testing.T) {
	now := time.Now().UnixMilli()
	other := types.UID("44444444-4444-4444-8444-444444444444")
	app, second := ID(10, "app"), ID(10, "second")
	s := &scraper{targets: map[types.UID]*proxyTarget{
		proxyUID: {success: now, waiting: map[string]uint32{B64(app): 5, B64(second): 2}},
		other:    {},
	}, totals: map[string]*gateTotal{}}
	waiting := func(name string, owner types.UID, app []byte) *wf.Traffic {
		return &wf.Traffic{Id: ID(13, name), App: &wf.App{Id: app}, Activation: true, Active: 1, Started: 1, ProxyPodUid: string(owner)}
	}
	active := func(values ...*wf.Traffic) []uint32 {
		out := []uint32{}
		for _, o := range s.observations(values, now) {
			out = append(out, o.Active)
		}
		return out
	}
	closed := waiting("closed", proxyUID, app)
	closed.Active, closed.Closed = 0, true
	cases := []struct {
		name   string
		values []*wf.Traffic
		want   []uint32
	}{
		{"one per App", []*wf.Traffic{waiting("a", proxyUID, app)}, []uint32{5}},
		{"per App", []*wf.Traffic{waiting("a", proxyUID, app), waiting("b", proxyUID, second)}, []uint32{5, 2}},
		{"one per request", []*wf.Traffic{waiting("a", proxyUID, second), waiting("b", proxyUID, second)}, []uint32{1, 1}},
		{"split", []*wf.Traffic{waiting("a", proxyUID, app), waiting("b", proxyUID, app), closed}, []uint32{4, 1, 0}},
		{"more observers than reported", []*wf.Traffic{waiting("a", proxyUID, second), waiting("b", proxyUID, second), waiting("c", proxyUID, second)}, []uint32{1, 1, 1}},
		{"not scraped", []*wf.Traffic{waiting("a", other, app)}, []uint32{1}},
		{"unknown owner", []*wf.Traffic{waiting("a", "66666666-6666-4666-8666-666666666666", app)}, []uint32{1}},
		{"without owner", []*wf.Traffic{waiting("a", "", app)}, []uint32{1}},
	}
	for _, c := range cases {
		if got := active(c.values...); !slices.Equal(got, c.want) {
			t.Errorf("%s: active %v, want %v", c.name, got, c.want)
		}
	}
	s.targets[proxyUID].waiting = map[string]uint32{}
	if got := active(waiting("a", proxyUID, app)); !slices.Equal(got, []uint32{1}) {
		t.Errorf("nothing reported: active %v", got)
	}
}

// A cold-start burst behind one waiting observer scales as the same burst
// with one observer per request did.
func TestQueuedRequestsScaleUp(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	h := pullFixture(t, 1, map[string]any{"min": int64(0), "max": int64(4), "target": int64(1)}, proxy)
	h.observe(t, "waiting", proxy, time.Now(), true, nil)
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 1 {
		t.Fatalf("one waiting request scaled to %d", r)
	}
	proxy.mu.Lock()
	proxy.waiting = map[string]uint32{B64(ID(10, string(h.app.GetUID()))): 3}
	proxy.mu.Unlock()
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("three waiting requests scaled to %d", r)
	}
}

// The cold-start sequence of one connection: a waiting observer, then the
// execution observer that admits the connection, then the waiting observer's
// closure. The proxy reports a waiting observer's busy time only with its
// closure, all of the wait at once; read as load over one evaluation period
// it would scale an App serving one idle connection past one execution.
func TestWaitingObserverClosureIsNotLoad(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	h := pullFixture(t, 1, map[string]any{"min": int64(0), "max": int64(2), "target": int64(2), "upMs": int64(500), "downMs": int64(1000), "idleMs": int64(3000)}, proxy)
	waiting := h.observe(t, "waiting", proxy, time.Now().Add(-5*time.Second), true, nil)
	gate := h.observe(t, "gate", proxy, time.Now(), false, nil)
	proxy.set("first")
	h.c.scrape(ctx)
	proxy.set("first", gateSample{ID: B64(gate), Active: 1, Started: 1})
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 1 {
		t.Fatalf("one connection scaled to %d", r)
	}
	if _, e := h.c.Traffic.Report(ctx, report(waiting, 10, 0, 1, 5000, true)); e != nil {
		t.Fatal(e)
	}
	eventually(t, "closure not cached", func() bool {
		items, _ := h.c.cache.traffic(labels.Set{Kind: "traffic"})
		for _, r := range items {
			if r.value.Activation && final(r.value) {
				return true
			}
		}
		return false
	})
	proxy.set("first", gateSample{ID: B64(gate), Active: 1, Started: 1, BusyMs: 1000})
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 1 {
		t.Fatalf("the closed wait scaled one connection to %d", r)
	}
}
