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
	version   int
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
			o := map[string]any{"id": g.ID, "tenant": "demo", "app": map[string]any{"id": g.App.ID}, "active": g.Active, "started": strconv.FormatUint(g.Started, 10), "busyMs": strconv.FormatUint(g.BusyMs, 10), "closed": g.Closed}
			if g.Placement != nil {
				o["placement"] = map[string]any{"id": g.Placement.ID}
			}
			observers = append(observers, o)
		}
		answer := map[string]any{"session": f.session, "observers": observers, "apps": apps}
		if f.version > 0 {
			answer["version"] = f.version
		}
		_ = json.NewEncoder(w).Encode(answer)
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
func (f *fakeProxy) listsAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.version = statsListsAll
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
// stores it without an owner, as a controller released before owners were
// required did.
func (h *pullHarness) observe(t *testing.T, name string, proxy *fakeProxy, created time.Time, activation bool) []byte {
	t.Helper()
	uid := string(h.app.GetUID())
	v := &wf.Traffic{Id: ID(13, name), Session: "gateway", Tenant: &wf.Tenant{Id: ID(1, "demo")}, App: &wf.App{Id: ID(10, uid)}, Activation: activation}
	var owners []meta.OwnerReference
	if proxy != nil {
		owners = []meta.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: proxy.pod.Name, UID: proxy.pod.UID, BlockOwnerDeletion: Ptr(false)}}
	}
	var pod *core.Pod
	appName := h.app.GetName()
	if !activation {
		v.Placement = &wf.Placement{Id: ID(11, name)}
		pod = &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "execution-" + name, Namespace: "demo", UID: types.UID("execution-" + name)}}
		appName = ""
	}
	o := newObserver(h.c.Namespace, v, "demo", appName, uid, pod, owners)
	o.SetCreationTimestamp(meta.NewTime(created))
	ctx := context.Background()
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

// With an owned open observer, scraping, scaling and an older proxy's Report
// make no API write while nothing changes.
func TestPulledCountersSteadyStateMakesNoWrites(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	h := pullFixture(t, 1, map[string]any{"min": int64(0), "max": int64(3), "target": int64(1), "idleMs": int64(60000)}, proxy)
	id := h.observe(t, "steady", proxy, time.Now().Add(-time.Minute), false)
	h.kube.ClearActions()
	h.dynamic.ClearActions()
	for n := uint64(1); n <= 4; n++ {
		proxy.set("first", gateSample{ID: B64(id), Active: 1, Started: 1, BusyMs: 1000 * n})
		h.c.scrape(ctx)
		requests := len(h.kube.Actions()) + len(h.dynamic.Actions())
		if _, e := h.c.Traffic.Report(ctx, report(id, n, 1, 1, 1000*n, false)); e != nil {
			t.Fatal(e)
		}
		if len(h.kube.Actions())+len(h.dynamic.Actions()) != requests {
			t.Fatal("Report of an open gate made API requests")
		}
		if r := h.evaluate(t); r != 1 {
			t.Fatalf("one active stream at target 1 scaled to %d", r)
		}
	}
	if w := writes(&h.kube.Fake, &h.dynamic.Fake); len(w) != 0 {
		t.Fatalf("steady owned observer made API writes: %v", w)
	}
}

// Nothing reports an open observer without an owner, which a controller
// released before owners were required may have stored: it holds scale-down
// of its App until it is closed, and an activation one counts one request.
func TestUnownedObserverHoldsScaleDown(t *testing.T) {
	h := pullFixture(t, 2, map[string]any{"min": int64(1), "max": int64(3), "target": int64(1), "downMs": int64(1)})
	h.observe(t, "unowned", nil, time.Now().Add(-time.Hour), false)
	if r := h.evaluate(t); r != 2 {
		t.Fatalf("an unowned open observer did not hold scale-down: %d", r)
	}
	items, _ := h.c.cache.traffic(labels.Set{Kind: "traffic"})
	waiting := &trafficRecord{value: &wf.Traffic{Id: ID(13, "waiting"), Activation: true}}
	if o := h.c.stats.observations(append(items, waiting), time.Now().UnixMilli()); o[0].active != 0 || o[1].active != 1 || o[0].closed || o[1].seen != 0 {
		t.Fatalf("unowned observations: %+v", o)
	}
}

// An owner that cannot be scraped holds scale-down of the Apps it observes;
// scale-up proceeds on the counters other proxies answer.
func TestScrapeFailureHoldsScaleDownOnly(t *testing.T) {
	ctx := context.Background()
	healthy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	broken := newFakeProxy(t, "wafl-proxy-1", "44444444-4444-4444-8444-444444444444", true)
	h := pullFixture(t, 2, map[string]any{"min": int64(1), "max": int64(4), "target": int64(1), "downMs": int64(1)}, healthy, broken)
	idle := h.observe(t, "idle", healthy, time.Now().Add(-time.Minute), false)
	held := h.observe(t, "held", broken, time.Now().Add(-time.Minute), false)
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
	id := h.observe(t, "gate", proxy, time.Now().Add(-time.Minute), false)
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
	values := []*trafficRecord{owned("a", proxyUID), owned("b", proxyUID)}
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
			sum += o.busyMs
		}
		if sum < last || sum-last > step.bound {
			t.Fatalf("step %d: busy %d after %d (bound %d)", n, sum, last, step.bound)
		}
		last = sum
	}
	// Between scrapes, busy time follows the reported concurrency.
	if o := s.observations(values[:1], t0+4500); o[0].busyMs != 5000 {
		t.Fatalf("busy between scrapes: %d", o[0].busyMs)
	}
	// An answer lower than that estimate never moves the value back.
	s.apply(target, &proxyStats{Session: "two", Observers: []gateSample{{ID: a, BusyMs: 702_100}}}, t0+5000)
	if o := s.observations(values[:1], t0+5000); o[0].busyMs != 5000 || o[0].active != 0 {
		t.Fatalf("busy moved back: %d", o[0].busyMs)
	}
}

// owned is an open observer of a proxy Pod, as scaling reads it.
func owned(name string, owner types.UID) *trafficRecord {
	return &trafficRecord{value: &wf.Traffic{Id: ID(13, name), ProxyPodUid: string(owner)}}
}

// Counters pulled from the owner produce the decisions the same counters
// produced when Report stored them: target, upMs, downMs and idleMs keep
// their meaning.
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
		fromStore := []gateLoad{{active: a, started: started, busyMs: busy, seen: now}}
		fromProxy := s.observations([]*trafficRecord{owned("gate", proxyUID)}, now)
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
	forgottenID := h.observe(t, "forgotten", proxy, old, false)
	listed := h.observe(t, "listed", proxy, old, false)
	young := h.observe(t, "young", proxy, time.Now(), false)
	waiting := h.observe(t, "waiting", proxy, old, true)
	unowned := h.observe(t, "unowned", nil, old, false)
	proxy.set("first", gateSample{ID: B64(listed), Active: 1, Started: 1})
	closed := func(id []byte) bool {
		r, e := h.c.Traffic.get(ctx, id)
		if e != nil {
			t.Fatal(e)
		}
		return r.final()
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
	if !closed(forgottenID) {
		t.Fatal("forgotten observer was not closed")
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
	h.observe(t, "gate", draining, time.Now(), false)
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
	waiting := func(name string, owner types.UID, app []byte) *trafficRecord {
		return &trafficRecord{value: &wf.Traffic{Id: ID(13, name), App: &wf.App{Id: app}, Activation: true, ProxyPodUid: string(owner)}}
	}
	active := func(values ...*trafficRecord) []uint32 {
		out := []uint32{}
		for _, o := range s.observations(values, now) {
			out = append(out, o.active)
		}
		return out
	}
	closed := waiting("closed", proxyUID, app)
	closed.value.Closed = true
	cases := []struct {
		name   string
		values []*trafficRecord
		want   []uint32
	}{
		{"one per App", []*trafficRecord{waiting("a", proxyUID, app)}, []uint32{5}},
		{"per App", []*trafficRecord{waiting("a", proxyUID, app), waiting("b", proxyUID, second)}, []uint32{5, 2}},
		{"one per request", []*trafficRecord{waiting("a", proxyUID, second), waiting("b", proxyUID, second)}, []uint32{1, 1}},
		{"split", []*trafficRecord{waiting("a", proxyUID, app), waiting("b", proxyUID, app), closed}, []uint32{4, 1, 0}},
		{"more observers than reported", []*trafficRecord{waiting("a", proxyUID, second), waiting("b", proxyUID, second), waiting("c", proxyUID, second)}, []uint32{1, 1, 1}},
		{"not scraped", []*trafficRecord{waiting("a", other, app)}, []uint32{1}},
		{"unknown owner", []*trafficRecord{waiting("a", "66666666-6666-4666-8666-666666666666", app)}, []uint32{1}},
		{"without owner", []*trafficRecord{waiting("a", "", app)}, []uint32{1}},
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
	h.observe(t, "waiting", proxy, time.Now(), true)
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
	waiting := h.observe(t, "waiting", proxy, time.Now().Add(-5*time.Second), true)
	gate := h.observe(t, "gate", proxy, time.Now(), false)
	proxy.set("first")
	h.c.scrape(ctx)
	proxy.set("first", gateSample{ID: B64(gate), Active: 1, Started: 1})
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 1 {
		t.Fatalf("one connection scaled to %d", r)
	}
	// The proxy lists the waiting gate closed, with the whole wait as its
	// busy time.
	proxy.listsAll()
	proxy.set("first", gateSample{ID: B64(gate), Active: 1, Started: 1, BusyMs: 1000}, gateSample{ID: B64(waiting), Started: 1, BusyMs: 5000, Closed: true})
	h.c.scrape(ctx)
	eventually(t, "closure not cached", func() bool {
		items, _ := h.c.cache.traffic(labels.Set{Kind: "traffic"})
		for _, r := range items {
			if r.value.Activation && r.final() {
				return true
			}
		}
		return false
	})
	h.c.scrape(ctx)
	if r := h.evaluate(t); r != 1 {
		t.Fatalf("the closed wait scaled one connection to %d", r)
	}
}

func sample(id []byte, active uint32, closed bool) gateSample {
	g := gateSample{ID: B64(id), Active: active, Started: 1, Closed: closed}
	g.Placement = &struct {
		ID string `json:"id"`
	}{ID: "x"}
	return g
}
func (h *pullHarness) final(t *testing.T, id []byte) bool {
	t.Helper()
	r, e := h.c.Traffic.get(context.Background(), id)
	if e != nil {
		t.Fatal(e)
	}
	return r.final()
}

// The leader records closure when the owner lists the gate closed with no
// active stream: one status write, and none while the gate is open or still
// serves a stream after it stopped admitting. The first answer suffices, so a
// leader without history, after a leader change, closes it as well.
func TestProxyListingClosesObserver(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	h := pullFixture(t, 1, map[string]any{"min": int64(1), "max": int64(2), "target": int64(1)}, proxy)
	id := h.observe(t, "gate", proxy, time.Now(), false)
	h.dynamic.ClearActions()
	for _, g := range []gateSample{sample(id, 1, false), sample(id, 1, true)} {
		proxy.set("first", g)
		h.c.scrape(ctx)
		if h.final(t, id) || observerWrites(h.dynamic) != 0 {
			t.Fatalf("closed by %+v", g)
		}
	}
	// A new leader has no history of this proxy.
	h.c.stats = scraper{}
	proxy.set("first", sample(id, 0, true))
	h.c.scrape(ctx)
	if !h.final(t, id) || observerWrites(h.dynamic) != 1 {
		t.Fatal("a gate listed closed without streams was not closed once", h.dynamic.Actions())
	}
	if done, e := h.c.Traffic.drained(ctx, "execution-gate"); e != nil || !done {
		t.Fatal("closed observer held the execution", e)
	}
	eventually(t, "closure not cached", func() bool {
		items, _ := h.c.cache.traffic(labels.Set{Kind: "traffic"})
		return len(items) == 1 && items[0].final()
	})
	h.c.scrape(ctx)
	if observerWrites(h.dynamic) != 1 {
		t.Fatal("a recorded closure was written again")
	}
}

// A proxy that lists every gate it registered also lists activation gates, so
// those close like placement gates: from the listing, or once missing from
// three answers in a row, as after a restart. An older proxy never lists them,
// and its activation observers are left to its Report.
func TestActivationObserverClosesFromListing(t *testing.T) {
	ctx := context.Background()
	current := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	older := newFakeProxy(t, "wafl-proxy-1", "44444444-4444-4444-8444-444444444444", true)
	h := pullFixture(t, 1, map[string]any{"min": int64(1), "max": int64(2), "target": int64(1)}, current, older)
	old := time.Now().Add(-time.Minute)
	listed := h.observe(t, "listed", current, old, true)
	restarted := h.observe(t, "restarted", current, old, true)
	young := h.observe(t, "young", current, time.Now(), true)
	unlisted := h.observe(t, "unlisted", older, old, true)
	current.listsAll()
	open := gateSample{ID: B64(listed), Active: 1, Started: 1}
	current.set("first", open, gateSample{ID: B64(restarted), Active: 1, Started: 1})
	for range 3 {
		h.c.scrape(ctx)
	}
	for _, id := range [][]byte{listed, restarted, young, unlisted} {
		if h.final(t, id) {
			t.Fatal("an open activation observer was closed")
		}
	}
	// The proxy restarted: the new process has neither gate.
	current.set("second", open)
	for range 3 {
		h.c.scrape(ctx)
	}
	if !h.final(t, restarted) || h.final(t, young) || h.final(t, unlisted) || h.final(t, listed) {
		t.Fatal("restart: only the old activation gate closes")
	}
	open.Active, open.Closed = 0, true
	current.set("second", open)
	h.c.scrape(ctx)
	if !h.final(t, listed) {
		t.Fatal("an activation gate listed closed stayed open")
	}
	for range 3 {
		h.c.scrape(ctx)
	}
	if h.final(t, unlisted) {
		t.Fatal("an activation observer of an older proxy was closed")
	}
}

// The leader exports the load it reads from the proxies; other replicas have
// none to export.
func TestMetricsExportPulledLoad(t *testing.T) {
	ctx := context.Background()
	proxy := newFakeProxy(t, "wafl-proxy-0", proxyUID, true)
	broken := newFakeProxy(t, "wafl-proxy-1", "44444444-4444-4444-8444-444444444444", true)
	h := pullFixture(t, 1, map[string]any{"min": int64(1), "max": int64(2), "target": int64(1)}, proxy, broken)
	if _, e := h.dynamic.Resource(Apps).Namespace("demo").Create(ctx, h.app, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	eventually(t, "App not cached", func() bool { return len(h.c.cache.apps.GetStore().List()) == 1 })
	scrape := func() string {
		w := httptest.NewRecorder()
		h.c.metrics(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return w.Body.String()
	}
	if body := scrape(); body != "" {
		t.Fatal("metrics before leading", body)
	}
	app := B64(ID(10, string(h.app.GetUID())))
	gate := sample(ID(13, "gate"), 2, false)
	gate.App.ID = app
	proxy.set("first", gate)
	proxy.mu.Lock()
	proxy.waiting = map[string]uint32{app: 3}
	proxy.mu.Unlock()
	broken.failing(true)
	h.c.scrape(ctx)
	gate.Started, gate.BusyMs = 4, 1500
	proxy.set("first", gate)
	h.c.scrape(ctx)
	want := `# HELP wafl_app_active Requests and connections the proxies are forwarding to the App.
# TYPE wafl_app_active gauge
wafl_app_active{namespace="demo",app="example"} 2
# HELP wafl_app_waiting Cold-start requests the proxies hold for the App.
# TYPE wafl_app_waiting gauge
wafl_app_waiting{namespace="demo",app="example"} 3
# HELP wafl_app_started_total Requests and connections the proxies started forwarding to the App.
# TYPE wafl_app_started_total counter
wafl_app_started_total{namespace="demo",app="example"} 3
# HELP wafl_app_busy_seconds_total Time integral of wafl_app_active, in seconds.
# TYPE wafl_app_busy_seconds_total counter
wafl_app_busy_seconds_total{namespace="demo",app="example"} 1.5
# HELP wafl_proxy_stats_up Whether the last read of the proxy's statistics succeeded.
# TYPE wafl_proxy_stats_up gauge
wafl_proxy_stats_up{pod="wafl-proxy-0"} 1
wafl_proxy_stats_up{pod="wafl-proxy-1"} 0
`
	if body := scrape(); body != want {
		t.Fatalf("metrics:\n%s", body)
	}
	// The totals of a deleted App go with it, even while a proxy still
	// lists its gate.
	if e := h.dynamic.Resource(Apps).Namespace("demo").Delete(ctx, h.app.GetName(), meta.DeleteOptions{}); e != nil {
		t.Fatal(e)
	}
	eventually(t, "App still cached", func() bool { return len(h.c.cache.apps.GetStore().List()) == 0 })
	h.c.scrape(ctx)
	h.c.stats.mu.Lock()
	left := len(h.c.stats.apps)
	h.c.stats.mu.Unlock()
	if left != 0 {
		t.Fatal("per-App totals left", left)
	}
}
