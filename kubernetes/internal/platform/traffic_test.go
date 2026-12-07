package platform

import (
	"context"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

func execution() *core.Pod {
	a, s := fixture()
	template := deployment(a, s, nil).Spec.Template
	p := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "app", Namespace: "demo", UID: "22222222-2222-4222-8222-222222222222", Labels: template.Labels, Annotations: template.Annotations}, Spec: template.Spec, Status: core.PodStatus{Phase: core.PodRunning, Conditions: []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}}}
	p.Annotations[Endpoint] = "127.0.0.1:20000"
	p.Labels[Placement] = UUID(placementID(p))
	return p
}
func proxyPod(uid types.UID) *core.Pod {
	return &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "wafl-proxy-0", Namespace: "wafl-system", UID: uid, Labels: map[string]string{"app.kubernetes.io/part-of": "wafl", "app.kubernetes.io/component": "proxy"}}}
}
func trafficFixture(objects ...*core.Pod) (*Traffic, *fake.Clientset, *dynamicfake.FakeDynamicClient) {
	k := fake.NewClientset()
	for _, p := range objects {
		_ = k.Tracker().Add(p)
	}
	d := fakeDynamic()
	return &Traffic{Clients: &Clients{Kube: k, Dynamic: d}, Namespace: "wafl-system"}, k, d
}
func addRequest(id []byte, p *core.Pod, proxy *core.Pod) *connect.Request[wf.TrafficAddRequest] {
	m := &wf.TrafficAddRequest{Id: id, Placement: &wf.PlacementRef{Key: &wf.PlacementRef_Id{Id: placementID(p)}}, Session: "gateway"}
	if proxy != nil {
		m.ProxyPod, m.ProxyPodUid = proxy.Name, string(proxy.UID)
	}
	return connect.NewRequest(m)
}
func report(id []byte, sequence uint64, active uint32, started, busy uint64, closed bool) *connect.Request[wf.TrafficReportRequest] {
	return connect.NewRequest(&wf.TrafficReportRequest{Ref: &wf.TrafficRef{Key: &wf.TrafficRef_Id{Id: id}}, Sequence: sequence, Active: active, Started: started, BusyMs: busy, Closed: closed})
}
func observerWrites(d *dynamicfake.FakeDynamicClient) int {
	n := 0
	for _, a := range d.Actions() {
		if a.GetResource().Resource == "observers" && a.GetVerb() == "update" {
			n++
		}
	}
	return n
}

// putObserver stores an Observer with the given status, as some controller
// wrote it. A nil status is a registration never updated.
func putObserver(t *testing.T, d *dynamicfake.FakeDynamicClient, p *core.Pod, name string, owner *core.Pod, status map[string]any) []byte {
	t.Helper()
	v := &wf.Traffic{Id: ID(13, name), Session: "gateway", Placement: &wf.Placement{Id: placementID(p)}}
	var owners []meta.OwnerReference
	if owner != nil {
		owners = []meta.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: owner.Name, UID: owner.UID, BlockOwnerDeletion: Ptr(false)}}
	}
	o := newObserver("wafl-system", v, p.Namespace, "", p.Labels[AppUID], p, owners)
	if status != nil {
		o.Object["status"] = status
	}
	if _, e := d.Resource(Observers).Namespace("wafl-system").Create(context.Background(), o, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	return v.Id
}

// An older proxy reports every gate every 500ms. The compatibility Report
// answers those reports without touching the API; only a closed gate without
// active streams is stored, once, as its closure.
func TestReportStoresOnlyFinalClosure(t *testing.T) {
	ctx := context.Background()
	p, proxy := execution(), proxyPod("33333333-3333-4333-8333-333333333333")
	service, k, d := trafficFixture(p, proxy)
	id := ID(13, "gate")
	if _, e := service.Add(ctx, addRequest(id, p, proxy)); e != nil {
		t.Fatal(e)
	}
	o, e := d.Resource(Observers).Namespace("wafl-system").Get(ctx, trafficName(id), meta.GetOptions{})
	if e != nil {
		t.Fatal(e)
	}
	if _, found := o.Object["status"]; found {
		t.Fatal("registration of a ready Pod wrote status")
	}
	k.ClearActions()
	d.ClearActions()
	for n := uint64(1); n <= 3; n++ {
		if v, e := service.Report(ctx, report(id, n, 1, 1, 500*n, false)); e != nil || v.Msg.Closed || v.Msg.Draining {
			t.Fatal(v, e)
		}
	}
	// Closed with a stream still active is not yet a lifecycle fact.
	if v, e := service.Report(ctx, report(id, 4, 1, 1, 2000, true)); e != nil || v.Msg.Closed {
		t.Fatal(v, e)
	}
	if n := len(k.Actions()) + len(d.Actions()); n != 0 {
		t.Fatalf("reports of an open gate made %d API requests: %v %v", n, k.Actions(), d.Actions())
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || done {
		t.Fatal("open gate allowed reuse", e)
	}
	d.ClearActions()
	v, e := service.Report(ctx, report(id, 5, 0, 1, 2100, true))
	if e != nil || !v.Msg.Closed {
		t.Fatal("final report was not answered closed", v, e)
	}
	if len(d.Actions()) != 2 || observerWrites(d) != 1 {
		t.Fatalf("final report: %v", d.Actions())
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || !done {
		t.Fatal("closed gate did not allow cleanup", e)
	}
	// The proxy reports the closure again until it reads the answer.
	d.ClearActions()
	if v, e = service.Report(ctx, report(id, 6, 0, 1, 2100, true)); e != nil || !v.Msg.Closed || observerWrites(d) != 0 {
		t.Fatal("repeated final report", v, e, d.Actions())
	}
	for _, a := range k.Actions() {
		if a.GetResource().Resource == "configmaps" {
			t.Fatal("traffic touched a ConfigMap", a)
		}
	}
}

// A controller released before this one stored closure with the streams still
// open as {closed: true, active: n} and the time of closure as dateSeen. That
// closure is not final; one with no active stream is, and ages from dateSeen.
func TestOlderControllerStatusIsRead(t *testing.T) {
	ctx := context.Background()
	p, proxy := execution(), proxyPod("33333333-3333-4333-8333-333333333333")
	service, _, d := trafficFixture(p, proxy)
	old := time.Now().Add(-time.Hour).UnixMilli()
	open := putObserver(t, d, p, "open", proxy, map[string]any{"draining": true, "closed": true, "active": int64(1), "started": int64(1), "sequence": int64(4), "dateSeen": old})
	if done, e := service.drained(ctx, string(p.UID)); e != nil || done {
		t.Fatal("closure with an active stream released the execution", e)
	}
	if _, e := service.Report(ctx, report(open, 9, 0, 1, 100, true)); e != nil {
		t.Fatal(e)
	}
	r, e := service.get(ctx, open)
	if e != nil || !r.final() || r.closedAt < time.Now().Add(-time.Minute).UnixMilli() {
		t.Fatal("final report did not complete the closure", r, e)
	}
	if _, found := r.observer.Object["status"].(map[string]any)["active"]; found {
		t.Fatal("counters were written back", r.observer.Object["status"])
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || !done {
		t.Fatal("closed gate held the execution", e)
	}
	done := putObserver(t, d, p, "done", proxy, map[string]any{"draining": true, "closed": true, "active": int64(0), "dateSeen": old})
	if r, e = service.get(ctx, done); e != nil || !r.final() || r.closedAt != old {
		t.Fatal("closure time of an older controller", r, e)
	}
}

// The proxy Pod owns its observers. Its deletion is read from the API by UID
// and releases the executions it observed; an unverified owner is refused, and
// so is a registration naming no proxy Pod.
func TestProxyPodOwnsObservers(t *testing.T) {
	ctx := context.Background()
	p, proxy := execution(), proxyPod("33333333-3333-4333-8333-333333333333")
	other := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "unrelated", Namespace: "wafl-system", UID: "44444444-4444-4444-8444-444444444444"}}
	service, k, d := trafficFixture(p, proxy, other)
	for _, bad := range []*wf.TrafficAddRequest{
		{ProxyPod: proxy.Name, ProxyPodUid: "55555555-5555-4555-8555-555555555555"},
		{ProxyPod: other.Name, ProxyPodUid: string(other.UID)},
		{ProxyPod: proxy.Name},
	} {
		r := addRequest(ID(13, "refused"), p, nil)
		r.Msg.ProxyPod, r.Msg.ProxyPodUid = bad.ProxyPod, bad.ProxyPodUid
		if _, e := service.Add(ctx, r); connect.CodeOf(e) != connect.CodeInvalidArgument {
			t.Fatal("unverified proxy Pod accepted", bad, e)
		}
	}
	_, e := service.Add(ctx, addRequest(ID(13, "unowned"), p, nil))
	if connect.CodeOf(e) != connect.CodeFailedPrecondition || !strings.Contains(e.Error(), "WAFL_POD_NAME") || !strings.Contains(e.Error(), "WAFL_POD_UID") {
		t.Fatal("registration without a proxy Pod", e)
	}
	if _, e = d.Resource(Observers).Namespace("wafl-system").Get(ctx, trafficName(ID(13, "unowned")), meta.GetOptions{}); !apierrors.IsNotFound(e) {
		t.Fatal("refused registration was stored", e)
	}
	id := ID(13, "owned")
	if _, e = service.Add(ctx, addRequest(id, p, proxy)); e != nil {
		t.Fatal(e)
	}
	o, _ := d.Resource(Observers).Namespace("wafl-system").Get(ctx, trafficName(id), meta.GetOptions{})
	if owners := o.GetOwnerReferences(); len(owners) != 1 || owners[0].Kind != "Pod" || owners[0].UID != proxy.UID || owners[0].BlockOwnerDeletion == nil || *owners[0].BlockOwnerDeletion || owners[0].Controller != nil {
		t.Fatal("record is not owned by the proxy Pod", owners)
	}
	if got, _ := service.Get(ctx, connect.NewRequest(&wf.TrafficGetRequest{Ref: &wf.TrafficRef{Key: &wf.TrafficRef_Id{Id: id}}})); got.Msg.ProxyPodUid != string(proxy.UID) {
		t.Fatal("owner missing from the observer")
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || done {
		t.Fatal("open gate of a live proxy allowed reuse", e)
	}
	// A replacement Pod with the same name is not the owner.
	if e := k.CoreV1().Pods("wafl-system").Delete(ctx, proxy.Name, meta.DeleteOptions{}); e != nil {
		t.Fatal(e)
	}
	if _, e := k.CoreV1().Pods("wafl-system").Create(ctx, proxyPod("66666666-6666-4666-8666-666666666666"), meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || !done {
		t.Fatal("observer of a deleted proxy Pod held the execution", e)
	}
	// An observer an older controller stored without an owner is never
	// released this way.
	putObserver(t, d, p, "older", nil, nil)
	if done, e := service.drained(ctx, string(p.UID)); e != nil || done {
		t.Fatal("unowned open gate allowed reuse", e)
	}
}

// The leader collects closed Observers after retention, and never an open one.
func TestReapCollectsAcknowledgedTraffic(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewClientset()
	c := &Controller{Clients: &Clients{Kube: kube, Dynamic: fakeDynamic()}, Namespace: "wafl-system"}
	c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
	cached(t, c, true)
	p := execution()
	d := c.Clients.Dynamic.(*dynamicfake.FakeDynamicClient)
	old, recent := time.Now().Add(-time.Hour).UnixMilli(), time.Now().UnixMilli()
	putObserver(t, d, p, "closed", nil, map[string]any{"draining": false, "closed": true, "closedAt": old})
	putObserver(t, d, p, "older", nil, map[string]any{"closed": true, "active": int64(0), "dateSeen": old})
	putObserver(t, d, p, "recent", nil, map[string]any{"draining": false, "closed": true, "closedAt": recent})
	putObserver(t, d, p, "streaming", nil, map[string]any{"closed": true, "active": int64(1), "dateSeen": old})
	putObserver(t, d, p, "open", nil, nil)
	eventually(t, "caches did not see the records", func() bool {
		items, _ := c.cache.traffic(labels.Set{Kind: "traffic"})
		return len(items) == 5
	})
	if e := c.reap(ctx); e != nil {
		t.Fatal(e)
	}
	for name, kept := range map[string]bool{"closed": false, "older": false, "recent": true, "streaming": true, "open": true} {
		_, e := d.Resource(Observers).Namespace(c.Namespace).Get(ctx, trafficName(ID(13, name)), meta.GetOptions{})
		if kept != (e == nil) || !kept && !apierrors.IsNotFound(e) {
			t.Fatalf("%s: %v", name, e)
		}
	}
}

// A new leader deletes every wafl-traffic-* ConfigMap once: one list and one
// delete per marker. Other ConfigMaps, such as execution receipts, stay.
func TestLeaderDeletesLegacyTrafficRecords(t *testing.T) {
	ctx := context.Background()
	marker := func(name, value string) *core.ConfigMap {
		return &core.ConfigMap{ObjectMeta: meta.ObjectMeta{Name: trafficName(ID(13, name)), Namespace: "wafl-system", UID: types.UID(name), Labels: map[string]string{Managed: "true", Kind: "traffic"}}, Data: map[string]string{"value": value}}
	}
	receipt := &core.ConfigMap{ObjectMeta: meta.ObjectMeta{Name: "wafl-execution-x", Namespace: "wafl-system", Labels: map[string]string{Managed: "true", Kind: "execution"}}}
	kube := fake.NewClientset(marker("mirrored", `{"active":1}`), marker("closed", `{"closed":true}`), marker("open", `{"active":1}`), receipt)
	c := &Controller{Clients: &Clients{Kube: kube, Dynamic: fakeDynamic()}, Namespace: "wafl-system"}
	c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
	cached(t, c, true)
	putObserver(t, c.Clients.Dynamic.(*dynamicfake.FakeDynamicClient), execution(), "mirrored", nil, nil)
	eventually(t, "Observer not cached", func() bool { return len(c.cache.observers.GetStore().List()) == 1 })
	kube.ClearActions()
	if e := c.collectLegacyTraffic(ctx); e != nil {
		t.Fatal(e)
	}
	verbs := map[string]int{}
	for _, a := range kube.Actions() {
		verbs[a.GetVerb()]++
	}
	if verbs["list"] != 1 || verbs["delete"] != 3 || len(kube.Actions()) != 4 {
		t.Fatal("cleanup requests", kube.Actions())
	}
	left, e := kube.CoreV1().ConfigMaps("wafl-system").List(ctx, meta.ListOptions{})
	if e != nil || len(left.Items) != 1 || left.Items[0].Name != receipt.Name {
		t.Fatal("ConfigMaps left", left, e)
	}
	kube.ClearActions()
	if e := c.collectLegacyTraffic(ctx); e != nil || len(kube.Actions()) != 1 {
		t.Fatal("a second leader start", kube.Actions(), e)
	}
}

// A stored status carries only lifecycle facts.
func TestObserverStatusHasNoCounters(t *testing.T) {
	p, proxy := execution(), proxyPod("33333333-3333-4333-8333-333333333333")
	service, k, d := trafficFixture(p, proxy)
	id := ID(13, "gate")
	if _, e := service.Add(context.Background(), addRequest(id, p, proxy)); e != nil {
		t.Fatal(e)
	}
	if e := k.CoreV1().Pods("wafl-system").Delete(context.Background(), proxy.Name, meta.DeleteOptions{}); e != nil {
		t.Fatal(e)
	}
	if _, e := service.Close(context.Background(), closeRequest(id)); e != nil {
		t.Fatal(e)
	}
	o, _ := d.Resource(Observers).Namespace("wafl-system").Get(context.Background(), trafficName(id), meta.GetOptions{})
	status, _, _ := unstructured.NestedMap(o.Object, "status")
	if len(status) != 3 || status["closed"] != true || status["draining"] != true || status["closedAt"] == nil {
		t.Fatal("status", status)
	}
}

func closeRequest(id []byte) *connect.Request[wf.TrafficCloseRequest] {
	return connect.NewRequest(&wf.TrafficCloseRequest{Ref: &wf.TrafficRef{Key: &wf.TrafficRef_Id{Id: id}}, Withdrawn: true})
}

// A proxy keeps admitting streams under its observer until the execution
// leaves its routes, so an operator may not close an observer whose proxy
// Pod still exists, even while that Pod terminates. Only the API is read.
func TestCloseRefusesLiveOwner(t *testing.T) {
	ctx := context.Background()
	p, proxy := execution(), proxyPod("33333333-3333-4333-8333-333333333333")
	proxy.DeletionTimestamp = &meta.Time{Time: time.Now()}
	service, k, d := trafficFixture(p, proxy)
	owned := putObserver(t, d, p, "owned", proxy, nil)
	_, e := service.Close(ctx, closeRequest(owned))
	if connect.CodeOf(e) != connect.CodeFailedPrecondition || !strings.Contains(e.Error(), "delete its Pod") {
		t.Fatal("closed an observer of a live proxy", e)
	}
	if r, _ := service.get(ctx, owned); r.value.Closed {
		t.Fatal("refused close was stored")
	}
	// A Pod with the same name but another UID is a different proxy.
	stale := proxyPod("44444444-4444-4444-8444-444444444444")
	replaced := putObserver(t, d, p, "replaced", stale, nil)
	if r, e := service.Close(ctx, closeRequest(replaced)); e != nil || !r.Msg.Closed {
		t.Fatal("owner replaced", r, e)
	}
	ownerless := putObserver(t, d, p, "ownerless", nil, nil)
	if r, e := service.Close(ctx, closeRequest(ownerless)); e != nil || !r.Msg.Closed {
		t.Fatal("ownerless", r, e)
	}
	if e := k.CoreV1().Pods("wafl-system").Delete(ctx, proxy.Name, meta.DeleteOptions{}); e != nil {
		t.Fatal(e)
	}
	if r, e := service.Close(ctx, closeRequest(owned)); e != nil || !r.Msg.Closed || !r.Msg.Draining {
		t.Fatal("owner gone", r, e)
	}
}
