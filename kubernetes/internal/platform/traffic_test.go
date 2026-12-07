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
	putObserver(t, d, p, "recent", nil, map[string]any{"draining": false, "closed": true, "closedAt": recent})
	putObserver(t, d, p, "open", nil, nil)
	eventually(t, "caches did not see the records", func() bool {
		items, _ := c.cache.traffic(labels.Set{Kind: "traffic"})
		return len(items) == 3
	})
	if e := c.reap(ctx); e != nil {
		t.Fatal(e)
	}
	for name, kept := range map[string]bool{"closed": false, "recent": true, "open": true} {
		_, e := d.Resource(Observers).Namespace(c.Namespace).Get(ctx, trafficName(ID(13, name)), meta.GetOptions{})
		if kept != (e == nil) || !kept && !apierrors.IsNotFound(e) {
			t.Fatalf("%s: %v", name, e)
		}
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
	if e := k.CoreV1().Pods("wafl-system").Delete(ctx, proxy.Name, meta.DeleteOptions{}); e != nil {
		t.Fatal(e)
	}
	if r, e := service.Close(ctx, closeRequest(owned)); e != nil || !r.Msg.Closed || !r.Msg.Draining {
		t.Fatal("owner gone", r, e)
	}
}
