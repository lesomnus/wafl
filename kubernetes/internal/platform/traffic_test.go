package platform

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	"google.golang.org/protobuf/encoding/protojson"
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

// legacyValue parses the marker as a reader released before Observers does:
// unknown fields are rejected.
func legacyValue(t *testing.T, k *fake.Clientset, id []byte) *wf.Traffic {
	t.Helper()
	cm, e := k.CoreV1().ConfigMaps("wafl-system").Get(context.Background(), trafficName(id), meta.GetOptions{})
	if e != nil {
		t.Fatal(e)
	}
	var v wf.Traffic
	if e = protojson.Unmarshal([]byte(cm.Data["value"]), &v); e != nil {
		t.Fatal("an older reader cannot parse the legacy marker", e)
	}
	return &v
}

// oldDrained is the check of a node released before Observers.
func oldDrained(t *testing.T, k *fake.Clientset, uid types.UID) bool {
	t.Helper()
	items, e := k.CoreV1().ConfigMaps("wafl-system").List(context.Background(), meta.ListOptions{LabelSelector: Kind + "=traffic," + PodUID + "=" + string(uid)})
	if e != nil {
		t.Fatal(e)
	}
	for _, cm := range items.Items {
		var v wf.Traffic
		if e = protojson.Unmarshal([]byte(cm.Data["value"]), &v); e != nil {
			t.Fatal(e)
		}
		if !v.Closed || v.Active != 0 {
			return false
		}
	}
	return true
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
func legacyWrites(k *fake.Clientset) int {
	n := 0
	for _, a := range k.Actions() {
		if a.GetResource().Resource == "configmaps" && (a.GetVerb() == "create" || a.GetVerb() == "update") {
			n++
		}
	}
	return n
}

// The Observer of a proxy Pod and its legacy ConfigMap only change on
// registration, draining and closure, and an older node reads it correctly.
func TestLegacyMarkerFollowsLifecycleOnly(t *testing.T) {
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
	if oldDrained(t, k, p.UID) || legacyWrites(k) != 1 {
		t.Fatal("registration is not visible to an older node")
	}
	for n := uint64(1); n <= 3; n++ {
		if _, e = service.Report(ctx, report(id, n, 1, 1, 500*n, false)); e != nil {
			t.Fatal(e)
		}
	}
	if legacyWrites(k) != 1 {
		t.Fatalf("Report wrote the legacy ConfigMap %d times", legacyWrites(k)-1)
	}
	// The leader pulls the counters of an owned observer from its proxy.
	if n := observerWrites(d); n != 0 {
		t.Fatalf("Report of an owned open observer wrote it %d times", n)
	}
	if v := legacyValue(t, k, id); v.BusyMs != 0 || v.Closed {
		t.Fatal("legacy counters changed", v)
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || done || oldDrained(t, k, p.UID) {
		t.Fatal("open gate allowed reuse", e)
	}
	// Closing with a stream still active is not yet a lifecycle fact for the node.
	if _, e = service.Report(ctx, report(id, 4, 1, 1, 2000, true)); e != nil {
		t.Fatal(e)
	}
	if legacyWrites(k) != 1 || oldDrained(t, k, p.UID) {
		t.Fatal("closed gate with an active stream changed the legacy marker")
	}
	o, _ = d.Resource(Observers).Namespace("wafl-system").Get(ctx, trafficName(id), meta.GetOptions{})
	if active, _, _ := unstructured.NestedInt64(o.Object, "status", "active"); active != 1 || observerWrites(d) != 1 {
		t.Fatal("closure with an active stream was not stored with its streams", o.Object["status"])
	}
	// Streams ending after closure are no transition until the last one.
	if _, e = service.Report(ctx, report(id, 5, 1, 1, 2050, true)); e != nil || observerWrites(d) != 1 {
		t.Fatal("unchanged lifecycle wrote the Observer", e)
	}
	if _, e = service.Report(ctx, report(id, 6, 0, 1, 2100, true)); e != nil {
		t.Fatal(e)
	}
	if observerWrites(d) != 2 || legacyWrites(k) != 2 || !oldDrained(t, k, p.UID) {
		t.Fatal("closure did not reach an older node")
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || !done {
		t.Fatal("closed gate did not allow cleanup", e)
	}
}

// Records written by an older controller have no Observer. They are read,
// reported and closed as before.
func TestLegacyOnlyRecordsAreRead(t *testing.T) {
	ctx := context.Background()
	p := execution()
	service, k, _ := trafficFixture(p)
	id := ID(13, "old")
	v := &wf.Traffic{Id: id, Session: "gateway", Tenant: &wf.Tenant{Id: ID(1, "demo")}, Placement: &wf.Placement{Id: placementID(p)}, App: &wf.App{Id: ID(10, p.Labels[AppUID])}, DateSeen: uint64(time.Now().UnixMilli())}
	cm := legacyRecord("wafl-system", v, map[string]string{Managed: "true", Kind: "traffic", PodUID: string(p.UID), AppUID: p.Labels[AppUID]}, map[string]string{"namespace": p.Namespace, "pod": p.Name}, nil)
	if _, e := k.CoreV1().ConfigMaps("wafl-system").Create(ctx, cm, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || done {
		t.Fatal("legacy record ignored", e)
	}
	if all, e := service.all(ctx, p.Labels[AppUID]); e != nil || len(all) != 1 {
		t.Fatal("legacy record missing from App traffic", e)
	}
	if got, e := service.Get(ctx, connect.NewRequest(&wf.TrafficGetRequest{Ref: &wf.TrafficRef{Key: &wf.TrafficRef_Id{Id: id}}})); e != nil || got.Msg.Session != "gateway" {
		t.Fatal("legacy record not served", e)
	}
	if _, e := service.Report(ctx, report(id, 1, 1, 1, 100, false)); e != nil {
		t.Fatal(e)
	}
	if v := legacyValue(t, k, id); v.BusyMs != 100 {
		t.Fatal("legacy record did not take the report", v)
	}
	if _, e := service.Close(ctx, connect.NewRequest(&wf.TrafficCloseRequest{Ref: &wf.TrafficRef{Key: &wf.TrafficRef_Id{Id: id}}, Withdrawn: true})); e != nil {
		t.Fatal(e)
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || !done {
		t.Fatal("closed legacy record held the execution", e)
	}
}

// With both records present either one may carry the later facts: an older
// controller may have taken Reports or the Close, or a marker write failed.
func TestObserverAndLegacyRecordsMerge(t *testing.T) {
	ctx := context.Background()
	p := execution()
	service, k, d := trafficFixture(p)
	id := ID(13, "both")
	if _, e := service.Add(ctx, addRequest(id, p, nil)); e != nil {
		t.Fatal(e)
	}
	if _, e := service.Report(ctx, report(id, 1, 1, 1, 100, false)); e != nil {
		t.Fatal(e)
	}
	// An older controller takes a later report.
	cm, _ := k.CoreV1().ConfigMaps("wafl-system").Get(ctx, trafficName(id), meta.GetOptions{})
	v := legacyValue(t, k, id)
	v.Sequence, v.Active, v.Started, v.BusyMs = 2, 2, 2, 700
	cm.Data["value"] = trafficData(v)
	if _, e := k.CoreV1().ConfigMaps("wafl-system").Update(ctx, cm, meta.UpdateOptions{}); e != nil {
		t.Fatal(e)
	}
	all, e := service.all(ctx, p.Labels[AppUID])
	if e != nil || len(all) != 1 || all[0].BusyMs != 700 || all[0].Active != 2 {
		t.Fatal("merged record lost the later report", all, e)
	}
	// The Observer is closed but the marker write was lost.
	o, _ := d.Resource(Observers).Namespace("wafl-system").Get(ctx, trafficName(id), meta.GetOptions{})
	closed := &wf.Traffic{Sequence: 3, Started: 2, BusyMs: 800, Closed: true, Draining: true}
	_ = unstructured.SetNestedField(o.Object, observerStatus(closed), "status")
	if _, e = d.Resource(Observers).Namespace("wafl-system").UpdateStatus(ctx, o, meta.UpdateOptions{}); e != nil {
		t.Fatal(e)
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || !done || oldDrained(t, k, p.UID) {
		t.Fatal("closure is not read from the Observer", e)
	}
	// The proxy acknowledges again and the marker follows.
	if _, e = service.Report(ctx, report(id, 4, 0, 2, 800, true)); e != nil {
		t.Fatal(e)
	}
	if !oldDrained(t, k, p.UID) {
		t.Fatal("repeated closure did not repair the legacy marker")
	}
	// An older controller closes a gate whose Observer stays open.
	other := ID(13, "closed-elsewhere")
	if _, e = service.Add(ctx, addRequest(other, p, nil)); e != nil {
		t.Fatal(e)
	}
	cm, _ = k.CoreV1().ConfigMaps("wafl-system").Get(ctx, trafficName(other), meta.GetOptions{})
	v = legacyValue(t, k, other)
	v.Closed, v.Active, v.Draining = true, 0, true
	cm.Data["value"] = trafficData(v)
	if _, e = k.CoreV1().ConfigMaps("wafl-system").Update(ctx, cm, meta.UpdateOptions{}); e != nil {
		t.Fatal(e)
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || !done {
		t.Fatal("closure recorded by an older controller is ignored", e)
	}
}

// The proxy Pod owns its observers. Its deletion is read from the API by UID
// and releases the executions it observed; an unverified owner is refused.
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
	id := ID(13, "owned")
	if _, e := service.Add(ctx, addRequest(id, p, proxy)); e != nil {
		t.Fatal(e)
	}
	o, _ := d.Resource(Observers).Namespace("wafl-system").Get(ctx, trafficName(id), meta.GetOptions{})
	cm, _ := k.CoreV1().ConfigMaps("wafl-system").Get(ctx, trafficName(id), meta.GetOptions{})
	for _, owners := range [][]meta.OwnerReference{o.GetOwnerReferences(), cm.OwnerReferences} {
		if len(owners) != 1 || owners[0].Kind != "Pod" || owners[0].UID != proxy.UID || owners[0].BlockOwnerDeletion == nil || *owners[0].BlockOwnerDeletion || owners[0].Controller != nil {
			t.Fatal("record is not owned by the proxy Pod", owners)
		}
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
	// An older proxy names no Pod; its observer is never released this way.
	if _, e := service.Add(ctx, addRequest(ID(13, "unowned"), p, nil)); e != nil {
		t.Fatal(e)
	}
	if done, e := service.drained(ctx, string(p.UID)); e != nil || done {
		t.Fatal("unowned open gate allowed reuse", e)
	}
}

// The leader collects acknowledged records of both formats after retention,
// and never an open one.
func TestReapCollectsAcknowledgedTraffic(t *testing.T) {
	ctx := context.Background()
	kube := fake.NewClientset()
	c := &Controller{Clients: &Clients{Kube: kube, Dynamic: fakeDynamic()}, Namespace: "wafl-system"}
	c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
	cached(t, c, true)
	old := uint64(time.Now().Add(-time.Hour).UnixMilli())
	put := func(name string, observer, legacy bool, v *wf.Traffic) {
		v.Id, v.Session, v.DateSeen = ID(13, name), "gateway", old
		v.App = &wf.App{Id: ID(10, "app")}
		cm := waitingRecord(c.Namespace, "demo", "example", "app", v, nil)
		if legacy {
			if _, e := kube.CoreV1().ConfigMaps(c.Namespace).Create(ctx, cm, meta.CreateOptions{}); e != nil {
				t.Fatal(e)
			}
		}
		if observer {
			o := observerObject(cm, v)
			_ = unstructured.SetNestedField(o.Object, observerStatus(v), "status")
			if _, e := c.Clients.Dynamic.Resource(Observers).Namespace(c.Namespace).Create(ctx, o, meta.CreateOptions{}); e != nil {
				t.Fatal(e)
			}
		}
	}
	put("both", true, true, &wf.Traffic{Closed: true})
	put("legacy", false, true, &wf.Traffic{Closed: true})
	put("open", true, true, &wf.Traffic{Active: 1, Started: 1})
	eventually(t, "caches did not see the records", func() bool {
		items, _ := c.cache.traffic(labels.Set{Kind: "traffic"})
		return len(items) == 3
	})
	if e := c.reap(ctx); e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"both", "legacy", "open"} {
		_, oe := c.Clients.Dynamic.Resource(Observers).Namespace(c.Namespace).Get(ctx, trafficName(ID(13, name)), meta.GetOptions{})
		_, ce := kube.CoreV1().ConfigMaps(c.Namespace).Get(ctx, trafficName(ID(13, name)), meta.GetOptions{})
		kept := name == "open"
		if kept != (ce == nil) || name != "legacy" && kept != (oe == nil) || !kept && (!apierrors.IsNotFound(ce) || name == "both" && !apierrors.IsNotFound(oe)) {
			t.Fatalf("%s: observer %v, legacy %v", name, oe, ce)
		}
	}
}
