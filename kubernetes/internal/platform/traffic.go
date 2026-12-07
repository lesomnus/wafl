package platform

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	"github.com/lesomnus/wafl/kubernetes/gen/wafl/waflconnect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
)

const Kind = Group + "/kind"
const PodUID = Group + "/pod"
const Placement = Group + "/placement"

// Traffic stores each observer as an Observer. Components released before
// Observers read only wafl-traffic-* ConfigMaps, so registration and every
// lifecycle transition (draining, closed) is mirrored to a ConfigMap of the
// old format, and readers merge both. Counters are not mirrored: a reader of
// the old format only needs to know whether the gate is open.
type Traffic struct {
	waflconnect.UnimplementedTrafficServiceHandler
	Clients   *Clients
	Namespace string
}

// One observer as stored: an Observer, its legacy ConfigMap, or both.
type trafficRecord struct {
	observer *unstructured.Unstructured
	legacy   *core.ConfigMap
	value    *wf.Traffic
	// Set by fn of update when the change is not to be stored.
	transient bool
	// The execution Pod a placement observer gates.
	namespace, pod, uid string
}

func trafficName(id []byte) string { return "wafl-traffic-" + UUID(id) }
func trafficValue(cm *core.ConfigMap) (*wf.Traffic, error) {
	var t wf.Traffic
	err := protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal([]byte(cm.Data["value"]), &t)
	return &t, err
}

// Older readers reject unknown JSON fields, so the legacy value never carries
// a field they do not know.
func trafficData(t *wf.Traffic) string {
	t = clone(t)
	t.ProxyPod, t.ProxyPodUid = "", ""
	b, _ := protojson.Marshal(t)
	return string(b)
}
func final(v *wf.Traffic) bool { return v.Closed && v.Active == 0 }
func parseID(s string, domain byte) []byte {
	id, e := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	if e != nil || !validID(id, domain) {
		return nil
	}
	return id
}

// legacyRecord is the ConfigMap an older reader recognizes. The Observer is
// derived from it, so both carry the same labels and owner.
func legacyRecord(namespace string, v *wf.Traffic, labels, data map[string]string, owners []meta.OwnerReference) *core.ConfigMap {
	data["value"] = trafficData(v)
	return &core.ConfigMap{ObjectMeta: meta.ObjectMeta{Name: trafficName(v.Id), Namespace: namespace, Labels: labels, OwnerReferences: owners}, Data: data}
}
func observerObject(cm *core.ConfigMap, v *wf.Traffic) *unstructured.Unstructured {
	app := map[string]any{"uid": cm.Labels[AppUID]}
	if cm.Data["app"] != "" {
		app["name"] = cm.Data["app"]
	}
	spec := map[string]any{"id": UUID(v.Id), "session": v.Session, "tenant": cm.Data["namespace"], "app": app, "activation": v.Activation}
	if cm.Data["pod"] != "" {
		spec["placement"] = UUID(v.Placement.GetId())
		spec["pod"] = map[string]any{"namespace": cm.Data["namespace"], "name": cm.Data["pod"], "uid": cm.Labels[PodUID]}
	}
	o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": Group + "/v1alpha1", "kind": "Observer", "spec": spec}}
	o.SetName(cm.Name)
	o.SetNamespace(cm.Namespace)
	o.SetLabels(cm.Labels)
	o.SetOwnerReferences(cm.OwnerReferences)
	return o
}

// Every status write carries every field. The API server drops status on
// create, so an absent status is a registration that was never updated.
// The counters are transitional. For an observer owned by a proxy Pod they
// are a snapshot taken at its last lifecycle transition; the leader pulls the
// live values from the proxy.
func observerStatus(v *wf.Traffic) map[string]any {
	return map[string]any{"draining": v.Draining, "closed": v.Closed, "sequence": int64(v.Sequence), "active": int64(v.Active), "started": int64(v.Started), "busyMs": int64(v.BusyMs), "dateSeen": int64(v.DateSeen)}
}
func observerRecord(o *unstructured.Unstructured) (*trafficRecord, error) {
	spec, _, _ := unstructured.NestedMap(o.Object, "spec")
	text := func(m map[string]any, key string) string { s, _ := m[key].(string); return s }
	app, _ := spec["app"].(map[string]any)
	pod, _ := spec["pod"].(map[string]any)
	activation, _ := spec["activation"].(bool)
	v := &wf.Traffic{Id: parseID(text(spec, "id"), 13), Session: text(spec, "session"), Tenant: &wf.Tenant{Id: ID(1, text(spec, "tenant"))}, App: &wf.App{Id: ID(10, text(app, "uid"))}, Activation: activation}
	if v.Id == nil || text(app, "uid") == "" {
		return nil, fmt.Errorf("invalid observer %s", o.GetName())
	}
	if p := text(spec, "placement"); p != "" {
		if v.Placement = (&wf.Placement{Id: parseID(p, 11)}); v.Placement.Id == nil {
			return nil, fmt.Errorf("invalid observer %s", o.GetName())
		}
	}
	for _, owner := range o.GetOwnerReferences() {
		if owner.APIVersion == "v1" && owner.Kind == "Pod" {
			v.ProxyPod, v.ProxyPodUid = owner.Name, string(owner.UID)
		}
	}
	r := &trafficRecord{observer: o, value: v, namespace: text(pod, "namespace"), pod: text(pod, "name"), uid: text(pod, "uid")}
	status, found, _ := unstructured.NestedMap(o.Object, "status")
	if !found {
		v.DateSeen = uint64(max(0, o.GetCreationTimestamp().UnixMilli()))
		if v.Activation {
			v.Active, v.Started = 1, 1
		}
		return r, nil
	}
	count := func(key string) uint64 { n, _, _ := unstructured.NestedInt64(status, key); return uint64(max(0, n)) }
	v.Draining, _ = status["draining"].(bool)
	v.Closed, _ = status["closed"].(bool)
	v.Sequence, v.Active, v.Started, v.BusyMs, v.DateSeen = count("sequence"), uint32(count("active")), count("started"), count("busyMs"), count("dateSeen")
	return r, nil
}
func legacyTrafficRecord(cm *core.ConfigMap) (*trafficRecord, error) {
	v, e := trafficValue(cm)
	if e != nil {
		return nil, fmt.Errorf("invalid traffic record")
	}
	return &trafficRecord{legacy: cm, value: v, namespace: cm.Data["namespace"], pod: cm.Data["pod"], uid: cm.Labels[PodUID]}, nil
}

// mergeTraffic joins Observers with their legacy ConfigMaps by name. A
// ConfigMap without an Observer was written by an older controller, or is the
// first half of a registration in progress; either way it is a live record.
func mergeTraffic(observers []*unstructured.Unstructured, legacy []*core.ConfigMap) ([]*trafficRecord, error) {
	out := []*trafficRecord{}
	byName := map[string]*trafficRecord{}
	for _, o := range observers {
		r, e := observerRecord(o)
		if e != nil {
			return nil, e
		}
		byName[o.GetName()] = r
		out = append(out, r)
	}
	for _, cm := range legacy {
		l, e := legacyTrafficRecord(cm)
		if e != nil {
			return nil, e
		}
		if r := byName[cm.Name]; r != nil {
			r.join(l)
		} else {
			out = append(out, l)
		}
	}
	return out, nil
}

// join folds in the legacy record of the same observer. An older controller
// may have handled some Reports or the Close; whichever saw the later report
// has the current counters. Closure and draining are irreversible facts from
// the proxy or the fence, so either record establishes them.
func (r *trafficRecord) join(l *trafficRecord) {
	o, v := r.value, l.value
	r.legacy = l.legacy
	merged := clone(o)
	if v.Sequence > o.Sequence {
		merged.Sequence, merged.Active, merged.Started, merged.BusyMs, merged.Closed = v.Sequence, v.Active, v.Started, v.BusyMs, v.Closed
	}
	merged.DateSeen = max(o.DateSeen, v.DateSeen)
	merged.Draining = o.Draining || v.Draining
	if final(o) || final(v) {
		merged.Closed, merged.Active = true, 0
	}
	r.value = merged
}
func (r *trafficRecord) owners() []meta.OwnerReference {
	out := []meta.OwnerReference{}
	if r.observer != nil {
		out = append(out, r.observer.GetOwnerReferences()...)
	}
	if r.legacy != nil {
		out = append(out, r.legacy.OwnerReferences...)
	}
	return out
}

func (t *Traffic) get(ctx context.Context, id []byte) (*trafficRecord, error) {
	if !validID(id, 13) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid observer ID"))
	}
	var r *trafficRecord
	o, e := t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace).Get(ctx, trafficName(id), meta.GetOptions{})
	if e == nil {
		r, e = observerRecord(o)
	}
	if e != nil && !apierrors.IsNotFound(e) {
		return nil, rpcError(e)
	}
	cm, e := t.Clients.Kube.CoreV1().ConfigMaps(t.Namespace).Get(ctx, trafficName(id), meta.GetOptions{})
	if e != nil && !apierrors.IsNotFound(e) {
		return nil, rpcError(e)
	}
	if e == nil {
		l, e := legacyTrafficRecord(cm)
		if e != nil {
			return nil, e
		}
		if r == nil {
			return l, nil
		}
		r.join(l)
	}
	if r == nil {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("observer not found"))
	}
	return r, nil
}

// update applies fn to the Observer status. A record written only by an older
// controller has no Observer and keeps its ConfigMap. The legacy ConfigMap of
// an Observer is written only on a lifecycle transition.
func (t *Traffic) update(ctx context.Context, id []byte, fn func(*trafficRecord) error) (*wf.Traffic, error) {
	if !validID(id, 13) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid observer ID"))
	}
	var result *wf.Traffic
	var mark bool
	api := t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace)
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		mark = false
		o, e := api.Get(ctx, trafficName(id), meta.GetOptions{})
		if apierrors.IsNotFound(e) {
			return t.updateLegacy(ctx, id, fn, &result)
		}
		if e != nil {
			return e
		}
		r, e := observerRecord(o)
		if e != nil {
			return e
		}
		before := clone(r.value)
		if e = fn(r); e != nil {
			return e
		}
		result = r.value
		// A closure acknowledged again is re-marked: the ConfigMap write of the
		// first acknowledgement may have failed after the status write.
		mark = !before.Draining && result.Draining || final(result)
		if r.transient || proto.Equal(before, result) {
			return nil
		}
		if e = unstructured.SetNestedField(o.Object, observerStatus(result), "status"); e != nil {
			return e
		}
		_, e = api.UpdateStatus(ctx, o, meta.UpdateOptions{})
		return e
	})
	if err == nil && mark {
		err = t.mark(ctx, result)
	}
	return result, err
}
func (t *Traffic) updateLegacy(ctx context.Context, id []byte, fn func(*trafficRecord) error, result **wf.Traffic) error {
	cm, e := t.Clients.Kube.CoreV1().ConfigMaps(t.Namespace).Get(ctx, trafficName(id), meta.GetOptions{})
	if apierrors.IsNotFound(e) {
		return connect.NewError(connect.CodeNotFound, errors.New("observer not found"))
	}
	if e != nil {
		return e
	}
	r, e := legacyTrafficRecord(cm)
	if e != nil {
		return e
	}
	if e = fn(r); e != nil {
		return e
	}
	cm.Data["value"] = trafficData(r.value)
	_, e = t.Clients.Kube.CoreV1().ConfigMaps(t.Namespace).Update(ctx, cm, meta.UpdateOptions{})
	*result = r.value
	return e
}

// mark mirrors lifecycle state to the legacy ConfigMap and leaves its counters
// alone. A closed gate is recorded with no active streams, which an older
// reader requires before it lets the execution go.
func (t *Traffic) mark(ctx context.Context, v *wf.Traffic) error {
	api := t.Clients.Kube.CoreV1().ConfigMaps(t.Namespace)
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		cm, e := api.Get(ctx, trafficName(v.Id), meta.GetOptions{})
		if apierrors.IsNotFound(e) {
			// Registration writes the ConfigMap before the Observer. It is gone
			// only once an older controller collected it after closure, or
			// with its owner.
			return nil
		}
		if e != nil {
			return e
		}
		old, e := trafficValue(cm)
		if e != nil {
			return e
		}
		next := clone(old)
		next.Draining = old.Draining || v.Draining
		if final(v) {
			next.Closed, next.Active = true, 0
			next.DateSeen = max(old.DateSeen, v.DateSeen)
		}
		if proto.Equal(old, next) {
			return nil
		}
		cm.Data["value"] = trafficData(next)
		_, e = api.Update(ctx, cm, meta.UpdateOptions{})
		return e
	})
}

// create persists a registration: the legacy ConfigMap first, so a reader of
// either format sees it before the Observer exists, then the Observer. A
// retried Add finds the stored record and must carry the same identity.
func (t *Traffic) create(ctx context.Context, cm *core.ConfigMap, v *wf.Traffic, same func(*wf.Traffic) bool) (*wf.Traffic, error) {
	_, e := t.Clients.Kube.CoreV1().ConfigMaps(t.Namespace).Create(ctx, cm, meta.CreateOptions{})
	exists := apierrors.IsAlreadyExists(e)
	if e != nil && !exists {
		return nil, rpcError(e)
	}
	_, e = t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace).Create(ctx, observerObject(cm, v), meta.CreateOptions{})
	if e != nil && !apierrors.IsAlreadyExists(e) {
		return nil, rpcError(e)
	}
	if !exists && e == nil {
		return v, nil
	}
	r, e := t.get(ctx, v.Id)
	if e != nil {
		return nil, e
	}
	if !same(r.value) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("observer identity differs"))
	}
	return r.value, nil
}

func (t *Traffic) pod(ctx context.Context, r *trafficRecord) (*core.Pod, error) {
	p, e := t.Clients.Kube.CoreV1().Pods(r.namespace).Get(ctx, r.pod, meta.GetOptions{})
	if e != nil {
		return nil, e
	}
	if string(p.UID) != r.uid {
		return nil, apierrors.NewNotFound(core.Resource("pods"), r.pod)
	}
	return p, nil
}

// owner verifies the proxy Pod named in a registration from the API; every
// replica serves Add and only the leader caches system Pods. An older proxy
// names none, and its observers are never collected with a Pod.
func (t *Traffic) owner(ctx context.Context, name, uid string) ([]meta.OwnerReference, error) {
	if name == "" {
		return nil, nil
	}
	p, e := t.Clients.Kube.CoreV1().Pods(t.Namespace).Get(ctx, name, meta.GetOptions{})
	if apierrors.IsNotFound(e) || e == nil && (string(p.UID) != uid || !proxies.Matches(labels.Set(p.Labels))) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unknown proxy Pod"))
	}
	if e != nil {
		return nil, rpcError(e)
	}
	return []meta.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: p.Name, UID: p.UID, BlockOwnerDeletion: Ptr(false)}}, nil
}

var sessionPattern = regexp.MustCompile(`^[A-Za-z0-9-]{1,128}$`)
var podPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?$`)

func (t *Traffic) Add(ctx context.Context, r *connect.Request[wf.TrafficAddRequest]) (*connect.Response[wf.Traffic], error) {
	m := r.Msg
	id := m.GetId()
	placement := m.GetPlacement().GetId()
	session := m.GetSession()
	allowed := true
	m.ProtoReflect().Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		switch f.Name() {
		case "id", "placement", "session", "app", "proxy_pod", "proxy_pod_uid":
		default:
			allowed = false
		}
		return true
	})
	proxy := m.ProxyPod == "" && m.ProxyPodUid == "" || podPattern.MatchString(m.ProxyPod) && sessionPattern.MatchString(m.ProxyPodUid)
	waiting := m.App != nil && m.Placement == nil && validID(m.App.GetId(), 10)
	if !allowed || !proxy || !validID(id, 13) || !(waiting || m.App == nil && validID(placement, 11)) || !sessionPattern.MatchString(session) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid observer identity"))
	}
	owners, err := t.owner(ctx, m.ProxyPod, m.ProxyPodUid)
	if err != nil {
		return nil, err
	}
	if waiting {
		return t.addWaiting(ctx, r, owners)
	}
	pods, err := t.Clients.Kube.CoreV1().Pods("").List(ctx, meta.ListOptions{LabelSelector: Placement + "=" + UUID(placement)})
	if err != nil {
		return nil, rpcError(err)
	}
	if len(pods.Items) != 1 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("execution no longer accepts observers"))
	}
	p := &pods.Items[0]
	v := &wf.Traffic{Id: id, Session: session, Tenant: &wf.Tenant{Id: ID(1, p.Namespace)}, Placement: &wf.Placement{Id: placement}, App: &wf.App{Id: ID(10, p.Labels[AppUID])}, DateSeen: uint64(time.Now().UnixMilli()), ProxyPod: m.ProxyPod, ProxyPodUid: m.ProxyPodUid}
	cm := legacyRecord(t.Namespace, v, map[string]string{Managed: "true", Kind: "traffic", PodUID: string(p.UID), AppUID: p.Labels[AppUID]}, map[string]string{"namespace": p.Namespace, "pod": p.Name}, owners)
	v, err = t.create(ctx, cm, v, func(old *wf.Traffic) bool {
		return old.Session == session && UUID(old.Placement.GetId()) == UUID(placement)
	})
	if err != nil {
		return nil, err
	}
	// Persist registration BEFORE a fresh Pod read. Deletion first stops new
	// admissions, then lists registrations; neither side can miss an admitted gate.
	// The read goes to the API: an informer cache may predate the deletion.
	p, err = t.pod(ctx, &trafficRecord{namespace: p.Namespace, pod: p.Name, uid: string(p.UID)})
	if apierrors.IsNotFound(err) || err == nil && !ready(p) {
		v, err = t.update(ctx, id, func(r *trafficRecord) error { r.value.Draining = true; return nil })
	}
	if err != nil {
		return nil, rpcError(err)
	}
	return connect.NewResponse(v), nil
}
func (t *Traffic) Get(ctx context.Context, r *connect.Request[wf.TrafficGetRequest]) (*connect.Response[wf.Traffic], error) {
	record, e := t.get(ctx, r.Msg.GetRef().GetId())
	if e != nil {
		return nil, e
	}
	v := record.value
	if r.Msg.Select != nil {
		selectFields(v.ProtoReflect(), r.Msg.Select.ProtoReflect())
	}
	return connect.NewResponse(v), nil
}
func (t *Traffic) List(ctx context.Context, r *connect.Request[wf.TrafficListRequest]) (*connect.Response[wf.TrafficListResponse], error) {
	items, e := t.list(ctx, Kind+"=traffic")
	if e != nil {
		return nil, rpcError(e)
	}
	return trafficPage(r.Msg, trafficValues(items))
}

// Report stores counters only for observers without a proxy Pod owner and for
// records only an older controller wrote; the leader cannot reach their
// proxy. The leader pulls the counters of an owned observer from its owner,
// so Report writes that Observer only on a lifecycle transition: draining,
// closed, and closed with no active stream. The counters it reports are
// stored along with the transition, which keeps later reports ordered and a
// closed gate's active streams visible to drain.
func (t *Traffic) Report(ctx context.Context, r *connect.Request[wf.TrafficReportRequest]) (*connect.Response[wf.Traffic], error) {
	m := r.Msg
	v, e := t.update(ctx, m.GetRef().GetId(), func(r *trafficRecord) error {
		v := r.value
		if v.Activation && (m.Active > 1 || m.Started != 1 || m.Closed && m.Active != 0) {
			return connect.NewError(connect.CodeFailedPrecondition, errors.New("waiting observer tracks exactly one request"))
		}
		if m.Sequence <= v.Sequence {
			return nil
		}
		before := clone(v)
		if final(v) {
			return nil
		}
		if m.Started < v.Started || m.BusyMs < v.BusyMs || uint64(m.Active) > m.Started || v.Closed && (!m.Closed || m.Active > v.Active || m.Started != v.Started) {
			return connect.NewError(connect.CodeFailedPrecondition, errors.New("observer counters cannot move backwards"))
		}
		if !v.Activation {
			p, e := t.pod(ctx, r)
			if apierrors.IsNotFound(e) {
				v.Draining = true
			} else if e != nil {
				return e
			} else if !ready(p) {
				v.Draining = true
			}
		}
		v.Sequence = m.Sequence
		v.Active = m.Active
		v.Started = m.Started
		v.BusyMs = m.BusyMs
		v.Closed = m.Closed
		v.DateSeen = uint64(time.Now().UnixMilli())
		r.transient = r.observer != nil && v.ProxyPodUid != "" && before.Draining == v.Draining && before.Closed == v.Closed && !final(v)
		return nil
	})
	if e != nil {
		return nil, e
	}
	return connect.NewResponse(v), nil
}
func (t *Traffic) Close(ctx context.Context, r *connect.Request[wf.TrafficCloseRequest]) (*connect.Response[wf.Traffic], error) {
	if !r.Msg.Withdrawn {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("withdrawn confirmation is required"))
	}
	v, e := t.update(ctx, r.Msg.GetRef().GetId(), func(r *trafficRecord) error {
		r.value.Draining = true
		r.value.Closed = true
		r.value.Active = 0
		return nil
	})
	if e != nil {
		return nil, e
	}
	return connect.NewResponse(v), nil
}

// list reads both formats from the API.
func (t *Traffic) list(ctx context.Context, selector string) ([]*trafficRecord, error) {
	observers, e := t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace).List(ctx, meta.ListOptions{LabelSelector: selector})
	if e != nil {
		return nil, e
	}
	legacy, e := t.Clients.Kube.CoreV1().ConfigMaps(t.Namespace).List(ctx, meta.ListOptions{LabelSelector: selector})
	if e != nil {
		return nil, e
	}
	o := make([]*unstructured.Unstructured, len(observers.Items))
	for i := range observers.Items {
		o[i] = &observers.Items[i]
	}
	cm := make([]*core.ConfigMap, len(legacy.Items))
	for i := range legacy.Items {
		cm[i] = &legacy.Items[i]
	}
	return mergeTraffic(o, cm)
}

// Pod deletion waits on this, so it lists the API rather than an informer
// cache that may not have seen a registration persisted just before. A proxy
// whose Pod object is gone can never close its observers. That deletion is a
// fact read from the API by UID, unlike an expired heartbeat, so the open
// observers it owned no longer hold the execution.
func (t *Traffic) drained(ctx context.Context, uid string) (bool, error) {
	items, e := t.list(ctx, Kind+"=traffic,"+PodUID+"="+uid)
	if e != nil {
		return false, e
	}
	gone := map[types.UID]bool{}
	for _, r := range items {
		if final(r.value) {
			continue
		}
		owned := false
		for _, o := range r.owners() {
			if o.APIVersion != "v1" || o.Kind != "Pod" {
				continue
			}
			if _, seen := gone[o.UID]; !seen {
				p, e := t.Clients.Kube.CoreV1().Pods(t.Namespace).Get(ctx, o.Name, meta.GetOptions{})
				if e != nil && !apierrors.IsNotFound(e) {
					return false, e
				}
				gone[o.UID] = e != nil || p.UID != o.UID
			}
			if owned = true; !gone[o.UID] {
				return false, nil
			}
		}
		if !owned {
			return false, nil
		}
	}
	return true, nil
}
func (t *Traffic) all(ctx context.Context, uid string) ([]*wf.Traffic, error) {
	items, e := t.list(ctx, Kind+"=traffic,"+AppUID+"="+uid)
	if e != nil {
		return nil, e
	}
	return trafficValues(items), nil
}
func trafficValues(items []*trafficRecord) []*wf.Traffic {
	out := make([]*wf.Traffic, len(items))
	for i, r := range items {
		out[i] = r.value
	}
	return out
}
