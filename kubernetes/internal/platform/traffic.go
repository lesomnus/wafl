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

// Traffic stores each observer as an Observer owned by the proxy Pod that
// registered it. Only lifecycle facts are stored: registration, draining at
// registration, and closure. Load stays in the proxy; the leader reads it from
// there and records closure once the proxy reports the gate closed with no
// active stream.
type Traffic struct {
	waflconnect.UnimplementedTrafficServiceHandler
	Clients   *Clients
	Namespace string
}

// One observer as stored.
type trafficRecord struct {
	observer *unstructured.Unstructured
	value    *wf.Traffic
	// Open streams a controller released before this one stored along with a
	// closure. Such a closure is not final until a later write clears them.
	active uint32
	// When closure was recorded, in Unix ms; zero while open.
	closedAt int64
	// The execution Pod a placement observer gates.
	namespace, pod, uid string
}

func trafficName(id []byte) string { return "wafl-traffic-" + UUID(id) }

// final is whether every stream the gate admitted has ended. Only then may the
// execution it gates be released.
func (r *trafficRecord) final() bool { return r.value.Closed && r.active == 0 }

func parseID(s string, domain byte) []byte {
	id, e := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	if e != nil || !validID(id, domain) {
		return nil
	}
	return id
}

// newObserver is the Observer Add creates. A placement observer names the
// execution Pod it gates; an activation observer only its App.
func newObserver(namespace string, v *wf.Traffic, tenant, appName, appUID string, pod *core.Pod, owners []meta.OwnerReference) *unstructured.Unstructured {
	labels := map[string]string{Managed: "true", Kind: "traffic", AppUID: appUID}
	app := map[string]any{"uid": appUID}
	if appName != "" {
		app["name"] = appName
	}
	spec := map[string]any{"id": UUID(v.Id), "session": v.Session, "tenant": tenant, "app": app, "activation": v.Activation}
	if pod != nil {
		labels[PodUID] = string(pod.UID)
		spec["placement"] = UUID(v.Placement.GetId())
		spec["pod"] = map[string]any{"namespace": pod.Namespace, "name": pod.Name, "uid": string(pod.UID)}
	}
	o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": Group + "/v1alpha1", "kind": "Observer", "spec": spec}}
	o.SetName(trafficName(v.Id))
	o.SetNamespace(namespace)
	o.SetLabels(labels)
	o.SetOwnerReferences(owners)
	return o
}

// Every status write carries every field. The API server drops status on
// create, so an absent status is a registration that was never updated.
func observerStatus(r *trafficRecord) map[string]any {
	status := map[string]any{"draining": r.value.Draining, "closed": r.value.Closed}
	if r.value.Closed {
		status["closedAt"] = r.closedAt
	}
	return status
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
	status, _, _ := unstructured.NestedMap(o.Object, "status")
	count := func(key string) int64 { n, _, _ := unstructured.NestedInt64(status, key); return max(0, n) }
	v.Draining, _ = status["draining"].(bool)
	v.Closed, _ = status["closed"].(bool)
	r.active = uint32(count("active"))
	if v.Closed {
		// A controller released before this one recorded the time of closure
		// as dateSeen.
		if r.closedAt = max(count("closedAt"), count("dateSeen")); r.closedAt == 0 {
			r.closedAt = o.GetCreationTimestamp().UnixMilli()
		}
	}
	return r, nil
}

func observerRecords(observers []*unstructured.Unstructured) ([]*trafficRecord, error) {
	out := make([]*trafficRecord, 0, len(observers))
	for _, o := range observers {
		r, e := observerRecord(o)
		if e != nil {
			return nil, e
		}
		out = append(out, r)
	}
	return out, nil
}

func (t *Traffic) get(ctx context.Context, id []byte) (*trafficRecord, error) {
	if !validID(id, 13) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid observer ID"))
	}
	o, e := t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace).Get(ctx, trafficName(id), meta.GetOptions{})
	if apierrors.IsNotFound(e) {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("observer not found"))
	}
	if e != nil {
		return nil, rpcError(e)
	}
	return observerRecord(o)
}

// update applies fn to the Observer status and writes it if it changed. The
// first attempt starts from cached when given; a conflict reads the API.
func (t *Traffic) update(ctx context.Context, id []byte, cached *unstructured.Unstructured, fn func(*trafficRecord)) (*trafficRecord, error) {
	if !validID(id, 13) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid observer ID"))
	}
	var result *trafficRecord
	api := t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace)
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		o := cached
		cached = nil
		if o == nil {
			var e error
			if o, e = api.Get(ctx, trafficName(id), meta.GetOptions{}); e != nil {
				return e
			}
		}
		o = o.DeepCopy()
		r, e := observerRecord(o)
		if e != nil {
			return e
		}
		before, active, closedAt := clone(r.value), r.active, r.closedAt
		fn(r)
		result = r
		if proto.Equal(before, r.value) && active == r.active && closedAt == r.closedAt {
			return nil
		}
		if e = unstructured.SetNestedField(o.Object, observerStatus(r), "status"); e != nil {
			return e
		}
		_, e = api.UpdateStatus(ctx, o, meta.UpdateOptions{})
		return e
	})
	if apierrors.IsNotFound(err) {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("observer not found"))
	}
	return result, err
}

// closeRecord records that every stream of the gate has ended. Closure is
// irreversible; a final record is left as it is.
func closeRecord(r *trafficRecord) {
	if r.final() {
		return
	}
	r.value.Closed, r.active, r.closedAt = true, 0, time.Now().UnixMilli()
}

// create persists a registration. A retried Add finds the stored record and
// must carry the same identity.
func (t *Traffic) create(ctx context.Context, o *unstructured.Unstructured, v *wf.Traffic, same func(*wf.Traffic) bool) (*wf.Traffic, error) {
	_, e := t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace).Create(ctx, o, meta.CreateOptions{})
	if e == nil {
		return v, nil
	}
	if !apierrors.IsAlreadyExists(e) {
		return nil, rpcError(e)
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

func (t *Traffic) pod(ctx context.Context, namespace, name, uid string) (*core.Pod, error) {
	p, e := t.Clients.Kube.CoreV1().Pods(namespace).Get(ctx, name, meta.GetOptions{})
	if e != nil {
		return nil, e
	}
	if string(p.UID) != uid {
		return nil, apierrors.NewNotFound(core.Resource("pods"), name)
	}
	return p, nil
}

// errNoProxyPod refuses a registration that names no proxy Pod. Only the
// leader closes observers, from the statistics of the Pod that owns them, so
// an observer without an owner could never be closed.
var errNoProxyPod = errors.New("observer registration requires the proxy Pod identity: set WAFL_POD_NAME and WAFL_POD_UID on the proxy from the downward API")

// owner verifies the proxy Pod named in a registration from the API; every
// replica serves Add and only the leader caches system Pods.
func (t *Traffic) owner(ctx context.Context, name, uid string) ([]meta.OwnerReference, error) {
	if name == "" && uid == "" {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errNoProxyPod)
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
		return t.addActivation(ctx, r, owners)
	}
	pods, err := t.Clients.Kube.CoreV1().Pods("").List(ctx, meta.ListOptions{LabelSelector: Placement + "=" + UUID(placement)})
	if err != nil {
		return nil, rpcError(err)
	}
	if len(pods.Items) != 1 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("execution no longer accepts observers"))
	}
	p := &pods.Items[0]
	v := &wf.Traffic{Id: id, Session: session, Tenant: &wf.Tenant{Id: ID(1, p.Namespace)}, Placement: &wf.Placement{Id: placement}, App: &wf.App{Id: ID(10, p.Labels[AppUID])}, ProxyPod: m.ProxyPod, ProxyPodUid: m.ProxyPodUid}
	v, err = t.create(ctx, newObserver(t.Namespace, v, p.Namespace, "", p.Labels[AppUID], p, owners), v, func(old *wf.Traffic) bool {
		return old.Session == session && UUID(old.Placement.GetId()) == UUID(placement)
	})
	if err != nil {
		return nil, err
	}
	// Persist registration BEFORE a fresh Pod read. Deletion first stops new
	// admissions, then lists registrations; neither side can miss an admitted gate.
	// The read goes to the API: an informer cache may predate the deletion.
	p, err = t.pod(ctx, p.Namespace, p.Name, string(p.UID))
	if apierrors.IsNotFound(err) || err == nil && !ready(p) {
		var stored *trafficRecord
		if stored, err = t.update(ctx, id, nil, func(r *trafficRecord) { r.value.Draining = true }); err == nil {
			v = stored.value
		}
	}
	if err != nil {
		return nil, rpcError(err)
	}
	return connect.NewResponse(v), nil
}

// addActivation registers a proxy's cold-start requests for an App. An
// activation observer never authorizes an upstream connection; the placement
// observer must be admitted before this one closes. Each proxy bounds the
// requests it queues behind it (scaling.waiting) and reports how many wait.
func (t *Traffic) addActivation(ctx context.Context, r *connect.Request[wf.TrafficAddRequest], owners []meta.OwnerReference) (*connect.Response[wf.Traffic], error) {
	api := &AppAPI{Clients: t.Clients}
	ns, err := api.tenant(ctx, r.Header())
	if err != nil {
		return nil, err
	}
	a, err := api.get(ctx, ns, r.Msg.App)
	if err != nil {
		return nil, err
	}
	spec, err := decodeApp(a)
	if err != nil {
		return nil, err
	}
	if a.GetDeletionTimestamp() != nil || spec.Scaling == nil && spec.Replicas == 0 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("App is suspended or deleting"))
	}
	v := &wf.Traffic{Id: r.Msg.GetId(), Session: r.Msg.GetSession(), Tenant: &wf.Tenant{Id: ID(1, ns)}, App: &wf.App{Id: ID(10, string(a.GetUID()))}, Activation: true, ProxyPod: r.Msg.ProxyPod, ProxyPodUid: r.Msg.ProxyPodUid}
	v, err = t.create(ctx, newObserver(t.Namespace, v, ns, a.GetName(), string(a.GetUID()), nil, owners), v, func(old *wf.Traffic) bool {
		return old.Session == v.Session && old.Activation && UUID(old.App.GetId()) == UUID(v.App.Id)
	})
	if err != nil {
		return nil, err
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

// Report is kept for one release, for proxies released before the leader read
// their statistics: such a proxy keeps a gate, and reports it every 500ms,
// until a response says it is closed. Only a report of a closed gate without
// active streams is stored, as its closure; any other report is answered
// without reading or writing the API.
func (t *Traffic) Report(ctx context.Context, r *connect.Request[wf.TrafficReportRequest]) (*connect.Response[wf.Traffic], error) {
	m := r.Msg
	id := m.GetRef().GetId()
	if !validID(id, 13) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("invalid observer ID"))
	}
	if !m.Closed || m.Active != 0 {
		return connect.NewResponse(&wf.Traffic{Id: id}), nil
	}
	record, e := t.update(ctx, id, nil, closeRecord)
	if e != nil {
		return nil, recordError(e)
	}
	return connect.NewResponse(record.value), nil
}

// errLiveOwner refuses an administrative close of an observer whose proxy
// Pod still exists. That proxy keeps admitting streams under the observer
// until the execution leaves its routes, and closes it itself once they end.
var errLiveOwner = errors.New("the proxy closes its own observers; to release a stuck proxy, delete its Pod")

// Close records an operator's confirmation that an observer and its streams
// ended. The owner Pod is read from the API: a Pod that is terminating still
// serves its streams, and a cache could miss a Pod that exists.
func (t *Traffic) Close(ctx context.Context, r *connect.Request[wf.TrafficCloseRequest]) (*connect.Response[wf.Traffic], error) {
	if !r.Msg.Withdrawn {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("withdrawn confirmation is required"))
	}
	stored, e := t.get(ctx, r.Msg.GetRef().GetId())
	if e != nil {
		return nil, e
	}
	if !stored.final() {
		for _, o := range stored.observer.GetOwnerReferences() {
			if o.APIVersion != "v1" || o.Kind != "Pod" {
				continue
			}
			gone, e := t.ownerGone(ctx, o)
			if e != nil {
				return nil, rpcError(e)
			}
			if !gone {
				return nil, connect.NewError(connect.CodeFailedPrecondition, errLiveOwner)
			}
		}
	}
	record, e := t.update(ctx, r.Msg.GetRef().GetId(), stored.observer, func(r *trafficRecord) {
		r.value.Draining = true
		closeRecord(r)
	})
	if e != nil {
		return nil, recordError(e)
	}
	return connect.NewResponse(record.value), nil
}

// recordError passes RPC errors through and hides API errors.
func recordError(e error) error {
	var c *connect.Error
	if errors.As(e, &c) {
		return e
	}
	return rpcError(e)
}

// list reads Observers from the API.
func (t *Traffic) list(ctx context.Context, selector string) ([]*trafficRecord, error) {
	observers, e := t.Clients.Dynamic.Resource(Observers).Namespace(t.Namespace).List(ctx, meta.ListOptions{LabelSelector: selector})
	if e != nil {
		return nil, e
	}
	o := make([]*unstructured.Unstructured, len(observers.Items))
	for i := range observers.Items {
		o[i] = &observers.Items[i]
	}
	return observerRecords(o)
}

// Pod deletion waits on this, so it lists the API rather than an informer
// cache that may not have seen a registration persisted just before. A proxy
// whose Pod object is gone can never close its observers. That deletion is a
// fact read from the API by UID, unlike an expired heartbeat, so the open
// observers it owned no longer hold the execution. Nothing else releases an
// open observer: while no leader records closures, executions wait.
func (t *Traffic) drained(ctx context.Context, uid string) (bool, error) {
	items, e := t.list(ctx, Kind+"=traffic,"+PodUID+"="+uid)
	if e != nil {
		return false, e
	}
	gone := map[types.UID]bool{}
	for _, r := range items {
		if r.final() {
			continue
		}
		owned := false
		for _, o := range r.observer.GetOwnerReferences() {
			if o.APIVersion != "v1" || o.Kind != "Pod" {
				continue
			}
			if _, seen := gone[o.UID]; !seen {
				if gone[o.UID], e = t.ownerGone(ctx, o); e != nil {
					return false, e
				}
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

// ownerGone reads an owner proxy Pod from the API. It is gone when no Pod
// has its name and UID; a terminating Pod still exists.
func (t *Traffic) ownerGone(ctx context.Context, o meta.OwnerReference) (bool, error) {
	p, e := t.Clients.Kube.CoreV1().Pods(t.Namespace).Get(ctx, o.Name, meta.GetOptions{})
	if apierrors.IsNotFound(e) {
		return true, nil
	}
	if e != nil {
		return false, e
	}
	return p.UID != o.UID, nil
}
func (t *Traffic) all(ctx context.Context, uid string) ([]*trafficRecord, error) {
	return t.list(ctx, Kind+"=traffic,"+AppUID+"="+uid)
}
func trafficValues(items []*trafficRecord) []*wf.Traffic {
	out := make([]*wf.Traffic, len(items))
	for i, r := range items {
		out[i] = r.value
	}
	return out
}
