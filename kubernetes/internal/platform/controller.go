package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/lesomnus/wafl/kubernetes/gen/wafl/waflconnect"
	"google.golang.org/protobuf/encoding/protojson"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	discovery "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/workqueue"
)

type Controller struct {
	Clients                             *Clients
	Namespace, Listen, Identity, Assets string
	Traffic                             *Traffic
	RunnerTimeout                       time.Duration
	RunnerParallel                      int
	samples                             map[types.UID]scaleState
	stats                               scraper           // leader only
	leading                             int64             // unix ms this replica started leading
	absent                              map[string]string // source Secret version known to lack a key
	cache                               *caches
	ready                               atomic.Bool
	queue                               workqueue.TypedRateLimitingInterface[string]
	// Previews: registry readings and the last decision per App. The mutex is
	// for the readings, which finish outside the reconciliation worker.
	previewMu     sync.Mutex
	readings      map[types.UID]*reading
	previewStates map[types.UID]previewState
	registry      *registry
	now           func() time.Time // tests only; nil means time.Now
	previewInline bool             // tests only: read the registry before returning
}

// The queue holds App keys ("namespace/name") and this key for the work that
// spans Apps: reaping lost runners and collecting unused secret snapshots.
const sweep = ""

// One worker keeps reconciliation sequential, as the former tick loop was.
func (c *Controller) run(ctx context.Context) {
	if !c.cache.lead(ctx) {
		return
	}
	c.watch()
	c.leading = time.Now().UnixMilli()
	go c.pull(ctx)
	c.queue.Add(sweep)
	go func() { <-ctx.Done(); c.queue.ShutDown() }()
	for c.next(ctx) {
	}
}
func (c *Controller) next(ctx context.Context) bool {
	key, quit := c.queue.Get()
	if quit {
		return false
	}
	defer c.queue.Done(key)
	after, e := time.Second, error(nil)
	if key == sweep {
		e = c.sweep(ctx)
	} else {
		after, e = c.reconcile(ctx, key)
	}
	if e != nil && !apierrors.IsConflict(e) {
		slog.Error("reconcile", "key", key, "error", e)
	}
	if e != nil && key != sweep {
		c.queue.AddRateLimited(key)
		return true
	}
	c.queue.Forget(key)
	if after > 0 {
		c.queue.AddAfter(key, after)
	}
	return true
}
func (c *Controller) sweep(ctx context.Context) error {
	for uid := range c.samples {
		if found, _ := c.cache.apps.GetIndexer().ByIndex("uid", string(uid)); len(found) == 0 {
			delete(c.samples, uid)
		}
	}
	c.previewMu.Lock()
	for uid := range c.previewStates {
		if found, _ := c.cache.apps.GetIndexer().ByIndex("uid", string(uid)); len(found) == 0 {
			delete(c.previewStates, uid)
			delete(c.readings, uid)
		}
	}
	c.previewMu.Unlock()
	return errors.Join(c.reap(ctx), c.collectSnapshots(ctx))
}

// Reconcile one App. Apps claim routes in creation order, so every earlier App
// is decoded to know whether this one keeps its domain and TCP listeners. A
// scaled App is evaluated again after a second; the scaling windows are time based.
func (c *Controller) reconcile(ctx context.Context, key string) (time.Duration, error) {
	list := c.activeApps()
	domains := map[string]bool{}
	ports := map[uint32]bool{}
	for index := range list {
		a := &list[index]
		spec, e := decodeApp(a)
		claimed := e == nil && claimRoutes(spec, domains, ports)
		if a.GetNamespace()+"/"+a.GetName() != key {
			continue
		}
		// Previews are followed whether or not this App itself is being served.
		again := time.Duration(0)
		if e == nil {
			again = c.previews(ctx, a, spec)
		}
		var d *apps.Deployment
		if e == nil && !claimed {
			e = errors.New("domain or TCP listener is already assigned to another App")
		} else if e == nil {
			d, _, e = c.reconcileDeployment(ctx, a)
		}
		if apierrors.IsConflict(e) {
			// The cache had not seen the latest Deployment yet; this is no rejection.
			return 0, e
		}
		if e != nil {
			return time.Second, c.status(ctx, a, nil, e)
		}
		var errs []error
		if e = c.endpoints(ctx, a, d); e != nil {
			errs = append(errs, fmt.Errorf("publish endpoints: %w", e))
		}
		if e = c.scale(ctx, a, d); e != nil {
			errs = append(errs, fmt.Errorf("scale: %w", e))
		}
		if e = c.status(ctx, a, d, nil); e != nil {
			errs = append(errs, fmt.Errorf("write status: %w", e))
		}
		after := again
		if spec.Scaling != nil {
			after = time.Second
		}
		return after, errors.Join(errs...)
	}
	return 0, nil
}
func orderApps(items []unstructured.Unstructured) {
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i].GetCreationTimestamp(), items[j].GetCreationTimestamp()
		if a.Equal(&b) {
			return string(items[i].GetUID()) < string(items[j].GetUID())
		}
		return a.Before(&b)
	})
}
func (c *Controller) status(ctx context.Context, a *unstructured.Unstructured, d *apps.Deployment, err error) error {
	status := map[string]any{"observedGeneration": a.GetGeneration(), "desired": int64(0), "ready": int64(0), "revision": int64(0)}
	accepted, readyValue, reason, message := "True", "False", "Progressing", "waiting for ready executions"
	if err != nil {
		accepted, reason, message = "False", "Rejected", err.Error()
	} else if d != nil {
		status["deployment"], status["service"] = d.Name, d.Name
		status["desired"] = int64(*d.Spec.Replicas)
		status["ready"] = int64(d.Status.ReadyReplicas)
		status["revision"] = d.Generation
		if d.Status.ObservedGeneration >= d.Generation && d.Status.UpdatedReplicas == *d.Spec.Replicas && d.Status.Replicas == *d.Spec.Replicas && d.Status.AvailableReplicas >= *d.Spec.Replicas {
			readyValue, reason, message = "True", "Available", "desired executions are available"
			if *d.Spec.Replicas == 0 {
				reason, message = "ScaledToZero", "first request activates the App"
				if _, found, _ := unstructured.NestedMap(a.Object, "spec", "scaling"); !found {
					reason, message = "Suspended", "App has zero fixed replicas"
				}
			}
		}
	}
	conditions := []any{}
	for _, v := range []struct{ kind, value string }{{"Accepted", accepted}, {"Ready", readyValue}} {
		date := time.Now().UTC().Format(time.RFC3339)
		old, _, _ := unstructured.NestedSlice(a.Object, "status", "conditions")
		for _, entry := range old {
			m := entry.(map[string]any)
			if m["type"] == v.kind && m["status"] == v.value && m["reason"] == reason {
				date, _ = m["lastTransitionTime"].(string)
			}
		}
		conditions = append(conditions, map[string]any{"type": v.kind, "status": v.value, "reason": reason, "message": message, "observedGeneration": a.GetGeneration(), "lastTransitionTime": date})
	}
	c.previewMu.Lock()
	previews, known := c.previewStates[a.GetUID()]
	c.previewMu.Unlock()
	if !known {
		// Not decided by this leader yet: the stored table is the record of when
		// each tag changed and must survive a status write.
		previews.entries = statusPreviews(a)
		for _, entry := range oldConditions(a) {
			if entry["type"] == "Previews" {
				conditions = append(conditions, entry)
			}
		}
	} else if _, declared, _ := unstructured.NestedMap(a.Object, "spec", "previews"); declared {
		value, reason, message := "True", "Read", "the registry tags are followed"
		if previews.message != "" {
			value, reason, message = "False", "Unavailable", previews.message
		}
		date := time.Now().UTC().Format(time.RFC3339)
		for _, m := range oldConditions(a) {
			if m["type"] == "Previews" && m["status"] == value && m["reason"] == reason {
				date, _ = m["lastTransitionTime"].(string)
			}
		}
		conditions = append(conditions, map[string]any{"type": "Previews", "status": value, "reason": reason, "message": message, "observedGeneration": a.GetGeneration(), "lastTransitionTime": date})
	}
	if len(previews.entries) > 0 {
		status["previews"] = previews.entries
	}
	status["conditions"] = conditions
	old, _ := json.Marshal(a.Object["status"])
	next, _ := json.Marshal(status)
	if string(old) == string(next) {
		return nil
	}
	copy := a.DeepCopy()
	copy.Object["status"] = status
	_, e := c.Clients.Dynamic.Resource(Apps).Namespace(a.GetNamespace()).UpdateStatus(ctx, copy, meta.UpdateOptions{})
	return e
}
func oldConditions(a *unstructured.Unstructured) []map[string]any {
	out := []map[string]any{}
	old, _, _ := unstructured.NestedSlice(a.Object, "status", "conditions")
	for _, entry := range old {
		if m, ok := entry.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}
func (c *Controller) endpoints(ctx context.Context, a *unstructured.Unstructured, d *apps.Deployment) error {
	service := &core.Service{ObjectMeta: meta.ObjectMeta{Name: d.Name, Namespace: a.GetNamespace(), Labels: map[string]string{Managed: "true", AppUID: string(a.GetUID())}, OwnerReferences: []meta.OwnerReference{owner(a)}}, Spec: core.ServiceSpec{Ports: []core.ServicePort{{Name: "app", Port: 80, TargetPort: intstr.FromInt(80)}}}}
	spec, err := decodeApp(a)
	if err != nil {
		return err
	}
	if len(spec.Listeners) > 0 {
		service.Spec.Ports = nil
		ss, _ := sockets(spec.Manifest)
		for _, listener := range spec.Listeners {
			for _, socket := range ss {
				if socket.Name == listener.Socket {
					service.Spec.Ports = append(service.Spec.Ports, core.ServicePort{Name: socket.Name, Port: int32(socket.Port), TargetPort: intstr.FromInt32(int32(listener.Port))})
				}
			}
		}
	}
	for i := range service.Spec.Ports {
		service.Spec.Ports[i].Protocol = core.ProtocolTCP
	}
	services := c.Clients.Kube.CoreV1().Services(a.GetNamespace())
	old, e := c.cache.services.Services(a.GetNamespace()).Get(service.Name)
	if apierrors.IsNotFound(e) {
		old, e = services.Create(ctx, service, meta.CreateOptions{})
		if apierrors.IsAlreadyExists(e) {
			// The cache lags behind the API or the Service lacks the managed label.
			old, e = services.Get(ctx, service.Name, meta.GetOptions{})
		}
	}
	if e != nil {
		return e
	}
	if !reflect.DeepEqual(old.Spec.Ports, service.Spec.Ports) {
		old = old.DeepCopy()
		old.Spec.Ports = service.Spec.Ports
		if _, e = services.Update(ctx, old, meta.UpdateOptions{}); e != nil {
			return e
		}
	}
	// ClusterIP clients use the same gateway admission as external requests.
	// The proxy owns both HTTP requests and TCP connections.
	pods, e := c.cache.system.Pods(c.Namespace).List(proxies)
	if e != nil {
		return e
	}
	wanted := map[string]bool{}
	for _, p := range pods {
		if p.DeletionTimestamp != nil || p.Status.PodIP == "" {
			continue
		}
		healthy := false
		for _, condition := range p.Status.Conditions {
			if condition.Type == core.PodReady && condition.Status == core.ConditionTrue {
				healthy = true
			}
		}
		if !healthy {
			continue
		}
		host := p.Status.PodIP
		number := int32(8080)
		name := d.Name + "-" + digest(string(p.UID))[:12]
		wanted[name] = true
		slice := &discovery.EndpointSlice{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: a.GetNamespace(), Labels: map[string]string{discovery.LabelServiceName: d.Name, discovery.LabelManagedBy: Group, AppUID: string(a.GetUID())}, OwnerReferences: []meta.OwnerReference{owner(a)}}, AddressType: discovery.AddressTypeIPv4, Ports: []discovery.EndpointPort{{Name: Ptr("app"), Port: Ptr(int32(number)), Protocol: Ptr(core.ProtocolTCP)}}, Endpoints: []discovery.Endpoint{{Addresses: []string{host}, Conditions: discovery.EndpointConditions{Ready: Ptr(true)}, TargetRef: &core.ObjectReference{Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID}}}}
		if len(spec.Listeners) > 0 {
			slice.Ports = nil
			for _, listener := range spec.Listeners {
				slice.Ports = append(slice.Ports, discovery.EndpointPort{Name: Ptr(listener.Socket), Port: Ptr(int32(listener.Port)), Protocol: Ptr(core.ProtocolTCP)})
			}
		}
		api := c.Clients.Kube.DiscoveryV1().EndpointSlices(a.GetNamespace())
		old, e := c.cache.slices.EndpointSlices(a.GetNamespace()).Get(name)
		if apierrors.IsNotFound(e) {
			_, e = api.Create(ctx, slice, meta.CreateOptions{})
		} else if e == nil {
			slice.ResourceVersion = old.ResourceVersion
			if !reflect.DeepEqual(old.Endpoints, slice.Endpoints) || !reflect.DeepEqual(old.Ports, slice.Ports) {
				_, e = api.Update(ctx, slice, meta.UpdateOptions{})
			}
		}
		if e != nil {
			return e
		}
	}
	slices, e := c.cache.slices.EndpointSlices(a.GetNamespace()).List(labels.SelectorFromSet(labels.Set{AppUID: string(a.GetUID())}))
	if e != nil {
		return e
	}
	for _, s := range slices {
		if !wanted[s.Name] {
			_ = c.Clients.Kube.DiscoveryV1().EndpointSlices(a.GetNamespace()).Delete(ctx, s.Name, meta.DeleteOptions{})
		}
	}
	return nil
}

// Proxies poll this every 250ms. It answers from the caches only.
func (c *Controller) proxy(w http.ResponseWriter, r *http.Request) {
	if !c.ready.Load() {
		http.Error(w, "configuration unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	b, _ := protojson.Marshal(c.routing())
	_, _ = w.Write(b)
}
func (c *Controller) Serve(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.RunnerTimeout < 0 || c.RunnerParallel < 0 || c.RunnerParallel > 128 {
		return errors.New("runner query timeout must be nonnegative and parallelism must be between 0 and 128; zero uses the default")
	}
	c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
	c.cache = newCaches(c.Clients, c.Namespace)
	c.cache.start(ctx)
	go func() { c.ready.Store(cache.WaitForCacheSync(ctx.Done(), c.cache.shared...)) }()
	catalog := &Catalog{Clients: c.Clients, Namespace: c.Namespace, Timeout: c.RunnerTimeout, Parallel: c.RunnerParallel}
	mux := http.NewServeMux()
	mux.Handle(waflconnect.NewRunnerServiceHandler(&RunnerAPI{Catalog: catalog}))
	mux.Handle(waflconnect.NewInstanceServiceHandler(&InstanceAPI{Catalog: catalog}, connect.WithReadMaxBytes(2<<20)))
	mux.Handle(waflconnect.NewReservationServiceHandler(&ReservationAPI{Catalog: catalog}))
	mux.Handle(waflconnect.NewTrafficServiceHandler(c.Traffic))
	mux.Handle(waflconnect.NewAppServiceHandler(&AppAPI{Clients: c.Clients}, connect.WithReadMaxBytes(2<<20)))
	mux.HandleFunc("PUT /bundles/{digest}", c.upload)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if _, e := c.Clients.Kube.CoordinationV1().Leases(c.Namespace).Get(check, "wafl-controller", meta.GetOptions{}); e != nil {
			http.Error(w, "Kubernetes control state unavailable", 503)
			return
		}
		w.WriteHeader(200)
	})
	mux.HandleFunc("GET /proxy", c.proxy)
	mux.HandleFunc("GET /metrics", c.metrics)
	server := &http.Server{Addr: c.Listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second, Protocols: new(http.Protocols)}
	server.Protocols.SetHTTP1(true)
	server.Protocols.SetUnencryptedHTTP2(true)
	errors := make(chan error, 2)
	go func() { errors <- server.ListenAndServe() }()
	defer server.Close()
	go leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{Lock: &resourcelock.LeaseLock{LeaseMeta: meta.ObjectMeta{Name: "wafl-controller", Namespace: c.Namespace}, Client: c.Clients.Kube.CoordinationV1(), LockConfig: resourcelock.ResourceLockConfig{Identity: c.Identity}}, LeaseDuration: 15 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: 2 * time.Second, ReleaseOnCancel: true, Callbacks: leaderelection.LeaderCallbacks{
		OnStartedLeading: func(ctx context.Context) {
			c.queue = workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](5*time.Millisecond, time.Second))
			c.run(ctx)
		}, OnStoppedLeading: func() {
			if ctx.Err() == nil {
				errors <- fmt.Errorf("controller leadership lost")
			}
		}}})
	select {
	case <-ctx.Done():
		return nil
	case e := <-errors:
		return e
	}
}
