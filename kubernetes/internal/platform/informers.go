package platform

import (
	"context"
	"log/slog"
	"slices"
	"time"

	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	discoverylisters "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"
)

var proxies, _ = labels.Parse("app.kubernetes.io/component in (proxy,traefik),app.kubernetes.io/part-of=wafl")

// Every replica caches what GET /proxy reads; the rest is cached only once a
// replica leads, because only the leader reconciles.
type caches struct {
	apps                    cache.SharedIndexInformer
	namespaces              corelisters.NamespaceLister
	pods                    corelisters.PodLister // managed Pods in every namespace
	deployments             appslisters.DeploymentLister
	replicaSets             appslisters.ReplicaSetLister
	services                corelisters.ServiceLister
	slices                  discoverylisters.EndpointSliceLister
	snapshots               corelisters.SecretLister    // managed Secret snapshots
	sources                 cache.SharedIndexInformer   // Secret metadata, never values
	configMaps              corelisters.ConfigMapLister // system namespace; legacy traffic records
	observers               cache.SharedIndexInformer   // system namespace
	system                  corelisters.PodLister       // proxy and runner Pods
	nodes                   corelisters.NodeLister
	cluster, managed, owned informers.SharedInformerFactory
	namespaced, runtime     informers.SharedInformerFactory
	shared                  []cache.InformerSynced
	metadata                metadata.Interface
	dynamic                 dynamic.Interface
	namespace               string
}

func newCaches(c *Clients, namespace string) *caches {
	selector := func(s string) informers.SharedInformerOption {
		return informers.WithTweakListOptions(func(o *meta.ListOptions) { o.LabelSelector = s })
	}
	k := &caches{
		cluster:    informers.NewSharedInformerFactory(c.Kube, 0),
		managed:    informers.NewSharedInformerFactoryWithOptions(c.Kube, 0, selector(Managed+"=true")),
		owned:      informers.NewSharedInformerFactoryWithOptions(c.Kube, 0, selector(AppUID)),
		namespaced: informers.NewSharedInformerFactoryWithOptions(c.Kube, 0, informers.WithNamespace(namespace)),
		runtime:    informers.NewSharedInformerFactoryWithOptions(c.Kube, 0, selector(Runtime+"=wasmtime")),
		metadata:   c.Metadata,
		dynamic:    c.Dynamic,
		namespace:  namespace,
	}
	k.apps = dynamicinformer.NewFilteredDynamicInformer(c.Dynamic, Apps, "", 0, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc, "uid": func(o any) ([]string, error) {
		return []string{string(o.(meta.Object).GetUID())}, nil
	}}, nil).Informer()
	namespaces, pods := k.cluster.Core().V1().Namespaces(), k.managed.Core().V1().Pods()
	k.namespaces, k.pods = namespaces.Lister(), pods.Lister()
	k.shared = []cache.InformerSynced{k.apps.HasSynced, namespaces.Informer().HasSynced, pods.Informer().HasSynced}
	return k
}

func (k *caches) start(ctx context.Context) {
	go k.apps.RunWithContext(ctx)
	k.startFactories(ctx)
}
func (k *caches) startFactories(ctx context.Context) {
	for _, f := range []informers.SharedInformerFactory{k.cluster, k.managed, k.owned, k.namespaced, k.runtime} {
		f.Start(ctx.Done())
	}
}

// lead starts the informers only the leader reads and waits for every cache.
// A missing list or watch permission leaves an informer unsynced and stops
// reconciliation, so name the ones still waiting after a while.
func (k *caches) lead(ctx context.Context) bool {
	deployments, replicaSets, services := k.managed.Apps().V1().Deployments(), k.managed.Apps().V1().ReplicaSets(), k.managed.Core().V1().Services()
	endpoints, snapshots := k.owned.Discovery().V1().EndpointSlices(), k.managed.Core().V1().Secrets()
	configMaps, system, nodes := k.namespaced.Core().V1().ConfigMaps(), k.namespaced.Core().V1().Pods(), k.runtime.Core().V1().Nodes()
	k.deployments, k.replicaSets, k.services, k.slices, k.snapshots = deployments.Lister(), replicaSets.Lister(), services.Lister(), endpoints.Lister(), snapshots.Lister()
	k.configMaps, k.system, k.nodes = configMaps.Lister(), system.Lister(), nodes.Lister()
	// Apps may reference any Secret. Only identities are cached; a value is read
	// from the API when its snapshot has to be created.
	k.sources = metadatainformer.NewFilteredMetadataInformer(k.metadata, core.SchemeGroupVersion.WithResource("secrets"), "", 0, cache.Indexers{}, nil).Informer()
	go k.sources.RunWithContext(ctx)
	k.observers = dynamicinformer.NewFilteredDynamicInformer(k.dynamic, Observers, k.namespace, 0, cache.Indexers{}, nil).Informer()
	go k.observers.RunWithContext(ctx)
	names := []string{"apps", "namespaces", "pods", "deployments", "replicasets", "services", "endpointslices", "secret snapshots", "configmaps", "system pods", "nodes", "secrets", "observers"}
	synced := slices.Clip(k.shared)
	for _, i := range []cache.SharedIndexInformer{deployments.Informer(), replicaSets.Informer(), services.Informer(), endpoints.Informer(), snapshots.Informer(), configMaps.Informer(), system.Informer(), nodes.Informer(), k.sources, k.observers} {
		synced = append(synced, i.HasSynced)
	}
	k.startFactories(ctx)
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-done:
		case <-ctx.Done():
		case <-time.After(30 * time.Second):
			waiting := []string{}
			for i, s := range synced {
				if !s() {
					waiting = append(waiting, names[i])
				}
			}
			slog.Error("leader caches have not synced; check list and watch permissions", "informers", waiting)
		}
	}()
	return cache.WaitForCacheSync(ctx.Done(), synced...)
}

// traffic merges cached Observers with cached legacy records. Callers that
// must not miss a registration read the API instead.
func (k *caches) traffic(set labels.Set) ([]*trafficRecord, error) {
	selector := labels.SelectorFromSet(set)
	observers := []*unstructured.Unstructured{}
	for _, o := range k.observers.GetStore().List() {
		if u := o.(*unstructured.Unstructured); selector.Matches(labels.Set(u.GetLabels())) {
			observers = append(observers, u)
		}
	}
	legacy, e := k.configMaps.ConfigMaps(k.namespace).List(selector)
	if e != nil {
		return nil, e
	}
	return mergeTraffic(observers, legacy)
}

func (c *Controller) activeApps() []unstructured.Unstructured {
	items := []unstructured.Unstructured{}
	for _, o := range c.cache.apps.GetStore().List() {
		a := o.(*unstructured.Unstructured)
		n, e := c.cache.namespaces.Get(a.GetNamespace())
		if e == nil && n.DeletionTimestamp == nil && a.GetDeletionTimestamp() == nil {
			items = append(items, *a)
		}
	}
	orderApps(items)
	return items
}

func object(o any) meta.Object {
	if d, ok := o.(cache.DeletedFinalStateUnknown); ok {
		o = d.Obj
	}
	m, _ := o.(meta.Object)
	return m
}
func handler(f func(meta.Object)) cache.ResourceEventHandlerFuncs {
	call := func(o any) {
		if m := object(o); m != nil {
			f(m)
		}
	}
	return cache.ResourceEventHandlerFuncs{AddFunc: call, UpdateFunc: func(_, o any) { call(o) }, DeleteFunc: call}
}

func (c *Controller) enqueue(o meta.Object) { c.queue.Add(o.GetNamespace() + "/" + o.GetName()) }
func (c *Controller) enqueueAll() {
	for _, o := range c.cache.apps.GetStore().List() {
		c.enqueue(o.(meta.Object))
	}
}
func (c *Controller) enqueueOwner(o meta.Object) {
	owners, _ := c.cache.apps.GetIndexer().ByIndex("uid", o.GetLabels()[AppUID])
	for _, a := range owners {
		c.enqueue(a.(meta.Object))
	}
}

// Route claims are ordered across Apps, so a change to one App or namespace
// can accept or reject another. Owned objects enqueue their App by label.
func (c *Controller) watch() {
	k := c.cache
	_, _ = k.apps.AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: func(any) { c.enqueueAll() }, DeleteFunc: func(any) { c.enqueueAll() }, UpdateFunc: func(old, next any) {
		o, n := old.(meta.Object), next.(meta.Object)
		if o.GetGeneration() != n.GetGeneration() || (o.GetDeletionTimestamp() == nil) != (n.GetDeletionTimestamp() == nil) {
			c.enqueueAll()
		} else {
			c.enqueue(n)
		}
	}})
	_, _ = k.cluster.Core().V1().Namespaces().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: func(any) { c.enqueueAll() }, DeleteFunc: func(any) { c.enqueueAll() }, UpdateFunc: func(old, next any) {
		if (old.(*core.Namespace).DeletionTimestamp == nil) != (next.(*core.Namespace).DeletionTimestamp == nil) {
			c.enqueueAll()
		}
	}})
	for _, i := range []cache.SharedIndexInformer{k.managed.Apps().V1().Deployments().Informer(), k.managed.Core().V1().Services().Informer(), k.owned.Discovery().V1().EndpointSlices().Informer()} {
		_, _ = i.AddEventHandler(handler(c.enqueueOwner))
	}
	_, _ = k.managed.Core().V1().Secrets().Informer().AddEventHandler(handler(c.enqueueOwner))
	_, _ = k.sources.AddEventHandler(handler(func(s meta.Object) {
		if s.GetLabels()[Kind] == "snapshot" {
			return
		}
		apps, _ := k.apps.GetIndexer().ByIndex(cache.NamespaceIndex, s.GetNamespace())
		for _, o := range apps {
			spec, e := decodeApp(o.(*unstructured.Unstructured))
			if e == nil && slices.ContainsFunc(spec.Secrets, func(b *wf.Secret) bool { return b.GetSecretKeyRef().GetName() == s.GetName() }) {
				c.enqueue(o.(meta.Object))
			}
		}
	}))
	_, _ = k.namespaced.Core().V1().Pods().Informer().AddEventHandler(handler(func(p meta.Object) {
		if proxies.Matches(labels.Set(p.GetLabels())) {
			c.enqueueAll()
		}
	}))
}
