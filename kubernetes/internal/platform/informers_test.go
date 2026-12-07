package platform

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	metadatafake "k8s.io/client-go/metadata/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

// fakeDynamic serves the WAFL custom resources.
func fakeDynamic(objects ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{Apps: "AppList", Observers: "ObserverList"}, objects...)
}

// cached starts the informers a replica runs; leader adds the leader's
// informers and event handlers. Without a dynamic client no App exists.
func cached(t *testing.T, c *Controller, leader bool) {
	t.Helper()
	if c.Clients.Dynamic == nil {
		c.Clients.Dynamic = fakeDynamic()
	}
	if c.Clients.Metadata == nil {
		c.Clients.Metadata = mirrorSecrets(t, c.Clients.Kube.(*fake.Clientset))
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.cache = newCaches(c.Clients, c.Namespace)
	c.cache.start(ctx)
	if leader {
		c.queue = workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](5*time.Millisecond, time.Second))
		t.Cleanup(c.queue.ShutDown)
		if !c.cache.lead(ctx) {
			t.Fatal("caches did not sync")
		}
		c.watch()
	} else if !cache.WaitForCacheSync(ctx.Done(), c.cache.shared...) {
		t.Fatal("caches did not sync")
	}
	c.ready.Store(true)
}

// mirrorSecrets serves the fake clientset's Secrets as metadata, as the API
// server does for metadata clients.
func mirrorSecrets(t *testing.T, kube *fake.Clientset) *metadatafake.FakeMetadataClient {
	t.Helper()
	scheme := metadatafake.NewTestScheme()
	if e := meta.AddMetaToScheme(scheme); e != nil {
		t.Fatal(e)
	}
	m := metadatafake.NewSimpleMetadataClient(scheme)
	resource := core.SchemeGroupVersion.WithResource("secrets")
	partial := func(s *core.Secret) *meta.PartialObjectMetadata {
		return &meta.PartialObjectMetadata{TypeMeta: meta.TypeMeta{APIVersion: "v1", Kind: "Secret"}, ObjectMeta: *s.ObjectMeta.DeepCopy()}
	}
	existing, e := kube.Tracker().List(resource, core.SchemeGroupVersion.WithKind("Secret"), "")
	if e != nil {
		t.Fatal(e)
	}
	for i := range existing.(*core.SecretList).Items {
		if e = m.Tracker().Add(partial(&existing.(*core.SecretList).Items[i])); e != nil {
			t.Fatal(e)
		}
	}
	react := ktesting.ObjectReaction(kube.Tracker())
	kube.PrependReactor("*", "secrets", func(action ktesting.Action) (bool, runtime.Object, error) {
		handled, o, e := react(action)
		if e != nil {
			return handled, o, e
		}
		switch action.GetVerb() {
		case "create":
			e = m.Tracker().Create(resource, partial(o.(*core.Secret)), action.GetNamespace())
		case "update":
			e = m.Tracker().Update(resource, partial(o.(*core.Secret)), action.GetNamespace())
		case "delete":
			e = m.Tracker().Delete(resource, action.GetNamespace(), action.(ktesting.DeleteAction).GetName())
		}
		if e != nil {
			t.Error("mirror Secret metadata", e)
		}
		return handled, o, e
	})
	return m
}
func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !f(); {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Only watches may remain once the caches hold the state.
func requests(fakes ...*ktesting.Fake) []ktesting.Action {
	out := []ktesting.Action{}
	for _, f := range fakes {
		for _, action := range f.Actions() {
			if action.GetVerb() != "watch" {
				out = append(out, action)
			}
		}
	}
	return out
}

func steadyFixture(t *testing.T) (*Controller, *fake.Clientset, *dynamicfake.FakeDynamicClient) {
	a, _ := fixture()
	a.Object["spec"].(map[string]any)["scaling"] = map[string]any{"min": int64(1), "max": int64(2), "target": int64(1)}
	a.Object["spec"].(map[string]any)["secrets"] = []any{map[string]any{"env": "TOKEN", "secretKeyRef": map[string]any{"name": "source", "key": "token"}}}
	proxy := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "proxy", Namespace: "wafl-system", UID: "proxy", Labels: map[string]string{"app.kubernetes.io/part-of": "wafl", "app.kubernetes.io/component": "proxy"}}, Status: core.PodStatus{PodIP: "10.0.0.9", Conditions: []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}}}
	source := &core.Secret{ObjectMeta: meta.ObjectMeta{Name: "source", Namespace: "demo", UID: "source", ResourceVersion: "1"}, Data: map[string][]byte{"token": []byte("value")}}
	kube := fake.NewClientset(&core.Namespace{ObjectMeta: meta.ObjectMeta{Name: "demo"}}, proxy, source)
	dynamic := fakeDynamic(a)
	c := &Controller{Clients: &Clients{Kube: kube, Dynamic: dynamic}, Namespace: "wafl-system"}
	c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
	return c, kube, dynamic
}

// Steady state must cost the API server nothing beyond watches: every
// reconcile pass reads the caches and writes only what differs.
func TestSteadyReconcileMakesNoRequests(t *testing.T) {
	c, kube, dynamic := steadyFixture(t)
	cached(t, c, true)
	ctx := context.Background()
	key := "demo/example"
	pass := func() {
		t.Helper()
		if _, e := c.reconcile(ctx, key); e != nil {
			t.Fatal(e)
		}
		if e := c.sweep(ctx); e != nil {
			t.Fatal(e)
		}
	}
	pass()
	// Let the caches observe the first pass's writes, then age the scale sample
	// so the next passes evaluate scaling instead of skipping it.
	settled := func() bool {
		a, _, _ := c.cache.apps.GetStore().GetByKey(key)
		d, e := c.cache.deployments.Deployments("demo").List(labels.Everything())
		s, _ := c.cache.services.Services("demo").List(labels.Everything())
		es, _ := c.cache.slices.EndpointSlices("demo").List(labels.Everything())
		return a != nil && e == nil && len(d) == 1 && d[0].Annotations[Group+"/scale"] != "" && len(s) == 1 && len(es) == 1 && statusSeen(c, key)
	}
	eventually(t, "first reconcile did not converge", settled)
	for range 3 {
		age(c)
		pass()
	}
	eventually(t, "caches did not settle", settled)
	metadata := &c.Clients.Metadata.(*metadatafake.FakeMetadataClient).Fake
	kube.ClearActions()
	dynamic.ClearActions()
	metadata.ClearActions()
	for range 3 {
		age(c)
		pass()
	}
	if r := requests(&kube.Fake, &dynamic.Fake, metadata); len(r) != 0 {
		t.Fatalf("steady reconcile made API requests: %v", r)
	}
	d, _ := c.cache.deployments.Deployments("demo").List(labels.Everything())
	if *d[0].Spec.Replicas != 1 || len(d[0].Spec.Template.Spec.Containers[0].Env) != 1 {
		t.Fatalf("unexpected Deployment: %v", d[0].Spec)
	}
}
func age(c *Controller) {
	for uid, s := range c.samples {
		s.Date -= 1000
		c.samples[uid] = s
	}
}
func statusSeen(c *Controller, key string) bool {
	o, _, _ := c.cache.apps.GetStore().GetByKey(key)
	if o == nil {
		return false
	}
	_, found := o.(*unstructured.Unstructured).Object["status"]
	return found
}

// GET /proxy is polled by every proxy; it must not reach the API server, and
// it must not answer before the caches hold a complete view.
func TestProxyAnswersFromCaches(t *testing.T) {
	c, kube, dynamic := steadyFixture(t)
	get := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c.proxy(w, httptest.NewRequest(http.MethodGet, "/proxy", nil))
		return w
	}
	if w := get(); w.Code != 503 {
		t.Fatalf("answered before the caches synced: %d", w.Code)
	}
	cached(t, c, false)
	kube.ClearActions()
	dynamic.ClearActions()
	for range 5 {
		if w := get(); w.Code != 200 || len(w.Body.Bytes()) == 0 {
			t.Fatalf("proxy: %d %s", w.Code, w.Body)
		}
	}
	if r := requests(&kube.Fake, &dynamic.Fake); len(r) != 0 {
		t.Fatalf("GET /proxy made API requests: %v", r)
	}
	if v := c.routing(); len(v.Routes) != 1 {
		t.Fatalf("routes: %v", v)
	}
}

// A Deployment changed behind the controller's back enqueues its App.
func TestOwnedObjectEventEnqueuesApp(t *testing.T) {
	c, kube, _ := steadyFixture(t)
	cached(t, c, true)
	for c.queue.Len() > 0 {
		key, _ := c.queue.Get()
		c.queue.Forget(key)
		c.queue.Done(key)
	}
	a, _ := fixture()
	d := &apps.Deployment{ObjectMeta: meta.ObjectMeta{Name: appName(a), Namespace: "demo", Labels: map[string]string{Managed: "true", AppUID: string(a.GetUID())}}}
	if _, e := kube.AppsV1().Deployments("demo").Create(context.Background(), d, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	eventually(t, "Deployment event did not enqueue its App", func() bool { return c.queue.Len() == 1 })
	if key, _ := c.queue.Get(); key != "demo/example" {
		t.Fatalf("enqueued %q", key)
	}
}

// Wake raises replicas right after persisting a waiting observer. If the
// Deployment watch delivers first, the cached traffic misses that observer;
// scale-down must be confirmed against the API.
func TestScaleDownConfirmsTrafficWithAPI(t *testing.T) {
	// A legacy record is written by an older controller. An Observer is created
	// without status, as the API server stores it, and still counts as waiting.
	for _, observer := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "observer"}[observer], func(t *testing.T) {
			a, _ := fixture()
			a.Object["spec"].(map[string]any)["scaling"] = map[string]any{"min": int64(0), "max": int64(2), "target": int64(1)}
			old := time.Now().Add(-time.Hour).UnixMilli()
			d := &apps.Deployment{ObjectMeta: meta.ObjectMeta{Name: appName(a), Namespace: "demo", Annotations: map[string]string{Group + "/scale": fmt.Sprintf(`{"Date":%d,"Activity":%d,"Change":%d}`, old, old, old)}}, Spec: apps.DeploymentSpec{Replicas: Ptr(int32(1))}}
			kube := fake.NewClientset(d)
			dynamic := fakeDynamic()
			kube.PrependWatchReactor("configmaps", func(ktesting.Action) (bool, watch.Interface, error) { return true, watch.NewFake(), nil })
			dynamic.PrependWatchReactor("observers", func(ktesting.Action) (bool, watch.Interface, error) { return true, watch.NewFake(), nil })
			c := &Controller{Clients: &Clients{Kube: kube, Dynamic: dynamic}, Namespace: "wafl-system"}
			c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
			cached(t, c, true)
			v := &wf.Traffic{Id: ID(13, "wait"), Session: "proxy", App: &wf.App{Id: ID(10, string(a.GetUID()))}, Activation: true, Active: 1, Started: 1, DateSeen: uint64(time.Now().UnixMilli())}
			cm := waitingRecord(c.Namespace, "demo", a.GetName(), string(a.GetUID()), v, nil)
			var e error
			if observer {
				_, e = dynamic.Resource(Observers).Namespace(c.Namespace).Create(context.Background(), observerObject(cm, v), meta.CreateOptions{})
			} else {
				_, e = kube.CoreV1().ConfigMaps(c.Namespace).Create(context.Background(), cm, meta.CreateOptions{})
			}
			if e != nil {
				t.Fatal(e)
			}
			if e := c.scale(context.Background(), a, d); e != nil {
				t.Fatal(e)
			}
			current, _ := kube.AppsV1().Deployments("demo").Get(context.Background(), d.Name, meta.GetOptions{})
			if *current.Spec.Replicas != 1 {
				t.Fatal("scaled down while a waiting observer was open")
			}
		})
	}
}

// A source version without the referenced key is read once; later passes
// decide from the cached identity instead of reading the value again.
func TestMissingSecretKeyIsReadOncePerVersion(t *testing.T) {
	a, s := fixture()
	s.Secrets = []*wf.Secret{{Env: "TOKEN", Source: &wf.Secret_SecretKeyRef{SecretKeyRef: &wf.SecretKeyRef{Name: "source", Key: "absent", Optional: true}}}}
	source := &core.Secret{ObjectMeta: meta.ObjectMeta{Name: "source", Namespace: "demo", UID: "source", ResourceVersion: "1"}, Data: map[string][]byte{"other": []byte("x")}}
	kube := fake.NewClientset(source)
	c := &Controller{Clients: &Clients{Kube: kube}}
	cached(t, c, true)
	reads := func() int {
		n := 0
		for _, action := range kube.Actions() {
			if action.GetVerb() == "get" && action.GetResource().Resource == "secrets" {
				n++
			}
		}
		return n
	}
	for range 3 {
		if env, e := c.snapshot(context.Background(), a, s); e != nil || len(env) != 0 {
			t.Fatal(env, e)
		}
	}
	if n := reads(); n != 1 {
		t.Fatalf("source read %d times, want 1", n)
	}
	s.Secrets[0].GetSecretKeyRef().Optional = false
	if _, e := c.snapshot(context.Background(), a, s); e == nil || reads() != 1 {
		t.Fatal("required missing key", e)
	}
}
