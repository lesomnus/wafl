package platform

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

// cached starts the informers a replica runs; leader adds the leader's
// informers and event handlers. Without a dynamic client no App exists.
func cached(t *testing.T, c *Controller, leader bool) {
	t.Helper()
	if c.Clients.Dynamic == nil {
		c.Clients.Dynamic = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{Apps: "AppList"})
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
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{Apps: "AppList"}, a)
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
	kube.ClearActions()
	dynamic.ClearActions()
	for range 3 {
		age(c)
		pass()
	}
	if r := requests(&kube.Fake, &dynamic.Fake); len(r) != 0 {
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
