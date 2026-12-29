package platform

import (
	"context"
	"errors"
	"testing"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// Nothing else enqueues a settled App, so a failed status write must be
// reported for the queue to retry it.
func TestFailedStatusWriteIsRetried(t *testing.T) {
	for _, reason := range []string{"Progressing", "Rejected"} {
		t.Run(reason, func(t *testing.T) {
			a, _ := fixture()
			if reason == "Rejected" {
				a.Object["spec"].(map[string]any)["secrets"] = []any{map[string]any{"env": "TOKEN", "secretKeyRef": map[string]any{"name": "missing", "key": "token"}}}
			}
			dynamic := fakeDynamic(a)
			failed := false
			dynamic.PrependReactor("update", "apps/status", func(ktesting.Action) (bool, runtime.Object, error) {
				if failed {
					return false, nil, nil
				}
				failed = true
				return true, nil, errors.New("API unavailable")
			})
			c := &Controller{Clients: &Clients{Kube: fake.NewClientset(&core.Namespace{ObjectMeta: meta.ObjectMeta{Name: "demo"}}), Dynamic: dynamic}, Namespace: "wafl-system"}
			c.Traffic = &Traffic{Clients: c.Clients, Namespace: c.Namespace}
			cached(t, c, true)
			ctx := context.Background()
			if _, e := c.reconcile(ctx, "demo/example"); e == nil || !failed {
				t.Fatal("failed status write not reported", e)
			}
			if reason == "Progressing" {
				eventually(t, "Deployment not observed", func() bool {
					d, _ := c.cache.deployments.Deployments("demo").List(labels.Everything())
					return len(d) == 1
				})
			}
			if _, e := c.reconcile(ctx, "demo/example"); e != nil {
				t.Fatal(e)
			}
			if value, got := readyCondition(t, c); value != "False" || got != reason {
				t.Fatalf("status did not catch up: Ready=%s %s", value, got)
			}
		})
	}
}

func readyCondition(t *testing.T, c *Controller) (string, string) {
	t.Helper()
	a, e := c.Clients.Dynamic.Resource(Apps).Namespace("demo").Get(context.Background(), "example", meta.GetOptions{})
	if e != nil {
		t.Fatal(e)
	}
	for _, m := range oldConditions(a) {
		if m["type"] == "Ready" {
			return m["status"].(string), m["reason"].(string)
		}
	}
	return "", ""
}
