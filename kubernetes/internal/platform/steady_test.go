package platform

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	"github.com/lesomnus/wafl/kubernetes/gen/wafl/waflconnect"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

type fixedRunner struct {
	waflconnect.UnimplementedRunnerServiceHandler
	capacity *wf.Capacity
}

func (r *fixedRunner) List(context.Context, *connect.Request[wf.RunnerListRequest]) (*connect.Response[wf.RunnerListResponse], error) {
	return connect.NewResponse(&wf.RunnerListResponse{Items: []*wf.Runner{{Accepting: true, Capabilities: []string{"halt-instance-v1"}, Capacity: r.capacity}}}), nil
}

// Liveness is carried by the node Lease. Pushing status on every ping makes
// the virtual kubelet patch the Node every ping, and every Node watcher
// (Traefik rebuilds its whole configuration on Node events) wakes with it.
func TestPingReportsNodeStatusOnlyWhenCapacityChanges(t *testing.T) {
	runner := &fixedRunner{capacity: &wf.Capacity{Instances: 32, Running: 8, MemoryBytes: 1 << 29}}
	_, h := waflconnect.NewRunnerServiceHandler(runner)
	server := httptest.NewServer(h)
	defer server.Close()

	p := &Provider{Runner: runnerClient(server.URL, http.DefaultClient), node: &core.Node{ObjectMeta: meta.ObjectMeta{Name: "runner"}}}
	p.reported = capacityOf(runner.capacity)
	notified := 0
	p.NotifyNodeStatus(context.Background(), func(*core.Node) { notified++ })

	for range 3 {
		if e := p.Ping(context.Background()); e != nil {
			t.Fatal(e)
		}
	}
	if notified != 0 {
		t.Fatalf("unchanged capacity notified %d times", notified)
	}
	runner.capacity = &wf.Capacity{Instances: 32, Running: 4, MemoryBytes: 1 << 29}
	for range 2 {
		if e := p.Ping(context.Background()); e != nil {
			t.Fatal(e)
		}
	}
	if notified != 1 {
		t.Fatalf("changed capacity notified %d times, want 1", notified)
	}
}

// The controller ticks every second. A steady App must not update its
// Deployment on each tick.
func TestSteadyScaleDoesNotWriteDeployment(t *testing.T) {
	a, _ := fixture()
	a.Object["spec"].(map[string]any)["scaling"] = map[string]any{"min": 0, "max": 2, "target": 1, "idleMs": 60000}
	zero := int32(0)
	d := &apps.Deployment{ObjectMeta: meta.ObjectMeta{Name: "wafl-example", Namespace: "demo"}, Spec: apps.DeploymentSpec{Replicas: &zero}}
	kube := fake.NewClientset(d)
	c := &Controller{Clients: &Clients{Kube: kube}, Traffic: &Traffic{Clients: &Clients{Kube: kube}, Namespace: "wafl"}}

	updates := func() int {
		n := 0
		for _, action := range kube.Actions() {
			if u, ok := action.(ktesting.UpdateAction); ok && u.GetResource().Resource == "deployments" {
				n++
			}
		}
		return n
	}
	for range 5 {
		current, e := kube.AppsV1().Deployments("demo").Get(context.Background(), d.Name, meta.GetOptions{})
		if e != nil {
			t.Fatal(e)
		}
		if e = c.scale(context.Background(), a, current); e != nil {
			t.Fatal(e)
		}
	}
	if n := updates(); n != 1 {
		t.Fatalf("steady App updated its Deployment %d times, want 1 (seeding the annotation)", n)
	}
	current, _ := kube.AppsV1().Deployments("demo").Get(context.Background(), d.Name, meta.GetOptions{})
	if current.Annotations[Group+"/scale"] == "" || *current.Spec.Replicas != 0 {
		t.Fatal("scale state was not persisted")
	}
}
