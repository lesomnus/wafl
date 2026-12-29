package platform

import (
	"fmt"
	"testing"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestLobbyRoutesPublishTheStartupStage(t *testing.T) {
	a, _ := fixture()
	pod := func(node string, phase core.PodPhase, reason string) *core.Pod {
		return &core.Pod{ObjectMeta: meta.ObjectMeta{Namespace: "demo", Labels: map[string]string{Managed: "true", AppUID: string(a.GetUID())}}, Spec: core.PodSpec{NodeName: node}, Status: core.PodStatus{Phase: phase, Reason: reason}}
	}
	deleting := pod("n", core.PodRunning, "Draining")
	deleting.DeletionTimestamp, deleting.Finalizers = Ptr(meta.Now()), []string{"test/hold"}
	foreign := pod("n", core.PodPending, "Starting")
	foreign.Labels[AppUID] = "other"
	live := pod("n", core.PodRunning, "Ready")
	live.Annotations = map[string]string{Endpoint: "10.0.0.1:20000"}
	live.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
	failing := pod("n", core.PodPending, "CreateContainerError")
	preparing := pod("n", core.PodPending, "Preparing")
	for _, test := range []struct {
		name, stage string
		pods        []*core.Pod
	}{
		{"no Pod", "waking", nil},
		{"only a deleting Pod", "waking", []*core.Pod{deleting}},
		{"another App's Pod", "waking", []*core.Pod{foreign}},
		{"unassigned", "scheduling", []*core.Pod{pod("", core.PodPending, "")}},
		{"assigned, no reason yet", "scheduling", []*core.Pod{pod("n", core.PodPending, "")}},
		{"preparing", "preparing", []*core.Pod{preparing}},
		{"starting", "starting", []*core.Pod{pod("n", core.PodPending, "Starting")}},
		{"not ready", "checking", []*core.Pod{pod("n", core.PodRunning, "ReadinessFailed")}},
		{"backoff", "failing", []*core.Pod{pod("n", core.PodPending, "ExecutionBackoff")}},
		{"failed", "failing", []*core.Pod{pod("n", core.PodFailed, "ExecutionFailed")}},
		{"add failed", "failing", []*core.Pod{failing}},
		{"secret missing", "failing", []*core.Pod{pod("n", core.PodPending, "CreateContainerConfigError")}},
		{"failing beats unassigned", "failing", []*core.Pod{failing, pod("", core.PodPending, "")}},
		{"healthy beats failing", "preparing", []*core.Pod{preparing, failing}},
		{"ready", "", []*core.Pod{live, failing}},
	} {
		for _, lobby := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/lobby=%t", test.name, lobby), func(t *testing.T) {
				app := a.DeepCopy()
				scaling := map[string]any{"max": int64(2)}
				if lobby {
					scaling["lobby"] = true
				}
				app.Object["spec"].(map[string]any)["scaling"] = scaling
				kube := fake.NewClientset(&core.Namespace{ObjectMeta: meta.ObjectMeta{Name: "demo"}})
				for i, p := range test.pods {
					p = p.DeepCopy()
					p.Name = fmt.Sprintf("pod-%d", i)
					if e := kube.Tracker().Add(p); e != nil {
						t.Fatal(e)
					}
				}
				c := &Controller{Clients: &Clients{Kube: kube, Dynamic: fakeDynamic(app)}}
				cached(t, c, false)
				routes := c.routing().Routes
				if len(routes) != 1 {
					t.Fatal("routes:", routes)
				}
				stage := test.stage
				if !lobby {
					stage = ""
				}
				if r := routes[0]; r.Lobby != lobby || r.Stage != stage || (len(r.Targets) == 1) != (test.stage == "") {
					t.Fatalf("want lobby=%t stage=%q: %v", lobby, stage, r)
				}
			})
		}
	}
}

func TestLobbyHasNoEffectOnTCP(t *testing.T) {
	a, _ := fixture()
	spec := a.Object["spec"].(map[string]any)
	delete(spec, "domain")
	spec["manifest"].(map[string]any)["protocol"] = "tcp"
	spec["listeners"] = []any{map[string]any{"socket": "app", "port": int64(TCPFirst)}}
	spec["scaling"] = map[string]any{"max": int64(1), "lobby": true}
	c := &Controller{Clients: &Clients{Kube: fake.NewClientset(&core.Namespace{ObjectMeta: meta.ObjectMeta{Name: "demo"}}), Dynamic: fakeDynamic(a)}}
	cached(t, c, false)
	routes := c.routing().Routes
	if len(routes) != 1 || routes[0].Lobby || routes[0].Stage != "" {
		t.Fatalf("TCP route: %v", routes)
	}
}
