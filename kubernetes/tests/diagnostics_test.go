package tests

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	"github.com/lesomnus/wafl/kubernetes/gen/wafl/waflconnect"
	"github.com/lesomnus/wafl/kubernetes/internal/platform"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Bounds keep one failure readable. Logs are the newest lines of each
// container; older ones are dropped past a byte limit.
const (
	diagnosticsTimeout = 60 * time.Second
	diagnosticLines    = 100
	diagnosticBytes    = 16 << 10
	diagnosticEvents   = 60
	diagnosticPods     = 8
)

// diagnoseOnFailure records cluster state when the current subtest fails,
// before later subtests replace runner, controller or proxy Pods. A passing
// subtest logs nothing. Collection is bounded and never fails the test.
//
// t.Cleanup and defer run after the failure, and would run before a cleanup
// registered here at the start of the subtest. Teardown that changes what
// the cluster is doing (open connections and streams, load, test Nodes) is
// therefore registered with later and runs after the state is recorded.
//
// It never reads Secrets, Pod environment, manifest annotations, or guest
// logs: App fixtures carry secret values there.
func (s *suite) diagnoseOnFailure() {
	t := s.t
	teardown := []func(){}
	s.teardown = &teardown
	t.Cleanup(func() {
		recorded := t.Failed()
		if recorded {
			s.diagnose(t)
		}
		for i := len(teardown) - 1; i >= 0; i-- {
			teardown[i]()
		}
		// Teardown may report a failure itself, e.g. the traffic probe.
		if t.Failed() && !recorded {
			s.diagnose(t)
		}
	})
}

// later runs fs in order when the subtest ends, after diagnostics. Calls run
// in reverse registration order, like defer.
func (s *suite) later(fs ...func()) {
	run := func() {
		for _, f := range fs {
			f()
		}
	}
	if s.teardown == nil {
		s.t.Cleanup(run)
		return
	}
	*s.teardown = append(*s.teardown, run)
}

func closer(c io.Closer) func() { return func() { _ = c.Close() } }

func (s *suite) diagnose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), diagnosticsTimeout)
	defer cancel()
	var b strings.Builder
	fmt.Fprintf(&b, "=== DIAGNOSTICS %s at %s\n", t.Name(), time.Now().UTC().Format(time.RFC3339Nano))
	apps := s.diagnosePods(ctx, &b, s.ns)
	s.diagnosePods(ctx, &b, "wafl-system")
	s.diagnoseNodes(ctx, &b)
	s.diagnoseEvents(ctx, &b, s.ns)
	s.diagnoseEvents(ctx, &b, "wafl-system")
	s.diagnoseInstances(ctx, &b, apps)
	for _, component := range []string{"runner", "controller", "proxy"} {
		s.diagnoseLogs(ctx, &b, component)
	}
	fmt.Fprintf(&b, "=== END DIAGNOSTICS %s", t.Name())
	t.Log(b.String())
}

// Pod identity, placement, lifecycle and the WAFL annotations that name the
// execution. Spec, environment and the manifest annotation are left out.
func (s *suite) diagnosePods(ctx context.Context, b *strings.Builder, namespace string) []core.Pod {
	pods, e := s.c.Kube.CoreV1().Pods(namespace).List(ctx, meta.ListOptions{})
	if e != nil {
		fmt.Fprintf(b, "--- pods %s: %v\n", namespace, e)
		return nil
	}
	fmt.Fprintf(b, "--- pods %s (%d)\n", namespace, len(pods.Items))
	for _, p := range pods.Items {
		deleting := ""
		if p.DeletionTimestamp != nil {
			deleting = " deleting=" + p.DeletionTimestamp.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(b, "%s uid=%s node=%s phase=%s reason=%q created=%s%s\n", p.Name, p.UID, p.Spec.NodeName, p.Status.Phase, p.Status.Reason, p.CreationTimestamp.UTC().Format(time.RFC3339), deleting)
		if p.Status.Message != "" {
			fmt.Fprintf(b, "  message=%q\n", p.Status.Message)
		}
		for _, c := range p.Status.Conditions {
			fmt.Fprintf(b, "  condition %s=%s reason=%q since=%s\n", c.Type, c.Status, c.Reason, c.LastTransitionTime.UTC().Format(time.RFC3339))
		}
		for _, c := range p.Status.ContainerStatuses {
			fmt.Fprintf(b, "  container %s ready=%v restarts=%d\n", c.Name, c.Ready, c.RestartCount)
		}
		for _, key := range []string{platform.Instance, platform.Session, platform.Endpoint, platform.RunnerPod, platform.Revision} {
			if v := p.Annotations[key]; v != "" {
				fmt.Fprintf(b, "  %s=%s\n", key, v)
			}
		}
		if len(p.Finalizers) > 0 {
			fmt.Fprintf(b, "  finalizers=%v\n", p.Finalizers)
		}
	}
	return pods.Items
}

func (s *suite) diagnoseNodes(ctx context.Context, b *strings.Builder) {
	nodes, e := s.c.Kube.CoreV1().Nodes().List(ctx, meta.ListOptions{LabelSelector: platform.Runtime + "=wasmtime"})
	if e != nil {
		fmt.Fprintf(b, "--- runner nodes: %v\n", e)
		return
	}
	fmt.Fprintf(b, "--- runner nodes (%d)\n", len(nodes.Items))
	for _, n := range nodes.Items {
		ready := "Unknown"
		for _, c := range n.Status.Conditions {
			if c.Type == core.NodeReady {
				ready = string(c.Status)
			}
		}
		fmt.Fprintf(b, "%s ready=%s unschedulable=%v runnerPod=%s\n", n.Name, ready, n.Spec.Unschedulable, n.Annotations[platform.RunnerPod])
	}
}

func (s *suite) diagnoseEvents(ctx context.Context, b *strings.Builder, namespace string) {
	events, e := s.c.Kube.CoreV1().Events(namespace).List(ctx, meta.ListOptions{})
	if e != nil {
		fmt.Fprintf(b, "--- events %s: %v\n", namespace, e)
		return
	}
	at := func(v core.Event) time.Time {
		switch {
		case !v.LastTimestamp.IsZero():
			return v.LastTimestamp.Time
		case !v.EventTime.IsZero():
			return v.EventTime.Time
		}
		return v.CreationTimestamp.Time
	}
	items := events.Items
	slices.SortFunc(items, func(x, y core.Event) int { return at(x).Compare(at(y)) })
	if len(items) > diagnosticEvents {
		items = items[len(items)-diagnosticEvents:]
	}
	fmt.Fprintf(b, "--- events %s (last %d of %d)\n", namespace, len(items), len(events.Items))
	for _, v := range items {
		fmt.Fprintf(b, "%s %s %s/%s %s: %s\n", at(v).UTC().Format(time.RFC3339), v.Type, v.InvolvedObject.Kind, v.InvolvedObject.Name, v.Reason, v.Message)
	}
}

// Runner state of the executions behind the App Pods, read through the
// controller API. Only lifecycle fields are printed; the Instance message
// also carries the manifest and secret bindings.
func (s *suite) diagnoseInstances(ctx context.Context, b *strings.Builder, pods []core.Pod) {
	if len(pods) == 0 {
		return
	}
	endpoint, stop, e := s.diagnosticControl(ctx)
	if e != nil {
		fmt.Fprintf(b, "--- instances: controller API unavailable: %v\n", e)
		return
	}
	defer stop()
	client := waflconnect.NewInstanceServiceClient(&http.Client{Timeout: 10 * time.Second}, endpoint, connect.WithProtoJSON())
	fmt.Fprintf(b, "--- instances (%d Pods)\n", len(pods))
	for i, p := range pods {
		if i == diagnosticPods {
			fmt.Fprintf(b, "(%d more Pods omitted)\n", len(pods)-i)
			break
		}
		id := platform.ID(7, string(p.UID))
		v, e := client.Get(ctx, connect.NewRequest(&wf.InstanceGetRequest{Ref: &wf.InstanceRef{Key: &wf.InstanceRef_Id{Id: id}}}))
		if e != nil {
			fmt.Fprintf(b, "%s instance=%s: %v\n", p.Name, platform.UUID(id), e)
			continue
		}
		m := v.Msg
		addresses := []string{}
		for _, endpoint := range m.Endpoints {
			addresses = append(addresses, endpoint.GetAddress())
		}
		fmt.Fprintf(b, "%s instance=%s session=%s phase=%s generation=%d revision=%d active=%d draining=%v direct=%v endpoints=%v error=%q\n", p.Name, platform.UUID(id), platform.UUID(m.Session), m.Phase, m.Generation, m.Revision, m.Active, m.Draining, m.Direct, addresses, m.Error)
	}
}

// The suite only forwards the controller in the subtests that use it, and
// that forward may already be closed. Open a short-lived one.
func (s *suite) diagnosticControl(ctx context.Context) (string, func(), error) {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		return "", nil, e
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	ctx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(ctx, "kubectl", "--kubeconfig", s.kubeconfig, "-n", "wafl-system", "port-forward", "svc/wafl-controller", fmt.Sprintf("%d:8082", port))
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if e = cmd.Start(); e != nil {
		cancel()
		return "", nil, e
	}
	stop := func() { cancel(); _ = cmd.Wait() }
	address := fmt.Sprintf("127.0.0.1:%d", port)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		if c, e := net.DialTimeout("tcp", address, time.Second); e == nil {
			c.Close()
			return "http://" + address, stop, nil
		}
	}
	stop()
	return "", nil, fmt.Errorf("port-forward to the controller did not open")
}

// Process logs of every container of a system component, and of the previous
// container where one restarted. Guest output is not part of these logs.
func (s *suite) diagnoseLogs(ctx context.Context, b *strings.Builder, component string) {
	pods, e := s.c.Kube.CoreV1().Pods("wafl-system").List(ctx, meta.ListOptions{LabelSelector: "app.kubernetes.io/part-of=wafl,app.kubernetes.io/component=" + component})
	if e != nil {
		fmt.Fprintf(b, "--- logs %s: %v\n", component, e)
		return
	}
	for _, p := range pods.Items {
		for _, c := range p.Status.ContainerStatuses {
			previous := []bool{false}
			if c.RestartCount > 0 {
				previous = []bool{true, false}
			}
			for _, before := range previous {
				label := fmt.Sprintf("%s/%s", p.Name, c.Name)
				if before {
					label += " (previous)"
				}
				// LimitBytes would keep the start of the tail and drop the
				// newest lines, so the tail is trimmed here instead.
				data, e := s.c.Kube.CoreV1().Pods(p.Namespace).GetLogs(p.Name, &core.PodLogOptions{Container: c.Name, Previous: before, Timestamps: true, TailLines: platform.Ptr(int64(diagnosticLines))}).DoRaw(ctx)
				if e != nil {
					fmt.Fprintf(b, "--- logs %s: %v\n", label, e)
					continue
				}
				data, trimmed := newest(data, diagnosticBytes)
				note := ""
				if trimmed {
					note = fmt.Sprintf(", older lines dropped to fit %d bytes", diagnosticBytes)
				}
				fmt.Fprintf(b, "--- logs %s (newest %d lines%s)\n%s", label, diagnosticLines, note, data)
				if len(data) > 0 && data[len(data)-1] != '\n' {
					b.WriteByte('\n')
				}
			}
		}
	}
}

// newest returns the end of data within limit bytes, starting at a line.
func newest(data []byte, limit int) ([]byte, bool) {
	if len(data) <= limit {
		return data, false
	}
	data = data[len(data)-limit:]
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		data = data[i+1:]
	}
	return data, true
}

func TestNewestLogLines(t *testing.T) {
	data := []byte("first line\nsecond line\nthird\n")
	if got, trimmed := newest(data, len(data)); string(got) != string(data) || trimmed {
		t.Fatalf("untrimmed: %q %v", got, trimmed)
	}
	// The cut falls inside "second line"; that partial line is dropped too.
	if got, trimmed := newest(data, 12); string(got) != "third\n" || !trimmed {
		t.Fatalf("trimmed: %q %v", got, trimmed)
	}
}
