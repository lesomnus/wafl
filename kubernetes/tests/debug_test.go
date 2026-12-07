package tests

import (
	"os/exec"
	"time"
)

// TEMPORARY: diagnostics for the cli_controller_api_without_kubernetes race.
func (s *suite) dump(label string, args ...string) {
	s.t.Logf("DEBUG %s %s", time.Now().UTC().Format(time.RFC3339Nano), label)
	if len(args) > 0 {
		stdout, stderr, e := s.clientOutput(append([]string{"--json"}, args...)...)
		s.t.Logf("DEBUG client %v: %v\n%s\n%s", args, e, stdout, stderr)
	}
	for _, cmd := range [][]string{
		{"get", "pods", "-n", s.ns, "-o", "yaml"},
		{"get", "events", "-n", s.ns, "--sort-by=.lastTimestamp"},
		{"get", "deploy,rs", "-n", s.ns, "-o", "wide"},
		{"get", "observers.wafl.opt.td", "-n", "wafl-system", "-o", "yaml"},
		{"-n", "wafl-system", "logs", "-l", "app.kubernetes.io/component=runner", "--all-containers", "--prefix", "--timestamps", "--tail=400"},
		{"-n", "wafl-system", "logs", "-l", "app.kubernetes.io/component=controller", "--prefix", "--timestamps", "--tail=300"},
		{"-n", "wafl-system", "logs", "-l", "app.kubernetes.io/component=proxy", "--prefix", "--timestamps", "--tail=200"},
	} {
		out, e := exec.CommandContext(s.ctx, "kubectl", append([]string{"--kubeconfig", s.kubeconfig}, cmd...)...).CombinedOutput()
		s.t.Logf("DEBUG kubectl %v: %v\n%s", cmd, e, out)
	}
}

func (s *suite) step(label string) {
	s.t.Logf("STEP %s %s", time.Now().UTC().Format(time.RFC3339Nano), label)
}
