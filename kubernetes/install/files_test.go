package install

import (
	"bytes"
	"slices"
	"testing"

	rbac "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// The leader recovers a removed runner by listing its execution receipts and
// deleting each one it has released. A Role that lets it list but not delete
// leaves the receipt, and with it the runner's virtual Node, forever.
func TestControllerMayReleaseExecutionReceipts(t *testing.T) {
	var verbs []string
	for _, document := range bytes.Split(Platform, []byte("\n---\n")) {
		var role rbac.Role
		if e := yaml.Unmarshal(document, &role); e != nil {
			t.Fatal(e)
		}
		if role.Kind != "Role" || role.Name != "wafl-controller" || role.Namespace != "wafl-system" {
			continue
		}
		for _, rule := range role.Rules {
			if slices.Contains(rule.APIGroups, "") && slices.Contains(rule.Resources, "configmaps") {
				verbs = append(verbs, rule.Verbs...)
			}
		}
	}
	for _, verb := range []string{"list", "delete"} {
		if !slices.Contains(verbs, verb) {
			t.Fatalf("wafl-controller may not %s ConfigMaps in wafl-system: %v", verb, verbs)
		}
	}
}
