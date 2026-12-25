package tests

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/lesomnus/wafl/kubernetes/internal/platform"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// registry runs a plain OCI registry in the test namespace, read without
// credentials by the controller and the runners. It returns the address Pods
// use and a function that pushes a bundle as a tag, as `oras push` would.
func (s *suite) registry() (string, func(repository, tag string, bundle map[string]any)) {
	s.t.Helper()
	image := os.Getenv("WAFL_TEST_REGISTRY_IMAGE")
	if image == "" {
		image = "registry:2@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373"
	}
	labels := map[string]string{"app": "registry"}
	probe := &core.Probe{ProbeHandler: core.ProbeHandler{HTTPGet: &core.HTTPGetAction{Path: "/v2/", Port: intstr.FromInt32(5000)}}, PeriodSeconds: 1}
	d := &apps.Deployment{ObjectMeta: meta.ObjectMeta{Name: "registry", Namespace: s.ns}, Spec: apps.DeploymentSpec{Selector: &meta.LabelSelector{MatchLabels: labels}, Template: core.PodTemplateSpec{ObjectMeta: meta.ObjectMeta{Labels: labels}, Spec: core.PodSpec{Containers: []core.Container{{Name: "registry", Image: image, ImagePullPolicy: core.PullIfNotPresent, Ports: []core.ContainerPort{{ContainerPort: 5000}}, ReadinessProbe: probe}}}}}}
	if _, e := s.c.Kube.AppsV1().Deployments(s.ns).Create(s.ctx, d, meta.CreateOptions{}); e != nil {
		s.t.Fatal(e)
	}
	service := &core.Service{ObjectMeta: meta.ObjectMeta{Name: "registry", Namespace: s.ns}, Spec: core.ServiceSpec{Selector: labels, Ports: []core.ServicePort{{Port: 5000, TargetPort: intstr.FromInt32(5000)}}}}
	if _, e := s.c.Kube.CoreV1().Services(s.ns).Create(s.ctx, service, meta.CreateOptions{}); e != nil {
		s.t.Fatal(e)
	}
	eventually(s.t, "registry ready", 3*time.Minute, func() bool {
		pods, e := s.c.Kube.CoreV1().Pods(s.ns).List(s.ctx, meta.ListOptions{LabelSelector: "app=registry"})
		return e == nil && len(pods.Items) == 1 && isReady(pods.Items[0])
	})
	local := s.forwardIn(s.ns, "svc/registry", 5000)
	do := func(method, address, contentType string, body []byte, want int) *http.Response {
		s.t.Helper()
		q, _ := http.NewRequestWithContext(s.ctx, method, address, bytes.NewReader(body))
		if contentType != "" {
			q.Header.Set("Content-Type", contentType)
		}
		r, e := http.DefaultClient.Do(q)
		if e != nil {
			s.t.Fatal(e)
		}
		r.Body.Close()
		if r.StatusCode != want {
			s.t.Fatalf("registry %s %s: %d, want %d", method, address, r.StatusCode, want)
		}
		return r
	}
	blob := func(repository string, data []byte) string {
		s.t.Helper()
		digest := fmt.Sprintf("sha256:%x", sha256.Sum256(data))
		location := do("POST", local+"/v2/"+repository+"/blobs/uploads/", "", nil, 202).Header.Get("Location")
		if strings.HasPrefix(location, "/") {
			location = local + location
		}
		separator := "?"
		if strings.Contains(location, "?") {
			separator = "&"
		}
		do("PUT", location+separator+"digest="+digest, "application/octet-stream", data, 201)
		return digest
	}
	push := func(repository, tag string, bundle map[string]any) {
		s.t.Helper()
		data, e := os.ReadFile(s.localBundles[bundle["digest"].(string)])
		if e != nil {
			s.t.Fatal(e)
		}
		config := []byte("{}")
		manifest, _ := json.Marshal(map[string]any{"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json",
			"config": map[string]any{"mediaType": "application/vnd.oci.empty.v1+json", "digest": blob(repository, config), "size": len(config)},
			"layers": []any{map[string]any{"mediaType": platform.BundleLayer, "digest": blob(repository, data), "size": len(data)}}})
		do("PUT", local+"/v2/"+repository+"/manifests/"+tag, "application/vnd.oci.image.manifest.v1+json", manifest, 201)
	}
	return "http://registry." + s.ns + ".svc:5000", push
}

func (s *suite) previewApps() map[string]*unstructured.Unstructured {
	s.t.Helper()
	list, e := s.c.Dynamic.Resource(platform.Apps).Namespace(s.ns).List(s.ctx, meta.ListOptions{LabelSelector: platform.PreviewOf})
	if e != nil {
		s.t.Fatal(e)
	}
	out := map[string]*unstructured.Unstructured{}
	for i := range list.Items {
		if list.Items[i].GetDeletionTimestamp() == nil {
			out[list.Items[i].GetName()] = &list.Items[i]
		}
	}
	return out
}

// A tag pushed to the registry is served at <alias>--<domain> without anyone
// declaring an App for it, starts on its first request, and goes when the
// limit or the declaration says so.
func (s *suite) previews(first, second map[string]any) {
	t := s.t
	address, push := s.registry()
	push("app/site", "preview-pr-1", first)
	source := &core.Secret{ObjectMeta: meta.ObjectMeta{Name: "site", Namespace: s.ns}, Data: map[string][]byte{"value": []byte("production-secret")}}
	if _, e := s.c.Kube.CoreV1().Secrets(s.ns).Create(s.ctx, source, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	owner := s.add("site", map[string]any{
		"manifest":  map[string]any{"bundle": first, "env": map[string]any{"GREETING": "site"}},
		"readiness": map[string]any{"http": "/ready"},
		"secrets":   []any{map[string]any{"env": "PRODUCTION", "secretKeyRef": map[string]any{"name": "site", "key": "value"}}},
		"previews":  map[string]any{"source": address + "/app/site", "max": int64(1)},
	})
	s.ready(owner)
	s.response("site", "site:")
	eventually(t, "preview App of the pushed tag", 2*time.Minute, func() bool { return s.previewApps()["pr-1--site"] != nil })
	child := s.previewApps()["pr-1--site"]
	if digest, _, _ := unstructured.NestedString(child.Object, "spec", "manifest", "bundle", "digest"); digest != first["digest"] {
		t.Fatalf("the preview does not run the tag's bundle: %s", digest)
	}
	if secrets, found, _ := unstructured.NestedSlice(child.Object, "spec", "secrets"); found && len(secrets) != 0 {
		t.Fatalf("the owner's secrets reached its preview: %v", secrets)
	}
	eventually(t, "preview waits at zero", 30*time.Second, func() bool {
		d, e := s.c.Kube.AppsV1().Deployments(s.ns).List(s.ctx, meta.ListOptions{LabelSelector: platform.AppUID + "=" + string(child.GetUID())})
		return e == nil && len(d.Items) == 1 && *d.Items[0].Spec.Replicas == 0 && len(s.pods(child)) == 0
	})
	// The first request starts it: the runner downloads the bundle from the registry.
	s.response("pr-1--site", "site:")
	eventually(t, "owner status lists the preview", 60*time.Second, func() bool {
		a, e := s.c.Dynamic.Resource(platform.Apps).Namespace(s.ns).Get(s.ctx, "site", meta.GetOptions{})
		if e != nil {
			return false
		}
		list, _, _ := unstructured.NestedSlice(a.Object, "status", "previews")
		if len(list) != 1 {
			return false
		}
		m := list[0].(map[string]any)
		return m["state"] == "Active" && m["alias"] == "pr-1" && m["domain"] == "pr-1--site."+s.ns+".example"
	})
	if s.cli != "" {
		s.control = os.Getenv("WAFL_TEST_CONTROL")
		if s.control == "" {
			s.control = s.forward("svc/wafl-controller", 8082)
		}
		if got := s.client("app", "get", "@site"); !bytes.Contains(got, []byte(`"pr-1--site"`)) {
			t.Fatalf("app get does not list the preview: %s", got)
		}
		if logs := s.client("app", "logs", "@site", "--preview", "pr-1"); !strings.Contains(string(logs), "guest boot") {
			t.Fatalf("missing preview log: %s", logs)
		}
		if _, stderr, e := s.clientOutput("--tenant", s.ns, "app", "erase", "@pr-1--site"); e == nil {
			t.Fatalf("a preview was erased directly: %s", stderr)
		}
	}
	// A newer tag over max 1 takes the place: the older preview is withdrawn.
	push("app/site", "preview-pr-2", second)
	eventually(t, "newest tag replaces the older preview", 2*time.Minute, func() bool {
		found := s.previewApps()
		next := found["pr-2--site"]
		if next == nil || found["pr-1--site"] != nil {
			return false
		}
		digest, _, _ := unstructured.NestedString(next.Object, "spec", "manifest", "bundle", "digest")
		return digest == second["digest"]
	})
	eventually(t, "withdrawn preview is no longer routed", 60*time.Second, func() bool {
		status, _, e := s.http("pr-1--site", "/")
		return e == nil && status == 404
	})
	s.response("site", "site:")
	s.patch("site", map[string]any{"previews": nil})
	eventually(t, "previews end with their declaration", 2*time.Minute, func() bool {
		if len(s.previewApps()) != 0 {
			return false
		}
		_, e := s.c.Dynamic.Resource(platform.Apps).Namespace(s.ns).Get(s.ctx, "pr-2--site", meta.GetOptions{})
		return apierrors.IsNotFound(e)
	})
	s.response("site", "site:")
	s.remove(owner)
}
