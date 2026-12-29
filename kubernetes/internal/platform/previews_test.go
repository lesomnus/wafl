package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// fakeRegistry serves one repository, app/hello, two tags to a page.
type fakeRegistry struct {
	mu        sync.Mutex
	tags      map[string]string // tag -> manifest JSON
	fail      int               // status to answer everything with, when set
	manifests int
}

func layer(n int) string { return "sha256:" + fmt.Sprintf("%064x", n) }
func single(n int) string {
	return `{"schemaVersion":2,"layers":[{"mediaType":"application/octet-stream","digest":"` + layer(n) + `"}]}`
}

func (f *fakeRegistry) set(tag, manifest string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if manifest == "" {
		delete(f.tags, tag)
	} else {
		f.tags[tag] = manifest
	}
}
func (f *fakeRegistry) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != 0 {
		http.Error(w, "unavailable", f.fail)
		return
	}
	if r.URL.Path == "/v2/app/hello/tags/list" {
		names := []string{}
		for tag := range f.tags {
			if tag > r.URL.Query().Get("last") {
				names = append(names, tag)
			}
		}
		sort.Strings(names)
		if len(names) > 2 {
			names = names[:2]
			w.Header().Set("Link", `</v2/app/hello/tags/list?n=2&last=`+names[1]+`>; rel="next"`)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"name": "app/hello", "tags": names})
		return
	}
	if tag, ok := strings.CutPrefix(r.URL.Path, "/v2/app/hello/manifests/"); ok && f.tags[tag] != "" {
		f.manifests++
		_, _ = w.Write([]byte(f.tags[tag]))
		return
	}
	http.NotFound(w, r)
}

func registryFixture(t *testing.T) (*fakeRegistry, repository) {
	t.Helper()
	f := &fakeRegistry{tags: map[string]string{}}
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	repo, e := parseRepository(server.URL + "/app/hello")
	if e != nil {
		t.Fatal(e)
	}
	return f, repo
}

func TestRepositoryAndTagPatternForms(t *testing.T) {
	for source, want := range map[string]repository{
		"registry.example.com/app/hello":        {"https://registry.example.com", "app/hello"},
		"http://registry.wafl-system:5000/x":    {"http://registry.wafl-system:5000", "x"},
		"https://ghcr.io/acme/hello.app/bundle": {"https://ghcr.io", "acme/hello.app/bundle"},
	} {
		if got, e := parseRepository(source); e != nil || got != want {
			t.Fatalf("%s: %+v %v", source, got, e)
		}
	}
	for _, source := range []string{"", "registry.example.com", "registry.example.com/", "ftp://r.example/x", "r.example/UPPER", "user:pw@r.example/x", "r.example/x?y=1", "r.example/x/../y", "r.example//x"} {
		if _, e := parseRepository(source); e == nil {
			t.Fatalf("accepted %q", source)
		}
	}
	for pattern, want := range map[string]string{"": "preview-", "preview-*": "preview-", "pr.*": "pr.", "*": ""} {
		if got, e := tagPrefix(pattern); e != nil || got != want {
			t.Fatalf("%q: %q %v", pattern, got, e)
		}
	}
	for _, pattern := range []string{"preview", "*-preview", "pre*view*", "-x*", "a b*"} {
		if _, e := tagPrefix(pattern); e == nil {
			t.Fatalf("accepted %q", pattern)
		}
	}
	for tag, want := range map[string]string{"preview-pr-12": "pr-12", "preview-Feat_Login.v2": "feat-login-v2", "preview-__": "", "preview---a--b--": "a-b"} {
		if got := previewAlias(tag, "preview-"); got != want {
			t.Fatalf("%s: %q", tag, got)
		}
	}
}

func TestRegistryReadsTagsAndBundleLayers(t *testing.T) {
	ctx := context.Background()
	f, repo := registryFixture(t)
	g := newRegistry()
	// A repository nobody pushed to has no tags; that is not a failure.
	if tags, e := g.tags(ctx, repo, "preview-"); e != nil || len(tags) != 0 {
		t.Fatal(tags, e)
	}
	for i, tag := range []string{"preview-a", "preview-b", "preview-c", "preview-d", "preview-e", "v1.0.0", "latest"} {
		f.set(tag, single(i+1))
	}
	tags, e := g.tags(ctx, repo, "preview-")
	if e != nil || !slices.Equal(tags, []string{"preview-a", "preview-b", "preview-c", "preview-d", "preview-e"}) {
		t.Fatal("pages or prefix:", tags, e)
	}
	if digest, e := g.bundle(ctx, repo, "preview-b"); e != nil || digest != layer(2) {
		t.Fatal(digest, e)
	}
	if got := repo.blob(layer(2)); got != repo.base+"/v2/app/hello/blobs/"+layer(2) {
		t.Fatal(got)
	}
	f.set("preview-typed", `{"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar","digest":"`+layer(8)+`"},{"mediaType":"`+BundleLayer+`","digest":"`+layer(9)+`"}]}`)
	if digest, e := g.bundle(ctx, repo, "preview-typed"); e != nil || digest != layer(9) {
		t.Fatal("typed layer among several:", digest, e)
	}
	for tag, manifest := range map[string]string{
		"preview-index":  `{"manifests":[{"digest":"` + layer(1) + `"}]}`,
		"preview-two":    `{"layers":[{"digest":"` + layer(1) + `"},{"digest":"` + layer(2) + `"}]}`,
		"preview-empty":  `{"layers":[]}`,
		"preview-sha512": `{"layers":[{"digest":"sha512:` + strings.Repeat("a", 128) + `"}]}`,
		"preview-broken": `{`,
	} {
		f.set(tag, manifest)
		_, e := g.bundle(ctx, repo, tag)
		var bad unusable
		if !asUnusable(e, &bad) {
			t.Fatalf("%s: a tag that can never be served must be told from an unreadable registry: %v", tag, e)
		}
	}
	// What the registry refuses or fails is never a statement about the tag.
	for _, status := range []int{401, 403, 500, 503} {
		f.mu.Lock()
		f.fail = status
		f.mu.Unlock()
		_, e := g.tags(ctx, repo, "preview-")
		_, e2 := g.bundle(ctx, repo, "preview-a")
		var bad unusable
		if e == nil || e2 == nil || asUnusable(e2, &bad) {
			t.Fatalf("status %d: %v %v", status, e, e2)
		}
		if strings.Contains(e.Error(), "/v2/") {
			t.Fatalf("status %d: message carries a URL path: %v", status, e)
		}
	}
}

func asUnusable(e error, target *unusable) bool {
	v, ok := e.(unusable)
	if ok {
		*target = v
	}
	return ok
}

type previewHarness struct {
	t        *testing.T
	c        *Controller
	registry *fakeRegistry
	now      time.Time
}

func previewFixture(t *testing.T, previews map[string]any, others ...runtime.Object) *previewHarness {
	t.Helper()
	f, repo := registryFixture(t)
	previews["source"] = repo.base + "/" + repo.name
	a, _ := fixture()
	a.SetName("hello")
	spec := a.Object["spec"].(map[string]any)
	spec["domain"] = "hello.example.test"
	spec["manifest"].(map[string]any)["env"] = map[string]any{"GREETING": "hi"}
	spec["readiness"] = map[string]any{"http": "/ready"}
	spec["secrets"] = []any{map[string]any{"env": "PASSWORD", "secretKeyRef": map[string]any{"name": "production", "key": "password"}}}
	spec["previews"] = previews
	d := fakeDynamic(append([]runtime.Object{a}, others...)...)
	d.PrependReactor("create", "apps", func(action ktesting.Action) (bool, runtime.Object, error) {
		object := action.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured)
		object.SetUID(types.UID("uid-" + object.GetName()))
		return false, nil, nil
	})
	h := &previewHarness{t: t, registry: f, now: time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)}
	h.c = &Controller{Clients: &Clients{Kube: fake.NewClientset(&core.Namespace{ObjectMeta: meta.ObjectMeta{Name: "demo"}}), Dynamic: d}, previewInline: true, now: func() time.Time { return h.now }}
	cached(t, h.c, true)
	return h
}

func (h *previewHarness) apps() map[string]*unstructured.Unstructured {
	h.t.Helper()
	list, e := h.c.Clients.Dynamic.Resource(Apps).Namespace("demo").List(context.Background(), meta.ListOptions{})
	if e != nil {
		h.t.Fatal(e)
	}
	out := map[string]*unstructured.Unstructured{}
	for i := range list.Items {
		out[list.Items[i].GetName()] = &list.Items[i]
	}
	return out
}

// round is one reconciliation of the owner: wait for the cache to hold what
// the API holds, decide, and store the decision as the controller would.
// Time moves on first, so that a reading is due every round.
func (h *previewHarness) round() map[string]map[string]any {
	h.t.Helper()
	h.now = h.now.Add(previewPoll)
	stored := h.apps()
	eventually(h.t, "cache did not catch up with the API", func() bool {
		cachedApps := h.c.cache.apps.GetStore().List()
		if len(cachedApps) != len(stored) {
			return false
		}
		for _, o := range cachedApps {
			u := o.(*unstructured.Unstructured)
			if s := stored[u.GetName()]; s == nil || s.GetResourceVersion() != u.GetResourceVersion() {
				return false
			}
		}
		return true
	})
	a := stored["hello"]
	spec, e := decodeApp(a)
	if e != nil {
		h.t.Fatal(e)
	}
	h.c.previews(context.Background(), a, spec)
	if e = h.c.status(context.Background(), a, nil, nil); e != nil {
		h.t.Fatal(e)
	}
	out := map[string]map[string]any{}
	for _, item := range statusPreviews(h.apps()["hello"]) {
		m := item.(map[string]any)
		out[m["tag"].(string)] = m
	}
	return out
}

// writes counts changes to Apps other than their status.
func (h *previewHarness) writes() int {
	n := 0
	for _, action := range h.c.Clients.Dynamic.(interface{ Actions() []ktesting.Action }).Actions() {
		if action.GetResource() == Apps && action.GetSubresource() == "" && slices.Contains([]string{"create", "update", "delete"}, action.GetVerb()) {
			n++
		}
	}
	return n
}

func (h *previewHarness) previewNames() []string {
	names := []string{}
	for name, a := range h.apps() {
		if a.GetLabels()[PreviewOf] != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func (h *previewHarness) condition() (string, string) {
	for _, m := range oldConditions(h.apps()["hello"]) {
		if m["type"] == "Previews" {
			return m["status"].(string), m["message"].(string)
		}
	}
	return "", ""
}

func states(entries map[string]map[string]any) map[string]string {
	out := map[string]string{}
	for tag, m := range entries {
		out[tag], _ = m["state"].(string)
	}
	return out
}

func TestPreviewsFollowRegistryTags(t *testing.T) {
	h := previewFixture(t, map[string]any{"max": int64(2), "secrets": []any{map[string]any{"env": "TOKEN", "secretKeyRef": map[string]any{"name": "preview", "key": "token"}}}})
	if got := h.round(); len(got) != 0 || len(h.previewNames()) != 0 {
		t.Fatal("previews without tags:", got)
	}
	h.registry.set("preview-a", single(1))
	h.registry.set("preview-b", single(2))
	h.registry.set("v1.0.0", single(3))
	entries := h.round()
	if got := h.previewNames(); !slices.Equal(got, []string{"a--hello", "b--hello"}) {
		t.Fatal("preview Apps:", got)
	}
	if entries["preview-a"]["domain"] != "a--hello.example.test" || entries["preview-a"]["app"] != "a--hello" || entries["preview-a"]["digest"] != layer(1) || entries["v1.0.0"] != nil {
		t.Fatalf("status: %v", entries)
	}
	child := h.apps()["a--hello"]
	spec, e := decodeApp(child)
	if e != nil {
		t.Fatal("the preview is not a valid App:", e)
	}
	owners := child.GetOwnerReferences()
	if len(owners) != 1 || owners[0].UID != h.apps()["hello"].GetUID() || owners[0].Controller == nil || !*owners[0].Controller {
		t.Fatalf("the preview is not owned by its App: %v", owners)
	}
	if spec.Domain != "a--hello.example.test" || spec.Manifest.Bundle.GetUrl() != h.registryBlob(1) || spec.Manifest.Bundle.Digest != layer(1) {
		t.Fatalf("domain or bundle: %v %v", spec.Domain, spec.Manifest.Bundle)
	}
	if spec.Manifest.Env["GREETING"] != "hi" || spec.Readiness.GetHttp() != "/ready" {
		t.Fatal("manifest settings were not inherited")
	}
	if spec.Scaling == nil || spec.Scaling.Min != 0 || spec.Scaling.Max != 1 || spec.Previews != nil {
		t.Fatalf("a preview scales from zero to one and has no previews of its own: %v", spec.Scaling)
	}
	if len(spec.Secrets) != 1 || spec.Secrets[0].Env != "TOKEN" || spec.Secrets[0].GetSecretKeyRef().GetName() != "preview" {
		t.Fatalf("a preview gets the previews secrets and never the App's own: %v", spec.Secrets)
	}
	if inherited, e := previewSpec(&wf.App{Manifest: spec.Manifest, Scaling: &wf.Scaling{Max: 4, Lobby: true}, Previews: &wf.Previews{}}, repository{}, &previewEntry{}); e != nil || inherited["scaling"].(map[string]any)["lobby"] != true {
		t.Fatalf("a preview inherits the lobby: %v %v", inherited, e)
	}
	routed := false
	for _, r := range h.c.routing().Routes {
		routed = routed || slices.Contains(r.Hosts, "a--hello.example.test")
	}
	if !routed {
		t.Fatal("the preview host is not routed")
	}

	// A steady registry changes nothing: no write, and the dates stay.
	changed := entries["preview-a"]["dateChange"]
	writes := h.writes()
	if again := h.round(); again["preview-a"]["dateChange"] != changed || h.writes() != writes {
		t.Fatalf("an unchanged tag was written again: %d writes", h.writes()-writes)
	}

	// The tag moves: the same preview App takes the new bundle.
	h.registry.set("preview-a", single(11))
	entries = h.round()
	spec, _ = decodeApp(h.apps()["a--hello"])
	if spec.Manifest.Bundle.Digest != layer(11) || entries["preview-a"]["dateChange"] == changed {
		t.Fatalf("moved tag: %v %v", spec.Manifest.Bundle.Digest, entries["preview-a"])
	}

	// A third tag over max 2: the one that changed longest ago gives way.
	h.registry.set("preview-c", single(3))
	entries = h.round()
	if got := states(entries); got["preview-a"] != previewActive || got["preview-c"] != previewActive || got["preview-b"] != previewOverLimit {
		t.Fatalf("limit: %v", got)
	}
	if got := h.previewNames(); !slices.Equal(got, []string{"a--hello", "c--hello"}) {
		t.Fatal("limit:", got)
	}

	// An unreadable registry withdraws nothing and says why.
	h.registry.mu.Lock()
	h.registry.fail = 503
	h.registry.mu.Unlock()
	entries = h.round()
	if got := h.previewNames(); !slices.Equal(got, []string{"a--hello", "c--hello"}) || len(entries) != 3 {
		t.Fatal("a failed reading changed the previews:", got, entries)
	}
	if value, message := h.condition(); value != "False" || !strings.Contains(message, "answered 503") {
		t.Fatal("condition:", value, message)
	}
	h.registry.mu.Lock()
	h.registry.fail = 0
	h.registry.mu.Unlock()

	// A removed tag takes its preview with it, and its place goes to the next.
	h.registry.set("preview-a", "")
	entries = h.round()
	if got := h.previewNames(); !slices.Equal(got, []string{"b--hello", "c--hello"}) || entries["preview-a"] != nil {
		t.Fatal("removed tag:", got, entries)
	}
	if value, _ := h.condition(); value != "True" {
		t.Fatal("condition after recovery:", value)
	}

	// Without the declaration there are no previews.
	owner := h.apps()["hello"]
	delete(owner.Object["spec"].(map[string]any), "previews")
	if _, e := h.c.Clients.Dynamic.Resource(Apps).Namespace("demo").Update(context.Background(), owner, meta.UpdateOptions{}); e != nil {
		t.Fatal(e)
	}
	if entries = h.round(); len(entries) != 0 || len(h.previewNames()) != 0 {
		t.Fatal("previews outlived their declaration:", entries, h.previewNames())
	}
	if value, _ := h.condition(); value != "" {
		t.Fatal("the Previews condition outlived the declaration")
	}
}

func (h *previewHarness) registryBlob(n int) string {
	source, _, _ := unstructured.NestedString(h.apps()["hello"].Object, "spec", "previews", "source")
	repo, _ := parseRepository(source)
	return repo.blob(layer(n))
}

func TestPreviewsExpireAndReturnWhenTheTagMoves(t *testing.T) {
	h := previewFixture(t, map[string]any{"ttlMs": int64(time.Hour / time.Millisecond)})
	h.registry.set("preview-a", single(1))
	entries := h.round()
	seen := h.now.UnixMilli()
	if entries["preview-a"]["state"] != previewActive || entries["preview-a"]["dateExpire"] != seen+int64(time.Hour/time.Millisecond) {
		t.Fatalf("expiry: %v", entries)
	}
	h.now = h.now.Add(59 * time.Minute)
	if entries = h.round(); entries["preview-a"]["state"] != previewActive {
		t.Fatal("expired early:", entries)
	}
	h.now = h.now.Add(time.Minute)
	entries = h.round()
	if entries["preview-a"]["state"] != previewExpired || len(h.previewNames()) != 0 {
		t.Fatal("not withdrawn after ttl:", entries, h.previewNames())
	}
	// The tag is still in the registry; reading it again must not revive it.
	if entries = h.round(); entries["preview-a"]["state"] != previewExpired || entries["preview-a"]["dateChange"] != seen || len(h.previewNames()) != 0 {
		t.Fatal("an expired tag came back without changing:", entries)
	}
	h.registry.set("preview-a", single(2))
	if entries = h.round(); entries["preview-a"]["state"] != previewActive || !slices.Equal(h.previewNames(), []string{"a--hello"}) {
		t.Fatal("a moved tag did not return:", entries)
	}
}

func TestPreviewsThatCannotBeServedAreReported(t *testing.T) {
	taken := &unstructured.Unstructured{Object: map[string]any{"apiVersion": Group + "/v1alpha1", "kind": "App", "metadata": map[string]any{"name": "taken--hello", "namespace": "demo", "uid": "22222222-2222-4222-8222-222222222222"}, "spec": map[string]any{"domain": "taken.example.test", "manifest": map[string]any{"bundle": map[string]any{"url": "http://assets/app.tar.gz", "digest": "sha256:" + strings.Repeat("b", 64)}}}}}
	h := previewFixture(t, map[string]any{}, taken)
	h.registry.set("preview-x_y", single(1))
	h.round()
	h.registry.set("preview-x.y", single(2))                      // same alias, seen later
	h.registry.set("preview-__", single(3))                       // nothing to name it
	h.registry.set("preview-"+strings.Repeat("l", 60), single(4)) // label over 63
	h.registry.set("preview-index", `{"manifests":[{"digest":"`+layer(5)+`"}]}`)
	h.registry.set("preview-taken", single(6))
	entries := h.round()
	want := map[string]string{"preview-x_y": previewActive, "preview-x.y": previewConflict, "preview-__": previewInvalid, "preview-" + strings.Repeat("l", 60): previewInvalid, "preview-index": previewInvalid, "preview-taken": previewRejected}
	for tag, state := range want {
		if entries[tag]["state"] != state || (state != previewActive && entries[tag]["message"] == nil) {
			t.Fatalf("%s: %v, want %s with a message", tag, entries[tag], state)
		}
	}
	if got := h.previewNames(); !slices.Equal(got, []string{"x-y--hello"}) {
		t.Fatal("preview Apps:", got)
	}
	if spec, _ := decodeApp(h.apps()["taken--hello"]); spec.Domain != "taken.example.test" {
		t.Fatal("an App that is not a preview was changed")
	}
	// A leader that has read nothing yet keeps what the last one recorded.
	h.c.previewMu.Lock()
	h.c.readings, h.c.previewStates = nil, nil
	h.c.previewMu.Unlock()
	owner := h.apps()["hello"]
	if e := h.c.status(context.Background(), owner, nil, nil); e != nil {
		t.Fatal(e)
	}
	if kept := statusPreviews(h.apps()["hello"]); len(kept) != len(want) {
		t.Fatalf("a status write lost the tag table: %d of %d", len(kept), len(want))
	}
	// Its first reading fails: the recorded table still decides, and the
	// preview that was served stays.
	h.registry.mu.Lock()
	h.registry.fail = 500
	h.registry.mu.Unlock()
	entries = h.round()
	if got := h.previewNames(); len(entries) != len(want) || entries["preview-x_y"]["state"] != previewActive || !slices.Equal(got, []string{"x-y--hello"}) {
		t.Fatal("a new leader's failed first reading withdrew previews:", states(entries), got)
	}
}

func TestPreviewAliasStaysWithTheTagThatHoldsIt(t *testing.T) {
	h := previewFixture(t, map[string]any{})
	check := func(holder string, n int, want map[string]string) {
		t.Helper()
		if got := states(h.round()); !maps.Equal(got, want) {
			t.Fatalf("states: %v, want %v", got, want)
		}
		if got := h.previewNames(); !slices.Equal(got, []string{"x-y--hello"}) {
			t.Fatal("preview Apps:", got)
		}
		child := h.apps()["x-y--hello"]
		if spec, e := decodeApp(child); e != nil || spec.Manifest.Bundle.Digest != layer(n) || child.GetAnnotations()[PreviewTag] != holder {
			t.Fatalf("serves %v of %s, want %s of %s: %v", spec.GetManifest().GetBundle(), child.GetAnnotations()[PreviewTag], layer(n), holder, e)
		}
	}
	h.registry.set("preview-x_y", single(1))
	check("preview-x_y", 1, map[string]string{"preview-x_y": previewActive})
	h.registry.set("preview-x.y", single(2))
	check("preview-x_y", 1, map[string]string{"preview-x_y": previewActive, "preview-x.y": previewConflict})
	// The holder moves, to the other tag's bundle at last: it is still the holder.
	for _, n := range []int{3, 2} {
		h.registry.set("preview-x_y", single(n))
		check("preview-x_y", n, map[string]string{"preview-x_y": previewActive, "preview-x.y": previewConflict})
	}
	// Once it is gone the other tag holds the alias, and keeps it from then on,
	// even though its bundle is the same.
	h.registry.set("preview-x_y", "")
	check("preview-x.y", 2, map[string]string{"preview-x.y": previewActive})
}

func TestPreviewsWaitForTheFirstReadingOfANewSource(t *testing.T) {
	h := previewFixture(t, map[string]any{"max": int64(1)})
	h.registry.set("preview-a", single(1))
	h.registry.set("preview-b", single(2))
	h.round()
	before := h.apps()["a--hello"]
	// The new repository cannot be read. The larger max also makes room for a
	// preview that has no App yet.
	other, repo := registryFixture(t)
	other.fail = 503
	owner := h.apps()["hello"]
	owner.Object["spec"].(map[string]any)["previews"] = map[string]any{"source": repo.base + "/" + repo.name, "max": int64(2)}
	if _, e := h.c.Clients.Dynamic.Resource(Apps).Namespace("demo").Update(context.Background(), owner, meta.UpdateOptions{}); e != nil {
		t.Fatal(e)
	}
	writes := h.writes()
	entries := h.round()
	if h.writes() != writes || !reflect.DeepEqual(h.apps()["a--hello"].Object, before.Object) || !slices.Equal(h.previewNames(), []string{"a--hello"}) {
		t.Fatal("a preview was written from the old repository's table:", h.previewNames(), h.apps()["a--hello"])
	}
	if entries["preview-a"]["state"] != previewActive || entries["preview-b"]["state"] != previewRejected || entries["preview-b"]["message"] == nil {
		t.Fatal("states before the first reading:", entries)
	}
	other.mu.Lock()
	other.fail = 0
	other.mu.Unlock()
	other.set("preview-a", single(3))
	entries = h.round()
	spec, e := decodeApp(h.apps()["a--hello"])
	if e != nil || spec.Manifest.Bundle.GetUrl() != repo.blob(layer(3)) || spec.Manifest.Bundle.Digest != layer(3) || len(entries) != 1 {
		t.Fatal("the new repository was not followed:", spec, entries, e)
	}
}

func TestPreviewAppsAreChangedOnlyThroughTheirOwner(t *testing.T) {
	clients, api := apiFixture(t)
	ctx := context.Background()
	tenant := func(q interface{ Header() http.Header }) { q.Header().Set("wafl-tenant", "demo") }
	add := connect.NewRequest(&wf.AppAddRequest{Alias: Ptr("hello"), Domain: "hello.example.test", Manifest: &wf.Manifest{Bundle: &wf.Asset{Kind: &wf.Asset_Url{Url: "http://assets/app.tar.gz"}, Digest: "sha256:" + strings.Repeat("a", 64)}}, Previews: &wf.Previews{Source: "registry.example.test/app/hello", Max: 3}})
	tenant(add)
	added, e := api.Add(ctx, add)
	if e != nil || added.Msg.Previews.GetSource() != "registry.example.test/app/hello" || added.Msg.Previews.GetMax() != 3 {
		t.Fatal("previews declaration did not round-trip:", added, e)
	}
	for _, bad := range []*wf.Previews{{Source: "not a repository"}, {Source: "r.example/x", Tags: "no-star"}, {Source: "r.example/x", Max: 51}} {
		q := connect.NewRequest(&wf.AppAddRequest{Alias: Ptr("bad"), Domain: "bad.example.test", Manifest: add.Msg.Manifest, Previews: bad})
		tenant(q)
		if _, e := api.Add(ctx, q); connect.CodeOf(e) != connect.CodeInvalidArgument {
			t.Fatalf("%v accepted: %v", bad, e)
		}
	}
	stored, _ := clients.Dynamic.Resource(Apps).Namespace("demo").Get(ctx, "hello", meta.GetOptions{})
	child := &unstructured.Unstructured{Object: map[string]any{"apiVersion": Group + "/v1alpha1", "kind": "App", "spec": map[string]any{"domain": "a--hello.example.test", "scaling": map[string]any{"max": int64(1)}, "manifest": map[string]any{"bundle": map[string]any{"url": "http://registry/v2/app/hello/blobs/" + layer(1), "digest": layer(1)}}}}}
	child.SetName("a--hello")
	child.SetNamespace("demo")
	child.SetLabels(map[string]string{PreviewOf: string(stored.GetUID())})
	child.SetOwnerReferences([]meta.OwnerReference{owner(stored)})
	if _, e = clients.Dynamic.Resource(Apps).Namespace("demo").Create(ctx, child, meta.CreateOptions{}); e != nil {
		t.Fatal(e)
	}
	ref := &wf.AppRef{Key: &wf.AppRef_Alias{Alias: "a--hello"}}
	get := connect.NewRequest(&wf.AppGetRequest{Ref: ref})
	tenant(get)
	got, e := api.Get(ctx, get)
	if e != nil || got.Msg.Status.GetPreviewOf() != "hello" {
		t.Fatal("a preview does not name its owner:", got, e)
	}
	patch := connect.NewRequest(&wf.AppPatchRequest{Ref: ref, Replicas: Ptr(uint32(3))})
	tenant(patch)
	if _, e = api.Patch(ctx, patch); connect.CodeOf(e) != connect.CodeFailedPrecondition {
		t.Fatal("a preview was patched directly:", e)
	}
	erase := connect.NewRequest(ref)
	tenant(erase)
	if _, e = api.Erase(ctx, erase); connect.CodeOf(e) != connect.CodeFailedPrecondition {
		t.Fatal("a preview was erased directly:", e)
	}
	if _, e = clients.Dynamic.Resource(Apps).Namespace("demo").Get(ctx, "a--hello", meta.GetOptions{}); e != nil {
		t.Fatal("the preview is gone:", e)
	}
}

// The whole path, as the leader runs it: the owner's reconciliation reads the
// registry in the background and creates the preview App, and the preview App
// is then reconciled like any App, into a Deployment that waits at zero.
func TestReconcileTurnsATagIntoAnAppThatStartsOnDemand(t *testing.T) {
	f, repo := registryFixture(t)
	f.set("preview-pr-7", single(7))
	c, kube, dynamic := steadyFixture(t)
	dynamic.PrependReactor("create", "apps", func(action ktesting.Action) (bool, runtime.Object, error) {
		object := action.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured)
		object.SetUID(types.UID("33333333-3333-4333-8333-333333333333"))
		return false, nil, nil
	})
	ctx := context.Background()
	owner, e := dynamic.Resource(Apps).Namespace("demo").Get(ctx, "example", meta.GetOptions{})
	if e != nil {
		t.Fatal(e)
	}
	owner.Object["spec"].(map[string]any)["previews"] = map[string]any{"source": repo.base + "/" + repo.name}
	if _, e = dynamic.Resource(Apps).Namespace("demo").Update(ctx, owner, meta.UpdateOptions{}); e != nil {
		t.Fatal(e)
	}
	cached(t, c, true)
	eventually(t, "the owner did not get a preview App", func() bool {
		if _, e := c.reconcile(ctx, "demo/example"); e != nil {
			return false
		}
		child, _, _ := c.cache.apps.GetStore().GetByKey("demo/pr-7--example")
		return child != nil
	})
	eventually(t, "the preview App did not get a Deployment", func() bool {
		_, _ = c.reconcile(ctx, "demo/pr-7--example")
		list, e := kube.AppsV1().Deployments("demo").List(ctx, meta.ListOptions{LabelSelector: AppUID + "=33333333-3333-4333-8333-333333333333"})
		return e == nil && len(list.Items) == 1
	})
	list, _ := kube.AppsV1().Deployments("demo").List(ctx, meta.ListOptions{LabelSelector: AppUID + "=33333333-3333-4333-8333-333333333333"})
	d := list.Items[0]
	if *d.Spec.Replicas != 0 {
		t.Fatalf("a preview nobody asked for runs %d executions", *d.Spec.Replicas)
	}
	manifest := d.Spec.Template.Annotations[Manifest]
	if !strings.Contains(manifest, repo.blob(layer(7))) || !strings.Contains(manifest, layer(7)) {
		t.Fatal("the execution does not run the tag's bundle:", manifest)
	}
	for _, env := range d.Spec.Template.Spec.Containers[0].Env {
		if env.Name == "TOKEN" {
			t.Fatal("the owner's Secret reached its preview")
		}
	}
	eventually(t, "the owner's status does not list the preview", func() bool {
		_, _ = c.reconcile(ctx, "demo/example")
		stored, e := dynamic.Resource(Apps).Namespace("demo").Get(ctx, "example", meta.GetOptions{})
		if e != nil {
			return false
		}
		v, e := appValue(stored)
		return e == nil && len(v.Status.Previews) == 1 && v.Status.Previews[0].Alias == "pr-7" && v.Status.Previews[0].State == previewActive && v.Status.Previews[0].Domain == "pr-7--example.test" && v.Status.PreviewsMessage == ""
	})
}
