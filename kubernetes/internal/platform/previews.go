package platform

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/cache"
)

// A preview is an App the controller owns: it is labelled with the UID of the
// App it previews, owned by it, and served at <alias>--<domain>. Everything
// after its creation (Deployment, routes, start on the first request, logs,
// removal with its owner) is what any App gets.
const PreviewOf = Group + "/preview-of"
const PreviewTag = Group + "/preview-tag"
const PreviewSpec = Group + "/preview-spec"

const previewPoll = 30 * time.Second
const previewRead = time.Minute

// Preview states, as App.status.previews reports them.
const (
	previewActive    = "Active"
	previewExpired   = "Expired"
	previewOverLimit = "OverLimit"
	previewConflict  = "Conflict"
	previewInvalid   = "Invalid"
	previewRejected  = "Rejected"
)

// tagReading is what the registry said of one tag: its bundle, or why the tag
// cannot be a preview however often it is read.
type tagReading struct{ digest, problem string }

// reading is the leader's memory of one App's repository. tags is the last
// successful listing and stays through failed attempts: a registry that cannot
// be read withdraws nothing.
type reading struct {
	declared string // repository and prefix this reading is of
	at       time.Time
	running  bool
	tags     map[string]tagReading
	skipped  int
	err      error
}

// previewState is what reconciliation last decided, for status().
type previewState struct {
	entries []any
	message string
}

// unusable marks a tag whose content can never be served, as opposed to a
// registry that could not be read.
type unusable struct{ error }

func tagPrefix(pattern string) (string, error) {
	if pattern == "" {
		pattern = "preview-*"
	}
	prefix, ok := strings.CutSuffix(pattern, "*")
	if !ok || strings.Contains(prefix, "*") || len(pattern) > 128 || (prefix != "" && !tagName.MatchString(prefix)) {
		return "", errors.New(`previews.tags must be a tag prefix followed by "*"`)
	}
	return prefix, nil
}

// previewAlias is the DNS form of what "*" matched: lowercase letters and
// digits, every other run of characters one hyphen. It never contains "--",
// which separates it from the App's own name.
func previewAlias(tag, prefix string) string {
	var b strings.Builder
	for _, c := range strings.ToLower(strings.TrimPrefix(tag, prefix)) {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteRune(c)
		} else if b.Len() > 0 && !strings.HasSuffix(b.String(), "-") {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

func validPreviews(v *wf.App) error {
	p := v.Previews
	if p == nil {
		return nil
	}
	if v.Domain == "" || len(v.Listeners) > 0 {
		return errors.New("previews need an HTTP domain")
	}
	if _, e := parseRepository(p.Source); e != nil {
		return e
	}
	if _, e := tagPrefix(p.Tags); e != nil {
		return e
	}
	if p.Max > 50 {
		return errors.New("previews.max is at most 50")
	}
	seen := map[string]bool{}
	for _, s := range p.Secrets {
		ref := s.GetSecretKeyRef()
		if s == nil || !secretEnv.MatchString(s.Env) || s.Env == "PORT" || seen[s.Env] || len(p.Secrets) > 64 {
			return errors.New("invalid or repeated previews Secret environment name")
		}
		seen[s.Env] = true
		if _, exists := v.Manifest.GetEnv()[s.Env]; exists {
			return errors.New("previews Secret environment conflicts with manifest.env")
		}
		if ref == nil || len(validation.IsDNS1123Subdomain(ref.Name)) != 0 || len(validation.IsConfigMapKey(ref.Key)) != 0 {
			return errors.New("previews secrets must be secretKeyRef references")
		}
	}
	return nil
}

func (c *Controller) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

// previewApps are the Apps this controller made for a's tags, from the cache.
func (c *Controller) previewApps(a *unstructured.Unstructured) []*unstructured.Unstructured {
	found, _ := c.cache.apps.GetIndexer().ByIndex(cache.NamespaceIndex, a.GetNamespace())
	out := []*unstructured.Unstructured{}
	for _, o := range found {
		child := o.(*unstructured.Unstructured)
		if child.GetLabels()[PreviewOf] == string(a.GetUID()) && child.GetDeletionTimestamp() == nil {
			out = append(out, child)
		}
	}
	return out
}

// read returns the last reading of the declared repository and starts another
// in the background when it is due. Reconciliation has one worker and never
// waits for a registry.
func (c *Controller) read(ctx context.Context, key string, uid types.UID, repo repository, prefix string) reading {
	declared := repo.base + "/" + repo.name + " " + prefix
	c.previewMu.Lock()
	defer c.previewMu.Unlock()
	if c.readings == nil {
		c.readings = map[types.UID]*reading{}
	}
	r := c.readings[uid]
	if r == nil || r.declared != declared {
		r = &reading{declared: declared}
		c.readings[uid] = r
	}
	if !r.running && (r.at.IsZero() || c.clock().Sub(r.at) >= previewPoll) {
		r.running = true
		run := func() {
			readCtx, cancel := context.WithTimeout(ctx, previewRead)
			tags, skipped, e := c.fetch(readCtx, repo, prefix)
			cancel()
			if !c.previewInline {
				c.previewMu.Lock()
				defer c.previewMu.Unlock()
			}
			r.running, r.at, r.err = false, c.clock(), e
			if e == nil {
				r.tags, r.skipped = tags, skipped
			}
			if !c.previewInline {
				c.queue.Add(key)
			}
		}
		if c.previewInline {
			run()
		} else {
			go run()
		}
	}
	return *r
}

func (c *Controller) fetch(ctx context.Context, repo repository, prefix string) (map[string]tagReading, int, error) {
	g := c.registry
	if g == nil {
		g = newRegistry()
	}
	tags, e := g.tags(ctx, repo, prefix)
	if e != nil {
		return nil, 0, e
	}
	skipped := 0
	if len(tags) > registryTags {
		skipped, tags = len(tags)-registryTags, tags[:registryTags]
	}
	out := map[string]tagReading{}
	for _, tag := range tags {
		digest, e := g.bundle(ctx, repo, tag)
		var bad unusable
		switch {
		case errors.Is(e, errNoRepository):
			// Removed between the listing and this read.
		case errors.As(e, &bad):
			out[tag] = tagReading{problem: e.Error()}
		case e != nil:
			return nil, 0, e
		default:
			out[tag] = tagReading{digest: digest}
		}
	}
	return out, skipped, nil
}

type previewEntry struct {
	tag, alias, digest, problem string
	app, domain, state, message string
	change, expire              int64
}

// storedPreviews reads the table the controller last wrote. It is the only
// record of when a tag changed, so it is kept through leader changes.
func storedPreviews(a *unstructured.Unstructured) map[string]previewEntry {
	out := map[string]previewEntry{}
	list, _, _ := unstructured.NestedSlice(a.Object, "status", "previews")
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		e := previewEntry{}
		e.tag, _ = m["tag"].(string)
		e.digest, _ = m["digest"].(string)
		e.change, _, _ = unstructured.NestedInt64(m, "dateChange")
		if e.state, _ = m["state"].(string); e.state == previewInvalid && e.digest == "" {
			e.problem, _ = m["message"].(string)
		}
		if e.tag != "" {
			out[e.tag] = e
		}
	}
	return out
}

// previews reconciles the previews of one App and returns when to look again.
// It never fails the App: what goes wrong is reported in its status.
func (c *Controller) previews(ctx context.Context, a *unstructured.Unstructured, spec *wf.App) time.Duration {
	uid := a.GetUID()
	if a.GetLabels()[PreviewOf] != "" {
		return 0
	}
	children := c.previewApps(a)
	api := c.Clients.Dynamic.Resource(Apps).Namespace(a.GetNamespace())
	remove := func(child *unstructured.Unstructured) {
		e := api.Delete(ctx, child.GetName(), meta.DeleteOptions{PropagationPolicy: Ptr(meta.DeletePropagationForeground), Preconditions: &meta.Preconditions{UID: Ptr(child.GetUID())}})
		if e != nil && !apierrors.IsNotFound(e) {
			slog.Error("remove preview", "app", a.GetNamespace()+"/"+a.GetName(), "preview", child.GetName(), "error", e)
		}
	}
	report := func(entries []any, message string) {
		c.previewMu.Lock()
		defer c.previewMu.Unlock()
		if c.previewStates == nil {
			c.previewStates = map[types.UID]previewState{}
		}
		c.previewStates[uid] = previewState{entries: entries, message: message}
	}
	p := spec.Previews
	if p == nil {
		for _, child := range children {
			remove(child)
		}
		c.previewMu.Lock()
		delete(c.readings, uid)
		c.previewMu.Unlock()
		report(nil, "")
		return 0
	}
	now := c.clock()
	table := storedPreviews(a)
	repo, e := parseRepository(p.Source)
	prefix, e2 := tagPrefix(p.Tags)
	if e = errors.Join(e, e2, validPreviews(spec)); e != nil {
		report(statusPreviews(a), strings.ReplaceAll(e.Error(), "\n", "; "))
		return previewPoll
	}
	r := c.read(ctx, a.GetNamespace()+"/"+a.GetName(), uid, repo, prefix)
	message := ""
	if r.tags != nil {
		next := map[string]previewEntry{}
		for tag, t := range r.tags {
			entry := previewEntry{tag: tag, digest: t.digest, problem: t.problem, change: now.UnixMilli()}
			if old, ok := table[tag]; ok && old.digest == t.digest && old.change > 0 {
				entry.change = old.change
			}
			next[tag] = entry
		}
		table = next
		if r.skipped > 0 {
			message = fmt.Sprintf("%d more tags match and are not followed; at most %d are", r.skipped, registryTags)
		}
	}
	if r.err != nil {
		message = r.err.Error()
	}
	// Decide every tag. Order matters: a tag that cannot be served or has
	// expired takes neither an alias nor a place in the limit.
	entries := make([]*previewEntry, 0, len(table))
	for _, entry := range table {
		entry := entry
		entry.alias = previewAlias(entry.tag, prefix)
		entries = append(entries, &entry)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].tag < entries[j].tag })
	ttl := int64(p.TtlMs)
	candidates := []*previewEntry{}
	for _, entry := range entries {
		name, domain := entry.alias+"--"+a.GetName(), entry.alias+"--"+spec.Domain
		label, _, _ := strings.Cut(domain, ".")
		if ttl > 0 {
			entry.expire = entry.change + ttl
		}
		switch {
		case entry.problem != "":
			entry.state, entry.message = previewInvalid, entry.problem
		case !strings.HasPrefix(entry.tag, prefix) || entry.alias == "":
			entry.state, entry.message = previewInvalid, "the tag has no letters or digits to name a preview"
		case len(label) > 63 || len(domain) > 253 || len(validation.IsDNS1123Subdomain(name)) != 0:
			entry.state, entry.message = previewInvalid, "the preview name exceeds the DNS length limits; use a shorter tag"
		case ttl > 0 && now.UnixMilli() >= entry.expire:
			entry.state, entry.message = previewExpired, "the tag has not changed within previews.ttlMs"
		default:
			entry.app, entry.domain = name, domain
			candidates = append(candidates, entry)
		}
	}
	// Two tags of one alias: the one its preview App serves keeps it, or else the
	// one seen first, so a new tag never takes a running preview away.
	served := map[string]string{}
	for _, child := range children {
		served[child.GetName()] = child.GetAnnotations()[PreviewTag]
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		x, y := candidates[i], candidates[j]
		if held := served[x.app] == x.tag; held != (served[y.app] == y.tag) {
			return held
		}
		return x.change < y.change
	})
	holders := map[string]*previewEntry{}
	free := candidates[:0]
	for _, entry := range candidates {
		if holder := holders[entry.alias]; holder != nil {
			entry.state, entry.message, entry.app, entry.domain = previewConflict, "tag "+holder.tag+" already has this alias", "", ""
			continue
		}
		holders[entry.alias] = entry
		free = append(free, entry)
	}
	limit := int(p.Max)
	if limit == 0 {
		limit = 5
	}
	// The most recently changed tags are kept.
	sort.SliceStable(free, func(i, j int) bool { return free[i].change > free[j].change })
	wanted := map[string]*previewEntry{}
	for i, entry := range free {
		if i >= limit {
			entry.state, entry.message, entry.app, entry.domain = previewOverLimit, fmt.Sprintf("more than previews.max (%d) tags changed after this one", limit), "", ""
			continue
		}
		entry.state = previewActive
		wanted[entry.app] = entry
	}
	existing := map[string]*unstructured.Unstructured{}
	for _, child := range children {
		if wanted[child.GetName()] == nil {
			remove(child)
		} else {
			existing[child.GetName()] = child
		}
	}
	for name, entry := range wanted {
		if e := c.applyPreview(ctx, a, spec, repo, entry, existing[name], r.tags != nil); e != nil {
			entry.state, entry.message = previewRejected, e.Error()
		}
	}
	out := make([]any, 0, len(entries))
	for _, entry := range entries {
		m := map[string]any{"tag": entry.tag, "alias": entry.alias, "state": entry.state, "dateChange": entry.change}
		for key, value := range map[string]string{"digest": entry.digest, "app": entry.app, "domain": entry.domain, "message": entry.message} {
			if value != "" {
				m[key] = value
			}
		}
		if entry.expire > 0 {
			m["dateExpire"] = entry.expire
		}
		out = append(out, m)
	}
	report(out, message)
	return previewPoll
}

// statusPreviews is the stored table as it is, for a round that decides nothing.
func statusPreviews(a *unstructured.Unstructured) []any {
	list, _, _ := unstructured.NestedSlice(a.Object, "status", "previews")
	return list
}

func previewSpec(spec *wf.App, repo repository, entry *previewEntry) (map[string]any, error) {
	manifest := clone(spec.Manifest)
	manifest.Bundle = &wf.Asset{Kind: &wf.Asset_Url{Url: repo.blob(entry.digest)}, Digest: entry.digest}
	// One execution at most, and none while nobody is looking.
	scaling := &wf.Scaling{Max: 1}
	if s := spec.Scaling; s != nil {
		scaling.Target, scaling.UpMs, scaling.DownMs, scaling.IdleMs, scaling.Waiting, scaling.WaitMs, scaling.Lobby = s.Target, s.UpMs, s.DownMs, s.IdleMs, s.Waiting, s.WaitMs, s.Lobby
	}
	child := &wf.App{Name: spec.Name, Domain: entry.domain, Manifest: manifest, Scaling: scaling, Readiness: spec.Readiness, Rollout: spec.Rollout, Secrets: spec.Previews.Secrets}
	return appSpec(child)
}

// applyPreview creates the preview App or brings it to the tag's bundle and the
// owner's current settings. Until the declared repository was read, the digest
// may be of another one, so nothing is written. The returned error is why the
// preview is not served.
func (c *Controller) applyPreview(ctx context.Context, a *unstructured.Unstructured, spec *wf.App, repo repository, entry *previewEntry, child *unstructured.Unstructured, read bool) error {
	desired, e := previewSpec(spec, repo, entry)
	if e != nil {
		return errors.New("the App's settings cannot be given to a preview")
	}
	api := c.Clients.Dynamic.Resource(Apps).Namespace(a.GetNamespace())
	// Compare what was asked for, not the stored spec: the API server adds defaults.
	asked := digest(desired)
	if child == nil && !read {
		return errors.New("the repository has not been read yet")
	}
	if child == nil {
		object := &unstructured.Unstructured{Object: map[string]any{"apiVersion": Group + "/v1alpha1", "kind": "App", "spec": desired}}
		object.SetName(entry.app)
		object.SetNamespace(a.GetNamespace())
		object.SetLabels(map[string]string{PreviewOf: string(a.GetUID())})
		object.SetAnnotations(map[string]string{PreviewTag: entry.tag, PreviewSpec: asked})
		object.SetOwnerReferences([]meta.OwnerReference{owner(a)})
		_, e = api.Create(ctx, object, meta.CreateOptions{})
		if apierrors.IsAlreadyExists(e) {
			// Either the cache has not seen our own App yet, or the name is taken.
			other, e := api.Get(ctx, entry.app, meta.GetOptions{})
			if e == nil && other.GetLabels()[PreviewOf] != string(a.GetUID()) {
				return errors.New("an App named " + entry.app + " already exists")
			}
			return nil
		}
		if e != nil {
			slog.Error("create preview", "app", a.GetNamespace()+"/"+a.GetName(), "preview", entry.app, "error", e)
			return errors.New("the preview App could not be created")
		}
		return nil
	}
	if have := child.GetAnnotations(); read && (have[PreviewSpec] != asked || have[PreviewTag] != entry.tag) {
		next := child.DeepCopy()
		next.Object["spec"] = desired
		annotations := next.GetAnnotations()
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[PreviewTag], annotations[PreviewSpec] = entry.tag, asked
		next.SetAnnotations(annotations)
		if _, e = api.Update(ctx, next, meta.UpdateOptions{}); e != nil && !apierrors.IsConflict(e) {
			slog.Error("update preview", "app", a.GetNamespace()+"/"+a.GetName(), "preview", entry.app, "error", e)
			return errors.New("the preview App could not be updated")
		}
		return nil
	}
	conditions, _, _ := unstructured.NestedSlice(child.Object, "status", "conditions")
	for _, item := range conditions {
		if m, ok := item.(map[string]any); ok && m["type"] == "Accepted" && m["status"] == "False" {
			message, _ := m["message"].(string)
			return errors.New(message)
		}
	}
	return nil
}
