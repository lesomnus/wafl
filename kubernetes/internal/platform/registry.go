package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"
)

// BundleLayer marks the bundle in a manifest with several layers. A manifest
// with one layer needs no media type: that layer is the bundle.
const BundleLayer = "application/vnd.wafl.bundle.v1.tar+gzip"

var repositoryName = regexp.MustCompile(`^[a-z0-9]+([._-]+[a-z0-9]+)*(/[a-z0-9]+([._-]+[a-z0-9]+)*)*$`)
var registryHost = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[0-9]{1,5})?$`)
var tagName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
var sha256Digest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// At most this many tags of one repository are followed; the rest are named in
// the App's status message.
const registryTags = 200

// repository is an OCI distribution repository read without credentials. The
// runner downloads bundles the same way, so a registry that asks for a token,
// even an anonymous one, is not supported yet.
type repository struct {
	base string // scheme://host[:port]
	name string
}

func parseRepository(source string) (repository, error) {
	scheme, rest := "https", source
	for _, s := range []string{"http", "https"} {
		if v, ok := strings.CutPrefix(source, s+"://"); ok {
			scheme, rest = s, v
		}
	}
	host, name, ok := strings.Cut(rest, "/")
	if !ok || len(source) > 512 || !registryHost.MatchString(host) || !repositoryName.MatchString(name) {
		return repository{}, errors.New("previews.source must be [http://|https://]host[:port]/name")
	}
	return repository{base: scheme + "://" + host, name: name}, nil
}

// blob is the URL a runner downloads the bundle from.
func (r repository) blob(digest string) string {
	return r.base + "/v2/" + r.name + "/blobs/" + digest
}

type registry struct{ http *http.Client }

func newRegistry() *registry {
	return &registry{http: &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 {
			return errors.New("too many registry redirects")
		}
		return nil
	}}}
}

func (g *registry) get(ctx context.Context, address, accept string, limit int64) ([]byte, http.Header, error) {
	q, e := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if e != nil {
		return nil, nil, errors.New("invalid registry address")
	}
	if accept != "" {
		q.Header.Set("Accept", accept)
	}
	response, e := g.http.Do(q)
	if e != nil {
		// The error of net/http quotes the URL; the host is enough to act on.
		return nil, nil, fmt.Errorf("registry %s cannot be reached", q.URL.Host)
	}
	defer response.Body.Close()
	switch {
	case response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden:
		return nil, nil, fmt.Errorf("registry %s asks for credentials; previews read anonymously", q.URL.Host)
	case response.StatusCode == http.StatusNotFound:
		return nil, nil, errNoRepository
	case response.StatusCode != http.StatusOK:
		return nil, nil, fmt.Errorf("registry %s answered %d", q.URL.Host, response.StatusCode)
	}
	b, e := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if e != nil || int64(len(b)) > limit {
		return nil, nil, fmt.Errorf("registry %s sent an unreadable or oversized answer", q.URL.Host)
	}
	return b, response.Header, nil
}

var errNoRepository = errors.New("not found in the registry")

// tags lists every tag with the given prefix, sorted. A repository that does
// not exist yet has no tags; nothing was pushed to it.
func (g *registry) tags(ctx context.Context, r repository, prefix string) ([]string, error) {
	seen := map[string]bool{}
	next := r.base + "/v2/" + r.name + "/tags/list?n=1000"
	for page := 0; next != ""; page++ {
		if page == 50 {
			return nil, errors.New("registry tag listing does not end")
		}
		b, header, e := g.get(ctx, next, "application/json", 4<<20)
		if errors.Is(e, errNoRepository) && page == 0 {
			return nil, nil
		}
		if e != nil {
			return nil, e
		}
		var list struct {
			Tags []string `json:"tags"`
		}
		if json.Unmarshal(b, &list) != nil {
			return nil, errors.New("registry sent an invalid tag list")
		}
		for _, tag := range list.Tags {
			if tagName.MatchString(tag) && strings.HasPrefix(tag, prefix) {
				seen[tag] = true
			}
		}
		next, e = nextPage(next, header.Get("Link"))
		if e != nil {
			return nil, e
		}
	}
	out := make([]string, 0, len(seen))
	for tag := range seen {
		out = append(out, tag)
	}
	sort.Strings(out)
	return out, nil
}

// nextPage follows `Link: <...>; rel="next"` within the same registry only.
func nextPage(current, link string) (string, error) {
	for _, part := range strings.Split(link, ",") {
		target, params, ok := strings.Cut(strings.TrimSpace(part), ";")
		if !ok || !strings.Contains(params, `rel="next"`) || !strings.HasPrefix(target, "<") || !strings.HasSuffix(target, ">") {
			continue
		}
		base, e := url.Parse(current)
		if e != nil {
			return "", errors.New("invalid registry address")
		}
		u, e := base.Parse(target[1 : len(target)-1])
		if e != nil || u.Host != base.Host || u.Scheme != base.Scheme {
			return "", errors.New("registry tag listing continues on another host")
		}
		return u.String(), nil
	}
	return "", nil
}

// bundle resolves a tag to the digest of its bundle layer. The digest is of the
// compressed archive as pushed, which is what Asset.digest pins.
func (g *registry) bundle(ctx context.Context, r repository, tag string) (string, error) {
	accept := "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"
	b, _, e := g.get(ctx, r.base+"/v2/"+r.name+"/manifests/"+tag, accept, 4<<20)
	if e != nil {
		return "", e
	}
	var manifest struct {
		Manifests []json.RawMessage `json:"manifests"`
		Layers    []struct {
			MediaType string `json:"mediaType"`
			Digest    string `json:"digest"`
		} `json:"layers"`
	}
	if json.Unmarshal(b, &manifest) != nil {
		return "", unusable{errors.New("invalid manifest")}
	}
	if len(manifest.Manifests) > 0 {
		return "", unusable{errors.New("an image index has no single bundle; push one manifest")}
	}
	found := ""
	for _, layer := range manifest.Layers {
		if len(manifest.Layers) != 1 && layer.MediaType != BundleLayer {
			continue
		}
		if found != "" {
			return "", unusable{errors.New("manifest has more than one bundle layer")}
		}
		found = layer.Digest
	}
	if found == "" {
		return "", unusable{errors.New("manifest has no bundle layer: push the archive as the only layer or as " + BundleLayer)}
	}
	if !sha256Digest.MatchString(found) {
		return "", unusable{errors.New("bundle layer digest must be sha256")}
	}
	return found, nil
}
