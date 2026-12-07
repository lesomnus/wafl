package platform

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// metrics serves the load the leader reads from the proxies in the Prometheus
// text format. Load is never stored in the API; this is where it is observed.
// Only the leader scrapes the proxies, so the other replicas answer without
// series. Counters start over when another replica starts leading.
func (c *Controller) metrics(w http.ResponseWriter, _ *http.Request) {
	type app struct {
		namespace, name string
		active, waiting uint32
		busy, started   uint64
	}
	apps := map[string]*app{}
	if c.cache != nil && c.ready.Load() {
		for _, o := range c.cache.apps.GetStore().List() {
			a := o.(*unstructured.Unstructured)
			apps[B64(ID(10, string(a.GetUID())))] = &app{namespace: a.GetNamespace(), name: a.GetName()}
		}
	}
	type proxy struct {
		name string
		up   bool
	}
	proxies := []proxy{}
	now := time.Now().UnixMilli()
	s := &c.stats
	s.mu.Lock()
	for _, t := range s.targets {
		proxies = append(proxies, proxy{t.name, t.success > 0 && t.failed == 0})
		if t.success == 0 || now-t.success > statsFresh {
			continue
		}
		for _, g := range t.series {
			if a := apps[g.App.ID]; a != nil && g.Placement != nil {
				a.active += g.Active
			}
		}
		for id, n := range t.waiting {
			if a := apps[id]; a != nil {
				a.waiting += n
			}
		}
	}
	for id, total := range s.apps {
		if a := apps[id]; a != nil {
			a.busy, a.started = total.busy, total.started
		}
	}
	leading := s.targets != nil
	s.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if !leading {
		return
	}
	sorted := make([]*app, 0, len(apps))
	for _, a := range apps {
		sorted = append(sorted, a)
	}
	slices.SortFunc(sorted, func(a, b *app) int {
		return strings.Compare(a.namespace+"/"+a.name, b.namespace+"/"+b.name)
	})
	slices.SortFunc(proxies, func(a, b proxy) int { return strings.Compare(a.name, b.name) })
	b := &strings.Builder{}
	series := func(name, kind, help string, value func(*app) string) {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
		for _, a := range sorted {
			fmt.Fprintf(b, "%s{namespace=%s,app=%s} %s\n", name, label(a.namespace), label(a.name), value(a))
		}
	}
	series("wafl_app_active", "gauge", "Requests and connections the proxies are forwarding to the App.", func(a *app) string { return strconv.FormatUint(uint64(a.active), 10) })
	series("wafl_app_waiting", "gauge", "Cold-start requests the proxies hold for the App.", func(a *app) string { return strconv.FormatUint(uint64(a.waiting), 10) })
	series("wafl_app_started_total", "counter", "Requests and connections the proxies started forwarding to the App.", func(a *app) string { return strconv.FormatUint(a.started, 10) })
	series("wafl_app_busy_seconds_total", "counter", "Time integral of wafl_app_active, in seconds.", func(a *app) string {
		return strconv.FormatFloat(float64(a.busy)/1000, 'f', -1, 64)
	})
	fmt.Fprintf(b, "# HELP wafl_proxy_stats_up Whether the last read of the proxy's statistics succeeded.\n# TYPE wafl_proxy_stats_up gauge\n")
	for _, p := range proxies {
		up := 0
		if p.up {
			up = 1
		}
		fmt.Fprintf(b, "wafl_proxy_stats_up{pod=%s} %d\n", label(p.name), up)
	}
	_, _ = w.Write([]byte(b.String()))
}

func label(v string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v) + `"`
}
