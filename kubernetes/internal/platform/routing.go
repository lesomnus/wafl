package platform

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"connectrpc.com/connect"
	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/util/retry"
)

// Publish complete, secret-free snapshots. An endpoint is only a candidate:
// Traffic.Add must persist a gate and re-read the Pod before a proxy may dial.
func (c *Controller) routing() *wf.Routing {
	apps := c.activeApps()
	pods, _ := c.cache.pods.List(labels.Everything())
	// Keep the API list order so the snapshot does not change between polls.
	slices.SortFunc(pods, func(a, b *core.Pod) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	result := &wf.Routing{Version: 1}
	domains, ports := map[string]bool{}, map[uint32]bool{}
	for i := range apps {
		a := &apps[i]
		spec, err := decodeApp(a)
		if a.GetDeletionTimestamp() != nil || err != nil || !claimRoutes(spec, domains, ports) {
			continue
		}
		waiting, wait := uint32(128), uint64(30000)
		if spec.Scaling != nil {
			waiting, wait = spec.Scaling.Waiting, spec.Scaling.WaitMs
		}
		listeners := spec.Listeners
		if len(listeners) == 0 {
			listeners = []*wf.Listener{{Socket: "app"}}
		}
		for _, listener := range listeners {
			r := &wf.Route{App: ID(10, string(a.GetUID())), Tenant: a.GetNamespace(), Port: listener.Port, Protocol: spec.Manifest.Protocol, Suspended: spec.Scaling == nil && spec.Replicas == 0, Waiting: waiting, WaitMs: wait}
			if listener.Port == 0 {
				r.Lobby = spec.Scaling.GetLobby()
				name := appName(a)
				r.Hosts = []string{spec.Domain, name, name + "." + a.GetNamespace(), name + "." + a.GetNamespace() + ".svc", name + "." + a.GetNamespace() + ".svc.cluster.local"}
			}
			for _, p := range pods {
				if r.Suspended || p.Labels[AppUID] != string(a.GetUID()) || !ready(p) {
					continue
				}
				address := socketAddress(p, listener.Socket)
				if listener.Port == 0 {
					address = p.Annotations[Endpoint]
				}
				if address != "" {
					r.Targets = append(r.Targets, &wf.RouteTarget{Placement: placementID(p), Address: address})
				}
			}
			if r.Lobby && len(r.Targets) == 0 {
				r.Stage = startupStage(pods, string(a.GetUID()))
			}
			result.Routes = append(result.Routes, r)
		}
	}
	return result
}

// From the least to the most advanced; a healthy Pod further along hides a
// failing one.
var stages = []string{"waking", "scheduling", "failing", "preparing", "starting", "checking"}

// startupStage is the most advanced stage among the App's Pods, for display only.
func startupStage(pods []*core.Pod, app string) string {
	best := 0
	for _, p := range pods {
		if p.Labels[AppUID] == app && p.DeletionTimestamp == nil {
			best = max(best, slices.Index(stages, podStage(p)))
		}
	}
	return stages[best]
}

// podStage reads the reasons Provider.publish gives a Pod that is not ready.
func podStage(p *core.Pod) string {
	if p.Spec.NodeName == "" {
		return "scheduling"
	}
	switch p.Status.Reason {
	case "Preparing":
		return "preparing"
	case "Starting":
		return "starting"
	case "ExecutionBackoff", "ExecutionFailed", "CreateContainerError", "CreateContainerConfigError":
		return "failing"
	}
	if p.Status.Phase == core.PodRunning {
		return "checking"
	}
	return "scheduling"
}

func (a *AppAPI) Wake(ctx context.Context, request *connect.Request[wf.AppWakeRequest]) (*connect.Response[wf.App], error) {
	if !validID(request.Msg.GetRef().GetId(), 10) {
		return nil, invalidApp("Wake requires an App ID")
	}
	ns, err := a.tenant(ctx, request.Header())
	if err != nil {
		return nil, err
	}
	object, err := a.get(ctx, ns, request.Msg.Ref)
	if err != nil {
		return nil, err
	}
	spec, err := decodeApp(object)
	if err != nil {
		return nil, err
	}
	if object.GetDeletionTimestamp() != nil || spec.Scaling == nil && spec.Replicas == 0 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("App is suspended or deleting"))
	}
	if spec.Scaling != nil {
		err = retry.RetryOnConflict(retry.DefaultBackoff, func() error {
			// Fence App replacement and suspension throughout concurrent wakeups.
			fresh, e := a.get(ctx, ns, request.Msg.Ref)
			if e != nil {
				return e
			}
			current, e := decodeApp(fresh)
			if e != nil {
				return e
			}
			if fresh.GetDeletionTimestamp() != nil || current.Scaling == nil {
				return connect.NewError(connect.CodeFailedPrecondition, errors.New("App no longer accepts activation"))
			}
			api := a.Clients.Kube.AppsV1().Deployments(ns)
			d, e := api.Get(ctx, appName(fresh), meta.GetOptions{})
			if apierrors.IsNotFound(e) {
				// The leader may not have reconciled a newly added App yet.
				// The proxy keeps its waiting observer and repeats Wake while
				// awaiting a ready target, bounded by the startup deadline.
				return nil
			}
			if e != nil {
				return e
			}
			if d.DeletionTimestamp != nil {
				return errors.New("deployment is deleting")
			}
			if *d.Spec.Replicas > 0 {
				return nil
			}
			d.Spec.Replicas = Ptr(int32(max(1, current.Scaling.Min)))
			_, e = api.Update(ctx, d, meta.UpdateOptions{})
			return e
		})
		if err != nil {
			return nil, rpcError(err)
		}
	}
	value, err := appValue(object)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(value), nil
}
