package platform

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/util/retry"
)

// Kubernetes knows the physical runner Pod disappeared before the virtual-node
// heartbeat times out. Fail its sandboxes promptly; retain receipts until all
// observers acknowledge closure. No live runner reservation is reclaimed here.
func (c *Controller) reap(ctx context.Context) error {
	if e := c.reapUnscheduled(ctx); e != nil {
		return e
	}
	nodes, e := c.cache.nodes.List(labels.SelectorFromSet(labels.Set{Runtime: "wasmtime"}))
	if e != nil {
		return e
	}
	for _, cached := range nodes {
		ref := strings.SplitN(cached.Annotations[RunnerPod], "/", 2)
		if len(ref) != 2 {
			continue
		}
		if ref[0] == c.Namespace {
			if physical, e := c.cache.system.Pods(ref[0]).Get(ref[1]); e == nil && string(physical.UID) == cached.Annotations[Group+"/runnerUID"] {
				continue
			}
		}
		// The cache may not have seen a new runner Pod yet. Failing executions
		// is irreversible, so confirm the loss and handle it from the API.
		node, e := c.Clients.Kube.CoreV1().Nodes().Get(ctx, cached.Name, meta.GetOptions{})
		if apierrors.IsNotFound(e) {
			continue
		}
		if e != nil {
			return e
		}
		ref = strings.SplitN(node.Annotations[RunnerPod], "/", 2)
		if len(ref) != 2 {
			continue
		}
		physical, e := c.Clients.Kube.CoreV1().Pods(ref[0]).Get(ctx, ref[1], meta.GetOptions{})
		gone := apierrors.IsNotFound(e) || e == nil && string(physical.UID) != node.Annotations[Group+"/runnerUID"]
		if e != nil && !gone {
			return e
		}
		if !gone {
			continue
		}
		if !node.Spec.Unschedulable {
			node.Spec.Unschedulable = true
			if _, e = c.Clients.Kube.CoreV1().Nodes().Update(ctx, node, meta.UpdateOptions{}); e != nil {
				return e
			}
		}
		pods, e := c.Clients.Kube.CoreV1().Pods("").List(ctx, meta.ListOptions{FieldSelector: "spec.nodeName=" + node.Name})
		if e != nil {
			return e
		}
		for i := range pods.Items {
			p := &pods.Items[i]
			if !managed(p) {
				continue
			}
			p.Status.Phase = core.PodFailed
			p.Status.Reason = "RunnerRemoved"
			p.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionFalse, Reason: "RunnerRemoved", LastTransitionTime: meta.Now()}}
			if _, e = c.Clients.Kube.CoreV1().Pods(p.Namespace).UpdateStatus(ctx, p, meta.UpdateOptions{}); e != nil {
				continue
			}
			_ = c.Clients.Kube.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: Ptr(p.UID)}})
		}
		receipts, e := c.Clients.Kube.CoreV1().ConfigMaps(c.Namespace).List(ctx, meta.ListOptions{LabelSelector: Kind + "=execution," + Group + "/node=" + node.Name})
		if e != nil {
			return e
		}
		pending := false
		cleanup := map[string]*core.Pod{}
		for i := range pods.Items {
			p := &pods.Items[i]
			if managed(p) {
				cleanup[string(p.UID)] = p
			}
		}
		for _, receipt := range receipts.Items {
			var p core.Pod
			if e = json.Unmarshal([]byte(receipt.Data["pod"]), &p); e != nil {
				return e
			}
			cleanup[string(p.UID)] = &p
		}
		for _, p := range cleanup {
			closed, e := c.Traffic.drained(ctx, string(p.UID))
			if e != nil {
				return e
			}
			if !closed {
				pending = true
				continue
			}
			provider := &Provider{Clients: c.Clients, Namespace: c.Namespace}
			if e = provider.finish(ctx, p); e != nil {
				pending = true
			}
		}
		if !pending {
			_ = c.Clients.Kube.CoreV1().Nodes().Delete(ctx, node.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: Ptr(node.UID)}})
		}
	}
	// Acknowledged observer records are retained briefly so retries can see the
	// final response. Never collect an open gate because its heartbeat expired.
	// A stale cache entry is safe here: deletion is fenced by resourceVersion.
	items, e := c.cache.traffic(labels.Set{Kind: "traffic"})
	if e != nil {
		return e
	}
	for _, r := range items {
		if !r.final() || time.Now().UnixMilli()-r.closedAt <= 600000 {
			continue
		}
		_ = c.Clients.Dynamic.Resource(Observers).Namespace(c.Namespace).Delete(ctx, r.observer.GetName(), meta.DeleteOptions{Preconditions: &meta.Preconditions{ResourceVersion: Ptr(r.observer.GetResourceVersion())}})
	}
	return nil
}

// collectLegacyTraffic deletes the wafl-traffic-* ConfigMaps that releases
// before Observers wrote, once each time a replica starts leading. Nothing
// reads them any more. The previous release stored every observer as an
// Observer as well, so upgrades must pass through it; a marker without an
// Observer that is not closed is still deleted, with a warning, because no
// component of this release could honour it. It is one list and a delete per
// marker found.
func (c *Controller) collectLegacyTraffic(ctx context.Context) error {
	api := c.Clients.Kube.CoreV1().ConfigMaps(c.Namespace)
	items, e := api.List(ctx, meta.ListOptions{LabelSelector: Kind + "=traffic"})
	if e != nil {
		return e
	}
	deleted := 0
	for i := range items.Items {
		cm := &items.Items[i]
		if !strings.HasPrefix(cm.Name, "wafl-traffic-") {
			continue
		}
		if _, found, _ := c.cache.observers.GetStore().GetByKey(c.Namespace + "/" + cm.Name); !found {
			var v struct {
				Closed bool   `json:"closed"`
				Active uint32 `json:"active"`
			}
			if json.Unmarshal([]byte(cm.Data["value"]), &v) != nil || !v.Closed || v.Active != 0 {
				slog.Warn("deleting an open traffic record without an Observer; upgrades must pass through the previous release", "record", cm.Name)
			}
		}
		e = api.Delete(ctx, cm.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: Ptr(cm.UID)}})
		if e == nil {
			deleted++
		} else if !apierrors.IsNotFound(e) && !apierrors.IsConflict(e) {
			return e
		}
	}
	if deleted > 0 {
		slog.Info("deleted legacy traffic records", "count", deleted)
	}
	return nil
}

// A Pod cancelled before scheduling never had a provider or runner execution.
// Its template finalizer must not leave scale-down/rollback stuck forever.
func (c *Controller) reapUnscheduled(ctx context.Context) error {
	pods, err := c.cache.pods.List(labels.Everything())
	if err != nil {
		return err
	}
	for _, cached := range pods {
		if !managed(cached) || cached.Spec.NodeName != "" || cached.DeletionTimestamp == nil || !slices.Contains(cached.Finalizers, Finalizer) {
			continue
		}
		pod := *cached.DeepCopy()
		pod.Finalizers = slices.DeleteFunc(pod.Finalizers, func(value string) bool { return value == Finalizer })
		// resourceVersion fences a scheduler binding after the cached snapshot.
		updated, err := c.Clients.Kube.CoreV1().Pods(pod.Namespace).Update(ctx, &pod, meta.UpdateOptions{})
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		err = c.Clients.Kube.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, meta.DeleteOptions{GracePeriodSeconds: Ptr(int64(0)), Preconditions: &meta.Preconditions{UID: Ptr(updated.UID), ResourceVersion: Ptr(updated.ResourceVersion)}})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return err
		}
	}
	return nil
}

func DrainNode(ctx context.Context, c *Clients, name string) error {
	e := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node, e := c.Kube.CoreV1().Nodes().Get(ctx, name, meta.GetOptions{})
		if apierrors.IsNotFound(e) {
			return nil
		}
		if e != nil {
			return e
		}
		if node.Spec.Unschedulable {
			return nil
		}
		node.Spec.Unschedulable = true
		_, e = c.Kube.CoreV1().Nodes().Update(ctx, node, meta.UpdateOptions{})
		return e
	})
	if e != nil {
		return e
	}
	for {
		pods, e := c.Kube.CoreV1().Pods("").List(ctx, meta.ListOptions{FieldSelector: "spec.nodeName=" + name})
		if e != nil {
			return e
		}
		pending := false
		for _, p := range pods.Items {
			if !managed(&p) {
				continue
			}
			if slices.Contains(p.Finalizers, Finalizer) {
				pending = true
			}
			if p.DeletionTimestamp == nil {
				_ = c.Kube.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: Ptr(p.UID)}})
			}
		}
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Keep snapshots referenced by live Pods or retained rollback templates. The
// grace window also covers a controller restart between snapshot and Deployment
// writes; a subsequent reconcile can recreate any unreferenced snapshot.
func (c *Controller) collectSnapshots(ctx context.Context) error {
	used := map[string]bool{}
	remember := func(namespace string, spec core.PodSpec) {
		for _, container := range spec.Containers {
			for _, env := range container.Env {
				if env.ValueFrom != nil && env.ValueFrom.SecretKeyRef != nil {
					used[namespace+"/"+env.ValueFrom.SecretKeyRef.Name] = true
				}
			}
		}
	}
	pods, e := c.cache.pods.List(labels.Everything())
	if e != nil {
		return e
	}
	for _, p := range pods {
		remember(p.Namespace, p.Spec)
	}
	sets, e := c.cache.replicaSets.List(labels.Everything())
	if e != nil {
		return e
	}
	for _, s := range sets {
		remember(s.Namespace, s.Spec.Template.Spec)
	}
	deployments, e := c.cache.deployments.List(labels.Everything())
	if e != nil {
		return e
	}
	for _, d := range deployments {
		remember(d.Namespace, d.Spec.Template.Spec)
	}
	for _, o := range c.cache.apps.GetStore().List() {
		a := o.(*unstructured.Unstructured)
		spec, e := decodeApp(a)
		if e != nil {
			continue
		}
		for _, binding := range spec.Secrets {
			if ref := binding.GetSecretKeyRef(); ref != nil {
				used[a.GetNamespace()+"/"+ref.Name] = true
			}
		}
	}
	secrets, e := c.cache.snapshots.List(labels.SelectorFromSet(labels.Set{Kind: "snapshot"}))
	if e != nil {
		return e
	}
	for _, s := range secrets {
		if !used[s.Namespace+"/"+s.Name] && time.Since(s.CreationTimestamp.Time) > 10*time.Minute {
			if e = c.Clients.Kube.CoreV1().Secrets(s.Namespace).Delete(ctx, s.Name, meta.DeleteOptions{Preconditions: &meta.Preconditions{ResourceVersion: Ptr(s.ResourceVersion)}}); e != nil && !apierrors.IsNotFound(e) && !apierrors.IsConflict(e) {
				return e
			}
		}
	}
	return nil
}
