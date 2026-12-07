package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	wf "github.com/lesomnus/wafl/kubernetes/gen/wafl"
	apps "k8s.io/api/apps/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

type scaleState struct {
	Date, Activity, Change int64
	Busy, Started          uint64
}

func (c *Controller) scale(ctx context.Context, a *unstructured.Unstructured, d *apps.Deployment) error {
	spec, e := decodeApp(a)
	if e != nil || spec.Scaling == nil {
		return e
	}
	s := spec.Scaling
	now := time.Now().UnixMilli()
	state, sampled := c.samples[a.GetUID()]
	// Load is a rate over the time since the previous sample. Events reconcile
	// an App between its periodic evaluations; sampling then would shrink the
	// window and turn a single report into a spike.
	if sampled && now-state.Date < 1000 {
		return nil
	}
	persisted := d.Annotations[Group+"/scale"]
	if !sampled {
		state = scaleState{Date: now, Activity: now, Change: now}
		_ = json.Unmarshal([]byte(persisted), &state)
	}
	current := *d.Spec.Replicas
	records, e := c.cache.configMaps.ConfigMaps(c.Namespace).List(labels.SelectorFromSet(labels.Set{Kind: "traffic", AppUID: string(a.GetUID())}))
	if e != nil {
		return e
	}
	observations := []*wf.Traffic{}
	for _, cm := range records {
		o, e := trafficValue(cm)
		if e != nil {
			return fmt.Errorf("invalid traffic record")
		}
		observations = append(observations, o)
	}
	desired, next := evaluate(s, state, observations, current, now)
	if desired < current {
		// A waiting observer is persisted just before Wake raises replicas, but
		// the two arrive through separate watches. Scaling down on a cache that
		// has the new replicas and not yet the observer would undo the wake.
		if observations, e = c.Traffic.all(ctx, string(a.GetUID())); e != nil {
			return e
		}
		desired, next = evaluate(s, state, observations, current, now)
	}
	state = next
	if c.samples == nil {
		c.samples = map[types.UID]scaleState{}
	}
	c.samples[a.GetUID()] = state
	// The sample lives in memory between ticks. Writing it every tick would
	// update the Deployment once per second even when nothing scales, and
	// every write wakes all its watchers. The annotation only seeds the next
	// leader, so it is written when replicas change or when it is missing.
	if desired == current && persisted != "" {
		return nil
	}
	data, _ := json.Marshal(state)
	copy := d.DeepCopy()
	if copy.Annotations == nil {
		copy.Annotations = map[string]string{}
	}
	copy.Annotations[Group+"/scale"] = string(data)
	copy.Spec.Replicas = &desired
	_, e = c.Clients.Kube.AppsV1().Deployments(a.GetNamespace()).Update(ctx, copy, meta.UpdateOptions{})
	return e
}

func evaluate(s *wf.Scaling, state scaleState, observations []*wf.Traffic, current int32, now int64) (int32, scaleState) {
	active := uint64(0)
	busy := uint64(0)
	started := uint64(0)
	fresh := true
	for _, o := range observations {
		active += uint64(o.Active)
		busy += o.BusyMs
		started += o.Started
		if !o.Closed && (now-int64(o.DateSeen) > 5000 || int64(o.DateSeen) > now) {
			fresh = false
		}
	}
	load := float64(active)
	if now > state.Date && busy >= state.Busy {
		load = math.Max(load, float64(busy-state.Busy)/float64(now-state.Date))
	}
	if active > 0 || started > state.Started {
		state.Activity = now
	}
	desired := int32(math.Ceil(load / float64(s.Target)))
	desired = max(int32(s.Min), min(int32(s.Max), desired))
	if desired == 0 && now-state.Activity < int64(s.IdleMs) {
		desired = min(1, current)
	}
	if desired > current {
		if now-state.Change < int64(s.UpMs) {
			desired = current
		} else {
			desired = min(desired, current+1)
		}
	} else if desired < current {
		if !fresh || now-state.Change < int64(s.DownMs) {
			desired = current
		} else {
			desired = max(desired, current-1)
		}
	}
	if !fresh && desired < current {
		desired = current
	}
	if desired != current {
		state.Change = now
	}
	state.Date = now
	state.Busy = busy
	state.Started = started
	return desired, state
}
