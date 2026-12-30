/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scanner

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// Only the worker touches previous and processed. Discovery retries and the
// cache's AddLV placeholders never count as independent observations.
type VolumeReporter struct {
	cached, api      client.Reader
	recorder         conditions.EventRecorder
	metrics          *monitoring.Metrics
	node, clusterTag string
	previous         map[volumeID]observation
	clock            clock.Clock
	scans            chan volumeScan
	generation       uint64
	processed        uint64
}

type volumeID struct {
	vg, vgUUID, pool, name, uuid string
	group                        string
	owner                        volumeOwner
}

type volumeOwner struct{ kind, name string }
type observation struct {
	bytes    int64
	reported bool
	groupUID types.UID
	checked  time.Time
}

func NewVolumeReporter(cached, api client.Reader, recorder conditions.EventRecorder, metrics *monitoring.Metrics, node, clusterTag string) *VolumeReporter {
	return &VolumeReporter{cached: cached, api: api, recorder: recorder, metrics: metrics, node: node, clusterTag: clusterTag,
		clock: clock.RealClock{}, scans: make(chan volumeScan, 1)}
}

func (scan volumeScan) candidates(clusterTag string) map[volumeID]int64 {
	groups := make(map[string]string)
	seen := make(map[string]bool)
	for _, vg := range scan.vgs {
		if seen[vg.VGName] || len(vg.VGAttr) < 4 || vg.VGAttr[3] == 'p' {
			scan.busy[vg.VGName] = true
		}
		seen[vg.VGName] = true
		_, name := utils.ReadValueFromTags(vg.VGTags, internal.LVMVolumeGroupTag)
		if name != "" && vg.VGUUID != "" && len(utils.ForeignClusterTags(vg.VGTags, clusterTag)) == 0 {
			groups[vg.VGUUID] = name
		}
	}

	candidates := make(map[volumeID]int64)
	for _, lv := range scan.lvs {
		if groups[lv.VGUuid] == "" || scan.busy[lv.VGName] || lv.LVUuid == "" {
			continue
		}
		owner, ok := taggedOwner(lv)
		if !ok {
			continue
		}
		id := volumeID{vg: lv.VGName, vgUUID: lv.VGUuid, pool: lv.PoolName, name: lv.LVName, uuid: lv.LVUuid, owner: owner, group: groups[lv.VGUuid]}
		candidates[id] = lv.LVSize.Value()
	}
	return candidates
}

func (r *VolumeReporter) observeScan(ctx context.Context, scan volumeScan) error {
	if scan.generation <= r.processed {
		return nil
	}
	r.processed = scan.generation
	candidates := scan.candidates(r.clusterTag)
	unreliable := scan.busy

	// Even if LVM is uncertain, an owner returning to the informer resolves
	// a finding. Revalidate persistent misses once per alert hold interval.
	now := r.clock.Now()
	due := make(map[volumeID]bool)
	for id := range r.previous {
		due[id] = false
	}
	for id := range candidates {
		old := r.previous[id]
		due[id] = !old.reported || now.Sub(old.checked) >= 10*time.Minute
		if old.reported && due[id] {
			// Rate-limit unsuccessful rechecks too, including a failed LVG read.
			old.checked = now
			r.previous[id] = old
		}
	}
	exists, err := r.existingOwners(ctx, due)
	for id := range r.previous {
		if exists[id.owner] {
			delete(r.previous, id)
		}
	}
	if err != nil {
		r.publish()
		return err
	}
	for id := range candidates {
		if exists[id.owner] {
			delete(candidates, id)
		}
	}
	byName := make(map[string]*v1alpha1.LVMVolumeGroup)
	for id := range candidates {
		if _, read := byName[id.group]; read || !due[id] {
			continue
		}
		g := &v1alpha1.LVMVolumeGroup{}
		err := r.api.Get(ctx, client.ObjectKey{Name: id.group}, g)
		if err != nil && !apierrors.IsNotFound(err) {
			r.publish()
			return err
		}
		byName[id.group] = nil
		if err == nil && g.Spec.Local.NodeName == r.node && g.DeletionTimestamp == nil {
			byName[id.group] = g
		}
	}

	// A change may have started while lvs or the API requests were in flight.
	for vg := range scan.changes.ChangedKeys() {
		unreliable[vg] = true
	}
	if ctx.Err() != nil {
		r.publish()
		return ctx.Err()
	}
	next := make(map[volumeID]observation)
	added := make(map[*v1alpha1.LVMVolumeGroup][]string)
	for id, size := range candidates {
		if unreliable[id.vg] {
			continue
		}
		old, confirmed := r.previous[id]
		if !due[id] {
			old.bytes = size
			next[id] = old
			continue
		}
		g := byName[id.group]
		if g == nil || g.Status.VGUuid != id.vgUUID || g.Spec.ActualVGNameOnTheNode != id.vg {
			continue
		}
		confirmed = confirmed && old.groupUID == g.UID
		next[id] = observation{bytes: size, reported: confirmed, groupUID: g.UID, checked: now}
		if confirmed && !old.reported {
			added[g] = append(added[g], id.name)
		}
	}
	// Keep the last published figures and discard unconfirmed observations.
	for id, old := range r.previous {
		if old.reported && unreliable[id.vg] {
			next[id] = old
		}
	}
	r.previous = next
	r.publish()
	for group, names := range added {
		r.warn(group, names)
	}
	return nil
}

func (r *VolumeReporter) publish() {
	totals := make(map[monitoring.VolumeLocation]monitoring.VolumeTotals)
	for id, volume := range r.previous {
		if volume.reported {
			loc := monitoring.VolumeLocation{VG: id.vg, ThinPool: id.pool}
			total := totals[loc]
			total.Count++
			total.Bytes += float64(volume.bytes)
			totals[loc] = total
		}
	}
	r.metrics.SetUnreferencedVolumes(totals)
}

func (r *VolumeReporter) existingOwners(ctx context.Context, due map[volumeID]bool) (map[volumeOwner]bool, error) {
	owners := make(map[string]map[string]bool)
	for id, check := range due {
		if owners[id.owner.kind] == nil {
			owners[id.owner.kind] = make(map[string]bool)
		}
		names := owners[id.owner.kind]
		names[id.owner.name] = names[id.owner.name] || check
	}
	exists := make(map[volumeOwner]bool)
	for kind, missing := range owners {
		found := func(name string) {
			if _, wanted := missing[name]; !wanted {
				return
			}
			delete(missing, name)
			exists[volumeOwner{kind: kind, name: name}] = true
		}
		switch kind {
		case "LVMLogicalVolume":
			objects := &v1alpha1.LVMLogicalVolumeList{}
			if err := r.cached.List(ctx, objects, client.UnsafeDisableDeepCopy); err != nil {
				return exists, err
			}
			for i := range objects.Items {
				found(objects.Items[i].Name)
			}
		case "LVMLogicalVolumeSnapshot":
			objects := &v1alpha1.LVMLogicalVolumeSnapshotList{}
			if err := r.cached.List(ctx, objects, client.UnsafeDisableDeepCopy); err != nil {
				return exists, err
			}
			for i := range objects.Items {
				found(objects.Items[i].Name)
			}
		}
		for name, check := range missing {
			if !check {
				delete(missing, name)
			}
		}
	}
	for kind, missing := range owners {
		// Avoid transferring the cluster's inventory for a handful of misses,
		// but cap the burst at ten round trips per kind after a node returns.
		if len(missing) <= 10 {
			for name := range missing {
				live := &metav1.PartialObjectMetadata{}
				live.SetGroupVersionKind(v1alpha1.SchemeGroupVersion.WithKind(kind))
				err := r.api.Get(ctx, client.ObjectKey{Name: name}, live)
				if apierrors.IsNotFound(err) {
					continue
				}
				if err != nil {
					return exists, err
				}
				exists[volumeOwner{kind: kind, name: name}] = true
			}
			continue
		}
		live := &metav1.PartialObjectMetadataList{}
		live.SetGroupVersionKind(v1alpha1.SchemeGroupVersion.WithKind(kind + "List"))
		if err := r.api.List(ctx, live); err != nil {
			return exists, err
		}
		for i := range live.Items {
			name := live.Items[i].Name
			if missing[name] {
				exists[volumeOwner{kind: kind, name: name}] = true
			}
		}
	}
	return exists, nil
}

func taggedOwner(lv internal.LVData) (volumeOwner, bool) {
	if !utils.IsLVThick(lv.LVAttr) && !utils.IsLVThinVolume(lv.LVAttr) {
		return volumeOwner{}, false
	}
	var owner volumeOwner
	for tag := range strings.SplitSeq(lv.LvTags, ",") {
		key, value, _ := strings.Cut(strings.TrimSpace(tag), "=")
		if key != v1alpha1.LLVNameTag && key != v1alpha1.LLVSNameTag {
			continue
		}
		if owner.name != "" || len(validation.IsDNS1123Subdomain(value)) != 0 {
			return volumeOwner{}, false
		}
		owner = volumeOwner{kind: "LVMLogicalVolume", name: value}
		if key == v1alpha1.LLVSNameTag {
			if !utils.IsLVThinVolume(lv.LVAttr) || !utils.HasManagedTag(lv.LvTags) {
				return volumeOwner{}, false
			}
			owner.kind = "LVMLogicalVolumeSnapshot"
		}
	}
	return owner, owner.name != ""
}

func (r *VolumeReporter) warn(group *v1alpha1.LVMVolumeGroup, names []string) {
	slices.Sort(names)
	msg := fmt.Sprintf("On node %s, VG %s has %d newly detected LVs without their tagged resource. Check the data before any cleanup. LVs:", r.node, group.Spec.ActualVGNameOnTheNode, len(names))
	for _, name := range names {
		if len(msg)+1+len(name)+4 > 1024 {
			msg += " ..."
			break
		}
		msg += " " + name
	}
	r.recorder.Eventf(group, nil, corev1.EventTypeWarning, "UnreferencedLogicalVolumes", "CheckVolumes", "%s", msg)
}
