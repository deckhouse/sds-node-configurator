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

package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

const (
	strategyPerBlockDevice = "PerBlockDevice"
	lvgSetBlockDeviceLabel = "storage.deckhouse.io/lvmvolumegroupset-blockdevice"
	lvgSetUIDAnnotation    = "storage.deckhouse.io/lvmvolumegroupset-uid"
	deviceNameLabel        = "kubernetes.io/metadata.name"
)

func watchLVGSetBlockDevices(watcher interface{ Watch(source.Source) error }, informerCache cache.Cache, cl client.Client, log logger.Logger) error {
	return watcher.Watch(source.Kind(informerCache, &v1alpha1.BlockDevice{},
		handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, bd *v1alpha1.BlockDevice) []reconcile.Request {
			return lvgSetRequestsForBlockDevice(ctx, cl, log, bd)
		}),
		predicate.TypedFuncs[*v1alpha1.BlockDevice]{
			UpdateFunc: func(e event.TypedUpdateEvent[*v1alpha1.BlockDevice]) bool {
				a, b := e.ObjectOld, e.ObjectNew
				return !maps.Equal(a.Labels, b.Labels) || deviceMissing(a) != deviceMissing(b) ||
					a.Status.Consumable != b.Status.Consumable || a.Status.NodeName != b.Status.NodeName ||
					a.Status.ActualVGNameOnTheNode != b.Status.ActualVGNameOnTheNode ||
					a.Status.LVMVolumeGroupName != b.Status.LVMVolumeGroupName ||
					!equality.Semantic.DeepEqual(deviceIdentity(a), deviceIdentity(b))
			},
		},
	))
}

// Map both versions of updates (the standard map handler does this), including
// devices that lost their labels. Existing children also wake their set when a
// device disappears. A node absent from the cache may still be joining.
func lvgSetRequestsForBlockDevice(ctx context.Context, cl client.Client, log logger.Logger, bd *v1alpha1.BlockDevice) []reconcile.Request {
	sets := &v1alpha1.LVMVolumeGroupSetList{}
	if err := cl.List(ctx, sets); err != nil {
		log.Error("unable to list sets for a BlockDevice event", logger.Err(err))
		return nil
	}
	var node v1.Node
	known := bd.Status.NodeName != "" && cl.Get(ctx, client.ObjectKey{Name: bd.Status.NodeName}, &node) == nil
	var requests []reconcile.Request
	for _, set := range sets.Items {
		if set.Spec.Strategy != strategyPerBlockDevice {
			continue
		}
		if known && set.Spec.NodeSelector != nil {
			nodes, err := metav1.LabelSelectorAsSelector(set.Spec.NodeSelector)
			if err == nil && !nodes.Matches(labels.Set(node.Labels)) {
				continue
			}
		}
		selector, err := metav1.LabelSelectorAsSelector(set.Spec.LVGTemplate.BlockDeviceSelector)
		if err != nil {
			continue
		}
		tracked := slices.ContainsFunc(set.Status.CreatedLVGs, func(entry v1alpha1.LVMVolumeGroupSetStatusLVG) bool { return entry.BlockDeviceName == bd.Name })
		if tracked || selector.Matches(labels.Set(bd.Labels)) {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: set.Name}})
		}
	}
	return requests
}

func deviceMissing(bd *v1alpha1.BlockDevice) bool {
	missing := meta.FindStatusCondition(bd.Status.Conditions, v1alpha1.BlockDeviceConditionMissing)
	return bd.DeletionTimestamp != nil || (missing != nil && missing.Status != metav1.ConditionFalse)
}

// A PerNode reservation may disappear before it ever creates a group.
func setsWaitingForPerNode(ctx context.Context, cl client.Reader, log logger.Logger, name string) []reconcile.Request {
	var sets v1alpha1.LVMVolumeGroupSetList
	if err := cl.List(ctx, &sets); err != nil {
		log.Error("unable to list sets waiting for a PerNode reservation", logger.Err(err))
		return nil
	}
	var requests []reconcile.Request
	for _, set := range sets.Items {
		if set.Spec.Strategy == strategyPerBlockDevice && set.Status.Phase == phaseNotCreated && strings.Contains(set.Status.Reason, "PerNode set "+name) {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: set.Name}})
		}
	}
	return requests
}

func affectsBlockDeviceSet(set *v1alpha1.LVMVolumeGroupSet, group *v1alpha1.LVMVolumeGroup) bool {
	// A manual or PerNode group created after our list can claim the same disk.
	return (set.UID != "" && group.Annotations[lvgSetUIDAnnotation] == string(set.UID)) ||
		(set.Status.Phase == phaseNotCreated && strings.Contains(set.Status.Reason, "LVMVolumeGroup "+group.Name)) ||
		slices.ContainsFunc(set.Status.CreatedLVGs, func(entry v1alpha1.LVMVolumeGroupSetStatusLVG) bool {
			return entry.NodeName == group.Spec.Local.NodeName
		})
}

func configureLVGForBlockDevice(set *v1alpha1.LVMVolumeGroupSet, bd *v1alpha1.BlockDevice) *v1alpha1.LVMVolumeGroup {
	name := bd.Name
	child := configureLVGBySet(set, v1.Node{ObjectMeta: metav1.ObjectMeta{Name: bd.Status.NodeName}})
	child.Labels = maps.Clone(child.Labels)
	if child.Labels == nil {
		child.Labels = map[string]string{}
	}
	child.Labels[lvgSetBlockDeviceLabel] = name
	// An owner reference would garbage-collect the group with the set.
	identity, _ := json.Marshal(deviceIdentity(bd))
	child.Annotations = map[string]string{
		lvgSetUIDAnnotation:      string(set.UID),
		deviceIdentityAnnotation: string(identity),
	}
	// Two sets racing for a disk must contend for the same API object.
	digest := sha256.Sum256([]byte(name))
	child.Name = fmt.Sprintf("lvg-%x", digest[:20])
	suffix := name
	if len(suffix) > 8 {
		suffix = suffix[len(suffix)-8:]
	}
	child.Spec.ActualVGNameOnTheNode += "-" + suffix
	child.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
		Key: deviceNameLabel, Operator: metav1.LabelSelectorOpIn, Values: []string{name},
	}}}
	return child
}

func reconcileLVGSetPerBlockDevice(ctx context.Context, cl client.Client, reader client.Reader, recorder conditions.EventRecorder, log logger.Logger, metrics monitoring.Metrics, set *v1alpha1.LVMVolumeGroupSet) (bool, error) {
	state, err := readDeviceSet(ctx, reader, metrics, set)
	if err != nil {
		if statusErr := updateLVMVolumeGroupSetPhaseIfNeeded(ctx, cl, reader, recorder, log, set, phaseNotCreated, err.Error()); statusErr != nil {
			return false, statusErr
		}
		return false, err
	}
	if state == nil {
		return false, nil
	}
	problems := state.problems
	retry := false
	if len(state.nodes) == 0 {
		problems = append(problems, "no nodes found by specified nodeSelector")
	}
	desired := 0
	// A stable order picks the same path to a shared LUN on every retry.
	for _, name := range slices.Sorted(maps.Keys(state.devices)) {
		bd := state.devices[name]
		child := state.children[name]
		if reason := state.detached(bd, child); reason != "" {
			if child != nil {
				problems = append(problems, fmt.Sprintf("retained %s: BlockDevice %s %s", child.Name, name, reason))
			}
			continue
		}
		if child == nil && !bd.Status.Consumable && bd.Status.LVMVolumeGroupName == "" && bd.Status.ActualVGNameOnTheNode == "" {
			continue
		}
		if child != nil || bd.Status.Consumable {
			desired++
		}
		if err := state.apply(ctx, cl, set, bd, child); err != nil {
			retry = true
			problems = append(problems, fmt.Sprintf("BlockDevice %s on %s: %v", name, bd.Status.NodeName, err))
		}
	}
	listed := make([]v1alpha1.LVMVolumeGroupSetStatusLVG, 0, len(state.children))
	ready := 0
	for _, name := range slices.Sorted(maps.Keys(state.children)) {
		child := state.children[name]
		listed = append(listed, v1alpha1.LVMVolumeGroupSetStatusLVG{LVMVolumeGroupName: child.Name, NodeName: child.Spec.Local.NodeName, BlockDeviceName: name})
		if child.Status.Phase == v1alpha1.PhaseReady {
			ready++
		}
	}
	phase := phaseCreated
	if len(problems) > 0 {
		phase = phaseNotCreated
	}
	if state.warnings.Len() > 0 {
		problems = append(problems, state.warnings.String())
	}
	reason := conditions.TruncateMessage(strings.Join(problems, "; "))
	var written *v1alpha1.LVMVolumeGroupSet
	err = updateStatus(ctx, reader, cl, set, func(fresh *v1alpha1.LVMVolumeGroupSet) {
		if fresh.UID != set.UID || fresh.Generation != set.Generation || fresh.DeletionTimestamp != nil {
			return
		}
		written = fresh
		fresh.Status.CreatedLVGs = listed
		fresh.Status.DesiredLVMVolumeGroupsCount = desired
		fresh.Status.CurrentLVMVolumeGroupsCount = len(listed)
		fresh.Status.ReadyLVMVolumeGroupsCount = ready
		fresh.Status.Phase = phase
		fresh.Status.Reason = reason
		fresh.Status.ObservedGeneration = fresh.Generation
		conditions.Set(&fresh.Status.Conditions, readyConditionForSetPhase(fresh.Generation, phase, fresh.Status.Reason))
	}, conditions.WithEvents(recorder, lvgSetConditions))
	if err != nil || written == nil {
		return false, err
	}
	set.Status, set.ResourceVersion = written.Status, written.ResourceVersion
	return retry, nil
}

func (s *deviceSetState) detached(bd *v1alpha1.BlockDevice, child *v1alpha1.LVMVolumeGroup) string {
	switch {
	case bd == nil || deviceMissing(bd):
		return "is missing"
	case child != nil && child.Spec.Local.NodeName != bd.Status.NodeName:
		return fmt.Sprintf("moved from %s to %s; after verifying the disk was wiped, delete the old LVMVolumeGroup before reusing it", child.Spec.Local.NodeName, bd.Status.NodeName)
	case s.nodes[bd.Status.NodeName] == nil || !s.selector.Matches(labels.Set(bd.Labels)):
		return "no longer matches the selectors"
	}
	return ""
}

func (s *deviceSetState) apply(ctx context.Context, cl client.Client, set *v1alpha1.LVMVolumeGroupSet, bd *v1alpha1.BlockDevice, child *v1alpha1.LVMVolumeGroup) error {
	if len(validation.IsValidLabelValue(bd.Name)) > 0 || bd.Labels[deviceNameLabel] != bd.Name {
		return fmt.Errorf("requires a matching %s label (at most 63 characters)", deviceNameLabel)
	}
	configured := configureLVGForBlockDevice(set, bd)
	if err := s.conflict(bd, child, configured); err != nil {
		return err
	}
	if child == nil {
		if !bd.Status.Consumable {
			return nil
		}
		// A failed CREATE may have reached the API server. Reserve the LUN
		// until the next pass reads the groups again, even on an error.
		s.setByGroup[configured.Name] = set.Name
		s.indexGroup(configured)
		if err := createLVMVolumeGroup(ctx, cl, configured); err != nil {
			return fmt.Errorf("create LVMVolumeGroup %s: %w", configured.Name, err)
		}
		s.children[bd.Name] = configured
		return nil
	}
	var saved diskID
	current := deviceIdentity(bd)
	err := json.Unmarshal([]byte(child.Annotations[deviceIdentityAnnotation]), &saved)
	// A newly provisioned PV did not have a UUID when the set claimed it.
	if saved.PVUUID == "" {
		current.PVUUID = ""
	}
	match := compareDisks(saved, current, true)
	if child.Name != configured.Name || !sameVolumeGroup(child, configured) ||
		err != nil ||
		(!equality.Semantic.DeepEqual(saved, current) && match != sameDisk && match != sharedSerial) ||
		!equality.Semantic.DeepEqual(child.Spec.BlockDeviceSelector, configured.Spec.BlockDeviceSelector) ||
		len(child.Spec.FileDevices) != 0 || child.DeletionTimestamp != nil || ownedByAnotherClass(child, configured.Labels) {
		return fmt.Errorf("retained %s: cannot confirm the group belongs to this device and class", child.Name)
	}
	_, err = updateLVMVolumeGroupByConfiguredFromSet(ctx, cl, child, configured)
	return err
}
