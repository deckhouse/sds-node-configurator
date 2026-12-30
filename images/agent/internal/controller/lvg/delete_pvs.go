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

package lvg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// Keep removedFromVG false: even on rollback a vgremove record must never
// authorize an agent to finish a vgreduce.
const (
	vgRemovalPending = "Pending"
	vgRemoved        = "Removed"
)

func hasVGRemoval(lvg *v1alpha1.LVMVolumeGroup) bool {
	return slices.ContainsFunc(lvg.Status.ReleasingPhysicalVolumes, func(p releasingPV) bool { return p.VGRemoval != "" })
}

// A UUID learned at deletion does not prove that the VG used to carry
// the management tag. Only the original, versioned Pending write can
// establish that the tag was already absent.
func removingUntaggedVG(lvg *v1alpha1.LVMVolumeGroup) bool {
	c := conditions.Get(lvg.Status.Conditions, internal.TypeVGReady)
	return lvg.DeletionTimestamp != nil && c != nil && c.Status == v1.ConditionFalse &&
		c.Reason == internal.ReasonRemovingUntaggedVG && c.ObservedGeneration == lvg.Generation &&
		slices.ContainsFunc(lvg.Status.ReleasingPhysicalVolumes, func(p releasingPV) bool { return p.VGRemoval == vgRemovalPending })
}

func (r *Reconciler) recordVGRemoval(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, vg *internal.VGData) error {
	bds, err := r.bdAPICl.GetAPIBlockDevices(ctx, ReconcilerName, nil)
	if err != nil {
		return err
	}
	local := slices.Collect(maps.Values(filterBlockDevicesByNodeName(bds, r.cfg.NodeName)))
	view, err := r.readPVs(ctx)
	if err != nil {
		return err
	}
	var entries []releasingPV
	for _, pv := range view.pvs {
		if pv.VGName != vg.VGName && pv.VGUuid != vg.VGUUID {
			continue
		}
		if vg.VGUUID == "" || pv.VGName != vg.VGName || pv.VGUuid != vg.VGUUID || pv.PVUuid == "" ||
			slices.ContainsFunc(entries, func(p releasingPV) bool { return p.PVUuid == pv.PVUuid }) {
			return fmt.Errorf("cannot identify PV %s of VG %s unambiguously", pv.PVName, vg.VGName)
		}
		bd, _ := blockDeviceOfPV(pv, local)
		entry := releasingPV{PVUuid: pv.PVUuid, BlockDevice: bd.Name, VGRemoval: vgRemovalPending}
		if view.duplicatePV(pv.PVUuid) {
			entry.Message = duplicatePVReason
		}
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		return fmt.Errorf("no Physical Volumes found for VG %s", vg.VGName)
	}
	// Use a single versioned write for the full membership. The API server
	// may accept the update but prune vgRemoval while the CRD is still old.
	fresh, err := r.deletingLVG(ctx, lvg)
	if err != nil {
		return err
	}
	if fresh.Status.VGUuid != "" && fresh.Status.VGUuid != vg.VGUUID {
		return fmt.Errorf("the UUID of VG %s has changed", vg.VGName)
	}
	if slices.ContainsFunc(fresh.Status.ReleasingPhysicalVolumes, func(p releasingPV) bool { return p.VGRemoval == vgRemoved }) {
		return fmt.Errorf("VG %s was already removed", vg.VGName)
	}
	for _, previous := range fresh.Status.ReleasingPhysicalVolumes {
		i := slices.IndexFunc(entries, func(p releasingPV) bool { return p.PVUuid == previous.PVUuid })
		switch {
		case i >= 0 && previous.VGRemoval == vgRemovalPending && previous.Message != "":
			// A duplicate can disappear between two vgremove attempts.
			// The remaining device could be either copy.
			entries[i].Message = previous.Message
		case i < 0 && previous.VGRemoval == "":
			entries = append(entries, previous)
		}
	}
	if fresh.Status.VGUuid == "" || !slices.Equal(fresh.Status.ReleasingPhysicalVolumes, entries) {
		if fresh.Status.VGUuid == "" {
			if !utils.HasManagedTag(vg.VGTags) {
				conditions.Set(&fresh.Status.Conditions, v1.Condition{
					Type: internal.TypeVGReady, Status: v1.ConditionFalse, Reason: internal.ReasonRemovingUntaggedVG,
					ObservedGeneration: fresh.Generation, Message: fmt.Sprintf("VG %s had no management tag when deletion started", vg.VGName),
				})
			}
			fresh.Status.VGUuid = vg.VGUUID
		}
		fresh.Status.ReleasingPhysicalVolumes = slices.Clone(entries)
		conditions.Set(&fresh.Status.Conditions, v1.Condition{
			Type: internal.TypeVGConfigurationApplied, Status: v1.ConditionFalse, Reason: internal.ReasonTerminating,
			ObservedGeneration: fresh.Generation, Message: fmt.Sprintf("removing VG %s and its Physical Volume labels", vg.VGName),
		})
		if err := r.cl.Status().Update(ctx, fresh); err != nil {
			return err
		}
		fresh, err = r.deletingLVG(ctx, lvg)
		if err != nil {
			return err
		}
		if fresh.Status.VGUuid != vg.VGUUID {
			return fmt.Errorf("the API server did not store the expected UUID of VG %s", vg.VGName)
		}
		if !slices.Equal(fresh.Status.ReleasingPhysicalVolumes, entries) {
			return errors.New("the API server did not store the vgRemoval records")
		}
	}
	fresh.DeepCopyInto(lvg)
	return nil
}

func (r *Reconciler) deletingLVG(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (*v1alpha1.LVMVolumeGroup, error) {
	fresh := &v1alpha1.LVMVolumeGroup{}
	if err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(lvg), fresh); err != nil {
		return nil, err
	}
	if fresh.UID != lvg.UID || fresh.Generation != lvg.Generation || fresh.DeletionTimestamp == nil ||
		!slices.Contains(fresh.Finalizers, internal.SdsNodeConfiguratorFinalizer) || len(foreignFinalizers(fresh)) > 0 {
		return nil, fmt.Errorf("the LVMVolumeGroup %s changed during deletion", lvg.Name)
	}
	if _, protected := fresh.Annotations[internal.DeletionProtectionAnnotation]; protected {
		return nil, fmt.Errorf("to delete the LVG remove the annotation %s", internal.DeletionProtectionAnnotation)
	}
	return fresh, nil
}

// A Pending entry can also mean vgremove failed or never ran. While the VG
// exists only the ordinary guarded deletion path can make progress.
func (r *Reconciler) resumeVGRemoval(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	if !hasVGRemoval(lvg) {
		return false, nil
	}
	if _, protected := lvg.Annotations[internal.DeletionProtectionAnnotation]; protected {
		return false, fmt.Errorf("to delete the LVG remove the annotation %s", internal.DeletionProtectionAnnotation)
	}
	vgs, err := r.readVGs(ctx)
	if err != nil {
		return false, fmt.Errorf("cannot verify VG removal before pvremove: %w", err)
	}
	pending := slices.ContainsFunc(lvg.Status.ReleasingPhysicalVolumes, func(p releasingPV) bool { return p.VGRemoval == vgRemovalPending })
	for _, vg := range vgs {
		sameName := vg.VGName == lvg.Spec.ActualVGNameOnTheNode
		if sameName && (lvg.Status.VGUuid == "" || vg.VGUUID == "") {
			return false, fmt.Errorf("cannot identify VG %s during deletion: missing VG UUID", vg.VGName)
		}
		if lvg.Status.VGUuid == "" || vg.VGUUID != lvg.Status.VGUuid {
			continue
		}
		if pending && sameName {
			return false, nil
		}
		return false, fmt.Errorf("cannot finish pvremove: VG %s is present on the node", vg.VGName)
	}
	if pending {
		if sign := r.lostDiskSign(ctx, lvg); sign != "" {
			// A BlockDevice can still describe the old VG. Seeing one of
			// its PVs without a VG distinguishes that case from a lost VG.
			view, err := r.readPVs(ctx)
			if err != nil {
				return false, err
			}
			changed := false
			for i := range lvg.Status.ReleasingPhysicalVolumes {
				p := &lvg.Status.ReleasingPhysicalVolumes[i]
				if p.VGRemoval == vgRemovalPending && p.Message == "" && view.duplicatePV(p.PVUuid) {
					p.Message = duplicatePVReason
					changed = true
				}
			}
			if !hasFreedPV(lvg, view.pvs) {
				if changed {
					if err := r.cl.Status().Update(ctx, lvg); err != nil {
						return false, err
					}
				}
				return false, errors.New(sign)
			}
		}
	}
	return true, r.finishVGRemoval(ctx, lvg)
}

func hasFreedPV(lvg *v1alpha1.LVMVolumeGroup, pvs []internal.PVData) bool {
	for _, pv := range pvs {
		if pv.VGName == "" && pv.VGUuid == "" && pv.PVUuid != "" && slices.ContainsFunc(lvg.Status.ReleasingPhysicalVolumes, func(p releasingPV) bool {
			return p.VGRemoval == vgRemovalPending && p.PVUuid == pv.PVUuid && p.Message == ""
		}) {
			return true
		}
	}
	return false
}

func (r *Reconciler) finishVGRemoval(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) error {
	// Once removal is confirmed, a disk vanishing during pvremove cannot
	// mean the VG is merely disconnected (lostDiskSign).
	if slices.ContainsFunc(lvg.Status.ReleasingPhysicalVolumes, func(p releasingPV) bool { return p.VGRemoval == vgRemovalPending }) {
		changed := lvg.DeepCopy()
		for i := range lvg.Status.ReleasingPhysicalVolumes {
			if lvg.Status.ReleasingPhysicalVolumes[i].VGRemoval == vgRemovalPending {
				changed.Status.ReleasingPhysicalVolumes[i].VGRemoval = vgRemoved
			}
		}
		if err := r.cl.Status().Update(ctx, changed); err != nil {
			return fmt.Errorf("cannot record VG removal before pvremove: %w", err)
		}
		changed.DeepCopyInto(lvg)
	}
	view, err := r.readPVs(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, entry := range slices.Clone(lvg.Status.ReleasingPhysicalVolumes) {
		if entry.VGRemoval != vgRemoved {
			continue
		}
		if err := r.finishRelease(ctx, lvg, entry, view); err != nil {
			failures = append(failures, fmt.Errorf("pvremove for PV %s (%s): %w", entry.PVUuid, entry.BlockDevice, err))
			if errors.Is(err, utils.ErrLVMChangePending) {
				break
			}
		}
	}
	return errors.Join(failures...)
}

func (r *Reconciler) assessReleasedLoop(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, found []internal.PVData) (string, string, error) {
	if len(found) == 0 {
		return "", "the Physical Volume is no longer visible", nil
	}
	path := found[0].PVName
	if isAliasPVName(path) {
		var ok bool
		if path, ok = r.resolveAlias(ctx, nil, path); !ok {
			return "", "", fmt.Errorf("cannot resolve %s", found[0].PVName)
		}
	}
	if !strings.HasPrefix(path, utils.LoopDevicePathPrefix) {
		return "", "no BlockDevice was identified before vgremove", nil
	}
	backing, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (internal.LoopBackingFile, error) {
		_, file, err := r.commands.GetLoopBackingFile(ctx, path)
		return file, err
	})
	if err != nil {
		return "", "", err
	}
	if !utils.IsManagedFileDevicePath(backing.Path, lvg.Name) {
		return "", "the loop device does not back a file of this LVMVolumeGroup", nil
	}
	return found[0].PVName, "", nil
}
