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
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const eventReasonReleaseGivenUp = "PhysicalVolumeReleaseGivenUp"

// errNotAsLeft: the disk has changed since it was found fit for wiping.
var errNotAsLeft = errors.New("the Physical Volume is not there without a Volume Group any more")

type releasingPV = v1alpha1.LVMVolumeGroupReleasingPhysicalVolume

func (r *Reconciler) rememberRelease(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, bdName, pvUUID string) error {
	return r.lvgCl.UpdateReleasingPVsIfNeeded(ctx, lvg, func(pvs []releasingPV) []releasingPV {
		pvs = slices.DeleteFunc(pvs, func(p releasingPV) bool { return p.PVUuid == pvUUID })
		return append(pvs, releasingPV{PVUuid: pvUUID, BlockDevice: bdName})
	})
}

func releaseMemoryKey(lvg *v1alpha1.LVMVolumeGroup, pvUUID string) string {
	return string(lvg.UID) + "/" + pvUUID
}

// closeRelease removes the entry, and with it the permission to wipe the disk. When
// the status cannot be written, the agent keeps in mind that the entry is void.
func (r *Reconciler) closeRelease(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, pvUUID, reason string) error {
	key := releaseMemoryKey(lvg, pvUUID)
	r.closedReleases.Store(key, reason)
	if err := r.lvgCl.UpdateReleasingPVsIfNeeded(ctx, lvg, func(pvs []releasingPV) []releasingPV {
		return slices.DeleteFunc(pvs, func(p releasingPV) bool { return p.PVUuid == pvUUID })
	}); err != nil {
		r.log.Error(fmt.Sprintf("unable to remove the release of the Physical Volume %s from the status of the LVMVolumeGroup %s", pvUUID, lvg.Name), logger.Err(err))
		return err
	}
	r.closedReleases.Delete(key)
	r.reducedPVs.Delete(key)
	return nil
}

// giveUpRelease closes the release and, with a reason, says that the label is left.
func (r *Reconciler) giveUpRelease(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, entry releasingPV, reason string) error {
	if err := r.closeRelease(ctx, lvg, entry.PVUuid, reason); err != nil || reason == "" {
		return err
	}
	message := fmt.Sprintf("the agent does not finish the release of the Physical Volume %s of the BlockDevice %s from VG %s and leaves its label: %s",
		entry.PVUuid, entry.BlockDevice, lvg.Spec.ActualVGNameOnTheNode, reason)
	r.log.Warn(fmt.Sprintf("LVMVolumeGroup %s: %s", lvg.Name, message))
	if r.recorder != nil {
		r.recorder.Eventf(lvg, nil, corev1.EventTypeWarning, eventReasonReleaseGivenUp, "ReleasePhysicalVolume", "%s", message)
	}
	return nil
}

// reducedHere says whether a vgreduce of this very process took the disk out.
func (r *Reconciler) reducedHere(lvg *v1alpha1.LVMVolumeGroup, pvUUID string) bool {
	succeeded, ok := r.reducedPVs.Load(releaseMemoryKey(lvg, pvUUID))
	return ok && succeeded.(func() bool)()
}

// finishReleases wipes the labels that reducePV left on the disks it had taken out of
// the Volume Group, and returns whether something is left to retry. It holds nothing
// else back.
//
// A vgreduce entry of status.releasingPhysicalVolumes is a permission to wipe one
// Physical Volume. The first pass that finds the disk in any other
// state than reducePV left it in gives it up. What happens to the disk after that is
// not known, and it may be somebody else's by then.
func (r *Reconciler) finishReleases(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (retry bool) {
	if !slices.ContainsFunc(lvg.Status.ReleasingPhysicalVolumes, func(p releasingPV) bool { return p.VGRemoval == "" }) {
		return false
	}
	// Not the cache: an entry it still has may be gone, the option may be off, and the
	// disk could have been taken since the last scan.
	fresh := &v1alpha1.LVMVolumeGroup{}
	if err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(lvg), fresh); err != nil {
		r.log.Error(fmt.Sprintf("unable to read the LVMVolumeGroup %s to finish the release of its Physical Volumes", lvg.Name), logger.Err(err))
		return !apierrors.IsNotFound(err)
	}
	if fresh.UID != lvg.UID || len(fresh.Status.ReleasingPhysicalVolumes) == 0 {
		return false
	}
	fresh.DeepCopyInto(lvg)
	view, err := r.readLVM(ctx, true)
	if err != nil {
		r.log.Error(fmt.Sprintf("unable to finish the release of the Physical Volumes of the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		return true
	}

	for _, entry := range slices.Clone(lvg.Status.ReleasingPhysicalVolumes) {
		if entry.VGRemoval != "" {
			continue
		}
		if err := r.finishRelease(ctx, lvg, entry, view); err != nil {
			retry = true
			r.log.Warn(fmt.Sprintf("the release of the BlockDevice %s from the LVMVolumeGroup %s is not finished: %s", entry.BlockDevice, lvg.Name, err))
			r.updateRelease(ctx, lvg, entry.PVUuid, err.Error())
		}
	}
	return retry
}

func (r *Reconciler) finishRelease(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, entry releasingPV, view lvmView) error {
	if reason, closed := r.closedReleases.Load(releaseMemoryKey(lvg, entry.PVUuid)); closed {
		return r.giveUpRelease(ctx, lvg, entry, reason.(string))
	}
	pvName, givenUp, err := r.assessRelease(ctx, lvg, entry, view)
	if err != nil {
		return err
	}
	if pvName != "" {
		if entry.VGRemoval != "" {
			// A previous disk may have taken a long time. Check that the
			// permission is still there before the final LVM read.
			fresh, err := r.deletingLVG(ctx, lvg)
			if err != nil {
				return err
			}
			if !slices.Contains(fresh.Status.ReleasingPhysicalVolumes, entry) {
				return fmt.Errorf("the release record for PV %s changed", entry.PVUuid)
			}
		}
		err = r.wipeReleasedPV(ctx, lvg.Spec.ActualVGNameOnTheNode, internal.PVData{PVName: pvName, PVUuid: entry.PVUuid})
		if errors.Is(err, errNotAsLeft) {
			givenUp = err.Error()
		} else if err != nil {
			if entry.VGRemoval != "" && !errors.Is(err, utils.ErrLVMChangePending) {
				r.triggerUdevForPaths(ctx, []string{pvName})
			}
			return err
		}
	}
	return r.giveUpRelease(ctx, lvg, entry, givenUp)
}

// updateRelease writes the message and whether the vgreduce of this agent went through.
func (r *Reconciler) updateRelease(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, pvUUID, message string) {
	reduced := r.reducedHere(lvg, pvUUID)
	if err := r.lvgCl.UpdateReleasingPVsIfNeeded(ctx, lvg, func(pvs []releasingPV) []releasingPV {
		for i := range pvs {
			if pvs[i].PVUuid == pvUUID && pvs[i].VGRemoval == "" {
				pvs[i].Message = conditions.TruncateMessage(message)
				pvs[i].RemovedFromVG = pvs[i].RemovedFromVG || reduced
			}
		}
		return pvs
	}); err != nil {
		r.log.Error(fmt.Sprintf("unable to report the unfinished release in the status of the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
	}
}

// assessRelease returns the path to run pvremove on. Without one there is nothing to
// wipe, and givenUp says why if the label may still be there. An error is retried.
func (r *Reconciler) assessRelease(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, entry releasingPV, view lvmView) (pvName, givenUp string, err error) {
	deletingVG := entry.VGRemoval == vgRemoved && lvg.DeletionTimestamp != nil
	if entry.PVUuid == "" || (entry.VGRemoval != "" && !deletingVG) {
		return "", "the release record does not identify a Physical Volume ready for removal", nil
	}
	if !deletingVG && !lvg.Spec.ReleaseEmptyBlockDevices {
		return "", "spec.releaseEmptyBlockDevices is off", nil
	}
	if deletingVG && entry.Message != "" {
		return "", entry.Message, nil
	}
	if view.duplicatePV(entry.PVUuid) {
		return "", duplicatePVReason, nil
	}

	var found []internal.PVData
	for _, pv := range view.pvs {
		if pv.PVUuid == entry.PVUuid {
			found = append(found, pv)
		}
	}
	if len(found) > 1 {
		return "", "LVM reports several Physical Volumes with this UUID", nil
	}
	if !deletingVG && len(found) == 1 && found[0].VGUuid != "" && found[0].VGUuid == lvg.Status.VGUuid {
		// vgreduce has not done its work: releaseLostBlockDevices starts over.
		return "", "", nil
	}
	if len(found) == 1 && (found[0].VGName != "" || found[0].VGUuid != "") {
		return "", fmt.Sprintf("it is in VG %s now", found[0].VGName), nil
	}
	if !deletingVG && len(found) == 1 && !entry.RemovedFromVG && !r.reducedHere(lvg, entry.PVUuid) {
		// vgreduce failed in the end, or the agent was restarted around it.
		return "", "vgreduce of the agent is not known to have succeeded, so somebody else could have taken the Physical Volume out of the Volume Group", nil
	}

	if deletingVG && entry.BlockDevice == "" {
		return r.assessReleasedLoop(ctx, lvg, found)
	}
	bd, err := r.bdAPICl.GetAPIBlockDevice(ctx, ReconcilerName, entry.BlockDevice)
	if apierrors.IsNotFound(err) {
		return "", "the BlockDevice resource does not exist any more", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("unable to read the BlockDevice: %w", err)
	}
	switch {
	case bd.Status.NodeName != lvg.Spec.Local.NodeName:
		return "", fmt.Sprintf("the BlockDevice is on the node %s", bd.Status.NodeName), nil
	case conditions.Get(bd.Status.Conditions, v1alpha1.BlockDeviceConditionMissing) != nil:
		return "", "the disk is gone from the node", nil
	case len(found) == 0:
		if deletingVG && slices.ContainsFunc(view.pvs, func(p internal.PVData) bool { return p.PVName == bd.Status.Path }) {
			return "", "LVM reports a different Physical Volume on the disk", nil
		}
		// The label is wiped already, the disk has got another content, or it is given to a
		// workload as a block volume, and then the filter of the agent hides it from LVM.
		r.triggerUdevForPaths(ctx, []string{bd.Status.Path})
		if deletingVG && bd.Status.PVUuid == entry.PVUuid {
			return "", "LVM no longer sees the Physical Volume reported by the BlockDevice", nil
		}
		return "", "", nil
	case bd.Status.PVUuid != "" && bd.Status.PVUuid != entry.PVUuid:
		return "", fmt.Sprintf("the BlockDevice has the Physical Volume %s now", bd.Status.PVUuid), nil
	case bd.Status.FsType == "":
		// Also how a disk with signatures of two kinds looks.
		return "", "", fmt.Errorf("the content of the BlockDevice is not known")
	case bd.Status.FsType != internal.LVMFSType:
		return "", fmt.Sprintf("the disk has a %s signature", bd.Status.FsType), nil
	case !deletingVG && bd.Status.Path != found[0].PVName:
		// The disk was renamed or replaced, and the BlockDevice does not know it yet.
		return "", "", fmt.Errorf("LVM has the Physical Volume on %s, and the BlockDevice is %s", found[0].PVName, bd.Status.Path)
	case bd.Status.Path != found[0].PVName:
		bdPath, ok := r.resolveAlias(ctx, nil, bd.Status.Path)
		if !ok || bdPath == "" {
			return "", "", fmt.Errorf("cannot resolve BlockDevice path %q", bd.Status.Path)
		}
		pvPath, ok := r.resolveAlias(ctx, nil, found[0].PVName)
		if !ok || pvPath == "" {
			return "", "", fmt.Errorf("cannot resolve PV path %q", found[0].PVName)
		}
		if pvPath != bdPath {
			return "", fmt.Sprintf("PV %s and BlockDevice %s resolve to different devices (%s and %s)", found[0].PVName, bd.Status.Path, pvPath, bdPath), nil
		}
	}

	twins, err := r.otherBlockDevicesWithPV(ctx, entry.BlockDevice, bd.Status.NodeName, entry.PVUuid)
	if err != nil {
		return "", "", fmt.Errorf("unable to list the BlockDevices: %w", err)
	}
	if len(twins) > 0 {
		return "", fmt.Sprintf("the BlockDevices %v have the same Physical Volume", twins), nil
	}
	if deletingVG {
		return found[0].PVName, "", nil
	}
	selector, err := v1.LabelSelectorAsSelector(lvg.Spec.BlockDeviceSelector)
	if err != nil {
		return "", "", fmt.Errorf("unable to parse the blockDeviceSelector: %w", err)
	}
	if selector.Matches(labels.Set(bd.Labels)) {
		return "", "the BlockDevice matches the blockDeviceSelector again", nil
	}
	if !slices.ContainsFunc(view.vgs, func(vg internal.VGData) bool {
		_, owner := utils.ReadValueFromTags(vg.VGTags, internal.LVMVolumeGroupTag)
		return vg.VGUUID == lvg.Status.VGUuid && owner == lvg.Name
	}) {
		return "", fmt.Sprintf("VG %s with the tag of this LVMVolumeGroup is not on the node", lvg.Spec.ActualVGNameOnTheNode), nil
	}
	return found[0].PVName, "", nil
}
