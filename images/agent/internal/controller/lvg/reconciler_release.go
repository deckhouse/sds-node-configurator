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
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const releaseConfirmWindow = time.Minute

type releaseSighting struct {
	pvUUID string
	passes int
	last   time.Time
}

type releaseAssessment struct {
	releasable bool
	pvName     string
	pvUUID     string
	note       string
	cause      string
	retrySoon  bool
}

type lvmView struct {
	pvs        []internal.PVData
	pvWarnings string
	vgs        []internal.VGData
	lvs        []internal.LVData
}

const duplicatePVReason = "LVM reports duplicate devices for this Physical Volume UUID"

// Without -a pvs only lists the preferred device. LVM 2.03.42 reports
// the other copies in the command log (lvmcache.c:_warn_unused_duplicates).
func (view lvmView) duplicatePV(uuid string) bool {
	for line := range strings.SplitSeq(view.pvWarnings, "\n") {
		line = strings.TrimSpace(line)
		if (strings.Contains(line, "Not using device ") && strings.HasSuffix(line, " for PV "+uuid+".")) ||
			strings.Contains(line, "PV "+uuid+" prefers device ") {
			return true
		}
	}
	return false
}

func lostBlockDeviceNames(lvg *v1alpha1.LVMVolumeGroup, blockDevices map[string]v1alpha1.BlockDevice) []string {
	var lost []string
	for _, n := range lvg.Status.Nodes {
		for _, d := range n.Devices {
			if _, found := blockDevices[d.BlockDevice]; !found && !slices.Contains(lost, d.BlockDevice) {
				lost = append(lost, d.BlockDevice)
			}
		}
	}
	slices.Sort(lost)
	return lost
}

func releaseKey(lvgName, bdName string) string {
	return lvgName + "/" + bdName
}

func (r *Reconciler) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

func (r *Reconciler) confirmWindow() time.Duration {
	return max(r.requeueInterval(), releaseConfirmWindow)
}

func (r *Reconciler) forgetReleaseSightings(lvgName string, keep []string) {
	r.releaseMu.Lock()
	defer r.releaseMu.Unlock()
	for key := range r.releaseSightings {
		if !strings.HasPrefix(key, lvgName+"/") {
			continue
		}
		if !slices.Contains(keep, strings.TrimPrefix(key, lvgName+"/")) {
			delete(r.releaseSightings, key)
		}
	}
}

func (r *Reconciler) forgetReleaseSighting(key string) {
	r.releaseMu.Lock()
	defer r.releaseMu.Unlock()
	delete(r.releaseSightings, key)
}

func (r *Reconciler) confirmRelease(key, pvUUID string) bool {
	r.releaseMu.Lock()
	defer r.releaseMu.Unlock()
	if r.releaseSightings == nil {
		r.releaseSightings = make(map[string]releaseSighting)
	}
	now := r.clock()
	seen, ok := r.releaseSightings[key]
	if !ok || seen.pvUUID != pvUUID {
		r.releaseSightings[key] = releaseSighting{pvUUID: pvUUID, passes: 1, last: now}
		return false
	}
	if now.Sub(seen.last) < r.confirmWindow() {
		return false
	}
	seen.passes++
	seen.last = now
	r.releaseSightings[key] = seen
	return seen.passes >= 2
}

func (r *Reconciler) releaseLostBlockDevices(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, blockDevices map[string]v1alpha1.BlockDevice) (string, time.Duration) {
	log := r.log

	lost := lostBlockDeviceNames(lvg, blockDevices)
	r.forgetReleaseSightings(lvg.Name, lost)
	if len(lost) == 0 {
		return "", 0
	}

	enabled := lvg.Spec.ReleaseEmptyBlockDevices
	var (
		view    *lvmView
		viewErr error
	)
	readLVM := func() (*lvmView, error) {
		if view == nil && viewErr == nil {
			v, err := r.readLVM(ctx, enabled)
			if err != nil {
				viewErr = err
			} else {
				view = &v
			}
		}
		return view, viewErr
	}

	notes := make([]string, 0, len(lost))
	// lostBlockDeviceNames sorts the names. Pair each with its own cause
	// so a change in the reported byte count or device order keeps the delay.
	causes := make([]string, 0, len(lost))
	pending, released, retrySoon := false, false, false
	vgName := lvg.Spec.ActualVGNameOnTheNode
	for _, name := range lost {
		key := releaseKey(lvg.Name, name)
		a := r.assessLostBlockDevice(ctx, lvg, name, readLVM)
		if !a.releasable {
			r.forgetReleaseSighting(key)
			notes = append(notes, a.note)
			causes = append(causes, name+":"+a.cause)
			retrySoon = retrySoon || a.retrySoon
			continue
		}
		if !r.confirmRelease(key, a.pvUUID) {
			pending = true
			notes = append(notes, fmt.Sprintf("%s: its Physical Volume %s is empty and is removed from VG %s if this still holds on a pass at least %s later", name, a.pvName, vgName, r.confirmWindow()))
			continue
		}
		r.forgetReleaseSighting(key)
		view, viewErr = nil, nil
		reduced, err := r.reducePV(ctx, lvg, name, internal.PVData{PVName: a.pvName, PVUuid: a.pvUUID})
		if err != nil {
			log.Error(fmt.Sprintf("unable to release the BlockDevice %s from VG %s of the LVMVolumeGroup %s", name, vgName, lvg.Name), logger.Err(err))
			if reduced {
				released = true
				next := "the agent retries"
				if errors.Is(err, errNotAsLeft) {
					next = "the agent leaves it"
				}
				notes = append(notes, fmt.Sprintf("%s: its empty Physical Volume %s was removed from VG %s, but its label is still on the disk; %s: %s", name, a.pvName, vgName, next, err.Error()))
			} else {
				causes = append(causes, name+":ReduceFailed")
				notes = append(notes, fmt.Sprintf("%s: unable to remove its Physical Volume %s from VG %s: %s", name, a.pvName, vgName, err.Error()))
			}
			if errors.Is(err, utils.ErrLVMChangePending) {
				break
			}
			continue
		}
		released = true
		log.Info(fmt.Sprintf("the BlockDevice %s was released from VG %s of the LVMVolumeGroup %s: its empty Physical Volume %s was removed", name, vgName, lvg.Name, a.pvName))
		notes = append(notes, fmt.Sprintf("%s: its empty Physical Volume %s was removed from VG %s; waiting for the status to be refreshed", name, a.pvName, vgName))
	}

	message := fmt.Sprintf("these BlockDevices no longer match the blockDeviceSelector: %s. %s", strings.Join(lost, ","), strings.Join(notes, "; "))
	switch {
	case released || retrySoon:
		r.resetNoProgressRetries(lvg.Name)
		return message, r.requeueInterval()
	case pending:
		r.resetNoProgressRetries(lvg.Name)
		return message, r.confirmWindow()
	default:
		return message, r.noProgressRequeueAfter(lvg, strings.Join(causes, ","))
	}
}

func (r *Reconciler) readLVM(ctx context.Context, fresh bool) (lvmView, error) {
	if !fresh {
		pvs, _ := r.sdsCache.GetPVs()
		vgs, _ := r.sdsCache.GetVGs()
		lvs, _ := r.sdsCache.GetLVs()
		return lvmView{pvs: pvs, vgs: vgs, lvs: lvs}, nil
	}

	view, err := r.readPVs(ctx)
	if err != nil {
		return lvmView{}, err
	}
	vgs, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) ([]internal.VGData, error) {
		vgs, command, _, err := r.commands.GetAllVGs(ctx)
		r.log.Debug(command)
		return vgs, err
	})
	if err != nil {
		return lvmView{}, fmt.Errorf("unable to list the Volume Groups: %w", err)
	}
	lvs, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) ([]internal.LVData, error) {
		lvs, command, _, err := r.commands.GetAllLVs(ctx)
		r.log.Debug(command)
		return lvs, err
	})
	if err != nil {
		return lvmView{}, fmt.Errorf("unable to list the Logical Volumes: %w", err)
	}
	view.vgs, view.lvs = vgs, lvs
	return view, nil
}

// reducePV reports whether the Physical Volume has left the Volume Group: it may have
// with an error as well, and then finishReleases wipes the label.
func (r *Reconciler) reducePV(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, bdName string, pv internal.PVData) (reduced bool, err error) {
	vgName := lvg.Spec.ActualVGNameOnTheNode
	// Before vgreduce: after it nothing on the disk or in LVM tells who took the
	// Physical Volume out of the Volume Group.
	if err := r.rememberRelease(ctx, lvg, bdName, pv.PVUuid); err != nil {
		return false, fmt.Errorf("unable to record the release in the status, nothing is removed: %w", err)
	}

	start := time.Now()
	command, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
		return r.commands.ReduceVG(ctx, vgName, pv.PVName)
	})
	r.metrics.UtilsCommandsDuration(ReconcilerName, "vgreduce").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "vgreduce").Inc()
	r.log.Debug(command)
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "vgreduce").Inc()
		if errors.Is(err, utils.ErrLVMChangePending) {
			// While this agent runs, it learns how the command ends.
			var change interface{ Succeeded() bool }
			if errors.As(err, &change) {
				r.reducedPVs.Store(releaseMemoryKey(lvg, pv.PVUuid), change.Succeeded)
			}
			return false, err
		}
		_ = r.closeRelease(ctx, lvg, pv.PVUuid, "")
		return false, err
	}
	r.reducedPVs.Store(releaseMemoryKey(lvg, pv.PVUuid), func() bool { return true })
	r.updateRelease(ctx, lvg, pv.PVUuid, "")
	if err := r.wipeReleasedPV(ctx, vgName, pv); err != nil {
		if errors.Is(err, errNotAsLeft) {
			_ = r.giveUpRelease(ctx, lvg, releasingPV{PVUuid: pv.PVUuid, BlockDevice: bdName}, err.Error())
		}
		return true, err
	}
	_ = r.closeRelease(ctx, lvg, pv.PVUuid, "")
	return true, nil
}

func (r *Reconciler) readPVs(ctx context.Context) (lvmView, error) {
	view, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (lvmView, error) {
		var warnings strings.Builder
		ctx = utils.WithReportLog(ctx, func(line string) {
			warnings.WriteString(line)
			warnings.WriteByte('\n')
		})
		pvs, command, stderr, err := r.commands.GetAllPVs(ctx)
		r.log.Debug(command)
		warnings.Write(stderr.Bytes())
		return lvmView{pvs: pvs, pvWarnings: warnings.String()}, err
	})
	if err != nil {
		return lvmView{}, fmt.Errorf("unable to list the Physical Volumes: %w", err)
	}
	return view, nil
}

// wipeReleasedPV runs pvremove on a Physical Volume in no Volume Group. pvremove takes
// a path only, so LVM is asked right before it whether the path still has this very
// Physical Volume.
func (r *Reconciler) wipeReleasedPV(ctx context.Context, vgName string, want internal.PVData) error {
	view, err := r.readPVs(ctx)
	if err != nil {
		return err
	}
	if view.duplicatePV(want.PVUuid) {
		return fmt.Errorf("%s: %s: %w", want.PVName, duplicatePVReason, errNotAsLeft)
	}
	pvs := slices.DeleteFunc(slices.Clone(view.pvs), func(pv internal.PVData) bool { return pv.PVUuid != want.PVUuid && pv.PVName != want.PVName })
	if len(pvs) != 1 || pvs[0].PVUuid != want.PVUuid || pvs[0].PVName != want.PVName || pvs[0].VGName != "" || pvs[0].VGUuid != "" {
		return fmt.Errorf("%s: %w", want.PVName, errNotAsLeft)
	}

	pvName := want.PVName
	start := time.Now()
	command, err := r.commands.RemovePV(vgName, []string{pvName})
	r.metrics.UtilsCommandsDuration(ReconcilerName, "pvremove").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "pvremove").Inc()
	r.log.Debug(command)
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "pvremove").Inc()
		return err
	}

	r.triggerUdevForPaths(ctx, []string{pvName})
	return nil
}

func blockedRelease(cause, format string, args ...any) releaseAssessment {
	return releaseAssessment{cause: cause, note: fmt.Sprintf(format, args...)}
}

func retryRelease(cause, format string, args ...any) releaseAssessment {
	return releaseAssessment{cause: cause, note: fmt.Sprintf(format, args...), retrySoon: true}
}

func (r *Reconciler) otherBlockDevicesWithPV(ctx context.Context, bdName, nodeName, pvUUID string) ([]string, error) {
	all, err := r.bdAPICl.GetAPIBlockDevices(ctx, ReconcilerName, nil)
	if err != nil {
		return nil, err
	}
	var others []string
	for name, bd := range all {
		if name != bdName && bd.Status.NodeName == nodeName && bd.Status.PVUuid == pvUUID {
			others = append(others, name)
		}
	}
	slices.Sort(others)
	return others, nil
}

func (r *Reconciler) assessLostBlockDevice(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, bdName string, readLVM func() (*lvmView, error)) releaseAssessment {
	enabled := lvg.Spec.ReleaseEmptyBlockDevices
	vgName := lvg.Spec.ActualVGNameOnTheNode

	bd, err := r.bdAPICl.GetAPIBlockDevice(ctx, ReconcilerName, bdName)
	if apierrors.IsNotFound(err) {
		return blockedRelease("BlockDeviceNotFound", "%s: the BlockDevice resource does not exist, so a device taken out of the selector cannot be told from a device that is gone; nothing is removed", bdName)
	}
	if err != nil {
		return retryRelease("BlockDeviceReadFailed", "%s: unable to read the BlockDevice, nothing is removed: %s", bdName, err.Error())
	}

	selector, err := v1.LabelSelectorAsSelector(lvg.Spec.BlockDeviceSelector)
	if err != nil {
		return blockedRelease("InvalidSelector", "%s: unable to parse the blockDeviceSelector, nothing is removed: %s", bdName, err.Error())
	}
	if selector.Matches(labels.Set(bd.Labels)) {
		return blockedRelease("SelectorMatches", "%s: the labels of the BlockDevice match the blockDeviceSelector, so it is not taken out of the selector and nothing is removed", bdName)
	}
	if bd.Status.NodeName != lvg.Spec.Local.NodeName {
		return blockedRelease("DifferentNode", "%s: the BlockDevice is on the node %s, not on %s; nothing is removed", bdName, bd.Status.NodeName, lvg.Spec.Local.NodeName)
	}
	if bd.Status.Type == internal.LoopDeviceType {
		return blockedRelease("LoopDevice", "%s: the BlockDevice is a loop device; only block devices are released, a file device is changed in spec.fileDevices", bdName)
	}
	if conditions.Get(bd.Status.Conditions, v1alpha1.BlockDeviceConditionMissing) != nil {
		return blockedRelease("BlockDeviceMissing", "%s: the BlockDevice is marked Missing, so the device is gone from the node rather than taken out of the selector; nothing is removed", bdName)
	}

	pvUUID := ""
	for _, n := range lvg.Status.Nodes {
		for _, d := range n.Devices {
			if d.BlockDevice == bdName && d.PVUuid != "" {
				pvUUID = d.PVUuid
			}
		}
	}
	if pvUUID == "" {
		return blockedRelease("MissingPVUUID", "%s: the status of the LVMVolumeGroup has no Physical Volume UUID for it, and a Physical Volume is never picked by its path alone; nothing is removed", bdName)
	}

	twins, err := r.otherBlockDevicesWithPV(ctx, bdName, bd.Status.NodeName, pvUUID)
	if err != nil {
		return retryRelease("BlockDeviceListFailed", "%s: unable to list the BlockDevices to look for another one with the same Physical Volume, nothing is removed: %s", bdName, err.Error())
	}
	if len(twins) > 0 {
		return blockedRelease("DuplicatePV", "%s: the BlockDevice %s on the same node carries the same Physical Volume %s, so the device has changed its identity or is seen through another path rather than taken out of the selector; nothing is removed", bdName, strings.Join(twins, ","), pvUUID)
	}

	view, err := readLVM()
	if err != nil {
		return retryRelease("LVMReadFailed", "%s: %s, nothing is removed", bdName, err.Error())
	}
	if view.duplicatePV(pvUUID) {
		return blockedRelease("DuplicatePV", "%s: %s (%s), nothing is removed", bdName, duplicatePVReason, pvUUID)
	}

	var pv *internal.PVData
	for i := range view.pvs {
		if view.pvs[i].PVUuid == pvUUID {
			pv = &view.pvs[i]
			break
		}
	}
	if pv == nil {
		return blockedRelease("PVNotFound", "%s: LVM reports no Physical Volume with the UUID %s: it was removed from the VG already and the status is to be refreshed, or LVM does not see the device; nothing is removed", bdName, pvUUID)
	}
	if pv.VGName == "" && slices.ContainsFunc(lvg.Status.ReleasingPhysicalVolumes, func(p v1alpha1.LVMVolumeGroupReleasingPhysicalVolume) bool { return p.PVUuid == pvUUID }) {
		return blockedRelease("PVLabelPending", "%s: its Physical Volume %s was removed from VG %s, but its label is still on the disk; the agent retries, see status.releasingPhysicalVolumes", bdName, pv.PVName, vgName)
	}
	if pv.VGName == "" {
		return blockedRelease("PVWithoutVG", "%s: its Physical Volume %s (UUID %s) is in no Volume Group; the agent removes a Physical Volume only from the Volume Group of this LVMVolumeGroup, so nothing is removed; run `pvremove %s` on the node if it is not needed", bdName, pv.PVName, pvUUID, pv.PVName)
	}
	if lvg.Status.VGUuid == "" || pv.VGUuid != lvg.Status.VGUuid || pv.VGName != vgName {
		return blockedRelease("DifferentVG", "%s: its Physical Volume %s belongs to VG %s (UUID %s), not to VG %s of this LVMVolumeGroup (UUID %s); nothing is removed", bdName, pv.PVName, pv.VGName, pv.VGUuid, vgName, lvg.Status.VGUuid)
	}
	if _, owner := utils.ReadValueFromTags(pv.VGTags, internal.LVMVolumeGroupTag); owner != lvg.Name {
		return blockedRelease("VGOwnerMismatch", "%s: VG %s does not carry the tag %s=%s, so it is not known to belong to this LVMVolumeGroup; nothing is removed", bdName, vgName, internal.LVMVolumeGroupTag, lvg.Name)
	}

	var vg *internal.VGData
	for i := range view.vgs {
		if view.vgs[i].VGUUID == pv.VGUuid {
			vg = &view.vgs[i]
			break
		}
	}
	if vg == nil {
		systemID := ""
		if pv.VGSystemID != "" {
			systemID = fmt.Sprintf(" (system ID %s)", pv.VGSystemID)
		}
		return blockedRelease("VGNotListed", "%s: VG %s%s is not listed by vgs on this node, as happens to a Volume Group owned by another host; nothing is removed", bdName, vgName, systemID)
	}
	if vg.VGShared != "" {
		return blockedRelease("SharedVG", "%s: VG %s is a shared Volume Group, which the agent does not shrink; nothing is removed", bdName, vgName)
	}

	used, err := utils.ParsePVUsedBytes(pv.PVUsed)
	if err != nil {
		return retryRelease("PVUsageUnknown", "%s: unable to tell whether its Physical Volume %s is empty, nothing is removed: %s", bdName, pv.PVName, err.Error())
	}
	if used > 0 {
		extents := ""
		if extent := lvg.Status.ExtentSize.Value(); extent > 0 {
			extents = fmt.Sprintf(" (%d extents)", (used+extent-1)/extent)
		}
		next := fmt.Sprintf("run `pvmove %s` on the node to free it", pv.PVName)
		if enabled {
			next += "; the agent then removes the empty Physical Volume itself"
		} else {
			next += ", then set spec.releaseEmptyBlockDevices to true to let the agent remove it, or run `vgreduce` and `pvremove` by hand"
		}
		return blockedRelease("PVInUse", "%s: its Physical Volume %s holds %s of data%s and is not removed; %s", bdName, pv.PVName, resource.NewQuantity(used, resource.BinarySI).String(), extents, next)
	}

	others := 0
	for i := range view.pvs {
		if view.pvs[i].VGUuid == pv.VGUuid && view.pvs[i].PVUuid != pv.PVUuid {
			others++
		}
	}
	if others == 0 {
		return blockedRelease("LastPV", "%s: its Physical Volume %s is the only one in VG %s; removing it would remove the Volume Group, so it stays", bdName, pv.PVName, vgName)
	}

	for _, lv := range view.lvs {
		if lv.VGUuid != pv.VGUuid {
			continue
		}
		if strings.HasPrefix(lv.LVName, "[pvmove") || strings.HasPrefix(lv.LVName, "pvmove") || lv.MovePv != "" {
			return blockedRelease("PVMoveInProgress", "%s: a pvmove is running in VG %s (%s); nothing is removed until it ends", bdName, vgName, lv.LVName)
		}
	}

	if note := thinPoolOutgrowsShrunkVG(lvg, *vg, *pv, view.lvs); note != "" {
		return blockedRelease("ThinPoolOutgrowsVG", "%s: %s; nothing is removed", bdName, note)
	}

	if !enabled {
		return blockedRelease("ReleaseDisabled", "%s: its Physical Volume %s is empty; set spec.releaseEmptyBlockDevices to true to let the agent remove it from VG %s, or run `vgreduce %s %s` and `pvremove %s` on the node", bdName, pv.PVName, vgName, vgName, pv.PVName, pv.PVName)
	}

	return releaseAssessment{releasable: true, pvName: pv.PVName, pvUUID: pv.PVUuid}
}

func thinPoolOutgrowsShrunkVG(lvg *v1alpha1.LVMVolumeGroup, vg internal.VGData, pv internal.PVData, lvs []internal.LVData) string {
	shrunk := *resource.NewQuantity(vg.VGSize.Value()-pv.PVSize.Value(), resource.BinarySI)
	extent := extentSizeForThinPoolAlign(lvg, &vg)
	for _, tp := range lvg.Spec.ThinPools {
		if !utils.IsPercentSize(tp.Size) {
			continue
		}
		var actual *internal.LVData
		for i := range lvs {
			if lvs[i].VGUuid == vg.VGUUID && lvs[i].LVName == tp.Name && utils.IsLVThinPool(lvs[i].LVAttr) {
				actual = &lvs[i]
				break
			}
		}
		if actual == nil {
			continue
		}
		requested, err := utils.GetRequestedSizeFromString(tp.Size, shrunk)
		if err != nil {
			return fmt.Sprintf("unable to tell the size of thin pool %s in VG %s without this Physical Volume: %s", tp.Name, vg.VGName, err.Error())
		}
		aligned, err := utils.AlignSizeToExtent(requested, extent)
		if err != nil {
			return fmt.Sprintf("unable to tell the size of thin pool %s in VG %s without this Physical Volume: %s", tp.Name, vg.VGName, err.Error())
		}
		if aligned.Value() >= shrunk.Value() {
			continue
		}
		if actual.LVSize.Value()-aligned.Value() > extent.Value() {
			return fmt.Sprintf("without its Physical Volume %s, VG %s would be %s, and thin pool %s, sized %s of the Volume Group, would ask for %s while it is %s; thin pools are never shrunk, and the LVMVolumeGroup would fail validation; set the size of thin pool %s in spec.thinPools to an absolute value of at least %s first",
				pv.PVName, vg.VGName, shrunk.String(), tp.Name, tp.Size, aligned.String(), actual.LVSize.String(), tp.Name, actual.LVSize.String())
		}
	}
	return ""
}
