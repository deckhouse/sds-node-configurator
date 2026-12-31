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
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const reasonVGNotFound = "VGNotFound"

func recordedFileGroup(group *v1alpha1.LVMVolumeGroup) bool {
	return len(group.Spec.FileDevices) > 0 && group.Status.VGUuid != ""
}

func fileGroupMismatch(group *v1alpha1.LVMVolumeGroup, uuid string) bool {
	return recordedFileGroup(group) && group.Status.VGUuid != uuid
}

func fileGroupMessage(group *v1alpha1.LVMVolumeGroup, found string) string {
	if found != "" {
		return conditions.TruncateMessage(fmt.Sprintf("VG %s on node %s: found UUID %s, expected UUID %s.",
			group.Spec.ActualVGNameOnTheNode, group.Spec.Local.NodeName, found, group.Status.VGUuid))
	}
	var paths []string
	for _, fd := range group.Spec.FileDevices {
		paths = append(paths, utils.BuildFileDevicePath(fd.Directory, group.Name, fd.Name))
	}
	return conditions.TruncateMessage(fmt.Sprintf("Waiting for VG %s with UUID %s on node %s. The backing filesystem may not be mounted. Check the mount and restore access to %s",
		group.Spec.ActualVGNameOnTheNode, group.Status.VGUuid, group.Spec.Local.NodeName, strings.Join(paths, ", ")))
}

func partialFileGroupMessage(group *v1alpha1.LVMVolumeGroup, unattached []string, pvs []internal.PVData) string {
	name, uuid, node := group.Spec.ActualVGNameOnTheNode, group.Status.VGUuid, group.Spec.Local.NodeName
	message := fmt.Sprintf("VG %s with UUID %s on node %s is partial.", name, uuid, node)

	// A partial scan preserves the last complete device list. An [unknown]
	// PV can also be a loop, so only call it a disk if that list confirms it.
	missing := make(map[string]bool)
	for _, pv := range pvs {
		if pv.VGName == name && pv.VGUuid == uuid && pv.PVName == missingPVName && pv.PVUuid != "" {
			missing[pv.PVUuid] = true
		}
	}
	var disks []string
	for _, n := range group.Status.Nodes {
		if n.Name != node {
			continue
		}
		for _, device := range n.Devices {
			if missing[device.PVUuid] {
				disks = append(disks, device.PVUuid)
			}
		}
	}
	if len(disks) > 0 {
		slices.Sort(disks)
		message += " A disk is missing. Missing Physical Volume UUIDs: " + strings.Join(slices.Compact(disks), ", ") + "."
	}
	if len(unattached) > 0 {
		slices.Sort(unattached)
		message += " Loop attachment failed for " + strings.Join(slices.Compact(unattached), ", ") + "."
	}
	return conditions.TruncateMessage(message + " See VGReady for details.")
}

// Both create and update can allocate files. A cached group can outlive
// its mount, and a queued event can predate the first UUID publication.
func (r *Reconciler) waitForFileGroup(ctx context.Context, group *v1alpha1.LVMVolumeGroup) (time.Duration, error) {
	fresh := &v1alpha1.LVMVolumeGroup{}
	if err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(group), fresh); err != nil {
		return 0, err
	}
	if fresh.UID != group.UID || fresh.Generation != group.Generation || fresh.DeletionTimestamp != nil {
		return r.requeueInterval(), nil
	}
	*group = *fresh
	if group.Status.VGUuid == "" {
		return 0, nil
	}

	name := group.Spec.ActualVGNameOnTheNode
	vgs, err := r.readVGs(ctx)
	if err != nil {
		return r.noProgressRequeueAfter(group, internal.ReasonVGCheckFailed), r.lvgCl.UpdateLVGConditionIfCurrent(ctx, group,
			metav1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonVGCheckFailed,
			fmt.Sprintf("Cannot verify VG %s with UUID %s on node %s", name, group.Status.VGUuid, r.cfg.NodeName))
	}
	if duplicates := findDuplicateVGNames(vgs)[name]; len(duplicates) > 0 {
		return r.retryValidation(ctx, group, validationFailure{message: duplicateVGMessage(name, duplicates)})
	}
	var found string
	partial := false
	for _, vg := range vgs {
		if vg.VGName != name {
			continue
		}
		found = vg.VGUUID
		partial = utils.IsVGPartial(vg.VGAttr)
		break
	}
	if found == group.Status.VGUuid && !partial {
		if cached := r.sdsCache.FindVG(name); cached != nil && cached.VGUUID == found && !utils.IsVGPartial(cached.VGAttr) {
			return 0, nil
		}
		return r.requeueInterval(), nil
	}

	// With several files, reattaching just one can make LVM report a
	// partial group. Keep trying the rest without provisioning over them.
	var unattached []string
	if found == "" || found == group.Status.VGUuid {
		unattached = r.reattachFileGroup(ctx, group)
	}
	var message string
	if found == group.Status.VGUuid {
		pvs, _ := r.sdsCache.GetPVs()
		message = partialFileGroupMessage(group, unattached, pvs)
	} else {
		message = fileGroupMessage(group, found)
	}
	current := conditions.Get(group.Status.Conditions, internal.TypeVGConfigurationApplied)
	if current == nil || current.Status != metav1.ConditionFalse || current.Reason != reasonVGNotFound ||
		current.Message != message || current.ObservedGeneration != group.Generation {
		r.log.Warn(message)
		err = r.lvgCl.UpdateLVGConditionIfCurrent(ctx, group, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, reasonVGNotFound, message)
	}
	return r.noProgressRequeueAfter(group, reasonVGNotFound), err
}

func (r *Reconciler) reattachFileGroup(ctx context.Context, group *v1alpha1.LVMVolumeGroup) []string {
	item := utils.LVGWithFileDevices{LVGName: group.Name}
	for _, node := range group.Status.Nodes {
		if node.Name == r.cfg.NodeName {
			for _, fd := range node.FileDevices {
				if utils.IsManagedFileDevicePath(fd.FilePath, group.Name) {
					item.FileDevices = append(item.FileDevices, utils.FileDeviceStatus{FilePath: fd.FilePath})
				}
			}
		}
	}
	for _, fd := range group.Spec.FileDevices {
		path := utils.BuildFileDevicePath(fd.Directory, group.Name, fd.Name)
		if utils.IsFileDeviceDirectoryAllowed(filepath.Clean(fd.Directory), r.cfg.FileDevicesDirectory) &&
			!slices.Contains(item.FileDevices, utils.FileDeviceStatus{FilePath: path}) {
			item.FileDevices = append(item.FileDevices, utils.FileDeviceStatus{FilePath: path})
		}
	}
	// Startup logs every failed attachment. Here the same failure can last
	// for days; the condition and its warning are published once per change.
	unattached, err := utils.ReattachFileDevicesWithReport(ctx, logger.NewNop(), r.commands, r.cfg.CmdDeadlineDuration, []utils.LVGWithFileDevices{item})
	if err != nil {
		r.log.Debug(err.Error())
	}
	return unattached
}
