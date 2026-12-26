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

	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// waitForPendingChange holds the LVMVolumeGroup while a command that changes its Volume
// Group is left running: the cache does not have the outcome, and on deletion a Volume
// Group about to be created would pass for one that never was.
func (r *Reconciler) waitForPendingChange(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	vgName := lvg.Spec.ActualVGNameOnTheNode
	if err := utils.LVMChangePending(vgName); err != nil {
		r.log.Warn(fmt.Sprintf("the LVMVolumeGroup %s waits: %s", lvg.Name, err))
		reason := internal.ReasonUpdating
		if lvg.DeletionTimestamp != nil {
			reason = internal.ReasonTerminating
		}
		return true, r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, err.Error())
	}
	return false, r.wipeFreedPVs(ctx, vgName)
}

// rememberFreedPVs adds to what is remembered: a command refused because of another
// unfinished one must not displace its Physical Volumes.
func (r *Reconciler) rememberFreedPVs(vgName string, pvs []internal.PVData) {
	r.freedPVs.Store(vgName, append(r.freed(vgName), pvs...))
}

func (r *Reconciler) freed(vgName string) []internal.PVData {
	stored, _ := r.freedPVs.Load(vgName)
	pvs, _ := stored.([]internal.PVData)
	return slices.Clone(pvs)
}

// wipeFreedPVs finishes what deleteVGIfExist and reducePV could not: a disk with a
// label left on it, or one that udev still takes for LVM2_member, is not offered as a
// BlockDevice.
func (r *Reconciler) wipeFreedPVs(ctx context.Context, vgName string) error {
	freed := r.freed(vgName)
	if len(freed) == 0 {
		return nil
	}
	cached, _ := r.sdsCache.GetPVs()
	var (
		labelled, wiped []string
		left            []internal.PVData
	)
	for _, pv := range freed {
		i := slices.IndexFunc(cached, func(c internal.PVData) bool { return c.PVUuid == pv.PVUuid })
		switch {
		// Also a disk that is gone. It is not waited for: that could hold a deletion for
		// ever, and with the label left it comes back as an OrphanPhysicalVolume, free to use.
		case i < 0:
			wiped = append(wiped, pv.PVName)
		case cached[i].VGName == "":
			labelled = append(labelled, cached[i].PVName)
			left = append(left, pv)
		}
	}
	slices.Sort(labelled)
	labelled = slices.Compact(labelled)
	if len(labelled) == 0 {
		r.reprobeFreedDisks(ctx, wiped)
		r.freedPVs.Delete(vgName)
		return nil
	}

	command, err := r.commands.RemovePV(vgName, labelled)
	r.log.Debug(command)
	if errors.Is(err, utils.ErrLVMChangePending) {
		r.reprobeFreedDisks(ctx, wiped)
	} else {
		// A failed pvremove may have wiped some of the disks.
		r.reprobeFreedDisks(ctx, slices.Concat(wiped, labelled))
	}
	if err != nil {
		r.freedPVs.Store(vgName, left)
		return fmt.Errorf("unable to remove the Physical Volumes freed from VG %s: %w", vgName, err)
	}
	r.freedPVs.Delete(vgName)
	return nil
}

// reprobeFreedDisks runs udevadm for each disk on its own: given a path that is gone,
// it fails before it sends anything for the other paths.
func (r *Reconciler) reprobeFreedDisks(ctx context.Context, paths []string) {
	for _, path := range paths {
		r.triggerUdevForPaths(ctx, []string{path})
	}
}
