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

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// thinPoolDiscardsOnFileDevices is the discard mode of every thin pool in a
// Volume Group with file devices.
const thinPoolDiscardsOnFileDevices = "nopassdown"

// keepFileDevicesBacked keeps the space of every file device on this node
// reserved, once per discovery pass. A backing file is created fully allocated,
// and the module's guarantee — the space is there when a volume writes — rests
// on it staying that way. Discard breaks it: passed down through a thin pool
// (passdown, LVM's default) or straight through a linear volume, it reaches the
// loop device, which punches a hole into the file. A later write into that hole
// needs a new block from the node's filesystem, and if there is none the loop
// device fails the write under the Volume Group.
//
// Three things, each idempotent and each cheap when there is nothing to do:
//
//   - every thin pool of a Volume Group with file devices is switched to
//     --discards nopassdown, so the pool reuses what its volumes free and keeps
//     it from the loop device. In a Volume Group that also has disks this stops
//     discard from reaching the disks as well; the guarantee for the file
//     devices takes precedence.
//   - the loop device of every file device gets discard_max_bytes = 0, which
//     stops discard from thick volumes on the kernels that honour it.
//   - every hole a backing file has anyway — from before this pass existed, or
//     from a kernel that ignores the knob above — is allocated again.
//
// It runs in the discovery loop rather than in the reconciler because the
// reconciler only runs on changes to the resource, and none of the above is
// one. Failures are logged and left for the next pass; what is still unbacked
// is returned per file device for the metrics.
//
// What it acts on is what is on the node, not what the spec asks for: the file
// devices recorded in status.nodes[] for this node. An entry removed from the
// spec while its Physical Volume is still in the Volume Group (FileDeviceDrift)
// keeps serving data and keeps being looked after. The thin pools are touched
// only in the Volume Group the LVMVolumeGroup actually owns — same UUID as in
// its status and tagged with its name — so a different Volume Group that took
// the name is left alone.
func (d *Discoverer) keepFileDevicesBacked(ctx context.Context, lvgs map[string]v1alpha1.LVMVolumeGroup) []monitoring.FileDeviceBacking {
	log := d.log.Named("keepFileDevicesBacked")
	var backing []monitoring.FileDeviceBacking

	for _, lvg := range lvgs {
		if lvg.DeletionTimestamp != nil {
			continue
		}
		vgName := lvg.Spec.ActualVGNameOnTheNode

		var fileDevices []v1alpha1.LVMVolumeGroupFileDevice
		for _, n := range lvg.Status.Nodes {
			if n.Name != d.cfg.NodeName {
				continue
			}
			for _, fd := range n.FileDevices {
				if fd.Name == "" || !utils.IsManagedFileDevicePath(fd.FilePath, lvg.Name) {
					continue
				}
				fileDevices = append(fileDevices, fd)
			}
		}
		if len(fileDevices) == 0 {
			continue
		}

		if vg, ok := d.ownedVG(&lvg); ok {
			d.keepThinPoolsFromPassingDiscardDown(ctx, &lvg, vg)
		} else {
			log.Debug(fmt.Sprintf("not changing the thin pools of %s for the LVMVolumeGroup %s: the cache has no Volume Group with its UUID %q and tag", vgName, lvg.Name, lvg.Status.VGUuid))
		}

		for _, fd := range fileDevices {
			if err := ctx.Err(); err != nil {
				return backing
			}
			filePath := fd.FilePath

			loopDev, err := utils.RunWithTimeout(ctx, d.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
				cmd, existing, err := d.commands.FindLoopDeviceByFile(ctx, filePath)
				d.log.Debug(cmd)
				return existing, err
			})
			if err != nil {
				log.Warn(fmt.Sprintf("unable to find the loop device of %s: %v", filePath, err))
			} else if loopDev != "" {
				if changed, err := d.commands.DisableLoopDiscard(ctx, loopDev); err != nil {
					log.Debug(fmt.Sprintf("unable to disable discard on %s: %v", loopDev, err))
				} else if changed {
					log.Info(fmt.Sprintf("disabled discard on %s (backing file %s)", loopDev, filePath))
				}
			}

			fill, err := utils.RunWithTimeout(ctx, d.cfg.CmdDeadlineDuration, func(ctx context.Context) (internal.HoleFill, error) {
				return d.commands.FillFileHoles(ctx, filePath)
			})
			if fill.UnbackedBefore > 0 {
				log.Info(fmt.Sprintf("%s had %d bytes not backed by the filesystem; %d remain", filePath, fill.UnbackedBefore, fill.UnbackedAfter))
			}
			if err != nil {
				log.Warn(fmt.Sprintf("unable to fill the holes of %s; the space it promises to the LVMVolumeGroup %s is not reserved: %v", filePath, lvg.Name, err))
			}
			if !fill.Measured {
				// Nothing reliable to publish: leave the previous sample standing.
				continue
			}
			backing = append(backing, monitoring.FileDeviceBacking{
				LVGName:       lvg.Name,
				VGName:        vgName,
				FileDevice:    fd.Name,
				UnbackedBytes: fill.UnbackedAfter,
			})
		}
	}
	return backing
}

// ownedVG returns the Volume Group the cache has for lvg, provided it is the one
// lvg owns: the UUID recorded in lvg's status and the tag naming lvg. A Volume
// Group that only shares the name is not returned.
func (d *Discoverer) ownedVG(lvg *v1alpha1.LVMVolumeGroup) (internal.VGData, bool) {
	if lvg.Status.VGUuid == "" {
		return internal.VGData{}, false
	}
	vgs, _ := d.sdsCache.GetVGs()
	for _, vg := range vgs {
		if vg.VGName == lvg.Spec.ActualVGNameOnTheNode &&
			vg.VGUUID == lvg.Status.VGUuid &&
			utils.HasTag(vg.VGTags, internal.LVMVolumeGroupTag+"="+lvg.Name) {
			return vg, true
		}
	}
	return internal.VGData{}, false
}

// keepThinPoolsFromPassingDiscardDown switches every thin pool of vg that still
// passes discard down to the backing devices to nopassdown.
func (d *Discoverer) keepThinPoolsFromPassingDiscardDown(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, vg internal.VGData) {
	vgName := vg.VGName
	lvs, _ := d.sdsCache.GetLVs()
	for _, lv := range lvs {
		if lv.VGUuid != vg.VGUUID || lv.VGName != vgName || !utils.IsLVThinPool(lv.LVAttr) {
			continue
		}
		if lv.Discards == "" || lv.Discards == thinPoolDiscardsOnFileDevices {
			continue
		}
		cmd, err := utils.RunWithTimeout(ctx, d.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
			return d.commands.SetThinPoolDiscards(ctx, vgName, lv.LVName, thinPoolDiscardsOnFileDevices)
		})
		d.log.Debug(cmd)
		if err != nil {
			d.log.Warn(fmt.Sprintf("unable to switch the thin pool %s/%s of the LVMVolumeGroup %s from --discards %s to %s: %v",
				vgName, lv.LVName, lvg.Name, lv.Discards, thinPoolDiscardsOnFileDevices, err))
			continue
		}
		d.log.Info(fmt.Sprintf("switched the thin pool %s/%s of the LVMVolumeGroup %s from --discards %s to %s, so discard stops at the pool instead of punching holes into its backing files",
			vgName, lv.LVName, lvg.Name, lv.Discards, thinPoolDiscardsOnFileDevices))
	}
}
