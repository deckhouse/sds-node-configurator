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
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// smallestChunk is the smallest chunk of a thin pool LVM accepts. The budget
// of the metadata falls as the chunk grows, so the budget at this chunk is the
// largest a pool of a size can be given, whatever chunk LVM picks.
const smallestChunk = uint64(64) << 10

// thinPoolCreation is what the creation of one thin pool of the spec came to.
type thinPoolCreation struct {
	// cmd is the lvcreate that ran.
	cmd string
	// vg and lvs are the Volume Group and its volumes as LVM listed them
	// after the last command of the creation, when read is true.
	vg   internal.VGData
	lvs  []internal.LVData
	read bool
	// created is a pool lvcreate created, the listing after it showing it.
	created bool
	// refused is a pool LVM found no room for: it is not created.
	refused bool
	// failed is an error of a command the volumes were read after: the pool
	// is reported, and the pools after it are tried.
	failed error
	// unconfirmed names a metadata step whose read shows its volumes below
	// the size it was sent with although the command exited 0 and said
	// nothing of the room: what came of it is not known, and the pool on the
	// whole group does not take the rest of the group after it.
	unconfirmed string
}

// createThinPool creates the thin pool of spec, when its turn in
// spec.thinPools comes, as lvcreate run by hand creates it: with neither a
// chunk nor a size of its metadata, so that LVM chooses them from lvm.conf of
// the node, the profile of the group and the hints of the device. The caller has authorized
// the command (authorizeThinPoolMutation) and, on the update, written the
// condition Updating (markUpdating).
//
// The steps are:
//
//  1. lvcreate, which tags the pool with the group (declaredThinPoolTag).
//     A pool of a size of its own is created at its size. The pool
//     of the whole group (the one pool of the spec, of a size that reaches the
//     group) is created at the free space of the group that held does not
//     keep, less the room the metadata step of its growth from no metadata
//     takes at the smallest chunk (wholeGroupReserve), or with -l 100%FREE
//     when no data are left after that room.
//  2. The group is read, and the metadata grow to the budget the chunk LVM
//     chose asks for (growCreatedPoolMetadata).
//  3. The pool of the whole group takes the rest of the group with lvextend
//     -l 100%VG, unless what came of step 2 is not known.
//
// size is the size of the pool aligned to extent, vg and lvs the group and
// its volumes as the caller knows them, and held the room the metadata of the
// other pools of the spec needs now (metadataExtensionReserve), judged before
// the creation: step 2 does not take it. A creation that does not finish
// (unfinishedPoolCommand) and a read after a command that fails stop the pass
// with that error; the pools after this one are not tried, the room left to
// them being unknown.
func (r *Reconciler) createThinPool(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, size, extent resource.Quantity, vg internal.VGData, lvs []internal.LVData, held uint64, observeRefusal bool) (thinPoolCreation, error) {
	creation := thinPoolCreation{vg: vg, lvs: lvs}
	vgName := lvg.Spec.ActualVGNameOnTheNode
	whole := poolTakesWholeGroup(lvg) && size.Cmp(vg.VGSize) >= 0
	start := time.Now()
	var err error
	if whole {
		data, fits, reserveErr := r.wholeGroupPoolData(lvg, spec, vg, lvs, extent, held)
		if reserveErr != nil {
			return creation, reserveErr
		}
		if fits {
			creation.cmd, err = r.commands.CreateThinPool(ctx, spec.Name, vgName, lvg.Name, int64(data))
		} else {
			creation.cmd, err = r.commands.CreateThinPoolFullVGSpace(ctx, spec.Name, vgName, lvg.Name)
		}
	} else {
		creation.cmd, err = r.commands.CreateThinPool(ctx, spec.Name, vgName, lvg.Name, size.Value())
	}
	r.metrics.UtilsCommandsDuration(ReconcilerName, "lvcreate").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvcreate").Inc()
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvcreate").Inc()
	}
	if unfinishedPoolCommand(err) {
		return creation, err
	}
	refused := errors.Is(err, utils.ErrInsufficientSpace)
	if refused && !observeRefusal {
		creation.refused = true
		return creation, nil
	}
	// What the command left is read rather than guessed: LVM chose the
	// chunk and the metadata, may have grown the spare, or left a partial
	// result.
	if err := r.readCreation(ctx, &creation); err != nil {
		return creation, err
	}
	if refused {
		creation.refused = true
		return creation, nil
	}
	if err != nil {
		creation.failed = err
		return creation, nil
	}
	if !containsCreatedPool(creation.lvs, creation.vg.VGName, spec.Name) {
		return creation, fmt.Errorf("missing thin pool %s after creation", spec.Name)
	}
	creation.created = true
	proceed, err := r.growCreatedPoolMetadata(ctx, lvg, spec, &creation, held)
	if err != nil || !proceed || !whole {
		return creation, err
	}
	return creation, r.takeTheWholeGroup(ctx, lvg, spec, &creation)
}

// readCreation reads the group and its volumes after a command of the
// creation into creation (observePoolCreation).
func (r *Reconciler) readCreation(ctx context.Context, creation *thinPoolCreation) error {
	vg, lvs, err := r.observePoolCreation(ctx, creation.vg)
	if err != nil {
		return err
	}
	creation.vg, creation.lvs, creation.read = vg, lvs, true
	return nil
}

// wholeGroupReserve is the room the pool of the whole group leaves free when
// it is created, for its metadata to grow into after: the room the metadata
// step of its growth (metadataGrowthRoom) takes from no metadata to the
// budget of the target of its growth at the smallest chunk. That target is
// the one the growth gives the pool (boundedPoolTarget), the size of the group
// for 100%, more than the group for an absolute size past it; the budget at
// the smallest chunk is the largest any chunk LVM picks gives it, never above
// the LVM limit. With no other thin pool in the group it is the metadata and
// the spare (pmspare) of that budget, each in whole extents; with a pool
// outside the spec it covers the growth of the spare to its metadata as well,
// so that the growth finishes a creation broken off after this step
// whatever metadata lvcreate chose.
func wholeGroupReserve(lvg *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, lvs []internal.LVData, extent resource.Quantity, pass thinpoolusage.Pass) (uint64, error) {
	target, err := createdPoolMetadataTarget(lvg, spec, vg, internal.LVData{ChunkSize: *byteQuantity(smallestChunk)}, lvs, extent, pass)
	if err != nil {
		return 0, err
	}
	spare, largest := groupMetadataVolumes(vg.VGName, lvs)
	return metadataGrowthRoom(target, 0, spare, largest, extent), nil
}

// wholeGroupPoolData is the size of the data the pool of the whole group is
// created with: the free space of the group that held does not keep, less the
// reserve of its metadata (wholeGroupReserve). fits is false when no data are
// left after the reserve; the pool then takes all the free space, as lvcreate
// -l 100%FREE gives it. The size is in whole extents, so that LVM rounding it
// up does not take an extent of the reserve.
func (r *Reconciler) wholeGroupPoolData(lvg *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, lvs []internal.LVData, extent resource.Quantity, held uint64) (uint64, bool, error) {
	free, err := quantityBytes(vg.VGFree)
	if err != nil {
		return 0, false, err
	}
	reserve, err := wholeGroupReserve(lvg, spec, vg, lvs, extent, r.poolStatusSource.Figures.Latest())
	if err != nil {
		return 0, false, err
	}
	pe, err := quantityBytes(extent)
	if err != nil || pe == 0 {
		return 0, false, fmt.Errorf("invalid extent size")
	}
	free -= min(free, held)
	if free <= reserve {
		return 0, false, nil
	}
	data := free - reserve
	data -= data % pe
	return data, data > 0, nil
}

// createdPoolMetadataTarget is the metadata the pool of spec needs at the
// target its growth gives it (boundedPoolTarget, at the chunk of created) by
// the allocation limit of the pool, that of its last entry
// (poolAllocationLimits.of), and by its volumes: the target the metadata
// step of its growth takes it to (growthMetadataRequired), never above the
// LVM limit. A requirement past that limit is not a target of a command; it
// stays a deficit of the pool, published as such.
func createdPoolMetadataTarget(lvg *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, created internal.LVData, lvs []internal.LVData, extent resource.Quantity, pass thinpoolusage.Pass) (uint64, error) {
	target, _, err := boundedPoolTarget(spec, vg.VGSize, created, extent)
	if err != nil {
		return 0, err
	}
	bytes, err := quantityBytes(target)
	if err != nil {
		return 0, err
	}
	chunk, err := quantityBytes(created.ChunkSize)
	if err != nil || chunk == 0 {
		return 0, fmt.Errorf("missing chunk size for pool %s", spec.Name)
	}
	ratio, err := thinpool.AllocationRatio(allocationLimits(*lvg).of(spec.Name))
	if err != nil {
		return 0, err
	}
	return growthMetadataRequired(vg.VGName, spec.Name, bytes, chunk, ratio, lvs, pass)
}

// metadataStepWithin is the size a metadata step from current towards target
// is sent with when the room it takes (thinpool.StepRoom, the growth of the
// spare to the largest metadata of the group after it included) has to fit
// available: target when it fits, otherwise the largest whole number of
// extents above current that fits. fits is false when not one extent does.
func metadataStepWithin(target, current, spare, largest, extent, available uint64) (uint64, bool) {
	if thinpool.StepRoom(target, current, spare, largest, extent) <= available {
		return target, true
	}
	if extent == 0 || target <= current {
		return 0, false
	}
	room := func(extents uint64) uint64 {
		return thinpool.StepRoom(current+extents*extent, current, spare, largest, extent)
	}
	// The step of the last whole extent below target; target itself does
	// not fit.
	most := (target - current - 1) / extent
	if most == 0 || room(1) > available {
		return 0, false
	}
	low, high := uint64(1), most
	for low < high {
		middle := low + (high-low+1)/2
		if room(middle) <= available {
			low = middle
		} else {
			high = middle - 1
		}
	}
	return current + low*extent, true
}

// growCreatedPoolMetadata grows the metadata of the pool just created to the
// target its growth gives them (createdPoolMetadataTarget) at the chunk LVM
// chose, read from the listing after the creation. It is a step of the
// creation, not of the MetadataExtender: neither the occupancy of the pool,
// which a pool without volumes does not have, nor the division of the room
// among the pools decides it; the metadata LVM sized lower than the target
// decide it. The step does not take the room held for the metadata of the
// other pools of the spec (held), judged before the creation and not judged
// again: a command of the extender between the two leaves the group outdated,
// and a reserve judged then would hold nothing for a pool from 80%. When the
// target does not fit the rest of the free space, the metadata grow by the
// whole extents that do, and the rest is a deficit of the pool; when not one
// extent fits, there is no command, and the whole of it is.
//
// What came of the command is read from the listing after it, before what
// the command answered: a read that fails stops the pass, whatever the
// command said. The read decides whether the command was carried out — the
// metadata at least at the size it was sent with, and the spare covering the
// largest metadata of the group (metadataReadbackIssue), the growth LVM gives
// the spare on a step of any pool — and the deficit below the target is a
// matter of its own. A refusal for want of room, and a spare left short that
// LVM reports with exit 0, are a shortage: the pool keeps the metadata it
// has, and the creation goes on. A listing below the size sent, after exit 0
// with no word of the room, tells nothing: it is unconfirmed, and the creation
// stops there. Any other refusal is reported for the pool.
//
// It reports whether the creation may go on to its next step. A deficit of
// the metadata the step leaves is published with the metadata budget of the
// pool; a spare left short is named in the message of the pool, as the
// metadata step of a growth names it.
//
// No step of the creation marks the group outdated, as no step of a growth
// does (readPoolGroup): until a scan, the cache keeps the free space from
// before lvcreate, more than there is, and a pool not measured yet is judged
// on it — no deficit of the room is published for the pool until then, a pool
// measured below 50% publishes its deficit as below_threshold, and one past
// the limit of LVM as lvm_limit, whatever the room. The room another command
// takes between the read after lvcreate and this step is the room of that
// command alone: the step is sized by the read, and LVM refuses it, or takes
// it with the spare left short, when the room is no longer there.
func (r *Reconciler) growCreatedPoolMetadata(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, creation *thinPoolCreation, held uint64) (bool, error) {
	key := thinpoolusage.PoolKey{VG: creation.vg.VGName, Pool: spec.Name}
	extent := extentSizeForThinPoolAlign(lvg, &creation.vg)
	var created internal.LVData
	for _, lv := range creation.lvs {
		if lv.VGName == key.VG && lv.LVName == key.Pool && isThinPool(lv) {
			created = lv
		}
	}
	target, err := createdPoolMetadataTarget(lvg, spec, creation.vg, created, creation.lvs, extent, r.poolStatusSource.Figures.Latest())
	if err != nil {
		return false, err
	}
	current := observePool(key, creation.lvs).metadata
	if current == 0 {
		return false, fmt.Errorf("missing metadata volume for pool %s", spec.Name)
	}
	if target <= current {
		return true, nil
	}
	free, err := quantityBytes(creation.vg.VGFree)
	if err != nil {
		return false, err
	}
	pe, err := quantityBytes(extent)
	if err != nil || pe == 0 {
		return false, fmt.Errorf("invalid extent size")
	}
	spare, largest := groupMetadataVolumes(key.VG, creation.lvs)
	available := free - min(free, held)
	size, fits := metadataStepWithin(target, current, spare, largest, pe, available)
	if !fits {
		r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps the %d bytes of metadata LVM created it with, below its target of %d bytes: %d bytes are free in the Volume Group and %d of them are held for the metadata of the other thin pools", key.VG, key.Pool, current, target, free, held))
		return true, nil
	}
	if size < target {
		r.log.Warn(fmt.Sprintf("thin pool %s/%s grows its metadata to %d bytes, below its target of %d bytes: %d bytes are free in the Volume Group and %d of them are held for the metadata of the other thin pools", key.VG, key.Pool, size, target, free, held))
	}
	_, commandErr := r.commands.ExtendThinPoolMetadata(ctx, key.VG, key.Pool, size)
	if unfinishedPoolCommand(commandErr) {
		r.metrics.ThinPoolMetadataExtension(key.VG, key.Pool, "unknown")
		return false, commandErr
	}
	readErr := r.readCreation(ctx, creation)
	message := metadataReadbackIssue(creation.lvs, key, size)
	result := "success"
	if message != "" {
		result = "incomplete"
	}
	if readErr != nil {
		message, result = readErr.Error(), "readback_error"
	}
	if commandErr != nil {
		result = "command_error"
		message = appendPoolMessage(message, commandErr.Error())
	}
	if readErr == nil && metadataExtensionOutcome(commandErr, nil, creation.lvs, key, size) == extensionSucceeded {
		reportMetadataExtension(r.log, r.recorder, lvg, key, current, observePool(key, creation.lvs).metadata)
	}
	r.metrics.ThinPoolMetadataExtension(key.VG, key.Pool, result)
	r.poolStatusSource.recordGrowthMetadataIssue(key, creation.vg.VGUUID, size, message, readErr == nil && observePool(key, creation.lvs).metadata >= size)
	if readErr != nil {
		return false, readErr
	}
	if errors.Is(commandErr, utils.ErrInsufficientSpace) {
		r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps a metadata deficit: LVM found no room to grow its metadata to %d bytes or the spare with them: %v", key.VG, key.Pool, size, commandErr))
		return true, nil
	}
	if commandErr != nil {
		creation.failed = commandErr
		return false, nil
	}
	if message != "" {
		r.log.Warn(fmt.Sprintf("thin pool %s/%s: %s", key.VG, key.Pool, message))
		creation.unconfirmed = fmt.Sprintf("thin pool %s: %s", key.Pool, message)
		return false, nil
	}
	return true, nil
}

// takeTheWholeGroup grows the data of the pool of the whole group over the
// rest of the group after its metadata step, up to the addressable size at
// the chunk LVM chose. A refusal for want of room leaves the pool as it is, a pool of the
// whole group having no requested size to fall short of.
func (r *Reconciler) takeTheWholeGroup(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, creation *thinPoolCreation) error {
	key := thinpoolusage.PoolKey{VG: lvg.Spec.ActualVGNameOnTheNode, Pool: spec.Name}
	var actual internal.LVData
	for _, lv := range creation.lvs {
		if lv.VGName == key.VG && lv.LVName == key.Pool && isThinPool(lv) {
			actual = lv
		}
	}
	target, bounded, err := boundedPoolTarget(spec, creation.vg.VGSize, actual, extentSizeForThinPoolAlign(lvg, &creation.vg))
	if err != nil {
		return err
	}
	var size int64
	if bounded && target.Cmp(creation.vg.VGSize) < 0 {
		if target.Cmp(actual.LVSize) <= 0 {
			return nil
		}
		size = target.Value()
	}
	start := time.Now()
	_, commandErr := r.commands.GrowThinPool(ctx, key.VG, key.Pool, size, size == 0)
	r.metrics.UtilsCommandsDuration(ReconcilerName, "lvextend").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvextend").Inc()
	if commandErr != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvextend").Inc()
	}
	if unfinishedPoolCommand(commandErr) {
		return commandErr
	}
	if err := r.readCreation(ctx, creation); err != nil {
		return err
	}
	if errors.Is(commandErr, utils.ErrInsufficientSpace) {
		r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its size: LVM found no room to grow it over the Volume Group: %v", key.VG, key.Pool, commandErr))
		return nil
	}
	creation.failed = commandErr
	return nil
}
