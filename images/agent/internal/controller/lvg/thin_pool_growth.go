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
	"reflect"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

func boundedPoolTarget(spec v1alpha1.LVMVolumeGroupThinPoolSpec, vgSize resource.Quantity, actual internal.LVData, extent resource.Quantity) (resource.Quantity, bool, error) {
	requested, err := utils.GetRequestedSizeFromString(spec.Size, vgSize)
	if err != nil {
		return resource.Quantity{}, false, err
	}
	requested, err = utils.AlignSizeToExtent(requested, extent)
	if err != nil {
		return resource.Quantity{}, false, err
	}
	chunk, err := quantityBytes(actual.ChunkSize)
	if err != nil || chunk == 0 {
		return resource.Quantity{}, false, fmt.Errorf("pool %s has no discovered chunk size", spec.Name)
	}
	maximum := bigQuantity(thinpool.AddressableSize(chunk))
	if requested.Cmp(*maximum) <= 0 {
		return requested, false, nil
	}
	pe, err := quantityBytes(extent)
	if err != nil || pe == 0 {
		return resource.Quantity{}, false, fmt.Errorf("invalid physical extent size")
	}
	capBytes, err := quantityBytes(*maximum)
	if err != nil {
		return resource.Quantity{}, false, err
	}
	capBytes -= capBytes % pe
	return *byteQuantity(capBytes), true, nil
}

func capacityMessage(name string, maximum resource.Quantity) string {
	return fmt.Sprintf("Thin pool %s cannot grow beyond its addressable maximum %s; create a new pool and move volumes", name, maximum.String())
}

// thinPoolCapacityMessage names the pools of group whose target is capped at
// their addressable maximum. vg is the Volume Group the reconcile sized the
// pools by, as LVM reported it after the commands of the pass; status.vgSize
// and the cache may still hold the group from before pvresize or vgextend, by
// which a pool that has just grown to its maximum is not capped yet. Without
// vg — no pass sized the pools — they are what there is.
func (r *Reconciler) thinPoolCapacityMessage(group *v1alpha1.LVMVolumeGroup, vg *internal.VGData) string {
	lvs, _ := r.sdsCache.PoolSnapshot()
	size := group.Status.VGSize
	if vg != nil {
		size = vg.VGSize
	} else {
		vg = r.sdsCache.FindVG(group.Spec.ActualVGNameOnTheNode)
	}
	var messages []string
	for _, spec := range group.Spec.ThinPools {
		for _, lv := range lvs {
			if lv.VGName != group.Spec.ActualVGNameOnTheNode || lv.LVName != spec.Name || !isThinPool(lv) {
				continue
			}
			target, capped, err := boundedPoolTarget(spec, size, lv, extentSizeForThinPoolAlign(group, vg))
			if err == nil && capped {
				messages = append(messages, capacityMessage(spec.Name, target))
			}
		}
	}
	return strings.Join(messages, "; ")
}

// reportUnappliedConfiguration writes VGConfigurationApplied=False for what
// the reconcile could not apply, and reports false when there is nothing to
// write. One condition carries one reason, so the file devices name it when
// they are part of the report; the message carries every part, so a thin pool
// at its addressable maximum does not hide an unapplied file device or the
// reverse.
//
// The retry backs off: a malformed entry, drift and a pool at its maximum all
// wait for a human, and an edit of the spec raises its own event. An entry the
// node could not bring up and a growth step waiting for a pool measurement can
// clear without one, so they are retried — on the no-progress schedule, because
// the same states also cover what will never clear by itself. See
// noProgressRequeueAfter.
//
// unplaced names the thin pools not created for lack of room, or while the
// group waits to be read again after a command (groupOutdated). They do not make
// the configuration unapplied on their own — the caller reports them with the
// applied condition — but when the condition is written here, its message
// carries them too, so they are not hidden by another report.
//
// vg is the Volume Group the reconcile sized the thin pools by, nil when it
// sized none (see thinPoolCapacityMessage).
func (r *Reconciler) reportUnappliedConfiguration(ctx context.Context, group *v1alpha1.LVMVolumeGroup, vg *internal.VGData, fileDevices, fileDeviceReason, unplaced string, retry bool) (time.Duration, bool, error) {
	capacity := r.thinPoolCapacityMessage(group, vg)
	if fileDevices == "" && capacity == "" {
		return 0, false, nil
	}
	var err error
	if capacity == "" {
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, group, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, fileDeviceReason, joinConditionMessage(fileDevices, unplaced))
	} else {
		reason, message := internal.ReasonThinPoolAddressLimit, capacity
		if fileDevices != "" {
			reason, message = fileDeviceReason, strings.TrimSpace(fileDevices)+" "+capacity
		}
		err = r.lvgCl.UpdateLVGConditionIfCurrent(ctx, group, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, joinConditionMessage(message, unplaced))
	}
	if err != nil {
		r.log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, group.Name), logger.Err(err))
		return r.requeueInterval(), true, err
	}
	if retry || capacity != "" {
		cause := fileDeviceReason
		if capacity != "" {
			cause = internal.ReasonThinPoolAddressLimit
		}
		return r.noProgressRequeueAfter(group, cause), true, nil
	}
	r.resetNoProgressRetries(group.Name)
	return 0, true, nil
}

// joinConditionMessage appends the thin pools not created for lack of room to
// the message of a condition.
func joinConditionMessage(message, unplaced string) string {
	if unplaced == "" {
		return message
	}
	if message == "" {
		return unplaced
	}
	return strings.TrimRight(strings.TrimSpace(message), ".;") + "; " + unplaced
}

func (r *Reconciler) authorizeThinPoolMutation(ctx context.Context, expected *v1alpha1.LVMVolumeGroup) error {
	var fresh v1alpha1.LVMVolumeGroup
	if err := r.cl.Get(ctx, client.ObjectKeyFromObject(expected), &fresh); err != nil {
		return err
	}
	if !repository.SameLVGIdentity(expected, &fresh, r.cfg.NodeName) || fresh.Generation != expected.Generation || !fresh.DeletionTimestamp.IsZero() || !reflect.DeepEqual(expected.Spec, fresh.Spec) {
		return fmt.Errorf("LVMVolumeGroup changed before thin pool mutation")
	}
	return nil
}

// markUpdating marks the group VGConfigurationApplied=False with the reason
// Updating right before an LVM command changes it, and only then. The update
// predicate drops every event of the group while the reason is Updating, and
// the write of Applied that ends the reconcile reads the group from the
// informer cache: when that cache has not seen Updating yet, the write finds
// nothing to change and is skipped, and the group stays Updating with no event
// left to wake it. A command between the two writes gives the cache its own
// duration to catch up, as every other step of the reconcile does; a pool that
// keeps its size, waits for a measurement or is not created for lack of room
// runs no command, so it writes nothing here.
func (r *Reconciler) markUpdating(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) error {
	if !isApplied(lvg) {
		return nil
	}
	err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonUpdating, "trying to apply the configuration")
	if err != nil {
		r.log.Error(fmt.Sprintf("unable to add the condition %s status False reason %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, internal.ReasonUpdating, lvg.Name), logger.Err(err))
	}
	return err
}

// poolEntries are the entries of spec.thinPools that name one pool, each with
// the allocation limit of the pool (poolAllocationLimits.entry). A legacy
// spec may name a pool twice; it is one physical pool, so its own cost in its
// turn is the largest of what its entries ask for.
func poolEntries(specs []v1alpha1.LVMVolumeGroupThinPoolSpec, name string) []v1alpha1.LVMVolumeGroupThinPoolSpec {
	limits := specAllocationLimits(specs)
	var entries []v1alpha1.LVMVolumeGroupThinPoolSpec
	for _, spec := range specs {
		if spec.Name == name {
			entries = append(entries, limits.entry(spec))
		}
	}
	return entries
}

// metadataGrowthRoom is the free space the metadata step of the growth of a
// pool with its data needs: the metadata grow to the target rounded up to
// whole extents, and the spare grows to cover the largest metadata of the
// group after the step, the larger of largest, the largest metadata of the
// pools of the group before it, and the target (thinpool.StepRoom, the rule
// the verdict and the division cost a step by). It is never below twice the
// growth, the bound this step has always been taken within; the division of
// the room among the steps of the extender (divideMetadataRoom) does not use
// it. Its callers pass a target no lower than current.
func metadataGrowthRoom(target, current, spare, largest uint64, extent resource.Quantity) uint64 {
	pe, err := quantityBytes(extent)
	if err != nil {
		pe = 0
	}
	return max(thinpool.StepRoom(target, current, spare, largest, pe), 2*(target-current))
}

// thinPoolGrowthDeferred is a growth the agent did not make because the pool
// cannot be trusted with a command yet: no measurement has been taken, the
// pool is measured unreadable or inactive, or its published status is not
// ready. Such a pool grows neither its metadata nor its data. It is also the data step not taken after a metadata step that
// exited 0 and left the metadata below its target. The pool reports that
// itself; the group is not failed over it, and the step is retried, since a
// new measurement raises no event.
//
// It also carries the thin pools not created because the Volume Group has no
// room for them yet, or because a command changed the group and it was not
// read since (groupOutdated). They are not in status.thinPools to report it
// on, so the group names them in the message of its condition. They are
// retried with backoff: space freed outside this reconcile, and the read of
// the group, need not raise an accepted event.
type thinPoolGrowthDeferred struct{ message, unplaced string }

func (e *thinPoolGrowthDeferred) Error() string {
	if e.message == "" {
		return e.unplaced
	}
	if e.unplaced == "" {
		return e.message
	}
	return e.message + "; " + e.unplaced
}

// metadataExtensionReserve is the free space the MetadataExtender needs now to
// grow the metadata of the thin pools of the Volume Group other than skip. It
// makes the division the extender makes on a pass (divideMetadataRoom) on the
// same figures — the latest pass and free, the free space this reconcile sees
// — over the pools of spec.thinPools, skip among them, and holds the shares of
// the other pools with the growth of the spare they need: what skip would get
// stays with it rather than going to the others. A pool outside spec takes no
// part and holds nothing. A pool the extender would not touch now holds
// nothing either: one whose step is not wanted (metadataStepWanted), and one
// whose metadata step is deferred — unmeasured, unreadable, inactive or not
// ready, the check of metadataMutationStatus metadataGrowthDeferral makes
// too, made here on the same pass. Such a pool may stay deferred for as long
// as its cause lasts, and its room held for that long would keep the other
// pools from growing for an extension that is not coming. A pool at least
// thinpool.MetadataCriticalPercent occupied whose verdict is not known because
// the group is outdated (internal.VGData.Outdated) holds no share either:
// while the group is outdated, and when it was so as the reserve was judged,
// no pool of it grows (metadataGrowthDeferral) or is created
// (reconcileThinPoolsIfNeeded).
//
// The division counts the occupancy alone: by the time this reconcile runs,
// the extender has taken the requests of snapshot admission. A step it has
// queued for one of them, for a pool whose occupancy alone does not want one,
// is held until it completes by the size it extends the metadata to
// (PoolStatusSource.PendingMetadataStep), so the growth of a neighbour does not take
// its room before the worker gets to it.
//
// The growth and creation of other pools leave the room of the remaining pools
// alone, but for what lvcreate itself may take of it for the metadata and the
// spare it sizes by itself, which is not known before it runs: running out of
// metadata fails the writes of the volumes of a pool that need a new chunk or
// go to a chunk shared with a snapshot, running short of requested size fails
// none. The pool skipped is the one growing: it takes its own metadata
// step itself, before its data (extendThinPoolWithReserve).
// Once the extender has taken a step in full, it wakes the reconcile of the
// group (MetadataExtender.Wake) on the first pass that has measured the pool
// after the step, so the room held for it is no longer held and goes to the
// pools that waited for it.
func (r *Reconciler) metadataExtensionReserve(group *v1alpha1.LVMVolumeGroup, skip string, free uint64) uint64 {
	pass := r.poolStatusSource.Figures.Latest()
	vgName := group.Spec.ActualVGNameOnTheNode
	vg := r.sdsCache.FindVG(vgName)
	extent, err := quantityBytes(extentSizeForThinPoolAlign(group, vg))
	if err != nil || extent == 0 {
		return 0
	}
	lvs, _ := r.sdsCache.PoolSnapshot()
	spare, largest := groupMetadataVolumes(vgName, lvs)
	var participants []metadataShareInput
	var names []string
	for _, spec := range group.Spec.ThinPools {
		if slices.Contains(names, spec.Name) {
			continue
		}
		names = append(names, spec.Name)
		key := thinpoolusage.PoolKey{VG: vgName, Pool: spec.Name}
		status, err := r.poolStatusSource.metadataMutationStatus(*group, pass, key, r.log)
		if err != nil {
			continue
		}
		if p, ok := metadataParticipant(*group, pass, key, status, 0); ok {
			participants = append(participants, p)
		}
	}
	shares := divideMetadataRoom(metadataShareGroup{free: free, extent: extent, spare: spare, largest: largest}, participants)
	held, top := uint64(0), uint64(0)
	for _, name := range names {
		if name == skip {
			continue
		}
		key := thinpoolusage.PoolKey{VG: vgName, Pool: name}
		current := observePool(key, lvs).metadata
		hold := shares.steps[name]
		if size := r.poolStatusSource.PendingMetadataStep(key); size > current {
			hold = max(hold, size-current)
		}
		if hold == 0 {
			continue
		}
		held += hold
		top = max(top, current+hold)
	}
	if held == 0 {
		return 0
	}
	return held + thinpool.SpareGrowth(spare, max(top, largest), extent)
}

// pendingMetadataStep is the metadata step the MetadataExtender wants for
// the pool now by its occupancy, judged on the same figures and by the same
// rule (metadataStepWanted): the metadata are at least
// thinpool.MetadataStepPercent occupied and below the LVM limit, and the
// pool is measured, readable, active and ready. It reports false for a pool
// the extender would not touch now. The step it reports is the whole of it,
// to the target of the budget, whether or not the room of the group fits it:
// the growth that takes it takes it whole or not at all. Its target, as the
// one of the extender (metadataParticipant), is of the metadata volume LVM
// records (physicalStep).
func (r *Reconciler) pendingMetadataStep(group v1alpha1.LVMVolumeGroup, pass thinpoolusage.Pass, key thinpoolusage.PoolKey) (thinpool.Budget, bool) {
	status, err := r.poolStatusSource.metadataMutationStatus(group, pass, key, r.log)
	if err != nil || status.MetadataVerdict == v1alpha1.ThinPoolMetadataVerdictUnknown {
		return thinpool.Budget{}, false
	}
	budget, err := metadataBudget(group, status)
	if err != nil || !metadataStepWanted(budget, false) {
		return thinpool.Budget{}, false
	}
	return physicalStep(budget, pass.Pools[key].Status.MetadataLVBytes), true
}

// metadataGrowthDeferral names why the growth of the pool has to wait, its
// metadata and its data alike, and what the pool waits for (until), or returns
// empty strings when the pool may be extended now. It waits while it is not
// fit for a command (metadataMutationStatus); metadataExtensionReserve makes
// the same check, so such a pool holds no room. It also waits while a command
// has changed its Volume Group and the group was not read since
// (internal.VGData.Outdated): the verdict of a pool from
// thinpool.MetadataCriticalPercent is not known then, and the reserve holds no
// share for a pool whose verdict is not known, nor does the growth take the
// metadata step of its own pool for it (pendingMetadataStep). Growing then
// would take, for good, the room of the steps the read is about to show
// wanted. The group is taken as outdated, too, when it was so as the reserve
// of the growth was judged (outdated, reconcileThinPoolsIfNeeded): a read
// that ends between the reserve and this check leaves the group current and
// the reserve without the steps of the pools it did not know. The read after
// the command (MetadataExtender.readUnread) or a scan started after it ends
// the wait; while a scan the agent gave up on still holds the vgs of the
// node, nothing reads the group, and nothing grows in it.
func (r *Reconciler) metadataGrowthDeferral(group v1alpha1.LVMVolumeGroup, key thinpoolusage.PoolKey, outdated bool) (reason, until string) {
	if _, err := r.poolStatusSource.metadataMutationStatus(group, r.poolStatusSource.Figures.Latest(), key, r.log); err != nil {
		return err.Error(), fmt.Sprintf("the agent has measured the pool readable and active and the pool is ready (%s)", err.Error())
	}
	if outdated || r.groupOutdated(key.VG) {
		return fmt.Sprintf("Volume Group %s is not read since a command changed it", key.VG), groupReadAgain
	}
	return "", ""
}

// groupReadAgain is what the growth and the creation of a thin pool wait for
// while a command has changed the Volume Group and it was not read since
// (Reconciler.groupOutdated).
const groupReadAgain = "the free space of the Volume Group is read again after a command that changed it"

// groupOutdated tells whether a command has changed the Volume Group vg and
// the cache has not read it since (internal.VGData.Outdated): the verdict of
// a pool of it from thinpool.MetadataCriticalPercent is not known then, unless
// a CriticalNotExtendable is kept for it, and the reserve of the metadata
// steps holds nothing for a pool whose verdict is not known
// (metadataExtensionReserve). Until the read no thin pool of the group grows
// (metadataGrowthDeferral), nor does the update create a pool of the spec
// (reconcileThinPoolsIfNeeded).
func (r *Reconciler) groupOutdated(vg string) bool {
	cached := r.sdsCache.FindVG(vg)
	return cached != nil && cached.Outdated
}

// extendThinPoolWithReserve grows one thin pool in its turn: its metadata to
// what the target needs first, then its data. The order is the same for a
// pool of any size — a percentage, the whole group, or an absolute size,
// whether below, at or above the Volume Group. A pool of a percentage size
// grows its data fully or as far as the room allows; a pool of an absolute
// size grows them fully or keeps its data size, unless it is the only pool of
// the group and reaches the whole group, which takes all that is left. Such
// a pool, fully or not at all, takes its metadata step only when its data fit
// after it: metadata do not shrink, and a step for data that never come would
// stay the size of their target.
//
// A pool whose state the agent cannot tell — no measurement yet, measured
// unreadable or inactive, or published not ready (metadataGrowthDeferral) —
// grows nothing, its data included, whether or not a metadata step is due:
// without a measurement the agent does not know what its metadata need, and
// growing the data of such a pool could leave its metadata short with
// nothing left to extend them from. Nor does a pool of a Volume Group a
// command changed and that was not read since: the metadata steps its room
// is held for are not known then (metadataGrowthDeferral). The growth waits
// for a later round (thinPoolGrowthDeferred).
//
// The metadata step covers the larger of the allocation limit and existing
// allocations at the target size, and at least the target of the
// MetadataExtender when it wants a step for them on this pass
// (pendingMetadataStep: at least 50% occupied), whole: the growth takes that
// target or keeps its size, it does not take a share of it. Below 50% the
// metadata step covers what the target size needs alone. Running out of
// metadata fails the writes of the volumes of the pool that need a new chunk
// or go to a chunk shared with a snapshot, running short of requested size
// fails none, so the metadata take their room before the data take theirs: a
// pool on the whole Volume Group would otherwise take every free extent and
// leave the extender nothing to extend from, and an absolute size may reach
// the group too, or leave no room once the other pools have taken theirs. The
// pool on the whole group still takes all that is left after the step.
//
// vg is the Volume Group as LVM reports it after the commands of this
// reconcile (observeVG): its size tells a pool on the whole group, and its
// free space is the room for the steps. held is the part of that free space
// the metadata of the other pools needs now (metadataExtensionReserve), which
// this pool does not take, and outdated is whether the group was outdated when
// held was judged: the growth then waits (metadataGrowthDeferral), as it does
// while the group is outdated. budget, when the group has other pools, is the
// pool's own physical cost; the pools after it in spec.thinPools are not
// reserved for. A step that does not fit is not made: the pool keeps its size
// and reports the shortfall, and the group stays in service. The group is
// marked Updating only right before a command (markUpdating).
func (r *Reconciler) extendThinPoolWithReserve(ctx context.Context, group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, actual internal.LVData, target resource.Quantity, budget *poolPhysicalBudget, vg internal.VGData, held uint64, outdated bool) error {
	if err := r.authorizeThinPoolMutation(ctx, group); err != nil {
		return err
	}
	free, err := quantityBytes(vg.VGFree)
	if err != nil {
		return err
	}
	available := free - min(free, held)
	key := thinpoolusage.PoolKey{VG: group.Spec.ActualVGNameOnTheNode, Pool: spec.Name}
	if reason, until := r.metadataGrowthDeferral(*group, key, outdated); reason != "" {
		// The pool says why it waits: a pool waiting only for a
		// measurement is ready, and nothing else in its status would
		// explain why it stays below its size.
		r.setGrowthDeferral(group, spec, vg, target, growthDeferralMessage(spec.Name, actual.LVSize, target, until))
		return &thinPoolGrowthDeferred{message: fmt.Sprintf("thin pool %s: %s", key.Pool, reason)}
	}
	// The wait is over: its message goes, whatever comes of the growth now.
	// A shortfall recorded below replaces it anyway, but an absolute pool
	// whose command fails, or whose metadata step falls short, records none.
	r.retireGrowthDeferral(group, spec)
	reserve := uint64(0)
	percentage := strings.HasSuffix(spec.Size, "%")
	// The metadata step takes the limit of the pool, that of its last entry
	// (poolAllocationLimits.entry); spec stays the entry as it is in the spec
	// for the reasons the pool waits.
	ratio, err := thinpool.AllocationRatio(allocationLimits(*group).of(spec.Name))
	if err != nil {
		return err
	}
	chunk, err := quantityBytes(actual.ChunkSize)
	if err != nil || chunk == 0 {
		return fmt.Errorf("missing chunk size for pool %s", spec.Name)
	}
	bytes, err := quantityBytes(target)
	if err != nil {
		return err
	}
	pass := r.poolStatusSource.Figures.Latest()
	lvs, _ := r.sdsCache.PoolSnapshot()
	desired, err := growthMetadataRequired(key.VG, key.Pool, bytes, chunk, ratio, lvs, pass)
	if err != nil {
		return err
	}
	if step, ok := r.pendingMetadataStep(*group, r.poolStatusSource.Figures.Latest(), key); ok {
		desired = max(desired, step.Target)
	}
	current := uint64(0)
	name := strings.Trim(actual.MetadataLv, "[]")
	if name == "" {
		name = spec.Name + "_tmeta"
	}
	spare := uint64(0)
	for _, lv := range lvs {
		if lv.VGName == key.VG && strings.Trim(lv.LVName, "[]") == name {
			current, err = quantityBytes(lv.LVSize)
			if err != nil {
				return err
			}
		}
		if lv.VGName == key.VG && strings.HasSuffix(strings.Trim(lv.LVName, "[]"), "_pmspare") {
			size, sizeErr := quantityBytes(lv.LVSize)
			if sizeErr != nil {
				return sizeErr
			}
			spare = max(spare, size)
		}
	}
	if current == 0 {
		return fmt.Errorf("missing metadata volume for pool %s", spec.Name)
	}
	if desired <= current {
		// The target of the data asks for no metadata step now: a
		// shortfall of the metadata an earlier step left is not wanted any
		// more. A spare it left short is (retireUnwantedGrowthMetadataIssue).
		r.poolStatusSource.retireUnwantedGrowthMetadataIssue(key)
	}
	// Only the one pool of the spec grows on the whole group; a pool next to
	// others grows by its size: a percentage one as far as the room allows,
	// an absolute one fully or not at all.
	full := poolTakesWholeGroup(group) && target.Cmp(vg.VGSize) >= 0
	// An absolute pool that does not take the whole group grows its data
	// fully or not at all, and LVM never shrinks metadata: a metadata step
	// for a target its data do not reach would stay that size for good. Its
	// step is therefore taken only when the data of the target fit after it.
	whole := !percentage && !full
	stepped := false
	if desired > current {
		if budget != nil {
			// A percentage pool checks its metadata step alone: its data
			// come after it and grow as far as the room left allows. An
			// absolute pool checks its whole cost, data included. Both
			// count the metadata at the step this growth takes, which may
			// be more than the target of the data asks for
			// (pendingMetadataStep), with the spare under it.
			step := budget.withMetadata(key.Pool, desired)
			if !whole {
				step = step.withoutData(key.Pool)
			}
			cost, costErr := step.cost()
			if costErr != nil {
				return costErr
			}
			// A step that does not fit what is left to this pool leaves it
			// at its size, the same deficit as a group without room.
			if cost > available {
				r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its size: growing metadata from %d to %d bytes needs %d bytes with what comes with it (the data of an absolute size), %d bytes are free in the Volume Group and %d of them are held for the metadata of the other thin pools", key.VG, key.Pool, current, desired, cost, free, held))
				r.recordGrowthShortage(group, spec, vg, target, reservedGrowthMessage(group, spec.Name, actual.LVSize, target))
				return nil
			}
		}
		// The metadata grow by delta in whole extents, and the spare grows to
		// the largest metadata of the group after the step, whichever pool
		// they are of: LVM grows it so on a step of any pool. Without that
		// room the pool keeps its size: growing data alone would leave
		// metadata further below what the allocation limit requires, or take
		// the room their occupancy needs. This is a capacity deficit,
		// published with the pool's figures, not a failure of the group.
		_, largest := groupMetadataVolumes(key.VG, lvs)
		need := metadataGrowthRoom(desired, current, spare, largest, extentSizeForThinPoolAlign(group, &vg))
		if whole && budget == nil {
			// Alone in the group an absolute pool has no budget to check
			// its data by: they are added to the room of the step here.
			actualBytes, sizeErr := quantityBytes(actual.LVSize)
			if sizeErr != nil {
				return sizeErr
			}
			need += bytes - min(bytes, actualBytes)
		}
		if available < need {
			r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its size: growing metadata from %d to %d bytes needs %d bytes free in the Volume Group with what comes with it (the data of an absolute size alone in the group), %d bytes are free and %d of them are held for the metadata of the other thin pools", key.VG, key.Pool, current, desired, need, free, held))
			r.recordGrowthShortage(group, spec, vg, target, reservedGrowthMessage(group, spec.Name, actual.LVSize, target))
			return nil
		}
		if err := r.markUpdating(ctx, group); err != nil {
			return err
		}
		_, commandErr := r.commands.ExtendThinPoolMetadata(ctx, key.VG, key.Pool, desired)
		// Whatever came of it, a request of snapshot admission measured
		// before the step does not count (PoolStatusSource.stepEnds).
		r.poolStatusSource.recordStepEnd(key, time.Now())
		if unfinishedPoolCommand(commandErr) {
			r.metrics.ThinPoolMetadataExtension(key.VG, key.Pool, "unknown")
			return commandErr
		}
		lvs, readErr := r.readPoolGroup(ctx, key.VG)
		message := metadataReadbackIssue(lvs, key, desired)
		if readErr != nil {
			message = readErr.Error()
		}
		result := "success"
		if message != "" {
			result = "incomplete"
		}
		if readErr != nil {
			result = "readback_error"
		}
		if commandErr != nil {
			result = "command_error"
			message = appendPoolMessage(message, commandErr.Error())
		}
		if metadataExtensionOutcome(commandErr, readErr, lvs, key, desired) == extensionSucceeded {
			reportMetadataExtension(r.log, r.recorder, group, key, current, observePool(key, lvs).metadata)
		}
		r.metrics.ThinPoolMetadataExtension(key.VG, key.Pool, result)
		r.poolStatusSource.recordGrowthMetadataIssue(key, vg.VGUUID, desired, message, readErr == nil && observePool(key, lvs).metadata >= desired)
		if readErr != nil {
			return readErr
		}
		r.recordDataShortage(group, spec, vg, target, lvs)
		if errors.Is(commandErr, utils.ErrInsufficientSpace) {
			// LVM found no room for the metadata or its spare: a shortage
			// of capacity, recorded on the pool, not a failure.
			r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its size: LVM found no room to grow its metadata to %d bytes: %v", key.VG, key.Pool, desired, commandErr))
			r.recordGrowthShortage(group, spec, vg, target, refusedGrowthMessage(spec.Name, actual.LVSize, target))
			return nil
		}
		if commandErr != nil {
			return commandErr
		}
		if message != "" {
			// lvextend exited 0 and the metadata are still below the
			// target. Growing the data now would leave them further below
			// what the allocation limit requires, and a pool on the whole
			// group would take every extent the next step needs. The pool
			// keeps its data size and reports the shortfall recorded
			// above; the step is retried on a later round.
			r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its data size: %s", key.VG, key.Pool, message))
			return &thinPoolGrowthDeferred{message: fmt.Sprintf("thin pool %s: %s", key.Pool, message)}
		}
		found := false
		for _, lv := range lvs {
			if lv.VGName == key.VG && lv.LVName == key.Pool && isThinPool(lv) {
				actual = lv
				found = true
			}
		}
		if !found {
			return fmt.Errorf("missing thin pool %s after metadata reservation", key.Pool)
		}
		stepped = true
	}
	if budget != nil {
		lvs, _ := r.sdsCache.PoolSnapshot()
		pending, budgetErr := pendingPoolPhysicalBudget(key.VG, poolEntries(group.Spec.ThinPools, spec.Name), vg.VGSize, *byteQuantity(budget.extent), lvs, pass)
		if budgetErr != nil {
			return budgetErr
		}
		budget = &pending
		if percentage {
			// The data command may implicitly grow the mapping metadata even
			// when what the allocation limit asks for at a low limit was
			// smaller; that growth is held back from the data.
			pool := pending.pools[key.Pool]
			pool.data = 0
			pending.pools[key.Pool] = pool
			reserve, budgetErr = pending.cost()
			if budgetErr != nil {
				return budgetErr
			}
		}
	}
	dataTarget := target.DeepCopy()
	if percentage && !full {
		// Read VG free space after metadata readback. Requested deltas cannot
		// account for PE rounding, an existing larger spare, or other LV growth.
		// This uses the same non-signalling scan executor as discovery.
		observed, err := r.observeVG(ctx, internal.VGData{VGName: key.VG, VGUUID: actual.VGUuid})
		if err != nil {
			return err
		}
		free, err := quantityBytes(observed.VGFree)
		if err != nil {
			return err
		}
		// The implicit metadata growth of this pool and what the metadata of
		// the other pools needs now are not the data's to take. With less
		// free space than that, the data keeps its size and the shortfall is
		// recorded below, as when the group is full.
		reserve += held
		if free < reserve {
			r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its data size: %d bytes are held for metadata, %d bytes are free in the Volume Group", key.VG, key.Pool, reserve, free))
		}
		free -= min(free, reserve)
		available := actual.LVSize.DeepCopy()
		available.Add(*byteQuantity(free))
		pe := extentSizeForThinPoolAlign(group, &observed)
		size, err := quantityBytes(available)
		if err != nil {
			return err
		}
		extent, err := quantityBytes(pe)
		if err != nil || extent == 0 {
			return fmt.Errorf("invalid extent size")
		}
		size -= size % extent
		if dataTarget.Cmp(*byteQuantity(size)) > 0 {
			dataTarget = *byteQuantity(size)
		}
	}
	if percentage && !full && dataTarget.Cmp(actual.LVSize) <= 0 {
		lvs, _ := r.sdsCache.PoolSnapshot()
		r.recordDataShortage(group, spec, vg, target, lvs)
		return nil
	}
	if !percentage && budget != nil {
		cost, costErr := budget.cost()
		if costErr != nil {
			return costErr
		}
		if stepped {
			// The metadata step took its room: the data are checked against
			// what LVM reports free after it, not against the free space
			// from before it.
			observed, observeErr := r.observeVG(ctx, internal.VGData{VGName: key.VG, VGUUID: actual.VGUuid})
			if observeErr != nil {
				return observeErr
			}
			free, err = quantityBytes(observed.VGFree)
			if err != nil {
				return err
			}
			available = free - min(free, held)
		}
		// An absolute extension that does not fit what is left to this pool
		// is not made: the pool keeps its size and reports the shortfall,
		// and the group stays in service.
		if cost > available {
			r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its size: growing it to %s needs %d bytes, %d bytes are free in the Volume Group and %d of them are held for the metadata of the other thin pools", key.VG, key.Pool, target.String(), cost, free, held))
			r.setDataShortage(group, spec, vg, target, reservedGrowthMessage(group, spec.Name, actual.LVSize, target))
			return nil
		}
		r.setDataShortage(group, spec, vg, target, "")
	}
	if err := r.authorizeThinPoolMutation(ctx, group); err != nil {
		return err
	}
	if err := r.markUpdating(ctx, group); err != nil {
		return err
	}
	start := time.Now()
	_, commandErr := r.commands.GrowThinPool(ctx, key.VG, key.Pool, dataTarget.Value(), full)
	// LVM grows the metadata with the data when its estimate of the metadata
	// of the new size is more than they have: a request of snapshot admission
	// measured before the command does not count either
	// (PoolStatusSource.stepEnds).
	r.poolStatusSource.recordStepEnd(key, time.Now())
	r.metrics.UtilsCommandsDuration(ReconcilerName, "lvextend").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvextend").Inc()
	if commandErr != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvextend").Inc()
	}
	if unfinishedPoolCommand(commandErr) {
		return commandErr
	}
	lvs, readErr := r.readPoolGroup(ctx, key.VG)
	if readErr != nil {
		return readErr
	}
	r.recordDataShortage(group, spec, vg, target, lvs)
	if errors.Is(commandErr, utils.ErrInsufficientSpace) {
		// LVM found no room for the growth: a shortage of capacity, recorded
		// on the pool, not a failure of the group.
		r.log.Warn(fmt.Sprintf("thin pool %s/%s keeps its size: LVM found no room to grow it to %s: %v", key.VG, key.Pool, dataTarget.String(), commandErr))
		if !percentage {
			size := actual.LVSize
			for _, lv := range lvs {
				if lv.VGName == key.VG && lv.LVName == key.Pool && isThinPool(lv) {
					size = lv.LVSize
				}
			}
			r.setDataShortage(group, spec, vg, target, refusedGrowthMessage(spec.Name, size, target))
		}
		return nil
	}
	if commandErr != nil {
		return commandErr
	}
	if !percentage {
		r.setDataShortage(group, spec, vg, target, "")
	}
	return nil
}

// recordDataShortage records the shortfall of a percentage pool below target,
// the size the reconcile chose for it in the Volume Group vg, or retires the
// record once lvs show the pool at the target.
func (r *Reconciler) recordDataShortage(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, target resource.Quantity, lvs []internal.LVData) {
	if !strings.HasSuffix(spec.Size, "%") {
		return
	}
	message := ""
	if strings.HasSuffix(spec.Size, "%") && spec.Size != "100%" {
		for _, lv := range lvs {
			if lv.VGName == group.Spec.ActualVGNameOnTheNode && lv.LVName == spec.Name && lv.LVSize.Cmp(target) < 0 {
				message = dataShortageMessage(group, spec.Name, lv.LVSize, target)
			}
		}
	}
	r.setDataShortage(group, spec, vg, target, message)
}

// recordGrowthShortage records why a pool keeps its size below target, the
// size the reconcile chose for it in the Volume Group vg: a pool of a
// percentage size by the shortfall of its data (recordDataShortage), a pool of
// an absolute size by message. A pool of the whole group has no requested size
// to fall short of, whether its size is 100% or an absolute one reaching the
// group: like a pool of 100%, it records no shortfall of its data, and what
// its metadata lack is published with its metadata budget.
func (r *Reconciler) recordGrowthShortage(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, target resource.Quantity, message string) {
	if strings.HasSuffix(spec.Size, "%") {
		lvs, _ := r.sdsCache.PoolSnapshot()
		r.recordDataShortage(group, spec, vg, target, lvs)
		return
	}
	if poolTakesWholeGroup(group) && target.Cmp(vg.VGSize) >= 0 {
		message = ""
	}
	r.setDataShortage(group, spec, vg, target, message)
}

// setGrowthDeferral records why the growth of a pool waits for a later round
// (thinPoolGrowthDeferred) in place of a shortfall recorded for it: the pool is
// below target, the size the reconcile chose for it in the Volume Group vg, and
// the record is published and retired as a shortfall is, and also by the first
// round that finds the pool fit to grow (retireGrowthDeferral).
func (r *Reconciler) setGrowthDeferral(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, target resource.Quantity, message string) {
	r.poolStatusSource.SetGrowthDeferral(group, spec, vg, target, message)
}

// retireGrowthDeferral retires the record of a deferred growth of the pool,
// leaving a shortfall recorded for it in place.
func (r *Reconciler) retireGrowthDeferral(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec) {
	r.poolStatusSource.retireGrowthDeferral(group, spec)
}

// setDataShortage records why a pool stays below target, the size the
// reconcile chose for it in the Volume Group vg, or retires the record when
// message is empty.
func (r *Reconciler) setDataShortage(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, target resource.Quantity, message string) {
	r.poolStatusSource.SetDataShortage(group, spec, vg, target, message)
}

// readPoolGroup reads the volumes of the Volume Group vg after a command and
// stores them in the cache with when they were read, so a scan that read the
// group before the command does not bring back what the command changed
// (cache.Cache.StoreVGLogicalVolumesReadAt).
//
// The commands of a growth and of a creation put the volumes read after them
// into the cache, not the row of the group they read (observeVG), and do not
// mark the group outdated (cache.Cache.MarkVGOutdated) as a command of the
// MetadataExtender does: until a scan started after them is stored, the cache
// keeps the free space from before them, more than there is. The error this
// leaves goes one way only. The room the growth held for the other pools was
// judged on a read of its own (observeVG), so their shares stand; the
// verdict, the division of the extender and snapshot admission may count
// room that is gone: a step sized past the room is refused by LVM for want of
// it, a step that fits the room and not the growth of the spare after it is
// taken with the spare left as it was (metadataReadbackIssue), and either way
// the extender then marks the group outdated and reads it again, so the next
// pass divides what is free. Marking the group here, with nothing to
// read it again, would leave it outdated, and every pool of it waiting to
// grow, for as long as no scan comes.
func (r *Reconciler) readPoolGroup(ctx context.Context, vg string) ([]internal.LVData, error) {
	readAt := time.Now()
	lvs, _, _, err := r.commands.GetVGLogicalVolumes(ctx, vg)
	if err == nil {
		r.sdsCache.StoreVGLogicalVolumesReadAt(vg, lvs, readAt)
	}
	return lvs, err
}

// dataShortageMessage names what a percentage pool stays short of. In a group
// of several pools the free space is shared in the order of spec.thinPools and
// the metadata the other pools need now is held back, so the message says so:
// the free space of the Volume Group alone does not explain the shortfall
// there.
func dataShortageMessage(group *v1alpha1.LVMVolumeGroup, name string, actual, target resource.Quantity) string {
	if len(group.Spec.ThinPools) > 1 {
		return fmt.Sprintf("Thin pool %s data growth reached %s, below requested %s after reserving metadata; the thin pools of the group share free space in the order of spec.thinPools, and the metadata the others need now is held back; give the Volume Group more space", name, actual.String(), target.String())
	}
	return fmt.Sprintf("Thin pool %s data growth reached %s, below requested %s after reserving metadata; give the Volume Group more space", name, actual.String(), target.String())
}

// reservedGrowthMessage names what a pool of an absolute size stays short of:
// its extension, with the metadata it needs, does not fit in what the Volume
// Group has left when its turn comes. In a group of several pools the free
// space is shared and the metadata of the others is held back, so the message
// says so, as dataShortageMessage does.
func reservedGrowthMessage(group *v1alpha1.LVMVolumeGroup, name string, actual, target resource.Quantity) string {
	if len(group.Spec.ThinPools) > 1 {
		return fmt.Sprintf("Thin pool %s stays at %s, below requested %s: its growth and the metadata it needs do not fit in the free space of the Volume Group; the thin pools of the group share it in the order of spec.thinPools, and the metadata the others need now is held back; give the Volume Group more space", name, actual.String(), target.String())
	}
	return fmt.Sprintf("Thin pool %s stays at %s, below requested %s: its growth and the metadata it needs do not fit in the free space of the Volume Group; give the Volume Group more space", name, actual.String(), target.String())
}

// growthDeferralMessage names why a pool stays below target: the agent does
// not grow a pool whose state or whose room it cannot tell
// (metadataGrowthDeferral), and until is what it waits for.
func growthDeferralMessage(name string, actual, target resource.Quantity, until string) string {
	return fmt.Sprintf("Thin pool %s stays at %s, below requested %s: its growth waits until %s", name, actual.String(), target.String(), until)
}

// refusedGrowthMessage names what a pool of an absolute size stays short of
// when LVM itself found no room for its extension.
func refusedGrowthMessage(name string, actual, target resource.Quantity) string {
	return fmt.Sprintf("Thin pool %s stays at %s, below requested %s: LVM found no room for its growth in the Volume Group; give the Volume Group more space", name, actual.String(), target.String())
}

// poolCreationShortageMessage names a thin pool of the spec not created yet
// because the Volume Group has no room for it when its turn comes. It goes to
// the condition of the group: the pool is not in status.thinPools yet.
func poolCreationShortageMessage(name string, need, available uint64) string {
	return fmt.Sprintf("thin pool %s is not created yet: it needs %s, the Volume Group has %s free for it; the thin pools of the group share free space in the order of spec.thinPools, and the metadata the others need now is held back; give the Volume Group more space", name, byteQuantity(need).String(), byteQuantity(available).String())
}

// poolCreationWaitMessage names a thin pool of the spec not created yet
// because a command changed the Volume Group and it was not read since
// (Reconciler.groupOutdated). It goes to the condition of the group: the pool
// is not in status.thinPools yet.
func poolCreationWaitMessage(name string) string {
	return fmt.Sprintf("thin pool %s is not created yet: its creation waits until %s", name, groupReadAgain)
}

// poolCreationRefusedMessage names a thin pool of the spec LVM found no room
// to create.
func poolCreationRefusedMessage(name string) string {
	return fmt.Sprintf("thin pool %s is not created yet: LVM found no room for it in the Volume Group; give the Volume Group more space", name)
}
