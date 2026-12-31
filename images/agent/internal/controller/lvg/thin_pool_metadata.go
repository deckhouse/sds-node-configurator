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
	"math/big"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// planPoolCreation tells whether a thin pool of a size of its own, not
// created yet, fits when its turn in spec.thinPools comes, with the space it
// needs. free is the space the Volume Group has for it: the pools before it in
// the spec have already taken theirs, and the caller holds back what the
// metadata of the other pools needs now. The pools after it are not reserved
// for: space is shared in the order of the spec, and a later pool gets what
// the earlier ones leave.
//
// The pool needs the room of its data alone. The chunk and the metadata of a
// pool are LVM's to choose as lvcreate creates it, so the budget of its
// metadata is not known before it is created and does not decide whether it
// is: once created, its metadata grow towards the budget as far as the group
// has room (Reconciler.growCreatedPoolMetadata), and what does not fit is a
// deficit of the pool, not a pool left uncreated. What lvcreate takes besides
// the data, the metadata LVM sizes by default and the growth of the spare
// (pmspare) to them, is not known before either: lvcreate refuses a pool it
// has no room for, and that pool is not created, a shortage of capacity
// rather than a failure. A pool of the whole group is not planned here: it is
// created from what the group has (Reconciler.createThinPool).
func planPoolCreation(vgName string, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vgSize, extent resource.Quantity, free uint64, lvs []internal.LVData) (uint64, bool, error) {
	budget, err := pendingPoolPhysicalBudget(vgName, []v1alpha1.LVMVolumeGroupThinPoolSpec{spec}, vgSize, extent, lvs)
	if err != nil {
		return 0, false, err
	}
	if pool, found := budget.pools[spec.Name]; !found || !pool.newPool {
		return 0, false, fmt.Errorf("thin pool %s already exists", spec.Name)
	}
	need, err := budget.cost()
	if err != nil {
		return 0, false, err
	}
	return need, need <= free, nil
}

// poolTakesWholeGroup reports whether a thin pool of the group whose size
// reaches the Volume Group is made a pool of the whole group: created on the
// free space of the group and then taking the rest of it with lvextend -l
// 100%VG (Reconciler.createThinPool), and grown with lvextend -l 100%VG. Only
// the one pool of spec.thinPools is. The validation rejects a pool of the whole group next to
// other pools, but it measures the group by its devices, which are larger than
// the group LVM reports by the metadata of their PVs; a pool between the two
// is an ordinary pool next to others. It is created and grown by its size, and
// what does not fit is a shortfall: 100%FREE and 100%VG would hand it whatever
// the other pools leave.
func poolTakesWholeGroup(group *v1alpha1.LVMVolumeGroup) bool {
	return len(group.Spec.ThinPools) == 1
}

// observePoolCreation prevents the next command from spending a guessed delta:
// LVM may round metadata, reuse a larger spare, or leave a partial result.
func (r *Reconciler) observePoolCreation(ctx context.Context, vg internal.VGData) (internal.VGData, []internal.LVData, error) {
	lvs, err := r.readPoolGroup(ctx, vg.VGName)
	if err != nil {
		return vg, nil, err
	}
	observed, err := r.observeVG(ctx, vg)
	if err != nil {
		return vg, nil, err
	}
	for _, lv := range lvs {
		if lv.VGName == vg.VGName && lv.VGUuid != "" && observed.VGUUID != "" && lv.VGUuid != observed.VGUUID {
			return vg, nil, fmt.Errorf("inconsistent volume group identity after thin pool creation")
		}
	}
	return observed, lvs, nil
}

// observeVG reads the Volume Group from LVM with vgs, past the cache: the
// cache is refreshed only by the scanner, after a udev event or 30 seconds
// without one, and does not see what the commands of this reconcile did to the
// group until then — writing LVM metadata to a loop device may raise no event
// at all. A group of the same name with another UUID, or two of them, is not
// the group the caller had.
func (r *Reconciler) observeVG(ctx context.Context, vg internal.VGData) (internal.VGData, error) {
	readCtx, cancel := context.WithTimeout(ctx, r.cfg.CmdDeadlineDuration)
	defer cancel()
	vgs, _, _, err := r.commands.GetAllVGs(readCtx)
	if err != nil {
		return vg, err
	}
	var observed *internal.VGData
	for i := range vgs {
		if vgs[i].VGName != vg.VGName {
			continue
		}
		if observed != nil || (vg.VGUUID != "" && vg.VGUUID != vgs[i].VGUUID) {
			return vg, fmt.Errorf("ambiguous or replaced volume group %s", vg.VGName)
		}
		observed = &vgs[i]
	}
	if observed == nil {
		return vg, fmt.Errorf("missing volume group %s", vg.VGName)
	}
	return *observed, nil
}

func unfinishedPoolCommand(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, utils.ErrCommandStillRunning) || errors.Is(err, utils.ErrScanStillRunning) || errors.Is(err, utils.ErrLVMChangePending)
}

func containsCreatedPool(lvs []internal.LVData, vg, pool string) bool {
	count := 0
	for _, lv := range lvs {
		if lv.VGName == vg && lv.LVName == pool && isThinPool(lv) {
			count++
		}
	}
	return count == 1
}

// poolPhysicalCost describes additional LV allocation from the observed state.
// metadata is the final physical tmeta size; current is already allocated.
// data is mandatory (creation or absolute growth). preferredData retains the
// percentage target increment, which may remain short after mandatory costs.
// A pool not created yet (newPool) costs its data alone: its metadata are
// LVM's to size as it creates it (planPoolCreation).
type poolPhysicalCost struct {
	spec                    v1alpha1.LVMVolumeGroupThinPoolSpec
	data, metadata, current uint64
	preferredData           uint64
	newPool                 bool
}

// poolPhysicalBudget is the physical cost of the pools of a budget, with the
// spare (pmspare) of the Volume Group and largest, the largest metadata of
// its thin pools as the listing has them (groupMetadataVolumes).
type poolPhysicalBudget struct {
	extent, spare, largest uint64
	pools                  map[string]poolPhysicalCost
}

func (b poolPhysicalBudget) round(n uint64) uint64 {
	return (n + b.extent - 1) / b.extent * b.extent
}

// requiredSpare is the size the spare reaches with the pools of the budget.
// On a step of the metadata of an existing pool — an lvextend that names
// them, or that grows them along with the data — LVM grows it, never
// shrinking it, to the largest metadata of the group after the step,
// whatever the pool (thinpool.SpareGrowth). Existing pools with no such step
// are still charged the spare up to their own metadata, which LVM does not
// grow it to then: an upper bound. A pool not created yet charges none: the
// metadata lvcreate gives it, and the spare it grows to them, are not known
// before it runs (planPoolCreation).
func (b poolPhysicalBudget) requiredSpare() uint64 {
	top, stepped := uint64(0), false
	for _, pool := range b.pools {
		top = max(top, pool.metadata)
		stepped = stepped || pool.metadata > pool.current
	}
	if stepped {
		top = max(top, b.largest)
	}
	return b.spare + thinpool.SpareGrowth(b.spare, top, b.extent)
}

// cost charges mandatory data/tmeta increments and only the growth of the shared
// spare (requiredSpare). The same calculation serves creation planning and growth guards.
func (b poolPhysicalBudget) cost() (uint64, error) {
	cost := new(big.Int).SetUint64(b.requiredSpare() - b.spare)
	for _, pool := range b.pools {
		cost.Add(cost, new(big.Int).SetUint64(pool.data))
		cost.Add(cost, new(big.Int).SetUint64(pool.metadata-pool.current))
	}
	if !cost.IsUint64() {
		return 0, fmt.Errorf("thin pool physical budget overflows")
	}
	return cost.Uint64(), nil
}

// withMetadata is the budget with the metadata of pool grown to at least
// metadata, in whole extents: the step a growth takes when the occupancy asks
// for more than the target of its data does.
func (b poolPhysicalBudget) withMetadata(pool string, metadata uint64) poolPhysicalBudget {
	pools := maps.Clone(b.pools)
	cost := pools[pool]
	cost.metadata = max(cost.metadata, b.round(metadata))
	pools[pool] = cost
	b.pools = pools
	return b
}

// withoutData is the budget with no data growth for pool: the cost of its
// metadata step alone, which comes before its data.
func (b poolPhysicalBudget) withoutData(pool string) poolPhysicalBudget {
	pools := make(map[string]poolPhysicalCost, len(b.pools))
	for name, cost := range b.pools {
		if name == pool {
			cost.data = 0
		}
		pools[name] = cost
	}
	b.pools = pools
	return b
}

// The optional pass supplies measured charges for write-protected volumes;
// without a measurement their declared sizes are charged, as in publication.
func pendingPoolPhysicalBudget(vgName string, specs []v1alpha1.LVMVolumeGroupThinPoolSpec, vgSize, extent resource.Quantity, lvs []internal.LVData, passes ...thinpoolusage.Pass) (poolPhysicalBudget, error) {
	b := poolPhysicalBudget{pools: make(map[string]poolPhysicalCost)}
	var pass thinpoolusage.Pass
	if len(passes) > 0 {
		pass = passes[0]
	}
	pe, err := quantityBytes(extent)
	if err != nil || pe == 0 {
		return b, fmt.Errorf("invalid physical extent size")
	}
	b.extent = pe
	existing := observedThinPools(vgName, lvs)
	_, b.largest = groupMetadataVolumes(vgName, lvs)
	metadata := make(map[string]uint64)
	for _, lv := range lvs {
		if lv.VGName != vgName {
			continue
		}
		n, sizeErr := quantityBytes(lv.LVSize)
		if sizeErr != nil {
			return b, sizeErr
		}
		name := strings.Trim(lv.LVName, "[]")
		metadata[name] = n
		if strings.HasSuffix(name, "_pmspare") {
			b.spare = max(b.spare, n)
		}
	}
	for _, spec := range specs {
		actual, found := existing[spec.Name]
		if !found {
			q, sizeErr := utils.GetRequestedSizeFromString(spec.Size, vgSize)
			if sizeErr != nil {
				return b, sizeErr
			}
			q, sizeErr = utils.AlignSizeToExtent(q, extent)
			if sizeErr != nil {
				return b, sizeErr
			}
			data, sizeErr := quantityBytes(q)
			if sizeErr != nil {
				return b, sizeErr
			}
			pool := b.pools[spec.Name]
			b.pools[spec.Name] = poolPhysicalCost{spec: spec, data: max(pool.data, data), newPool: true}
			continue
		}
		requested, requestErr := utils.GetRequestedSizeFromString(spec.Size, vgSize)
		if requestErr != nil {
			return b, requestErr
		}
		requested, requestErr = utils.AlignSizeToExtent(requested, extent)
		if requestErr != nil {
			return b, requestErr
		}
		if requested.Cmp(actual.LVSize) <= 0 {
			continue
		}
		q, _, targetErr := boundedPoolTarget(spec, vgSize, actual, extent)
		if targetErr != nil {
			return b, targetErr
		}
		if q.Cmp(actual.LVSize) <= 0 {
			continue
		}
		target, sizeErr := quantityBytes(q)
		if sizeErr != nil {
			return b, sizeErr
		}
		current := metadata[strings.Trim(actual.MetadataLv, "[]")]
		if actual.MetadataLv == "" {
			current = metadata[spec.Name+"_tmeta"]
		}
		if current == 0 {
			return b, fmt.Errorf("missing physical metadata budget for pool %s", spec.Name)
		}
		chunk, chunkErr := quantityBytes(actual.ChunkSize)
		if chunkErr != nil || chunk == 0 {
			return b, fmt.Errorf("missing chunk size for pool %s", spec.Name)
		}
		// Growth first requests the metadata the allocation limit and existing
		// allocations require at the bounded future target, and
		// its data command can still grow the mapping metadata implicitly to
		// their floor at a low limit.
		desired := thinpool.ClampMetadata(new(big.Int).SetUint64(lvmPoolMetadataEstimate(target, chunk)))
		limit := spec.AllocationLimit
		if limit == "" {
			limit = internal.AllocationLimitDefaultValue
		}
		ratio, ratioErr := thinpool.AllocationRatio(limit)
		if ratioErr != nil {
			return b, ratioErr
		}
		required, requiredErr := growthMetadataRequired(vgName, spec.Name, target, chunk, ratio, lvs, pass)
		if requiredErr != nil {
			return b, requiredErr
		}
		desired = max(desired, required)
		pool := b.pools[spec.Name]
		pool.spec = spec
		if strings.HasSuffix(spec.Size, "%") {
			pool.preferredData = max(pool.preferredData, uint64(q.Value()-actual.LVSize.Value()))
		} else {
			pool.data = max(pool.data, uint64(q.Value()-actual.LVSize.Value()))
		}
		pool.current = current
		pool.metadata = max(pool.metadata, b.round(max(current, desired)))
		b.pools[spec.Name] = pool
	}
	return b, nil
}

// growthMetadataRequired covers the larger of the future allocation budget and
// existing promises, plus mapping the future data size. Charges follow pool
// publication: measured write-protected volumes count at occupied size, all
// other volumes at declared size. The sum stays unbounded before clamping.
func growthMetadataRequired(vg, pool string, target, chunk uint64, limit *big.Rat, lvs []internal.LVData, pass thinpoolusage.Pass) (uint64, error) {
	allocated := new(big.Int)
	for _, lv := range lvs {
		if lv.VGName != vg || lv.PoolName != pool {
			continue
		}
		charge, err := utils.ThinVolumeCharge(pass, lv)
		if err != nil {
			return 0, err
		}
		allocated.Add(allocated, new(big.Int).SetUint64(charge))
	}
	ratio := thinpool.EffectiveRatio(limit, allocated, target)
	return thinpool.ClampMetadata(thinpool.RequiredMetadata(target, chunk, ratio)), nil
}

func lvmPoolMetadataEstimate(pool, chunk uint64) uint64 {
	return new(big.Int).Quo(new(big.Int).Add(new(big.Int).Mul(new(big.Int).SetUint64(pool), big.NewInt(64)), new(big.Int).SetUint64(chunk-1)), new(big.Int).SetUint64(chunk)).Uint64()
}

func observedThinPools(vg string, lvs []internal.LVData) map[string]internal.LVData {
	pools := make(map[string]internal.LVData, len(lvs))
	for _, lv := range lvs {
		if isThinPool(lv) && lv.VGName == vg {
			pools[lv.LVName] = lv
		}
	}
	return pools
}
