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
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

func TestReviewOtherPoolMetadataReserveCoversExtentRounding(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{
		{Name: "growing", Size: "100Gi", AllocationLimit: "150%"},
		{Name: "short", Size: "204804Mi", AllocationLimit: "150%"},
	}
	f := newQueueFixture(t, specs, map[string][2]uint64{"growing": {10 * queueGi, 128 * queueMi}, "short": {200*queueGi + 4*queueMi, 128 * queueMi}}, 128*queueMi, 90*queueGi+548*queueMi)
	// short is past 50% occupied, so its step is wanted; growing is not.
	measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": "5 1/32768 0/16384 - rw discard_passdown queue_if_no_space - 1", "short": "5 20000/32768 0/16384 - rw discard_passdown queue_if_no_space - 1"})
	// A large-chunk data pool needs no new tmeta or spare for this growth.
	f.lvs[f.index("growing")].ChunkSize = resource.MustParse("1Gi")
	f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
	pass := f.r.poolStatusSource.Figures.Latest()
	b, ok := f.r.pendingMetadataStep(*f.group, pass, thinpoolusage.PoolKey{VG: "vg", Pool: "short"})
	require.True(t, ok)
	held := f.r.metadataExtensionReserve(f.group, "growing", f.free)
	// The step of short to its target, which is not a whole number of
	// extents above its 128 MiB, is rounded down to whole extents, as the
	// extender sizes it, and the spare grows with it to the same size.
	step := (b.Target - 128*queueMi) / (4 * queueMi) * (4 * queueMi)
	need := thinpool.StepRoom(128*queueMi+step, 128*queueMi, 128*queueMi, 128*queueMi, 4*queueMi)
	t.Logf("target=%d step=%d held=%d metadata+spare need=%d", b.Target, step, held, need)
	require.NotZero(t, b.Target%(4*queueMi), "the target must not be a whole number of extents for the test to tell anything")
	f.reconcile()
	require.Equal(t, 128*queueMi, uint64(f.lvs[f.index("[lvol0_pmspare]")].LVSize.Value()), "shared spare did not grow with the data")
	t.Logf("actual VG free after data growth=%d; the step of short needs=%d", f.free, need)
	require.GreaterOrEqual(t, f.free, need, "the growth leaves the room of the step the extender takes")
	require.Equal(t, need, held, "the reserve is the step the extender takes and the spare under it")
	require.Equal(t, 544*queueMi, held, "272 MiB of metadata and 272 MiB of spare")
}

func TestReviewPhysicalBudgetPreservesReadOnlyCharges(t *testing.T) {
	for _, measured := range []bool{false, true} {
		t.Run(map[bool]string{false: "unmeasured_declared", true: "measured_occupied"}[measured], func(t *testing.T) {
			lvs := []internal.LVData{
				{VGName: "vg", VGUuid: "uuid", LVName: "a", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[a_tmeta]"},
				{VGName: "vg", VGUuid: "uuid", LVName: "[a_tmeta]", LVSize: resource.MustParse("128Mi")},
				{VGName: "vg", VGUuid: "uuid", LVName: "snapshot", LVUuid: "snapshot-uuid", PoolName: "a", LVAttr: "Vri-a-tz--", LVSize: resource.MustParse("10Ti")},
			}
			pass := thinpoolusage.Pass{}
			want := 5632 * queueMi
			if measured {
				used := 64 * queueMi
				pass.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{{VG: "vg", Pool: "a"}: {Active: true, Volumes: map[string]thinpoolusage.Volume{"snapshot": {LV: lvs[2], UsedBytes: &used}}}}
				want = 1536 * queueMi
			}
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "2Ti", AllocationLimit: "100%"}}
			budget, err := pendingPoolPhysicalBudget("vg", specs, resource.MustParse("4Ti"), resource.MustParse("4Mi"), lvs, pass)
			require.NoError(t, err)
			require.Equal(t, want, budget.pools["a"].metadata)
		})
	}
}

func TestReviewGrowthReservesMetadataForExistingOverAllocation(t *testing.T) {
	spec := v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: "100%", AllocationLimit: "100%"}
	oldMetadata := 5376 * queueMi // (64*10Ti + 32*1Ti) / 128Ki = 5.25Gi.
	f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{spec}, map[string][2]uint64{"a": {queueTi, oldMetadata}}, oldMetadata, 1536*queueGi-2*oldMetadata)
	f.lvs[f.index("a")].ChunkSize = resource.MustParse("128Ki")
	f.lvs = append(f.lvs, internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "volume", PoolName: "a", LVAttr: "Vwi-a-tz--", LVSize: resource.MustParse("10Ti")})
	f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
	measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": "5 1/1376256 0/16384 - rw discard_passdown queue_if_no_space - 1"})
	before, err := f.r.poolStatusSource.PoolStatus(*f.group, f.r.poolStatusSource.Figures.Latest(), "a", logger.NewNop())
	require.NoError(t, err)
	require.Equal(t, int64(10*queueTi), before.AllocatedSize.Value())
	b, err := metadataBudget(*f.group, before)
	require.NoError(t, err)
	require.False(t, b.Below, "old metadata is sufficient for the old data and existing volumes")
	// lvextend -l 100%VG takes all that is free (lvmState).
	f.reconcile()
	allocated := before.AllocatedSize.DeepCopy()
	total, _ := quantityBytes(allocated)
	actualData, _ := quantityBytes(f.lvs[f.index("a")].LVSize)
	ratio, _ := thinpool.AllocationRatio("100%")
	required := thinpool.RequiredMetadata(actualData, 128<<10, thinpool.EffectiveRatio(ratio, new(big.Int).SetUint64(total), actualData))
	t.Logf("metadata steps=%d; tmeta=%s required after growth=%s VG free=%d", f.metadata["a"], f.lvs[f.index("[a_tmeta]")].LVSize.String(), required.String(), f.free)
	require.Equal(t, 1, f.grows["a"], "the data grow by one lvextend -l 100%VG")
	require.Positive(t, f.metadata["a"], "growth must cover existing allocation plus the mapping of the new data before consuming all VG free")
	require.GreaterOrEqual(t, uint64(f.lvs[f.index("[a_tmeta]")].LVSize.Value()), thinpool.ClampMetadata(required))
}
func TestReviewPhysicalBudgetCoversExistingAllocations(t *testing.T) {
	for _, tc := range []struct {
		name, allocated string
		metadata        uint64
	}{
		{"below_limit", "1Ti", 1536 * queueMi},
		{"at_limit", "2Ti", 1536 * queueMi},
		{"above_limit", "10Ti", 5632 * queueMi},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lvs := []internal.LVData{
				{VGName: "vg", VGUuid: "uuid", LVName: "a", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[a_tmeta]"},
				{VGName: "vg", VGUuid: "uuid", LVName: "[a_tmeta]", LVSize: resource.MustParse("128Mi")},
				{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("128Mi")},
				{VGName: "vg", VGUuid: "uuid", LVName: "volume", PoolName: "a", LVAttr: "Vwi-a-tz--", LVSize: resource.MustParse(tc.allocated)},
				{VGName: "other-vg", PoolName: "a", LVSize: resource.MustParse("100Ti")},
				{VGName: "vg", PoolName: "other-pool", LVSize: resource.MustParse("100Ti")},
			}
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "2Ti", AllocationLimit: "100%"}}
			budget, err := pendingPoolPhysicalBudget("vg", specs, resource.MustParse("4Ti"), resource.MustParse("4Mi"), lvs)
			require.NoError(t, err)
			require.Equal(t, tc.metadata, budget.pools["a"].metadata)
			cost, err := budget.cost()
			require.NoError(t, err)
			require.Equal(t, queueTi+2*(tc.metadata-128*queueMi), cost)
		})
	}
}
