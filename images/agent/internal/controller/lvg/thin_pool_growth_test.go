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
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// absoluteGrowthMetadata is what the allocation limit of 150%, the one of
// every pool of these tests, requires of the metadata of a pool of size bytes
// at chunk: the target of the metadata step of its growth when nothing else
// asks for more.
func absoluteGrowthMetadata(t *testing.T, size, chunk uint64) uint64 {
	t.Helper()
	ratio, err := thinpool.AllocationRatio("150%")
	require.NoError(t, err)
	return thinpool.ClampMetadata(thinpool.RequiredMetadata(size, chunk, ratio))
}

// A pool of an absolute size grows its metadata to what the allocation limit
// requires at the new size before its data, as a pool of a percentage size
// does: running out of metadata fails the writes of the volumes of the pool
// that need a new chunk or go to a chunk shared with a snapshot. The size
// leaves no room for the metadata on its own — an absolute size may reach the
// Volume Group, and the other pools take room too — so the step is not left
// to the MetadataExtender. Next to another pool the data step is checked
// against what the Volume Group has after the metadata step, read back from
// LVM, not against the free space from before it.
func TestAbsolutePoolGrowsMetadataBeforeData(t *testing.T) {
	const (
		gi    = uint64(1) << 30
		mi    = uint64(1) << 20
		chunk = uint64(64) << 10
	)
	for _, others := range []bool{false, true} {
		t.Run(map[bool]string{false: "alone", true: "next_to_another_pool"}[others], func(t *testing.T) {
			ctx := context.Background()
			size, data, tmeta := uint64(1)<<40, 100*gi, 16*mi
			lvs := []internal.LVData{
				{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(data), ChunkSize: *byteQuantity(chunk), MetadataLv: "[pool_tmeta]"},
				{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tmeta)},
				{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(tmeta)},
			}
			used := data + 2*tmeta
			if others {
				lvs = append(lvs,
					internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "other", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(10 * gi), ChunkSize: *byteQuantity(chunk), MetadataLv: "[other_tmeta]"},
					internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[other_tmeta]", LVSize: *byteQuantity(tmeta)})
				used += 10*gi + tmeta
			}
			free := size - used
			r, commands, group, vg, _ := creationBudgetFixture(t, size, free, 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "200Gi", AllocationLimit: "150%"}}
			if others {
				group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "other", Size: "10Gi", AllocationLimit: "150%"})
			}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
			enableReadableMetadata(t, r)
			require.NoError(t, r.cl.Create(ctx, group))

			want := absoluteGrowthMetadata(t, 200*gi, chunk)
			require.Greater(t, want, tmeta, "the fixture needs a metadata step at the new size")
			current := func() []internal.LVData { return append([]internal.LVData(nil), lvs...) }
			commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
				return []internal.VGData{withFree(vg, free)}, "vgs", bytes.Buffer{}, nil
			})
			gomock.InOrder(
				commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", want).DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
					free -= 2 * (want - tmeta)
					lvs[1].LVSize, lvs[2].LVSize = *byteQuantity(want), *byteQuantity(want)
					return "lvextend --poolmetadatasize", nil
				}),
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
					return current(), "lvs", bytes.Buffer{}, nil
				}),
				commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", int64(200*gi), false).DoAndReturn(func(context.Context, string, string, int64, bool) (string, error) {
					free -= 100 * gi
					lvs[0].LVSize = *byteQuantity(200 * gi)
					return "lvextend", nil
				}),
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
					return current(), "lvs", bytes.Buffer{}, nil
				}),
			)
			// Next to another pool the reconcile reads the group back after
			// the growth, before the next pool's turn.
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
				return current(), "lvs", bytes.Buffer{}, nil
			})
			require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, current()))
		})
	}
}

// A pool of an absolute size whose metadata step has no room in the Volume
// Group keeps its size, data included, and reports the shortfall on itself;
// the group is not failed over it.
func TestAbsolutePoolWithoutMetadataRoomKeepsItsSize(t *testing.T) {
	const (
		gi    = uint64(1) << 30
		mi    = uint64(1) << 20
		chunk = uint64(64) << 10
	)
	ctx := context.Background()
	tmeta := 16 * mi
	want := absoluteGrowthMetadata(t, 200*gi, chunk)
	// One extent short of the metadata step and the spare that follows it;
	// the rest of the group is taken by other volumes.
	free := 2*(want-tmeta) - 4*mi
	r, commands, group, vg, _ := creationBudgetFixture(t, 1<<40, free, 0)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "200Gi", AllocationLimit: "150%"}}
	lvs := []internal.LVData{
		{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("100Gi"), ChunkSize: *byteQuantity(chunk), MetadataLv: "[pool_tmeta]"},
		{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tmeta)},
		{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(tmeta)},
	}
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
	enableReadableMetadata(t, r)
	require.NoError(t, r.cl.Create(ctx, group))
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	commands.EXPECT().GrowThinPool(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)

	err := r.reconcileThinPoolsIfNeeded(ctx, group, vg, lvs)
	require.NoError(t, err, "a capacity shortfall is not a failure of the group")
	status, err := r.poolStatusSource.PoolStatus(*group, r.poolStatusSource.Figures.Latest(), "pool", logger.NewNop())
	require.NoError(t, err)
	require.Contains(t, status.Message, "Thin pool pool stays at 100Gi, below requested 200Gi")
}

// A pool of an absolute size grows its data fully or not at all, and a step
// of its metadata is never undone: LVM does not shrink them. When its metadata
// step fits but its data do not fit after it, the pool takes neither and keeps
// its size, reporting the shortfall; the group is not failed over it. Alone in
// the group the step and the data are checked against the free space together;
// next to another pool, against what is left to this pool after the metadata
// the others need now. Metadata grown for a target the data never reach would
// stay the size of that target for good.
func TestAbsolutePoolTakesNoMetadataStepWhenItsDataDoNotFit(t *testing.T) {
	const (
		gi    = uint64(1) << 30
		mi    = uint64(1) << 20
		chunk = uint64(64) << 10
	)
	for _, others := range []bool{false, true} {
		t.Run(map[bool]string{false: "alone", true: "next_to_another_pool"}[others], func(t *testing.T) {
			ctx := context.Background()
			tmeta := 16 * mi
			want := absoluteGrowthMetadata(t, 200*gi, chunk)
			// Room for the metadata step and the spare that follows it, and
			// one extent less than the 100 GiB of data after them.
			free := 2*(want-tmeta) + 100*gi - 4*mi
			require.GreaterOrEqual(t, free, metadataGrowthRoom(want, tmeta, tmeta, tmeta, resource.MustParse("4Mi")), "the fixture leaves room for the metadata step alone")
			r, commands, group, vg, _ := creationBudgetFixture(t, 1<<40, free, 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "200Gi", AllocationLimit: "150%"}}
			lvs := []internal.LVData{
				{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("100Gi"), ChunkSize: *byteQuantity(chunk), MetadataLv: "[pool_tmeta]"},
				{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tmeta)},
				{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(tmeta)},
			}
			if others {
				group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "other", Size: "10Gi", AllocationLimit: "150%"})
				lvs = append(lvs,
					internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "other", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("10Gi"), ChunkSize: *byteQuantity(chunk), MetadataLv: "[other_tmeta]"},
					internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[other_tmeta]", LVSize: *byteQuantity(tmeta)})
			}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
			enableReadableMetadata(t, r)
			require.NoError(t, r.cl.Create(ctx, group))
			current := func() []internal.LVData { return append([]internal.LVData(nil), lvs...) }
			metadataCalls, growCalls := 0, 0
			// Were a step taken, LVM would take its room and refuse the data.
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
				metadataCalls++
				free -= 2 * (want - tmeta)
				lvs[1].LVSize, lvs[2].LVSize = *byteQuantity(want), *byteQuantity(want)
				return "lvextend --poolmetadatasize", nil
			})
			commands.EXPECT().GrowThinPool(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, int64, bool) (string, error) {
				growCalls++
				return "lvextend", fmt.Errorf("%w: exit status 5", utils.ErrInsufficientSpace)
			})
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
				return current(), "lvs", bytes.Buffer{}, nil
			})
			commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
				return []internal.VGData{withFree(vg, free)}, "vgs", bytes.Buffer{}, nil
			})

			require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, current()), "a capacity shortfall is not a failure of the group")
			require.Zero(t, metadataCalls, "the metadata must not grow for data that do not fit")
			require.Zero(t, growCalls, "the data that do not fit are not tried")
			require.Equal(t, tmeta, uint64(lvs[1].LVSize.Value()), "the metadata keep their size")
			status, err := r.poolStatusSource.PoolStatus(*group, r.poolStatusSource.Figures.Latest(), "pool", logger.NewNop())
			require.NoError(t, err)
			require.Contains(t, status.Message, "Thin pool pool stays at 100Gi, below requested 200Gi: its growth and the metadata it needs do not fit in the free space of the Volume Group")
			if others {
				require.Contains(t, status.Message, "in the order of spec.thinPools")
			}
		})
	}
}

// The only pool of the group whose absolute size reaches the Volume Group
// grows on the whole group: its data take all that is left after its
// metadata step, so nothing of them can fail to fit, and the step is taken
// without room for the whole of the requested size, which the group never has.
func TestAbsolutePoolOnTheWholeGroupTakesItsMetadataStep(t *testing.T) {
	const (
		gi    = uint64(1) << 30
		mi    = uint64(1) << 20
		chunk = uint64(64) << 10
	)
	ctx := context.Background()
	size, data, tmeta := uint64(1)<<40, 100*gi, 16*mi
	free := size - data - 2*tmeta
	r, commands, group, vg, _ := creationBudgetFixture(t, size, free, 0)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti", AllocationLimit: "150%"}}
	lvs := []internal.LVData{
		{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(data), ChunkSize: *byteQuantity(chunk), MetadataLv: "[pool_tmeta]"},
		{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tmeta)},
		{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(tmeta)},
	}
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
	enableReadableMetadata(t, r)
	require.NoError(t, r.cl.Create(ctx, group))
	want := absoluteGrowthMetadata(t, size, chunk)
	require.Greater(t, want, tmeta, "the fixture needs a metadata step at the new size")
	require.Less(t, free, size-data, "the group has no room for the whole of the requested size")
	current := func() []internal.LVData { return append([]internal.LVData(nil), lvs...) }
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		return []internal.VGData{withFree(vg, free)}, "vgs", bytes.Buffer{}, nil
	})
	gomock.InOrder(
		commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", want).DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
			free -= 2 * (want - tmeta)
			lvs[1].LVSize, lvs[2].LVSize = *byteQuantity(want), *byteQuantity(want)
			return "lvextend --poolmetadatasize", nil
		}),
		commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
			return current(), "lvs", bytes.Buffer{}, nil
		}),
		commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", gomock.Any(), true).DoAndReturn(func(context.Context, string, string, int64, bool) (string, error) {
			lvs[0].LVSize = *byteQuantity(data + free)
			free = 0
			return "lvextend -l 100%VG", nil
		}),
		commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
			return current(), "lvs", bytes.Buffer{}, nil
		}),
	)
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		return current(), "lvs", bytes.Buffer{}, nil
	})
	require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, current()))
}

// A pool whose state is unclear — no measurement yet, measured unreadable,
// inactive, or published not ready — grows nothing, neither its metadata nor
// its data, whether its size is absolute or a percentage and whether or not a
// metadata step is due: without a measurement the agent cannot tell what the
// metadata of the pool need, and a pool that LVM or the kernel cannot read is
// no pool to change. The growth waits for a later round; the group stays in
// service.
//
// The pool says so in its message while it waits, and a round that finds it
// measured, readable, active and ready takes the message back, whatever comes
// of the growth then: here the commands of that round fail, which leaves an
// absolute pool no shortfall record of its own to overwrite the message with.
func TestPoolOfUnclearStateDoesNotGrow(t *testing.T) {
	const (
		gi = uint64(1) << 30
		ti = uint64(1) << 40
	)
	type pool struct {
		spec        string
		tmeta       uint64
		metadataDue bool
	}
	pools := map[string]pool{
		// 80% of 2 TiB at 128 KiB and 150% wants more than 1 GiB of metadata.
		"percentage_with_metadata_step": {spec: "80%", tmeta: gi, metadataDue: true},
		// 4 GiB of metadata cover it: only the data would grow.
		"percentage_without_metadata_step": {spec: "80%", tmeta: 4 * gi},
		"absolute_with_metadata_step":      {spec: "1600Gi", tmeta: gi, metadataDue: true},
		"absolute_without_metadata_step":   {spec: "1600Gi", tmeta: 4 * gi},
	}
	states := map[string]func(*testing.T, []internal.LVData, *Reconciler, internal.VGData){
		"no_measurement_yet": func(_ *testing.T, _ []internal.LVData, r *Reconciler, _ internal.VGData) {
			r.poolStatusSource = NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
		},
		"measured_unreadable": func(t *testing.T, lvs []internal.LVData, r *Reconciler, _ internal.VGData) {
			r.poolStatusSource = NewPoolStatusSource(r.sdsCache, measureGrowthPool(t, lvs, growthPoolMapper{device: "vg-pool", unreadable: true}))
		},
		"inactive": func(t *testing.T, lvs []internal.LVData, r *Reconciler, _ internal.VGData) {
			r.poolStatusSource = NewPoolStatusSource(r.sdsCache, measureGrowthPool(t, lvs, growthPoolMapper{}))
		},
		"published_not_ready": func(t *testing.T, lvs []internal.LVData, r *Reconciler, vg internal.VGData) {
			r.poolStatusSource = NewPoolStatusSource(r.sdsCache, measureGrowthPool(t, lvs, growthPoolMapper{device: "vg-pool", status: "5 1/262144 0/16384 - rw discard_passdown queue_if_no_space - 1"}))
			r.poolStatusSource.setIssues(map[string]map[string]string{"vg" + "uuid": {"pool": "lvs reported the pool damaged"}}, []internal.VGData{vg})
		},
	}
	for poolName, p := range pools {
		for stateName, state := range states {
			t.Run(poolName+"/"+stateName, func(t *testing.T) {
				ctx := context.Background()
				size, data := 2*ti, ti
				free := size - data - 2*p.tmeta
				r, commands, group, vg, _ := creationBudgetFixture(t, size, free, 0)
				group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: p.spec, AllocationLimit: "150%"}}
				lvs := []internal.LVData{
					{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(data), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]", LVDmPath: "/dev/mapper/vg-pool"},
					{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(p.tmeta)},
					{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(p.tmeta)},
				}
				if stateName == "inactive" {
					lvs[0].LVAttr = "twi---tz--"
				}
				target, _, err := boundedPoolTarget(group.Spec.ThinPools[0], vg.VGSize, lvs[0], group.Status.ExtentSize)
				require.NoError(t, err)
				due := absoluteGrowthMetadata(t, uint64(target.Value()), 128<<10) > p.tmeta
				require.Equal(t, p.metadataDue, due, "the fixture asks for a metadata step exactly when it says so")
				r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
				state(t, lvs, r, vg)
				require.NoError(t, r.cl.Create(ctx, group))
				metadataCalls, growCalls := 0, 0
				commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
					metadataCalls++
					return "lvextend --poolmetadatasize", errors.New("exit status 5: device busy")
				})
				commands.EXPECT().GrowThinPool(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, int64, bool) (string, error) {
					growCalls++
					return "lvextend", errors.New("exit status 5: device busy")
				})
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
				commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)

				err = r.reconcileThinPoolsIfNeeded(ctx, group, vg, lvs)
				var deferral *thinPoolGrowthDeferred
				require.ErrorAs(t, err, &deferral, "the growth waits for a later round instead of failing the group")
				require.Contains(t, deferral.message, "thin pool pool:")
				require.Zero(t, metadataCalls, "the metadata of a pool of unclear state must not grow")
				require.Zero(t, growCalls, "the data of a pool of unclear state must not grow")
				status, err := r.poolStatusSource.PoolStatus(*group, r.poolStatusSource.Figures.Latest(), "pool", logger.NewNop())
				require.NoError(t, err)
				require.Contains(t, status.Message, "Thin pool pool stays at "+lvs[0].LVSize.String()+", below requested "+target.String()+": its growth waits", "the pool says why it does not grow")
				if stateName == "no_measurement_yet" || stateName == "inactive" {
					require.True(t, status.Ready, "a pool that only waits for a measurement stays ready")
				}

				// The pool turns measured, readable, active and ready.
				lvs[0].LVAttr = "twi-a-tz--"
				r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
				r.poolStatusSource.setIssues(nil, []internal.VGData{vg})
				r.poolStatusSource.Figures = measureGrowthPool(t, lvs, growthPoolMapper{device: "vg-pool", status: fmt.Sprintf("5 1/%d 0/16384 - rw discard_passdown queue_if_no_space - 1", p.tmeta/4096)})
				err = r.reconcileThinPoolsIfNeeded(ctx, group, vg, lvs)
				require.Error(t, err, "the commands of the fixture fail")
				require.False(t, errors.As(err, &deferral), "a measured, ready pool is not deferred: %v", err)
				require.Positive(t, metadataCalls+growCalls, "a measured, ready pool grows")
				status, err = r.poolStatusSource.PoolStatus(*group, r.poolStatusSource.Figures.Latest(), "pool", logger.NewNop())
				require.NoError(t, err)
				require.NotContains(t, status.Message, "its growth waits", "the message of a deferral that is over is taken back")
			})
		}
	}
}

func creationBudgetFixture(t *testing.T, size, free, spare uint64) (*Reconciler, *mock_utils.MockCommands, *v1alpha1.LVMVolumeGroup, internal.VGData, []internal.LVData) {
	t.Helper()
	r := setupReconciler()
	commands := commandsWithPoolTagging(t)
	r.commands = commands
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "many"}, Spec: v1alpha1.LVMVolumeGroupSpec{Type: internal.Local, ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: *byteQuantity(size), ExtentSize: resource.MustParse("4Mi")}}
	vg := internal.VGData{VGName: "vg", VGUUID: "uuid", VGSize: *byteQuantity(size), VGFree: *byteQuantity(free)}
	var lvs []internal.LVData
	if spare > 0 {
		lvs = []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "existing", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("512Ki")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(spare)}}
	}
	return r, commands, group, vg, lvs
}

// The second pool is planned from the free space observed after the first
// command, not from what the first was planned to take: something else may
// have taken space in between, and then the second pool is not created yet.
// A command that completed with an error is reported after the later pools
// have been tried; a retry does not recreate a pool observed on the node. The
// first pool is listed with the 1 GiB of metadata 1 TiB at 128 KiB and 150%
// needs, so its creation takes no metadata step.
func TestPoolCreationReplansObservedFreeAndPreservesPartialSuccess(t *testing.T) {
	for _, partialError := range []bool{false, true} {
		t.Run(map[bool]string{false: "observed_free", true: "partial_error_retry"}[partialError], func(t *testing.T) {
			initial := uint64(2<<40) + 3<<30
			r, commands, group, vg, _ := creationBudgetFixture(t, initial, initial, 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1Ti", AllocationLimit: "150%"}, {Name: "second", Size: "1Ti", AllocationLimit: "150%"}}
			ctx := context.Background()
			require.NoError(t, r.cl.Create(ctx, group))
			first := internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "first", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[first_tmeta]"}
			observed := []internal.LVData{first, {VGName: "vg", VGUuid: "uuid", LVName: "[first_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}}
			commandErr := error(nil)
			if partialError {
				commandErr = fmt.Errorf("creation completed with an error")
			}
			commands.EXPECT().CreateThinPool(gomock.Any(), "first", "vg", gomock.Any(), int64(1<<40)).Return("create", commandErr)
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(observed, "lvs", bytes.Buffer{}, nil)
			// Planned, the first pool leaves 1Ti+3Gi, room for the data of
			// the second; observed, 1Ti less an extent, below them.
			vg.VGFree = *byteQuantity((1 << 40) - (4 << 20))
			if partialError {
				vg.VGFree = *byteQuantity((1 << 40) + (1 << 30))
			}
			commands.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
			if partialError {
				commands.EXPECT().CreateThinPool(gomock.Any(), "second", "vg", gomock.Any(), int64(1<<40)).Return("create", nil)
				observed = append(observed, internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "second", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[second_tmeta]"}, internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[second_tmeta]", LVSize: resource.MustParse("1Gi")})
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(observed, "lvs", bytes.Buffer{}, nil)
				commands.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
			}
			err := r.reconcileThinPoolsIfNeeded(ctx, group, internal.VGData{VGName: "vg", VGUUID: "uuid", VGSize: *byteQuantity(initial), VGFree: *byteQuantity(initial)}, nil)
			if !partialError {
				var deferral *thinPoolGrowthDeferred
				require.ErrorAs(t, err, &deferral)
				require.Contains(t, deferral.unplaced, "thin pool second is not created yet")
				return
			}
			require.ErrorContains(t, err, commandErr.Error())
			require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, observed))
			require.Equal(t, first, observed[0], "the working pool is neither recreated nor resized on retry")
		})
	}
}

// A read of the group after lvcreate that does not tell what the group has
// stops the pass with the error of that read: the next pool is not created
// and the metadata step of the pool takes no room the read did not show. The
// pool is listed with the 1 GiB of metadata 1 TiB at 128 KiB and 150% needs,
// so that, the read taken as good, the pass would go on to the next pool
// rather than stop at the metadata step; and the error is that of the read
// each case breaks.
func TestPoolCreationStopsOnUnknownObservedBudget(t *testing.T) {
	for failure, want := range map[string]string{
		"lvs_error":        "lvs unavailable",
		"missing_pool":     "missing thin pool first after creation",
		"missing_vg":       "missing volume group vg",
		"duplicate_vg":     "ambiguous or replaced volume group vg",
		"replaced_vg":      "ambiguous or replaced volume group vg",
		"scan_error":       "vgs unavailable",
		"deadline":         context.DeadlineExceeded.Error(),
		"unfinished_scan":  utils.ErrScanStillRunning.Error(),
		"inconsistent_lvs": "inconsistent volume group identity after thin pool creation",
	} {
		t.Run(failure, func(t *testing.T) {
			r, commands, group, vg, _ := creationBudgetFixture(t, (2<<40)+(512<<20), (2<<40)+(512<<20), 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1Ti", AllocationLimit: "150%"}, {Name: "second", Size: "1Ti", AllocationLimit: "150%"}}
			ctx := context.Background()
			initialVG := vg
			require.NoError(t, r.cl.Create(ctx, group))
			commands.EXPECT().CreateThinPool(gomock.Any(), "first", "vg", gomock.Any(), int64(1<<40)).Return("create", nil)
			lvs := []internal.LVData{
				{VGName: "vg", VGUuid: "uuid", LVName: "first", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[first_tmeta]"},
				{VGName: "vg", VGUuid: "uuid", LVName: "[first_tmeta]", LVSize: resource.MustParse("1Gi")},
				{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")},
			}
			if failure == "missing_pool" {
				lvs = lvs[1:]
			}
			if failure == "inconsistent_lvs" {
				lvs[0].VGUuid = "replacement"
			}
			var readErr error
			if failure == "lvs_error" {
				readErr = fmt.Errorf("lvs unavailable")
			}
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(lvs, "lvs", bytes.Buffer{}, readErr)
			if readErr == nil {
				vg.VGFree = *byteQuantity((1 << 40) + (128 << 20))
				vgs := []internal.VGData{vg}
				switch failure {
				case "missing_vg":
					vgs = nil
				case "duplicate_vg":
					vgs = append(vgs, vg)
				case "replaced_vg":
					vgs[0].VGUUID = "replacement"
				case "scan_error":
					readErr = fmt.Errorf("vgs unavailable")
				case "deadline":
					readErr = context.DeadlineExceeded
				case "unfinished_scan":
					readErr = utils.ErrScanStillRunning
				}
				commands.EXPECT().GetAllVGs(gomock.Any()).DoAndReturn(func(ctx context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
					_, ok := ctx.Deadline()
					require.True(t, ok)
					return vgs, "vgs", bytes.Buffer{}, readErr
				})
			}
			err := r.reconcileThinPoolsIfNeeded(ctx, group, initialVG, nil)
			require.ErrorContains(t, err, want)
			require.Equal(t, failure == "deadline" || failure == "unfinished_scan", unfinishedPoolCommand(err), "%v", err)
		})
	}
}

// A pool of a size of its own fits when its data fit what the Volume Group
// has for it, and not when that is an extent less: the check before the
// creation counts the data alone, whatever spare the group has, the metadata
// and the spare being LVM's to size as it creates the pool.
func TestPoolCreationPlanFitsExactlyItsData(t *testing.T) {
	const data = uint64(1) << 40
	for _, spare := range []uint64{0, 64 << 20, 1 << 30} {
		t.Run(byteQuantity(spare).String(), func(t *testing.T) {
			spec := v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "new", Size: "1Ti", AllocationLimit: "150%"}
			var lvs []internal.LVData
			if spare > 0 {
				lvs = []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(spare)}}
			}
			for _, tc := range []struct {
				free uint64
				fits bool
			}{{data, true}, {data - 4<<20, false}} {
				need, fits, err := planPoolCreation("vg", spec, resource.MustParse("8Ti"), resource.MustParse("4Mi"), tc.free, lvs)
				require.NoError(t, err)
				require.Equal(t, data, need, "the pool needs the room of its data alone")
				require.Equal(t, tc.fits, fits, "free %d", tc.free)
			}
		})
	}
}

// growthPoolMapper is the one thin pool of a growth fixture as LVM reports it
// to the real sampler: with no device, the pool is inactive; unreadable, it is
// not measured; otherwise its figures are those of the kernel status line
// status (test_utils.LVSPoolFigures).
type growthPoolMapper struct {
	device     string
	unreadable bool
	status     string
}

func measureGrowthPool(t *testing.T, lvs []internal.LVData, mapper growthPoolMapper) *thinpoolusage.Store {
	t.Helper()
	store := &thinpoolusage.Store{}
	rows := func() []internal.LVData { return slices.Clone(lvs) }
	var provider thinpoolusage.Provider
	switch {
	case mapper.device == "":
		provider = test_utils.InactivePools(rows)
	case mapper.unreadable:
		unreadable := map[string]string{}
		for _, lv := range lvs {
			if isThinPool(lv) {
				unreadable[lv.LVName] = "known unreadable pool"
			}
		}
		provider = test_utils.LVSMeasurement{LVs: rows, Unreadable: unreadable}
	default:
		figured := test_utils.WithPoolFigures(t, lvs, mapper.status, nil)
		provider = test_utils.LVSMeasurement{LVs: func() []internal.LVData { return slices.Clone(figured) }}
	}
	sampler := &thinpoolusage.Sampler{Provider: provider, Store: store, Clock: clock.RealClock{}}
	require.NoError(t, sampler.Measure(context.Background()))
	return store
}

// appliedReasons records the reason of VGConfigurationApplied in every status
// write of an LVMVolumeGroup, in order.
type appliedReasons struct {
	client.Client
	reasons *[]string
}

func (c appliedReasons) Status() client.SubResourceWriter {
	return appliedReasonsStatus{SubResourceWriter: c.Client.Status(), reasons: c.reasons}
}

type appliedReasonsStatus struct {
	client.SubResourceWriter
	reasons *[]string
}

func (w appliedReasonsStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if group, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
		for _, c := range group.Status.Conditions {
			if c.Type == internal.TypeVGConfigurationApplied {
				*w.reasons = append(*w.reasons, c.Reason)
			}
		}
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// recordAppliedReasons makes the condition writes of the reconciler go through
// appliedReasons and returns what it records.
func recordAppliedReasons(r *Reconciler) *[]string {
	reasons := &[]string{}
	r.lvgCl = repository.NewLVGClient(appliedReasons{Client: r.cl, reasons: reasons}, r.cl, logger.NewNop(), r.metrics, r.cfg.NodeName, ReconcilerName, nil)
	return reasons
}

// logOnFailure records a diagnostic line that helps to read a failure and is noise in
// the log of a passing run: the line is formatted now, while the state it describes is
// current, and printed only if the test has failed by the time it finishes. The suites
// run once per test file of the package and once per edition, so a line printed by
// every passing case multiplies into the CI log.
func logOnFailure(t testing.TB, format string, args ...any) {
	t.Helper()
	detail := fmt.Sprintf(format, args...)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(detail)
		}
	})
}

func appliedCondition(t *testing.T, group *v1alpha1.LVMVolumeGroup) metav1.Condition {
	t.Helper()
	for _, c := range group.Status.Conditions {
		if c.Type == internal.TypeVGConfigurationApplied {
			return c
		}
	}
	t.Fatalf("no %s condition", internal.TypeVGConfigurationApplied)
	return metav1.Condition{}
}

// requireGrowthWaits checks that a pool whose growth waits for a measurement
// says so in its message: with ready true, as a pool only waiting for one is,
// nothing else in its status would tell why it stays below its size.
func requireGrowthWaits(t *testing.T, status v1alpha1.LVMVolumeGroupThinPoolStatus) {
	t.Helper()
	require.Contains(t, status.Message, "Thin pool pool stays at ")
	require.Contains(t, status.Message, ": its growth waits until the agent has measured the pool readable and active and the pool is ready")
}

// A percentage pool whose metadata cannot grow — no room for it and its spare in
// the Volume Group, no measurement yet, a pool measured unreadable, inactive or
// published not ready — keeps its size. That is a deficit shown on the pool or a
// growth step left for a later round; the group itself stays Applied, so the
// controller keeps it Ready and the scheduler keeps placing volumes on it.
//
// It is not marked Updating on the way either: no command follows. The final
// write of Applied reads the group from the informer cache, and with no
// command in between that cache may not have seen Updating yet; the write
// then finds nothing to change, and the group stays Updating while the update
// predicate drops every event that could wake it.
func TestThinPoolGrowthWithoutMetadataRoomKeepsGroupApplied(t *testing.T) {
	const gi = uint64(1) << 30
	const ti = uint64(1) << 40
	type pool struct {
		size, chunk, data, tmeta, spare, vg uint64
		spec                                string
	}
	legacyFull := pool{spec: "100%", vg: 1280 * gi, chunk: 1 << 20, tmeta: 80 << 20, spare: 80 << 20}
	legacyFull.data = legacyFull.vg - legacyFull.tmeta - legacyFull.spare
	partial := pool{spec: "80%", vg: 2 * ti, chunk: 128 << 10, data: ti, tmeta: gi, spare: gi}
	for _, tc := range []struct {
		name       string
		pool       pool
		mapper     *growthPoolMapper
		issue      string
		metaBlocks uint64
		requeue    bool
		check      func(*testing.T, v1alpha1.LVMVolumeGroupThinPoolStatus)
	}{
		{
			// A pool created as lvcreate -l 100%FREE: LVM's default metadata is
			// below what the allocation limit requires, half occupied, so a step
			// is due, and the group has no room.
			name: "full_group_without_free_space", pool: legacyFull, metaBlocks: (80 << 20) / 4096,
			mapper: &growthPoolMapper{device: "vg-pool", status: fmt.Sprintf("5 %d/%d 0/16384 - rw discard_passdown queue_if_no_space - 1", (80<<20)/4096/2, (80<<20)/4096)},
			check: func(t *testing.T, status v1alpha1.LVMVolumeGroupThinPoolStatus) {
				require.Contains(t, status.Message, "insufficient free space in the Volume Group")
				require.NotContains(t, status.Message, "its growth waits", "a pool without room is short of space, it does not wait for a measurement")
			},
		},
		{
			name: "no_measurement_yet", pool: partial, requeue: true,
			check: func(t *testing.T, status v1alpha1.LVMVolumeGroupThinPoolStatus) {
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, status.MetadataVerdict)
				require.True(t, status.Ready)
				requireGrowthWaits(t, status)
			},
		},
		{
			name: "measured_unreadable", pool: partial, requeue: true,
			mapper: &growthPoolMapper{device: "vg-pool", unreadable: true},
			check: func(t *testing.T, status v1alpha1.LVMVolumeGroupThinPoolStatus) {
				require.False(t, status.Ready)
				require.Contains(t, status.Message, "Pool measurement unavailable")
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, status.MetadataVerdict)
				requireGrowthWaits(t, status)
			},
		},
		{
			name: "inactive", pool: partial, requeue: true,
			mapper: &growthPoolMapper{},
			check: func(t *testing.T, status v1alpha1.LVMVolumeGroupThinPoolStatus) {
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, status.MetadataVerdict)
				require.True(t, status.Ready)
				requireGrowthWaits(t, status)
			},
		},
		{
			name: "published_not_ready", pool: partial, requeue: true, issue: "lvs reported the pool damaged",
			mapper: &growthPoolMapper{device: "vg-pool", status: "5 1/262144 0/16384 - rw discard_passdown queue_if_no_space - 1"},
			check: func(t *testing.T, status v1alpha1.LVMVolumeGroupThinPoolStatus) {
				require.False(t, status.Ready)
				require.Contains(t, status.Message, "lvs reported the pool damaged")
				requireGrowthWaits(t, status)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			p := tc.pool
			free := p.vg - p.data - p.tmeta - p.spare
			r, commands, group, vg, _ := creationBudgetFixture(t, p.vg, free, 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: p.spec, AllocationLimit: "150%"}}
			group.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied, Message: "configuration has been applied", LastTransitionTime: metav1.Now()}}
			lvs := []internal.LVData{
				{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(p.data), ChunkSize: *byteQuantity(p.chunk), MetadataLv: "[pool_tmeta]", LVDmPath: "/dev/mapper/vg-pool"},
				{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(p.tmeta)},
				{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(p.spare)},
			}
			if tc.mapper != nil && tc.mapper.device == "" {
				lvs[0].LVAttr = "twi---tz--"
			}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
			store := &thinpoolusage.Store{}
			if tc.mapper != nil {
				store = measureGrowthPool(t, lvs, *tc.mapper)
			}
			r.poolStatusSource = NewPoolStatusSource(r.sdsCache, store)
			reasons := recordAppliedReasons(r)
			if tc.issue != "" {
				r.poolStatusSource.setIssues(map[string]map[string]string{"vg" + "uuid": {"pool": tc.issue}}, []internal.VGData{vg})
			}
			require.NoError(t, r.cl.Create(ctx, group))
			metadataCalls, growCalls := 0, 0
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
				metadataCalls++
				return "lvextend --poolmetadatasize", errors.New("exit status 5: Insufficient free space")
			})
			commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, int64, bool) (string, error) {
				growCalls++
				return "lvextend", nil
			})
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
			commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)

			requeue, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
			require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
			condition := appliedCondition(t, group)
			logOnFailure(t, "requeue=%s err=%v metadata=%d grow=%d condition=%s/%s %q", requeue, err, metadataCalls, growCalls, condition.Status, condition.Reason, condition.Message)
			require.NoError(t, err)
			require.Zero(t, metadataCalls, "metadata must not be extended without room or a readable, ready measurement")
			require.Zero(t, growCalls, "data must not outgrow metadata that could not be extended")
			require.Equal(t, metav1.ConditionTrue, condition.Status, condition.Message)
			require.Equal(t, internal.ReasonApplied, condition.Reason)
			require.NotContains(t, *reasons, internal.ReasonUpdating, "the group is marked Updating although no command follows")
			if tc.requeue {
				require.Positive(t, requeue, "a step waiting for a measurement has nothing else to wake it")
			} else {
				require.Zero(t, requeue, "a capacity deficit waits for the group to grow, which raises its own event")
			}
			status, err := r.poolStatusSource.PoolStatus(*group, store.Latest(), "pool", logger.NewNop())
			require.NoError(t, err)
			tc.check(t, status)
		})
	}
}

// A pool that stopped writing because its metadata filled up reports mode ro.
// That is the pool most in need of the step: once the group has room, growth
// extends metadata and then data instead of waiting for the pool to recover.
func TestThinPoolGrowthExtendsMetadataOfReadOnlyPoolOnceRoomArrives(t *testing.T) {
	ctx := context.Background()
	const gi = uint64(1) << 30
	const ti = uint64(1) << 40
	size, data, tmeta, spare := 2*ti, ti, gi, gi
	free := size - data - tmeta - spare
	r, commands, group, vg, _ := creationBudgetFixture(t, size, free, 0)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%", AllocationLimit: "150%"}}
	group.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied, Message: "configuration has been applied", LastTransitionTime: metav1.Now()}}
	lvs := []internal.LVData{
		{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tzM-", LVSize: *byteQuantity(data), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]", LVDmPath: "/dev/mapper/vg-pool"},
		{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tmeta)},
		{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(spare)},
	}
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
	blocks := tmeta / 4096
	store := measureGrowthPool(t, lvs, growthPoolMapper{device: "vg-pool", status: fmt.Sprintf("5 %d/%d 16384/%d - ro discard_passdown queue_if_no_space - 1", blocks, blocks, data/(128<<10))})
	require.Equal(t, "ro", store.Latest().Pools[thinpoolusage.PoolKey{VG: "vg", Pool: "pool"}].Status.Mode)
	r.poolStatusSource = NewPoolStatusSource(r.sdsCache, store)
	require.NoError(t, r.cl.Create(ctx, group))
	var metadataTargets []uint64
	var growTargets []int64
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, _, _ string, target uint64) (string, error) {
		metadataTargets = append(metadataTargets, target)
		free -= 2 * (target - tmeta)
		lvs[1].LVSize, lvs[2].LVSize = *byteQuantity(target), *byteQuantity(target)
		return "lvextend --poolmetadatasize", nil
	})
	commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", gomock.Any(), false).AnyTimes().DoAndReturn(func(_ context.Context, _, _ string, target int64, _ bool) (string, error) {
		growTargets = append(growTargets, target)
		lvs[0].LVSize = *byteQuantity(uint64(target))
		return "lvextend", nil
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		return append([]internal.LVData(nil), lvs...), "lvs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		observed := vg
		observed.VGFree = *byteQuantity(free)
		return []internal.VGData{observed}, "vgs", bytes.Buffer{}, nil
	})

	_, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	condition := appliedCondition(t, group)
	t.Logf("err=%v metadata=%v grow=%v condition=%s/%s", err, metadataTargets, growTargets, condition.Status, condition.Reason)
	require.NoError(t, err)
	require.Len(t, metadataTargets, 1, "the read-only pool's metadata is extended once room arrives")
	require.Greater(t, metadataTargets[0], tmeta)
	require.Len(t, growTargets, 1, "data grows after the metadata step")
	require.Equal(t, metav1.ConditionTrue, condition.Status, condition.Message)
}

// LVM allocates metadata and its spare in whole extents. A group with room for
// twice the byte growth but not for the rounded allocation would refuse the
// command and fail the group; the step counts what LVM actually allocates.
func TestThinPoolMetadataRoomCountsWholeExtents(t *testing.T) {
	ctx := context.Background()
	const gi = uint64(1) << 30
	const mi = uint64(1) << 20
	// 80% target 1025 GiB at a 128 KiB chunk and 150% needs 1025 MiB of
	// metadata: 1 MiB more than the pool has, 4 MiB once rounded to an extent,
	// and the spare has to follow it to the same size.
	free := 3 * mi
	data, tmeta, spare := 1024*gi, gi, gi
	r, commands, group, vg, _ := creationBudgetFixture(t, data+tmeta+spare+free, free, 0)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%", AllocationLimit: "150%"}}
	actual := internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(data), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}
	lvs := []internal.LVData{actual, {VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tmeta)}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(spare)}}
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
	enableReadableMetadata(t, r)
	require.NoError(t, r.cl.Create(ctx, group))
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", gomock.Any()).Times(0)
	commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", gomock.Any(), gomock.Any()).Times(0)
	require.NoError(t, extendThinPoolFromCache(ctx, r, group, group.Spec.ThinPools[0], actual, *byteQuantity(1025 * gi)))
}

// A round that finds the pool fit to grow takes back only the message of the
// deferred growth: a shortfall recorded for the pool is not the wait's to
// retire, and the deferral of another pool stays.
func TestRetiringGrowthDeferralKeepsShortfalls(t *testing.T) {
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "lvg"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg"}}
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti"}, {Name: "other", Size: "1Ti"}}
	vg := internal.VGData{VGName: "vg", VGUUID: "uuid", VGSize: resource.MustParse("2Ti")}
	pool, other := group.Spec.ThinPools[0], group.Spec.ThinPools[1]
	source := NewPoolStatusSource(cache.New(), &thinpoolusage.Store{})
	target := resource.MustParse("1Ti")
	recorded := func(spec v1alpha1.LVMVolumeGroupThinPoolSpec) []string {
		var messages []string
		for _, entry := range source.shortages[thinpoolusage.PoolKey{VG: group.Spec.ActualVGNameOnTheNode, Pool: spec.Name}] {
			messages = append(messages, entry.message)
		}
		return messages
	}

	source.SetDataShortage(group, pool, vg, target, "short")
	source.retireGrowthDeferral(group, pool)
	require.Equal(t, []string{"short"}, recorded(pool), "a shortfall is not retired with a deferral")

	source.SetGrowthDeferral(group, pool, vg, target, "waits")
	source.SetGrowthDeferral(group, other, vg, target, "other waits")
	require.Equal(t, []string{"waits"}, recorded(pool), "a deferral takes the place of the shortfall")
	source.retireGrowthDeferral(group, pool)
	require.Empty(t, recorded(pool), "the deferral of the pool is retired")
	require.Equal(t, []string{"other waits"}, recorded(other), "the deferral of another pool stays")
}

// lvmState models the thin pools of one Volume Group at a 4 MiB extent for
// the commands of the agent: every LVM command takes what it allocates from
// the free space. lvcreate picks the chunk (lvmChunk) and gives a pool the
// metadata LVM sizes by default at it (lvmDefaultMetadata), and grows the
// spare (pmspare) to the metadata of the pool it creates; without room for
// all of it it refuses the pool for want of room. With -l 100%FREE, by the
// source of lvm2 2.03.42 (tools/lvcreate.c) and not measured on LVM itself,
// lvcreate sizes the metadata for all the free extents, gives the data the
// free extents less twice those metadata, whatever the spare, and grows the
// spare to the metadata: a spare already as large leaves the free extents of
// the metadata free, one smaller leaves as many as it has. It refuses the
// pool when the free extents are no more than twice the metadata, and when
// there are none. A refusal of lvcreate is answered with the line LVM prints
// for it, through the error the command builder makes of it
// (utils.ThinPoolCreationError), so that a refusal the builder does not tell
// for one of room is not one here either. The metadata step of any
// pool grows the spare to the largest metadata of the group after it, as
// LVM does; without room for that growth LVM takes the step, leaves the
// spare as it was and says so with exit 0, and without room for the step
// itself it refuses it. An absolute extension of the data grows the metadata
// as LVM does, to its estimate for the new size, and fails the test if it
// takes more than there is; lvextend -l 100%VG takes all that is free.
type lvmState struct {
	t    *testing.T
	vg   internal.VGData
	lvs  []internal.LVData
	free uint64
	// metadata counts the metadata extensions of each pool, refused ones
	// included.
	metadata map[string]int
	// grows counts the data extensions of each pool, refused ones included.
	grows   map[string]int
	grown   map[string]int64
	created map[string]bool
	// metadataTargets and createSizes are the arguments of the metadata
	// extensions and of the creations of each pool, in the order they ran; a
	// creation with -l 100%FREE is recorded as -1. ran are the commands
	// that changed the group, in the order they ran.
	metadataTargets map[string][]uint64
	createSizes     map[string][]int64
	ran             []string
	// lvmChunk is the chunk lvcreate picks for a pool, 128 KiB unless set.
	lvmChunk uint64
	// refusal is what LVM answers every command on the pool refused.
	refused string
	refusal error
	// vgsStillRunning answers every vgs as LVM answers it while a scan the
	// agent gave up on still holds the vgs of the node
	// (utils.ErrScanStillRunning).
	vgsStillRunning bool
	// hook, when set, runs before each command named, as it starts.
	hook func(command, pool string)
	// trace is ran with the reads of the volumes, "read", in between.
	trace []string
	// metadataAnswer, when set, answers a metadata extension in place of
	// the model when it reports true.
	metadataAnswer func(pool string, target uint64) (bool, error)
	// readErr, when set, is the error of a read of the volumes.
	readErr func() error
	// dataErr, when set, is the error of a data extension in place of the
	// model, which leaves the pool as it is.
	dataErr error
	// lvmMetadata, when set, is the metadata lvcreate gives a pool in place
	// of lvmDefaultMetadata.
	lvmMetadata uint64
}

func newLVMState(t *testing.T, vg internal.VGData, free uint64, lvs []internal.LVData) *lvmState {
	l := &lvmState{t: t, vg: vg, lvs: lvs, free: free, metadata: map[string]int{}, grows: map[string]int{}, grown: map[string]int64{}, created: map[string]bool{}, metadataTargets: map[string][]uint64{}, createSizes: map[string][]int64{}, lvmChunk: 128 << 10}
	if !slices.ContainsFunc(lvs, func(lv internal.LVData) bool { return lv.LVName == "[lvol0_pmspare]" }) {
		l.lvs = append(l.lvs, internal.LVData{VGName: vg.VGName, VGUuid: vg.VGUUID, LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(0)})
	}
	return l
}

func (l *lvmState) index(name string) int {
	for i := range l.lvs {
		if l.lvs[i].LVName == name {
			return i
		}
	}
	l.t.Fatalf("no logical volume %s", name)
	return -1
}

func (l *lvmState) size(name string) uint64 { return uint64(l.lvs[l.index(name)].LVSize.Value()) }

func (l *lvmState) setSize(name string, size uint64) {
	l.lvs[l.index(name)].LVSize = *byteQuantity(size)
}

// largest is the largest metadata of the thin pools of the group.
func (l *lvmState) largest() uint64 {
	top := uint64(0)
	for _, lv := range l.lvs {
		if strings.HasSuffix(lv.LVName, "_tmeta]") {
			top = max(top, uint64(lv.LVSize.Value()))
		}
	}
	return top
}

func lvmRound(n uint64) uint64 { return (n + 4*queueMi - 1) / (4 * queueMi) * (4 * queueMi) }

func lvmNoRoom() error {
	return fmt.Errorf("lvextend: %w: exit status 5", utils.ErrInsufficientSpace)
}

// lvcreateRefused is the error of an lvcreate of a thin pool that LVM
// refused with exit 5, printing line, as the command builder reports it.
func lvcreateRefused(line string) error {
	return utils.ThinPoolCreationError("lvcreate", errors.New("exit status 5"), *bytes.NewBufferString(line + "\n"))
}

func (l *lvmState) run(command, pool string) {
	l.ran = append(l.ran, command+":"+pool)
	l.trace = append(l.trace, command+":"+pool)
	if l.hook != nil {
		l.hook(command, pool)
	}
}

// take moves the metadata of a pool and the spare to at least metadata, and
// takes data more, failing the test if the group has no room for it.
func (l *lvmState) take(pool string, data, metadata uint64) {
	need := data
	tmeta := "[" + pool + "_tmeta]"
	if current := l.size(tmeta); metadata > current {
		need += metadata - current
		l.setSize(tmeta, metadata)
	}
	if current := l.size("[lvol0_pmspare]"); metadata > current {
		need += metadata - current
		l.setSize("[lvol0_pmspare]", metadata)
	}
	require.LessOrEqual(l.t, need, l.free, "LVM refuses an allocation the Volume Group has no room for")
	l.free -= need
}

func (l *lvmState) extendMetadata(pool string, target uint64) (string, error) {
	l.metadata[pool]++
	l.metadataTargets[pool] = append(l.metadataTargets[pool], target)
	l.run("metadata", pool)
	if pool == l.refused {
		return "lvextend --poolmetadatasize", l.refusal
	}
	if l.metadataAnswer != nil {
		if answered, err := l.metadataAnswer(pool, target); answered {
			return "lvextend --poolmetadatasize", err
		}
	}
	tmeta := "[" + pool + "_tmeta]"
	grow := lvmRound(target) - min(lvmRound(target), l.size(tmeta))
	if grow > l.free {
		return "lvextend --poolmetadatasize", lvmNoRoom()
	}
	l.free -= grow
	l.setSize(tmeta, l.size(tmeta)+grow)
	spare := l.size("[lvol0_pmspare]")
	if top := l.largest(); top > spare {
		if top-spare > l.free {
			return "lvextend --poolmetadatasize", fmt.Errorf("thin pool metadata spare: %w", utils.ErrInsufficientSpace)
		}
		l.free -= top - spare
		l.setSize("[lvol0_pmspare]", top)
	}
	return "lvextend --poolmetadatasize", nil
}

func (l *lvmState) growData(pool string, target int64, full bool) (string, error) {
	l.grows[pool]++
	l.run("data", pool)
	if pool == l.refused {
		return "lvextend", l.refusal
	}
	if l.dataErr != nil {
		return "lvextend", l.dataErr
	}
	if full {
		target = int64(l.size(pool) + l.free)
		l.setSize(pool, uint64(target))
		l.free = 0
		l.grown[pool] = target
		return "lvextend", nil
	}
	l.take(pool, uint64(target)-l.size(pool), lvmRound(uint64(target)/1024))
	l.setSize(pool, uint64(target))
	l.grown[pool] = target
	return "lvextend", nil
}

// create is lvcreate of pool, of size or, for -1, -l 100%FREE.
func (l *lvmState) create(pool string, size int64) (string, error) {
	l.createSizes[pool] = append(l.createSizes[pool], size)
	l.run("create", pool)
	if pool == l.refused {
		return "lvcreate", l.refusal
	}
	const extent = 4 * queueMi
	spare := l.size("[lvol0_pmspare]")
	data := uint64(max(size, 0))
	metadata := lvmRound(lvmDefaultMetadata(data, l.lvmChunk))
	if l.lvmMetadata != 0 {
		metadata = l.lvmMetadata
	}
	if size < 0 {
		free := l.free / extent * extent
		if free == 0 {
			return "lvcreate", lvcreateRefused("  Calculated size of logical volume is 0 extents. Needs to be larger.")
		}
		metadata = lvmRound(lvmDefaultMetadata(free, l.lvmChunk))
		if free <= 2*metadata {
			return "lvcreate", lvcreateRefused("  Not enough space for thin pool creation.")
		}
		data = free - 2*metadata
	}
	if need := data + metadata + max(metadata, spare) - spare; data == 0 || need > l.free {
		return "lvcreate", lvcreateRefused(fmt.Sprintf("  Volume group %q has insufficient free space (%d extents): %d required.", l.vg.VGName, l.free/extent, (need+extent-1)/extent))
	}
	l.created[pool] = true
	l.lvs = append(l.lvs,
		internal.LVData{VGName: l.vg.VGName, VGUuid: l.vg.VGUUID, LVName: pool, LVAttr: "twi-a-tz--", LVSize: *byteQuantity(0), ChunkSize: *byteQuantity(l.lvmChunk), MetadataLv: "[" + pool + "_tmeta]"},
		internal.LVData{VGName: l.vg.VGName, VGUuid: l.vg.VGUUID, LVName: "[" + pool + "_tmeta]", LVSize: *byteQuantity(0)})
	l.take(pool, data, metadata)
	l.setSize(pool, data)
	return "lvcreate", nil
}

// The model of lvcreate -l 100%FREE follows the source of lvm2 2.03.42
// (tools/lvcreate.c), not measured on LVM itself: the data take the free
// extents less twice the metadata, whatever the spare, and the spare grows to
// the metadata; what stays free is the metadata, the spare when it is
// smaller, nothing without one. 1 GiB free gives a pool 4 MiB of metadata at
// a chunk of 128 KiB.
func TestLVMStateCreatesOnAllTheFreeSpaceAsTheSourceOfLVMDoes(t *testing.T) {
	for _, tc := range []struct {
		name              string
		free, spare, left uint64
		refusal           string
	}{
		{"no_spare", queueGi, 0, 0, ""},
		{"spare_below_the_metadata", queueGi, 2 * queueMi, 2 * queueMi, ""},
		{"spare_above_the_metadata", queueGi, 8 * queueMi, 4 * queueMi, ""},
		{"twice_the_metadata", 8 * queueMi, 0, 8 * queueMi, "Not enough space for thin pool creation."},
		{"twice_the_metadata_with_a_spare", 8 * queueMi, 8 * queueMi, 8 * queueMi, "Not enough space for thin pool creation."},
		{"no_free_extent", 0, 0, 0, "Calculated size of logical volume is 0 extents."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newLVMState(t, internal.VGData{VGName: "vg"}, tc.free, []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(tc.spare)}})
			_, err := l.create("big", -1)
			require.Equal(t, tc.left, l.free)
			if tc.refusal != "" {
				require.ErrorIs(t, err, utils.ErrInsufficientSpace)
				require.ErrorContains(t, err, tc.refusal)
				require.False(t, l.created["big"])
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.free-8*queueMi, l.size("big"))
			require.Equal(t, 4*queueMi, l.size("[big_tmeta]"))
			require.Equal(t, max(tc.spare, 4*queueMi), l.size("[lvol0_pmspare]"))
		})
	}
}

// expect answers the commands of the agent on the group from the model.
func (l *lvmState) expect(commands *mock_utils.MockCommands) {
	vg := l.vg.VGName
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), vg, gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, _, pool string, target uint64) (string, error) {
		return l.extendMetadata(pool, target)
	})
	commands.EXPECT().GrowThinPool(gomock.Any(), vg, gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, _, pool string, target int64, full bool) (string, error) {
		return l.growData(pool, target, full)
	})
	commands.EXPECT().CreateThinPool(gomock.Any(), gomock.Any(), vg, gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, pool, _, _ string, size int64) (string, error) {
		return l.create(pool, size)
	})
	commands.EXPECT().CreateThinPoolFullVGSpace(gomock.Any(), gomock.Any(), vg, gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, pool, _, _ string) (string, error) {
		return l.create(pool, -1)
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), vg).AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		l.trace = append(l.trace, "read")
		if l.readErr != nil {
			if err := l.readErr(); err != nil {
				return nil, "lvs", bytes.Buffer{}, err
			}
		}
		return append([]internal.LVData(nil), l.lvs...), "lvs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		if l.vgsStillRunning {
			return nil, "vgs", bytes.Buffer{}, utils.ErrScanStillRunning
		}
		observed := l.vg
		observed.VGFree = *byteQuantity(l.free)
		return []internal.VGData{observed}, "vgs", bytes.Buffer{}, nil
	})
}

// queueFixture models a Volume Group of 2560 GiB for the thin pools of one
// group (lvmState).
type queueFixture struct {
	*lvmState
	r        *Reconciler
	commands *mock_utils.MockCommands
	group    *v1alpha1.LVMVolumeGroup
}

const (
	queueMi = uint64(1) << 20
	queueGi = uint64(1) << 30
	queueTi = uint64(1) << 40
)

// queueMetadataRoom is a measured metadata of 3 GiB with one block used:
// above what a 1 TiB pool at a 64 KiB chunk and 150% needs, so the
// MetadataExtender has nothing to do for the pool.
const queueMetadataRoom = "5 1/786432 0/16384 - rw discard_passdown queue_if_no_space - 1"

// queueShortOccupied is the status line of a pool whose 16 MiB of metadata
// are 73% occupied: past 50%, so the extender wants a step for it.
const queueShortOccupied = "5 3000/4096 0/16384 - rw discard_passdown queue_if_no_space - 1"

// newQueueFixture measures every pool with queueMetadataRoom except those
// named in short, which are measured with 1 GiB of metadata and so need the
// extender to grow it.
func newQueueFixture(t *testing.T, specs []v1alpha1.LVMVolumeGroupThinPoolSpec, pools map[string][2]uint64, spare, free uint64, short ...string) *queueFixture {
	t.Helper()
	return newQueueFixtureOf(t, 2560*queueGi, specs, pools, spare, free, short...)
}

// newQueueFixtureOf is newQueueFixture with a Volume Group of size.
func newQueueFixtureOf(t *testing.T, size uint64, specs []v1alpha1.LVMVolumeGroupThinPoolSpec, pools map[string][2]uint64, spare, free uint64, short ...string) *queueFixture {
	t.Helper()
	r, commands, group, vg, _ := creationBudgetFixture(t, size, free, 0)
	vg.VGTags = internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=" + group.Name
	group.Status.VGUuid = vg.VGUUID
	commands.EXPECT().GetVG("vg").AnyTimes().Return(vg, "vgs", bytes.Buffer{}, nil)
	group.Spec.ThinPools = specs
	group.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied, Message: "configuration has been applied", LastTransitionTime: metav1.Now()}}
	var lvs []internal.LVData
	placed := map[string]bool{}
	for _, spec := range specs {
		sizes, found := pools[spec.Name]
		// A legacy spec may name a pool twice; it is one logical volume.
		if !found || placed[spec.Name] {
			continue
		}
		placed[spec.Name] = true
		lvs = append(lvs,
			internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: spec.Name, LVAttr: "twi-a-tz--", LVSize: *byteQuantity(sizes[0]), ChunkSize: resource.MustParse("64Ki"), MetadataLv: "[" + spec.Name + "_tmeta]"},
			internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[" + spec.Name + "_tmeta]", LVSize: *byteQuantity(sizes[1])})
	}
	lvs = append(lvs, internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(spare)})
	f := &queueFixture{lvmState: newLVMState(t, vg, free, lvs), r: r, commands: commands, group: group}
	f.expect(commands)
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
	status := map[string]string{}
	for name := range pools {
		status[name] = queueMetadataRoom
	}
	for _, name := range short {
		delete(status, name)
	}
	measureMetadataPoolsWith(t, r, "", status)
	require.NoError(t, r.cl.Create(context.Background(), group))
	return f
}

// reconcile runs the update reconcile and requires the group to stay in
// service: a pool that does not fit is a shortage, never a failure.
func (f *queueFixture) reconcile() metav1.Condition {
	ctx := context.Background()
	requeue, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
	require.NoError(f.t, err)
	require.NoError(f.t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), f.group))
	condition := appliedCondition(f.t, f.group)
	logOnFailure(f.t, "requeue=%s metadata=%v grown=%v created=%v free=%d condition=%s/%s %q", requeue, f.metadata, f.grown, f.created, f.free, condition.Status, condition.Reason, condition.Message)
	require.Equal(f.t, metav1.ConditionTrue, condition.Status, condition.Message)
	require.Equal(f.t, internal.ReasonApplied, condition.Reason)
	for _, spec := range f.group.Spec.ThinPools {
		if !containsCreatedPool(f.lvs, "vg", spec.Name) {
			require.Positive(f.t, requeue, "an unplaced pool retries even when freeing space raises no accepted event")
			return condition
		}
	}
	require.Zero(f.t, requeue, "a data-growth shortage is published on the existing pool")
	return condition
}

// validate requires the update validation to accept the group: a spec that
// does not fit in the free space is a shortage of the queue, not an invalid
// group.
func (f *queueFixture) validate() {
	failure1325, _ := f.r.validateLVGForUpdateFunc(context.Background(), f.group, nil)
	valid, reason := failure1325.message == "", failure1325.message
	require.True(f.t, valid, reason)
}

func (f *queueFixture) poolMessage(name string) string {
	status, err := f.r.poolStatusSource.PoolStatus(*f.group, f.r.poolStatusSource.Figures.Latest(), name, logger.NewNop())
	require.NoError(f.t, err)
	return status.Message
}

// The thin pools of a group share its free space in the order of
// spec.thinPools. Two pools that fit one at a time but not together do not
// block each other: the first in the spec grows — its metadata to what its
// target needs, then its data — and the second keeps its size and reports the
// shortfall. Swapping them in the spec swaps the outcome. A pool not created
// yet takes its place in the same queue.
func TestThinPoolsGrowInSpecOrder(t *testing.T) {
	percentage := func(name string) v1alpha1.LVMVolumeGroupThinPoolSpec {
		return v1alpha1.LVMVolumeGroupThinPoolSpec{Name: name, Size: "40%", AllocationLimit: "150%"}
	}
	absolute := func(name string) v1alpha1.LVMVolumeGroupThinPoolSpec {
		return v1alpha1.LVMVolumeGroupThinPoolSpec{Name: name, Size: "1Ti", AllocationLimit: "150%"}
	}
	for _, tc := range []struct {
		name  string
		specs []v1alpha1.LVMVolumeGroupThinPoolSpec
		// pools holds the data and metadata sizes of the existing pools;
		// a spec entry without one is a pool not created yet.
		pools map[string][2]uint64
		spare uint64
		free  uint64
	}{
		{
			// 40% of the group is 1 TiB; at a 64 KiB chunk and 150% that
			// takes 2 GiB of metadata, and each pool has 16 MiB of it. The
			// data fits, the metadata of both and the spare do not.
			name:  "percentage_pools",
			specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{percentage("a"), percentage("b")},
			pools: map[string][2]uint64{"a": {queueTi - 4*queueMi, 16 * queueMi}, "b": {queueTi - 4*queueMi, 16 * queueMi}},
			spare: 16 * queueMi,
			free:  5 * queueGi,
		},
		{
			// Each absolute extension first grows its metadata to the 2 GiB
			// the allocation limit requires at 1 TiB, and the spare with
			// it: one pool fits with its metadata, the spare and 1 GiB of
			// data, two do not.
			name:  "absolute_pools",
			specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{absolute("a"), absolute("b")},
			pools: map[string][2]uint64{"a": {queueTi - queueGi, 16 * queueMi}, "b": {queueTi - queueGi, 16 * queueMi}},
			spare: 16 * queueMi,
			free:  6 * queueGi,
		},
		{
			// A new pool next to the growth of an existing one: the data of
			// both fits, the metadata of the new pool does not fit with them.
			// Either order leaves the group in service.
			name:  "new_pool_and_growth",
			specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{absolute("a"), absolute("b")},
			pools: map[string][2]uint64{"a": {queueTi - queueGi, 2 * queueGi}},
			spare: 2 * queueGi,
			free:  queueTi + queueGi + 64*queueMi,
		},
	} {
		for _, swapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/swapped=%v", tc.name, swapped), func(t *testing.T) {
				requireSpecOrderQueue(t, tc.specs, tc.pools, tc.spare, tc.free, swapped)
			})
		}
	}
}

// Two pools whose data alone does not fit in the free space together, while
// each fits on its own, pass the validation of the update: the shortage is
// settled by the queue of spec.thinPools, not by rejecting the group, which
// would grow neither of them.
func TestThinPoolsWhoseDataDoNotFitTogetherPassValidation(t *testing.T) {
	percentage := func(name string) v1alpha1.LVMVolumeGroupThinPoolSpec {
		return v1alpha1.LVMVolumeGroupThinPoolSpec{Name: name, Size: "40%", AllocationLimit: "150%"}
	}
	absolute := func(name string) v1alpha1.LVMVolumeGroupThinPoolSpec {
		return v1alpha1.LVMVolumeGroupThinPoolSpec{Name: name, Size: "1Ti", AllocationLimit: "150%"}
	}
	for _, tc := range []struct {
		name  string
		specs []v1alpha1.LVMVolumeGroupThinPoolSpec
		pools map[string][2]uint64
		spare uint64
		free  uint64
	}{
		{
			// Each pool needs 512 GiB more data to reach 1 TiB; 600 GiB are
			// free.
			name:  "percentage_pools",
			specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{percentage("a"), percentage("b")},
			pools: map[string][2]uint64{"a": {512 * queueGi, 2 * queueGi}, "b": {512 * queueGi, 2 * queueGi}},
			spare: 2 * queueGi,
			free:  600 * queueGi,
		},
		{
			name:  "absolute_pools",
			specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{absolute("a"), absolute("b")},
			pools: map[string][2]uint64{"a": {512 * queueGi, 2 * queueGi}, "b": {512 * queueGi, 2 * queueGi}},
			spare: 2 * queueGi,
			free:  600 * queueGi,
		},
		{
			// 512 GiB of growth and a new pool of 1 TiB; 1100 GiB are free.
			name:  "new_pool_and_growth",
			specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{absolute("a"), absolute("b")},
			pools: map[string][2]uint64{"a": {512 * queueGi, 2 * queueGi}},
			spare: 2 * queueGi,
			free:  1100 * queueGi,
		},
	} {
		for _, swapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/swapped=%v", tc.name, swapped), func(t *testing.T) {
				var data uint64
				for _, spec := range tc.specs {
					data += queueTi - tc.pools[spec.Name][0]
				}
				require.Greater(t, data, tc.free, "the data of both pools must not fit together for the test to tell anything")
				requireSpecOrderQueue(t, tc.specs, tc.pools, tc.spare, tc.free, swapped)
			})
		}
	}
}

// requireSpecOrderQueue requires two pools that each fit on their own to
// share the free space in the order of spec.thinPools when they do not fit
// together: the update passes validation, the first pool in the spec reaches
// its target, and the second keeps its size, or is not created, and reports
// the shortfall.
func requireSpecOrderQueue(t *testing.T, specs []v1alpha1.LVMVolumeGroupThinPoolSpec, pools map[string][2]uint64, spare, free uint64, swapped bool) {
	t.Helper()
	specs = append([]v1alpha1.LVMVolumeGroupThinPoolSpec(nil), specs...)
	if swapped {
		specs[0], specs[1] = specs[1], specs[0]
	}
	first, second := specs[0].Name, specs[1].Name
	// Each pool fits on its own; together they do not.
	for _, spec := range specs {
		f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{spec}, pools, spare, free)
		f.validate()
		f.reconcile()
		_, existing := pools[spec.Name]
		require.True(t, f.created[spec.Name] || f.grown[spec.Name] == int64(queueTi), "pool %s must fit on its own", spec.Name)
		require.Equal(t, !existing, f.created[spec.Name])
	}

	f := newQueueFixture(t, specs, pools, spare, free)
	f.validate()
	condition := f.reconcile()
	if _, existing := pools[first]; existing {
		require.Equal(t, int64(queueTi), f.grown[first], "the first pool in the spec grows to its target")
	} else {
		require.True(t, f.created[first], "the first pool in the spec is created")
	}
	if grown, found := f.grown[second]; found {
		require.Less(t, grown, int64(queueTi), "the second pool gets only what the first leaves")
	}
	require.False(t, f.created[second], "the second pool is not created")
	if _, existing := pools[second]; existing {
		message := f.poolMessage(second)
		require.Contains(t, message, "below requested", "pool %s reports its shortfall", second)
		require.Contains(t, message, "in the order of spec.thinPools", "pool %s names why the free space does not reach it", second)
		require.NotContains(t, f.metadata, second, "the second pool's metadata takes nothing")
	} else {
		require.Contains(t, condition.Message, "thin pool "+second+" is not created yet", "a pool not created is named on the group")
	}
}

// The growth of one pool leaves alone the space the MetadataExtender needs now
// for the metadata of another pool of the group: running out of metadata
// fails the writes of the volumes of a pool that need a new chunk or go to a
// chunk shared with a snapshot, a pool short of its requested size fails none.
func TestThinPoolGrowthLeavesMetadataExtensionRoom(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{
		{Name: "growing", Size: "40%", AllocationLimit: "150%"},
		// At its target already, with metadata below what its allocation
		// limit needs: only the extender grows it.
		{Name: "short", Size: "1Ti", AllocationLimit: "150%"},
	}
	pools := map[string][2]uint64{"growing": {queueTi - 4*queueGi, 2 * queueGi}, "short": {queueTi, 16 * queueMi}}
	free := 5 * queueGi
	f := newQueueFixture(t, specs, pools, 2*queueGi, free, "short")
	// short is past 50% occupied: the extender wants its step.
	measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": queueMetadataRoom, "short": queueShortOccupied})
	held := f.r.metadataExtensionReserve(f.group, "growing", free)
	require.Greater(t, held, free-4*queueGi, "the extender's need must cut into the growth for the test to tell anything")
	require.Less(t, held, free)
	f.reconcile()
	expected := int64(queueTi-4*queueGi) + int64(free-held)
	expected -= expected % int64(4*queueMi)
	require.Equal(t, expected, f.grown["growing"], "the data grows only into what the extender does not need")
	require.GreaterOrEqual(t, f.free, held, "the extender's room is still free")
	require.Contains(t, f.poolMessage("growing"), "below requested")
}

// A pool whose metadata step is deferred — unmeasured, unreadable or not
// ready, so the MetadataExtender does not extend it now — holds no room for
// it: the growth of another pool does not wait for an extension that is not
// coming. A pool the extender does extend now still holds its room.
func TestDeferredMetadataExtensionHoldsNoRoom(t *testing.T) {
	for _, tc := range []struct {
		name       string
		unreadable string
		issue      string
		deferred   bool
	}{
		{name: "extendable"},
		{name: "unreadable", unreadable: "short", deferred: true},
		{name: "not_ready", issue: "scan issue", deferred: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{
				{Name: "growing", Size: "40%", AllocationLimit: "150%"},
				// At its target already, with metadata below what its
				// allocation limit needs: only the extender grows it.
				{Name: "short", Size: "1Ti", AllocationLimit: "150%"},
			}
			pools := map[string][2]uint64{"growing": {queueTi - 4*queueGi, 2 * queueGi}, "short": {queueTi, 16 * queueMi}}
			free := 5 * queueGi
			f := newQueueFixture(t, specs, pools, 2*queueGi, free, "short")
			// short is past 50% occupied: measured readable and ready, the
			// extender wants its step and its room is held.
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": queueMetadataRoom, "short": queueShortOccupied})
			readable, err := f.r.poolStatusSource.PoolStatus(*f.group, f.r.poolStatusSource.Figures.Latest(), "short", logger.NewNop())
			require.NoError(t, err)
			budget, err := metadataBudget(*f.group, readable)
			require.NoError(t, err)
			require.True(t, metadataStepWanted(budget, false), "the extender must want a step of pool short for the test to tell anything")
			require.Positive(t, f.r.metadataExtensionReserve(f.group, "growing", free), "the step of pool short must hold room before it is deferred")
			if tc.unreadable != "" {
				measureMetadataPoolsWith(t, f.r, tc.unreadable, map[string]string{"growing": queueMetadataRoom, "short": queueShortOccupied})
			}
			if tc.issue != "" {
				vgs, _ := f.r.sdsCache.GetVGs()
				f.r.poolStatusSource.setIssues(map[string]map[string]string{"vguuid": {"short": tc.issue}}, vgs)
			}
			short := thinpoolusage.PoolKey{VG: "vg", Pool: "short"}
			reason, _ := f.r.metadataGrowthDeferral(*f.group, short, false)
			require.Equal(t, tc.deferred, reason != "", "the extension of pool short must be deferred exactly when the case says so")

			held := f.r.metadataExtensionReserve(f.group, "growing", free)
			f.reconcile()
			if tc.deferred {
				require.Zero(t, held, "a deferred extension holds no room")
				require.Equal(t, int64(queueTi), f.grown["growing"], "the growth does not wait for a deferred extension")
				return
			}
			// The spare of 2 GiB covers the step: the extension holds its
			// step, rounded down to whole extents, and nothing for the spare.
			require.Equal(t, budget.Delta-budget.Delta%(4*queueMi), held, "an extension the extender makes now holds its step")
			expected := int64(queueTi-4*queueGi) + int64(free-held)
			expected -= expected % int64(4*queueMi)
			require.Equal(t, expected, f.grown["growing"], "the data grows only into what the extender does not need")
		})
	}
}

// lvextend --poolmetadatasize can exit 0 and leave the metadata below the
// target it was given. The data of the pool then keep their size: growing them
// would leave the metadata further below what the allocation limit requires,
// and for a pool on the whole Volume Group would take every extent the next
// metadata step needs. The shortfall is reported on the pool, the group stays
// in service, and the step is retried on a later round.
func TestThinPoolMetadataReadbackShortKeepsData(t *testing.T) {
	for _, tc := range []struct {
		name, size string
	}{
		{"part-of-group", "40%"},
		{"whole-group", "100%"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: tc.size, AllocationLimit: "150%"}
			f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{spec}, map[string][2]uint64{"a": {queueTi - 4*queueMi, 16 * queueMi}}, 16*queueMi, 1100*queueGi)
			// Every command on pool a exits 0 and changes nothing.
			f.refused, f.refusal = "a", nil
			whole := 0
			f.commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "a", gomock.Any(), true).AnyTimes().DoAndReturn(func(context.Context, string, string, int64, bool) (string, error) {
				whole++
				return "lvextend -l 100%VG", nil
			})
			ctx := context.Background()
			for round := 1; round <= 2; round++ {
				requeue, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
				require.NoError(t, err)
				require.Zero(t, f.grows["a"]+whole, "the data grew over metadata left below their target")
				require.Positive(t, requeue, "a metadata step left short is retried, as nothing raises an event for it")
				require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), f.group))
				condition := appliedCondition(t, f.group)
				require.Equal(t, metav1.ConditionTrue, condition.Status, condition.Message)
				require.Equal(t, round, f.metadata["a"], "every round takes the metadata step again")
				require.Contains(t, f.poolMessage("a"), "after extension to")
			}
		})
	}
}

// LVM refusing a thin pool allocation for lack of room in the Volume Group is
// a shortage the pool reports, as when the agent sees beforehand that it does
// not fit; any other refusal still fails the reconcile.
func TestThinPoolSpaceRefusalIsAShortage(t *testing.T) {
	noSpace := fmt.Errorf("thin pool growth: %w:   Insufficient free space: 256 extents needed, but only 1 available", utils.ErrInsufficientSpace)
	for _, tc := range []struct {
		name string
		spec v1alpha1.LVMVolumeGroupThinPoolSpec
		// pool is the data and metadata size of the existing pool, none
		// for a pool not created yet.
		pool    []uint64
		refusal error
		message string
	}{
		{"data", v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, []uint64{queueTi - queueGi, 2 * queueGi}, noSpace, "LVM found no room for its growth"},
		{"metadata", v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: "40%", AllocationLimit: "150%"}, []uint64{queueTi - 4*queueMi, 16 * queueMi}, noSpace, "below requested"},
		{"creation", v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, nil, noSpace, "thin pool a is not created yet: LVM found no room for it"},
		{"other", v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, []uint64{queueTi - queueGi, 2 * queueGi}, errors.New("logical volume vg/a is used by another device"), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pools := map[string][2]uint64{}
			if tc.pool != nil {
				pools["a"] = [2]uint64{tc.pool[0], tc.pool[1]}
			}
			f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{tc.spec}, pools, 16*queueMi, 1100*queueGi)
			f.refused, f.refusal = "a", tc.refusal
			if tc.message == "" {
				ctx := context.Background()
				requeue, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
				require.NoError(t, err, "the failure is written on the condition")
				require.Positive(t, requeue)
				require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), f.group))
				condition := appliedCondition(t, f.group)
				require.Equal(t, metav1.ConditionFalse, condition.Status)
				require.Equal(t, "ThinPoolReconcileFailed", condition.Reason)
				return
			}
			condition := f.reconcile()
			if tc.pool == nil {
				require.Contains(t, condition.Message, tc.message)
				return
			}
			require.Contains(t, f.poolMessage("a"), tc.message)
		})
	}
}

func TestUpdateEntryValidatesAddressBoundedGrowth(t *testing.T) {
	for _, size := range []string{"90%", "100%", "36Ti"} {
		t.Run(size, func(t *testing.T) {
			ctx := context.Background()
			r := setupReconciler()
			commands := commandsWithPoolTagging(t)
			r.commands = commands
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "bounded-group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: size, AllocationLimit: "150%"}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGUuid: "1", VGSize: resource.MustParse("40Ti"), ExtentSize: resource.MustParse("4Mi"), ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", Ready: true}}}}
			require.NoError(t, r.cl.Create(ctx, group))
			actual := internal.LVData{VGName: "one", VGUuid: "1", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("30Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}
			meta := internal.LVData{VGName: "one", VGUuid: "1", LVName: "[pool_tmeta]", LVSize: resource.MustParse("16Gi")}
			vg := internal.VGData{VGName: "one", VGUUID: "1", VGSize: group.Status.VGSize, VGFree: resource.MustParse("2Ti")}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreLVs([]internal.LVData{actual, meta}, bytes.Buffer{})
			maximum := *bigQuantity(thinpool.AddressableSize(128 << 10))
			after := actual
			after.LVSize = maximum
			// One read of the group before the pools in each of the three
			// rounds, and one of the free space before the percentage growth.
			reads := 3
			if size != "36Ti" {
				reads++
			}
			commands.EXPECT().GetAllVGs(gomock.Any()).Times(reads).Return([]internal.VGData{vg}, "read-vg", bytes.Buffer{}, nil)
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return([]internal.LVData{actual, meta}, "lvs", bytes.Buffer{}, nil)
			gomock.InOrder(commands.EXPECT().GrowThinPool(gomock.Any(), "one", "pool", maximum.Value(), false).Return("grow", nil), commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return([]internal.LVData{after, meta}, "read", bytes.Buffer{}, nil).Times(3))
			for i := 0; i < 3; i++ {
				enableReadableMetadata(t, r)
				_, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
				require.NoError(t, err)
				require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
				require.Len(t, group.Status.Conditions, 1)
				require.Equal(t, "ThinPoolAddressLimit", group.Status.Conditions[0].Reason)
				require.Equal(t, metav1.ConditionFalse, group.Status.Conditions[0].Status)
				require.Contains(t, group.Status.Conditions[0].Message, maximum.String())
				require.Empty(t, group.Status.ThinPools[0].Message, "the reconcile wrote the row of the pool")
				require.True(t, group.Status.ThinPools[0].Ready)
			}
		})
	}
}

func TestPercentageGrowthUsesFreshRemainingSpace(t *testing.T) {
	for _, tc := range []struct {
		name                                           string
		oldMeta, oldSpare, observedMeta, observedSpare uint64
		external, observedGrowth                       uint64
	}{
		{"rounded_metadata", 128 << 20, 128 << 20, 1828716544, 1828716544, 0, 0},
		{"larger_existing_spare", 128 << 20, 2 << 30, 1828716544, 2 << 30, 0, 0},
		{"new_spare", 128 << 20, 0, 1828716544, 1828716544, 0, 0},
		{"already_adequate", 2 << 30, 2 << 30, 2 << 30, 2 << 30, 0, 0},
		{"other_allocation", 128 << 20, 128 << 20, 1828716544, 1828716544, 512 << 20, 0},
		{"pool_changed_during_metadata", 128 << 20, 128 << 20, 1828716544, 1828716544, 0, 256 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			r := setupReconciler()
			commands := commandsWithPoolTagging(t)
			r.commands = commands
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "rounded-group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "rounded-vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "85%", AllocationLimit: "150%"}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("2Ti"), ExtentSize: resource.MustParse("4Mi")}}
			require.NoError(t, r.cl.Create(ctx, group))
			actual := internal.LVData{VGName: "rounded-vg", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}
			meta := internal.LVData{VGName: "rounded-vg", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tc.oldMeta)}
			spare := internal.LVData{VGName: "rounded-vg", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(tc.oldSpare)}
			vg := internal.VGData{VGName: "rounded-vg", VGSize: group.Status.VGSize, VGFree: resource.MustParse("4Gi")}
			before := []internal.LVData{actual, meta}
			if tc.oldSpare != 0 {
				before = append(before, spare)
			}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreLVs(before, bytes.Buffer{})
			target, _, err := boundedPoolTarget(group.Spec.ThinPools[0], group.Status.VGSize, actual, group.Status.ExtentSize)
			require.NoError(t, err)
			ratio, _ := thinpool.AllocationRatio("150%")
			desired := thinpool.ClampMetadata(thinpool.RequiredMetadata(uint64(target.Value()), 128<<10, ratio))
			require.Equal(t, uint64(1825361920), desired)
			free := uint64(vg.VGFree.Value()) - (tc.observedMeta - tc.oldMeta) - (tc.observedSpare - tc.oldSpare) - tc.external - tc.observedGrowth
			correct := uint64(actual.LVSize.Value()) + tc.observedGrowth + free
			correct -= correct % (4 << 20)
			if tc.name == "rounded_metadata" {
				require.Equal(t, uint64(1100417597440), correct)
			}
			observedPool := actual
			observedPool.LVSize.Add(*byteQuantity(tc.observedGrowth))
			meta.LVSize = *byteQuantity(tc.observedMeta)
			spare.LVSize = *byteQuantity(tc.observedSpare)
			freshVG := vg
			freshVG.VGFree = *byteQuantity(free)
			var calls []any
			if desired > tc.oldMeta {
				calls = append(calls, commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "rounded-vg", "pool", desired).Return("metadata", nil), commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "rounded-vg").Return([]internal.LVData{observedPool, meta, spare}, "read", bytes.Buffer{}, nil))
			}
			calls = append(calls, commands.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{freshVG}, "read-vg", bytes.Buffer{}, nil), commands.EXPECT().GrowThinPool(gomock.Any(), "rounded-vg", "pool", int64(correct), false).Return("data", nil), commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "rounded-vg").Return([]internal.LVData{observedPool, meta, spare}, "read", bytes.Buffer{}, nil))
			gomock.InOrder(calls...)
			enableReadableMetadata(t, r)
			require.NoError(t, extendThinPoolFromCache(ctx, r, group, group.Spec.ThinPools[0], actual, target))
		})
	}
}

func TestDataShortageFollowsCurrentRequest(t *testing.T) {
	for _, change := range []string{"unchanged", "satisfied", "changed", "removed", "removed_and_readded", "new_identity", "new_vg_identity", "missing_pool"} {
		t.Run(change, func(t *testing.T) {
			p, cl, pass, lvs := newPublication(t)
			ctx := context.Background()
			r := setupReconciler()
			r.cl = cl
			r.cfg.NodeName = "node"
			r.sdsCache = p.Source.Cache
			r.poolStatusSource = p.Source
			r.commands = commandsWithPoolTagging(t)
			var group v1alpha1.LVMVolumeGroup
			require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, &group))
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Ti", AllocationLimit: "150%"}}
			require.NoError(t, cl.Update(ctx, &group))
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			setCachedDataShortage(p.Source, &group, group.Spec.ThinPools[0], "obsolete data shortage")
			// The independent record as the MetadataExtender writes it: the
			// UUID of the Volume Group the cache holds and a target the
			// metadata have not reached.
			p.Source.recordMetadataIssue(key, p.Source.Cache.FindVG("one").VGUUID, 4<<30, "independent metadata observation")
			independent := true
			// A change of the spec raises the generation, as the API server
			// does for it.
			switch change {
			case "satisfied":
				group.Spec.ThinPools[0].Size = "1Ti"
				group.Generation++
			case "changed":
				group.Spec.ThinPools[0].Size = "1500Gi"
				group.Generation++
			case "removed":
				group.Spec.ThinPools = nil
				group.Generation++
			case "removed_and_readded":
				group.Spec.ThinPools = nil
			case "new_identity":
				group.UID = "replacement"
			case "new_vg_identity":
				// The record was made in the Volume Group that is gone.
				independent = false
				vg := *p.Source.Cache.FindVG("one")
				vg.VGUUID = "replacement-vg"
				p.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				for i := range lvs {
					lvs[i].VGUuid = vg.VGUUID
				}
				p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
				pool := pass.Pools[key]
				pool.LV.VGUuid = vg.VGUUID
				pass.Pools[key] = pool
			case "missing_pool":
				p.Source.Cache.StoreLVs(nil, bytes.Buffer{})
			}
			require.NoError(t, cl.Update(ctx, &group))
			if change == "satisfied" || change == "removed_and_readded" {
				vg := internal.VGData{VGName: "one", VGUUID: "1", VGSize: group.Status.VGSize, VGFree: resource.MustParse("10Gi")}
				enableReadableMetadata(t, r)
				require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, &group, vg, lvs))
			}
			if change == "removed_and_readded" {
				group.Generation++
				group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Ti", AllocationLimit: "150%"}}
				require.NoError(t, cl.Update(ctx, &group))
			}
			require.NoError(t, p.Publish(ctx, pass))
			require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, &group))
			if change == "missing_pool" {
				p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
				require.NoError(t, p.Publish(ctx, pass))
				require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, &group))
			}
			require.Len(t, group.Status.ThinPools, 1)
			for _, pool := range group.Status.ThinPools {
				if change == "unchanged" {
					require.Contains(t, pool.Message, "obsolete data shortage")
				} else {
					require.NotContains(t, pool.Message, "obsolete data shortage")
				}
				if independent {
					require.Contains(t, pool.Message, "independent metadata observation")
				} else {
					require.NotContains(t, pool.Message, "independent metadata observation")
				}
			}
		})
	}
}

// The update validation rejects only what no queue can settle: a pool asked
// to shrink, or a pool of the whole group next to other pools. A spec whose
// growth or new pools do not fit in the free space of the Volume Group passes:
// the pools share it in the order of spec.thinPools and report what they stay
// short of.
func TestUpdateValidationLeavesCapacityToTheGrowthQueue(t *testing.T) {
	for _, tc := range []struct {
		name     string
		existing bool
		size     string
		extra    string
		want     bool
	}{
		{"bounded_fits", true, "90%", "", true},
		{"bounded_and_new_do_not_fit", true, "90%", "512Gi", true},
		{"new_pool_does_not_fit", false, "3Ti", "", true},
		{"bounded_itself_does_not_fit", true, "90%", "", true},
		{"full_request_excludes_other_pools", true, "100%", "512Gi", false},
		{"shrink", true, "70%", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := setupReconciler()
			group := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: tc.size}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("40Ti"), ExtentSize: resource.MustParse("4Mi")}}
			vg := internal.VGData{VGName: "one", VGSize: group.Status.VGSize, VGFree: resource.MustParse("2Ti")}
			if tc.name == "bounded_itself_does_not_fit" {
				vg.VGFree = resource.MustParse("1Ti")
			}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			if tc.existing {
				r.sdsCache.StoreLVs([]internal.LVData{{VGName: "one", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("30Ti"), ChunkSize: resource.MustParse("128Ki")}}, bytes.Buffer{})
			}
			if tc.extra != "" {
				group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "another", Size: tc.extra})
			}
			failure1895, _ := r.validateLVGForUpdateFunc(context.Background(), group, nil)
			valid, reason := failure1895.message == "", failure1895.message
			require.Equal(t, tc.want, valid, reason)
			switch tc.name {
			case "full_request_excludes_other_pools":
				require.Contains(t, reason, "requests size of full VG space")
			case "shrink":
				require.Contains(t, reason, "is less than actual one")
			}
		})
	}
}

func TestPercentageGrowthRejectsUnknownFreshSpace(t *testing.T) {
	for _, tc := range []struct {
		name string
		vgs  []internal.VGData
		err  error
	}{
		{"missing", nil, nil},
		{"duplicate", []internal.VGData{{VGName: "one"}, {VGName: "one"}}, nil},
		{"replaced", []internal.VGData{{VGName: "one", VGUUID: "other"}}, nil},
		{"read_failure", nil, errors.New("vgs failed")},
		{"deadline", nil, context.DeadlineExceeded},
		{"unfinished_scan", nil, utils.ErrScanStillRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := setupReconciler()
			commands := commandsWithPoolTagging(t)
			r.commands = commands
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%", AllocationLimit: "150%"}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("2Ti"), ExtentSize: resource.MustParse("4Mi")}}
			require.NoError(t, r.cl.Create(context.Background(), group))
			actual := internal.LVData{VGName: "one", VGUuid: "1", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}
			r.sdsCache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGSize: group.Status.VGSize}}, bytes.Buffer{})
			r.sdsCache.StoreLVs([]internal.LVData{actual, {VGName: "one", VGUuid: "1", LVName: "[pool_tmeta]", LVSize: resource.MustParse("2Gi")}}, bytes.Buffer{})
			commands.EXPECT().GetAllVGs(gomock.Any()).DoAndReturn(func(ctx context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
				_, ok := ctx.Deadline()
				require.True(t, ok, "space reads must have a bounded wait")
				return tc.vgs, "vgs", bytes.Buffer{}, tc.err
			})
			target, _, err := boundedPoolTarget(group.Spec.ThinPools[0], group.Status.VGSize, actual, group.Status.ExtentSize)
			require.NoError(t, err)
			enableReadableMetadata(t, r)
			err = extendThinPoolFromCache(context.Background(), r, group, group.Spec.ThinPools[0], actual, target)
			require.Error(t, err)
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
			}
			require.Equal(t, tc.name == "deadline" || tc.name == "unfinished_scan", unfinishedPoolCommand(err))
		})
	}
}

func TestDataShortageTracksPercentageRequestTarget(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	ctx := context.Background()
	group := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "50%", AllocationLimit: "150%"}}
	require.NoError(t, cl.Update(ctx, group))
	group.Status.VGSize = resource.MustParse("4Ti")
	require.NoError(t, cl.Status().Update(ctx, group))
	vg := *p.Source.Cache.FindVG("one")
	vg.VGSize = resource.MustParse("4Ti")
	p.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	setCachedDataShortage(p.Source, group, group.Spec.ThinPools[0], "old requested 2Ti")
	require.NoError(t, p.Publish(ctx, pass))
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
	require.Contains(t, group.Status.ThinPools[0].Message, "old requested 2Ti")
	vg.VGSize = resource.MustParse("6Ti")
	p.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	require.NoError(t, p.Publish(ctx, pass))
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
	require.NotContains(t, group.Status.ThinPools[0].Message, "old requested 2Ti", "a percentage request now targets 3Ti despite unchanged spec/generation")
	require.True(t, group.Status.ThinPools[0].Ready)
}

func TestPoolGrowthUsesDiscoveredChunkAndPersistsCapacityLimit(t *testing.T) {
	for _, size := range []string{"90%", "100%", "40Ti"} {
		t.Run(size, func(t *testing.T) {
			r := setupReconciler()
			commands := commandsWithPoolTagging(t)
			r.commands = commands
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: size, AllocationLimit: "150%"}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("40Ti"), ExtentSize: resource.MustParse("4Mi"), ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", Ready: true}}}}
			require.NoError(t, r.cl.Create(context.Background(), group))
			actual := internal.LVData{VGName: "one", VGUuid: "1", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("30Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}
			maximum := *bigQuantity(thinpool.AddressableSize(128 << 10))
			meta := internal.LVData{VGName: "one", VGUuid: "1", LVName: "[pool_tmeta]", LVSize: resource.MustParse("16Gi")}
			vg := internal.VGData{VGName: "one", VGUUID: "1", VGSize: group.Status.VGSize, VGFree: resource.MustParse("10Ti")}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreLVs([]internal.LVData{actual, meta}, bytes.Buffer{})
			after := actual
			after.LVSize = maximum
			if size != "40Ti" {
				commands.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "read-vg", bytes.Buffer{}, nil)
			}

			gomock.InOrder(commands.EXPECT().GrowThinPool(gomock.Any(), "one", "pool", maximum.Value(), false).Return("grow", nil), commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return([]internal.LVData{after, meta}, "read", bytes.Buffer{}, nil))
			enableReadableMetadata(t, r)
			require.NoError(t, r.reconcileThinPoolsIfNeeded(context.Background(), group, vg, []internal.LVData{actual, meta}))
			for i := 0; i < 2; i++ {
				message := r.thinPoolCapacityMessage(group, nil)
				require.Contains(t, message, maximum.String())
				require.Contains(t, message, "create a new pool and move volumes")
				require.NotContains(t, message, "larger chunk", "the chunk of a new pool is LVM's choice, not one the message can promise")
				require.Contains(t, message, "pool")
				_, reported, err := r.reportUnappliedConfiguration(context.Background(), group, nil, "", "", "", false)
				require.NoError(t, err)
				require.True(t, reported)
				enableReadableMetadata(t, r)
				require.NoError(t, r.reconcileThinPoolsIfNeeded(context.Background(), group, vg, []internal.LVData{after, meta}))
			}
			var saved v1alpha1.LVMVolumeGroup
			require.NoError(t, r.cl.Get(context.Background(), client.ObjectKey{Name: "group"}, &saved))
			require.Len(t, saved.Status.Conditions, 1)
			require.Equal(t, "ThinPoolAddressLimit", saved.Status.Conditions[0].Reason)
			require.Equal(t, metav1.ConditionFalse, saved.Status.Conditions[0].Status)
			require.Contains(t, saved.Status.Conditions[0].Message, maximum.String())
			require.Empty(t, saved.Status.ThinPools[0].Message, "the condition writer wrote the row of the pool")
			require.True(t, saved.Status.ThinPools[0].Ready)
			require.Nil(t, saved.Status.ThinPools[0].MaxAddressableSize, "test deliberately never publishes a status maximum")

			// The figures publisher names the limit in the row, once however
			// many passes it makes.
			for i := 0; i < 2; i++ {
				publishRows(t, r)
			}
			require.NoError(t, r.cl.Get(context.Background(), client.ObjectKey{Name: "group"}, &saved))
			require.Contains(t, saved.Status.ThinPools[0].Message, maximum.String())
			require.Equal(t, 1, strings.Count(saved.Status.ThinPools[0].Message, "addressable maximum"))
		})
	}
}

func TestPercentageGrowthUsesNewSizeAndSkipsExistingMetadataBudget(t *testing.T) {
	for _, tc := range []struct {
		name, size string
		metadata   uint64
		wantStep   bool
		short      bool
	}{
		{"new_size", "80%", 768 << 20, true, false}, {"already_extended", "80%", 2 << 30, false, false}, {"full_group", "100%", 128 << 20, true, false}, {"data_shortage", "99%", 128 << 20, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := setupReconciler()
			r.metrics = monitoring.GetMetrics(t.Name())
			commands := commandsWithPoolTagging(t)
			r.commands = commands
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: tc.size, AllocationLimit: "150%"}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("2Ti"), ExtentSize: resource.MustParse("4Mi")}}
			require.NoError(t, r.cl.Create(context.Background(), group))
			actual := internal.LVData{VGName: "one", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}
			meta := internal.LVData{VGName: "one", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tc.metadata)}
			free := resource.MustParse("1Ti")
			if tc.short {
				free = resource.MustParse("6Gi")
			}
			vg := internal.VGData{VGName: "one", VGSize: group.Status.VGSize, VGFree: free}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreLVs([]internal.LVData{actual, meta}, bytes.Buffer{})
			r.poolStatusSource = NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
			target, _, err := boundedPoolTarget(group.Spec.ThinPools[0], group.Status.VGSize, actual, group.Status.ExtentSize)
			require.NoError(t, err)
			ratio, _ := thinpool.AllocationRatio("150%")
			required := thinpool.ClampMetadata(thinpool.RequiredMetadata(uint64(target.Value()), 128<<10, ratio))
			oldRequired := thinpool.ClampMetadata(thinpool.RequiredMetadata(1<<40, 128<<10, ratio))
			require.NotEqual(t, oldRequired, required)
			require.NotEqual(t, 2*tc.metadata, required)
			if tc.name == "new_size" {
				handler := max(oldRequired, 2*tc.metadata)
				require.NotEqual(t, oldRequired, handler)
				require.NotEqual(t, handler, required)
			}
			var calls []any
			if tc.wantStep {
				meta.LVSize = *byteQuantity(required)
				calls = append(calls, commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", required).Return("metadata", nil), commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return([]internal.LVData{actual, meta, {VGName: "one", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(required)}}, "read", bytes.Buffer{}, nil))
			}
			dataTarget := target.Value()
			if tc.size != "100%" {
				observedVG := vg
				if tc.wantStep {
					observedVG.VGFree.Sub(*byteQuantity(2*required - tc.metadata))
				}
				calls = append(calls, commands.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{observedVG}, "read-vg", bytes.Buffer{}, nil))
				available := actual.LVSize.Value() + observedVG.VGFree.Value()
				available -= available % group.Status.ExtentSize.Value()
				dataTarget = min(dataTarget, available)
			}
			after := actual
			after.LVSize = target
			if tc.short {
				after.LVSize = resource.MustParse("1Ti")
			}
			calls = append(calls, commands.EXPECT().GrowThinPool(gomock.Any(), "one", "pool", dataTarget, tc.size == "100%").Return("data", nil), commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return([]internal.LVData{after, meta}, "read", bytes.Buffer{}, nil))
			gomock.InOrder(calls...)
			enableReadableMetadata(t, r)
			require.NoError(t, extendThinPoolFromCache(context.Background(), r, group, group.Spec.ThinPools[0], actual, target))
			families, gatherErr := metrics.Registry.Gather()
			require.NoError(t, gatherErr)
			found := false
			for _, family := range families {
				if family.GetName() != "sds_node_configurator_thin_pool_metadata_extensions_total" {
					continue
				}
				for _, sample := range family.Metric {
					labels := map[string]string{}
					for _, label := range sample.Label {
						labels[label.GetName()] = label.GetValue()
					}
					if labels["node"] == t.Name() {
						require.Equal(t, "one", labels["volume_group"])
						require.Equal(t, "pool", labels["thin_pool"])
						require.Equal(t, "success", labels["result"])
						require.Equal(t, float64(1), sample.GetCounter().GetValue())
						found = true
					}
				}
			}
			require.Equal(t, tc.wantStep, found, "each metadata step must publish its observed result")

			message := ""
			for _, observation := range r.poolStatusSource.options(thinpoolusage.Pass{}, r.log).DataShortages[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}] {
				message += observation.message
			}
			if tc.short {
				require.Contains(t, message, "below requested")
			} else {
				require.Empty(t, message)
			}
		})
	}
}

// extendThinPoolFromCache grows one pool in its turn, as the reconcile does,
// from the Volume Group the test stored in the cache: these tests store there
// the group LVM reports in the pass, which the reconcile reads with observeVG.
// The reconcile itself — the group read after pvresize and vgextend — is
// covered by TestGrowingPoolTakesItsOwnMetadataStepFirst.
func extendThinPoolFromCache(ctx context.Context, r *Reconciler, group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, actual internal.LVData, target resource.Quantity) error {
	var vg internal.VGData
	if cached := r.sdsCache.FindVG(group.Spec.ActualVGNameOnTheNode); cached != nil {
		vg = *cached
	}
	free, err := quantityBytes(vg.VGFree)
	if err != nil {
		return err
	}
	return r.extendThinPoolWithReserve(ctx, group, spec, actual, target, nil, vg, r.metadataExtensionReserve(group, spec.Name, free), false)
}

// withFree is vg with free bytes free.
func withFree(vg internal.VGData, free uint64) internal.VGData {
	vg.VGFree = *byteQuantity(free)
	return vg
}

func TestMixedBudgetDeduplicatesMaximumApplicableTarget(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "old", Size: "1536Gi", AllocationLimit: "150%"}, {Name: "new", Size: "1Ti", AllocationLimit: "150%"}, {Name: "old", Size: "2Ti", AllocationLimit: "150%"}}
			if reverse {
				specs[0], specs[2] = specs[2], specs[0]
			}
			lvs := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "old", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[old_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[old_tmeta]", LVSize: resource.MustParse("512Mi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("512Mi")}}
			budget, err := pendingPoolPhysicalBudget("vg", specs, resource.MustParse("4Ti"), resource.MustParse("4Mi"), lvs)
			require.NoError(t, err)
			require.Len(t, budget.pools, 2)
			cost, err := budget.cost()
			require.NoError(t, err)
			// The old pool grows to 2 TiB, whose metadata at 128 KiB and
			// 150% take 2 GiB: 1.5 GiB more than it has, and the shared
			// spare grows to the same 2 GiB. The new pool of 1 TiB costs
			// its data alone: its metadata are LVM's to size as it creates
			// it.
			const free = uint64(2<<40) + (3 << 30)
			require.Equal(t, free, cost, "data and future tmeta use each physical pool's maximum target; shared spare is counted once")
		})
	}
}

func TestMixedPoolBudgetRejectsUnobservedExistingMetadata(t *testing.T) {
	for _, missing := range []string{"metadata", "chunk", "extent"} {
		t.Run(missing, func(t *testing.T) {
			r, _, group, vg, lvs := creationBudgetFixture(t, 4<<40, (2<<40)+(1152<<20), 512<<20)
			lvs[0].ChunkSize = resource.MustParse("128Ki")
			lvs[0].MetadataLv = "[existing_tmeta]"
			if missing != "metadata" {
				lvs = append(lvs, internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[existing_tmeta]", LVSize: resource.MustParse("512Mi")})
			}
			if missing == "chunk" {
				lvs[0].ChunkSize = resource.Quantity{}
			}
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "existing", Size: "2Ti", AllocationLimit: "150%"}, {Name: "new", Size: "1Ti", AllocationLimit: "150%"}}
			if missing == "extent" {
				_, err := pendingPoolPhysicalBudget("vg", group.Spec.ThinPools, group.Status.VGSize, resource.Quantity{}, lvs)
				require.Error(t, err)
				return
			}
			require.NoError(t, r.cl.Create(context.Background(), group))
			// No command expectation: an unknown physical cost of the pool
			// whose turn it is authorizes no allocation, its own or that of
			// the pools after it.
			enableReadableMetadata(t, r)
			require.Error(t, r.reconcileThinPoolsIfNeeded(context.Background(), group, vg, lvs))
		})
	}
}

func TestPartialBudgetKeepsMandatoryDuplicateAndFutureMetadata(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "old", Size: "25%", AllocationLimit: "300%"}, {Name: "old", Size: "1536Gi", AllocationLimit: "150%"}, {Name: "new", Size: "1Ti", AllocationLimit: "150%"}}
			if reverse {
				specs[0], specs[1] = specs[1], specs[0]
			}
			lvs := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "old", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[old_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[old_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}}
			budget, err := pendingPoolPhysicalBudget("vg", specs, resource.MustParse("8Ti"), resource.MustParse("4Mi"), lvs)
			require.NoError(t, err)
			cost, err := budget.cost()
			require.NoError(t, err)
			// The new pool of 1 TiB costs its data alone.
			require.Equal(t, uint64(1536<<30)+uint64(5120<<20), cost, "absolute increment remains mandatory; percentage future R(300%%)=3.5Gi and one shared spare are protected once")
			require.Len(t, budget.pools, 2)
		})
	}
}

// One extent short of the mandatory physical costs, neither the metadata nor
// the absolute data command is issued. That is a shortfall the pool reports,
// not an error of the reconcile.
func TestMandatoryPhysicalGuardsHoldGrowthWithinBudget(t *testing.T) {
	for _, percentage := range []bool{false, true} {
		t.Run(fmt.Sprint(percentage), func(t *testing.T) {
			r, commands, group, vg, _ := creationBudgetFixture(t, 8<<40, 3<<40, 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "percent", Size: "25%", AllocationLimit: "150%"}, {Name: "absolute", Size: "2Ti", AllocationLimit: "150%"}, {Name: "new", Size: "1Ti", AllocationLimit: "150%"}}
			// The absolute pool has the 2 GiB of metadata its target needs
			// already, so its own cost is its data and the spare growing to
			// cover the metadata; the percentage pool still needs its
			// metadata step, which comes first.
			lvs := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "percent", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[percent_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[percent_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "absolute", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[absolute_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[absolute_tmeta]", LVSize: resource.MustParse("2Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
			// A pool grows only once it is measured readable and ready.
			enableReadableMetadata(t, r)
			require.NoError(t, r.cl.Create(context.Background(), group))
			i := 1
			actual := lvs[2]
			message := "Thin pool absolute stays at 1Ti, below requested 2Ti"
			if percentage {
				i = 0
				actual = lvs[0]
				message = "Thin pool percent data growth reached 1Ti, below requested 2Ti"
			}
			// The pool's own cost: the pools after it in the spec are not
			// reserved for.
			budget, err := pendingPoolPhysicalBudget("vg", group.Spec.ThinPools[i:i+1], group.Status.VGSize, resource.MustParse("4Mi"), lvs)
			require.NoError(t, err)
			cost, err := budget.cost()
			require.NoError(t, err)
			// One extent short, whether the Volume Group lacks it or it is
			// held for the metadata of the other pools. No mutation
			// expectations: a metadata or data command fails the test.
			for _, room := range []struct{ free, held uint64 }{{cost - (4 << 20), 0}, {cost, 4 << 20}} {
				err = r.extendThinPoolWithReserve(context.Background(), group, group.Spec.ThinPools[i], actual, resource.MustParse("2Ti"), &budget, withFree(vg, room.free), room.held, false)
				require.NoError(t, err)
				shortages := r.poolStatusSource.options(thinpoolusage.Pass{}, r.log).DataShortages[thinpoolusage.PoolKey{VG: "vg", Pool: group.Spec.ThinPools[i].Name}]
				require.Len(t, shortages, 1)
				require.Contains(t, shortages[0].message, message)
				require.Contains(t, shortages[0].message, "in the order of spec.thinPools")
			}
			if percentage {
				return
			}
			// Once the extension fits, the pool no longer claims that the
			// others hold its space, even when LVM leaves it short.
			commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "absolute", int64(2<<40), false).Return("lvextend", nil)
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(lvs, "lvs", bytes.Buffer{}, nil)
			require.NoError(t, r.extendThinPoolWithReserve(context.Background(), group, group.Spec.ThinPools[i], actual, resource.MustParse("2Ti"), &budget, withFree(vg, cost), 0, false))
			require.Empty(t, r.poolStatusSource.options(thinpoolusage.Pass{}, r.log).DataShortages[thinpoolusage.PoolKey{VG: "vg", Pool: "absolute"}])
		})
	}
}

// A thin pool whose data alone, as requested and aligned to the extent, is
// larger than the whole Volume Group fails the validation of both the create
// and the update: no order of spec.thinPools gives it the room. A pool of
// exactly the size of the group is a pool of the whole group and passes. On
// the update the size of the group includes the devices being added, and a
// percentage, which cannot ask for more than the group, never trips the check
// however the group's size rounds to the extent.
func TestThinPoolLargerThanGroupFailsValidation(t *testing.T) {
	const group = "2Ti"
	for _, tc := range []struct {
		name   string
		update bool
		// added is the size of a block device the update adds; empty adds none.
		added string
		pools []v1alpha1.LVMVolumeGroupThinPoolSpec
		want  bool
	}{
		{name: "create/larger", pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "2097156Mi"}}},
		{name: "create/larger_by_alignment", pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "2097153Mi"}}},
		{name: "create/larger_next_to_a_fitting_pool", pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "small", Size: "1Gi"}, {Name: "big", Size: "3Ti"}}},
		{name: "create/equal", pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: group}}, want: true},
		{name: "update/larger", update: true, pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "2097156Mi"}}},
		{name: "update/larger_by_alignment", update: true, pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "2097153Mi"}}},
		{name: "update/larger_next_to_a_fitting_pool", update: true, pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "small", Size: "1Gi"}, {Name: "big", Size: "3Ti"}}},
		{name: "update/equal", update: true, pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: group}}, want: true},
		{name: "update/equal_with_added_device", update: true, added: "1Ti", pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "3Ti"}}, want: true},
		{name: "update/larger_with_added_device", update: true, added: "1Ti", pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "3145732Mi"}}},
		// The added device is not a whole number of extents, so the group is
		// not either: 100% of it rounded up would pass the group by an extent.
		{name: "update/whole_percentage_with_unaligned_device", update: true, added: "1048577Mi", pools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "100%"}}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := setupReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{
				Spec:   v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: tc.pools},
				Status: v1alpha1.LVMVolumeGroupStatus{ExtentSize: resource.MustParse("4Mi")},
			}
			var valid bool
			var reason string
			if tc.update {
				lvg.Status.VGSize = resource.MustParse(group)
				r.sdsCache.StoreVGs([]internal.VGData{{VGName: "vg", VGUUID: "uuid", VGSize: resource.MustParse(group), VGFree: resource.MustParse(group), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
				devices := map[string]v1alpha1.BlockDevice{}
				if tc.added != "" {
					devices["added"] = v1alpha1.BlockDevice{Status: v1alpha1.BlockDeviceStatus{Path: "/dev/added", Size: resource.MustParse(tc.added), Consumable: true}}
				}
				failure2322, _ := r.validateLVGForUpdateFunc(context.Background(), lvg, devices)
				valid, reason = failure2322.message == "", failure2322.message
			} else {
				devices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Path: "/dev/device", Size: resource.MustParse(group), Consumable: true}}}
				failure2325 := r.validateLVGForCreateFunc(context.Background(), lvg, devices)
				valid, reason = failure2325.message == "", failure2325.message
			}
			require.Equal(t, tc.want, valid, reason)
			if !tc.want {
				require.Contains(t, reason, "Thin-pool big requests ")
				// The update here sees no PV of the group, so it counts no
				// device of it and measures the group by the Volume Group.
				measure := "more than the devices of the group provide"
				if tc.update {
					measure = "more than the Volume Group provides with the devices being added"
				}
				require.Contains(t, reason, measure)
				require.NotContains(t, reason, "small", "a pool that fits is not named")
			}
		})
	}
}

// On the create, the thin pools of a new group take its space in the order of
// spec.thinPools, as on the update: two pools that each fit in the group but
// not together pass the validation, the first in the spec is created, and the
// second is left for the update, which names it as not created yet. Rejecting
// the group instead would create neither of them.
func TestCreatedGroupQueuesThinPoolsThatDoNotFitTogether(t *testing.T) {
	const size = uint64(2) << 40
	r, commands, group, vg, _ := creationBudgetFixture(t, size, size, 0)
	r.cfg.VolumeGroupScanInterval = time.Millisecond
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1536Gi", AllocationLimit: "150%"}, {Name: "second", Size: "1Ti", AllocationLimit: "150%"}}
	devices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Size: *byteQuantity(size), Path: "/dev/example", Consumable: true}}}
	ctx := context.Background()
	require.NoError(t, r.cl.Create(ctx, group))

	failure2356 := r.validateLVGForCreateFunc(ctx, group, devices)
	valid, reason := failure2356.message == "", failure2356.message
	require.True(t, valid, reason)

	l := newLVMState(t, vg, size, nil)
	commands.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/example"}}, "pvs", bytes.Buffer{}, nil)
	commands.EXPECT().CreateVGLocal("vg", "many", []string{"/dev/example"}).Return("vgcreate", nil)
	commands.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/example"}).Return("udev", nil)
	commands.EXPECT().GetVG("vg").Return(vg, "vgs", bytes.Buffer{}, nil)
	l.expect(commands)

	retry, err := r.reconcileLVGCreateFunc(ctx, group, devices)
	require.NoError(t, err)
	require.Positive(t, retry, "a successful partial create still needs a timed retry: scan and free-space events can be filtered")
	require.True(t, l.created["first"], "the first pool in the spec is created")
	require.False(t, l.created["second"], "the second pool does not fit next to the first")

	// Discovery can publish the VG during Creating, when its update event is
	// filtered. The next reconcile must come from the timed workqueue entry.
	group.Status.VGUuid = vg.VGUUID
	group.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: group.Spec.Local.NodeName}}
	require.NoError(t, r.cl.Status().Update(ctx, group))
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", l.lvs)
	r.cfg.VolumeGroupScanInterval = time.Millisecond
	key := client.ObjectKeyFromObject(group)
	queue := workqueue.NewTypedDelayingQueue[client.ObjectKey]()
	t.Cleanup(queue.ShutDown)
	stop := context.AfterFunc(testQueueContext(t), queue.ShutDown)
	defer stop()
	queue.AddAfter(key, retry)
	next, shutdown := queue.Get()
	require.False(t, shutdown, "partial creation must put the group back in the queue")
	require.Equal(t, key, next)
	require.NoError(t, r.cl.Get(ctx, next, group))
	delay, err := r.runEventReconcile(ctx, group, nil)
	queue.Done(next)
	require.NoError(t, err)
	require.Positive(t, delay, "the pool still has no room and must stay queued")
	require.False(t, l.created["second"])
	require.NoError(t, r.cl.Get(ctx, key, group))
	require.Contains(t, appliedCondition(t, group).Message, "thin pool second is not created yet")

	// An external VG extension need not produce an accepted status event.
	vg.VGSize = resource.MustParse("3Ti")
	l.free += queueTi
	l.vg.VGSize = vg.VGSize
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	queue.AddAfter(key, delay)
	next, shutdown = queue.Get()
	require.False(t, shutdown)
	require.NoError(t, r.cl.Get(ctx, next, group))
	delay, err = r.runEventReconcile(ctx, group, nil)
	queue.Done(next)
	require.NoError(t, err)
	require.Zero(t, delay)
	require.True(t, l.created["second"], "the queued retry creates a pool that has never been published")
}

// The update measures the group for the check of a pool larger than the group
// as the create does: by its devices, block devices by the size of the device
// and file devices by their requested size, the devices being added included.
// The Volume Group LVM reports is a little smaller than its devices, by the
// metadata of its PVs, so a pool the size of all the devices, created as a pool
// of the whole group, would otherwise fail the update after it. Only a pool
// larger than the devices fails.
func TestUpdateValidationMeasuresTheGroupByItsDevices(t *testing.T) {
	const (
		device = "2Ti"
		// vgSize is what LVM reports for a group on one device of 2Ti: the
		// metadata of the PV takes one extent of 4Mi.
		vgSize = "2097148Mi"
	)
	for _, tc := range []struct {
		name string
		// selected is false when no BlockDevice the selector picks stands for
		// the PV of the group; the update then counts the device by its size
		// in status.nodes[].devices.
		selected bool
		// file makes the group one of a single file device of the size of the
		// device instead of one of a block device.
		file bool
		// added is the size of a block device the update adds; empty adds none.
		added string
		pool  string
		want  bool
	}{
		{name: "pool_of_the_devices", selected: true, pool: device, want: true},
		{name: "larger_than_the_devices", selected: true, pool: "2097156Mi"},
		{name: "device_not_selected/pool_of_the_devices", pool: device, want: true},
		{name: "device_not_selected/larger_than_the_devices", pool: "2097156Mi"},
		{name: "file_device/pool_of_the_devices", file: true, pool: device, want: true},
		{name: "file_device/larger_than_the_devices", file: true, pool: "2097156Mi"},
		{name: "added_device/pool_of_the_devices", selected: true, added: "1Ti", pool: "3Ti", want: true},
		{name: "added_device/larger_than_the_devices", selected: true, added: "1Ti", pool: "3145732Mi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := setupReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{
				ObjectMeta: metav1.ObjectMeta{Name: "group"},
				Spec: v1alpha1.LVMVolumeGroupSpec{
					ActualVGNameOnTheNode: "vg",
					Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName},
					ThinPools:             []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: tc.pool}},
				},
				Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse(vgSize), ExtentSize: resource.MustParse("4Mi")},
			}
			pv := internal.PVData{PVName: "/dev/device", VGName: "vg", VGUuid: "uuid", PVSize: resource.MustParse(vgSize)}
			devices := map[string]v1alpha1.BlockDevice{}
			switch {
			case tc.file:
				pv.PVName = "/dev/loop0"
				lvg.Spec.FileDevices = []v1alpha1.LVMVolumeGroupFileDeviceSpec{{Name: "file", Directory: "/data", Size: resource.MustParse(device)}}
				lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: r.cfg.NodeName, FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{
					Name: "file", FilePath: utils.BuildFileDevicePath("/data", lvg.Name, "file"), LoopDevice: "/dev/loop0", Size: resource.MustParse(vgSize),
				}}}}
			case tc.selected:
				devices["device"] = v1alpha1.BlockDevice{ObjectMeta: metav1.ObjectMeta{Name: "device"}, Status: v1alpha1.BlockDeviceStatus{Path: "/dev/device", Size: resource.MustParse(device), Consumable: false}}
			default:
				lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: r.cfg.NodeName, Devices: []v1alpha1.LVMVolumeGroupDevice{{
					BlockDevice: "device", Path: "/dev/device", DevSize: resource.MustParse(device), PVSize: resource.MustParse(vgSize),
				}}}}
			}
			if tc.added != "" {
				devices["added"] = v1alpha1.BlockDevice{ObjectMeta: metav1.ObjectMeta{Name: "added"}, Status: v1alpha1.BlockDeviceStatus{Path: "/dev/added", Size: resource.MustParse(tc.added), Consumable: true}}
			}
			r.sdsCache.StorePVs([]internal.PVData{pv}, bytes.Buffer{})
			r.sdsCache.StoreVGs([]internal.VGData{{VGName: "vg", VGUUID: "uuid", VGSize: resource.MustParse(vgSize), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})

			failure2484, _ := r.validateLVGForUpdateFunc(context.Background(), lvg, devices)
			valid, reason := failure2484.message == "", failure2484.message
			require.Equal(t, tc.want, valid, reason)
			if !tc.want {
				require.Contains(t, reason, "Thin-pool big requests ")
				require.Contains(t, reason, "more than the devices of the group provide")
			}
		})
	}
}

// A pool of an absolute size larger than the Volume Group LVM reports, but not
// than its devices, is a pool of the whole group, as it was created: once it
// fills the group, the update makes the no-op extension of a pool of the whole
// group and records no shortfall for it. Its metadata come first, as for any
// pool: when they are below what the allocation limit requires at its size and
// the group has no room for the step, the pool keeps its size without a
// command, and records no shortfall of its data either — like a pool of 100%,
// it has no requested size to fall short of; what its metadata lack is
// published with its metadata budget.
func TestPoolOfTheDevicesFillingTheGroupHasNoShortfall(t *testing.T) {
	const mi = int64(1) << 20
	vgSize := resource.MustParse("2097148Mi")
	ratio, err := thinpool.AllocationRatio(internal.AllocationLimitDefaultValue)
	require.NoError(t, err)
	required := int64(thinpool.ClampMetadata(thinpool.RequiredMetadata(2<<40, 64<<10, ratio)))
	require.Zero(t, required%(4*mi), "the fixture fills the group in whole extents")
	for _, tc := range []struct {
		name     string
		metadata int64
		command  bool
	}{
		{"metadata_at_target", required, true},
		{"metadata_below_target_without_room", 128 * mi, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := setupReconciler()
			commands := commandsWithPoolTagging(t)
			r.commands = commands
			group := &v1alpha1.LVMVolumeGroup{
				ObjectMeta: metav1.ObjectMeta{Name: "group"},
				Spec: v1alpha1.LVMVolumeGroupSpec{
					ActualVGNameOnTheNode: "vg",
					Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName},
					ThinPools:             []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "2Ti"}},
				},
				Status: v1alpha1.LVMVolumeGroupStatus{VGSize: vgSize, ExtentSize: resource.MustParse("4Mi")},
			}
			ctx := context.Background()
			require.NoError(t, r.cl.Create(ctx, group))
			// The data, its metadata and the spare of the same size take the group.
			pool := internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "big", LVAttr: "twi-a-tz--", LVSize: *resource.NewQuantity(vgSize.Value()-2*tc.metadata, resource.BinarySI), ChunkSize: resource.MustParse("64Ki"), MetadataLv: "[big_tmeta]"}
			lvs := []internal.LVData{pool,
				{VGName: "vg", VGUuid: "uuid", LVName: "[big_tmeta]", LVSize: *resource.NewQuantity(tc.metadata, resource.BinarySI)},
				{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *resource.NewQuantity(tc.metadata, resource.BinarySI)}}
			vg := internal.VGData{VGName: "vg", VGUUID: "uuid", VGSize: vgSize, VGFree: resource.MustParse("0"), VGExtentSize: resource.MustParse("4Mi")}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreLVs(lvs, bytes.Buffer{})
			enableReadableMetadata(t, r)

			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
			if tc.command {
				gomock.InOrder(
					commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "big", gomock.Any(), true).Return("lvextend", nil),
					commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(lvs, "lvs", bytes.Buffer{}, nil),
				)
			}
			require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, lvs))
			require.Empty(t, r.poolStatusSource.options(thinpoolusage.Pass{}, r.log).DataShortages[thinpoolusage.PoolKey{VG: "vg", Pool: "big"}])
		})
	}
}

// When the Volume Group LVM reports, with the devices being added, is larger
// than its devices as the agent counts them (here its one PV is a loop device
// that no file device of the spec stands for, so the devices count for
// nothing), the update measures the group by the Volume Group, and the reason
// says so instead of naming the devices.
func TestUpdateValidationNamesTheVolumeGroupWhenItOutweighsTheDevices(t *testing.T) {
	const vgSize = "2097148Mi"
	r := setupReconciler()
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "group"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg",
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName},
			ThinPools:             []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "2Ti"}},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse(vgSize), ExtentSize: resource.MustParse("4Mi")},
	}
	pv := internal.PVData{PVName: "/dev/loop0", VGName: "vg", VGUuid: "uuid", PVSize: resource.MustParse(vgSize)}
	r.sdsCache.StorePVs([]internal.PVData{pv}, bytes.Buffer{})
	r.sdsCache.StoreVGs([]internal.VGData{{VGName: "vg", VGUUID: "uuid", VGSize: resource.MustParse(vgSize), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})

	failure2577, _ := r.validateLVGForUpdateFunc(context.Background(), lvg, map[string]v1alpha1.BlockDevice{})
	valid, reason := failure2577.message == "", failure2577.message
	require.False(t, valid, reason)
	require.Contains(t, reason, "Thin-pool big requests 2Ti, more than the Volume Group provides with the devices being added, "+vgSize+".")
	require.NotContains(t, reason, "devices of the group provide")
}

// The check that a pool of the whole group has no other pool next to it
// measures the group by its devices on the update, as on the create. The
// group LVM reports is smaller than its devices by the metadata of its PVs, so
// a pool between the two passed the create next to another pool and then
// failed every update with "requests size of full VG space". Next to other
// pools such a pool is an ordinary pool: it passes both, and the queue of
// spec.thinPools creates it or reports that it does not fit. A pool of the size
// of the devices or more next to another pool, 100% among them, still fails
// both; alone it is a pool of the whole group and passes.
func TestWholeGroupCheckMeasuresTheGroupByItsDevices(t *testing.T) {
	const (
		// Two devices of 1Ti; LVM keeps one extent of 4Mi of each for the
		// metadata of its PV.
		device = "1Ti"
		pvSize = "1048572Mi"
		vgSize = "2097144Mi"
	)
	small := v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "small", Size: "1Gi"}
	for _, tc := range []struct {
		name  string
		alone bool
		pool  string
		want  bool
		// refusal is what the reason of a failed validation says.
		refusal string
	}{
		{name: "between_the_group_and_the_devices", pool: "2097148Mi", want: true},
		{name: "the_group_lvm_reports", pool: vgSize, want: true},
		{name: "the_devices", pool: "2Ti", refusal: "full VG space"},
		{name: "larger_than_the_devices", pool: "2097156Mi", refusal: "more than the devices of the group provide"},
		{name: "whole_percentage", pool: "100%", refusal: "full VG space"},
		{name: "alone/between_the_group_and_the_devices", alone: true, pool: "2097148Mi", want: true},
		{name: "alone/the_devices", alone: true, pool: "2Ti", want: true},
	} {
		pools := []v1alpha1.LVMVolumeGroupThinPoolSpec{small, {Name: "big", Size: tc.pool}}
		if tc.alone {
			pools = pools[1:]
		}
		for _, update := range []bool{false, true} {
			t.Run(map[bool]string{false: "create/", true: "update/"}[update]+tc.name, func(t *testing.T) {
				r := setupReconciler()
				lvg := &v1alpha1.LVMVolumeGroup{
					ObjectMeta: metav1.ObjectMeta{Name: "group"},
					Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: pools},
					Status:     v1alpha1.LVMVolumeGroupStatus{ExtentSize: resource.MustParse("4Mi")},
				}
				devices := map[string]v1alpha1.BlockDevice{}
				for _, name := range []string{"a", "b"} {
					devices[name] = v1alpha1.BlockDevice{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: v1alpha1.BlockDeviceStatus{Path: "/dev/" + name, Size: resource.MustParse(device), Consumable: !update}}
				}
				var valid bool
				var reason string
				if update {
					lvg.Status.VGSize = resource.MustParse(vgSize)
					r.sdsCache.StorePVs([]internal.PVData{
						{PVName: "/dev/a", VGName: "vg", VGUuid: "uuid", PVSize: resource.MustParse(pvSize)},
						{PVName: "/dev/b", VGName: "vg", VGUuid: "uuid", PVSize: resource.MustParse(pvSize)},
					}, bytes.Buffer{})
					r.sdsCache.StoreVGs([]internal.VGData{{VGName: "vg", VGUUID: "uuid", VGSize: resource.MustParse(vgSize), VGFree: resource.MustParse(vgSize), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
					failure2642, _ := r.validateLVGForUpdateFunc(context.Background(), lvg, devices)
					valid, reason = failure2642.message == "", failure2642.message
				} else {
					failure2644 := r.validateLVGForCreateFunc(context.Background(), lvg, devices)
					valid, reason = failure2644.message == "", failure2644.message
				}
				require.Equal(t, tc.want, valid, reason)
				if !tc.want {
					require.Contains(t, reason, "Thin-pool big request")
					require.Contains(t, reason, tc.refusal)
					require.NotContains(t, reason, "Thin-pool small", "the pool next to it is not named")
				}
			})
		}
	}
}

// A thin pool not created yet that reaches the size of the existing Volume
// Group is created on the whole group — its data, its metadata step, then
// lvextend -l 100%VG — only when it is the one pool of spec.thinPools. Next to
// another pool it is created by its size, and when it does not fit it is not
// created yet and the group names the shortfall: 100%FREE and 100%VG would
// hand it whatever the other pools leave.
func TestPoolNextToOthersIsNotCreatedOnTheWholeGroup(t *testing.T) {
	const group = 2560 * queueGi
	for _, tc := range []struct {
		name  string
		alone bool
		pool  string
	}{
		// Larger than the group LVM reports, not than its devices.
		{name: "larger_than_the_group", pool: "2621444Mi"},
		{name: "the_group", pool: "2560Gi"},
		{name: "alone/larger_than_the_group", alone: true, pool: "2621444Mi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "small", Size: "1Ti", AllocationLimit: "150%"}, {Name: "big", Size: tc.pool, AllocationLimit: "150%"}}
			pools := map[string][2]uint64{"small": {queueTi, 2 * queueGi}}
			free := group - queueTi - 4*queueGi
			if tc.alone {
				specs, pools, free = specs[1:], nil, group
			}
			f := newQueueFixture(t, specs, pools, 2*queueGi, free)
			vg := *f.r.sdsCache.FindVG("vg")
			vg.VGFree = *byteQuantity(f.free)

			err := f.r.reconcileThinPoolsIfNeeded(context.Background(), f.group, vg, append([]internal.LVData(nil), f.lvs...))
			if tc.alone {
				require.NoError(t, err)
				require.Equal(t, []string{"create:big", "metadata:big", "data:big"}, f.ran, "the one pool of the spec takes the whole group")
				require.Positive(t, f.createSizes["big"][0], "its data leave the reserve of its metadata free")
				require.Zero(t, f.free)
				return
			}
			require.Empty(t, f.createSizes["big"], "a pool next to another one is not created on the whole group")
			require.Zero(t, f.grows["big"])
			require.False(t, f.created["big"], "the pool does not fit next to the other one")
			var deferral *thinPoolGrowthDeferred
			require.ErrorAs(t, err, &deferral, "a pool without room is a shortage, not a failure")
			require.Contains(t, deferral.unplaced, "thin pool big is not created yet: it needs ")
		})
	}
}

// The creation of a group takes the same rule: a pool whose size aligned to
// the extent reaches the group is created on the whole group only when it is
// the one pool of the spec. 99% of a group of 50 extents rounds up to the whole
// group and passes the validation next to another pool, which rounds a
// percentage down.
func TestNewGroupCreatesPoolNextToOthersByItsSize(t *testing.T) {
	const size = uint64(200) << 20
	for _, alone := range []bool{false, true} {
		t.Run(map[bool]string{false: "next_to_another_pool", true: "alone"}[alone], func(t *testing.T) {
			r, commands, group, vg, _ := creationBudgetFixture(t, size, size, 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "small", Size: "8Mi", AllocationLimit: "150%"}, {Name: "big", Size: "99%", AllocationLimit: "150%"}}
			if alone {
				group.Spec.ThinPools = group.Spec.ThinPools[1:]
			}
			devices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Size: *byteQuantity(size), Path: "/dev/example", Consumable: true}}}
			ctx := context.Background()
			require.NoError(t, r.cl.Create(ctx, group))
			failure2721 := r.validateLVGForCreateFunc(ctx, group, devices)
			valid, reason := failure2721.message == "", failure2721.message
			require.True(t, valid, reason)

			l := newLVMState(t, vg, size, nil)
			commands.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/example"}}, "pvs", bytes.Buffer{}, nil)
			commands.EXPECT().CreateVGLocal("vg", "many", []string{"/dev/example"}).Return("vgcreate", nil)
			commands.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/example"}).Return("udev", nil)
			commands.EXPECT().GetVG("vg").Return(vg, "vgs", bytes.Buffer{}, nil)
			l.expect(commands)

			retry, err := r.reconcileLVGCreateFunc(ctx, group, devices)
			require.NoError(t, err)
			require.Equal(t, !alone, retry > 0, "the pool that does not fit must be retried without relying on a scan event")
			if alone {
				require.Equal(t, []string{"create:big", "data:big"}, l.ran, "the one pool of the spec takes the whole group")
				require.Zero(t, l.free)
				return
			}
			require.True(t, l.created["small"])
			require.Empty(t, l.createSizes["big"], "a pool next to another one is not created on the whole group")
			require.False(t, l.created["big"], "the pool does not fit next to the other one")
		})
	}
}

// A pool next to other pools grows by its size, bounded by what the group has
// free for it, even when its target reaches the group: lvextend -l 100%VG
// would take every free extent, the room of the pools after it included. Only
// the one pool of the spec grows on the whole group.
func TestPoolNextToOthersDoesNotGrowOnTheWholeGroup(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "small", Size: "1Ti", AllocationLimit: "150%"}, {Name: "big", Size: "99%", AllocationLimit: "150%"}}
	pools := map[string][2]uint64{"small": {queueTi, 8 * queueGi}, "big": {queueTi, 8 * queueGi}}
	free := 512 * queueGi
	f := newQueueFixture(t, specs, pools, 8*queueGi, free)
	actual := f.lvs[f.index("big")]
	budget, err := pendingPoolPhysicalBudget("vg", poolEntries(specs, "big"), f.group.Status.VGSize, resource.MustParse("4Mi"), f.lvs)
	require.NoError(t, err)

	require.NoError(t, f.r.extendThinPoolWithReserve(context.Background(), f.group, specs[1], actual, f.group.Status.VGSize, &budget, withFree(*f.r.sdsCache.FindVG("vg"), free), 0, false))
	require.Greater(t, f.grown["big"], int64(queueTi), "the pool grows into the free space")
	require.LessOrEqual(t, f.grown["big"], int64(queueTi+free), "the pool grows no further than the free space")
}

// duplicateLimitOutcome is what one reconcile of a queueFixture did to the
// Volume Group: the arguments of its commands and what they left.
type duplicateLimitOutcome struct {
	MetadataTargets map[string][]uint64
	CreateSizes     map[string][]int64
	Grown           map[string]int64
	Sizes           map[string]int64
	Free            uint64
	Result          string
	Limit           string
}

// acted tells whether a command took space for the pool.
func (o duplicateLimitOutcome) acted() bool {
	return len(o.Grown) > 0 || len(o.CreateSizes) > 0 && o.Sizes["a"] > 0
}

// runDuplicateLimit reconciles a group whose spec names the pool a twice, with
// the sizes and the allocation limits of the two entries given, on the update
// path or, with newGroup, through the creation of a new group's pools.
func runDuplicateLimit(t *testing.T, sizes, limits [2]string, pools map[string][2]uint64, free uint64, newGroup bool) duplicateLimitOutcome {
	t.Helper()
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: sizes[0], AllocationLimit: limits[0]}, {Name: "a", Size: sizes[1], AllocationLimit: limits[1]}}
	f := newQueueFixture(t, specs, pools, 16*queueMi, free)
	o := duplicateLimitOutcome{}
	if newGroup {
		vg := *f.r.sdsCache.FindVG("vg")
		vg.VGFree = *byteQuantity(free)
		unplaced, failed, err := f.r.createThinPools(context.Background(), f.group, vg, resource.MustParse("4Mi"))
		o.Result = fmt.Sprintf("unplaced=%q failed=%q err=%v", unplaced, failed, err)
	} else {
		condition := f.reconcile()
		o.Result = condition.Message
		if containsCreatedPool(f.lvs, "vg", "a") {
			status, err := f.r.poolStatusSource.PoolStatus(*f.group, f.r.poolStatusSource.Figures.Latest(), "a", logger.NewNop())
			require.NoError(t, err)
			o.Limit = status.AllocationLimit
		}
	}
	o.MetadataTargets, o.CreateSizes, o.Grown, o.Free = f.metadataTargets, f.createSizes, f.grown, f.free
	o.Sizes = map[string]int64{}
	for _, lv := range f.lvs {
		o.Sizes[lv.LVName] = lv.LVSize.Value()
	}
	logOnFailure(t, "sizes=%v limits=%v outcome=%+v", sizes, limits, o)
	return o
}

// A legacy spec may name a thin pool twice. Publication takes the allocation
// limit of the pool from its last entry, and so do the physical steps of the
// agent: the metadata step after the creation of a new pool on both paths
// that create one, the metadata step of a growth and the budget checked
// before and after it.
// The size and the place in the queue stay those of each entry. Two specs
// that differ only in the limit of the earlier entry therefore run the same
// commands with the same arguments, and in a tight group both act or both
// wait; raising the limit of the last entry changes the commands and the
// published limit. The entries of different sizes tell the limit of the last
// entry from the whole last entry: the earlier, larger one still sets the
// target.
func TestDuplicateEntriesOfAPoolTakeTheLimitOfTheLastOne(t *testing.T) {
	growth := map[string][2]uint64{"a": {512 * queueGi, 16 * queueMi}}
	for _, tc := range []struct {
		name     string
		sizes    [2]string
		pools    map[string][2]uint64
		free     uint64
		newGroup bool
		// acts is what the reference spec, both entries at 100%, does at
		// this free space.
		acts bool
		// controlDiffers tells whether the last entry at 9999% changes the
		// outcome: in a group where neither limit fits, both wait.
		controlDiffers bool
	}{
		// 513 GiB at a 64 KiB chunk takes 772 MiB of metadata at 100% and
		// the ceiling of 16192 MiB at 9999%; with the spare growing along,
		// the step of 100% fits in 4 GiB, the one of 9999% does not, and
		// in 2 GiB neither does.
		{name: "growth/roomy", sizes: [2]string{"513Gi", "513Gi"}, pools: growth, free: 64 * queueGi, acts: true, controlDiffers: true},
		{name: "growth/tight", sizes: [2]string{"513Gi", "513Gi"}, pools: growth, free: 4 * queueGi, acts: true, controlDiffers: true},
		{name: "growth/short", sizes: [2]string{"513Gi", "513Gi"}, pools: growth, free: 2 * queueGi},
		{name: "growth_of_different_sizes", sizes: [2]string{"600Gi", "513Gi"}, pools: growth, free: 200 * queueGi, acts: true, controlDiffers: true},
		// A pool of 100 GiB at the 128 KiB chunk lvcreate picks is created
		// with 52 MiB of metadata; its metadata step asks for the 75 MiB
		// 100% requires and for about 5 GiB at 9999%. 200 GiB hold either
		// step; 101 GiB hold the first, and of the second the extents that
		// fit.
		{name: "creation/roomy", sizes: [2]string{"100Gi", "100Gi"}, free: 200 * queueGi, acts: true, controlDiffers: true},
		{name: "creation/tight", sizes: [2]string{"100Gi", "100Gi"}, free: 101 * queueGi, acts: true, controlDiffers: true},
		{name: "creation_of_a_new_group/roomy", sizes: [2]string{"100Gi", "100Gi"}, free: 200 * queueGi, newGroup: true, acts: true, controlDiffers: true},
		{name: "creation_of_a_new_group/tight", sizes: [2]string{"100Gi", "100Gi"}, free: 101 * queueGi, newGroup: true, acts: true, controlDiffers: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reference := runDuplicateLimit(t, tc.sizes, [2]string{"100%", "100%"}, tc.pools, tc.free, tc.newGroup)
			require.Equal(t, tc.acts, reference.acted(), "the reference spec must act at this free space for the case to tell anything")
			earlier := runDuplicateLimit(t, tc.sizes, [2]string{"9999%", "100%"}, tc.pools, tc.free, tc.newGroup)
			require.Equal(t, reference, earlier, "the limit of the earlier entry of a pool changes nothing")
			control := runDuplicateLimit(t, tc.sizes, [2]string{"100%", "9999%"}, tc.pools, tc.free, tc.newGroup)
			if tc.controlDiffers {
				require.NotEqual(t, reference, control, "the limit of the last entry of a pool is the one that acts")
			}
			if tc.pools != nil {
				require.Equal(t, "100%", reference.Limit)
				require.Equal(t, "9999%", control.Limit, "the published limit is that of the last entry")
			}
			if tc.name == "growth_of_different_sizes" {
				require.Equal(t, int64(600*queueGi), reference.Grown["a"], "the earlier, larger entry sets the target of the pool")
			}
		})
	}
}

// The metadata step of a growth asks LVM for what the limit of the last entry
// of the pool requires, whatever the limit of an earlier one, and the figure
// is checked by itself, not through the published limit. A pool of 512 GiB at
// a 64 KiB chunk with 3 GiB of metadata grows to 1 TiB at 300%: 64 bytes for
// each of the 3 x 16 Mi chunks the limit promises and 32 bytes for each of
// the 16 Mi data chunks make 3072 + 512 = 3584 MiB. At 100% it would need
// 1536 MiB, which the 3 GiB it has cover, so no step would run at all.
func TestDuplicateEntriesGrowTheMetadataToTheLimitOfTheLastOne(t *testing.T) {
	for _, earlier := range []string{"100%", "9999%"} {
		t.Run(earlier, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: earlier}, {Name: "a", Size: "1Ti", AllocationLimit: "300%"}}
			f := newQueueFixture(t, specs, map[string][2]uint64{"a": {512 * queueGi, 3 * queueGi}}, 3*queueGi, 600*queueGi)
			f.validate()
			f.reconcile()
			require.Equal(t, []uint64{3584 * queueMi}, f.metadataTargets["a"], "the metadata step sizes the metadata by the limit of the last entry")
			require.Equal(t, int64(queueTi), f.grown["a"])
		})
	}
}

// The limit of a pool is that of the last entry of its own name, not of the
// last entry of the spec. The pool a, last at 100%, is created with 100 GiB
// of data in 103 GiB of free space, and its metadata step after the creation
// asks for the 75 MiB 100% requires; the pool b after it, 2 GiB at 9999%, is
// then created from what is left. Were a judged by the 9999% of b, its step
// would ask for about 5 GiB, take the extents that fit, and leave b no room.
func TestDuplicateEntriesTakeTheLastLimitOfTheirOwnName(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "100Gi", AllocationLimit: "9999%"}, {Name: "a", Size: "100Gi", AllocationLimit: "100%"}, {Name: "b", Size: "2Gi", AllocationLimit: "9999%"}}
	f := newQueueFixture(t, specs, nil, 0, 103*queueGi)
	f.validate()
	f.reconcile()
	require.True(t, f.created["a"], "the pool a is created")
	require.Equal(t, int64(100*queueGi), f.lvs[f.index("a")].LVSize.Value())
	require.Equal(t, []uint64{75 * queueMi}, f.metadataTargets["a"], "the metadata step of a takes the limit of its own last entry")
	require.True(t, f.created["b"], "the pool b after it has room left")
}

// The shortage of a growth names the entry that waits, with its own size, even
// though the metadata step took the limit of the last entry: the reason the
// pool stays below its earlier, larger entry is published on the pool. The
// pool of 512 GiB cannot grow to the 600 GiB of its first entry in 2 GiB of
// free space; its second entry, at 512 GiB, is already met.
func TestDuplicateEntriesReportTheShortageOfTheirOwnEntry(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "600Gi", AllocationLimit: "9999%"}, {Name: "a", Size: "512Gi", AllocationLimit: "100%"}}
	f := newQueueFixture(t, specs, map[string][2]uint64{"a": {512 * queueGi, 3 * queueGi}}, 3*queueGi, 2*queueGi)
	f.validate()
	f.reconcile()
	require.Contains(t, f.poolMessage("a"), fmt.Sprintf("Thin pool a stays at %d, below requested 600Gi:", 512*queueGi))
}

// Growth fixtures allow the independent declaration tag introduced on pool
// reconciliation. TestReconcileThinPoolsTagsTheDeclaredPools checks the exact
// tag calls.
func commandsWithPoolTagging(t *testing.T) *mock_utils.MockCommands {
	t.Helper()
	commands := mock_utils.NewMockCommands(gomock.NewController(t))
	commands.EXPECT().LVChangeAddTag(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().Return("lvchange", nil)
	return commands
}

// lvmDefaultMetadata is the metadata a fixture of lvcreate gives a pool of
// size at chunk: 64 bytes for each chunk of the data, at least 2 MiB, as LVM
// estimates them when it is given no size of its own.
func lvmDefaultMetadata(size, chunk uint64) uint64 {
	return max(lvmPoolMetadataEstimate(size, chunk), 2<<20)
}
