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
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// creationCommandLines records, for each pool, the lvcreate the production
// command builder makes of every creation the reconciler asks for: the
// builder runs under a cancelled context, which stops the command before it
// starts. The calls go on to the commands it wraps.
type creationCommandLines struct {
	utils.Commands
	t     *testing.T
	lines map[string][]string
}

func (c *creationCommandLines) record(pool string, build func(context.Context, utils.Commands) (string, error)) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	line, err := build(ctx, utils.NewCommands())
	require.ErrorIs(c.t, err, context.Canceled)
	c.lines[pool] = append(c.lines[pool], line)
}

func (c *creationCommandLines) CreateThinPool(ctx context.Context, name, vg, lvg string, size int64) (string, error) {
	c.record(name, func(ctx context.Context, builder utils.Commands) (string, error) {
		return builder.CreateThinPool(ctx, name, vg, lvg, size)
	})
	return c.Commands.CreateThinPool(ctx, name, vg, lvg, size)
}

func (c *creationCommandLines) CreateThinPoolFullVGSpace(ctx context.Context, name, vg, lvg string) (string, error) {
	c.record(name, func(ctx context.Context, builder utils.Commands) (string, error) {
		return builder.CreateThinPoolFullVGSpace(ctx, name, vg, lvg)
	})
	return c.Commands.CreateThinPoolFullVGSpace(ctx, name, vg, lvg)
}

// A thin pool is created as lvcreate run by hand creates it, with neither a
// chunk nor a size of its metadata, so that LVM chooses them from lvm.conf of
// the node, the profile of the group and the hints of the device: either flag
// changes what it picks — -c replaces the chunk, and --poolmetadatasize,
// unless lvm.conf or the profile sets the chunk, has LVM fit it to that size
// instead of following the chunk policy and the hints of the device. It is so
// on both paths that create a pool, the creation of a new group and the
// update, for a pool of a size of its own and for the pool of the whole group,
// whether it is created by its data or with -l 100%FREE, and each pool is
// created by one lvcreate, with no command before it on the same pool. That
// lvcreate tags the pool with its LVMVolumeGroup.
func TestThinPoolIsCreatedWithNeitherAChunkNorAMetadataSize(t *testing.T) {
	for _, tc := range []struct {
		name string
		size string
		// foreign is a pool outside the spec whose metadata the spare lags,
		// so that the reserve of the pool of the whole group does not fit.
		foreign bool
		full    bool
	}{
		{name: "of_a_size"},
		{name: "whole_group", size: "100%"},
		{name: "whole_group_without_room_for_the_reserve", size: "100%", foreign: true, full: true},
	} {
		for _, path := range []string{"create", "update"} {
			if tc.foreign && path == "create" {
				// A group being created has no pool outside the spec.
				continue
			}
			t.Run(tc.name+"/"+path, func(t *testing.T) {
				specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "10Gi", AllocationLimit: "150%"}}
				if tc.size != "" {
					specs[0].Size = tc.size
				}
				const size = 20 * queueGi
				free := size
				if tc.foreign {
					free = queueGi
				}
				f := newQueueFixtureOf(t, size, specs, nil, 8*queueMi, free)
				if tc.foreign {
					f.lvs = append(f.lvs,
						internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "foreign", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(10 * queueGi), ChunkSize: resource.MustParse("64Ki"), MetadataLv: "[foreign_tmeta]"},
						internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[foreign_tmeta]", LVSize: *byteQuantity(1200 * queueMi)})
				}
				lines := &creationCommandLines{Commands: f.commands, t: t, lines: map[string][]string{}}
				f.r.commands = lines
				vg := withFree(f.vg, f.free)
				if path == "create" {
					unplaced, failed, err := f.r.createThinPools(context.Background(), f.group, vg, resource.MustParse("4Mi"))
					require.NoError(t, err)
					require.Empty(t, unplaced)
					require.Empty(t, failed)
				} else {
					require.NoError(t, f.r.reconcileThinPoolsIfNeeded(context.Background(), f.group, vg, slices.Clone(f.lvs)))
				}
				require.True(t, f.created["pool"])
				require.Len(t, lines.lines["pool"], 1, "one lvcreate creates the pool: %q", lines.lines["pool"])
				args := strings.Fields(lines.lines["pool"][0])
				require.NotContains(t, args, "-c", "lvcreate %q", args)
				require.NotContains(t, args, "--chunksize")
				require.NotContains(t, args, "--poolmetadatasize")
				require.NotContains(t, args, "--test")
				require.Equal(t, tc.full, slices.Contains(args, "100%FREE"), "lvcreate %q", args)
				tag := slices.Index(args, "--addtag")
				require.Positive(t, tag, "lvcreate %q does not tag the pool", args)
				require.Equal(t, declaredThinPoolTag(f.group.Name), args[tag+1], "lvcreate %q tags the pool with another name than its LVMVolumeGroup", args)
				require.Equal(t, "create:pool", f.ran[0], "nothing runs on the group before lvcreate")
			})
		}
	}
}

// The metadata of a created pool grow to the budget at the chunk LVM chose,
// read from the listing after lvcreate, whatever the chunk: a power of two or
// not. A pool of 100 GiB at 150% needs 128 bytes for each chunk of its data.
func TestCreatedPoolGrowsItsMetadataByTheChunkLVMChose(t *testing.T) {
	for _, tc := range []struct {
		chunk, target uint64
	}{
		{64 << 10, 209715200},
		{256 << 10, 52428800},
		// The chunk of the performance policy on a device that hints at
		// 256 KiB: 136533 and a third chunks, 17476266 and two thirds
		// bytes, rounded up.
		{768 << 10, 17476267},
	} {
		t.Run(byteQuantity(tc.chunk).String(), func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100Gi", AllocationLimit: "150%"}}
			f := newQueueFixture(t, specs, nil, 0, 200*queueGi)
			f.lvmChunk = tc.chunk
			f.reconcile()
			require.True(t, f.created["pool"])
			require.Equal(t, []uint64{tc.target}, f.metadataTargets["pool"], "one metadata step to the budget at the chunk of the pool")
			require.GreaterOrEqual(t, f.size("[pool_tmeta]"), tc.target)
		})
	}
}

// The creation of a pool goes lvcreate, read, metadata step, read, before the
// next pool of the spec is created: the step is sized by what the read shows,
// and the next pool by what the read after the step shows. The step is one
// command, to the budget of the pool. Two pools of 100 GiB at a chunk of
// 128 KiB are created with 52 MiB of metadata; their budget is 100 MiB.
func TestCreationReadsTheGroupBetweenItsSteps(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "100Gi", AllocationLimit: "150%"}, {Name: "second", Size: "100Gi", AllocationLimit: "150%"}}
	f := newQueueFixture(t, specs, nil, 0, 300*queueGi)
	f.reconcile()
	at := slices.Index(f.trace, "create:first")
	require.GreaterOrEqual(t, at, 0, "trace %q", f.trace)
	require.Equal(t, []string{"create:first", "read", "metadata:first", "read", "create:second", "read", "metadata:second", "read"}, f.trace[at:])
	require.Equal(t, []uint64{100 * queueMi}, f.metadataTargets["first"])
	require.Equal(t, []uint64{100 * queueMi}, f.metadataTargets["second"])
}

// A pool takes no metadata step when lvcreate gave it the metadata its budget
// asks for already, whatever its occupancy; and when it did not, it takes the
// step though a pool just created is empty: the step is one of the creation,
// and the 50% from which the MetadataExtender steps does not apply to it. A
// pool of 1 GiB at 128 KiB is created with 4 MiB of metadata, above the least
// metadata of 2 MiB its budget comes to; a pool of 100 GiB with 52 MiB, below
// its 100 MiB.
func TestCreatedPoolTakesTheMetadataStepByItsBudgetAlone(t *testing.T) {
	t.Run("budget_covered", func(t *testing.T) {
		f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Gi", AllocationLimit: "150%"}}, nil, 0, 10*queueGi)
		f.reconcile()
		require.True(t, f.created["pool"])
		require.Empty(t, f.metadataTargets["pool"], "no step for metadata at the budget")
	})
	t.Run("empty_pool_below_its_budget", func(t *testing.T) {
		f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100Gi", AllocationLimit: "150%"}}, nil, 0, 200*queueGi)
		f.reconcile()
		require.Equal(t, []uint64{100 * queueMi}, f.metadataTargets["pool"], "the step of an empty pool below its budget")
	})
}

// A pool of a size of its own is created at its size when its data fit what
// the group has, its metadata budget or not; what the room after lvcreate does
// not hold of the budget is a deficit of the pool, not a pool left uncreated
// and not a failure of the group. The step does not take the room held for
// the metadata step of the other pools of the spec: pool a is 85% occupied,
// and the reserve holds its step. A pool of 100 GiB is created with 52 MiB of
// metadata and a spare of 52 MiB; 40 MiB are left free besides the reserve,
// room for 20 MiB of metadata and 20 MiB of spare: the step goes to 72 MiB,
// short of the 100 MiB of the budget.
func TestCreatedPoolTakesWhatFitsOutsideTheReserve(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, {Name: "new", Size: "100Gi", AllocationLimit: "150%"}}
	const reserve = 4064 * queueMi
	f := newQueueFixture(t, specs, map[string][2]uint64{"a": {queueTi, 16 * queueMi}}, 16*queueMi, reserve+100*queueGi+(52+36)*queueMi+40*queueMi)
	measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": metadataLine(3500, 4096)})
	require.Equal(t, reserve, f.r.metadataExtensionReserve(f.group, "new", f.free), "the reserve must hold the step of a for the test to tell anything")
	f.reconcile()
	require.Equal(t, []int64{100 * int64(queueGi)}, f.createSizes["new"], "the pool is created at its size")
	require.Equal(t, []uint64{72 * queueMi}, f.metadataTargets["new"], "the step takes the extents that fit outside the reserve")
	require.GreaterOrEqual(t, f.free, reserve, "the room held for a stays free")
}

// The metadata step after a creation costs the growth of the spare to the
// largest metadata of the group, as any metadata step does, and not to the
// metadata of the pool, as lvcreate grows it: pool foreign, outside the spec,
// has 1200 MiB of metadata and a spare of 8 MiB lags them. A pool of 100 GiB
// is created with 52 MiB of metadata, and the spare grows to them; its step to
// 100 MiB would grow the spare to 1200 MiB, and 200 MiB free do not hold that.
// Costed to the metadata of the pool, the step would take 96 MiB.
func TestCreatedPoolCostsTheSpareToTheLargestMetadataOfTheGroup(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "new", Size: "100Gi", AllocationLimit: "150%"}}
	f := newQueueFixture(t, specs, nil, 8*queueMi, 100*queueGi+(52+44)*queueMi+200*queueMi)
	f.lvs = append(f.lvs,
		internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "foreign", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(10 * queueGi), ChunkSize: resource.MustParse("64Ki"), MetadataLv: "[foreign_tmeta]"},
		internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[foreign_tmeta]", LVSize: *byteQuantity(1200 * queueMi)})
	f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
	require.NoError(t, f.r.reconcileThinPoolsIfNeeded(context.Background(), f.group, withFree(f.vg, f.free), slices.Clone(f.lvs)))
	require.True(t, f.created["new"])
	require.Equal(t, 52*queueMi, f.size("[lvol0_pmspare]"), "lvcreate grows the spare to the metadata of its pool")
	require.Empty(t, f.metadataTargets["new"], "no step whose spare does not fit")
	require.Equal(t, 200*queueMi, f.free)
}

// leaveTheSpareShort answers a metadata step of f as LVM does when the group
// has room for the metadata and not for the growth of the spare to them: the
// metadata grow to the size sent and the spare stays as it is. warned is the
// warning LVM prints then with exit 0. Without it the step exits 0 and says
// nothing of the room, which no run of LVM is known to do: the listing alone
// then tells that the step did not do what it was sent for.
func leaveTheSpareShort(f *queueFixture, warned bool) func(string, uint64) (bool, error) {
	return func(pool string, target uint64) (bool, error) {
		tmeta := "[" + pool + "_tmeta]"
		f.free -= lvmRound(target) - f.size(tmeta)
		f.setSize(tmeta, lvmRound(target))
		if !warned {
			return true, nil
		}
		return true, fmt.Errorf("thin pool metadata spare: %w:   WARNING: Insufficient free space for pool metadata spare", utils.ErrInsufficientSpace)
	}
}

// The outcome of the metadata step is read from the listing after it, and the
// listing is judged against the size the step was sent with, not against the
// budget: a step that took the extents that fit is carried out, and the rest
// of the budget is a deficit of its own. A listing below the size sent, after
// exit 0 with no word of the room, tells nothing: the pool reports it and the
// pass is retried. A refusal for want of room, or a spare LVM left short with
// exit 0, is a shortage: the spare is named in the message of the pool, and
// the deficit series do not count it.
func TestCreatedPoolMetadataStepIsJudgedByTheListingAfterIt(t *testing.T) {
	const fits = 100*queueGi + (52+52)*queueMi
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100Gi", AllocationLimit: "150%"}}
	t.Run("partial_step", func(t *testing.T) {
		f := newQueueFixture(t, specs, nil, 0, fits+40*queueMi)
		f.reconcile()
		require.Equal(t, []uint64{72 * queueMi}, f.metadataTargets["pool"])
		require.Equal(t, 72*queueMi, f.size("[pool_tmeta]"))
		require.NotContains(t, f.poolMessage("pool"), "after extension", "a partial step carried out is no unknown outcome")
	})
	t.Run("not_an_extent", func(t *testing.T) {
		f := newQueueFixture(t, specs, nil, 0, fits+4*queueMi)
		f.reconcile()
		require.True(t, f.created["pool"])
		require.Empty(t, f.metadataTargets["pool"], "no command when not one extent fits with the spare after it")
	})
	t.Run("short_listing_after_exit_0", func(t *testing.T) {
		f := newQueueFixture(t, specs, nil, 0, 200*queueGi)
		f.metadataAnswer = func(string, uint64) (bool, error) { return true, nil }
		requeue := f.reconcileWaiting()
		require.Equal(t, []uint64{100 * queueMi}, f.metadataTargets["pool"])
		require.Positive(t, requeue, "an outcome not known is retried")
		require.Contains(t, f.poolMessage("pool"), "metadata is 54525952 bytes after extension to 104857600 bytes")
	})
	t.Run("spare_left_short", func(t *testing.T) {
		f := newQueueFixture(t, specs, nil, 0, 200*queueGi)
		f.metadataAnswer = leaveTheSpareShort(f, true)
		f.reconcile()
		require.Equal(t, 100*queueMi, f.size("[pool_tmeta]"))
		require.Equal(t, 52*queueMi, f.size("[lvol0_pmspare]"))
		require.Contains(t, f.poolMessage("pool"), "metadata spare is 54525952 bytes, below the largest thin pool metadata in the Volume Group, 104857600 bytes")
		// The metadata are at their budget: the spare left short is no
		// deficit of them.
		f.scanned()
		for reason, value := range sampleCreatedPool(t, f) {
			require.Zero(t, value, reason)
		}
	})
	t.Run("refused_for_want_of_room", func(t *testing.T) {
		f := newQueueFixture(t, specs, nil, 0, 200*queueGi)
		f.metadataAnswer = func(string, uint64) (bool, error) { return true, lvmNoRoom() }
		f.reconcile()
		require.Equal(t, 52*queueMi, f.size("[pool_tmeta]"))
	})
}

// A spare a metadata step left short — of a creation or of a growth — stays
// named in the message of the pool until it covers the largest metadata of
// the group, the pool measured since, or the pool leaves the spec: the spare
// is shared by the group, and a later pass that wants no step of the pool says
// nothing of it. A shortfall of the metadata of the step itself goes as soon
// as the reconcile no longer wants its target: the deficit of the pool is
// published on its own.
func TestSpareLeftShortByAStepIsNamedUntilItCoversTheGroup(t *testing.T) {
	type path struct {
		pool string
		new  func(t *testing.T) *queueFixture
	}
	for _, p := range []path{
		{"pool", func(t *testing.T) *queueFixture {
			return newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100Gi", AllocationLimit: "150%"}}, nil, 0, 200*queueGi)
		}},
		{"a", func(t *testing.T) *queueFixture {
			return newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}}, map[string][2]uint64{"a": {512 * queueGi, 16 * queueMi}}, 16*queueMi, 1500*queueGi)
		}},
	} {
		name := map[string]string{"pool": "creation", "a": "growth"}[p.pool]
		tmeta := "[" + p.pool + "_tmeta]"
		short := func(t *testing.T) *queueFixture {
			f := p.new(t)
			f.metadataAnswer = leaveTheSpareShort(f, true)
			f.reconcile()
			require.Len(t, f.metadataTargets[p.pool], 1, "the step must run for the test to tell anything")
			require.Less(t, f.size("[lvol0_pmspare]"), f.size(tmeta), "the spare must be left short for the test to tell anything")
			require.Contains(t, f.poolMessage(p.pool), "metadata spare is")
			f.metadataAnswer = nil
			return f
		}
		t.Run(name+"/the_next_pass", func(t *testing.T) {
			f := short(t)
			f.reconcile()
			require.Less(t, f.size("[lvol0_pmspare]"), f.size(tmeta))
			require.Contains(t, f.poolMessage(p.pool), "metadata spare is", "the spare is still short")
		})
		t.Run(name+"/the_spare_grown", func(t *testing.T) {
			f := short(t)
			f.free -= f.size(tmeta) - f.size("[lvol0_pmspare]")
			f.setSize("[lvol0_pmspare]", f.size(tmeta))
			f.scanned()
			measureMetadataPoolsWith(t, f.r, "", map[string]string{p.pool: metadataLine(1, f.size(tmeta)/4096)})
			require.NotContains(t, f.poolMessage(p.pool), "metadata spare is", "the spare covers the group, the pool measured since")
		})
		t.Run(name+"/dropped_from_spec", func(t *testing.T) {
			// The pool leaves the spec with the spare still short: the
			// record goes with it, so that a pool of the same name put back
			// in the spec does not inherit it.
			f := short(t)
			f.group.Spec.ThinPools = nil
			require.NoError(t, f.r.cl.Update(context.Background(), f.group))
			_, err := f.r.reconcileLVGUpdateFunc(context.Background(), f.group, nil)
			require.NoError(t, err)
			require.Less(t, f.size("[lvol0_pmspare]"), f.size(tmeta), "the spare must still be short for the test to tell anything")
			require.NotContains(t, f.poolMessage(p.pool), "metadata spare is", "a pool out of the spec keeps no record")
		})
		t.Run(name+"/a_shortfall_of_the_metadata", func(t *testing.T) {
			f := p.new(t)
			f.metadataAnswer = func(string, uint64) (bool, error) { return true, lvmNoRoom() }
			f.reconcile()
			require.Len(t, f.metadataTargets[p.pool], 1, "the step must run for the test to tell anything")
			require.Contains(t, f.poolMessage(p.pool), "after extension to")
			f.metadataAnswer = nil
			if p.pool == "a" {
				// The metadata grew to the target of the growth by another
				// step, the spare still short and the pool not measured since:
				// only the growth, which wants no step now, can retire the
				// record.
				target := lvmRound(f.metadataTargets[p.pool][0])
				f.free -= target - f.size(tmeta)
				f.setSize(tmeta, target)
				f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
			}
			f.reconcile()
			require.Len(t, f.metadataTargets[p.pool], 1, "no step on the next pass")
			require.NotContains(t, f.poolMessage(p.pool), "after extension to", "a target not wanted any more")
		})
	}
	// A step of a creation sent below the target, the target not fitting
	// the room, that LVM takes with the spare left short: the metadata reach
	// the size sent and not the target, and it is the size sent that tells a
	// spare left short from a shortfall of the metadata. A pool of 100 GiB is
	// created with 52 MiB of metadata and a spare of 52 MiB; 40 MiB are left,
	// and the step goes to 72 MiB of its 100 MiB. The growth sends its whole
	// target or nothing, so it has no such step.
	t.Run("creation/a_partial_step/the_next_pass", func(t *testing.T) {
		f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100Gi", AllocationLimit: "150%"}}, nil, 0, 100*queueGi+(52+52)*queueMi+40*queueMi)
		f.metadataAnswer = leaveTheSpareShort(f, true)
		f.reconcile()
		require.Equal(t, []uint64{72 * queueMi}, f.metadataTargets["pool"], "the step must be sent below its target of 100 MiB for the test to tell anything")
		require.Less(t, f.size("[lvol0_pmspare]"), f.size("[pool_tmeta]"), "the spare must be left short for the test to tell anything")
		require.Contains(t, f.poolMessage("pool"), "metadata spare is")
		f.metadataAnswer = nil
		f.reconcile()
		require.Contains(t, f.poolMessage("pool"), "metadata spare is", "the spare is still short")
	})
}

// sampleCreatedPool publishes the pool pool of f on pass with the extender of
// f and returns its deficit series by reason.
func sampleCreatedPool(t *testing.T, f *queueFixture) map[string]float64 {
	t.Helper()
	e := policyExtender(f)
	e.Metrics = monitoring.GetMetrics(t.Name())
	publishPass(t, e, f.r.poolStatusSource.Figures.Latest())
	return deficitReasons(t, t.Name())
}

// scanned stores the group and its volumes as a scan of LVM after the
// commands of f would.
func (f *queueFixture) scanned() {
	vg := withFree(f.vg, f.free)
	f.r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
}

// The creation of a pool does not mark its group outdated, as no growth does:
// until a scan, the cache keeps the free space from before the creation, more
// than there is. The deficit a creation leaves is published by what the
// reason of a deficit is told by: the limit of LVM, whatever the room; the
// occupancy of a pool measured below 50%; and the room, which the cache tells
// only once a scan has stored the group read after the creation. A pool of
// 100 GiB is created with 72 MiB of metadata of its budget of 100 MiB, and no
// room is left.
func TestCreatedPoolDeficitFollowsWhatTheCacheKnows(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100Gi", AllocationLimit: "150%"}}
	short := func(t *testing.T) *queueFixture {
		f := newQueueFixture(t, specs, nil, 0, 100*queueGi+(52+52)*queueMi+40*queueMi)
		f.reconcile()
		require.Equal(t, 72*queueMi, f.size("[pool_tmeta]"), "the creation must leave a deficit for the test to tell anything")
		return f
	}
	t.Run("unmeasured_before_the_scan", func(t *testing.T) {
		f := short(t)
		for reason, value := range sampleCreatedPool(t, f) {
			require.Zero(t, value, "the cache does not show the room taken yet: %s", reason)
		}
	})
	t.Run("unmeasured_after_the_scan", func(t *testing.T) {
		f := short(t)
		f.scanned()
		require.Equal(t, float64(28*queueMi), sampleCreatedPool(t, f)[monitoring.MetadataDeficitVGFree])
	})
	t.Run("measured_empty", func(t *testing.T) {
		f := short(t)
		f.scanned()
		measureMetadataPoolsWith(t, f.r, "", map[string]string{"pool": metadataLine(1, 72*queueMi/4096)})
		reasons := sampleCreatedPool(t, f)
		require.Equal(t, float64(28*queueMi), reasons[monitoring.MetadataDeficitBelowThreshold])
		require.Zero(t, reasons[monitoring.MetadataDeficitVGFree])
	})
	t.Run("past_the_lvm_limit", func(t *testing.T) {
		// 2 TiB at 64 KiB and 9999% need about 216 GiB of metadata: the
		// step goes to the limit of LVM, and the rest is out of reach.
		f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Ti", AllocationLimit: "9999%"}}, nil, 0, 2*queueTi+64*queueGi)
		f.lvmChunk = 64 << 10
		f.reconcile()
		require.Equal(t, []uint64{thinpool.MaxMetadata}, f.metadataTargets["pool"], "the step goes to the limit of LVM, not past it")
		reasons := sampleCreatedPool(t, f)
		require.Positive(t, reasons[monitoring.MetadataDeficitLVMLimit])
		require.Zero(t, reasons[monitoring.MetadataDeficitVGFree])
	})
	t.Run("past_the_lvm_limit_with_the_spare_left_short", func(t *testing.T) {
		// The same step, LVM leaving the spare short with exit 0: the spare
		// is named in the message of the pool and the deficit past the limit
		// of LVM is still published as such, on this pass and on the next.
		f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Ti", AllocationLimit: "9999%"}}, nil, 0, 2*queueTi+64*queueGi)
		f.lvmChunk = 64 << 10
		f.metadataAnswer = leaveTheSpareShort(f, true)
		f.reconcile()
		require.Equal(t, []uint64{thinpool.MaxMetadata}, f.metadataTargets["pool"])
		require.Less(t, f.size("[lvol0_pmspare]"), f.size("[pool_tmeta]"), "the spare must be left short for the test to tell anything")
		for pass := range 2 {
			require.Contains(t, f.poolMessage("pool"), "metadata spare is", "pass %d", pass)
			reasons := sampleCreatedPool(t, f)
			require.Positive(t, reasons[monitoring.MetadataDeficitLVMLimit], "pass %d", pass)
			require.Zero(t, reasons[monitoring.MetadataDeficitVGFree], "pass %d", pass)
			f.metadataAnswer = nil
			f.reconcile()
		}
	})
}

// The creation of a group authorizes the creation of each of its pools by a
// read of the group, as the update does, and not once for all of them: a
// spec that changed since the reconcile read it gets no lvcreate for the pool
// whose turn comes after the change, and the pool is named as not created.
// The spec changes after the first pool is created, on the read that
// authorizes the second.
func TestCreatingAGroupAuthorizesEachCreation(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1Gi", AllocationLimit: "150%"}, {Name: "second", Size: "1Gi", AllocationLimit: "150%"}}
	f := newQueueFixtureOf(t, 20*queueGi, specs, nil, 0, 20*queueGi)
	reads := 0
	f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if calledFromAuthorization() {
			reads++
			if reads == 2 {
				obj.(*v1alpha1.LVMVolumeGroup).Spec.ThinPools[1].Size = "2Gi"
			}
		}
		return nil
	}})
	unplaced, failed, err := f.r.createThinPools(context.Background(), f.group, withFree(f.vg, f.free), resource.MustParse("4Mi"))
	require.NoError(t, err)
	require.Empty(t, unplaced)
	require.Empty(t, f.createSizes["second"], "no lvcreate for a group changed since it was read")
	require.Contains(t, failed, "unable to create thin-pool second, err: LVMVolumeGroup changed before thin pool mutation")
	require.NotContains(t, failed, "thin-pool first")
	require.True(t, f.created["first"], "the pool authorized before the change is created")
	// Checked last, so that a creation that reads nothing fails on what it
	// creates rather than here.
	require.Equal(t, 2, reads, "each creation must read the group to authorize its command for the test to tell anything")
}

// The update of a group authorizes the creation of each of its pools by a
// read of the group, and not once for all of them: a spec that changed since
// the reconcile read it gets no lvcreate for the pool whose turn comes after
// the change, and the pool is named in the error of the pass. The spec
// changes after the first pool is created, on the read that authorizes the
// second; with the spec unchanged both pools are created, so that the second
// is left uncreated by the change and not by anything else.
func TestUpdatingAGroupAuthorizesEachCreation(t *testing.T) {
	for _, change := range []bool{true, false} {
		t.Run(map[bool]string{true: "changed_before_the_second", false: "unchanged"}[change], func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1Gi", AllocationLimit: "150%"}, {Name: "second", Size: "1Gi", AllocationLimit: "150%"}}
			f := newQueueFixtureOf(t, 20*queueGi, specs, nil, 0, 20*queueGi)
			reads := 0
			f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if calledFromAuthorization() {
					reads++
					if change && reads == 2 {
						obj.(*v1alpha1.LVMVolumeGroup).Spec.ThinPools[1].Size = "2Gi"
					}
				}
				return nil
			}})
			err := f.reconcilePools()
			require.True(t, f.created["first"], "the pool authorized before the change is created")
			if !change {
				require.NoError(t, err)
				require.True(t, f.created["second"], "with the spec unchanged the second pool must be created for the test to tell anything")
			} else {
				require.Empty(t, f.createSizes["second"], "no lvcreate for a group changed since it was read")
				require.ErrorContains(t, err, "unable to create thin-pool second, err: LVMVolumeGroup changed before thin pool mutation")
				require.NotContains(t, err.Error(), "thin-pool first")
			}
			// Checked last, so that an update that reads nothing fails on
			// what it creates rather than here.
			require.Equal(t, 2, reads, "each creation must read the group to authorize its command for the test to tell anything")
		})
	}
}

// The growth of each existing pool reads the group to authorize its commands,
// once before its metadata step and once more before its data, and not once
// for all the pools of the pass: a spec that changed since the reconcile read
// it gets no command for the pool after the change, and the pool is named in
// the error of the pass. Two pools of 1 TiB less 4 GiB, each with 16 MiB of
// metadata 2% occupied, grow to 1 TiB, each by a metadata step and the data.
// The spec changes once, on the first authorization after the data of the
// first pool, before the steps of the second (before_the_second), or on the
// first authorization after the metadata step of the second, before its data
// (before_the_data_of_the_second); with the spec unchanged both pools grow,
// so that the second is left as it is by the change and not by anything else.
func TestUpdatingAGroupAuthorizesEachGrowth(t *testing.T) {
	for _, tc := range []struct {
		name     string
		after    func(f *queueFixture) bool
		metadata int
	}{
		{"before_the_second", func(f *queueFixture) bool { return f.grows["first"] > 0 }, 0},
		{"before_the_data_of_the_second", func(f *queueFixture) bool { return f.metadata["second"] > 0 }, 1},
		{"unchanged", nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1Ti", AllocationLimit: "150%"}, {Name: "second", Size: "1Ti", AllocationLimit: "150%"}}
			pool := [2]uint64{queueTi - 4*queueGi, 16 * queueMi}
			f := newQueueFixture(t, specs, map[string][2]uint64{"first": pool, "second": pool}, 16*queueMi, 64*queueGi)
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"first": metadataLine(100, 4096), "second": metadataLine(100, 4096)})
			changed := 0
			f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if tc.after != nil && changed == 0 && calledFromAuthorization() && tc.after(f) {
					changed++
					obj.(*v1alpha1.LVMVolumeGroup).Spec.ThinPools[1].Size = "2Ti"
				}
				return nil
			}})
			err := f.reconcilePools()
			require.Equal(t, 1, f.metadata["first"], "the pool authorized before the change takes its metadata step")
			require.Equal(t, 1, f.grows["first"], "the pool authorized before the change grows")
			require.Equal(t, tc.metadata, f.metadata["second"], "the metadata step of the second pool runs only when authorized")
			if tc.after == nil {
				require.NoError(t, err)
				require.Equal(t, 1, f.grows["second"], "with the spec unchanged the second pool must grow for the test to tell anything")
				return
			}
			require.Zero(t, f.grows["second"], "no lvextend of the data for a group changed since it was read")
			require.ErrorContains(t, err, "unable to resize thin-pool second, err: LVMVolumeGroup changed before thin pool mutation")
			require.NotContains(t, err.Error(), "thin-pool first")
			// Checked last, so that a growth that reads nothing fails on
			// what it runs rather than here.
			require.Equal(t, 1, changed, "an authorization must read the changed group for the test to tell anything")
		})
	}
}

// On the creation of a group, a metadata step whose listing tells nothing of
// what came of it stops the creation with an error, the pools after it not
// tried: the caller retries the creation of the group on an error, and the
// update then takes the pool as the listing shows it.
func TestCreatingAGroupStopsOnAnUnknownMetadataStep(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "100Gi", AllocationLimit: "150%"}, {Name: "second", Size: "10Gi", AllocationLimit: "150%"}}
	f := newQueueFixture(t, specs, nil, 0, 300*queueGi)
	f.metadataAnswer = func(string, uint64) (bool, error) { return true, nil }
	_, failed, err := f.r.createThinPools(context.Background(), f.group, withFree(f.vg, f.free), resource.MustParse("4Mi"))
	require.ErrorContains(t, err, "thin pool first: Thin pool first metadata is 54525952 bytes after extension to 104857600 bytes")
	require.Empty(t, failed)
	require.True(t, f.created["first"])
	require.False(t, f.created["second"], "the pools after it are not tried")
}

// A command of the MetadataExtender between lvcreate and the metadata step of
// the creation leaves the group outdated: the reserve judged then would hold
// nothing for pool a, 85% occupied, whose verdict the group does not tell.
// The step neither waits for the read — the pool would keep the metadata
// lvcreate gave it — nor judges the reserve again: it takes the reserve judged
// before lvcreate, and leaves its room free.
func TestCreationMetadataStepKeepsTheReserveJudgedBeforeIt(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, {Name: "new", Size: "100Gi", AllocationLimit: "150%"}}
	const reserve = 4064 * queueMi
	f := newQueueFixture(t, specs, map[string][2]uint64{"a": {queueTi, 16 * queueMi}}, 16*queueMi, reserve+100*queueGi+(52+36)*queueMi+40*queueMi)
	measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": metadataLine(3500, 4096)})
	require.Equal(t, reserve, f.r.metadataExtensionReserve(f.group, "new", f.free))
	f.hook = func(command, _ string) {
		if command == "create" {
			f.r.sdsCache.MarkVGOutdated("vg", time.Now())
		}
	}
	f.reconcileWaiting()
	require.True(t, f.r.groupOutdated("vg"), "the group must be outdated at the step for the test to tell anything")
	require.Zero(t, f.r.metadataExtensionReserve(f.group, "new", f.free), "a reserve judged now must hold nothing for the test to tell anything")
	require.Equal(t, []uint64{72 * queueMi}, f.metadataTargets["new"], "the step runs")
	require.GreaterOrEqual(t, f.free, reserve, "the room held for a stays free")
}

// wholeGroup is the pool of 100% of a group of 100.5 GiB, alone in the spec.
// At the smallest chunk its budget is 201 MiB, one MiB past an extent: the
// reserve is two volumes of 204 MiB, and the data are created at 100.5 GiB
// less 408 MiB. lvcreate gives them 52 MiB of metadata at a chunk of 128 KiB,
// and the budget at that chunk is 100.5 MiB.
const wholeGroup = 102912 * queueMi

func TestWholeGroupGrowthHonoursCreatedChunk(t *testing.T) {
	r, commands, group, vg, _ := creationBudgetFixture(t, 17*queueTi, queueTi, 0)
	spec := v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "big", Size: "100%"}
	pool := internal.LVData{VGName: "vg", LVName: "big", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("15Ti"), ChunkSize: resource.MustParse("64Ki")}
	target, bounded, err := boundedPoolTarget(spec, vg.VGSize, pool, group.Status.ExtentSize)
	require.NoError(t, err)
	require.True(t, bounded)
	commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "big", target.Value(), false).Return("lvextend", context.DeadlineExceeded)
	creation := thinPoolCreation{vg: vg, lvs: []internal.LVData{pool}}
	require.ErrorIs(t, r.takeTheWholeGroup(t.Context(), group, spec, &creation), context.DeadlineExceeded)
	creation.lvs[0].LVSize = target
	require.NoError(t, r.takeTheWholeGroup(t.Context(), group, spec, &creation))
}

func wholeGroupFixture(t *testing.T, size string) *queueFixture {
	t.Helper()
	return newQueueFixtureOf(t, wholeGroup, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: size, AllocationLimit: "150%"}}, nil, 0, wholeGroup)
}

func (f *queueFixture) reconcilePools() error {
	return f.r.reconcileThinPoolsIfNeeded(context.Background(), f.group, withFree(f.vg, f.free), slices.Clone(f.lvs))
}

// The pool of the whole group is created in three steps: its data, leaving
// free the room the metadata step of its growth takes from no metadata at the
// smallest chunk, the metadata step to the budget at the chunk LVM chose, and
// lvextend -l 100%VG. The budget of both steps is that of the target the
// growth gives the pool, the group for 100%, past it for an absolute size
// past it (110 GiB: 220 MiB at the smallest chunk, 110 MiB at 128 KiB).
func TestPoolOfTheWholeGroupIsCreatedInThreeSteps(t *testing.T) {
	for _, tc := range []struct {
		size           string
		data           int64
		metadataTarget uint64
	}{
		{"100%", int64(wholeGroup - 2*204*queueMi), 105381888},
		{"110Gi", int64(wholeGroup - 2*220*queueMi), 110 * queueMi},
	} {
		t.Run(tc.size, func(t *testing.T) {
			f := wholeGroupFixture(t, tc.size)
			require.NoError(t, f.reconcilePools())
			require.Equal(t, []string{"create:big", "metadata:big", "data:big"}, f.ran)
			require.Equal(t, []int64{tc.data}, f.createSizes["big"], "the data leave the reserve free")
			require.Equal(t, []uint64{tc.metadataTarget}, f.metadataTargets["big"], "the step goes to the budget of the target of the growth")
			require.Zero(t, f.free, "the pool takes the whole group")
			final := thinpool.ClampMetadata(thinpool.RequiredMetadata(f.size("big"), 128<<10, thinpoolRatio(t, "150%")))
			require.GreaterOrEqual(t, f.size("[big_tmeta]"), final, "the metadata cover the data the pool ends with")
		})
	}
}

func thinpoolRatio(t *testing.T, limit string) *big.Rat {
	t.Helper()
	ratio, err := thinpool.AllocationRatio(limit)
	require.NoError(t, err)
	return ratio
}

// With no data left after the reserve, the pool of the whole group takes all
// the free space, as lvcreate -l 100%FREE gives it, and the steps after it go
// as they would: here the metadata step has not an extent to grow by, the
// growth of the spare to the 1200 MiB of pool foreign, outside the spec,
// included, and lvextend -l 100%VG follows.
func TestPoolOfTheWholeGroupWithoutRoomForTheReserveTakesAllTheFreeSpace(t *testing.T) {
	f := newQueueFixtureOf(t, 20*queueGi, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "100%", AllocationLimit: "150%"}}, nil, 8*queueMi, queueGi)
	f.lvs = append(f.lvs,
		internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "foreign", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(10 * queueGi), ChunkSize: resource.MustParse("64Ki"), MetadataLv: "[foreign_tmeta]"},
		internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[foreign_tmeta]", LVSize: *byteQuantity(1200 * queueMi)})
	require.NoError(t, f.reconcilePools())
	require.Equal(t, []int64{-1}, f.createSizes["big"], "lvcreate -l 100%FREE")
	require.Equal(t, []string{"create:big", "data:big"}, f.ran)
}

// By the source of lvm2 2.03.42 (tools/lvcreate.c) and not measured on LVM
// itself, lvcreate -l 100%FREE refuses the pool of the whole group for want
// of room when the free extents are no more than twice the metadata it sizes
// for them, or when there are none, each with a line of its own; 8 MiB free
// give the pool 4 MiB of metadata, the least LVM sizes in whole extents. The
// pool is not created yet, named so in the message of the condition, and the
// group stays applied, on the creation of a group as on its update.
func TestPoolOfTheWholeGroupWithoutRoomForItsMetadataIsNotCreatedYet(t *testing.T) {
	for _, tc := range []struct {
		name string
		free uint64
	}{
		{"twice_its_metadata", 8 * queueMi},
		{"no_free_extent", 0},
	} {
		t.Run(tc.name+"/update", func(t *testing.T) {
			f := newQueueFixtureOf(t, 20*queueGi, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "100%", AllocationLimit: "150%"}}, nil, 0, tc.free)
			condition := f.reconcile()
			require.Equal(t, []int64{-1}, f.createSizes["big"], "lvcreate -l 100%FREE")
			require.False(t, f.created["big"])
			require.Contains(t, condition.Message, poolCreationRefusedMessage("big"))
		})
		t.Run(tc.name+"/create", func(t *testing.T) {
			f := newQueueFixtureOf(t, 20*queueGi, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "100%", AllocationLimit: "150%"}}, nil, 0, tc.free)
			unplaced, failed, err := f.r.createThinPools(context.Background(), f.group, withFree(f.vg, f.free), resource.MustParse("4Mi"))
			require.NoError(t, err)
			require.Empty(t, failed)
			require.Equal(t, []string{poolCreationRefusedMessage("big")}, unplaced)
			require.Equal(t, []int64{-1}, f.createSizes["big"], "lvcreate -l 100%FREE")
		})
	}
}

// The third step follows the metadata step when the listing after it tells
// what came of it: carried out, not needed, or a shortage — a refusal for want
// of room, or a spare left short that LVM reports. It does not follow when the
// listing after the step cannot be read, whatever the command said, nor when
// it shows either volume short after exit 0 with no word of the room — the
// metadata below the size sent, or the spare below them: the data would take
// the extents the step needs. A refusal of the step for any other reason, such
// as LVM failing to write the metadata of the group, is no shortage: the pool
// is reported as not completed, and the rest of the group is not taken; nor is
// a refusal of the third step itself a shortage.
func TestPoolOfTheWholeGroupTakesTheRestOnlyAfterAKnownMetadataStep(t *testing.T) {
	unreadable := func(f *queueFixture) func() error {
		return func() error {
			if slices.Contains(f.ran, "metadata:big") {
				return errors.New("lvs unavailable")
			}
			return nil
		}
	}
	// writeFailed is how LVM refuses a command when it cannot write the
	// metadata of the group, a device of it read-only: exit 5, with no word
	// of the room.
	writeFailed := errors.New("lvextend: Failed to write VG vg: exit status 5")
	for _, tc := range []struct {
		name  string
		setup func(f *queueFixture)
		takes bool
		// incomplete is a pass that reports the pool as not completed, the
		// error of the step its cause.
		incomplete bool
	}{
		{"carried_out", func(*queueFixture) {}, true, false},
		{"not_needed", func(f *queueFixture) { f.lvmMetadata = 128 * queueMi }, true, false},
		{"refused_for_want_of_room", func(f *queueFixture) {
			f.metadataAnswer = func(string, uint64) (bool, error) { return true, lvmNoRoom() }
		}, true, false},
		{"spare_left_short", func(f *queueFixture) { f.metadataAnswer = leaveTheSpareShort(f, true) }, true, false},
		{"unreadable_after_a_refusal", func(f *queueFixture) {
			f.metadataAnswer = func(string, uint64) (bool, error) { return true, lvmNoRoom() }
			f.readErr = unreadable(f)
		}, false, false},
		{"unreadable_after_exit_0", func(f *queueFixture) { f.readErr = unreadable(f) }, false, false},
		{"short_after_exit_0", func(f *queueFixture) {
			f.metadataAnswer = func(string, uint64) (bool, error) { return true, nil }
		}, false, false},
		{"spare_short_after_exit_0", func(f *queueFixture) { f.metadataAnswer = leaveTheSpareShort(f, false) }, false, false},
		{"refused_otherwise", func(f *queueFixture) {
			f.metadataAnswer = func(string, uint64) (bool, error) { return true, writeFailed }
		}, false, true},
		{"third_step_refused_otherwise", func(f *queueFixture) { f.dataErr = writeFailed }, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := wholeGroupFixture(t, "100%")
			tc.setup(f)
			err := f.reconcilePools()
			require.Equal(t, tc.takes, slices.Contains(f.ran, "data:big"), "ran %q, err %v", f.ran, err)
			switch {
			case tc.incomplete:
				require.ErrorContains(t, err, "unable to complete thin-pool big, err: ")
				require.ErrorContains(t, err, "Failed to write VG vg")
			case tc.takes:
				require.NoError(t, err)
			default:
				require.Error(t, err)
			}
		})
	}
}

// A creation of the pool of the whole group broken off between its steps is
// finished by the growth of the pool on the first pass that measures it,
// judged by the listing: broken off after lvcreate, the growth takes the
// metadata step and then the rest of the group; broken off after the
// metadata step, the rest of the group alone, with no metadata step of its
// own — the budget of the creation is that of the growth.
func TestBrokenCreationOfThePoolOfTheWholeGroupIsFinishedByItsGrowth(t *testing.T) {
	for _, tc := range []struct {
		name, size string
		after      string
		growth     []string
	}{
		{"after_lvcreate", "100%", "create", []string{"metadata:big", "data:big"}},
		{"after_the_metadata_step", "100%", "metadata", []string{"data:big"}},
		{"after_the_metadata_step_past_the_group", "110Gi", "metadata", []string{"data:big"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := wholeGroupFixture(t, tc.size)
			if tc.after == "create" {
				broken := false
				f.readErr = func() error {
					if !broken && slices.Contains(f.ran, "create:big") {
						broken = true
						return errors.New("node lost")
					}
					return nil
				}
			} else {
				f.dataErr = context.Canceled
			}
			require.Error(t, f.reconcilePools())
			require.True(t, f.created["big"])
			require.Less(t, f.size("big"), wholeGroup, "the creation must be broken off below the group for the test to tell anything")
			if tc.after == "create" {
				require.Less(t, f.size("[big_tmeta]"), uint64(105381888), "the metadata lvcreate gave must be below the budget for the test to tell anything")
			}
			f.readErr, f.dataErr = nil, nil
			done := len(f.ran)
			f.scanned()
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"big": metadataLine(1, f.size("[big_tmeta]")/4096)})
			require.NoError(t, f.reconcilePools())
			require.Equal(t, tc.growth, f.ran[done:])
			require.Zero(t, f.free, "the pool takes the whole group")
		})
	}
}

// Without a usable measurement the growth that finishes a broken creation
// waits, and so does the rest of the group.
func TestBrokenCreationWaitsForAMeasurement(t *testing.T) {
	f := wholeGroupFixture(t, "100%")
	f.dataErr = context.Canceled
	require.Error(t, f.reconcilePools())
	f.dataErr = nil
	done := len(f.ran)
	f.scanned()
	var deferral *thinPoolGrowthDeferred
	require.ErrorAs(t, f.reconcilePools(), &deferral)
	require.Empty(t, f.ran[done:])
}

// taggingLVM puts the tags of the commands the reconciler runs on the volumes
// of the model of LVM, as LVM does: the tag an lvcreate built by the
// production command builder carries (--addtag) goes on the pool it creates,
// and the tag of an lvchange on the volume it names.
type taggingLVM struct {
	utils.Commands
	t   *testing.T
	lvm *lvmState
}

func (c taggingLVM) built(build func(context.Context, utils.Commands) (string, error)) string {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	line, err := build(ctx, utils.NewCommands())
	require.ErrorIs(c.t, err, context.Canceled)
	return line
}

func (c taggingLVM) tagCreated(pool, line string) {
	if !c.lvm.created[pool] {
		return
	}
	fields := strings.Fields(line)
	for i := 0; i+1 < len(fields); i++ {
		if fields[i] == "--addtag" {
			c.lvm.lvs[c.lvm.index(pool)].LvTags = fields[i+1]
		}
	}
}

func (c taggingLVM) CreateThinPool(ctx context.Context, name, vg, lvg string, size int64) (string, error) {
	line := c.built(func(ctx context.Context, builder utils.Commands) (string, error) {
		return builder.CreateThinPool(ctx, name, vg, lvg, size)
	})
	cmd, err := c.Commands.CreateThinPool(ctx, name, vg, lvg, size)
	c.tagCreated(name, line)
	return cmd, err
}

func (c taggingLVM) CreateThinPoolFullVGSpace(ctx context.Context, name, vg, lvg string) (string, error) {
	line := c.built(func(ctx context.Context, builder utils.Commands) (string, error) {
		return builder.CreateThinPoolFullVGSpace(ctx, name, vg, lvg)
	})
	cmd, err := c.Commands.CreateThinPoolFullVGSpace(ctx, name, vg, lvg)
	c.tagCreated(name, line)
	return cmd, err
}

func (c taggingLVM) LVChangeAddTag(_ context.Context, _, lv, tag string) (string, error) {
	c.lvm.lvs[c.lvm.index(lv)].LvTags = tag
	return "lvchange", nil
}

// A pool the agent created for a group is the group's, whatever stopped the
// pass after lvcreate: when the read after it times out, the pass ends before
// anything else is run on the pool, the user may drop the pool from
// spec.thinPools before a later pass, and the deletion of the group must still
// remove it, empty, as a pool created for the group. It carries the tag of the
// group from the lvcreate that made it.
func TestPoolCreatedForTheGroupIsRemovedByItsDeletionWhenTheReadAfterTheCreationTimedOut(t *testing.T) {
	for _, tc := range []struct {
		name  string
		size  string
		fails bool
	}{
		{"a_pool_of_its_size/the_read_succeeds", "10Gi", false},
		{"a_pool_of_its_size/the_read_times_out", "10Gi", true},
		{"the_pool_of_the_whole_group/the_read_times_out", "100%", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newQueueFixtureOf(t, 20*queueGi, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: tc.size, AllocationLimit: "150%"}}, nil, 0, 20*queueGi)
			group := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), group))
			group.Finalizers = []string{internal.SdsNodeConfiguratorFinalizer}
			require.NoError(t, f.r.cl.Update(ctx, group))
			f.r.commands = taggingLVM{Commands: f.commands, t: t, lvm: f.lvmState}
			if tc.fails {
				f.readErr = func() error { return context.DeadlineExceeded }
			}
			err := f.r.reconcileThinPoolsIfNeeded(ctx, group, withFree(f.vg, f.free), slices.Clone(f.lvs))
			if tc.fails {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
			require.True(t, f.created["pool"], "lvcreate succeeded")

			// The scan finds the pool; the user drops it from the spec and
			// deletes the group.
			f.r.sdsCache.StoreLVs(f.lvs, bytes.Buffer{})
			require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), group))
			group.Spec.ThinPools = nil
			require.NoError(t, f.r.cl.Update(ctx, group))
			require.NoError(t, f.r.cl.Delete(ctx, group))
			require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), group))
			f.vg.VGTags = internal.LVMTags[0]
			f.r.sdsCache.StoreVGs([]internal.VGData{f.vg}, bytes.Buffer{})
			group.Status.VGUuid = f.vg.VGUUID
			group.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Reason: internal.ReasonTerminating, Status: metav1.ConditionFalse, Message: "trying to delete VG", LastTransitionTime: metav1.Now()}}
			require.NoError(t, f.r.cl.Status().Update(ctx, group))
			removed := false
			f.commands.EXPECT().RemoveEmptyThinPool(gomock.Any(), f.vg.VGName, "pool").MaxTimes(1).DoAndReturn(func(context.Context, string, string) (bool, string, error) {
				removed = true
				return true, "lvremove", nil
			})
			res, err := f.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: group})
			require.NoError(t, err)
			require.Positive(t, res.RequeueAfter)
			require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
			require.True(t, removed, "the empty pool created for the group is left: %v", conditions.Get(group.Status.Conditions, internal.TypeVGConfigurationApplied))
		})
	}
}
