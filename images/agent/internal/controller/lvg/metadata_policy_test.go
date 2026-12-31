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
	"runtime"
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
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// metadataLine is the thin-pool status line of a pool whose metadata of
// total 4 KiB blocks keep used of them.
func metadataLine(used, total uint64) string {
	return fmt.Sprintf("5 %d/%d 0/16384 - rw discard_passdown queue_if_no_space - 1", used, total)
}

// policyPools are three pools of 1 TiB in spec.thinPools of a group of
// 2560 GiB, each with 16 MiB of metadata, which the allocation limit of 150%
// at their 64 KiB chunk wants 2 GiB of, and a spare of 16 MiB. growing is the
// one a reconcile grows, 40% of the group; a and b sit at their size.
func policyFixture(t *testing.T, free uint64, lines map[string]string) *queueFixture {
	t.Helper()
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{
		{Name: "growing", Size: "40%", AllocationLimit: "150%"},
		{Name: "a", Size: "1Ti", AllocationLimit: "150%"},
		{Name: "b", Size: "1Ti", AllocationLimit: "150%"},
	}
	pools := map[string][2]uint64{"growing": {queueTi - 4*queueGi, 16 * queueMi}, "a": {queueTi, 16 * queueMi}, "b": {queueTi, 16 * queueMi}}
	f := newQueueFixture(t, specs, pools, 16*queueMi, free)
	measureMetadataPoolsWith(t, f.r, "", lines)
	return f
}

// policyExtender is the extender of the fixture, measuring a pool on the
// latest pass of the fixture.
func policyExtender(f *queueFixture) *MetadataExtender {
	return NewMetadataExtender(f.r.cl, f.r.poolStatusSource, f.commands, f.r.cfg.NodeName, logger.NewNop(), nil, func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) {
		return f.r.poolStatusSource.Figures.Latest(), nil
	}, time.Minute)
}

// queuedSteps are the sizes of the steps the extender queued, by pool.
func queuedSteps(e *MetadataExtender) map[string]metadataRequest {
	e.mu.Lock()
	defer e.mu.Unlock()
	steps := map[string]metadataRequest{}
	for _, job := range e.queue {
		steps[job.key.Pool] = job
	}
	return steps
}

// shareInputs are the participants of the division as the fixture measures
// them, for the expectations of a test.
func shareInputs(t *testing.T, f *queueFixture, names ...string) []metadataShareInput {
	t.Helper()
	pass := f.r.poolStatusSource.Figures.Latest()
	var inputs []metadataShareInput
	for _, name := range names {
		key := thinpoolusage.PoolKey{VG: "vg", Pool: name}
		status, err := f.r.poolStatusSource.PoolStatus(*f.group, pass, name, logger.NewNop())
		require.NoError(t, err)
		p, ok := metadataParticipant(*f.group, pass, key, status, 0)
		require.True(t, ok, "pool %s must take part for the test to tell anything", name)
		inputs = append(inputs, p)
	}
	return inputs
}

// Less than 50% occupied metadata take no step, not even below the budget:
// the worker runs no command for a step queued on an earlier pass when the
// fresh measurement finds them below 50%, unless a snapshot asked for it; the
// reserve of a growth holds nothing for them.
func TestMetadataStepBelowHalfWithoutRequest(t *testing.T) {
	t.Run("worker", func(t *testing.T) {
		for _, requested := range []bool{false, true} {
			t.Run(fmt.Sprint("requested=", requested), func(t *testing.T) {
				e, commands, pass, lvs := extensionFixture(t)
				key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
				require.NoError(t, e.Publish(context.Background(), pass))
				job := queuedSteps(e)["pool"]
				require.Equal(t, uint64(256<<20), job.size, "the step must be queued for the test to tell anything")
				job.requested = requested
				// The fresh measurement finds the metadata below 50%.
				low := withPool(pass, key, func(p *thinpoolusage.Pool) { p.Status.MetadataUsedBytes = 64<<20 - 1 })
				e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) { return low, nil }
				if requested {
					lvs[1].LVSize = resource.MustParse("256Mi")
					commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("extend", nil)
					commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(append(lvs, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("256Mi")}), "read", bytes.Buffer{}, nil)
				}
				require.Equal(t, requested, extended(e.extend(context.Background(), job)), "a step a snapshot asked for runs below 50%, any other does not")
			})
		}
	})
	t.Run("reserve", func(t *testing.T) {
		// a is far below its budget and 49% occupied; b is 2% occupied.
		f := policyFixture(t, 4*queueGi, map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(2007, 4096), "b": metadataLine(100, 4096)})
		require.Zero(t, f.r.metadataExtensionReserve(f.group, "growing", f.free), "no room is held for metadata below 50%")
		measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(2048, 4096), "b": metadataLine(100, 4096)})
		require.Positive(t, f.r.metadataExtensionReserve(f.group, "growing", f.free), "from 50% the room of the step is held")
	})
}

// The step is adaptive: the worker extends the metadata to the size of the
// step it was given, a share of the target, and checks the readback against
// that size: a share brought to its size is a success, not a shortfall, and
// it retires a failure recorded before.
func TestMetadataPartialStepSucceedsAtItsSize(t *testing.T) {
	e, commands, pass, lvs := extensionFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	// 256 MiB free and no spare: a step of 64 MiB, and the spare of 192 MiB.
	e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("256Mi")}}, bytes.Buffer{})
	publishPass(t, e, pass)
	e.recordExtensionFailure(context.Background(), metadataRequest{group: mustGroup(t, e.Client), key: key}, "1", true)
	require.NotNil(t, failedAt(t, e), "a failure is recorded before the step")
	job := queuedSteps(e)["pool"]
	require.Equal(t, uint64(192<<20), job.size, "the step is a share of the target")
	lvs[1].LVSize = resource.MustParse("192Mi")
	read := append(slices.Clone(lvs), internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("192Mi")})
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(192<<20)).Return("extend", nil)
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(read, "read", bytes.Buffer{}, nil)
	require.True(t, extended(e.extend(context.Background(), job)), "the share brought to its size is a success")
	require.Empty(t, e.Source.options(pass, logger.NewNop()).Shortages[key], "no message of a shortfall")
	require.Nil(t, failedAt(t, e))
}

// The pass divides the room of the group among the pools of spec.thinPools
// whose step is wanted, once: a pool less than 50% occupied that no snapshot
// asks for takes no part, and the share of the others is what the division
// among them alone gives; a pool outside spec.thinPools takes no part either,
// at any occupancy and with a request of a snapshot.
func TestMetadataDivisionTakesThePoolsOfTheSpec(t *testing.T) {
	lines := map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(3000, 4096), "b": metadataLine(100, 4096), "outside": metadataLine(3900, 4096)}
	f := policyFixture(t, 256*queueMi, lines)
	// outside is a pool of the group on the node, not in spec.thinPools.
	f.lvs = append(f.lvs,
		internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "outside", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(queueTi), ChunkSize: resource.MustParse("64Ki"), MetadataLv: "[outside_tmeta]"},
		internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[outside_tmeta]", LVSize: *byteQuantity(16 * queueMi)})
	f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
	measureMetadataPoolsWith(t, f.r, "", lines)
	f.r.poolStatusSource.RequestMetadataExtension(thinpoolusage.PoolKey{VG: "vg", Pool: "outside"}, "snapshot", 64*queueMi, time.Now())
	e := policyExtender(f)
	pass := f.r.poolStatusSource.Figures.Latest()
	require.NoError(t, e.Publish(context.Background(), pass))
	steps := queuedSteps(e)
	require.NotContains(t, steps, "b", "a pool below 50% without a request takes no step")
	require.NotContains(t, steps, "outside", "a pool outside spec.thinPools takes no step")
	require.NotContains(t, steps, "growing")
	inputs := shareInputs(t, f, "a")
	spare, largest := groupMetadataVolumes("vg", f.lvs)
	want := divideMetadataRoom(metadataShareGroup{free: f.free, extent: 4 * queueMi, spare: spare, largest: largest}, inputs)
	require.Equal(t, 16*queueMi+want.steps["a"], steps["a"].size, "the share of a is that of the division among the pools that take part")
	require.Less(t, want.steps["a"], 2*queueGi-16*queueMi, "the room must cut the step of a for the test to tell anything")
	// The reserve of the growth of another pool holds nothing for outside.
	held := f.r.metadataExtensionReserve(f.group, "growing", f.free)
	require.Equal(t, want.steps["a"]+roundToExtent(16*queueMi+want.steps["a"])-16*queueMi, held, "the reserve holds the step of a and its spare, nothing for outside")
}

// With room for the whole step of the pool that takes part, the room left
// after it does not go to a pool below 50% that no snapshot asks for: taken
// into the division, such a pool would be above the level of what is left.
func TestMetadataDivisionLeavesThePoolsBelowHalfOut(t *testing.T) {
	f := policyFixture(t, 4*queueGi, map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(3000, 4096), "b": metadataLine(100, 4096)})
	e := policyExtender(f)
	require.NoError(t, e.Publish(context.Background(), f.r.poolStatusSource.Figures.Latest()))
	steps := queuedSteps(e)
	require.Equal(t, 2*queueGi, steps["a"].size, "a takes the whole step to its budget")
	require.NotContains(t, steps, "b", "the room left goes to no pool below 50%")
	require.NotContains(t, steps, "growing")
}

func roundToExtent(n uint64) uint64 { return (n + 4*queueMi - 1) / (4 * queueMi) * (4 * queueMi) }

// The reserve of the growth of a pool makes the division of the pass over
// every pool of the spec, the growing one among them, and holds the shares of
// the others with the growth of the spare under them: what the growing pool
// would get does not go to the others. A step queued for a snapshot and not
// completed yet is held by its size, though the occupancy alone does not ask
// for it and the request is gone.
func TestMetadataReserveHoldsTheSharesOfTheOthers(t *testing.T) {
	t.Run("shares", func(t *testing.T) {
		f := policyFixture(t, 256*queueMi, map[string]string{"growing": metadataLine(3500, 4096), "a": metadataLine(3000, 4096), "b": metadataLine(2500, 4096)})
		inputs := shareInputs(t, f, "growing", "a", "b")
		want := divideMetadataRoom(metadataShareGroup{free: f.free, extent: 4 * queueMi, spare: 16 * queueMi, largest: 16 * queueMi}, inputs)
		require.Positive(t, want.steps["growing"], "the growing pool must have a share for the test to tell anything")
		top := roundToExtent(max(16*queueMi+want.steps["a"], 16*queueMi+want.steps["b"]))
		expected := want.steps["a"] + want.steps["b"] + top - 16*queueMi
		require.Less(t, want.steps["a"]+want.steps["b"], 2*(2*queueGi-16*queueMi), "the room must cut the steps for the test to tell anything")
		require.Equal(t, expected, f.r.metadataExtensionReserve(f.group, "growing", f.free))
	})
	t.Run("step_queued_for_a_snapshot", func(t *testing.T) {
		f := policyFixture(t, 256*queueMi, map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(100, 4096), "b": metadataLine(100, 4096)})
		require.Zero(t, f.r.metadataExtensionReserve(f.group, "growing", f.free), "nothing is held by the occupancy alone")
		f.r.poolStatusSource.RequestMetadataExtension(thinpoolusage.PoolKey{VG: "vg", Pool: "a"}, "snapshot", 32*queueMi, time.Now())
		e := policyExtender(f)
		require.NoError(t, e.Publish(context.Background(), f.r.poolStatusSource.Figures.Latest()))
		job := queuedSteps(e)["a"]
		require.True(t, job.requested)
		require.Greater(t, job.size, 16*queueMi)
		// The pass took the request; the step is queued and not run yet.
		require.Empty(t, f.r.poolStatusSource.takeMetadataRequests())
		held := f.r.metadataExtensionReserve(f.group, "growing", f.free)
		require.Equal(t, job.size-16*queueMi+roundToExtent(job.size)-16*queueMi, held, "the reserve holds the queued step and the spare under it")
		runMetadataWorker(t, e)
		require.Equal(t, []uint64{job.size}, f.metadataTargets["a"], "one command at the size of the step")
		measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(100, job.size/4096), "b": metadataLine(100, 4096)})
		require.Zero(t, f.r.metadataExtensionReserve(f.group, "growing", f.free), "a completed step holds nothing")
	})
	t.Run("step_queued_for_a_snapshot_refused", func(t *testing.T) {
		f := policyFixture(t, 256*queueMi, map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(100, 4096), "b": metadataLine(100, 4096)})
		f.r.poolStatusSource.RequestMetadataExtension(thinpoolusage.PoolKey{VG: "vg", Pool: "a"}, "snapshot", 32*queueMi, time.Now())
		e := policyExtender(f)
		require.NoError(t, e.Publish(context.Background(), f.r.poolStatusSource.Figures.Latest()))
		require.Positive(t, f.r.metadataExtensionReserve(f.group, "growing", f.free), "the queued step is held")
		f.refused, f.refusal = "a", exitError(t)
		runMetadataWorker(t, e)
		require.Zero(t, f.r.poolStatusSource.PendingMetadataStep(thinpoolusage.PoolKey{VG: "vg", Pool: "a"}), "a step that ended without growth is no longer queued")
		measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(100, 4096), "b": metadataLine(100, 4096)})
		require.Zero(t, f.r.metadataExtensionReserve(f.group, "growing", f.free), "a refused step holds nothing")
	})
}

// A step a snapshot asked for releases the room the reserve held for it once
// it completes, whatever came of it: the group is woken on the first pass
// started after the step, and the growth of a neighbour that waited for the
// room takes it. Here the command is refused.
func TestRefusedSnapshotStepWakesTheGroup(t *testing.T) {
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "growing", Size: "40%", AllocationLimit: "150%"}, {Name: "a", Size: "1Ti", AllocationLimit: "150%"}}
	pools := map[string][2]uint64{"growing": {queueTi - 4*queueGi, 3 * queueGi}, "a": {queueTi, 16 * queueMi}}
	f := newQueueFixture(t, specs, pools, 3*queueGi, 256*queueMi)
	lines := map[string]string{"growing": metadataLine(100, 786432), "a": metadataLine(100, 4096)}
	measureMetadataPoolsWith(t, f.r, "", lines)
	f.r.poolStatusSource.RequestMetadataExtension(thinpoolusage.PoolKey{VG: "vg", Pool: "a"}, "snapshot", 32*queueMi, time.Now())
	e := policyExtender(f)
	var woken []string
	e.Wake = func(group string) { woken = append(woken, group) }
	require.NoError(t, e.Publish(context.Background(), f.r.poolStatusSource.Figures.Latest()))
	require.Equal(t, f.free, f.r.metadataExtensionReserve(f.group, "growing", f.free), "the queued step holds all the room")
	f.reconcile()
	require.Zero(t, f.grown["growing"], "the growth waits for the room")
	f.refused, f.refusal = "a", exitError(t)
	runMetadataWorker(t, e)
	measureMetadataPoolsWith(t, f.r, "", lines)
	require.NoError(t, e.Publish(context.Background(), f.r.poolStatusSource.Figures.Latest()))
	require.Equal(t, []string{f.group.Name}, woken, "the pass after the refused step wakes the group")
	f.reconcile()
	require.Positive(t, f.grown["growing"], "the woken reconcile grows the neighbour")
}

// The growth of a pool with its data takes the metadata step whole or not at
// all. From 50% occupied the metadata step is the whole step of the extender,
// to twice the metadata or the budget, whichever is more, and not a share of
// the room; below 50% it is what the size the pool grows to requires alone.
func TestGrowthTakesTheWholeMetadataStep(t *testing.T) {
	for _, tc := range []struct {
		name   string
		line   string
		free   uint64
		target []uint64
		grown  bool
	}{
		// 3 GiB of metadata cover the 2 GiB the 1 TiB pool requires.
		{"below_half", metadataLine(100, 786432), 8 * queueGi, nil, true},
		{"from_half_with_room", metadataLine(400000, 786432), 16 * queueGi, []uint64{6 * queueGi}, true},
		// The room holds a share of the step, not the whole of it.
		{"from_half_short_of_room", metadataLine(400000, 786432), 4 * queueGi, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "growing", Size: "40%", AllocationLimit: "150%"}}
			pools := map[string][2]uint64{"growing": {queueTi - 4*queueGi, 3 * queueGi}}
			f := newQueueFixture(t, specs, pools, 3*queueGi, tc.free)
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": tc.line})
			f.reconcile()
			require.Equal(t, tc.target, f.metadataTargets["growing"])
			if tc.grown {
				require.Positive(t, f.grown["growing"], "the data grow")
			} else {
				require.Zero(t, f.grown["growing"], "the pool keeps its size")
			}
		})
	}
}

// The deficit of metadata below what the allocations require is published by
// its cause. A pool measured below 50% is short for want of occupancy,
// below_threshold, whatever room the group has: no step comes before it is
// half occupied, and its message gives no advice to add a device. A pool not
// measured has no known occupancy, and is reported on its topology alone, as
// one whose step fits: no deficit; a step that does not fit is vg_free.
func TestMetadataDeficitBelowThresholdIsMeasured(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		measured     bool
		free         string
	}{
		{"measured_below_half_with_room", monitoring.MetadataDeficitBelowThreshold, true, "10Gi"},
		{"measured_below_half_without_room", monitoring.MetadataDeficitBelowThreshold, true, "0"},
		{"unmeasured_with_room", "", false, "10Gi"},
		{"unmeasured_without_room", monitoring.MetadataDeficitVGFree, false, "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, pass, _ := extensionFixture(t)
			e.Metrics = monitoring.GetMetrics(t.Name())
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse(tc.free)}}, bytes.Buffer{})
			pass = withPool(pass, key, func(p *thinpoolusage.Pool) {
				p.Status.MetadataUsedBytes = 1
				if !tc.measured {
					p.Error = "the device does not respond"
				}
			})
			publishPass(t, e, pass)
			reasons := deficitReasons(t, t.Name())
			for _, reason := range []string{monitoring.MetadataDeficitVGFree, monitoring.MetadataDeficitLVMLimit, monitoring.MetadataDeficitBelowThreshold} {
				want := float64(0)
				if reason == tc.reason {
					want = float64(128 << 20)
				}
				require.Equal(t, want, reasons[reason], reason)
			}
			message := mustGroup(t, e.Client).Status.ThinPools[0].Message
			switch tc.reason {
			case monitoring.MetadataDeficitBelowThreshold:
				require.Contains(t, message, "less than 50% occupied")
				require.Contains(t, message, "by itself", "the message says the step that does not come is the agent's own")
				require.NotContains(t, message, "add a device")
				require.NotContains(t, message, "has room", "the message claims no room it did not judge")
			case monitoring.MetadataDeficitVGFree:
				require.Contains(t, message, "add a device")
			default:
				require.NotContains(t, message, "Metadata deficit")
			}
		})
	}
}

// deficitReasons are the deficit series of the pool one/pool of node, by
// reason.
func deficitReasons(t *testing.T, node string) map[string]float64 {
	t.Helper()
	reasons := map[string]float64{}
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_thin_pool_metadata_deficit_bytes" {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == node && labels["thin_pool"] == "pool" {
				reasons[labels["reason"]] = sample.GetGauge().GetValue()
			}
		}
	}
	return reasons
}

// The verdict of a measured pool takes the spare as it is: the step of an
// extent costs the extent and the growth the spare needs to cover the metadata
// after it, the lag it already has included. Two pools 90% occupied that differ
// in their spare alone: with a spare that covers the step, one extent free is
// room (an upper bound of two extents would make it critical); with a spare
// 40 MiB behind, two extents free are not (an upper bound of two extents would
// make it normal).
func TestMetadataVerdictTakesTheSpareAsItIs(t *testing.T) {
	for _, tc := range []struct {
		name, spare, free string
		want              string
	}{
		{"spare_covers", "256Mi", "4Mi", v1alpha1.ThinPoolMetadataVerdictNormal},
		{"spare_behind", "88Mi", "8Mi", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, pass, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			refusalPool(pass, key)
			e.Source.Cache.StoreLVs(append(slices.Clone(lvs), internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse(tc.spare)}), bytes.Buffer{})
			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse(tc.free), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
			publishPass(t, e, pass)
			require.Equal(t, tc.want, mustGroup(t, e.Client).Status.ThinPools[0].MetadataVerdict)
			require.Equal(t, tc.want, verdict(t, e, pass, "pool").MetadataVerdict, "admission computes the same verdict")
		})
	}
}

// LVM refused the step for want of free space: the step completes without a
// failure (metadataExtensionFailedAt), and a failure recorded before for
// another reason keeps its time; the next pass divides the room again and,
// with room for an extent, the verdict is Normal.
func TestMetadataStepWithoutRoomIsNoFailure(t *testing.T) {
	e, commands, pass, lvs := extensionFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	refusalPool(pass, key)
	noRoom := fmt.Errorf("unable to extend thin pool metadata: %w: %w", utils.ErrInsufficientSpace, exitError(t))
	attempt(t, e, commands, lvs, key, noRoom, "128Mi")
	require.Nil(t, failedAt(t, e), "a lack of room is no failure")
	require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "with room for an extent the verdict is Normal")

	attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
	first := failedAt(t, e)
	require.NotNil(t, first, "another refusal is a failure")
	attempt(t, e, commands, lvs, key, noRoom, "128Mi")
	require.True(t, failedAt(t, e).Equal(first), "a lack of room keeps the failure recorded before, with its time")
}

// After a command extending the metadata the free space of the Volume Group
// is read anew: the cache of the scanner, left as it was before the command,
// holds no free space, and LVM reports 12 MiB after it. The verdict the
// figures publisher judges on the next pass and the division of that pass
// take the free space LVM reported: with one extent of room the metadata, 90%
// occupied, are Normal, and the next step is the room there is.
func TestMetadataStepRefreshesTheFreeSpace(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		metadata string
		next     uint64
	}{
		{"extended", nil, "256Mi", 256 << 20},
		// LVM found no room: the command took nothing, and the free space the
		// group has now is not the one the cache held before it.
		{"refused_for_want_of_room", fmt.Errorf("unable to extend thin pool metadata: %w", utils.ErrInsufficientSpace), "128Mi", 128 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, pass, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			refusalPool(pass, key)
			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("0"), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
			read := slices.Clone(lvs)
			read[1].LVSize = resource.MustParse(tc.metadata)
			read = append(read, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")})
			commands := commandsWithPoolTagging(t)
			expectManagedVG(commands)
			commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("12Mi"), VGExtentSize: resource.MustParse("4Mi")}}, "vgs", bytes.Buffer{}, nil)
			err := tc.err
			if err != nil {
				err = fmt.Errorf("%w: %w", err, exitError(t))
			}
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("extend", err)
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(read, "read", bytes.Buffer{}, nil)
			e.Commands = commands
			require.Equal(t, tc.err == nil, extended(e.extend(context.Background(), metadataRequest{group: mustGroup(t, e.Client), key: key, size: 256 << 20, pass: &passEnd{}})))

			// The next pass measures the metadata 90% occupied.
			next := withPool(pass, key, func(p *thinpoolusage.Pool) {
				p.Status.MetadataTotalBytes, p.Status.MetadataLVBytes = tc.next, tc.next
				p.Status.MetadataUsedBytes = tc.next * 9 / 10
			})
			figures := &FiguresPublisher{Client: e.Client, Source: e.Source, Node: e.Node, Log: logger.NewNop()}
			require.NoError(t, figures.Publish(context.Background(), next))
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, mustGroup(t, e.Client).Status.ThinPools[0].MetadataVerdict, "the verdict is judged on the free space after the command")
			e.mu.Lock()
			delete(e.completed, key)
			e.mu.Unlock()
			require.NoError(t, e.Publish(context.Background(), next))
			require.Equal(t, tc.next+12<<20, queuedSteps(e)["pool"].size, "the share of the next pass is the room left after the command")
		})
	}
}

// The cause of a deficit is judged in order: the requirement out of reach of
// the metadata by whole extents below the LVM limit is lvm_limit, whatever
// room the group has, beyond the limit or within less than an extent of it;
// a pool measured below 50% is below_threshold, whatever room; a step due
// that fits, or a listing that predates a command, is none; the room short is
// vg_free.
func TestMetadataDeficitCause(t *testing.T) {
	const (
		mi = uint64(1) << 20
		gi = 1024 * mi
		ti = 1024 * gi
	)
	for _, tc := range []struct {
		name                         string
		pool, metadata, used, extent uint64
		free                         uint64
		unknown                      bool
		want                         string
	}{
		{"below_half_without_room", ti, 128 * mi, 32 * mi, 4 * mi, 0, false, monitoring.MetadataDeficitBelowThreshold},
		{"beyond_the_limit_with_room", 20 * ti, gi, gi / 2, 4 * mi, 40 * gi, false, monitoring.MetadataDeficitLVMLimit},
		{"next_extent_past_the_limit_with_room", 16160 * gi, 16128 * mi, 8064 * mi, 128 * mi, 40 * gi, false, monitoring.MetadataDeficitLVMLimit},
		{"due_with_room", ti, 128 * mi, 64 * mi, 4 * mi, 2 * gi, false, ""},
		{"due_without_room", ti, 128 * mi, 64 * mi, 4 * mi, 0, false, monitoring.MetadataDeficitVGFree},
		{"due_room_unknown", ti, 128 * mi, 64 * mi, 4 * mi, 0, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := thinpool.MetadataBudget(tc.pool, 128<<10, new(big.Int), big.NewRat(3, 2), tc.metadata, tc.used)
			room := metadataRoom{volume: tc.metadata, spare: tc.metadata, extent: tc.extent, free: tc.free, unknown: tc.unknown}
			reason, known := metadataDeficit(b, true, tc.metadata, room)
			require.Equal(t, tc.want, reason, "required %s, target %d", b.Required, b.Target)
			require.Equal(t, !tc.unknown, known, "only a listing that predates a command does not tell the cause")
		})
	}
}

// A pool known from the status of its group alone, as after a restart before
// lvs has answered, is short of room as it was judged before the steps took
// the spare and the extent: when the free space is less than twice the growth
// of the step. Here the pool of 273 GiB at a 128 KiB chunk and 150% requires
// 273 MiB of metadata and has 128 MiB: the step grows them by 145 MiB, so
// 292 MiB free are room and 289 MiB are not. Costed by the extent of 4 MiB
// and a spare the size of the metadata, the step would take 296 MiB.
func TestMetadataDeficitOfARowKnownFromTheStatusAlone(t *testing.T) {
	for _, tc := range []struct {
		free, want string
	}{{"292Mi", ""}, {"289Mi", monitoring.MetadataDeficitVGFree}} {
		t.Run(tc.free, func(t *testing.T) {
			size, chunk := resource.MustParse("128Mi"), resource.MustParse("128Ki")
			e := emptyCacheRestart(t, tc.free, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "pool", ActualSize: resource.MustParse("273Gi"), AllocationLimit: "150%",
				MetadataSize: &size, ChunkSize: &chunk, MetadataVerdict: v1alpha1.ThinPoolMetadataVerdictNormal})
			require.NoError(t, e.Publish(context.Background(), thinpoolusage.Pass{Started: time.Now(), Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{}}))
			reasons := deficitReasons(t, t.Name())
			for _, reason := range []string{monitoring.MetadataDeficitVGFree, monitoring.MetadataDeficitLVMLimit, monitoring.MetadataDeficitBelowThreshold} {
				want := float64(0)
				if reason == tc.want {
					want = float64(145 << 20)
				}
				require.Equal(t, want, reasons[reason], reason)
			}
		})
	}
}

// The occupancy of a pool is that of the measurement, the cost of its next
// step that of the listing of the group: a step completed after the
// measurement left the metadata volume and the spare at 132 MiB and 4 MiB
// free, so the next extent costs an extent of each, 8 MiB, and the metadata,
// 120 of the 128 MiB measured, are CriticalNotExtendable, and cannot grow.
func TestMetadataVerdictCostsTheStepFromTheMetadataVolume(t *testing.T) {
	lvs, vg, pass := publicationFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
	pool.Status.MetadataUsedBytes = 120 << 20
	pass.Pools[key] = pool
	lvs[1].LVSize = resource.MustParse("132Mi")
	lvs = append(lvs, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("132Mi")})
	vg.VGFree, vg.VGExtentSize = resource.MustParse("4Mi"), resource.MustParse("4Mi")
	row := poolStatus(t, lvs, vg, pass, nil, v1alpha1.LVMVolumeGroup{})[0]
	require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, row.MetadataVerdict)
	judgements, err := thinPoolJudgements(v1alpha1.LVMVolumeGroup{}, poolInputs(sortThinPoolsByVG(getThinPools(lvs), []internal.VGData{vg}), sortLVByThinPool(lvs), vg, nil, lvs), poolStatusOptions{Pass: pass, Log: logger.NewNop()})
	require.NoError(t, err)
	require.Equal(t, MetadataGrowthImpossible, judgements[0].Growth, "the growth is judged on the same listing")
}

// The spare (pmspare) of a Volume Group covers the largest metadata of its
// thin pools: a step of the metadata of any of them makes LVM grow the spare
// to the largest metadata of the group after the step, or create it at that
// size, and a step without room for that is taken and leaves the spare as it
// was. The verdict, whether the metadata can grow and the cause of a deficit
// cost a step so, as the division of the room does, and they agree with it.
// Pool a has 64 MiB of metadata 85% occupied and a budget of 256 MiB, pool b
// 1 GiB of metadata. With a spare of 512 MiB an extent of a takes 4 MiB and
// 512 MiB of spare: 516 MiB free hold it and 512 MiB do not; without a spare
// it takes 4 MiB and 1 GiB. The whole step of a, to 256 MiB, takes 192 MiB
// with the same growth of the spare, which none of them hold: vg_free. A
// spare that covers b grows by nothing.
func TestTheSpareCoversTheLargestMetadataOfTheGroup(t *testing.T) {
	const mi = uint64(1) << 20
	for _, tc := range []struct {
		name        string
		spare, free uint64
		verdict     string
		growth      MetadataGrowth
		step        uint64
	}{
		{"spare_behind_b_room_for_an_extent", 512 * mi, 516 * mi, v1alpha1.ThinPoolMetadataVerdictNormal, MetadataGrowthPossible, 4 * mi},
		{"spare_behind_b_short_of_an_extent", 512 * mi, 512 * mi, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, MetadataGrowthImpossible, 0},
		{"no_spare_room_for_an_extent", 0, 1028 * mi, v1alpha1.ThinPoolMetadataVerdictNormal, MetadataGrowthPossible, 4 * mi},
		{"no_spare_short_of_an_extent", 0, 1024 * mi, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, MetadataGrowthImpossible, 0},
		{"spare_covers_b", 1024 * mi, 4 * mi, v1alpha1.ThinPoolMetadataVerdictNormal, MetadataGrowthPossible, 4 * mi},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lvs := []internal.LVData{
				{VGName: "one", VGUuid: "1", LVName: "a", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("512Ki"), MetadataLv: "[a_tmeta]"},
				{VGName: "one", VGUuid: "1", LVName: "[a_tmeta]", LVAttr: "ewi-a-----", LVSize: *byteQuantity(64 * mi)},
				{VGName: "one", VGUuid: "1", LVName: "b", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("512Ki"), MetadataLv: "[b_tmeta]"},
				{VGName: "one", VGUuid: "1", LVName: "[b_tmeta]", LVAttr: "ewi-a-----", LVSize: *byteQuantity(1024 * mi)},
			}
			if tc.spare > 0 {
				lvs = append(lvs, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVAttr: "ewi-------", LVSize: *byteQuantity(tc.spare)})
			}
			vg := internal.VGData{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: *byteQuantity(tc.free), VGExtentSize: resource.MustParse("4Mi")}
			key := thinpoolusage.PoolKey{VG: "one", Pool: "a"}
			pass := thinpoolusage.Pass{Started: time.Now(), Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{key: {LV: lvs[0], Active: true,
				Status: thinpoolusage.PoolStatus{MetadataTotalBytes: 64 * mi, MetadataLVBytes: 64 * mi, MetadataUsedBytes: 64 * mi / 100 * 85}}}}
			group := v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one",
				ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, {Name: "b", Size: "1Ti", AllocationLimit: "150%"}}}}
			judgements, err := thinPoolJudgements(group, poolInputs(sortThinPoolsByVG(getThinPools(lvs), []internal.VGData{vg}), sortLVByThinPool(lvs), vg, nil, lvs), poolStatusOptions{Pass: pass, Log: logger.NewNop()})
			require.NoError(t, err)
			a := judgements[0]
			require.Equal(t, "a", a.Status.Name)
			require.Equal(t, tc.verdict, a.Status.MetadataVerdict)
			require.Equal(t, tc.growth, a.Growth)
			require.Equal(t, monitoring.MetadataDeficitVGFree, a.Deficit, "the whole step of a does not fit")

			spare, largest := groupMetadataVolumes("one", lvs)
			p, ok := metadataParticipant(group, pass, key, a.Status, 0)
			require.True(t, ok, "a must take part in the division for the test to tell anything")
			shares := divideMetadataRoom(metadataShareGroup{free: tc.free, extent: 4 * mi, spare: spare, largest: largest}, []metadataShareInput{p})
			require.Equal(t, tc.step, shares.steps["a"], "the division costs the spare as the verdict does")
		})
	}
}

// What a step costs and whether the metadata can grow are judged on one
// listing of the group (JudgePool): a listing that predates a command — the
// read after it not stored yet — cannot cost a step, so a pool past 80%
// occupied, neither failed nor at the LVM limit, has no verdict but the
// CriticalNotExtendable published for it, its growth is not known, its
// deficit names no lack of room, and the pass divides no room of the group;
// once a read after the command is stored, all are judged on it. A pool
// between 50% and 80% occupied keeps its Normal verdict, which does not depend
// on the room, and takes no share of the room the listing held before the
// command.
func TestMetadataJudgedOnAListingAfterTheCommand(t *testing.T) {
	for _, tc := range []struct {
		name, published, free string
		percent               uint64
	}{
		{"critical_published", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, "0", 90},
		{"normal_published", v1alpha1.ThinPoolMetadataVerdictNormal, "0", 90},
		{"due_below_80", v1alpha1.ThinPoolMetadataVerdictNormal, "12Mi", 60},
	} {
		t.Run(tc.name, func(t *testing.T) {
			published := tc.published
			e, _, pass, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			pass = withPool(pass, key, func(p *thinpoolusage.Pool) {
				p.Status.MetadataUsedBytes = p.Status.MetadataTotalBytes / 100 * tc.percent
			})
			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse(tc.free), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
			e.Source.Cache.StoreLVs(append(slices.Clone(lvs), internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}), bytes.Buffer{})
			group := mustGroup(t, e.Client)
			group.Status.VGUuid = "1"
			group.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", MetadataVerdict: published}}
			require.NoError(t, e.Client.Status().Update(context.Background(), &group))
			e.Source.Cache.MarkVGOutdated("one", time.Now())
			judgement, err := e.Source.JudgePool(mustGroup(t, e.Client), pass, "pool", logger.NewNop())
			require.NoError(t, err)
			want := v1alpha1.ThinPoolMetadataVerdictUnknown
			if published == v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable || tc.percent < 80 {
				want = published
			}
			require.Equal(t, want, judgement.Status.MetadataVerdict, "no verdict on the free space from before the command")
			require.Equal(t, MetadataGrowthUnknown, judgement.Growth)
			require.NotEqual(t, monitoring.MetadataDeficitVGFree, judgement.Deficit)
			require.NoError(t, e.Publish(context.Background(), pass))
			require.Empty(t, queuedSteps(e), "no room is divided until the group is read again")

			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("12Mi"), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
			e.Source.Cache.StoreLVs(append(slices.Clone(lvs), internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}), bytes.Buffer{})
			judgement, err = e.Source.JudgePool(mustGroup(t, e.Client), pass, "pool", logger.NewNop())
			require.NoError(t, err)
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, judgement.Status.MetadataVerdict)
			require.Equal(t, MetadataGrowthPossible, judgement.Growth)
			require.NoError(t, e.Publish(context.Background(), pass))
			require.NotEmpty(t, queuedSteps(e))
		})
	}
}

// Each read of LVM after a command — of the group and of its volumes, the
// first and the ones made again (readUnread) — is bounded by ReadDeadline, as
// the reads of the scanner are: the worker extends the metadata of every pool
// of the node, and an lvs or a vgs that hangs, on a multipath map without a
// path, would keep them all waiting.
func TestMetadataReadAfterACommandHasADeadline(t *testing.T) {
	e, _, pass, lvs := extensionFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	refusalPool(pass, key)
	e.ReadDeadline = 42 * time.Second
	commands := commandsWithPoolTagging(t)
	expectManagedVG(commands)
	type read struct {
		deadline time.Time
		bounded  bool
	}
	var reads []read
	var started time.Time
	bounded := func(ctx context.Context) {
		deadline, ok := ctx.Deadline()
		reads = append(reads, read{deadline, ok})
	}
	vgsFail := false
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(ctx context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		bounded(ctx)
		if vgsFail {
			return nil, "vgs", bytes.Buffer{}, errors.New("vgs failed")
		}
		_, vgs := e.Source.Cache.PoolSnapshot()
		return vgs, "vgs", bytes.Buffer{}, nil
	})
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("extend", nil)
	extended := slices.Clone(lvs)
	extended[1].LVSize = resource.MustParse("256Mi")
	extended = append(extended, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().DoAndReturn(func(ctx context.Context, _ string) ([]internal.LVData, string, bytes.Buffer, error) {
		bounded(ctx)
		return extended, "read", bytes.Buffer{}, nil
	})
	e.Commands = commands
	check := func(want int, what string) {
		t.Helper()
		require.Len(t, reads, want, what)
		for i, r := range reads {
			require.True(t, r.bounded, "%s: read %d has a deadline", what, i)
			require.WithinRange(t, r.deadline, started.Add(e.ReadDeadline), time.Now().Add(e.ReadDeadline), "%s: read %d", what, i)
		}
		reads = nil
	}
	started = time.Now()
	vgsFail = true
	e.extend(context.Background(), metadataRequest{group: mustGroup(t, e.Client), key: key, size: 256 << 20, pass: &passEnd{}})
	check(2, "the reads after the command")
	started = time.Now()
	vgsFail = false
	readAgain(context.Background(), e)
	check(2, "the reads made again")
}

// A pool of an absolute size next to others grows fully or not at all, and
// its metadata step comes first: the whole cost — the data to the size, the
// metadata to the whole step the occupancy asks for, and the growth of the
// spare under them — is checked before the first command, or the metadata
// would grow for data that never come. Pool a, 4 GiB below its 1 TiB and its
// 3 GiB of metadata 56% occupied, asks for 4 GiB of data and 3 GiB more of
// metadata with 3 GiB more of spare: 10 GiB, which 8 GiB free do not hold and
// 12 GiB do.
func TestAbsoluteGrowthChecksItsWholeCostFirst(t *testing.T) {
	for _, tc := range []struct {
		name  string
		free  uint64
		grows bool
	}{{"short", 8 * queueGi, false}, {"room", 12 * queueGi, true}} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, {Name: "b", Size: "100Gi", AllocationLimit: "150%"}}
			pools := map[string][2]uint64{"a": {queueTi - 4*queueGi, 3 * queueGi}, "b": {100 * queueGi, 3 * queueGi}}
			f := newQueueFixture(t, specs, pools, 3*queueGi, tc.free)
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": metadataLine(440000, 786432), "b": metadataLine(100, 786432)})
			f.reconcile()
			if !tc.grows {
				require.Empty(t, f.metadataTargets["a"], "no metadata step for data that do not fit")
				require.Zero(t, f.grown["a"])
				return
			}
			require.Equal(t, []uint64{6 * queueGi}, f.metadataTargets["a"], "the whole step of the occupancy")
			require.Positive(t, f.grown["a"], "the data grow to the size")
		})
	}
}

// reconcileWaiting runs the update reconcile of a group whose growth may wait:
// the group stays in service, and a growth that waits is retried.
func (f *queueFixture) reconcileWaiting() time.Duration {
	f.t.Helper()
	ctx := context.Background()
	requeue, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
	require.NoError(f.t, err)
	require.NoError(f.t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), f.group))
	condition := appliedCondition(f.t, f.group)
	require.Equal(f.t, metav1.ConditionTrue, condition.Status, condition.Message)
	return requeue
}

// readAfterTheCommand stores the group and its volumes as a read after the
// command that marked the group outdated, which retires the mark.
func (f *queueFixture) readAfterTheCommand() {
	f.t.Helper()
	vg := *f.r.sdsCache.FindVG("vg")
	require.True(f.t, vg.Outdated, "the group must be outdated for the test to tell anything")
	vg.Outdated, vg.VGFree = false, *byteQuantity(f.free)
	f.r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
	require.False(f.t, f.r.sdsCache.FindVG("vg").Outdated)
}

// While a command of the extender has changed the group and it was not read
// again (internal.VGData.Outdated), the growth of a thin pool waits: the
// verdict of a pool from 80% is not known then, and a growth judged without it
// would take the room the reserve holds for the step of a neighbour, or grow
// the data of the pool without its own metadata step. Both are for good: a
// thin pool does not shrink. The pool says why it waits, the growth is
// retried, and once the group is read again the growth is judged as it would
// have been without the command.
func TestGrowthWaitsWhileTheGroupIsOutdated(t *testing.T) {
	waits := func(t *testing.T, f *queueFixture, requeue time.Duration) {
		t.Helper()
		require.Positive(t, requeue, "a growth that waits is retried")
		require.Contains(t, f.poolMessage("growing"), "its growth waits until the free space of the Volume Group is read again", "the pool says why it does not grow")
	}
	t.Run("neighbour_from_80", func(t *testing.T) {
		// a is 85% occupied, so its step is wanted and the reserve holds it:
		// 4064 MiB of the 4 GiB and 64 MiB free.
		f := policyFixture(t, 4*queueGi+64*queueMi, map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(3500, 4096), "b": metadataLine(100, 4096)})
		held := f.r.metadataExtensionReserve(f.group, "growing", f.free)
		require.Equal(t, 4064*queueMi, held, "the reserve must hold the step of a for the test to tell anything")
		free := f.free
		f.r.sdsCache.MarkVGOutdated("vg", time.Now())
		requeue := f.reconcileWaiting()
		require.Zero(t, f.grows["growing"], "the growth of the pool waits for the group to be read again")
		require.Equal(t, free, f.free, "nothing of the room held for a is taken")
		waits(t, f, requeue)

		f.readAfterTheCommand()
		require.Equal(t, held, f.r.metadataExtensionReserve(f.group, "growing", f.free), "the read brings the reserve back")
		f.reconcile()
		require.Zero(t, f.grown["growing"], "the room is held for a")
		require.NotContains(t, f.poolMessage("growing"), "its growth waits", "the message of a wait that is over is taken back")
	})
	for _, tc := range []struct {
		name  string
		free  uint64
		after []uint64
	}{
		// 89% occupied, the whole step of the 3 GiB of metadata is 3 GiB more
		// of them and of the spare: 16 GiB free hold it and the data after it,
		// 4 GiB do not, and the pool keeps its size.
		{"own_step_from_80_with_room", 16 * queueGi, []uint64{6 * queueGi}},
		{"own_step_from_80_short_of_room", 4 * queueGi, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "growing", Size: "40%", AllocationLimit: "150%"}}
			pools := map[string][2]uint64{"growing": {queueTi - 4*queueGi, 3 * queueGi}}
			f := newQueueFixture(t, specs, pools, 3*queueGi, tc.free)
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": metadataLine(700000, 786432)})
			f.r.sdsCache.MarkVGOutdated("vg", time.Now())
			requeue := f.reconcileWaiting()
			require.Zero(t, f.grows["growing"], "the data do not grow without the metadata step")
			require.Empty(t, f.metadataTargets["growing"])
			require.Equal(t, tc.free, f.free)
			waits(t, f, requeue)

			f.readAfterTheCommand()
			f.reconcile()
			require.Equal(t, tc.after, f.metadataTargets["growing"], "the whole step of the occupancy, or none")
			if tc.after == nil {
				require.Zero(t, f.grows["growing"], "the pool keeps its size")
			} else {
				require.Positive(t, f.grown["growing"], "the data grow after the step")
			}
		})
	}
}

// A thin pool of the spec not created yet waits too while a command of the
// extender has changed the group and it was not read again
// (internal.VGData.Outdated): the reserve then holds nothing for a pool from
// 80% whose verdict is not known, and a creation judged without it would take,
// for good, the room of the step the read is about to show wanted. The
// condition of the group names the pool and why it waits, the reconcile is
// retried, and once the group is read again the creation is judged as it
// would have been without the command. Pool a is 85% occupied, so the reserve
// holds its step, 4064 MiB of the 4 GiB and 64 MiB free, and pool new, 3 GiB,
// does not fit next to it; at 2% nothing is held, and new is created once the
// group is read. The pool waits whether or not the reserve would hold
// anything: the read decides that.
func TestCreationWaitsWhileTheGroupIsOutdated(t *testing.T) {
	const wait = "thin pool new is not created yet: its creation waits until the free space of the Volume Group is read again after a command that changed it"
	for _, tc := range []struct {
		name    string
		line    string
		held    uint64
		created bool
	}{
		{"neighbour_from_80", metadataLine(3500, 4096), 4064 * queueMi, false},
		{"nothing_held", metadataLine(100, 4096), 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, {Name: "new", Size: "3Gi", AllocationLimit: "150%"}}
			f := newQueueFixture(t, specs, map[string][2]uint64{"a": {queueTi, 16 * queueMi}}, 16*queueMi, 4*queueGi+64*queueMi)
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": tc.line})
			require.Equal(t, tc.held, f.r.metadataExtensionReserve(f.group, "new", f.free))
			free := f.free
			f.r.sdsCache.MarkVGOutdated("vg", time.Now())
			requeue := f.reconcileWaiting()
			require.Empty(t, f.createSizes["new"], "no lvcreate runs while the group is not read again")
			require.Equal(t, free, f.free, "nothing of the room is taken")
			require.Positive(t, requeue, "a creation that waits is retried")
			require.Contains(t, appliedCondition(t, f.group).Message, wait, "the group says why the pool is not created")

			f.readAfterTheCommand()
			require.Equal(t, tc.held, f.r.metadataExtensionReserve(f.group, "new", f.free), "the read brings the reserve back")
			f.reconcile()
			require.Equal(t, tc.created, f.created["new"])
			require.NotContains(t, appliedCondition(t, f.group).Message, "its creation waits", "the message of a wait that is over is taken back")
		})
	}
}

// A group that cannot be read again after a command, because a scan the
// agent gave up on still holds the vgs of the node, stays outdated for as
// long as that scan runs: no pass divides its room, so no metadata step is
// queued for any pool of it, and no pool of it grows. Nothing hangs on it:
// the worker that cannot read the group goes back to waiting, and once the
// scan is over the next read retires the mark and the next pass divides the
// room again.
func TestGroupThatCannotBeReadAgainWaitsForTheScan(t *testing.T) {
	lines := map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(3500, 4096), "b": metadataLine(100, 4096)}
	f := policyFixture(t, 4*queueGi+64*queueMi, lines)
	e := policyExtender(f)
	ctx := context.Background()
	require.NoError(t, e.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
	step := queuedSteps(e)["a"].size
	require.Positive(t, step, "a step of a must be queued for the test to tell anything")
	f.vgsStillRunning = true
	runMetadataWorker(t, e)
	require.Equal(t, []uint64{step}, f.metadataTargets["a"])
	require.True(t, f.r.sdsCache.FindVG("vg").Outdated, "the read after the command did not get the group")

	// After its step a is 60% occupied: its step is wanted and its verdict
	// is Normal whatever the room, so a division would give it a share of
	// the room the cache holds from before the command.
	lines["a"] = metadataLine(step/4096*60/100, step/4096)
	notReadAgain := func() {
		t.Helper()
		measureMetadataPoolsWith(t, f.r, "", lines)
		require.NoError(t, e.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
		require.Empty(t, queuedSteps(e), "no room of a group not read again is divided")
		done := make(chan struct{})
		go func() {
			readAgain(ctx, e)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the read of the group waits for the scan instead of giving up")
		}
		require.True(t, f.r.sdsCache.FindVG("vg").Outdated)
	}
	notReadAgain()
	free := f.free
	f.reconcileWaiting()
	require.Zero(t, f.grows["growing"], "no pool of the group grows")
	require.Equal(t, free, f.free)
	notReadAgain()

	f.vgsStillRunning = false
	readAgain(ctx, e)
	require.False(t, f.r.sdsCache.FindVG("vg").Outdated, "the read after the scan retires the mark")
	e.mu.Lock()
	delete(e.completed, thinpoolusage.PoolKey{VG: "vg", Pool: "a"})
	e.mu.Unlock()
	require.NoError(t, e.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
	require.Positive(t, queuedSteps(e)["a"].size, "the room is divided again")
}

// A Volume Group whose read after a command failed is read again on every
// pass until a read succeeds, however often it fails, but not once it is
// gone: the cache no longer holds it, the scan that found it gone took its
// mark with it, and a read of it could only fail.
func TestUnreadGroupIsReadAgainUntilItIsGone(t *testing.T) {
	e, commands, pass, _ := extensionFixture(t)
	e.mu.Lock()
	e.unread["gone"] = unreadGroup{vg: internal.VGData{VGName: "gone", VGUUID: "old"}}
	e.unread["one"] = unreadGroup{vg: internal.VGData{VGName: "one", VGUUID: "1"}}
	e.mu.Unlock()
	require.NotNil(t, e.Source.Cache.FindVG("one"), "the cache must hold the group still unread for the test to tell anything")
	require.Nil(t, e.Source.Cache.FindVG("gone"))
	reads := map[string]int{}
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, vg string) ([]internal.LVData, string, bytes.Buffer, error) {
		reads[vg]++
		return nil, "lvs", bytes.Buffer{}, fmt.Errorf("unable to read volume group logical volumes: Volume group %q not found", vg)
	})
	for range 3 {
		require.NoError(t, e.Publish(context.Background(), pass))
		readAgain(context.Background(), e)
	}
	e.mu.Lock()
	_, gone := e.unread["gone"]
	_, kept := e.unread["one"]
	e.mu.Unlock()
	require.False(t, gone, "a group gone from the cache is not read again")
	require.LessOrEqual(t, reads["gone"], 1)
	require.True(t, kept, "a group the cache holds is read again until a read succeeds")
	require.Equal(t, 3, reads["one"])
}

// While the group is outdated the room of the step of a pool is not known,
// and whether the pool is short of it is not either: the deficit series of
// the pool and the message of its row stay as the last pass that knew the
// room published them, as a CriticalNotExtendable is kept while it cannot be
// judged. A series set to 0 for the time a command of the extender in the
// group is read again would restart the "for" clock of the alert on it on
// every such command, and keep it silent for as long as the group cannot be
// read again; a message without its deficit would be written into the status
// on every such command, and written back once the group is read. Here a pool
// 75% occupied, below its budget, has no room for its step: vg_free.
func TestMetadataDeficitIsKeptWhileTheRoomIsNotKnown(t *testing.T) {
	e, _, pass, _ := extensionFixture(t)
	e.Metrics = monitoring.GetMetrics(t.Name())
	noRoom := internal.VGData{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("0"), VGExtentSize: resource.MustParse("4Mi")}
	e.Source.Cache.StoreVGs([]internal.VGData{noRoom}, bytes.Buffer{})
	want := map[string]float64{monitoring.MetadataDeficitVGFree: float64(128 << 20), monitoring.MetadataDeficitLVMLimit: 0, monitoring.MetadataDeficitBelowThreshold: 0}
	publishPass(t, e, pass)
	require.Equal(t, want, deficitReasons(t, t.Name()), "the step must not fit for the test to tell anything")
	message := mustGroup(t, e.Client).Status.ThinPools[0].Message
	require.Contains(t, message, "Metadata deficit", "the row must name the deficit for the test to tell anything")
	require.Contains(t, message, "insufficient free space in the Volume Group", "the deficit must be one of vg_free for the test to tell anything")

	e.Source.Cache.MarkVGOutdated("one", time.Now())
	for range 2 {
		publishPass(t, e, pass)
		require.Equal(t, want, deficitReasons(t, t.Name()), "the deficit of a room not known is the one last published")
		require.Equal(t, message, mustGroup(t, e.Client).Status.ThinPools[0].Message, "the message of the row keeps the deficit last published")
	}

	room := noRoom
	room.VGFree = resource.MustParse("10Gi")
	e.Source.Cache.StoreVGs([]internal.VGData{room}, bytes.Buffer{})
	e.Source.Cache.StoreVGLogicalVolumes("one", e.Source.Cache.ExistingLVs())
	require.False(t, e.Source.Cache.FindVG("one").Outdated)
	publishPass(t, e, pass)
	require.Equal(t, map[string]float64{monitoring.MetadataDeficitVGFree: 0, monitoring.MetadataDeficitLVMLimit: 0, monitoring.MetadataDeficitBelowThreshold: 0}, deficitReasons(t, t.Name()), "a room known again is judged again")
	require.NotContains(t, mustGroup(t, e.Client).Status.ThinPools[0].Message, "Metadata deficit", "and so is the message of the row")
}

// While the room is not known, a pool keeps only the cause of its deficit the
// room decides, vg_free, and no other cause it last published: whether the
// step fits is what the listing cannot tell, and nothing else. A pool last
// published below_threshold, measured less than 50% occupied with the room
// known, is not called so once it is measured at 75% or not measured: only a
// measurement below 50% names that cause. A pool last published lvm_limit,
// its requirement out of reach of the metadata by whole extents below the
// LVM limit, is not called so once the requirement is within reach again —
// here a thin volume of 200 TiB that made it so is gone from the volumes
// read after the command, while the group is not read yet: the limit does
// not turn on the room. Each of them has no deficit then, as a pool whose
// step is due and whose room is not known has (metadataDeficit), until the
// group is read again.
func TestOnlyADeficitOfTheRoomIsKeptWhileTheRoomIsNotKnown(t *testing.T) {
	for _, tc := range []struct {
		name, before string
	}{
		{"below_threshold_then_measured_75", monitoring.MetadataDeficitBelowThreshold},
		{"below_threshold_then_unmeasured", monitoring.MetadataDeficitBelowThreshold},
		{"lvm_limit_then_within_reach", monitoring.MetadataDeficitLVMLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, pass, lvs := extensionFixture(t)
			e.Metrics = monitoring.GetMetrics(t.Name())
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("10Gi"), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
			first, later := pass, pass
			switch tc.name {
			case "below_threshold_then_measured_75":
				first = withPool(pass, key, func(p *thinpoolusage.Pool) { p.Status.MetadataUsedBytes = 1 })
			case "below_threshold_then_unmeasured":
				first = withPool(pass, key, func(p *thinpoolusage.Pool) { p.Status.MetadataUsedBytes = 1 })
				later = withPool(pass, key, func(p *thinpoolusage.Pool) { p.Error = "the device does not respond" })
			case "lvm_limit_then_within_reach":
				huge := internal.LVData{VGName: "one", VGUuid: "1", LVName: "huge", PoolName: "pool", LVAttr: "Vwi-a-tz--", LVSize: resource.MustParse("200Ti")}
				e.Source.Cache.StoreVGLogicalVolumes("one", append(slices.Clone(lvs), huge))
			}
			publishPass(t, e, first)
			reasons := deficitReasons(t, t.Name())
			require.Positive(t, reasons[tc.before], "the pool must publish %s for the test to tell anything: %v", tc.before, reasons)

			e.Source.Cache.MarkVGOutdated("one", time.Now())
			if tc.name == "lvm_limit_then_within_reach" {
				e.Source.Cache.StoreVGLogicalVolumes("one", lvs)
				require.True(t, e.Source.Cache.FindVG("one").Outdated, "the group must stay outdated for the test to tell anything")
			}
			none := map[string]float64{monitoring.MetadataDeficitVGFree: 0, monitoring.MetadataDeficitLVMLimit: 0, monitoring.MetadataDeficitBelowThreshold: 0}
			for range 2 {
				publishPass(t, e, later)
				require.Equal(t, none, deficitReasons(t, t.Name()), "a cause the room does not decide is not kept while the room is not known")
				require.NotContains(t, mustGroup(t, e.Client).Status.ThinPools[0].Message, "Metadata deficit", "and the message of the row does not name it")
			}
		})
	}
}

// The metadata step of the growth of a pool makes LVM grow the spare
// (pmspare) to the largest metadata of the group after the step, whatever the
// pool, as a step of the extender does, so the growth costs its step so: a
// spare that covers the metadata of the pool after the step but lags a larger
// pool of the group still grows, to the metadata of that pool. Pool pool, of
// 100 GiB at a chunk of 64 KiB, grows to 200 GiB, which its allocation limit
// of 150% needs 400 MiB of metadata for, from 16 MiB; the spare is 400 MiB,
// and pool big has 1200 MiB of metadata. The growth takes 384 MiB of
// metadata, 800 MiB of spare and 100 GiB of data: with one extent less free
// the pool keeps its size and runs no command, with exactly that free it
// takes the step. Alone in spec.thinPools, big being outside it, the pool is
// checked by the room of its step (metadataGrowthRoom); next to big in it, by
// its physical budget (poolPhysicalBudget) first.
func TestPoolGrowthCostsTheSpareToTheLargestMetadataOfTheGroup(t *testing.T) {
	const (
		gi    = uint64(1) << 30
		mi    = uint64(1) << 20
		chunk = uint64(64) << 10
	)
	want := absoluteGrowthMetadata(t, 200*gi, chunk)
	require.Equal(t, 400*mi, want, "the step of the fixture")
	tmeta, spare, big := 16*mi, 400*mi, 1200*mi
	need := 100*gi + (want - tmeta) + (big - spare)
	for _, inSpec := range []bool{false, true} {
		for _, short := range []bool{true, false} {
			name := map[bool]string{false: "alone", true: "next_to_big"}[inSpec] + map[bool]string{true: "_an_extent_short", false: "_exact"}[short]
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				free := need
				if short {
					free -= 4 * mi
				}
				r, commands, group, vg, _ := creationBudgetFixture(t, 1<<40, free, 0)
				group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "200Gi", AllocationLimit: "150%"}}
				if inSpec {
					group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "big", Size: "10Gi", AllocationLimit: "150%"})
				}
				lvs := []internal.LVData{
					{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("100Gi"), ChunkSize: *byteQuantity(chunk), MetadataLv: "[pool_tmeta]"},
					{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(tmeta)},
					{VGName: "vg", VGUuid: "uuid", LVName: "big", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("10Gi"), ChunkSize: *byteQuantity(chunk), MetadataLv: "[big_tmeta]"},
					{VGName: "vg", VGUuid: "uuid", LVName: "[big_tmeta]", LVSize: *byteQuantity(big)},
					{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(spare)},
				}
				r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
				enableReadableMetadata(t, r)
				require.NoError(t, r.cl.Create(ctx, group))
				// The step is the last command either way: an unfinished
				// command ends the reconcile.
				steps := 0
				commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", want).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
					steps++
					return "lvextend --poolmetadatasize", context.Canceled
				})
				commands.EXPECT().GrowThinPool(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
				commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)

				err := r.reconcileThinPoolsIfNeeded(ctx, group, vg, lvs)
				if !short {
					require.ErrorIs(t, err, context.Canceled)
					require.Equal(t, 1, steps, "with room for the spare grown to the metadata of big the step is taken")
					return
				}
				require.NoError(t, err, "a capacity shortfall is not a failure of the group")
				require.Zero(t, steps, "the spare grows to the metadata of big, and the step does not fit")
				status, err := r.poolStatusSource.PoolStatus(*group, r.poolStatusSource.Figures.Latest(), "pool", logger.NewNop())
				require.NoError(t, err)
				require.Contains(t, status.Message, "Thin pool pool stays at 100Gi, below requested 200Gi")
			})
		}
	}
}

// A pool whose failed extension makes it CriticalNotExtendable names the
// failure in the message of its row when the Volume Group has room for the
// extension, and does not when it has none: the lack of room explains it.
// While the group is outdated the room is not known, and the message keeps
// what the last pass that knew the room published, as the cause of a deficit
// does (TestMetadataDeficitIsKeptWhileTheRoomIsNotKnown): dropped for the time
// the group is read again, the message would be written into the status
// without the failure and back on every command in the group. Once the room
// is known again it is judged again. The pool is 90% occupied.
func TestRefusalMessageIsKeptWhileTheRoomIsNotKnown(t *testing.T) {
	for _, tc := range []struct {
		name, before, after string
		named               bool
	}{
		{"room_then_none", "10Gi", "0", true},
		{"none_then_room", "0", "10Gi", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, pass, _ := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			refusalPool(pass, key)
			read := func(free string) {
				e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse(free), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
				e.Source.Cache.StoreVGLogicalVolumes("one", e.Source.Cache.ExistingLVs())
				require.False(t, e.Source.Cache.FindVG("one").Outdated)
			}
			row := func() v1alpha1.LVMVolumeGroupThinPoolStatus { return mustGroup(t, e.Client).Status.ThinPools[0] }
			read(tc.before)
			publishPass(t, e, pass)
			recordFailure(t, e, metav1.Now())
			publishPass(t, e, pass)
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, row().MetadataVerdict, "the failure must make the pool CriticalNotExtendable for the test to tell anything")
			require.Equal(t, tc.named, strings.Contains(row().Message, metadataRefusalMessage), "the room decides whether the message names the failure")
			message := row().Message

			e.Source.Cache.MarkVGOutdated("one", time.Now())
			for range 2 {
				publishPass(t, e, pass)
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, row().MetadataVerdict)
				require.Equal(t, message, row().Message, "the message of the row keeps what the room made it say last")
			}

			read(tc.after)
			publishPass(t, e, pass)
			require.Equal(t, !tc.named, strings.Contains(row().Message, metadataRefusalMessage), "a room known again is judged again")
		})
	}
}

// The spare (pmspare) has to cover the largest metadata of the group, not
// only those of the pool a step was of: the next step of any pool makes LVM
// grow the spare to the largest metadata. So the message an extension leaves
// on a pool whose spare falls short names the spare while it lags the
// metadata of any pool of the group, and only a spare that covers them all
// retires it. Pool pool is extended to 256 MiB of metadata, pool big has 512
// MiB. A spare of 256 MiB after the step lags big (readback); a spare that
// lagged pool itself, 128 MiB after its step, and then grew to 256 MiB, as
// lvcreate of a pool of 256 MiB of metadata grows it, still lags big
// (retirement).
func TestTheSpareMessageStaysWhileTheSpareLagsAnyPool(t *testing.T) {
	const mi = uint64(1) << 20
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	withVolumes := func(lvs []internal.LVData, metadata, spare uint64) []internal.LVData {
		lvs = slices.Clone(lvs)
		lvs[1].LVSize = *byteQuantity(metadata)
		return append(lvs,
			internal.LVData{VGName: "one", VGUuid: "1", LVName: "big", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("512Ki"), MetadataLv: "[big_tmeta]"},
			internal.LVData{VGName: "one", VGUuid: "1", LVName: "[big_tmeta]", LVAttr: "ewi-a-----", LVSize: *byteQuantity(512 * mi)},
			internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVAttr: "ewi-------", LVSize: *byteQuantity(spare)})
	}
	extend := func(t *testing.T, e *MetadataExtender, commands *mock_utils.MockCommands, read []internal.LVData) string {
		t.Helper()
		commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("lvextend", nil)
		commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(read, "lvs", bytes.Buffer{}, nil)
		e.extend(context.Background(), metadataRequest{group: mustGroup(t, e.Client), key: key, size: 256 << 20, pass: &passEnd{}})
		return e.Source.options(thinpoolusage.Pass{}, logger.NewNop()).Shortages[key]
	}

	t.Run("readback", func(t *testing.T) {
		for _, spare := range []uint64{256 * mi, 512 * mi} {
			e, commands, _, lvs := extensionFixture(t)
			e.Source.Cache.StoreVGLogicalVolumes("one", withVolumes(lvs, 128*mi, spare))
			message := extend(t, e, commands, withVolumes(lvs, 256*mi, spare))
			if spare == 512*mi {
				require.Empty(t, message, "a spare that covers big leaves no message")
				continue
			}
			require.Contains(t, message, "spare")
			require.Contains(t, message, fmt.Sprint(256*mi), "the size of the spare")
			require.Contains(t, message, fmt.Sprint(512*mi), "the largest metadata of the group")
		}
	})

	t.Run("retirement", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		e.Source.Cache.StoreVGLogicalVolumes("one", withVolumes(lvs, 128*mi, 128*mi))
		require.Contains(t, extend(t, e, commands, withVolumes(lvs, 256*mi, 128*mi)), "spare", "the step must leave the spare short for the test to tell anything")
		pass.Started = time.Now()
		pass = withPool(pass, key, func(p *thinpoolusage.Pool) {
			p.Status.MetadataTotalBytes, p.Status.MetadataUsedBytes, p.Status.MetadataLVBytes = 256<<20, 1, 256<<20
		})
		for _, spare := range []uint64{256 * mi, 512 * mi} {
			e.Source.Cache.StoreVGLogicalVolumes("one", withVolumes(lvs, 256*mi, spare))
			message := e.Source.options(pass, logger.NewNop()).Shortages[key]
			if spare == 512*mi {
				require.Empty(t, message, "a spare that covers big retires the message")
				continue
			}
			require.Contains(t, message, "spare", "a spare that covers pool but lags big keeps the message")
		}
	})
}

// A request of snapshot admission judged on a measurement started before the
// last command of the growth of its pool that may have grown its metadata —
// the metadata step of the growth, whatever came of it, or the extension of
// its data, with which LVM grows the metadata the new size needs past what
// they have — does not count on the next pass of the extender, as one
// measured before a step of the extender does not: it counts metadata the
// growth may have grown since, and the step it asks for, sized on the
// metadata after the growth, would extend them for a need the growth met. A
// snapshot that still needs more asks again on its next admission, measured
// after the growth, and that request counts. Pool growing, 40% of the group,
// grows by 4 GiB: with 16 MiB of metadata 2% occupied it takes a metadata step
// to 2 GiB first, then the data (step_and_data), or the step is refused for
// want of room and the data keep their size (step_refused); with 3 GiB of
// metadata it takes no step and grows the data alone (data_only).
func TestRequestMeasuredBeforeTheGrowthOfItsPoolDoesNotCount(t *testing.T) {
	for _, tc := range []struct {
		name     string
		metadata uint64
		line     string
		refused  bool
		after    bool
	}{
		{"step_and_data", 16 * queueMi, metadataLine(100, 4096), false, false},
		{"step_refused", 16 * queueMi, metadataLine(100, 4096), true, false},
		{"data_only", 3 * queueGi, queueMetadataRoom, false, false},
		{"measured_after_the_growth", 16 * queueMi, metadataLine(100, 4096), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "growing", Size: "40%", AllocationLimit: "150%"}}
			f := newQueueFixture(t, specs, map[string][2]uint64{"growing": {queueTi - 4*queueGi, tc.metadata}}, tc.metadata, 64*queueGi)
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": tc.line})
			if tc.refused {
				f.refused, f.refusal = "growing", fmt.Errorf("unable to extend thin pool metadata: %w", utils.ErrInsufficientSpace)
			}
			key := thinpoolusage.PoolKey{VG: "vg", Pool: "growing"}
			if !tc.after {
				f.r.poolStatusSource.RequestMetadataExtension(key, "snapshot", 8*queueMi, time.Now())
			}
			f.reconcileWaiting()
			require.Equal(t, tc.metadata == 16*queueMi, len(f.metadataTargets["growing"]) == 1, "the growth must take its metadata step, or not, for the test to tell anything")
			require.Equal(t, !tc.refused, f.grows["growing"] == 1, "the data must grow, or not, for the test to tell anything")
			metadata := uint64(f.lvs[f.index("[growing_tmeta]")].LVSize.Value())
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": metadataLine(100, metadata/4096)})
			if tc.after {
				f.r.poolStatusSource.RequestMetadataExtension(key, "snapshot", 8*queueMi, time.Now())
			}
			e := policyExtender(f)
			require.NoError(t, e.Publish(context.Background(), f.r.poolStatusSource.Figures.Latest()))
			step := queuedSteps(e)["growing"]
			if tc.after {
				require.True(t, step.requested, "a request measured after the growth counts")
				require.Greater(t, step.size, metadata)
				return
			}
			require.Zero(t, step.size, "a request measured before the growth of its pool does not count")
		})
	}
}

// calledFromAuthorization tells whether authorizeThinPoolMutation is on the
// stack of the caller.
func calledFromAuthorization() bool {
	const name = "authorizeThinPoolMutation"
	pc := make([]uintptr, 64)
	frames := runtime.CallersFrames(pc[:runtime.Callers(2, pc)])
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, "."+name) {
			return true
		}
		if !more {
			return false
		}
	}
}

// The growth and the creation of a pool wait for a group a command has
// changed (internal.VGData.Outdated) whether it is so when the reserve of the
// metadata steps is judged or when the growth or the creation is about to
// run: a reserve judged while the group is outdated holds nothing for a pool
// from 80% whose verdict is not known, and the read after the command may
// end between the reserve and the command, which then takes the room of the
// step the read shows wanted, for good. Pool a is 85% occupied: the reserve
// holds its step, 4064 MiB of the 4 GiB and 64 MiB free, and nothing while
// the group is outdated. The read is made to land after the reserve and
// before the growth or the creation decides to wait, in the read of the group
// either authorizes its command by; with the group outdated when the reserve
// is judged, neither gets past it. The creation waits before it writes the
// condition Updating: that condition is written only for a command that
// follows.
func TestGrowthAndCreationWaitForAGroupOutdatedWhenTheReserveIsJudged(t *testing.T) {
	t.Run("growth", func(t *testing.T) {
		f := policyFixture(t, 4*queueGi+64*queueMi, map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(3500, 4096), "b": metadataLine(100, 4096)})
		require.Equal(t, 4064*queueMi, f.r.metadataExtensionReserve(f.group, "growing", f.free), "the reserve must hold the step of a for the test to tell anything")
		f.r.sdsCache.MarkVGOutdated("vg", time.Now())
		require.Zero(t, f.r.metadataExtensionReserve(f.group, "growing", f.free), "the reserve must hold nothing while the group is outdated for the test to tell anything")
		read := false
		f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if !read && calledFromAuthorization() {
				read = true
				f.readAfterTheCommand()
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		free := f.free
		requeue := f.reconcileWaiting()
		require.True(t, read, "the read must land between the reserve and the wait for the test to tell anything")
		require.Zero(t, f.grows["growing"], "the growth waits")
		require.Equal(t, free, f.free, "nothing of the room held for a is taken")
		require.Positive(t, requeue, "a growth that waits is retried")
		require.Contains(t, f.poolMessage("growing"), "its growth waits until the free space of the Volume Group is read again")
	})
	t.Run("creation", func(t *testing.T) {
		specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, {Name: "new", Size: "3Gi", AllocationLimit: "150%"}}
		f := newQueueFixture(t, specs, map[string][2]uint64{"a": {queueTi, 16 * queueMi}}, 16*queueMi, 4*queueGi+64*queueMi)
		measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": metadataLine(3500, 4096)})
		require.Equal(t, 4064*queueMi, f.r.metadataExtensionReserve(f.group, "new", f.free), "the reserve must hold the step of a for the test to tell anything")
		f.r.sdsCache.MarkVGOutdated("vg", time.Now())
		require.Zero(t, f.r.metadataExtensionReserve(f.group, "new", f.free), "the reserve must hold nothing while the group is outdated for the test to tell anything")
		read := false
		f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if !read && calledFromAuthorization() {
				read = true
				f.readAfterTheCommand()
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		reasons := recordAppliedReasons(f.r)
		free := f.free
		requeue := f.reconcileWaiting()
		require.True(t, read, "the read must land between the reserve and the wait for the test to tell anything")
		require.Empty(t, f.createSizes["new"], "the creation waits")
		require.Equal(t, free, f.free, "nothing of the room held for a is taken")
		require.Positive(t, requeue, "a creation that waits is retried")
		require.Contains(t, appliedCondition(t, f.group).Message, "thin pool new is not created yet: its creation waits until the free space of the Volume Group is read again")
		require.NotContains(t, *reasons, internal.ReasonUpdating, "a creation that waits writes no Updating: no command follows")
	})
}

// A group a command marks outdated after the reserve was judged and before
// the growth or the creation of a pool runs its command makes them wait too:
// the free space they would take was read before the command. The mark is
// made to land in the read of the group either authorizes its command by. The
// creation waits before it writes the condition Updating.
func TestGrowthAndCreationWaitForAGroupOutdatedAfterTheReserve(t *testing.T) {
	t.Run("growth", func(t *testing.T) {
		f := policyFixture(t, 4*queueGi+64*queueMi, map[string]string{"growing": metadataLine(100, 4096), "a": metadataLine(100, 4096), "b": metadataLine(100, 4096)})
		marked := false
		f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if !marked && calledFromAuthorization() {
				marked = true
				f.r.sdsCache.MarkVGOutdated("vg", time.Now())
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		free := f.free
		requeue := f.reconcileWaiting()
		require.True(t, marked, "the mark must land after the reserve for the test to tell anything")
		require.Zero(t, f.grows["growing"], "the growth waits")
		require.Equal(t, free, f.free)
		require.Positive(t, requeue)
	})
	t.Run("creation", func(t *testing.T) {
		specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Ti", AllocationLimit: "150%"}, {Name: "new", Size: "3Gi", AllocationLimit: "150%"}}
		f := newQueueFixture(t, specs, map[string][2]uint64{"a": {queueTi, 16 * queueMi}}, 16*queueMi, 4*queueGi+64*queueMi)
		measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": metadataLine(100, 4096)})
		marked := false
		f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if !marked && calledFromAuthorization() {
				marked = true
				f.r.sdsCache.MarkVGOutdated("vg", time.Now())
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		reasons := recordAppliedReasons(f.r)
		free := f.free
		requeue := f.reconcileWaiting()
		require.True(t, marked, "the mark must land after the reserve for the test to tell anything")
		require.Empty(t, f.createSizes["new"], "the creation waits")
		require.Equal(t, free, f.free)
		require.Positive(t, requeue)
		require.Contains(t, appliedCondition(t, f.group).Message, "thin pool new is not created yet: its creation waits until the free space of the Volume Group is read again")
		require.NotContains(t, *reasons, internal.ReasonUpdating, "a creation that waits writes no Updating: no command follows")
	})
}

// The message of a pool keeps the failure it named only while the room alone
// leaves the growth of its metadata unknown. A step that brought the metadata
// volume to the LVM limit leaves no extent to grow by, whatever the room: once
// the volumes read after it list the volume at the limit, the group not read
// yet, the pool is CriticalNotExtendable by the limit and its message names no
// failed extension, though it named one before the step.
func TestRefusalIsNotKeptForAPoolAtTheLimit(t *testing.T) {
	e, _, pass, lvs := extensionFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	refusalPool(pass, key)
	row := func() v1alpha1.LVMVolumeGroupThinPoolStatus { return mustGroup(t, e.Client).Status.ThinPools[0] }
	e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("10Gi"), VGExtentSize: resource.MustParse("4Mi")}}, bytes.Buffer{})
	publishPass(t, e, pass)
	recordFailure(t, e, metav1.Now())
	publishPass(t, e, pass)
	require.Contains(t, row().Message, metadataRefusalMessage, "the message must name the failure for the test to tell anything")

	e.Source.Cache.MarkVGOutdated("one", time.Now())
	atLimit := slices.Clone(lvs)
	require.Equal(t, "[pool_tmeta]", atLimit[1].LVName)
	atLimit[1].LVSize = *byteQuantity(thinpool.MaxMetadata)
	e.Source.Cache.StoreVGLogicalVolumes("one", atLimit)
	require.True(t, e.Source.Cache.FindVG("one").Outdated, "the group must stay outdated for the test to tell anything")
	publishPass(t, e, pass)
	require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, row().MetadataVerdict)
	require.NotContains(t, row().Message, metadataRefusalMessage, "the limit, not the failure, makes the pool CriticalNotExtendable")
}

// The end of the last command that may have grown the metadata of a pool is
// the later of those recorded, whatever order they are recorded in: the
// worker of the extender and the reconcile of a growth record theirs apart.
// A request measured between two ends does not count.
func TestStepEndKeepsTheLaterOfTwo(t *testing.T) {
	source := NewPoolStatusSource(cache.New(), &thinpoolusage.Store{})
	key := thinpoolusage.PoolKey{VG: "vg", Pool: "pool"}
	earlier := time.Now()
	later := earlier.Add(time.Second)
	source.recordStepEnd(key, later)
	source.recordStepEnd(key, earlier)
	source.RequestMetadataExtension(key, "between", 1, earlier.Add(time.Millisecond))
	source.RequestMetadataExtension(thinpoolusage.PoolKey{VG: "vg", Pool: "other"}, "control", 1, earlier.Add(time.Millisecond))
	require.Equal(t, map[thinpoolusage.PoolKey]uint64{{VG: "vg", Pool: "other"}: 1}, source.takeMetadataRequests(), "only the request of a pool with no later end counts")
}
