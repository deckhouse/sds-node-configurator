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
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// extended is whether the step extend took succeeded, whether or not its
// command ran.
func extended(succeeded, _ bool) bool { return succeeded }

func TestMetadataRechecksOwnershipAfterQueueing(t *testing.T) {
	for _, tc := range []struct{ name, tags, uuid string }{
		{"taken back", "", "1"}, {"replaced", internal.LVMTags[0], "new"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, pass, _ := extensionFixture(t)
			vg := *e.Source.Cache.FindVG("one")
			vg.VGTags = internal.LVMTags[0]
			e.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			require.NoError(t, e.Publish(t.Context(), pass))
			require.Len(t, e.queue, 1)
			commands := mock_utils.NewMockCommands(gomock.NewController(t))
			e.Commands = commands
			vg.VGTags, vg.VGUUID = tc.tags, tc.uuid
			commands.EXPECT().GetVG("one").Return(vg, "vgs", bytes.Buffer{}, nil)
			ok, ran := e.extend(t.Context(), e.queue[0])
			require.False(t, ok)
			require.False(t, ran)
		})
	}
}

// readAgain reads again every group left unread, as the wakeup by a Publish
// that came while they were left unread does (MetadataExtender.readUnread).
func readAgain(ctx context.Context, e *MetadataExtender) {
	e.mu.Lock()
	for vg, left := range e.unread {
		left.woken = true
		e.unread[vg] = left
	}
	e.mu.Unlock()
	e.readUnread(ctx)
}

// noMeasurement is the measurement of a pool for an extender whose test does
// not measure one, or sets MeasurePool itself.
func noMeasurement(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) {
	return thinpoolusage.Pass{}, errors.New("no measurement in this test")
}

// extensionFixture is the pool "pool" of spec.thinPools of the group "group",
// 1 TiB with a 512 KiB chunk and a limit of 150%, whose 128 MiB of metadata are
// 75% occupied: past 50%, so a step to 256 MiB, what the allocation limit
// requires, is wanted, and below 80%, so the verdict is Normal. The Volume
// Group has 10 GiB free, room for the whole step: its share is all of it. The
// free space read after a command is that of the cache.
func expectManagedVG(commands *mock_utils.MockCommands) {
	commands.EXPECT().GetVG("one").AnyTimes().Return(internal.VGData{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0]}, "vgs", bytes.Buffer{}, nil)
}

func extensionFixture(t *testing.T) (*MetadataExtender, *mock_utils.MockCommands, thinpoolusage.Pass, []internal.LVData) {
	t.Helper()
	publisher, cl, pass, lvs := newPublication(t)
	commands := commandsWithPoolTagging(t)
	expectManagedVG(commands)
	vg := *publisher.Source.Cache.FindVG("one")
	vg.VGTags = internal.LVMTags[0]
	publisher.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	e := NewMetadataExtender(cl, publisher.Source, commands, "node", logger.NewNop(), nil, noMeasurement, time.Minute)
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		_, vgs := e.Source.Cache.PoolSnapshot()
		return vgs, "vgs", bytes.Buffer{}, nil
	})
	var group v1alpha1.LVMVolumeGroup
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group"}, &group))
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti", AllocationLimit: "150%"}}
	require.NoError(t, cl.Update(context.Background(), &group))
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
	pool.Status.MetadataUsedBytes = 96 << 20
	pass.Pools[key] = pool
	pass.Started = time.Now()
	e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) { return pass, nil }
	return e, commands, pass, lvs
}

// The queue takes a step for metadata at least 50% occupied, whether or not
// they cover the budget, and none for metadata less occupied, not even below
// the budget. The step is adaptive: with room for part of it the pool gets
// that part, in whole extents; with no room at all, none. A pool not measured
// readable and active takes none. The step is sized from the size LVM reports
// of the metadata volume, though the kernel addresses less of it.
func TestMetadataExtensionQueuePredicates(t *testing.T) {
	for _, tc := range []struct {
		name string
		// size is the size of the step queued, 0 for none.
		size uint64
	}{
		{"below_the_budget_half_occupied", 256 << 20},
		{"kernel_addresses_less", 256 << 20},
		{"volume_past_whole_blocks", 2 * (128<<20 + 2<<10)},
		{"below_the_budget_barely_used", 0},
		{"below_the_budget_just_below_half", 0},
		{"budget_covered_at_half", 512 << 20},
		{"budget_covered_occupied", 512 << 20},
		{"partial_room", 128<<20 + 64<<20},
		{"no_room", 0},
		{"unreadable", 0},
		{"inactive", 0},
		{"unmeasured", 0},
		{"taken_back", 0},
		{"replaced", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, pass, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			pool := pass.Pools[key]
			switch tc.name {
			case "taken_back", "replaced":
				vg := *e.Source.Cache.FindVG("one")
				vg.VGTags = ""
				if tc.name == "replaced" {
					vg.VGTags, vg.VGUUID = internal.LVMTags[0], "new"
				}
				e.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			case "below_the_budget_barely_used":
				pool.Status.MetadataUsedBytes = 1
			case "kernel_addresses_less":
				// The step is sized from the volume LVM records, which the
				// command changes, not from the metadata the kernel
				// addresses of it.
				pool.Status.MetadataTotalBytes = 128<<20 - 4<<10
			case "volume_past_whole_blocks":
				// Extents of 2 KiB leave the volume 2 KiB past the 128 MiB
				// the kernel addresses: the full step doubles the volume,
				// not what the kernel addresses of it, and the budget,
				// 256 MiB, is below that.
				pool.Status.MetadataLVBytes = 128<<20 + 2<<10
				e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("10Gi"), VGExtentSize: resource.MustParse("2Ki")}}, bytes.Buffer{})
			case "below_the_budget_just_below_half":
				pool.Status.MetadataUsedBytes = 64<<20 - 1
			case "budget_covered_at_half":
				pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 256<<20, 256<<20
				pool.Status.MetadataUsedBytes = 128 << 20
			case "budget_covered_occupied":
				pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 256<<20, 256<<20
				pool.Status.MetadataUsedBytes = (256<<20)*4/5 + 1
			case "partial_room":
				// 256 MiB free, and no spare: the spare has to grow to the
				// metadata after the step, so a step of 64 MiB takes them all.
				e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("256Mi")}}, bytes.Buffer{})
			case "no_room":
				e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGTags: internal.LVMTags[0], VGFree: resource.MustParse("0")}}, bytes.Buffer{})
			case "unreadable":
				pool.Error = "read failed"
			case "inactive":
				pool.Active = false
			case "unmeasured":
				pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 0, 0
			}
			pass.Pools[key] = pool
			require.NoError(t, e.Publish(context.Background(), pass))
			e.mu.Lock()
			queue := slices.Clone(e.queue)
			e.mu.Unlock()
			if tc.size == 0 {
				require.Empty(t, queue)
			} else {
				require.Len(t, queue, 1)
				require.Equal(t, tc.size, queue[0].size, "the size of the step")
				require.False(t, queue[0].requested)
			}
			require.Equal(t, foreignPoolTag+"=Capacity", lvs[0].LvTags)
		})
	}
}

func TestMetadataExtensionAlwaysReadsBackAndReportsSpare(t *testing.T) {
	for _, name := range []string{"success", "exit_five", "missing_spare", "readback_error"} {
		t.Run(name, func(t *testing.T) {
			e, commands, pass, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			var group v1alpha1.LVMVolumeGroup
			require.NoError(t, e.Client.Get(context.Background(), client.ObjectKey{Name: "group"}, &group))
			lvs[1].LVSize = resource.MustParse("256Mi")
			spare := internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("256Mi")}
			if name == "missing_spare" {
				spare.LVSize = resource.MustParse("128Mi")
			}
			lvs = append(lvs, spare)
			var commandErr, readErr error
			if name == "exit_five" {
				commandErr = errors.New("exit status 5")
			}
			if name == "readback_error" {
				readErr = errors.New("readback unavailable")
			}
			gomock.InOrder(commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("extend", commandErr), commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "read", bytes.Buffer{}, readErr))
			e.extend(context.Background(), metadataRequest{group: group, key: key, size: 256 << 20, pass: &passEnd{}})
			message := e.Source.options(pass, logger.NewNop()).Shortages[key]
			switch name {
			case "success":
				require.Empty(t, message)
			case "exit_five":
				require.Contains(t, message, "exit status 5")
				cached := e.Source.Cache.LVSnapshot("one", "[pool_tmeta]")
				require.Equal(t, int64(256<<20), cached.Data.LVSize.Value())
			case "missing_spare":
				require.Contains(t, message, "spare")
				require.Contains(t, message, "134217728")
				require.Contains(t, message, "268435456")
			case "readback_error":
				require.Contains(t, message, "readback unavailable")
			}
		})
	}
}

// Only an extension that brings the metadata and the spare to the target wakes
// the reconcile of the group: another pool of the group may have kept its size
// for want of the room held for this step, and takes what is left of it now
// rather than on the next event of the group. An attempt that fell short, was
// refused or whose outcome is unknown frees nothing for sure, and wakes nothing.
// The wakeup comes once, with the first pass started after the step, not with
// the step itself.
func TestSuccessfulMetadataExtensionWakesTheGroup(t *testing.T) {
	for _, name := range []string{"success", "exit_five", "missing_spare", "readback_error", "unknown"} {
		t.Run(name, func(t *testing.T) {
			e, commands, _, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			var woken []string
			e.Wake = func(name string) { woken = append(woken, name) }
			lvs[1].LVSize = resource.MustParse("256Mi")
			spare := internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("256Mi")}
			if name == "missing_spare" {
				spare.LVSize = resource.MustParse("128Mi")
			}
			lvs = append(lvs, spare)
			var commandErr, readErr error
			switch name {
			case "exit_five":
				commandErr = errors.New("exit status 5")
			case "readback_error":
				readErr = errors.New("readback unavailable")
			case "unknown":
				commandErr = context.DeadlineExceeded
			}
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("extend", commandErr)
			if name != "unknown" {
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "read", bytes.Buffer{}, readErr)
			}
			ctx := context.Background()
			pass, err := e.MeasurePool(ctx, key)
			require.NoError(t, err)
			require.NoError(t, e.Publish(ctx, pass))
			runMetadataWorker(t, e)
			require.Empty(t, woken, "the step itself wakes nothing")
			require.NoError(t, e.Publish(ctx, pass))
			require.Empty(t, woken, "a pass started before the step completed wakes nothing")
			pass.Started = time.Now()
			require.NoError(t, e.Publish(ctx, pass))
			if name != "success" {
				require.Empty(t, woken)
				return
			}
			require.Equal(t, []string{"group"}, woken, "the first pass started after the step wakes the group")
			pass.Started = time.Now()
			require.NoError(t, e.Publish(ctx, pass))
			require.Equal(t, []string{"group"}, woken, "one step wakes the group once")
		})
	}
}

func TestMetadataQueueWaitsForAPassAfterCommandCompletion(t *testing.T) {
	e, commands, pass, lvs := extensionFixture(t)
	lvs[1].LVSize = resource.MustParse("256Mi")
	lvs = append(lvs, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("256Mi")})
	var calls atomic.Int32
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).DoAndReturn(func(context.Context, string, string, uint64) (string, error) { calls.Add(1); return "extend", nil })
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "read", bytes.Buffer{}, nil)
	require.NoError(t, e.Publish(context.Background(), pass))
	require.NoError(t, e.Publish(context.Background(), pass))
	stop := startMetadataWorker(t, e)
	require.Eventually(t, func() bool { e.mu.Lock(); defer e.mu.Unlock(); return len(e.pending) == 0 }, time.Second, time.Millisecond)
	require.NoError(t, stop())
	require.NoError(t, e.Publish(context.Background(), pass))
	require.Equal(t, int32(1), calls.Load())
	e.mu.Lock()
	require.Empty(t, e.queue)
	e.mu.Unlock()
}

func TestMetadataReadbackUsesTheRightVGAndSpareSize(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	lvs := []internal.LVData{{VGName: "one", VGUuid: "1", LVName: "pool", MetadataLv: "[other_tmeta]"}, {VGName: "one", VGUuid: "1", LVName: "[other_tmeta]", LVSize: resource.MustParse("300Mi")}, {VGName: "two", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}, {VGName: "one", VGUuid: "1", LVName: "[lvol1_pmspare]", LVSize: resource.MustParse("256Mi")}}
	require.Contains(t, metadataReadbackIssue(lvs, key, 256<<20), "spare")
	lvs[3].LVSize = resource.MustParse("300Mi")
	require.Empty(t, metadataReadbackIssue(lvs, key, 256<<20))
}

func TestMetadataWorkerSerializesTwoPoolsInOneGroup(t *testing.T) {
	e, commands, pass, lvs := extensionFixture(t)
	second := lvs[0]
	second.LVName = "second"
	second.MetadataLv = "[second_tmeta]"
	lvs = append(lvs, second, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[second_tmeta]", LVSize: resource.MustParse("128Mi")})
	e.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	key := thinpoolusage.PoolKey{VG: "one", Pool: "second"}
	pool := pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}]
	pool.LV = second
	pass.Pools[key] = pool
	e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) { return pass, nil }
	// Both pools are in spec.thinPools; the 10 GiB free cover both steps.
	group := mustGroup(t, e.Client)
	group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "second", Size: "1Ti", AllocationLimit: "150%"})
	require.NoError(t, e.Client.Update(context.Background(), &group))
	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	// A worker held in the command cannot see its context end. A deferred
	// call runs when the test function returns, before any cleanup, so the
	// stop of the worker never waits for a command that is still held.
	defer unblock()
	var calls atomic.Int32
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", gomock.Any(), uint64(256<<20)).Times(2).DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return "extend", nil
	})
	for i := range lvs {
		if strings.HasSuffix(strings.Trim(lvs[i].LVName, "[]"), "_tmeta") {
			lvs[i].LVSize = resource.MustParse("256Mi")
		}
	}
	lvs = append(lvs, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("256Mi")})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Times(2).Return(lvs, "read", bytes.Buffer{}, nil)
	require.NoError(t, e.Publish(context.Background(), pass))
	e.mu.Lock()
	require.Len(t, e.queue, 2)
	e.mu.Unlock()
	stop := startMetadataWorker(t, e)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	require.Equal(t, int32(1), calls.Load(), "second pool cannot start while first command has not returned")
	unblock()
	require.Eventually(t, func() bool { e.mu.Lock(); defer e.mu.Unlock(); return len(e.pending) == 0 }, time.Second, time.Millisecond)
	require.NoError(t, stop())
	require.Equal(t, int32(2), calls.Load())
}

// The worker takes no step for metadata LVM reports at the size of the step,
// though the kernel addresses less of them: LVM sizes the metadata volume in
// extents, the kernel addresses whole metadata blocks of it up to its limit,
// and the step and its readback are sized by the volume. Here extents of
// 2 KiB give a step to 256 MiB and 2 KiB, of which the kernel addresses
// 256 MiB. An extent short of the size, the step is taken.
func TestMetadataStepJudgesTheSizeLVMReports(t *testing.T) {
	const size = 256<<20 + 2<<10
	for _, tc := range []struct {
		name   string
		volume uint64
		steps  int32
	}{
		{"at_the_size", size, 0},
		{"an_extent_short", size - 2<<10, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, commands, pass, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			pool := pass.Pools[key]
			pool.Status.MetadataLVBytes = tc.volume
			pool.Status.MetadataTotalBytes = thinpoolusage.MetadataCapacity(tc.volume)
			pool.Status.MetadataUsedBytes = pool.Status.MetadataTotalBytes / 4 * 3
			pass.Pools[key] = pool
			e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) { return pass, nil }
			var steps atomic.Int32
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(size)).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
				steps.Add(1)
				return "lvextend", nil
			})
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
			e.extend(context.Background(), metadataRequest{group: mustGroup(t, e.Client), key: key, size: size, pass: &passEnd{}})
			require.Equal(t, tc.steps, steps.Load(), "steps taken for metadata of %d bytes by LVM, %d by the kernel, toward %d", tc.volume, pool.Status.MetadataTotalBytes, size)
		})
	}
}

// A message a step left is retired by a pass that measured the pool with the
// metadata LVM reports at the target: a volume of 256 MiB and 2 KiB, of which
// the kernel addresses 256 MiB, with the spare as large, is the volume the
// step asked for.
func TestMetadataIssueResolvedOnTheVolumeLVMReports(t *testing.T) {
	_, _, pass, lvs := extensionFixture(t)
	const volume = 256<<20 + 2<<10
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Status.MetadataLVBytes, pool.Status.MetadataTotalBytes = volume, thinpoolusage.MetadataCapacity(volume)
	pass.Pools[key] = pool
	lvs = slices.Clone(lvs)
	lvs[1].LVSize = *resource.NewQuantity(volume, resource.BinarySI)
	lvs = append(lvs, internal.LVData{VGName: "one", LVName: "[lvol0_pmspare]", LVSize: *resource.NewQuantity(volume, resource.BinarySI)})
	issue := metadataIssue{target: volume, after: pass.Started.Add(-time.Second)}
	require.True(t, metadataIssueResolved(key, issue, pass, lvs, false), "the metadata at the volume of the step leave the message")
}

func TestMetadataWorkerRechecksSpecIdentityAndMeasurement(t *testing.T) {
	for _, name := range []string{"spec_changed", "recreated", "unreadable"} {
		t.Run(name, func(t *testing.T) {
			e, _, pass, _ := extensionFixture(t)
			var before v1alpha1.LVMVolumeGroup
			require.NoError(t, e.Client.Get(context.Background(), client.ObjectKey{Name: "group"}, &before))
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			if name == "unreadable" {
				pool := pass.Pools[key]
				pool.Error = "unreadable"
				pass.Pools[key] = pool
				e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) { return pass, nil }
			} else {
				fresh := before.DeepCopy()
				if name == "spec_changed" {
					fresh.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti", AllocationLimit: "300%"}}
				} else {
					fresh.UID = "different"
				}
				require.NoError(t, e.Client.Update(context.Background(), fresh))
			}
			e.extend(context.Background(), metadataRequest{group: before, key: key, size: 256 << 20, pass: &passEnd{}})
		})
	}
}

func markGroupDeleting(t *testing.T, cl client.Client) {
	t.Helper()
	var group v1alpha1.LVMVolumeGroup
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group"}, &group))
	group.Finalizers = append(group.Finalizers, "storage.deckhouse.io/test")
	require.NoError(t, cl.Update(context.Background(), &group))
	require.NoError(t, cl.Delete(context.Background(), &group))
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group"}, &group))
	require.False(t, group.DeletionTimestamp.IsZero())
}

// An LVMVolumeGroup being deleted is never extended: it is not queued, a queued
// request is dropped before the pool is measured, and a deletion that starts
// while the pool is measured is caught by the check right before the command.
// The mock expects no command, so reaching one fails the test.
func TestMetadataWorkerSkipsDeletingGroup(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	t.Run("not_queued", func(t *testing.T) {
		e, _, pass, _ := extensionFixture(t)
		require.NoError(t, e.Publish(context.Background(), pass))
		e.mu.Lock()
		require.Len(t, e.queue, 1, "the fixture queues an extension while the group is live")
		e.queue, e.pending = nil, map[thinpoolusage.PoolKey]bool{}
		e.mu.Unlock()
		markGroupDeleting(t, e.Client)
		require.NoError(t, e.Publish(context.Background(), pass))
		e.mu.Lock()
		defer e.mu.Unlock()
		require.Empty(t, e.queue)
	})
	t.Run("deleting_before_measurement", func(t *testing.T) {
		e, _, _, _ := extensionFixture(t)
		var before v1alpha1.LVMVolumeGroup
		require.NoError(t, e.Client.Get(context.Background(), client.ObjectKey{Name: "group"}, &before))
		measure := e.MeasurePool
		measured := 0
		e.MeasurePool = func(ctx context.Context, key thinpoolusage.PoolKey) (thinpoolusage.Pass, error) {
			measured++
			return measure(ctx, key)
		}
		markGroupDeleting(t, e.Client)
		e.extend(context.Background(), metadataRequest{group: before, key: key, size: 256 << 20, pass: &passEnd{}})
		require.Zero(t, measured, "a deleting group is dropped before its pool is measured")
	})
	t.Run("deleted_during_measurement", func(t *testing.T) {
		e, _, _, _ := extensionFixture(t)
		var before v1alpha1.LVMVolumeGroup
		require.NoError(t, e.Client.Get(context.Background(), client.ObjectKey{Name: "group"}, &before))
		measure := e.MeasurePool
		e.MeasurePool = func(ctx context.Context, key thinpoolusage.PoolKey) (thinpoolusage.Pass, error) {
			markGroupDeleting(t, e.Client)
			return measure(ctx, key)
		}
		e.extend(context.Background(), metadataRequest{group: before, key: key, size: 256 << 20, pass: &passEnd{}})
	})
}

func TestDataGrowthShortageDoesNotChangeReadiness(t *testing.T) {
	publisher, cl, pass, _ := newPublication(t)
	request := dataShortageFixture(t, cl)
	setCachedDataShortage(publisher.Source, request, request.Spec.ThinPools[0], "data growth below requested size")
	var group v1alpha1.LVMVolumeGroup
	require.NoError(t, publisher.Client.Get(context.Background(), client.ObjectKey{Name: "group"}, &group))
	status, err := publisher.Source.PoolStatus(group, pass, "pool", logger.NewNop())
	require.NoError(t, err)
	require.True(t, status.Ready)
	require.Contains(t, status.Message, "data growth below requested size")
}

// Metadata below what the allocations require, with room in the Volume Group
// for the step, are an extension the extender queues, not a deficit: the pool
// carries no deficit message and the vg_free deficit series of the pool is
// zero.
func TestMetadataBelowRequiredWithRoomIsNoDeficit(t *testing.T) {
	e, _, pass, _ := extensionFixture(t)
	e.Metrics = monitoring.GetMetrics(t.Name())
	require.NoError(t, e.Publish(context.Background(), pass))
	e.mu.Lock()
	queued := len(e.queue)
	e.mu.Unlock()
	require.Equal(t, 1, queued, "the metadata must be below what is required and extendable for the test to tell anything")
	require.NotContains(t, verdict(t, e, pass, "pool").Message, "Metadata deficit")
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	found := false
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_thin_pool_metadata_deficit_bytes" {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == t.Name() && labels["reason"] == "vg_free" {
				found = true
				require.Zero(t, sample.GetGauge().GetValue(), "an extendable pool has no vg_free deficit")
			}
		}
	}
	require.True(t, found, "the vg_free deficit series of the pool is published")
}

func metadataBudgetSeries(t *testing.T, node string) []string {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	var series []string
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_thin_pool_metadata_required_bytes" && family.GetName() != "sds_node_configurator_thin_pool_metadata_deficit_bytes" {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == node {
				series = append(series, family.GetName()+"/"+labels["vg"]+"/"+labels["pool"]+"/"+labels["reason"])
			}
		}
	}
	return series
}

// unlistable fails every List, as an API server the agent cannot reach.
type unlistable struct{ client.Client }

func (unlistable) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("the API server does not answer")
}

// A pass that cannot list the groups must leave the series of the previous
// pass in place: deleting them first and filling them later turns an error
// into a gap, and a gap restarts the "for" clock of the deficit alerts. A pool
// the pass lists but that can be judged neither from the cache nor from the
// status is skipped without keeping the others from their series. Only a pass
// that completes retires the series of pools it no longer has.
func TestMetadataBudgetSeriesSurviveAFailedPass(t *testing.T) {
	e, _, pass, _ := extensionFixture(t)
	e.Metrics = monitoring.GetMetrics(t.Name())
	require.NoError(t, e.Publish(context.Background(), pass))
	published := metadataBudgetSeries(t, t.Name())
	require.Len(t, published, 4, "required plus a deficit series per reason, three of them")

	reachable := e.Client
	e.Client = unlistable{Client: reachable}
	require.Error(t, e.Publish(context.Background(), pass))
	require.ElementsMatch(t, published, metadataBudgetSeries(t, t.Name()), "a failed pass keeps the previous series")
	e.Client = reachable

	vanished := withPool(pass, thinpoolusage.PoolKey{VG: "one", Pool: "vanished"}, func(*thinpoolusage.Pool) {})
	require.NoError(t, e.Publish(context.Background(), vanished))
	require.ElementsMatch(t, published, metadataBudgetSeries(t, t.Name()), "a pool nothing tells about keeps the others from nothing")

	empty := pass
	empty.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{}
	require.NoError(t, e.Publish(context.Background(), empty))
	require.Empty(t, metadataBudgetSeries(t, t.Name()), "a completed pass retires pools it no longer measures nor finds in the status")
}

func verdictCriticalSeries(t *testing.T, node string) map[string]float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	series := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_thin_pool_metadata_verdict_critical" {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == node {
				series[labels["volume_group"]+"/"+labels["thin_pool"]] = sample.GetGauge().GetValue()
			}
		}
	}
	return series
}

// The verdict gauge follows the published metadata verdict of each pool: 1
// for CriticalNotExtendable, 0 for any other, and no series once the pool is
// gone.
func TestMetadataVerdictCriticalSeries(t *testing.T) {
	e, _, pass, _ := extensionFixture(t)
	e.Metrics = monitoring.GetMetrics(t.Name())
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	require.NoError(t, e.Publish(context.Background(), pass))
	require.Equal(t, map[string]float64{"one/pool": 0}, verdictCriticalSeries(t, t.Name()))

	// Occupied past the threshold with no room in the volume group to extend.
	e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("9Ti"), VGFree: resource.MustParse("0")}}, bytes.Buffer{})
	critical := pass
	critical.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{}
	for k, v := range pass.Pools {
		critical.Pools[k] = v
	}
	pool := critical.Pools[key]
	pool.Status.MetadataUsedBytes = pool.Status.MetadataTotalBytes * 9 / 10
	critical.Pools[key] = pool
	status, err := e.Source.PoolStatus(mustGroup(t, e.Client), critical, "pool", logger.NewNop())
	require.NoError(t, err)
	require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, status.MetadataVerdict)
	require.NoError(t, e.Publish(context.Background(), critical))
	require.Equal(t, map[string]float64{"one/pool": 1}, verdictCriticalSeries(t, t.Name()))

	empty := pass
	empty.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{}
	require.NoError(t, e.Publish(context.Background(), empty))
	require.Empty(t, verdictCriticalSeries(t, t.Name()))
}

// withPool returns a copy of the pass with the pool changed, the pass itself
// left as it was.
func withPool(pass thinpoolusage.Pass, key thinpoolusage.PoolKey, change func(*thinpoolusage.Pool)) thinpoolusage.Pass {
	changed := pass
	changed.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{}
	for k, v := range pass.Pools {
		changed.Pools[k] = v
	}
	pool := changed.Pools[key]
	change(&pool)
	changed.Pools[key] = pool
	return changed
}

// unmeasuredPool are the ways a pass lists a pool without measuring it, each
// of which leaves its metadata verdict Unknown.
var unmeasuredPool = map[string]func(*thinpoolusage.Pool){
	"unreadable": func(p *thinpoolusage.Pool) { p.Error = "the device does not respond" },
	"inactive":   func(p *thinpoolusage.Pool) { p.Active = false },
	"failed":     func(p *thinpoolusage.Pool) { p.Status = thinpoolusage.PoolStatus{Mode: thinpoolusage.ModeFail} },
}

// A pool the pass cannot measure keeps the CriticalNotExtendable its last
// measurement published, in its status and in the verdict gauge, so a pool
// critical that turns unreadable, inactive or failed keeps the alert on it.
// Any other verdict of a pool not measured is Unknown, with no gauge: the
// figures the status keeps are not judged again. A measured verdict replaces
// the kept one; a pool gone from the pass and the status has no series.
func TestMetadataVerdictCriticalKeptWhileThePoolCannotBeMeasured(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	for name, change := range unmeasuredPool {
		t.Run(name, func(t *testing.T) {
			e, _, pass, _ := extensionFixture(t)
			e.Metrics = monitoring.GetMetrics(t.Name())
			unknown := withPool(pass, key, change)
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, verdict(t, e, unknown, "pool").MetadataVerdict)

			// Occupied past the threshold with no room in the volume group to extend.
			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("9Ti"), VGFree: resource.MustParse("0")}}, bytes.Buffer{})
			critical := withPool(pass, key, func(p *thinpoolusage.Pool) { p.Status.MetadataUsedBytes = p.Status.MetadataTotalBytes * 9 / 10 })
			publishPass(t, e, critical)
			require.Equal(t, map[string]float64{"one/pool": 1}, verdictCriticalSeries(t, t.Name()))

			// Room returns; the pool cannot be measured, and nothing judges
			// its kept figures again.
			e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("9Ti"), VGFree: resource.MustParse("10Gi")}}, bytes.Buffer{})
			for range 2 {
				publishPass(t, e, unknown)
				require.Equal(t, map[string]float64{"one/pool": 1}, verdictCriticalSeries(t, t.Name()), "the kept verdict, not one judged on the figures")
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, mustGroup(t, e.Client).Status.ThinPools[0].MetadataVerdict, "the status keeps the verdict")
			}

			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict)
			publishPass(t, e, pass)
			require.Equal(t, map[string]float64{"one/pool": 0}, verdictCriticalSeries(t, t.Name()), "a measured verdict replaces the kept one")
			publishPass(t, e, unknown)
			require.Empty(t, verdictCriticalSeries(t, t.Name()), "a Normal is not kept without a measurement")
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, mustGroup(t, e.Client).Status.ThinPools[0].MetadataVerdict)

			// The pool is removed from spec.thinPools and from the node:
			// lvs no longer lists it, and the status drops it.
			group := mustGroup(t, e.Client)
			group.Spec.ThinPools = nil
			require.NoError(t, e.Client.Update(context.Background(), &group))
			e.Source.Cache.StoreLVs(nil, bytes.Buffer{})
			gone := pass
			gone.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{}
			publishPass(t, e, gone)
			require.Empty(t, mustGroup(t, e.Client).Status.ThinPools, "the status must drop the pool for the test to tell anything")
			require.Empty(t, verdictCriticalSeries(t, t.Name()), "a pool gone from the pass and the status has no verdict series")
		})
	}
}

// recordMetadataOccupancy writes into the status of the group the metadata of
// the pool as the agent published them before a restart: 128Mi, used bytes
// occupied, or no occupancy for nil, with the verdict given.
func recordMetadataOccupancy(t *testing.T, cl client.Client, used *resource.Quantity, verdict string) {
	t.Helper()
	group := mustGroup(t, cl)
	size := resource.MustParse("128Mi")
	group.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", ActualSize: resource.MustParse("1Ti"),
		MetadataSize: &size, MetadataUsedSize: used, MetadataVerdict: verdict}}
	require.NoError(t, cl.Status().Update(context.Background(), &group))
}

// fullMetadata is the metadata occupancy of the pool past the 80% threshold.
func fullMetadata() *resource.Quantity {
	return resource.NewQuantity((128<<20)*9/10, resource.BinarySI)
}

// After a restart the agent holds nothing of a pool it cannot measure. A
// CriticalNotExtendable its status keeps stays, in the status and in the
// verdict gauge, whatever room the Volume Group has now and whether or not the
// status keeps the occupancy: D8SdsNodeConfiguratorThinPoolMetadataCritical
// stays on a pool the restart found critical. A Normal it keeps is not: the
// pool is Unknown, with no gauge, whatever its figures.
func TestMetadataVerdictCriticalRecordedBeforeARestartIsKept(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	for name, change := range unmeasuredPool {
		for _, tc := range []struct {
			name, free, verdict string
			used                *resource.Quantity
			want                map[string]float64
		}{
			{"critical_no_room", "0", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, fullMetadata(), map[string]float64{"one/pool": 1}},
			{"critical_room", "10Gi", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, fullMetadata(), map[string]float64{"one/pool": 1}},
			{"critical_no_occupancy", "10Gi", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, nil, map[string]float64{"one/pool": 1}},
			{"normal_no_room", "0", v1alpha1.ThinPoolMetadataVerdictNormal, fullMetadata(), map[string]float64{}},
		} {
			t.Run(name+"_"+tc.name, func(t *testing.T) {
				e, _, pass, _ := extensionFixture(t)
				e.Metrics = monitoring.GetMetrics(t.Name())
				e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("9Ti"), VGFree: resource.MustParse(tc.free)}}, bytes.Buffer{})
				recordMetadataOccupancy(t, e.Client, tc.used, tc.verdict)
				unknown := withPool(pass, key, change)
				for range 2 {
					require.NoError(t, e.Publish(context.Background(), unknown))
					require.Equal(t, tc.want, verdictCriticalSeries(t, t.Name()))
				}
				want := v1alpha1.ThinPoolMetadataVerdictUnknown
				if tc.verdict == v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable {
					want = tc.verdict
				}
				require.Equal(t, want, verdict(t, e, unknown, "pool").MetadataVerdict, "the status keeps a CriticalNotExtendable alone")
			})
		}
	}
}

// A measurement replaces the verdict the status kept from before the restart,
// and a pool that cannot be measured afterwards keeps the measured verdict
// only when it is CriticalNotExtendable: a measured Normal turns Unknown, and
// the gauge does not go back to the verdict the measurement replaced.
func TestMetadataVerdictCriticalMeasurementReplacesTheRecordedOne(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	for name, change := range unmeasuredPool {
		t.Run(name, func(t *testing.T) {
			e, _, pass, _ := extensionFixture(t)
			e.Metrics = monitoring.GetMetrics(t.Name())
			ctx := context.Background()
			recordMetadataOccupancy(t, e.Client, fullMetadata(), v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable)
			unknown := withPool(pass, key, change)
			require.NoError(t, e.Publish(ctx, unknown))
			require.Equal(t, map[string]float64{"one/pool": 1}, verdictCriticalSeries(t, t.Name()))

			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict)
			publishPass(t, e, pass)
			require.Equal(t, map[string]float64{"one/pool": 0}, verdictCriticalSeries(t, t.Name()), "the measured verdict replaces the recorded one")
			for range 2 {
				publishPass(t, e, unknown)
				require.Empty(t, verdictCriticalSeries(t, t.Name()), "a measured Normal is not kept, and the recorded Critical does not come back")
			}
		})
	}
}

// emptyCacheRestart is the agent right after a restart whose lvs and vgs have
// not answered yet: its cache knows no pool and no Volume Group, the pass
// lists none, and the status of the group keeps the rows of the pools as an
// agent before the restart published them, with status.vgFree.
func emptyCacheRestart(t *testing.T, vgFree string, pools ...v1alpha1.LVMVolumeGroupThinPoolStatus) *MetadataExtender {
	t.Helper()
	publisher, cl, _, _ := newPublication(t)
	e := NewMetadataExtender(cl, publisher.Source, nil, "node", logger.NewNop(), monitoring.GetMetrics(t.Name()), noMeasurement, time.Minute)
	e.Source.Cache.StoreLVs(nil, bytes.Buffer{})
	e.Source.Cache.StoreVGs(nil, bytes.Buffer{})
	group := mustGroup(t, e.Client)
	group.Status.VGFree = resource.MustParse(vgFree)
	group.Status.ThinPools = pools
	require.NoError(t, e.Client.Status().Update(context.Background(), &group))
	_, err := e.Source.PoolStatus(group, thinpoolusage.Pass{}, "pool", logger.NewNop())
	require.ErrorContains(t, err, "not discovered", "the cache must not know the pool for the test to tell anything")
	return e
}

// recordedPool is the row of a pool of 1 TiB with a 512 KiB chunk and 128 MiB
// of metadata 90% occupied, with the verdict given, as the status keeps it.
func recordedPool(name, verdict string) v1alpha1.LVMVolumeGroupThinPoolStatus {
	size, chunk := resource.MustParse("128Mi"), resource.MustParse("512Ki")
	return v1alpha1.LVMVolumeGroupThinPoolStatus{Name: name, ActualSize: resource.MustParse("1Ti"), AllocationLimit: "150%",
		MetadataSize: &size, MetadataUsedSize: fullMetadata(), ChunkSize: &chunk, MetadataVerdict: verdict}
}

// With a cache that knows nothing of the pools, the verdict gauge of a pool is
// the verdict its row publishes, whatever its figures: a row without
// chunkSize or without metadataSize, whose budget cannot be computed and has
// no series, keeps its verdict series, and a row whose budget cannot be read
// does not keep the others of the group from theirs.
func TestMetadataVerdictCriticalIsThePublishedOneWithAnEmptyCache(t *testing.T) {
	critical, unknown := v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, v1alpha1.ThinPoolMetadataVerdictUnknown
	noChunk := recordedPool("pool", critical)
	noChunk.ChunkSize = nil
	noMetadataSize := recordedPool("pool", critical)
	noMetadataSize.MetadataSize = nil
	failedUnknown := recordedPool("pool", unknown)
	failedUnknown.MetadataExtensionFailedAt = &metav1.Time{Time: time.Now()}
	broken := recordedPool("broken", critical)
	broken.ChunkSize = nil
	for _, tc := range []struct {
		name    string
		vgFree  string
		pools   []v1alpha1.LVMVolumeGroupThinPoolStatus
		want    map[string]float64
		budgets int
	}{
		{"critical_with_room", "1Ti", []v1alpha1.LVMVolumeGroupThinPoolStatus{recordedPool("pool", critical)}, map[string]float64{"one/pool": 1}, 4},
		{"critical_without_chunk", "1Ti", []v1alpha1.LVMVolumeGroupThinPoolStatus{noChunk}, map[string]float64{"one/pool": 1}, 0},
		{"critical_without_metadata_size", "1Ti", []v1alpha1.LVMVolumeGroupThinPoolStatus{noMetadataSize}, map[string]float64{"one/pool": 1}, 0},
		{"unknown_without_room_failed", "0", []v1alpha1.LVMVolumeGroupThinPoolStatus{failedUnknown}, map[string]float64{}, 4},
		{"unreadable_neighbour", "0", []v1alpha1.LVMVolumeGroupThinPoolStatus{broken, recordedPool("pool", v1alpha1.ThinPoolMetadataVerdictNormal)}, map[string]float64{"one/pool": 0, "one/broken": 1}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := emptyCacheRestart(t, tc.vgFree, tc.pools...)
			for range 2 {
				require.NoError(t, e.Publish(context.Background(), thinpoolusage.Pass{Started: time.Now(), Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{}}))
				require.Equal(t, tc.want, verdictCriticalSeries(t, t.Name()))
				require.Len(t, metadataBudgetSeries(t, t.Name()), tc.budgets, "the budget series of the pools whose budget is computed")
			}
		})
	}
}

// A pool the pass lists but the cache does not know — the cache refreshed
// between the pass and the publication — has the verdict its row publishes;
// a neighbour the cache knows is judged as before.
func TestMetadataVerdictCriticalPoolMissingFromTheCache(t *testing.T) {
	e, _, pass, _ := extensionFixture(t)
	e.Metrics = monitoring.GetMetrics(t.Name())
	publishPass(t, e, pass)
	group := mustGroup(t, e.Client)
	missing := recordedPool("missing", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable)
	failed := recordedPool("failed", v1alpha1.ThinPoolMetadataVerdictUnknown)
	failed.MetadataExtensionFailedAt = &metav1.Time{Time: time.Now()}
	group.Status.ThinPools = append(group.Status.ThinPools, missing, failed)
	group.Status.VGFree = resource.MustParse("1Gi")
	require.NoError(t, e.Client.Status().Update(context.Background(), &group))
	listed := withPool(pass, thinpoolusage.PoolKey{VG: "one", Pool: "missing"}, func(p *thinpoolusage.Pool) { p.Error = "the device does not respond" })
	_, err := e.Source.PoolStatus(group, listed, "missing", logger.NewNop())
	require.ErrorContains(t, err, "not discovered", "the cache must not know the pool for the test to tell anything")
	require.NoError(t, e.Publish(context.Background(), listed))
	require.Equal(t, map[string]float64{"one/pool": 0, "one/missing": 1}, verdictCriticalSeries(t, t.Name()))
}

func mustGroup(t *testing.T, cl client.Client) v1alpha1.LVMVolumeGroup {
	t.Helper()
	var group v1alpha1.LVMVolumeGroup
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group"}, &group))
	return group
}

// WakeGroup enqueues the LVMVolumeGroup it names for the watch of the
// reconciler and never blocks its caller: with the buffer full the wakeup is
// dropped, and the ones already waiting stay.
func TestWakeGroupNamesTheGroupAndNeverBlocks(t *testing.T) {
	r := setupReconciler()
	r.WakeGroup("group")
	select {
	case wakeup := <-r.Wakeups():
		require.Equal(t, "group", wakeup.Object.Name)
	default:
		t.Fatal("no wakeup for the group")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i <= groupWakeupBuffer; i++ {
			r.WakeGroup("group")
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("WakeGroup blocked on a full buffer")
	}
	require.Len(t, r.Wakeups(), groupWakeupBuffer)
}

// exitError is the error ExtendThinPoolMetadata returns when lvextend runs and
// exits non-zero: an *exec.ExitError, wrapped as the command wraps it.
func exitError(t *testing.T) error {
	t.Helper()
	err := exec.Command("sh", "-c", "exit 5").Run()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	return fmt.Errorf("unable to extend thin pool metadata: %w, stderr: %s", err, "  Failed to extend")
}

// refusalPool is the pool of extensionFixture with its metadata 90% occupied:
// at least 80%, so the extender extends it, and the 10 GiB free in the Volume
// Group are room for the step, so by the figures it is extendable.
func refusalPool(pass thinpoolusage.Pass, key thinpoolusage.PoolKey) {
	pool := pass.Pools[key]
	pool.Status.MetadataUsedBytes = pool.Status.MetadataTotalBytes * 9 / 10
	pass.Pools[key] = pool
}

// publishPass publishes the pass as the agent does: the figures of the pools
// into the statuses of their groups, then the metadata budgets and verdicts.
func publishPass(t *testing.T, e *MetadataExtender, pass thinpoolusage.Pass) {
	t.Helper()
	figures := &FiguresPublisher{Client: e.Client, Source: e.Source, Node: e.Node, Log: logger.NewNop()}
	require.NoError(t, figures.Publish(context.Background(), pass))
	require.NoError(t, e.Publish(context.Background(), pass))
}

// failedAt is metadataExtensionFailedAt of the pool "pool" in the status of the
// group.
func failedAt(t *testing.T, e *MetadataExtender) *metav1.Time {
	t.Helper()
	for _, tp := range mustGroup(t, e.Client).Status.ThinPools {
		if tp.Name == "pool" {
			return tp.MetadataExtensionFailedAt
		}
	}
	t.Fatal(`the status of the group has no pool "pool"`)
	return nil
}

// recordFailure writes a failed extension of the pool "pool" into the status
// of the group, as an agent before a restart would have.
func recordFailure(t *testing.T, e *MetadataExtender, at metav1.Time) {
	t.Helper()
	group := mustGroup(t, e.Client)
	for i := range group.Status.ThinPools {
		if group.Status.ThinPools[i].Name == "pool" {
			group.Status.ThinPools[i].MetadataExtensionFailedAt = at.DeepCopy()
		}
	}
	require.NoError(t, e.Client.Status().Update(context.Background(), &group))
	require.NotNil(t, failedAt(t, e))
}

// attempt runs one extension of the pool whose command returns commandErr; the
// readback finds the metadata at metadata bytes. The status of the group has
// the figures of the pass measured for the attempt before it, as the figures
// publisher writes them before the extender queues an attempt.
func attempt(t *testing.T, e *MetadataExtender, commands *mock_utils.MockCommands, lvs []internal.LVData, key thinpoolusage.PoolKey, commandErr error, metadata string) {
	t.Helper()
	measured, err := e.MeasurePool(context.Background(), key)
	require.NoError(t, err)
	figures := &FiguresPublisher{Client: e.Client, Source: e.Source, Node: e.Node, Log: logger.NewNop()}
	require.NoError(t, figures.Publish(context.Background(), measured))
	read := append([]internal.LVData(nil), lvs...)
	for i := range read {
		if read[i].LVName == "["+key.Pool+"_tmeta]" {
			read[i].LVSize = resource.MustParse(metadata)
		}
	}
	read = append(read, internal.LVData{VGName: key.VG, VGUuid: e.Source.Cache.FindVG(key.VG).VGUUID, LVName: "[lvol0_pmspare]", LVSize: resource.MustParse(metadata)})
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), key.VG, key.Pool, uint64(256<<20)).Return("lvextend", commandErr)
	if !unfinishedPoolCommand(commandErr) {
		commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), key.VG).Return(read, "lvs", bytes.Buffer{}, nil)
	}
	e.extend(context.Background(), metadataRequest{group: mustGroup(t, e.Client), key: key, size: 256 << 20, pass: &passEnd{}})
}

func verdict(t *testing.T, e *MetadataExtender, pass thinpoolusage.Pass, pool string) v1alpha1.LVMVolumeGroupThinPoolStatus {
	t.Helper()
	status, err := e.Source.PoolStatus(mustGroup(t, e.Client), pass, pool, logger.NewNop())
	require.NoError(t, err)
	return status
}

// Metadata at least 80% occupied, with room in the Volume Group to extend
// them, are CriticalNotExtendable when an attempt of the extender to extend
// them was refused by the command, and only then. The refusal is kept in the
// status of the pool (metadataExtensionFailedAt) until an attempt brings the
// metadata to the target; an attempt whose outcome is unknown neither records
// a refusal nor retires one.
func TestMetadataVerdictCountsARefusedExtension(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}

	t.Run("no_attempt", func(t *testing.T) {
		e, _, pass, _ := extensionFixture(t)
		refusalPool(pass, key)
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "without a failure the verdict follows the figures")
	})

	t.Run("refused_then_extended", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		refusalPool(pass, key)
		attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
		first := failedAt(t, e)
		require.NotNil(t, first, "the refusal is kept in the status")
		status := verdict(t, e, pass, "pool")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, status.MetadataVerdict)
		require.Contains(t, status.Message, "a command extending the metadata failed and no extension has succeeded since")
		require.Contains(t, status.Message, "agent log")

		// Another refusal keeps the time of the first: the status says
		// since when the extension fails, and a pool that keeps failing
		// writes nothing more.
		recordFailure(t, e, metav1.NewTime(first.Add(-time.Hour)))
		earlier := failedAt(t, e)
		attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
		require.True(t, failedAt(t, e).Equal(earlier), "a refusal over a recorded one keeps its time")

		attempt(t, e, commands, lvs, key, nil, "256Mi")
		require.Nil(t, failedAt(t, e), "a successful extension clears the refusal")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict)
	})

	// A non-zero exit after which the metadata are at the target is a
	// successful attempt: it is no refusal, and it retires an earlier one.
	t.Run("exit_after_extended", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		refusalPool(pass, key)
		attempt(t, e, commands, lvs, key, exitError(t), "256Mi")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "no refusal")

		attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict)
		attempt(t, e, commands, lvs, key, exitError(t), "256Mi")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "the metadata at the target retire the refusal")
	})

	// An attempt whose outcome the agent has not seen tells nothing about
	// whether the metadata can be extended: the command did not run to an
	// exit, or exited zero with the metadata still below the target. Such an
	// attempt records no refusal, and a refusal seen before it stands.
	for name, outcome := range map[string]struct {
		err      error
		metadata string
	}{
		"deadline":      {err: context.DeadlineExceeded, metadata: "128Mi"},
		"still_running": {err: utils.ErrCommandStillRunning, metadata: "128Mi"},
		"cancelled":     {err: context.Canceled, metadata: "128Mi"},
		"not_started":   {err: errors.New("fork/exec /opt/deckhouse/sds/bin/nsenter.static: no such file or directory"), metadata: "128Mi"},
		"incomplete":    {err: nil, metadata: "128Mi"},
	} {
		t.Run(name, func(t *testing.T) {
			e, commands, pass, lvs := extensionFixture(t)
			refusalPool(pass, key)
			attempt(t, e, commands, lvs, key, outcome.err, outcome.metadata)
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "no refusal is recorded")

			attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict)
			attempt(t, e, commands, lvs, key, outcome.err, outcome.metadata)
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict, "the refusal stands")
		})
	}

	t.Run("below_threshold", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		refusalPool(pass, key)
		attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
		pool := pass.Pools[key]
		pool.Status.MetadataUsedBytes = pool.Status.MetadataTotalBytes*4/5 - 1
		pass.Pools[key] = pool
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "a refusal alone is not the verdict")
	})

	t.Run("no_longer_needed", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		refusalPool(pass, key)
		attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict)
		// A measured pass in which the pool still needs the extension
		// keeps the refusal.
		publishPass(t, e, pass)
		require.NotNil(t, failedAt(t, e), "a pass that needs the extension keeps the refusal")
		// A pass in which the pool needs no extension retires the refusal:
		// 256 MiB of metadata cover what the pool requires, and one byte is
		// below the threshold.
		pool := pass.Pools[key]
		pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 256<<20, 256<<20
		pool.Status.MetadataUsedBytes = 1
		pass.Pools[key] = pool
		e.mu.Lock()
		e.queue, e.pending = nil, map[thinpoolusage.PoolKey]bool{}
		e.mu.Unlock()
		// The figures of a scan that may have started before the refusal
		// tell nothing of the metadata after it: the status holds the time
		// of the refusal in whole seconds, so a scan started less than a
		// second after that time may still predate it. A pass on such a
		// scan — a pass woken by allocationLimit, a snapshot request or a
		// retry republishes the scan it has — keeps the refusal.
		mark := failedAt(t, e).Time
		for _, started := range []time.Time{mark.Add(-time.Second), mark, mark.Add(time.Second - time.Nanosecond)} {
			pass.Started = started
			publishPass(t, e, pass)
			require.NotNil(t, failedAt(t, e), "a pass on a scan started at %s, not a second after the refusal at %s, keeps it", started, mark)
		}
		pass.Started = mark.Add(time.Second)
		publishPass(t, e, pass)
		e.mu.Lock()
		require.Empty(t, e.queue, "the pool needs no extension")
		e.mu.Unlock()
		require.Nil(t, failedAt(t, e), "the pass that needs no extension clears the refusal in the status")
		pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
		pass.Pools[key] = pool
		refusalPool(pass, key)
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict)
	})

	// A pass that did not measure the occupancy of the pool — its
	// measurement failed or the pool is inactive — establishes neither that
	// the pool needs no extension nor that it does: the refusal stands, and
	// the next measured pass finds the metadata CriticalNotExtendable again.
	// The metadata cover what the allocations require, so only their
	// occupancy, which such a pass does not have, asks for the extension.
	for name, unmeasured := range map[string]func(*thinpoolusage.Pool){
		"unreadable": func(pool *thinpoolusage.Pool) { pool.Error = "known unreadable pool" },
		"inactive":   func(pool *thinpoolusage.Pool) { pool.Active = false },
	} {
		t.Run("unmeasured_pass_"+name, func(t *testing.T) {
			e, _, pass, lvs := extensionFixture(t)
			for i := range lvs {
				if lvs[i].LVName == "[pool_tmeta]" {
					lvs[i].LVSize = resource.MustParse("256Mi")
				}
			}
			e.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
			measured := pass.Pools[key]
			measured.Status.MetadataTotalBytes, measured.Status.MetadataLVBytes = 256<<20, 256<<20
			measured.Status.MetadataUsedBytes = (256 << 20) * 9 / 10
			pass.Pools[key] = measured
			publishPass(t, e, pass)
			recordFailure(t, e, metav1.Now())
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict)

			pool := measured
			unmeasured(&pool)
			pass.Pools[key] = pool
			status := verdict(t, e, pass, "pool")
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, status.MetadataVerdict, "the pass must leave the occupancy unknown for the test to tell anything")
			// The status computation counts no occupancy for a pass that
			// did not measure it, so the pool looks there as needing no
			// extension.
			status.MetadataUsedSize = nil
			budget, err := metadataBudget(mustGroup(t, e.Client), status)
			require.NoError(t, err)
			require.True(t, budget.Settled(), "without the occupancy the pool must look as needing nothing for the test to tell anything")
			publishPass(t, e, pass)
			require.NotNil(t, failedAt(t, e), "a pass without the occupancy keeps the refusal in the status")

			pass.Pools[key] = measured
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict, "the refusal stands")
		})
	}

	t.Run("recreated_volume_group", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		refusalPool(pass, key)
		attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict)
		// The Volume Group is recreated under the same name, with a pool of
		// the same name in it.
		recreated := append([]internal.LVData(nil), lvs...)
		for i := range recreated {
			if recreated[i].VGUuid != "" {
				recreated[i].VGUuid = "2"
			}
		}
		e.Source.Cache.StoreLVs(recreated, bytes.Buffer{})
		e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "2", VGFree: resource.MustParse("10Gi")}}, bytes.Buffer{})
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "a pool of another Volume Group of the same name does not inherit the refusal")
		// A figures publisher that computes the pools before the discoverer
		// has brought the new UUID into the status still finds the old one
		// there, and drops the refusal; a status naming the new UUID then has
		// none to keep. When the discoverer comes first, its write of the new
		// UUID drops the refusal and the verdict of every row
		// (TestRecreatedGroupDiscovererThenPublisher).
		publishPass(t, e, pass)
		require.Nil(t, failedAt(t, e), "the refusal is cleared from the status of a recreated Volume Group")
		group := mustGroup(t, e.Client)
		group.Status.VGUuid = "2"
		require.NoError(t, e.Client.Status().Update(context.Background(), &group))
		publishPass(t, e, pass)
		require.Nil(t, failedAt(t, e))
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict)
	})

	// The command ran in the Volume Group the cache holds; the status still
	// names the one the name had before it was recreated. The refusal is the
	// new group's and does not go into a status about to have its pools
	// recomputed for the new group, from which the old one's figures go.
	t.Run("status_names_another_volume_group", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		refusalPool(pass, key)
		require.Equal(t, "1", mustGroup(t, e.Client).Status.VGUuid, "the status must name the old Volume Group for the test to tell anything")
		recreated := append([]internal.LVData(nil), lvs...)
		for i := range recreated {
			if recreated[i].VGUuid != "" {
				recreated[i].VGUuid = "2"
			}
		}
		e.Source.Cache.StoreLVs(recreated, bytes.Buffer{})
		e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "2", VGFree: resource.MustParse("10Gi")}}, bytes.Buffer{})
		attempt(t, e, commands, recreated, key, exitError(t), "128Mi")
		require.Equal(t, "1", mustGroup(t, e.Client).Status.VGUuid)
		require.Nil(t, failedAt(t, e), "the refusal in the new Volume Group went into the status of the old one")
	})

	t.Run("other_pool", func(t *testing.T) {
		e, commands, pass, lvs := extensionFixture(t)
		second := lvs[0]
		second.LVName = "second"
		second.MetadataLv = "[second_tmeta]"
		lvs = append(lvs, second, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[second_tmeta]", LVSize: resource.MustParse("128Mi")})
		e.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
		secondKey := thinpoolusage.PoolKey{VG: "one", Pool: "second"}
		pool := pass.Pools[key]
		pool.LV = second
		pass.Pools[secondKey] = pool
		refusalPool(pass, key)
		refusalPool(pass, secondKey)
		attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict)
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "second").MetadataVerdict, "a refusal is the pool's own")
	})
}

// runMetadataWorker runs the worker of the extender until it has taken every
// queued step.
func runMetadataWorker(t *testing.T, e *MetadataExtender) {
	t.Helper()
	stop := startMetadataWorker(t, e)
	require.Eventually(t, func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return len(e.queue) == 0 && len(e.pending) == 0
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, stop())
}

// startMetadataWorker starts the worker of the extender and returns its stop,
// which ends the worker and returns what Start returned. The stop runs again
// when the test ends, so a check that fails while the worker runs does not
// leave it running into the next test. The goroutine of the worker closes
// done on every exit: a call the mock does not expect makes gomock call
// Fatalf in that goroutine, which ends it through runtime.Goexit before Start
// returns, and the stop then reports that instead of waiting for a result
// that never comes.
func startMetadataWorker(t *testing.T, e *MetadataExtender) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- e.Start(ctx)
	}()
	stop = sync.OnceValue(func() error {
		cancel()
		if err, returned := <-done; returned {
			return err
		}
		return errors.New("the metadata worker ended without returning from Start")
	})
	t.Cleanup(func() { _ = stop() })
	return stop
}

// The reconcile woken after a metadata step of one pool gives what is left of
// the free space to the pool that waited for it: the wakeup comes with the
// first pass that measured the pool after the step, so the reconcile no longer
// holds room for a step already taken. A step the command refused wakes
// nothing, as there is no room to give back.
func TestMetadataStepWakesTheGroupOnAPassThatSeesIt(t *testing.T) {
	for _, outcome := range []string{"success", "refused"} {
		t.Run(outcome, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{
				{Name: "growing", Size: "40%", AllocationLimit: "150%"},
				// At its target already, with metadata below what its
				// allocation limit needs: only the extender grows it.
				{Name: "short", Size: "1Ti", AllocationLimit: "150%"},
			}
			pools := map[string][2]uint64{"growing": {queueTi - 4*queueGi, 2 * queueGi}, "short": {queueTi, 16 * queueMi}}
			free := 5 * queueGi
			f := newQueueFixture(t, specs, pools, 2*queueGi, free, "short")
			// short is past 50% occupied: the extender wants its step.
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"growing": queueMetadataRoom, "short": queueShortOccupied})
			if outcome == "refused" {
				f.refused, f.refusal = "short", &exec.ExitError{}
			}
			held := f.r.metadataExtensionReserve(f.group, "growing", free)
			require.Positive(t, held, "pool short must hold room for its step for the test to tell anything")

			e := NewMetadataExtender(f.r.cl, f.r.poolStatusSource, f.commands, f.r.cfg.NodeName, logger.NewNop(), nil, noMeasurement, time.Minute)
			e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) {
				return f.r.poolStatusSource.Figures.Latest(), nil
			}
			before := f.r.poolStatusSource.Figures.Latest()
			type wakeup struct {
				held, free uint64
				grown      int64
				// stale tells that the figures before the step, with
				// the free space left after it, hold room for another
				// step: without it a reconcile on those figures would
				// give pool growing the same.
				stale bool
			}
			var wakeups []wakeup
			e.Wake = func(name string) {
				require.Equal(t, f.group.Name, name)
				_, stale := f.r.pendingMetadataStep(*f.group, before, thinpoolusage.PoolKey{VG: "vg", Pool: "short"})
				woken := wakeup{held: f.r.metadataExtensionReserve(f.group, "growing", f.free), free: f.free, stale: stale}
				f.reconcile()
				woken.grown = f.grown["growing"]
				wakeups = append(wakeups, woken)
			}
			ctx := context.Background()
			require.NoError(t, e.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
			runMetadataWorker(t, e)
			require.Equal(t, 1, f.metadata["short"], "the extender takes the step of pool short")

			// The next pass: the sampler stores it before it hands it to the
			// publishers.
			status := map[string]string{"growing": queueMetadataRoom}
			if outcome == "success" {
				status["short"] = queueMetadataRoom
			}
			measureMetadataPoolsWith(t, f.r, "", status)
			require.NoError(t, e.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
			if outcome == "refused" {
				require.Empty(t, wakeups, "a refused step wakes nothing")
				return
			}
			require.Len(t, wakeups, 1, "the first pass after the step wakes the group")
			require.True(t, wakeups[0].stale, "the free space after the step must hold room for another one for the test to tell anything")
			require.Zero(t, wakeups[0].held, "the woken reconcile holds no room for a step already taken")
			expected := min(int64(queueTi), int64(queueTi-4*queueGi)+int64(wakeups[0].free))
			expected -= expected % int64(4*queueMi)
			require.Equal(t, expected, wakeups[0].grown, "pool growing takes all the free space left once the step is taken")

			measureMetadataPoolsWith(t, f.r, "", status)
			require.NoError(t, e.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
			require.Len(t, wakeups, 1, "one step wakes the group once")
		})
	}
}

// The agent gives a pool it knows only from the status of its LVMVolumeGroup
// — after a restart, before lvs answers — the verdict published in its row, as
// the controller does: 1 for CriticalNotExtendable, 0 for Normal, no series for
// Unknown or an empty field, whatever the figures of the row tell. The figures
// of each case tell the opposite of what the row publishes, or a verdict for a
// row that publishes none.
func TestMetadataVerdictCriticalOnTheStatusAloneMatchesTheController(t *testing.T) {
	failed := &metav1.Time{Time: time.Now()}
	for _, tc := range []struct {
		name, verdict, vgFree string
		used                  string
		failed                bool
		want                  map[string]float64
	}{
		{"critical_with_room_barely_used", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, "1Ti", "1Mi", false, map[string]float64{"one/pool": 1}},
		{"normal_full_without_room_failed", v1alpha1.ThinPoolMetadataVerdictNormal, "0", "128Mi", true, map[string]float64{"one/pool": 0}},
		{"unknown_full_without_room_failed", v1alpha1.ThinPoolMetadataVerdictUnknown, "0", "128Mi", true, map[string]float64{}},
		{"empty_full_without_room_failed", "", "0", "128Mi", true, map[string]float64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := statusOnlyPool(tc.verdict, tc.used)
			if tc.failed {
				row.MetadataExtensionFailedAt = failed
			}
			e := emptyCacheRestart(t, tc.vgFree, row)
			require.NoError(t, e.Publish(context.Background(), thinpoolusage.Pass{Started: time.Now(), Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{}}))
			require.Equal(t, tc.want, verdictCriticalSeries(t, t.Name()))
		})
	}
}

// statusOnlyPool is the row of the pool "pool" of 1 TiB with a 512 KiB chunk
// and a limit of 150%, whose 128 MiB of metadata keep used, with the verdict
// verdict.
func statusOnlyPool(verdict, used string) v1alpha1.LVMVolumeGroupThinPoolStatus {
	chunk, metadata, occupied := resource.MustParse("512Ki"), resource.MustParse("128Mi"), resource.MustParse(used)
	return v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "pool", ActualSize: resource.MustParse("1Ti"), AllocationLimit: "150%",
		ChunkSize: &chunk, MetadataSize: &metadata, MetadataUsedSize: &occupied, MetadataVerdict: verdict}
}

// The metadata step of a growth extends the metadata to what the target of
// the data needs, more than the pool needs at its present size. When it
// falls short, its message stays while the growth still wants that target:
// the MetadataExtender, which finds that the pool needs no extension at its
// present size, does not retire it, so it does not vanish between two rounds
// of the growth only to be written again. The reconcile that no longer wants
// the target — the pool is at its target, its target or allocation limit no
// longer asks for that metadata, or the pool left the spec — retires it.
func TestGrowthMetadataMessageStaysWhileTheGrowthWantsIt(t *testing.T) {
	const current, target = 512 * queueGi, 1024 * queueGi
	ratio, err := thinpool.AllocationRatio("150%")
	require.NoError(t, err)
	now := thinpool.ClampMetadata(thinpool.RequiredMetadata(current, 64<<10, ratio))
	wanted := thinpool.ClampMetadata(thinpool.RequiredMetadata(target, 64<<10, ratio))
	metadata := uint64(1536) * queueMi
	require.LessOrEqual(t, now, metadata, "the pool must need no extension at its present size for the test to tell anything")
	require.Greater(t, wanted, metadata, "the growth must need a metadata step for the test to tell anything")
	// The measured metadata agree with what LVM reports, one block used.
	line := fmt.Sprintf("5 1/%d 0/%d - rw discard_passdown queue_if_no_space - 1", metadata/4096, current/(64<<10))

	for _, retire := range []string{"none", "at_target", "target_lowered", "limit_lowered", "dropped_from_spec"} {
		t.Run(retire, func(t *testing.T) {
			spec := v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: "40%", AllocationLimit: "150%"}
			f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{spec}, map[string][2]uint64{"a": {current, metadata}}, metadata, 1100*queueGi, "a")
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": line})
			// Every command on pool a exits 0 and changes nothing.
			f.refused, f.refusal = "a", nil
			ctx := context.Background()
			_, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
			require.NoError(t, err)
			require.Equal(t, 1, f.metadata["a"])
			require.Contains(t, f.poolMessage("a"), "after extension to")

			// A pass newer than the message, in which the pool needs no
			// extension at its present size.
			measureMetadataPoolsWith(t, f.r, "", map[string]string{"a": line})
			e := NewMetadataExtender(f.r.cl, f.r.poolStatusSource, f.commands, f.r.cfg.NodeName, logger.NewNop(), nil, noMeasurement, time.Minute)
			require.NoError(t, e.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
			e.mu.Lock()
			require.Empty(t, e.queue, "the pool needs no extension at its present size")
			e.mu.Unlock()
			require.Contains(t, f.poolMessage("a"), "after extension to", "the growth still wants the target")

			switch retire {
			case "none":
				return
			case "at_target":
				// The data reached the target some other way.
				f.lvs[f.index("a")].LVSize = *byteQuantity(target)
				f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
			case "target_lowered":
				// The present size is now the whole target.
				f.group.Spec.ThinPools[0].Size = "20%"
				require.NoError(t, f.r.cl.Update(ctx, f.group))
			case "limit_lowered":
				// The target stays, and at 100% the metadata the pool has
				// cover it: the growth takes no metadata step.
				f.group.Spec.ThinPools[0].AllocationLimit = "100%"
				lowered, err := thinpool.AllocationRatio("100%")
				require.NoError(t, err)
				require.LessOrEqual(t, thinpool.ClampMetadata(thinpool.RequiredMetadata(target, 64<<10, lowered)), metadata)
				require.NoError(t, f.r.cl.Update(ctx, f.group))
			case "dropped_from_spec":
				f.group.Spec.ThinPools = nil
				require.NoError(t, f.r.cl.Update(ctx, f.group))
			}
			_, err = f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
			require.NoError(t, err)
			require.NotContains(t, f.poolMessage("a"), "after extension to", "the growth no longer wants the target")
		})
	}
}

func TestMetadataIssueRecoveryFromBothWriters(t *testing.T) {
	for _, writer := range []string{"worker", "percentage"} {
		for _, outcome := range []string{"small_spare", "readback_error", "command_error", "command_error_after_growth"} {
			for _, observation := range []string{"recovered", "recovered_kernel_addresses_less", "independent_diagnostics", "missing_pool", "missing_metadata", "missing_spare", "small_metadata", "small_spare", "stale_pass", "unknown_pass_time", "unreadable", "inactive", "unmeasured", "missing_measurement", "measurement_disagrees", "missing_vg", "duplicate_vg"} {
				t.Run(writer+"/"+outcome+"/"+observation, func(t *testing.T) {
					ctx := context.Background()
					e, commands, pass, lvs := extensionFixture(t)
					key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
					var group v1alpha1.LVMVolumeGroup
					require.NoError(t, e.Client.Get(ctx, client.ObjectKey{Name: "group"}, &group))
					group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "60%", AllocationLimit: "150%"}}
					require.NoError(t, e.Client.Update(ctx, &group))
					group.Status.VGSize = resource.MustParse("2Ti")
					require.NoError(t, e.Client.Status().Update(ctx, &group))
					vg := internal.VGData{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("2Ti"), VGExtentSize: resource.MustParse("4Mi")}
					lvs = append(lvs[:2], internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("128Mi")})
					store := func() {
						t.Helper()
						vg.VGFree = vg.VGSize.DeepCopy()
						for _, lv := range lvs {
							vg.VGFree.Sub(lv.LVSize)
						}
						sum := vg.VGFree.DeepCopy()
						for _, lv := range lvs {
							sum.Add(lv.LVSize)
						}
						require.Zero(t, sum.Cmp(vg.VGSize), "pool+tmeta+one shared spare+free balance")
						e.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
						e.Source.Cache.StoreVGLogicalVolumes("one", lvs)
					}
					store()
					var commandErr, readErr error
					if outcome == "command_error" {
						commandErr = errors.New("completed metadata refusal")
					} else {
						lvs[1].LVSize = resource.MustParse("256Mi")
					}
					if outcome == "command_error_after_growth" {
						commandErr = errors.New("completed metadata error after growth")
						lvs[2].LVSize = resource.MustParse("256Mi")
					}
					if outcome == "readback_error" {
						readErr = errors.New("temporary metadata readback failure")
					}
					gomock.InOrder(
						commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("metadata", commandErr),
						commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "readback", bytes.Buffer{}, readErr),
					)
					if writer == "worker" {
						e.extend(ctx, metadataRequest{group: group, key: key, size: 256 << 20, pass: &passEnd{}})
					} else {
						r := setupReconciler()
						r.cl, r.sdsCache, r.poolStatusSource, r.commands, r.cfg.NodeName = e.Client, e.Source.Cache, e.Source, commands, e.Node
						enableReadableMetadata(t, r)
						err := extendThinPoolFromCache(ctx, r, &group, group.Spec.ThinPools[0], lvs[0], lvs[0].LVSize)
						if commandErr != nil || readErr != nil {
							require.Error(t, err)
						} else {
							// The step exited 0 and left the spare short:
							// the data keep their size until a later round.
							var deferral *thinPoolGrowthDeferred
							require.ErrorAs(t, err, &deferral)
						}
					}
					initial := e.Source.options(pass, e.Log).Shortages[key]
					require.NotEmpty(t, initial, "the actual writer must store its diagnostic")
					if commandErr != nil {
						require.Contains(t, initial, commandErr.Error())
					}
					// A later scanner sees the repaired tmeta and shared spare. The
					// spare may have grown for another pool in the same VG.
					lvs[1].LVSize, lvs[2].LVSize = resource.MustParse("256Mi"), resource.MustParse("256Mi")
					store()
					oldStarted := pass.Started
					pass.Started = time.Now()
					pool := pass.Pools[key]
					pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 256<<20, 256<<20
					switch observation {
					case "missing_pool":
						lvs = lvs[1:]
					case "missing_metadata":
						lvs = []internal.LVData{lvs[0], lvs[2]}
					case "missing_spare":
						lvs = lvs[:2]
					case "small_metadata":
						lvs[1].LVSize = resource.MustParse("128Mi")
						pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
					case "small_spare":
						lvs[2].LVSize = resource.MustParse("128Mi")
					case "stale_pass":
						pass.Started = oldStarted
					case "unknown_pass_time":
						pass.Started = time.Time{}
					case "unreadable":
						pool.Error = "measurement unavailable"
					case "inactive":
						pool.Active = false
					case "unmeasured":
						pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 0, 0
					case "measurement_disagrees":
						pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
					case "recovered_kernel_addresses_less":
						// The kernel addresses whole metadata blocks of the
						// volume up to its limit, LVM sizes the volume in
						// extents: the recovery is judged on the size LVM
						// reports, which the readback checked.
						pool.Status.MetadataTotalBytes = 256<<20 - 4<<10
					}
					pass.Pools[key] = pool
					if observation == "missing_measurement" {
						delete(pass.Pools, key)
					}
					store()
					if observation == "missing_vg" {
						e.Source.Cache.StoreVGs(nil, bytes.Buffer{})
					}
					if observation == "duplicate_vg" {
						other := vg
						other.VGUUID = "different"
						e.Source.Cache.StoreVGs([]internal.VGData{vg, other}, bytes.Buffer{})
					}
					if observation == "independent_diagnostics" {
						setCachedDataShortage(e.Source, &group, group.Spec.ThinPools[0], "independent data reason")
						e.Source.setIssues(map[string]map[string]string{"one1": {"pool": "independent scan reason"}}, []internal.VGData{vg})
					}
					publisher := FiguresPublisher{Client: e.Client, Source: e.Source, Node: e.Node, Log: e.Log}
					for range 2 {
						require.NoError(t, publisher.Publish(ctx, pass))
						require.NoError(t, e.Publish(ctx, pass), "a pool the cache does not know is judged on the status, not a failed pass")
					}
					got := e.Source.options(pass, e.Log).Shortages[key]
					if observation != "recovered" && observation != "recovered_kernel_addresses_less" && observation != "independent_diagnostics" {
						require.Equal(t, initial, got, "unresolved or unproven recovery must retain the diagnostic")
						return
					}
					require.Empty(t, got, "successful later physical recovery retires the stored metadata diagnostic")
					require.Empty(t, e.queue, "adequate metadata with low occupancy needs no further command")
					require.NoError(t, e.Client.Get(ctx, client.ObjectKey{Name: "group"}, &group))
					require.Len(t, group.Status.ThinPools, 1)
					status := group.Status.ThinPools[0]
					require.NotContains(t, status.Message, initial)
					if observation == "independent_diagnostics" {
						require.Contains(t, status.Message, "independent data reason")
						require.Contains(t, status.Message, "independent scan reason")
						require.False(t, status.Ready)
					} else {
						require.True(t, status.Ready)
					}
				})
			}
		}
	}
}

func TestMetadataIssueRetiresWhenAnotherPoolRepairsSharedSpare(t *testing.T) {
	ctx := context.Background()
	e, commands, pass, lvs := extensionFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	secondKey := thinpoolusage.PoolKey{VG: "one", Pool: "second"}
	var group v1alpha1.LVMVolumeGroup
	require.NoError(t, e.Client.Get(ctx, client.ObjectKey{Name: "group"}, &group))
	// Both pools are in spec.thinPools, as a pool the extender steps has to be.
	group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "second", Size: "256Gi", AllocationLimit: "150%"})
	require.NoError(t, e.Client.Update(ctx, &group))
	second := lvs[0]
	second.LVName, second.MetadataLv, second.LVSize = "second", "[second_tmeta]", resource.MustParse("256Gi")
	lvs = append(lvs[:2], second, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[second_tmeta]", LVSize: resource.MustParse("128Mi")}, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("128Mi")})
	vg := internal.VGData{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("2Ti"), VGExtentSize: resource.MustParse("4Mi")}
	store := func() {
		vg.VGFree = vg.VGSize.DeepCopy()
		for _, lv := range lvs {
			vg.VGFree.Sub(lv.LVSize)
		}
		sum := vg.VGFree.DeepCopy()
		for _, lv := range lvs {
			sum.Add(lv.LVSize)
		}
		require.Zero(t, sum.Cmp(vg.VGSize), "both physical pools, both tmeta, one shared spare and free balance")
		e.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
		e.Source.Cache.StoreVGLogicalVolumes("one", lvs)
	}
	store()
	pool := pass.Pools[key]
	pool.LV = second
	pool.Status.MetadataUsedBytes = 120 << 20
	pass.Pools[secondKey] = pool
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("first", nil)
	lvs[1].LVSize = resource.MustParse("256Mi")
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "first readback", bytes.Buffer{}, nil)
	e.extend(ctx, metadataRequest{group: group, key: key, size: 256 << 20, pass: &passEnd{}})
	require.Contains(t, e.Source.options(pass, e.Log).Shortages[key], "spare")
	store()
	// The second real metadata command grows the same shared spare.
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "second", uint64(256<<20)).Return("second", nil)
	lvs[3].LVSize, lvs[4].LVSize = resource.MustParse("256Mi"), resource.MustParse("256Mi")
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "second readback", bytes.Buffer{}, nil)
	e.extend(ctx, metadataRequest{group: group, key: secondKey, size: 256 << 20, pass: &passEnd{}})
	store()
	pass.Started = time.Now()
	for _, k := range []thinpoolusage.PoolKey{key, secondKey} {
		pool := pass.Pools[k]
		pool.Status.MetadataTotalBytes, pool.Status.MetadataUsedBytes, pool.Status.MetadataLVBytes = 256<<20, 1, 256<<20
		pass.Pools[k] = pool
	}
	publisher := FiguresPublisher{Client: e.Client, Source: e.Source, Node: e.Node, Log: e.Log}
	for range 2 {
		require.NoError(t, publisher.Publish(ctx, pass))
		require.NoError(t, e.Publish(ctx, pass))
	}
	require.Empty(t, e.queue)
	require.NoError(t, e.Client.Get(ctx, client.ObjectKey{Name: "group"}, &group))
	require.Len(t, group.Status.ThinPools, 2)
	for _, status := range group.Status.ThinPools {
		require.NotContains(t, status.Message, "metadata spare is")
		require.True(t, status.Ready)
	}
}

// The message an extension leaves on a pool whose metadata it did not bring to
// the target is the pool's while that target is still wanted. A pass that
// measures the pool and finds it needs no extension, say after allocationLimit
// was lowered, retires it, as it retires a refusal; a pass without a
// measurement establishes nothing and keeps it. Nor does it pass to a pool of
// another Volume Group of the same name.
func TestStaleMetadataIssueRetires(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	for _, form := range []string{"no_longer_needed", "unmeasured_pass", "recreated_volume_group"} {
		t.Run(form, func(t *testing.T) {
			ctx := context.Background()
			e, commands, pass, lvs := extensionFixture(t)
			refusalPool(pass, key)
			attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
			require.Contains(t, verdict(t, e, pass, "pool").Message, "after extension to", "the attempt leaves its message on the pool")

			// The pool no longer needs its metadata extended, though they
			// are below the target of the attempt: the limit is lowered to
			// 100%, which needs 192 MiB, the metadata have grown to 200 MiB
			// by other means and are barely occupied.
			group := mustGroup(t, e.Client)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", AllocationLimit: "100%"}}
			require.NoError(t, e.Client.Update(ctx, &group))
			grown := append([]internal.LVData(nil), lvs...)
			for i := range grown {
				if grown[i].LVName == "[pool_tmeta]" {
					grown[i].LVSize = resource.MustParse("200Mi")
				}
			}
			grown = append(grown, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("200Mi")})
			e.Source.Cache.StoreVGLogicalVolumes("one", grown)
			pool := pass.Pools[key]
			pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 200<<20, 200<<20
			pool.Status.MetadataUsedBytes = 1
			pass.Pools[key] = pool
			pass.Started = time.Now()
			status := verdict(t, e, pass, "pool")
			budget, err := metadataBudget(group, status)
			require.NoError(t, err)
			require.True(t, budget.Settled(), "the metadata of the pool must need nothing for the test to tell anything")

			switch form {
			case "no_longer_needed":
				require.NoError(t, e.Publish(ctx, pass))
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict)
				require.NotContains(t, verdict(t, e, pass, "pool").Message, "after extension to", "a pass that needs no extension retires the message")
			case "unmeasured_pass":
				unreadable := pass.Pools[key]
				unreadable.Error = "measurement unavailable"
				pass.Pools[key] = unreadable
				require.NoError(t, e.Publish(ctx, pass))
				require.Contains(t, e.Source.options(pass, e.Log).Shortages[key], "after extension to", "a pass without a measurement keeps the message")
			case "recreated_volume_group":
				recreated := append([]internal.LVData(nil), grown...)
				for i := range recreated {
					if recreated[i].VGUuid != "" {
						recreated[i].VGUuid = "2"
					}
				}
				e.Source.Cache.StoreLVs(recreated, bytes.Buffer{})
				e.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "2", VGFree: resource.MustParse("10Gi")}}, bytes.Buffer{})
				group.Spec.ThinPools = nil
				require.NoError(t, e.Client.Update(ctx, &group))
				refusalPool(pass, key)
				require.NotContains(t, verdict(t, e, pass, "pool").Message, "after extension to", "a pool of another Volume Group of the same name does not inherit the message")
			}
		})
	}
}

// TestGrowingPoolTakesItsOwnMetadataStepFirst covers a thin pool whose own
// metadata need a step when its Volume Group grows, through the reconcile that
// grows the group: pvresize takes the physical volume from 1 GiB to 2 GiB, and
// the pools are judged in the same pass. The cache still holds the group as
// the scanner last saw it — a pool on the whole group, its metadata and the
// spare filling all of it, nothing free — and the status of the resource still names the old
// size; LVM already reports the group grown by 1 GiB.
//
// The metadata of the pool are 4 MiB: what its allocation limit asks for even
// at the new size of the group, so only their occupancy calls for the step. A
// pool takes the step the MetadataExtender would take — twice the metadata —
// before its data take the new room, whether its size is a percentage or an
// absolute one; on the whole group the data then take all that is left.
// Judged by the cached group, the pool saw no room for a step, and the data of
// a pool on the whole group took every extent the group gained, leaving the
// metadata full with nothing to extend them from. A pool of a percentage below
// the whole group grows to that share of the new size, not of the old one. A
// pool whose metadata need no step grows its data alone.
func TestGrowingPoolTakesItsOwnMetadataStepFirst(t *testing.T) {
	const (
		mib      = uint64(1) << 20
		metadata = 4 * mib
	)
	for _, tc := range []struct {
		name, size, pool, status string
		wantStep                 bool
	}{
		// Out of metadata space: every metadata block used, the pool read-only.
		{"whole_group_exhausted", "100%", "1012Mi", "1 1024/1024 925/16192 - ro discard_passdown queue_if_no_space - 512", true},
		// At least 80% occupied, past the threshold of the step of the
		// MetadataExtender, 50%.
		{"whole_group_occupied", "100%", "1012Mi", "1 870/1024 925/16192 - rw discard_passdown queue_if_no_space - 512", true},
		{"percentage_occupied", "90%", "916Mi", "1 870/1024 925/16192 - rw discard_passdown queue_if_no_space - 512", true},
		{"whole_group_room", "100%", "1012Mi", "1 100/1024 925/16192 - rw discard_passdown queue_if_no_space - 512", false},
		{"absolute_occupied", "1000Mi", "900Mi", "1 1024/1024 925/16192 - ro discard_passdown queue_if_no_space - 512", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			r := setupReconciler()
			commands := commandsWithPoolTagging(t)
			expectManagedVG(commands)
			r.commands = commands
			grown := resource.MustParse("2044Mi")
			group := &v1alpha1.LVMVolumeGroup{
				ObjectMeta: metav1.ObjectMeta{Name: "group"},
				Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: tc.size, AllocationLimit: "150%"}}},
				Status: v1alpha1.LVMVolumeGroupStatus{
					VGUuid: "uuid", VGSize: resource.MustParse("1020Mi"), ExtentSize: resource.MustParse("4Mi"),
					Nodes:      []v1alpha1.LVMVolumeGroupNode{{Name: r.cfg.NodeName, Devices: []v1alpha1.LVMVolumeGroupDevice{{BlockDevice: "disk", Path: "/dev/disk", DevSize: resource.MustParse("2Gi"), PVSize: resource.MustParse("1Gi")}}}},
					Conditions: []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied, Message: "configuration has been applied", LastTransitionTime: metav1.Now()}},
				},
			}
			require.NoError(t, r.cl.Create(ctx, group))
			actual := internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse(tc.pool), ChunkSize: resource.MustParse("64Ki"), MetadataLv: "[pool_tmeta]"}
			meta := internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: *byteQuantity(metadata)}
			spare := internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: *byteQuantity(metadata)}
			// The cached group as the scanner last saw it: what the pool, its
			// metadata and the spare do not hold of the old 1020 MiB is free.
			cachedFree := uint64(group.Status.VGSize.Value()-actual.LVSize.Value()) - 2*metadata
			cached := internal.VGData{VGName: "vg", VGUUID: "uuid", VGSize: group.Status.VGSize, VGFree: *byteQuantity(cachedFree)}
			r.sdsCache.StoreVGs([]internal.VGData{cached}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", []internal.LVData{actual, meta, spare})
			// The data of the line count the chunks of the pool, as LVM
			// reports them of its size: 925 chunks used.
			status := strings.Replace(tc.status, "925/16192", fmt.Sprintf("925/%d", actual.LVSize.Value()/actual.ChunkSize.Value()), 1)
			measureMetadataPoolsWith(t, r, "", map[string]string{"pool": status})

			// What LVM reports: nothing before pvresize, the grown group after.
			resized := false
			free := cachedFree + 1024*mib
			commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
				if !resized {
					t.Error("the group is read before pvresize")
				}
				return []internal.VGData{{VGName: "vg", VGUUID: "uuid", VGSize: grown, VGFree: *byteQuantity(free)}}, "vgs", bytes.Buffer{}, nil
			})

			target, _, err := boundedPoolTarget(group.Spec.ThinPools[0], grown, actual, group.Status.ExtentSize)
			require.NoError(t, err)
			ratio, err := thinpool.AllocationRatio("150%")
			require.NoError(t, err)
			require.LessOrEqual(t, thinpool.ClampMetadata(thinpool.RequiredMetadata(uint64(target.Value()), 64<<10, ratio)), metadata,
				"the allocation limit alone asks for no metadata step at the new size; only occupancy can")

			calls := []any{commands.EXPECT().ResizePV(gomock.Any(), gomock.Any(), "/dev/disk").DoAndReturn(func(context.Context, string, string) (string, error) {
				resized = true
				return "pvresize", nil
			})}
			calls = append(calls, commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return([]internal.LVData{actual, meta, spare}, "lvs", bytes.Buffer{}, nil))
			step := 2 * metadata
			if tc.wantStep {
				grownMeta, grownSpare := meta, spare
				grownMeta.LVSize, grownSpare.LVSize = *byteQuantity(step), *byteQuantity(step)
				calls = append(calls,
					commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", step).DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
						free -= 2 * (step - metadata)
						return "metadata", nil
					}),
					commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return([]internal.LVData{actual, grownMeta, grownSpare}, "lvs", bytes.Buffer{}, nil))
				meta, spare = grownMeta, grownSpare
			}
			after := actual
			after.LVSize = target
			calls = append(calls,
				commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", target.Value(), tc.size == "100%").Return("data", nil),
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return([]internal.LVData{after, meta, spare}, "lvs", bytes.Buffer{}, nil))
			gomock.InOrder(calls...)

			_, err = r.reconcileLVGUpdateFunc(ctx, group, nil)
			require.NoError(t, err)
			require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
			condition := appliedCondition(t, group)
			require.Equal(t, metav1.ConditionTrue, condition.Status, condition.Message)
		})
	}
}

// The thresholds of the step and of CriticalNotExtendable judge the upper
// bound of the occupancy a printed percentage leaves possible, not its lower
// bound: of 128 MiB of metadata, 32768 blocks, 50.00 is printed for 16383 to
// 16385 blocks, of which only the upper reach half, and 80.00 for 26213 to
// 26216, of which only the upper reach 80 %. The pool measured from the rows
// of lvs printing 50.00 takes a step; printing 80.00, with no room in its
// Volume Group, it is CriticalNotExtendable.
func TestThresholdsJudgeTheUpperBoundOfThePrintedPercentage(t *testing.T) {
	for _, printed := range []string{"50.00", "80.00"} {
		t.Run(printed, func(t *testing.T) {
			e, _, pass, rows := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			rows[0].DataPercent, rows[0].MetadataPercent = "12.50", printed
			e.Source.Cache.StoreLVs(rows, bytes.Buffer{})
			pass.Pools = thinpoolusage.Classify(rows, map[string]struct{}{"one": {}}, nil)
			st := pass.Pools[key].Status
			require.Equal(t, uint64(128<<20), st.MetadataTotalBytes, "the fixture is not the geometry of the test")
			if printed == "50.00" {
				require.NoError(t, e.Publish(context.Background(), pass))
				e.mu.Lock()
				queued := len(e.queue)
				e.mu.Unlock()
				require.Equal(t, 1, queued, "metadata printing 50.00 took no step")
				return
			}
			vg := *e.Source.Cache.FindVG("one")
			vg.VGFree = resource.MustParse("0")
			e.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			got, err := e.Source.PoolStatus(mustGroup(t, e.Client), pass, "pool", e.Log)
			require.NoError(t, err)
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, got.MetadataVerdict, "metadata printing 80.00 with no room")
		})
	}
}
