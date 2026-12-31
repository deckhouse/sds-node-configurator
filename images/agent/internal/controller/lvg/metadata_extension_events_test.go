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
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/tools/record"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

func TestMetadataExtensionRecordsConfirmedGrowth(t *testing.T) {
	testMetadataRecordsConfirmedGrowth(t, false)
}

func TestMetadataGrowthRecordsConfirmedGrowth(t *testing.T) {
	testMetadataRecordsConfirmedGrowth(t, true)
}

func testMetadataRecordsConfirmedGrowth(t *testing.T, growth bool) {
	t.Helper()
	for _, name := range []string{"success", "deadline", "readback error", "below target", "command error with confirmed growth"} {
		t.Run(name, func(t *testing.T) {
			e, commands, _, lvs := extensionFixture(t)
			var out bytes.Buffer
			log, err := logger.NewLoggerToWriter(&out, logger.InfoLevel)
			require.NoError(t, err)
			e.Log = log
			rec := record.NewFakeRecorder(4)
			e.Recorder = conditions.FromLegacyRecorder(rec)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			group := mustGroup(t, e.Client)
			var r *Reconciler
			if growth {
				group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti", AllocationLimit: "150%"}}
				require.NoError(t, e.Client.Update(context.Background(), &group))
				r = NewReconciler(e.Client, UncachedReader{Reader: e.Client}, log, monitoring.GetMetrics(""), e.Source.Cache, commands, e.Recorder, ReconcilerConfig{NodeName: e.Node}, e.Source)
				enableReadableMetadata(t, r)
			}
			var commandErr, readErr error
			switch name {
			case "deadline":
				commandErr = context.DeadlineExceeded
			case "readback error":
				readErr = errors.New("readback unavailable")
			case "command error with confirmed growth":
				commandErr = errors.New("command returned an error")
			}
			// The readback exceeds the target; reporting the request would lie.
			lvs[1].LVSize = resource.MustParse("260Mi")
			if name == "below target" {
				lvs[1].LVSize = resource.MustParse("128Mi")
			}
			lvs = append(lvs, internal.LVData{VGName: "one", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("260Mi")})
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(256<<20)).Return("extend", commandErr)
			if name != "deadline" {
				commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "read", bytes.Buffer{}, readErr)
			}
			if growth {
				if name == "success" {
					commands.EXPECT().GrowThinPool(gomock.Any(), "one", "pool", int64(1<<40), true).Return("grow", nil)
					commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(lvs, "read", bytes.Buffer{}, nil)
				}
				err := extendThinPoolFromCache(context.Background(), r, &group, group.Spec.ThinPools[0], lvs[0], lvs[0].LVSize)
				if name == "success" {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
			} else {
				require.Equal(t, name == "success", extended(e.extend(context.Background(), metadataRequest{group: group, key: key, size: 256 << 20, pass: &passEnd{}})))
			}
			events := drainLVGStatusEvents(rec)
			const message = "metadata of thin pool pool in VG one extended from 134217728 bytes to 272629760 bytes"
			if name == "success" || name == "command error with confirmed growth" {
				require.Equal(t, []string{"Normal ThinPoolMetadataExtended " + message}, events)
				require.Contains(t, out.String(), message)
				require.Contains(t, out.String(), `"level":"info"`)
			} else {
				require.Empty(t, events)
				require.NotContains(t, out.String(), "extended from")
			}
		})
	}
}

// The full step of metadata whose volume is not a whole number of blocks of
// 4 KiB — 128 MiB and 2 KiB, with extents of 2 KiB, of which the kernel
// addresses 128 MiB — doubles the volume, as LVM records it, both for the
// extender and for the growth of the pool, which takes the step of its own
// metadata first (pendingMetadataStep); the threshold of the step stays on what
// the kernel addresses. The event of a step taken reports the size of the
// volume before it, not what the kernel addressed of it.
func TestFullMetadataStepDoublesTheVolume(t *testing.T) {
	e, commands, pass, lvs := extensionFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	const volume, target = 128<<20 + 2<<10, 2 * (128<<20 + 2<<10)
	pool := pass.Pools[key]
	pool.Status.MetadataLVBytes = volume
	pool.Status.MetadataUsedBytes = 64 << 20
	pass.Pools[key] = pool
	e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) { return pass, nil }
	group := mustGroup(t, e.Client)
	r := NewReconciler(e.Client, UncachedReader{Reader: e.Client}, logger.NewNop(), monitoring.GetMetrics(""), e.Source.Cache, commands, e.Recorder, ReconcilerConfig{NodeName: e.Node}, e.Source)
	step, ok := r.pendingMetadataStep(group, pass, key)
	require.True(t, ok, "the step of metadata half occupied is not wanted")
	require.Equal(t, uint64(target), step.Target, "the target of the step the growth takes")

	rec := record.NewFakeRecorder(4)
	e.Recorder = conditions.FromLegacyRecorder(rec)
	read := slices.Clone(lvs)
	read[1].LVSize = *resource.NewQuantity(target, resource.BinarySI)
	read = append(read, internal.LVData{VGName: "one", LVName: "[lvol0_pmspare]", LVSize: *resource.NewQuantity(target, resource.BinarySI)})
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", uint64(target)).Return("extend", nil)
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return(read, "read", bytes.Buffer{}, nil)
	succeeded, _ := e.extend(context.Background(), metadataRequest{group: group, key: key, size: target, pass: &passEnd{}})
	require.True(t, succeeded)
	require.Equal(t, []string{fmt.Sprintf("Normal ThinPoolMetadataExtended metadata of thin pool pool in VG one extended from %d bytes to %d bytes", volume, target)}, drainLVGStatusEvents(rec))
}

// The room the verdict judges a full step on is that of the step of the
// metadata volume LVM records: 128 MiB of free space, with a spare already
// past the target, covers the doubling of the 128 MiB the kernel addresses of
// a volume of 128 MiB and 2 KiB, not that of the volume, 2 KiB more.
func TestVerdictRoomIsThatOfTheStepOfTheVolume(t *testing.T) {
	const volume, extent = 128<<20 + 2<<10, 2 << 10
	budget := thinpool.Budget{Required: big.NewInt(200 << 20), Recommended: 200 << 20, Target: 256 << 20, Delta: 128 << 20, Due: true}
	room := metadataRoom{volume: volume, spare: 512 << 20, largest: volume, extent: extent, free: 128 << 20}
	reason, known := metadataDeficit(budget, true, 128<<20, room)
	require.True(t, known)
	require.Equal(t, monitoring.MetadataDeficitVGFree, reason, "the room short of the step of the volume by 2 KiB")
	room.free = volume
	reason, known = metadataDeficit(budget, true, 128<<20, room)
	require.True(t, known)
	require.Empty(t, reason, "the room of the step of the volume")
}
