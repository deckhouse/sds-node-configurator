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

package ondemand

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoollock"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const (
	tNode = "node-a"
	tDir  = "/var/lib/deckhouse/sds/file-devices"
	tLVG  = "lvg-a"
	tVG   = "vg-a"
	tPool = "tp"
	tUUID = "uuid-a"
	tLoop = "/dev/loop7"
	tExt  = 4 * mib
)

var tFile = utils.BuildFileDevicePath(tDir, tLVG, "d1")

func tLVGObject(sizeLimit string) *v1alpha1.LVMVolumeGroup {
	return &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: tLVG},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			Type:                  "Local",
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: tNode},
			ActualVGNameOnTheNode: tVG,
			FileDevices:           []v1alpha1.LVMVolumeGroupFileDeviceSpec{{Name: "d1", Directory: tDir, SizeLimit: sizeLimit, Allocation: AllocationOnDemand}},
			ThinPools:             []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: tPool, Size: "100%", AllocationLimit: "100%"}},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{
			VGUuid: tUUID,
			Nodes: []v1alpha1.LVMVolumeGroupNode{{
				Name:        tNode,
				FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{Name: "d1", FilePath: tFile, LoopDevice: tLoop}},
			}},
		},
	}
}

// fixture is a node with one OnDemand pool whose state the test changes as the
// commands run: usage and fileBytes are what the next read returns.
type fixture struct {
	g         *Grower
	mc        *mock_utils.MockCommands
	cond      *conditionLog
	fs        *internal.FilesystemInfo
	usage     *internal.ThinPoolUsage
	fileBytes *int64
}

// conditionLog records what the grower writes onto VGConfigurationApplied.
type conditionLog struct {
	writes []string
}

func (c *conditionLog) UpdateLVGConditionIfNeeded(_ context.Context, _ *v1alpha1.LVMVolumeGroup, status metav1.ConditionStatus, _, reason, _ string) error {
	c.writes = append(c.writes, string(status)+"/"+reason)
	return nil
}

func newFixture(t *testing.T, lvg *v1alpha1.LVMVolumeGroup, fs internal.FilesystemInfo, usage internal.ThinPoolUsage) fixture {
	ctrl := gomock.NewController(t)
	mc := mock_utils.NewMockCommands(ctrl)
	cl := test_utils.NewFakeClient()
	require.NoError(t, cl.Create(context.Background(), lvg))

	c := cache.New()
	c.StoreVGs([]internal.VGData{{VGName: tVG, VGUUID: tUUID, VGTags: internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=" + tLVG}}, bytes.Buffer{})

	cond := &conditionLog{}
	g := NewGrower(cl, logger.NewNop(), monitoring.GetMetrics(tNode), mc, c, &thinpoollock.Locks{}, cond, Config{
		NodeName: tNode, InitialBytes: 4 * gib, ThresholdPercent: 70,
		StepPercent: 25, StepMinBytes: 2 * gib, MinFreeSpacePercent: 15,
	})
	// Converged already, unless a test says otherwise.
	g.settled[tVG+"/"+tPool] = true

	if usage.ExtentBytes == 0 {
		usage.ExtentBytes = tExt
	}
	if usage.WhenFull == "" {
		usage.WhenFull = "queue"
	}
	if usage.SpareBytes == 0 {
		usage.SpareBytes = usage.MetadataBytes
	}
	fileBytes := 4 * gib
	f := fixture{g: g, mc: mc, cond: cond, fs: &fs, usage: &usage, fileBytes: &fileBytes}
	mc.EXPECT().GetFilesystemInfo(gomock.Any(), tDir).DoAndReturn(func(context.Context, string) (internal.FilesystemInfo, error) {
		return *f.fs, nil
	}).AnyTimes()
	mc.EXPECT().GetThinPoolUsage(gomock.Any(), tVG, tPool).DoAndReturn(func(context.Context, string, string) (internal.ThinPoolUsage, error) {
		return *f.usage, nil
	}).AnyTimes()
	mc.EXPECT().GetFileUsage(gomock.Any(), tFile).DoAndReturn(func(context.Context, string) (string, internal.FileUsage, error) {
		return "stat", internal.FileUsage{Length: *f.fileBytes, AllocatedBytes: *f.fileBytes}, nil
	}).AnyTimes()
	return f
}

func bigFS() internal.FilesystemInfo {
	return internal.FilesystemInfo{TotalBytes: 1000 * gib, AvailableBytes: 900 * gib, ID: "fs1"}
}

// A pool created for limit has the metadata it needs for limit already.
func fullMeta(limit int64) int64 {
	_, m := PoolGeometry(limit)
	return m
}

// expectGrowth expects one growth step of step bytes, with metaAdd of it going
// to the metadata (0: none), and moves the fixture along with it.
func (f fixture) expectGrowth(step, metaAdd int64) {
	calls := []any{
		f.mc.EXPECT().AllocateFileRange(gomock.Any(), tFile, *f.fileBytes, step).DoAndReturn(func(context.Context, string, int64, int64) (string, error) {
			*f.fileBytes += step
			return "fallocate", nil
		}),
		f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), tFile).Return("losetup -j", tLoop, nil),
		f.mc.EXPECT().SetLoopCapacity(gomock.Any(), tLoop).Return("losetup -c", nil),
		f.mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), tLoop).DoAndReturn(func(context.Context, string, string) (string, error) {
			f.usage.VGFreeBytes += step - tExt
			return "pvresize", nil
		}),
	}
	if metaAdd > 0 {
		calls = append(calls, f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, metaAdd).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
			f.usage.MetadataBytes += metaAdd
			f.usage.SpareBytes = f.usage.MetadataBytes
			f.usage.VGFreeBytes -= 2 * metaAdd
			return "lvextend --poolmetadatasize", nil
		}))
	}
	calls = append(calls, f.mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).DoAndReturn(func(context.Context, string, string) (string, error) {
		f.usage.DataBytes += f.usage.VGFreeBytes
		f.usage.VGFreeBytes = 0
		return "lvextend", nil
	}))
	gomock.InOrder(calls...)
}

func TestGrowerFirstPotential(t *testing.T) {
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, MetadataBytes: fullMeta(100 * gib)})
	vgs, _ := f.g.cache.GetVGs()
	f.g.cache.StoreVGs(nil, bytes.Buffer{})
	f.g.Pass(t.Context())
	_, known, pending := f.g.PotentialForStatus(tVG, tPool, tUUID)
	require.False(t, known)
	require.True(t, pending, "no scan yet")
	f.g.cache.StoreVGs(vgs, bytes.Buffer{})
	f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), tFile).Return("losetup -j", tLoop, nil)
	f.mc.EXPECT().SetLoopCapacity(gomock.Any(), tLoop).Return("losetup -c", nil)
	f.mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), tLoop).Return("pvresize", nil)
	f.g.Pass(t.Context())
	size, known, pending := f.g.PotentialForStatus(tVG, tPool, tUUID)
	require.True(t, known)
	require.False(t, pending)
	exact, ok := f.g.PotentialDataBytes(tVG, tPool, tUUID)
	require.True(t, ok)
	require.Equal(t, exact, size)
	for _, uuid := range []string{"replacement", ""} {
		_, ok = f.g.PotentialDataBytes(tVG, tPool, uuid)
		require.False(t, ok)
	}
	_, known, pending = f.g.PotentialForStatus(tVG, tPool, "replacement")
	require.False(t, known)
	require.False(t, pending)
}

func TestGrowerFirstCalculationFailureEndsStartup(t *testing.T) {
	f := newFixture(t, tLVGObject("invalid"), bigFS(), internal.ThinPoolUsage{})
	f.g.Pass(t.Context())
	_, known, pending := f.g.PotentialForStatus(tVG, tPool, tUUID)
	require.False(t, known)
	require.False(t, pending)
	_, ok := f.g.PotentialDataBytes(tVG, tPool, tUUID)
	require.False(t, ok)
}

func TestGrowerGrowsDataAboveTheThreshold(t *testing.T) {
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 80, MetadataBytes: fullMeta(100 * gib), MetadataPercent: 5, AllocatedBytes: 3 * gib})
	f.expectGrowth(2*gib, 0)
	f.g.Pass(context.Background())

	p, ok := f.g.PotentialDataBytes(tVG, tPool, tUUID)
	require.True(t, ok)
	assert.Greater(t, p, 3*gib, "the potential includes the filesystem share")
	_, blocked := f.g.GrowthIssue(tLVG)
	assert.False(t, blocked)
}

func TestGrowerLeavesAPoolBelowTheThresholdAlone(t *testing.T) {
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 40, MetadataBytes: fullMeta(100 * gib), MetadataPercent: 5})
	f.g.Pass(context.Background())
}

func TestGrowerMakesThePoolQueueWhenFull(t *testing.T) {
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: fullMeta(100 * gib), WhenFull: "error"})
	f.mc.EXPECT().SetThinPoolQueueWhenFull(gomock.Any(), tVG, tPool).Return("lvchange", nil)
	f.g.Pass(context.Background())
}

// sizeLimit raised from 100Gi to 1Ti: the metadata has to follow, the data
// does not need anything yet. The file grows by what the metadata and its
// spare need, in whole extents, and an extent for the PV.
func TestGrowerGrowsMetadataAloneByWhatItNeeds(t *testing.T) {
	have, want := fullMeta(100*gib), fullMeta(1<<40)
	f := newFixture(t, tLVGObject("1Ti"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: have, MetadataPercent: 5})
	add := roundUp(want-have, tExt)
	f.expectGrowth(2*add+tExt, add)
	f.g.Pass(context.Background())
}

// LVM rounds metadata up to whole extents: the room set aside for the metadata
// and its spare has to be counted in extents too, or the spare is left behind.
func TestGrowerCountsMetadataInExtents(t *testing.T) {
	f := newFixture(t, tLVGObject("9Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: 20 * mib, MetadataPercent: 60})
	// 1.5 * 20Mi = 30Mi, rounded to extents: 12Mi more, for the metadata and
	// for the spare.
	f.expectGrowth(2*12*mib+tExt, 12*mib)
	f.g.Pass(context.Background())
}

func TestGrowerKeepsTheFreeExtentsWhenMetadataFails(t *testing.T) {
	have, want := fullMeta(100*gib), fullMeta(1<<40)
	f := newFixture(t, tLVGObject("1Ti"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: have, MetadataPercent: 5})
	add := roundUp(want-have, tExt)
	step := 2*add + tExt

	f.mc.EXPECT().AllocateFileRange(gomock.Any(), tFile, 4*gib, step).DoAndReturn(func(context.Context, string, int64, int64) (string, error) {
		*f.fileBytes += step
		return "fallocate", nil
	})
	f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), tFile).Return("losetup -j", tLoop, nil)
	f.mc.EXPECT().SetLoopCapacity(gomock.Any(), tLoop).Return("losetup -c", nil)
	f.mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), tLoop).DoAndReturn(func(context.Context, string, string) (string, error) {
		f.usage.VGFreeBytes = step - tExt
		return "pvresize", nil
	})
	f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, add).Return("lvextend", errors.New("boom"))
	// No ExtendThinPoolToFreeSpace: the extents stay for the metadata.
	f.g.Pass(context.Background())
	issue, ok := f.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Equal(t, internal.ReasonFileDeviceGrowthBlocked, issue.Reason)

	// The next pass gives the free extents to the metadata, without growing the
	// file again.
	f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, add).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
		f.usage.MetadataBytes += add
		f.usage.SpareBytes = f.usage.MetadataBytes
		f.usage.VGFreeBytes -= 2 * add
		return "lvextend", nil
	})
	// Everything the step added went to the metadata and its spare.
	f.g.Pass(context.Background())
	_, blocked := f.g.GrowthIssue(tLVG)
	assert.False(t, blocked)
}

func TestGrowerBringsTheSpareBackUp(t *testing.T) {
	meta := fullMeta(100 * gib)
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: meta, SpareBytes: meta - 8*mib, VGFreeBytes: gib})
	// One extent more metadata, and the spare follows it up.
	f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, tExt).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
		f.usage.MetadataBytes += tExt
		f.usage.SpareBytes = f.usage.MetadataBytes
		f.usage.VGFreeBytes -= 3*tExt + 8*mib
		return "lvextend", nil
	})
	f.mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).Return("lvextend", nil)
	f.g.Pass(context.Background())
}

func TestGrowerReportsASpareThatDidNotFollow(t *testing.T) {
	meta := fullMeta(100 * gib)
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: meta, SpareBytes: meta - 8*mib, VGFreeBytes: gib})
	f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, tExt).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
		f.usage.MetadataBytes += tExt // lvextend succeeds; the spare stays behind
		return "lvextend", nil
	})
	f.g.Pass(context.Background())
	issue, ok := f.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Contains(t, issue.Message, "spare")
}

func TestGrowerStopsAtTheReserve(t *testing.T) {
	// 15% of 100Gi is the reserve; 15.5Gi available leaves 512Mi, less than a
	// whole step but more than nothing.
	fs := internal.FilesystemInfo{TotalBytes: 100 * gib, AvailableBytes: 15*gib + 512*mib, ID: "fs1"}
	f := newFixture(t, tLVGObject("100Gi"), fs, internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 90, MetadataBytes: fullMeta(100 * gib)})
	f.expectGrowth(512*mib, 0)
	f.g.Pass(context.Background())

	// Down at the reserve: nothing at all is done.
	fs.AvailableBytes = 15 * gib
	f2 := newFixture(t, tLVGObject("100Gi"), fs, internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 90, MetadataBytes: fullMeta(100 * gib)})
	f2.g.Pass(context.Background())
	issue, ok := f2.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Equal(t, internal.ReasonFileDeviceGrowthBlocked, issue.Reason)
}

// What the pool's volumes were promised is no licence to take the reserve.
func TestGrowerKeepsTheReserveEvenForPromisedData(t *testing.T) {
	// 20Gi of volumes on 4Gi of data at 100%: 16Gi owed, 2Gi above the reserve.
	fs := internal.FilesystemInfo{TotalBytes: 100 * gib, AvailableBytes: 17 * gib, ID: "fs1"}
	f := newFixture(t, tLVGObject("100Gi"), fs, internal.ThinPoolUsage{DataBytes: 4 * gib, DataPercent: 90, MetadataBytes: fullMeta(100 * gib), AllocatedBytes: 20 * gib})
	f.expectGrowth(2*gib, 0)
	f.g.Pass(context.Background())

	p, _ := f.g.PotentialDataBytes(tVG, tPool, tUUID)
	assert.Equal(t, 6*gib, p, "only the funded part of the promise can be used")
}

func TestGrowerStopsAtSizeLimit(t *testing.T) {
	f := newFixture(t, tLVGObject("4Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 95, MetadataBytes: fullMeta(4 * gib)})
	f.g.Pass(context.Background())

	issue, ok := f.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Equal(t, internal.ReasonFileDeviceGrowthLimitReached, issue.Reason)
}

// The agent stopped half-way through a growth (or was restarted): the first
// pass brings the loop device and the PV up to the file and gives the free
// extents to the pool — at sizeLimit too — without allocating anything.
func TestGrowerFinishesAGrowthItFindsHalfDone(t *testing.T) {
	f := newFixture(t, tLVGObject("4Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 2 * gib, DataPercent: 95, MetadataBytes: fullMeta(4 * gib)})
	delete(f.g.settled, tVG+"/"+tPool)
	gomock.InOrder(
		f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), tFile).Return("losetup -j", tLoop, nil),
		f.mc.EXPECT().SetLoopCapacity(gomock.Any(), tLoop).Return("losetup -c", nil),
		f.mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), tLoop).DoAndReturn(func(context.Context, string, string) (string, error) {
			f.usage.VGFreeBytes = gib
			return "pvresize", nil
		}),
		f.mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).Return("lvextend", nil),
	)
	f.g.Pass(context.Background())
}

func TestGrowerFinishesAGrowthThatFailedHalfWay(t *testing.T) {
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 80, MetadataBytes: fullMeta(100 * gib)})
	f.mc.EXPECT().AllocateFileRange(gomock.Any(), tFile, 4*gib, 2*gib).DoAndReturn(func(context.Context, string, int64, int64) (string, error) {
		*f.fileBytes += 2 * gib
		return "fallocate", nil
	})
	f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), tFile).Return("losetup -j", tLoop, nil).Times(2)
	f.mc.EXPECT().SetLoopCapacity(gomock.Any(), tLoop).Return("losetup -c", nil).Times(2)
	gomock.InOrder(
		f.mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), tLoop).Return("pvresize", errors.New("locked")),
		f.mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), tLoop).DoAndReturn(func(context.Context, string, string) (string, error) {
			f.usage.VGFreeBytes = 2*gib - tExt
			return "pvresize", nil
		}),
	)
	f.g.Pass(context.Background())
	_, blocked := f.g.GrowthIssue(tLVG)
	assert.True(t, blocked)

	// The next pass resizes the PV again and gives the space to the pool; the
	// file is not grown a second time.
	f.mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).Return("lvextend", nil)
	f.g.Pass(context.Background())
	_, blocked = f.g.GrowthIssue(tLVG)
	assert.False(t, blocked)
}

func TestGrowerReportsTheGrowthStateOnAChangeOnly(t *testing.T) {
	lvg := tLVGObject("100Gi")
	lvg.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied}}
	fs := internal.FilesystemInfo{TotalBytes: 100 * gib, AvailableBytes: 15 * gib, ID: "fs1"}
	f := newFixture(t, lvg, fs, internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 90, MetadataBytes: fullMeta(100 * gib)})

	f.g.Pass(context.Background())
	f.usage.DataPercent = 95
	f.g.Pass(context.Background())
	assert.Equal(t, []string{"False/" + internal.ReasonFileDeviceGrowthBlocked}, f.cond.writes, "written once, on the change")

	issue, ok := f.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Contains(t, issue.Message, "free-space reserve")
}

func TestGrowerLeavesAnotherReasonAlone(t *testing.T) {
	lvg := tLVGObject("100Gi")
	lvg.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionFalse, Reason: internal.ReasonFileDeviceDrift}}
	fs := internal.FilesystemInfo{TotalBytes: 100 * gib, AvailableBytes: 15 * gib, ID: "fs1"}
	f := newFixture(t, lvg, fs, internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 90, MetadataBytes: fullMeta(100 * gib)})
	f.g.Pass(context.Background())
	assert.Empty(t, f.cond.writes)
	_, ok := f.g.GrowthIssue(tLVG)
	assert.True(t, ok, "the reconciler reports it once the other reason clears")
}

func TestGrowerClearsItsOwnReason(t *testing.T) {
	lvg := tLVGObject("100Gi")
	lvg.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionFalse, Reason: internal.ReasonFileDeviceGrowthBlocked}}
	f := newFixture(t, lvg, bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: fullMeta(100 * gib)})
	f.g.Pass(context.Background())
	assert.Equal(t, []string{"True/" + internal.ReasonApplied}, f.cond.writes)
}

func TestGrowerReportsMetadataItCannotGrow(t *testing.T) {
	f := newFixture(t, tLVGObject("4Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: fullMeta(4 * gib), MetadataPercent: 60})
	f.g.Pass(context.Background())
	issue, ok := f.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Equal(t, internal.ReasonFileDeviceGrowthBlocked, issue.Reason)
	assert.Contains(t, issue.Message, "metadata")
}

func TestGrowerIgnoresVolumeGroupsItDoesNotOwn(t *testing.T) {
	lvg := tLVGObject("100Gi")
	lvg.Spec.Local.NodeName = "another-node"
	f := newFixture(t, lvg, bigFS(), internal.ThinPoolUsage{})
	f.g.Pass(context.Background())
	_, ok := f.g.PotentialDataBytes(tVG, tPool, tUUID)
	assert.False(t, ok)

	lvg = tLVGObject("100Gi")
	lvg.Spec.FileDevices[0].Allocation = "Preallocated"
	f = newFixture(t, lvg, bigFS(), internal.ThinPoolUsage{})
	f.g.Pass(context.Background())
	_, ok = f.g.PotentialDataBytes(tVG, tPool, tUUID)
	assert.False(t, ok)

	lvg = tLVGObject("100Gi")
	lvg.Status.VGUuid = "someone-else"
	f = newFixture(t, lvg, bigFS(), internal.ThinPoolUsage{})
	f.g.Pass(context.Background())
	_, ok = f.g.PotentialDataBytes(tVG, tPool, tUUID)
	assert.False(t, ok)
}

// A Volume Group without a spare metadata volume has nowhere to repair the
// pool's metadata into: growing the metadata by an extent makes LVM create it,
// and the room for it is the whole metadata size.
func TestGrowerCreatesAMissingSpare(t *testing.T) {
	meta := fullMeta(100 * gib)
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: meta, VGFreeBytes: gib})
	f.usage.SpareBytes = 0
	f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, tExt).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
		f.usage.MetadataBytes += tExt
		f.usage.SpareBytes = f.usage.MetadataBytes
		f.usage.VGFreeBytes -= 2*tExt + meta
		return "lvextend", nil
	})
	f.mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).Return("lvextend", nil)
	f.g.Pass(context.Background())
	_, blocked := f.g.GrowthIssue(tLVG)
	assert.False(t, blocked)
}

// LVM would not create the spare: reported, and not retried on every pass.
func TestGrowerGivesUpOnASpareLVMWillNotCreate(t *testing.T) {
	meta := fullMeta(100 * gib)
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: meta, VGFreeBytes: gib})
	f.usage.SpareBytes = 0
	f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, tExt).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
		f.usage.MetadataBytes += tExt
		f.usage.VGFreeBytes -= tExt
		return "lvextend", nil
	}).Times(1)
	f.g.Pass(context.Background())
	// The free extents go to data now; the spare is still reported.
	f.mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).DoAndReturn(func(context.Context, string, string) (string, error) {
		f.usage.VGFreeBytes = 0
		return "lvextend", nil
	})
	f.g.Pass(context.Background())
	f.g.Pass(context.Background())
	issue, ok := f.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Contains(t, issue.Message, "spare")
}

// Free extents left by an earlier step count towards the metadata: only the
// rest has to come from the file, even with little room left to sizeLimit.
func TestGrowerGrowsTheFileByTheMetadataDeficitOnly(t *testing.T) {
	f := newFixture(t, tLVGObject("4Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: 20 * mib, MetadataPercent: 60, VGFreeBytes: 20 * mib})
	*f.fileBytes = 4*gib - 4*mib
	// 24Mi needed (12Mi metadata, 12Mi spare), 20Mi free: 4Mi from the file.
	f.mc.EXPECT().AllocateFileRange(gomock.Any(), tFile, 4*gib-4*mib, 4*mib).DoAndReturn(func(context.Context, string, int64, int64) (string, error) {
		*f.fileBytes += 4 * mib
		return "fallocate", nil
	})
	f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), tFile).Return("losetup -j", tLoop, nil)
	f.mc.EXPECT().SetLoopCapacity(gomock.Any(), tLoop).Return("losetup -c", nil)
	f.mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), tLoop).DoAndReturn(func(context.Context, string, string) (string, error) {
		f.usage.VGFreeBytes += 4 * mib
		return "pvresize", nil
	})
	f.mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, 12*mib).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
		f.usage.MetadataBytes += 12 * mib
		f.usage.SpareBytes = f.usage.MetadataBytes
		f.usage.MetadataPercent = 40
		f.usage.VGFreeBytes = 0
		return "lvextend", nil
	})
	f.mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).Return("lvextend", nil)
	f.g.Pass(context.Background())
	_, blocked := f.g.GrowthIssue(tLVG)
	assert.False(t, blocked)
}

// A pool whose lock is held by a stuck volume operation is reported, and does
// not keep the pool of another filesystem from growing.
func TestGrowerDoesNotWaitForeverForAPoolLock(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the lock timeout")
	}
	f := newFixture(t, tLVGObject("100Gi"), bigFS(), internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 80, MetadataBytes: fullMeta(100 * gib)})
	unlock, err := f.g.locks.Lock(context.Background(), tVG, tPool)
	require.NoError(t, err)
	defer unlock()

	f.g.Pass(context.Background())
	issue, ok := f.g.GrowthIssue(tLVG)
	require.True(t, ok)
	assert.Contains(t, issue.Message, "locked")
}

func TestGrowerRewritesTheConditionWhenTheCauseChanges(t *testing.T) {
	lvg := tLVGObject("4Gi")
	lvg.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied}}
	fs := internal.FilesystemInfo{TotalBytes: 100 * gib, AvailableBytes: 15 * gib, ID: "fs1"}
	f := newFixture(t, lvg, fs, internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 90, MetadataBytes: fullMeta(4 * gib)})
	*f.fileBytes = 3 * gib
	f.g.Pass(context.Background())
	f.usage.MetadataPercent = 60
	f.g.Pass(context.Background())
	assert.Equal(t, []string{"False/" + internal.ReasonFileDeviceGrowthBlocked, "False/" + internal.ReasonFileDeviceGrowthBlocked}, f.cond.writes,
		"the reserve first, then the metadata: the same reason, a different cause")
}

// A read that fails for a moment does not make the grower forget that LVM
// would not create the spare.
func TestGrowerRemembersTheSpareThroughAFailedRead(t *testing.T) {
	meta := fullMeta(100 * gib)
	ctrl := gomock.NewController(t)
	mc := mock_utils.NewMockCommands(ctrl)
	cl := test_utils.NewFakeClient()
	require.NoError(t, cl.Create(context.Background(), tLVGObject("100Gi")))
	c := cache.New()
	c.StoreVGs([]internal.VGData{{VGName: tVG, VGUUID: tUUID, VGTags: internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=" + tLVG}}, bytes.Buffer{})
	g := NewGrower(cl, logger.NewNop(), monitoring.GetMetrics(tNode), mc, c, &thinpoollock.Locks{}, &conditionLog{}, Config{
		NodeName: tNode, ThresholdPercent: 70, StepPercent: 25, StepMinBytes: 2 * gib, MinFreeSpacePercent: 15,
	})
	g.settled[tVG+"/"+tPool] = true

	usage := internal.ThinPoolUsage{DataBytes: 3 * gib, DataPercent: 10, MetadataBytes: meta, VGFreeBytes: gib, ExtentBytes: tExt, WhenFull: "queue"}
	readFails := false
	mc.EXPECT().GetFilesystemInfo(gomock.Any(), tDir).Return(bigFS(), nil).AnyTimes()
	mc.EXPECT().GetFileUsage(gomock.Any(), tFile).Return("stat", internal.FileUsage{Length: 4 * gib, AllocatedBytes: 4 * gib}, nil).AnyTimes()
	mc.EXPECT().GetThinPoolUsage(gomock.Any(), tVG, tPool).DoAndReturn(func(context.Context, string, string) (internal.ThinPoolUsage, error) {
		if readFails {
			return internal.ThinPoolUsage{}, errors.New("lvs timed out")
		}
		return usage, nil
	}).AnyTimes()
	mc.EXPECT().AddThinPoolMetadata(gomock.Any(), tVG, tPool, tExt).DoAndReturn(func(context.Context, string, string, int64) (string, error) {
		usage.MetadataBytes += tExt
		usage.VGFreeBytes -= tExt
		return "lvextend", nil
	}).Times(1)
	mc.EXPECT().ExtendThinPoolToFreeSpace(gomock.Any(), tVG, tPool).DoAndReturn(func(context.Context, string, string) (string, error) {
		usage.VGFreeBytes = 0
		return "lvextend", nil
	}).AnyTimes()

	g.Pass(context.Background()) // LVM leaves the spare behind
	g.Pass(context.Background()) // free extents to data
	readFails = true
	g.Pass(context.Background())
	readFails = false
	usage.VGFreeBytes = gib
	g.Pass(context.Background()) // no second AddThinPoolMetadata
}

func TestGrowerDoesNotOwnAVGTakenBackFromTheModule(t *testing.T) {
	lvg := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: tVG}, Status: v1alpha1.LVMVolumeGroupStatus{VGUuid: tUUID}}
	lvg.Name = tLVG
	name := internal.LVMVolumeGroupTag + "=" + tLVG
	vgs := []internal.VGData{{VGName: tVG, VGUUID: tUUID, VGTags: internal.LVMTags[0] + "," + name}}
	assert.True(t, ownsVG(lvg, vgs))
	vgs[0].VGTags = name
	assert.False(t, ownsVG(lvg, vgs))
}
