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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/ondemand"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const odDir = "/data"

type plannedCapacity int64

func (p plannedCapacity) PotentialDataBytes(_, _, _ string) (int64, bool) {
	return int64(p), true
}

func (p plannedCapacity) PotentialForStatus(_, _, _ string) (int64, bool, bool) {
	return int64(p), true, false
}

func TestOnDemandPublicationWindow(t *testing.T) {
	const base = int64(2 << 40)
	const mib = 1 << 20
	p, cl, pass, _ := newPublication(t)
	publish := func(exact int64) int64 {
		t.Helper()
		p.Source.Potentials = plannedCapacity(exact)
		require.NoError(t, p.Publish(t.Context(), pass))
		row := groupStatus(t, cl).ThinPools[0]
		got := row.PotentialSize.Value()
		require.LessOrEqual(t, got, max(exact, row.ActualSize.Value()))
		require.GreaterOrEqual(t, got, row.ActualSize.Value())
		require.Equal(t, got*3/2-row.AllocatedSize.Value(), row.AvailableSpace.Value())
		return got
	}
	require.Equal(t, base, publish(base+63*mib))
	writes := cl.writes
	for range 50 {
		require.Equal(t, base, publish(base+(512-50)*mib))
		require.Equal(t, base, publish(base+(512+50)*mib))
	}
	require.Equal(t, base, publish(base))
	require.Equal(t, base, publish(base+gibibyte-1))
	require.Equal(t, writes, cl.writes)
	require.Equal(t, base+gibibyte, publish(base+gibibyte))
	require.Equal(t, writes+1, cl.writes)
	for i := 1; i <= 256; i++ {
		steps := (i + 63) / 64
		require.Equal(t, base+gibibyte-int64(steps)*64*mib, publish(base+gibibyte-int64(i)*mib))
		require.Equal(t, writes+1+steps, cl.writes)
	}
	require.Equal(t, int64(1<<40), publish(1<<40-1))
}

func TestOnDemandPublicationAfterRestart(t *testing.T) {
	ctx := t.Context()
	p, cl, pass, lvs := newPublication(t)
	group := mustGroup(t, cl)
	group.Spec.FileDevices = []v1alpha1.LVMVolumeGroupFileDeviceSpec{onDemandFD("3Ti")}
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100%"}}
	require.NoError(t, cl.Update(ctx, &group))
	p.Source.Potentials = plannedCapacity(2 << 40)
	require.NoError(t, p.Publish(ctx, pass))
	before := groupStatus(t, cl).ThinPools[0]
	writes := cl.writes

	p.Source = NewPoolStatusSource(p.Source.Cache, &thinpoolusage.Store{})
	g := ondemand.NewGrower(cl, p.Log, nil, nil, p.Source.Cache, nil, nil, ondemand.Config{NodeName: p.Node})
	p.Source.Potentials = g
	require.NoError(t, p.Publish(ctx, pass))
	require.Equal(t, writes, cl.writes)
	_, ok := g.PotentialDataBytes("one", "pool", "uuid")
	require.False(t, ok)

	lvs[3].LVSize = resource.MustParse("2Gi")
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	require.NoError(t, p.Publish(ctx, pass))
	after := groupStatus(t, cl).ThinPools[0]
	require.Equal(t, before.PotentialSize.Value(), after.PotentialSize.Value())
	require.Equal(t, before.AvailableSpace.Value()-gibibyte, after.AvailableSpace.Value())
	require.Equal(t, writes+1, cl.writes)
	p.Source.Potentials = plannedCapacity(2<<40 + 512<<20)
	require.NoError(t, p.Publish(ctx, pass))
	require.Equal(t, writes+1, cl.writes, "first calculation inside the saved window")
	g.Pass(ctx)
	p.Source.Potentials = g
	require.NoError(t, p.Publish(ctx, pass))
	row := groupStatus(t, cl).ThinPools[0]
	require.True(t, row.PotentialSize.IsZero(), "no budget after the first pass")
	require.Equal(t, row.ActualSize.Value()*3/2-row.AllocatedSize.Value(), row.AvailableSpace.Value())
}

func TestOnDemandPublicationIdentity(t *testing.T) {
	vg := internal.VGData{VGName: "vg", VGUUID: "uuid"}
	for _, change := range []string{"uuid", "pool", "no value", "no longer OnDemand"} {
		t.Run(change, func(t *testing.T) {
			group := onDemandLVG("20Gi")
			group.Status.VGUuid = vg.VGUUID
			group.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "tp", PotentialSize: resource.MustParse("5Gi")}}
			switch change {
			case "uuid":
				group.Status.VGUuid = "old"
			case "pool":
				group.Status.ThinPools[0].Name = "old"
			case "no value":
				group.Status.ThinPools[0].PotentialSize = resource.Quantity{}
			case "no longer OnDemand":
				group.Spec.FileDevices = nil
			}
			rows := []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "tp", ActualSize: resource.MustParse("4Gi"), AllocationLimit: "100%"}}
			s := PoolStatusSource{Potentials: &ondemand.Grower{}}
			require.NoError(t, s.applyPotentials(rows, group, vg))
			require.True(t, rows[0].PotentialSize.IsZero(), "no startup fallback")
			if change != "no longer OnDemand" {
				s.Potentials = plannedCapacity(5<<30 + 513<<20)
				require.NoError(t, s.applyPotentials(rows, group, vg))
				require.Equal(t, int64(5<<30+512<<20), rows[0].PotentialSize.Value())
			}
		})
	}
	require.Equal(t, int64(4100<<20), publishedPotential(4110<<20, 0, 4100<<20))
	require.Equal(t, int64(4100<<20), publishedPotential(4110<<20, 4096<<20, 4100<<20))
}

func TestOnDemandPublicationAfterVGReplacement(t *testing.T) {
	p, d, pass, _ := recreatedGroup(t)
	group := mustGroup(t, p.Client)
	group.Status.ThinPools[0].PotentialSize = resource.MustParse("2Ti")
	group.Status.ThinPools[0].AvailableSpace = resource.MustParse("3Ti")
	require.NoError(t, p.Client.Status().Update(t.Context(), &group))
	require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(t.Context(), &group, candidateOf(t, p, "2")))
	row := groupStatus(t, p.Client).ThinPools[0]
	require.True(t, row.PotentialSize.IsZero())
	require.Equal(t, int64(3<<39), row.AvailableSpace.Value())
	p.Source.Potentials = plannedCapacity(2<<40 + 513<<20)
	require.NoError(t, p.Publish(t.Context(), pass))
	require.Equal(t, int64(2<<40+512<<20), groupStatus(t, p.Client).ThinPools[0].PotentialSize.Value())
}

func TestOnDemandSnapshotPublicationBudget(t *testing.T) {
	const gib = int64(1 << 30)
	a := ondemand.Pool{Key: "a", Filesystem: "fs", DataBytes: 4 * gib, FileBytes: 4 * gib, LimitBytes: 20 * gib, AllocationLimitPercent: 100}
	b := a
	b.Key = "b"
	group := &v1alpha1.LVMVolumeGroup{Status: v1alpha1.LVMVolumeGroupStatus{VGUuid: "uuid"}}
	vg := internal.VGData{VGName: "vg", VGUUID: "uuid"}
	available := func(freeMiB, charge int64) (int64, int64) {
		t.Helper()
		fs := map[string]ondemand.Filesystem{"fs": {AvailableBytes: freeMiB << 20}}
		a.AllocatedBytes = 5*gib + charge
		budget := ondemand.Plan([]ondemand.Pool{a, b}, fs)[a.Key]
		status := []v1alpha1.LVMVolumeGroupThinPoolStatus{{
			Name:            a.Key,
			ActualSize:      *resource.NewQuantity(a.DataBytes, resource.BinarySI),
			AllocatedSize:   *resource.NewQuantity(a.AllocatedBytes, resource.BinarySI),
			AllocationLimit: "100%",
		}}
		source := PoolStatusSource{Potentials: plannedCapacity(budget.PotentialDataBytes)}
		require.NoError(t, source.applyPotentials(status, group, vg))
		group.Status.ThinPools = status
		exact := budget.PotentialDataBytes - a.AllocatedBytes
		require.LessOrEqual(t, status[0].AvailableSpace.Value(), exact)
		return exact, status[0].AvailableSpace.Value()
	}
	for _, free := range []int64{3104, 5104} {
		group.Status.ThinPools = nil
		available(3104, 0)
		before, published := available(free, 0)
		after, got := available(free, 64<<20)
		require.LessOrEqual(t, after, before)
		require.Equal(t, int64(960<<20), published)
		if free == 3104 {
			require.Equal(t, int64(896<<20), got, "crossing 6 GiB within the window")
		} else {
			require.Equal(t, int64(1920<<20), got, "crossing the upper edge of the window")
		}
	}
}

func onDemandFD(sizeLimit string) v1alpha1.LVMVolumeGroupFileDeviceSpec {
	return v1alpha1.LVMVolumeGroupFileDeviceSpec{Name: "d1", Directory: odDir, SizeLimit: sizeLimit, Allocation: ondemand.AllocationOnDemand}
}

func onDemandLVG(sizeLimit string) *v1alpha1.LVMVolumeGroup {
	return &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "vg-a"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg-a-on-node",
			FileDevices:           []v1alpha1.LVMVolumeGroupFileDeviceSpec{onDemandFD(sizeLimit)},
			ThinPools:             []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "tp", Size: "100%"}},
		},
	}
}

func onDemandReconciler(t *testing.T, mc *mock_utils.MockCommands) *Reconciler {
	r := reconcilerWithMockedCommands(t, mc)
	r.cfg.FileDevicesOnDemandInitialBytes = 4 * gibibyte
	return r
}

func TestProvisionOnDemandFileDevice(t *testing.T) {
	path := utils.BuildFileDevicePath(odDir, "vg-a", "d1")

	t.Run("a new file starts at the initial size, not at sizeLimit", func(t *testing.T) {
		mc := mock_utils.NewMockCommands(gomock.NewController(t))
		r := onDemandReconciler(t, mc)
		gomock.InOrder(
			mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil),
			mc.EXPECT().EnsureFileDeviceDirectory(gomock.Any(), odDir).Return("mkdir -p", nil),
			mc.EXPECT().GetFileAllocatedBytes(gomock.Any(), path).Return("stat", int64(0), utils.ErrFileDeviceAbsent),
			mc.EXPECT().GetFilesystemSpace(gomock.Any(), odDir).Return("stat -f", internal.FilesystemSpace{TotalBytes: 100 * gibibyte, AvailableBytes: 50 * gibibyte}, nil),
			mc.EXPECT().CreateFileDevice(gomock.Any(), path, 4*gibibyte).Return("fallocate", nil),
			mc.EXPECT().SetupLoopDevice(gomock.Any(), path).Return("losetup", "/dev/loop3", nil),
			mc.EXPECT().SetLoopDirectIO(gomock.Any(), "/dev/loop3").Return("losetup --direct-io", nil),
		)
		loops, _, err := r.provisionFileDevices(context.Background(), onDemandLVG("1Ti"), fileDeviceIssues{}, false)
		require.NoError(t, err)
		assert.Equal(t, []string{"/dev/loop3"}, loops)
	})

	t.Run("a file that had grown before is taken as it is", func(t *testing.T) {
		mc := mock_utils.NewMockCommands(gomock.NewController(t))
		r := onDemandReconciler(t, mc)
		gomock.InOrder(
			mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil),
			mc.EXPECT().EnsureFileDeviceDirectory(gomock.Any(), odDir).Return("mkdir -p", nil),
			mc.EXPECT().GetFileAllocatedBytes(gomock.Any(), path).Return("stat", 40*gibibyte, nil),
			mc.EXPECT().GetFileUsage(gomock.Any(), path).Return("stat", internal.FileUsage{Length: 40 * gibibyte, AllocatedBytes: 40 * gibibyte}, nil),
			mc.EXPECT().SetupLoopDevice(gomock.Any(), path).Return("losetup", "/dev/loop3", nil),
			mc.EXPECT().SetLoopDirectIO(gomock.Any(), "/dev/loop3").Return("losetup --direct-io", nil),
		)
		_, _, err := r.provisionFileDevices(context.Background(), onDemandLVG("1Ti"), fileDeviceIssues{}, false)
		require.NoError(t, err)
	})

	t.Run("a sizeLimit too small for the pool is refused before anything is created", func(t *testing.T) {
		mc := mock_utils.NewMockCommands(gomock.NewController(t))
		r := onDemandReconciler(t, mc)
		_, _, err := r.provisionFileDevices(context.Background(), onDemandLVG("1Gi"), fileDeviceIssues{}, false)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "too small for OnDemand")
	})
}

func TestGrowFileDevicesIfNeededLeavesOnDemandToTheGrower(t *testing.T) {
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := onDemandReconciler(t, mc)
	lvg := onDemandLVG("100Gi")
	lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{
		Name: "test_node",
		FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{
			Name: "d1", FilePath: utils.BuildFileDevicePath(odDir, "vg-a", "d1"), LoopDevice: "/dev/loop3", Size: resource.MustParse("4Gi"),
		}},
	}}
	// No commands at all: 4Gi against a 100Gi sizeLimit is not a growth here.
	assert.NoError(t, r.growFileDevicesIfNeeded(context.Background(), lvg, growVG(), fileDeviceIssues{}))
}

func TestOnDemandThinPool(t *testing.T) {
	chunk, meta := ondemand.PoolGeometry(1 << 40)

	t.Run("created for sizeLimit, not for the file", func(t *testing.T) {
		mc := mock_utils.NewMockCommands(gomock.NewController(t))
		r := onDemandReconciler(t, mc)
		mc.EXPECT().CreateOnDemandThinPool(gomock.Any(), "vg-a-on-node", "tp", chunk, meta, declaredThinPoolTag("vg-a")).Return("lvcreate", nil)
		unplaced, failed, err := r.createThinPools(context.Background(), onDemandLVG("1Ti"), internal.VGData{VGName: thinPoolTestVG, VGSize: resource.MustParse("4Gi"), VGFree: resource.MustParse("4Gi")}, resource.MustParse("4Mi"))
		require.NoError(t, err)
		assert.Empty(t, unplaced)
		assert.Empty(t, failed)
	})

	t.Run("never grown by the reconciler", func(t *testing.T) {
		mc := mock_utils.NewMockCommands(gomock.NewController(t))
		r := onDemandReconciler(t, mc)
		lvg := onDemandLVG("1Ti")
		lvg.Status.VGSize = resource.MustParse("10Gi")
		vg := internal.VGData{VGName: "vg-a-on-node", VGExtentSize: resource.MustParse("4Mi"), VGSize: resource.MustParse("10Gi")}
		lvs := []internal.LVData{{
			LVName: "tp", VGName: "vg-a-on-node", LVAttr: "twi-aotz--", LVSize: resource.MustParse("3Gi"),
			LvTags: declaredThinPoolTag(lvg.Name),
		}}
		// No ExtendLVFullVGSpace although the pool is far below the VG.
		assert.NoError(t, r.reconcileThinPoolsIfNeeded(context.Background(), lvg, vg, lvs))
	})
}
