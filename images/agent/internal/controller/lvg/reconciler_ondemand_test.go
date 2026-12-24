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
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const odDir = "/data"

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
		failed, err := r.createThinPools(context.Background(), onDemandLVG("1Ti"), resource.MustParse("4Gi"), resource.MustParse("4Mi"))
		require.NoError(t, err)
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
