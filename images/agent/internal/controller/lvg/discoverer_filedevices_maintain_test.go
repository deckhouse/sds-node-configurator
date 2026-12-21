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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const keepDir = "/var/lib/deckhouse/sds/file-devices"

// keepLVG is an LVMVolumeGroup whose file device d1 is provisioned on
// test_node in the Volume Group vg-a (UUID uuid-a).
func keepLVG() v1alpha1.LVMVolumeGroup {
	return v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "lvg-a"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg-a",
			FileDevices: []v1alpha1.LVMVolumeGroupFileDeviceSpec{
				{Name: "d1", Directory: keepDir, Size: resource.MustParse("4Gi")},
			},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{
			VGUuid: "uuid-a",
			Nodes: []v1alpha1.LVMVolumeGroupNode{{
				Name: "test_node",
				FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{
					Name:     "d1",
					FilePath: utils.BuildFileDevicePath(keepDir, "lvg-a", "d1"),
				}},
			}},
		},
	}
}

// ownedVGA is the Volume Group keepLVG owns.
var ownedVGA = internal.VGData{VGName: "vg-a", VGUUID: "uuid-a", VGTags: internal.LVMVolumeGroupTag + "=lvg-a"}

func keepDiscoverer(t *testing.T, mc *mock_utils.MockCommands, vgs []internal.VGData, lvs []internal.LVData) *Discoverer {
	t.Helper()
	d := discovererWithMockedCommands(t, mc)
	d.cfg.CmdDeadlineDuration = time.Minute
	d.sdsCache.StoreVGs(vgs, bytes.Buffer{})
	d.sdsCache.StoreLVs(lvs, bytes.Buffer{})
	return d
}

// expectBacked expects the per-file part of the upkeep for path.
func expectBacked(mc *mock_utils.MockCommands, path string, fill internal.HoleFill, fillErr error) {
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "/dev/loop4", nil)
	mc.EXPECT().DisableLoopDiscard(gomock.Any(), "/dev/loop4").Return(false, nil)
	mc.EXPECT().FillFileHoles(gomock.Any(), path).Return(fill, fillErr)
}

func TestKeepFileDevicesBacked(t *testing.T) {
	path := utils.BuildFileDevicePath(keepDir, "lvg-a", "d1")
	lvgs := func(lvg v1alpha1.LVMVolumeGroup) map[string]v1alpha1.LVMVolumeGroup {
		return map[string]v1alpha1.LVMVolumeGroup{lvg.Name: lvg}
	}

	t.Run("switches passdown pools, disables loop discard, fills holes", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mc := mock_utils.NewMockCommands(ctrl)
		d := keepDiscoverer(t, mc, []internal.VGData{ownedVGA}, []internal.LVData{
			{VGName: "vg-a", VGUuid: "uuid-a", LVName: "tp", LVAttr: "twi-aotz--", Discards: "passdown"},
			{VGName: "vg-a", VGUuid: "uuid-a", LVName: "tp2", LVAttr: "twi-aotz--", Discards: "nopassdown"},
			{VGName: "vg-a", VGUuid: "uuid-a", LVName: "thin1", LVAttr: "Vwi-aotz--", Discards: "passdown"},
			{VGName: "vg-other", VGUuid: "uuid-o", LVName: "tp", LVAttr: "twi-aotz--", Discards: "passdown"},
		})

		mc.EXPECT().SetThinPoolDiscards(gomock.Any(), "vg-a", "tp", "nopassdown").Return("lvchange", nil)
		mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "/dev/loop4", nil)
		mc.EXPECT().DisableLoopDiscard(gomock.Any(), "/dev/loop4").Return(true, nil)
		mc.EXPECT().FillFileHoles(gomock.Any(), path).Return(internal.HoleFill{UnbackedBefore: 8 << 20, Measured: true}, nil)

		got := d.keepFileDevicesBacked(context.Background(), lvgs(keepLVG()))
		assert.Equal(t, []monitoring.FileDeviceBacking{{LVGName: "lvg-a", VGName: "vg-a", FileDevice: "d1"}}, got)
	})

	// The Volume Group that went by this name is gone and another one took it.
	// Its pools are not ours to change; the file devices recorded for the
	// LVMVolumeGroup are still looked after.
	t.Run("a different Volume Group under the same name is left alone", func(t *testing.T) {
		for name, vg := range map[string]internal.VGData{
			"other UUID":  {VGName: "vg-a", VGUUID: "uuid-x", VGTags: internal.LVMVolumeGroupTag + "=lvg-a"},
			"other owner": {VGName: "vg-a", VGUUID: "uuid-a", VGTags: internal.LVMVolumeGroupTag + "=lvg-b"},
			"no tag":      {VGName: "vg-a", VGUUID: "uuid-a"},
		} {
			t.Run(name, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				mc := mock_utils.NewMockCommands(ctrl)
				d := keepDiscoverer(t, mc, []internal.VGData{vg}, []internal.LVData{
					{VGName: "vg-a", VGUuid: vg.VGUUID, LVName: "tp", LVAttr: "twi-aotz--", Discards: "passdown"},
				})
				// No SetThinPoolDiscards.
				expectBacked(mc, path, internal.HoleFill{Measured: true}, nil)

				d.keepFileDevicesBacked(context.Background(), lvgs(keepLVG()))
			})
		}
	})

	// An entry removed from the spec while its Physical Volume is still in the
	// Volume Group (FileDeviceDrift) keeps serving data, so it keeps being
	// looked after — and so do the pools, even with no entry left in the spec.
	t.Run("a live Physical Volume dropped from the spec is still looked after", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mc := mock_utils.NewMockCommands(ctrl)
		d := keepDiscoverer(t, mc, []internal.VGData{ownedVGA}, []internal.LVData{
			{VGName: "vg-a", VGUuid: "uuid-a", LVName: "tp", LVAttr: "twi-aotz--", Discards: "passdown"},
		})
		lvg := keepLVG()
		lvg.Spec.FileDevices = nil

		mc.EXPECT().SetThinPoolDiscards(gomock.Any(), "vg-a", "tp", "nopassdown").Return("lvchange", nil)
		expectBacked(mc, path, internal.HoleFill{Measured: true}, nil)

		got := d.keepFileDevicesBacked(context.Background(), lvgs(lvg))
		assert.Len(t, got, 1)
	})

	t.Run("an LVMVolumeGroup being deleted is left alone", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mc := mock_utils.NewMockCommands(ctrl)
		d := keepDiscoverer(t, mc, []internal.VGData{ownedVGA}, nil)
		lvg := keepLVG()
		lvg.DeletionTimestamp = &v1.Time{Time: time.Now()}

		assert.Empty(t, d.keepFileDevicesBacked(context.Background(), lvgs(lvg)))
	})

	t.Run("nothing on this node", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mc := mock_utils.NewMockCommands(ctrl)
		d := keepDiscoverer(t, mc, []internal.VGData{ownedVGA}, []internal.LVData{
			{VGName: "vg-a", VGUuid: "uuid-a", LVName: "tp", LVAttr: "twi-aotz--", Discards: "passdown"},
		})
		lvg := keepLVG()
		lvg.Status.Nodes[0].Name = "other_node"

		assert.Empty(t, d.keepFileDevicesBacked(context.Background(), lvgs(lvg)))
	})

	// A status path that is not a backing file of this LVMVolumeGroup is not
	// opened for writing.
	t.Run("a path that is not ours is skipped", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mc := mock_utils.NewMockCommands(ctrl)
		d := keepDiscoverer(t, mc, []internal.VGData{ownedVGA}, nil)
		lvg := keepLVG()
		lvg.Status.Nodes[0].FileDevices[0].FilePath = "/var/lib/libvirt/images/vm.img"

		assert.Empty(t, d.keepFileDevicesBacked(context.Background(), lvgs(lvg)))
	})

	t.Run("holes that could not be filled are reported", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mc := mock_utils.NewMockCommands(ctrl)
		d := keepDiscoverer(t, mc, nil, nil)
		expectBacked(mc, path, internal.HoleFill{UnbackedBefore: 8 << 20, UnbackedAfter: 6 << 20, Measured: true}, errors.New("ENOSPC"))

		got := d.keepFileDevicesBacked(context.Background(), lvgs(keepLVG()))
		assert.Equal(t, []monitoring.FileDeviceBacking{{LVGName: "lvg-a", VGName: "vg-a", FileDevice: "d1", UnbackedBytes: 6 << 20}}, got)
	})

	// Holes were found and then the answer was lost: zero would read as "all
	// filled" and clear an alert. Nothing is published, the previous sample stands.
	t.Run("an answer that was not measured is not published", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mc := mock_utils.NewMockCommands(ctrl)
		d := keepDiscoverer(t, mc, nil, nil)
		expectBacked(mc, path, internal.HoleFill{UnbackedBefore: 8 << 20}, errors.New("FIEMAP: input/output error"))

		assert.Empty(t, d.keepFileDevicesBacked(context.Background(), lvgs(keepLVG())))
	})
}
