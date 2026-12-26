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
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const slDir = "/var/lib/deckhouse/sds/file-devices"

func slEntry(sizeLimit string) v1alpha1.LVMVolumeGroupFileDeviceSpec {
	return v1alpha1.LVMVolumeGroupFileDeviceSpec{Name: "d1", Directory: slDir, SizeLimit: sizeLimit, Allocation: "Preallocated"}
}

func slLVG(fd v1alpha1.LVMVolumeGroupFileDeviceSpec, pvSize string) *v1alpha1.LVMVolumeGroup {
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "vg-a"},
		Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg-a-on-node", FileDevices: []v1alpha1.LVMVolumeGroupFileDeviceSpec{fd}},
	}
	if pvSize != "" {
		lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{
			Name: "test_node",
			FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{
				Name:       "d1",
				FilePath:   utils.BuildFileDevicePath(slDir, "vg-a", "d1"),
				LoopDevice: "/dev/loop0",
				Size:       resource.MustParse(pvSize),
			}},
		}}
	}
	return lvg
}

func fsOf(total int64) internal.FilesystemSpace {
	return internal.FilesystemSpace{TotalBytes: total, AvailableBytes: total}
}

const gibibyte = int64(1) << 30

func TestValidateFileDevices_SizeLimit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		lvg    *v1alpha1.LVMVolumeGroup
		fs     func(mc *mock_utils.MockCommands)
		reason string // "" means valid
		total  int64
	}{
		{
			name:  "absolute",
			lvg:   slLVG(slEntry("200Gi"), ""),
			total: 200 * gibibyte,
		},
		{
			name: "share of the filesystem",
			lvg:  slLVG(slEntry("40%"), ""),
			fs: func(mc *mock_utils.MockCommands) {
				mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{TotalBytes: 100 * gibibyte, AvailableBytes: 100 * gibibyte, ID: "fs"}, nil).AnyTimes()
			},
			total: 40 * gibibyte,
		},
		{
			// A fresh node: the directory is created when the first entry is
			// provisioned, so the filesystem is measured through its parent.
			name: "directory not there yet: measured through its parent",
			lvg:  slLVG(slEntry("40%"), ""),
			fs: func(mc *mock_utils.MockCommands) {
				mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{}, fmt.Errorf("absent: %w", fs.ErrNotExist)).AnyTimes()
				mc.EXPECT().GetFilesystemInfo(gomock.Any(), "/var/lib/deckhouse/sds").Return(internal.FilesystemInfo{TotalBytes: 100 * gibibyte, AvailableBytes: 100 * gibibyte, ID: "fs"}, nil).AnyTimes()
			},
			total: 40 * gibibyte,
		},
		{
			name: "a share of a small filesystem below the minimum",
			lvg:  slLVG(slEntry("1%"), ""),
			fs: func(mc *mock_utils.MockCommands) {
				mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{TotalBytes: 50 * gibibyte, AvailableBytes: 50 * gibibyte, ID: "fs"}, nil).AnyTimes()
			},
			reason: "less than the minimum",
		},
		{
			// sizeLimit moved from 400Gi to 10% of a 1Ti filesystem: less than
			// the file device already is.
			name: "a share below the file device already on the node",
			lvg:  slLVG(slEntry("10%"), "399Gi"),
			fs: func(mc *mock_utils.MockCommands) {
				mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{TotalBytes: 1024 * gibibyte, AvailableBytes: 1024 * gibibyte, ID: "fs"}, nil).AnyTimes()
			},
			reason: "file devices do not shrink",
		},
		{
			// The status records the path losetup canonicalized; the spec names a
			// symlinked directory. Same backing file, so still a shrink.
			name: "a share below the file device, directory through a symlink",
			lvg: func() *v1alpha1.LVMVolumeGroup {
				l := slLVG(slEntry("10%"), "399Gi")
				l.Status.Nodes[0].FileDevices[0].FilePath = utils.BuildFileDevicePath("/mnt/disk/real", "vg-a", "d1")
				return l
			}(),
			fs: func(mc *mock_utils.MockCommands) {
				mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{TotalBytes: 1024 * gibibyte, AvailableBytes: 1024 * gibibyte, ID: "fs"}, nil).AnyTimes()
			},
			reason: "file devices do not shrink",
		},
		{
			name: "the filesystem cannot be measured",
			lvg:  slLVG(slEntry("40%"), ""),
			fs: func(mc *mock_utils.MockCommands) {
				mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{}, errors.New("EIO")).AnyTimes()
				// No call for the parent: an I/O error is not absence, and the
				// parent may be another, larger filesystem.
			},
			reason: "unable to measure the filesystem",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mc := mock_utils.NewMockCommands(ctrl)
			if tc.fs != nil {
				tc.fs(mc)
			}
			r := reconcilerWithMockedCommands(t, mc)

			var reason strings.Builder
			total := resource.MustParse("0")
			invalid := r.validateFileDevices(context.Background(), tc.lvg, &reason, &total)
			if tc.reason != "" {
				assert.Contains(t, invalid, "d1")
				assert.Contains(t, reason.String(), tc.reason)
				return
			}
			assert.Empty(t, invalid)
			assert.Empty(t, reason.String())
			assert.Equal(t, tc.total, total.Value())
		})
	}
}

// A share follows the filesystem: enlarged from 100Gi to 200Gi, 40% comes to
// 80Gi, and the file device grows to it.
func TestGrowFileDevicesIfNeeded_ShareFollowsTheFilesystem(t *testing.T) {
	ctrl := gomock.NewController(t)
	mc := mock_utils.NewMockCommands(ctrl)
	r := reconcilerWithMockedCommands(t, mc)
	path := utils.BuildFileDevicePath(slDir, "vg-a", "d1")

	mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{TotalBytes: 200 * gibibyte, AvailableBytes: 200 * gibibyte, ID: "fs"}, nil).AnyTimes()
	mc.EXPECT().GetFilesystemSpace(gomock.Any(), slDir).Return("stat -f", fsOf(200*gibibyte), nil).AnyTimes()
	gomock.InOrder(
		mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "/dev/loop0", nil),
		mc.EXPECT().GetFileUsage(gomock.Any(), path).Return("stat", internal.FileUsage{Length: 40 * gibibyte, AllocatedBytes: 40 * gibibyte}, nil),
		mc.EXPECT().AllocateFileRange(gomock.Any(), path, 40*gibibyte, 40*gibibyte).Return("fallocate -o -l", nil),
		mc.EXPECT().SetLoopCapacity(gomock.Any(), "/dev/loop0").Return("losetup -c", nil),
		mc.EXPECT().ResizePV(gomock.Any(), gomock.Any(), "/dev/loop0").Return("pvresize", nil),
	)

	assert.NoError(t, r.growFileDevicesIfNeeded(context.Background(),
		slLVG(slEntry("40%"), "40956Mi"), growVG(), fileDeviceIssues{}))
}

// A new entry with a share is created at the size the share comes to.
func TestProvisionFileDevices_ShareSizesTheNewFile(t *testing.T) {
	ctrl := gomock.NewController(t)
	mc := mock_utils.NewMockCommands(ctrl)
	r := reconcilerWithMockedCommands(t, mc)
	fd := slEntry("25%")
	path := utils.BuildFileDevicePath(slDir, "vg-a", "d1")

	mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{TotalBytes: 100 * gibibyte, AvailableBytes: 100 * gibibyte, ID: "fs"}, nil).AnyTimes()
	mc.EXPECT().GetFilesystemSpace(gomock.Any(), slDir).Return("stat -f", fsOf(100*gibibyte), nil).AnyTimes()
	gomock.InOrder(
		mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil),
		mc.EXPECT().EnsureFileDeviceDirectory(gomock.Any(), slDir).Return("mkdir -p", nil),
		mc.EXPECT().GetFileAllocatedBytes(gomock.Any(), path).Return("stat", int64(0), utils.ErrFileDeviceAbsent),
		mc.EXPECT().CreateFileDevice(gomock.Any(), path, 25*gibibyte).Return("fallocate", nil),
		mc.EXPECT().SetupLoopDevice(gomock.Any(), path).Return("losetup --find", "/dev/loop2", nil),
		mc.EXPECT().SetLoopDirectIO(gomock.Any(), "/dev/loop2").Return("losetup --direct-io=on", nil),
	)

	loops, _, err := r.provisionFileDevices(context.Background(), slLVG(fd, ""), fileDeviceIssues{}, false)
	assert.NoError(t, err)
	assert.Equal(t, []string{"/dev/loop2"}, loops)
}
