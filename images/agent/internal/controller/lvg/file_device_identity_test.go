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
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func newRecordedFileGroup(t *testing.T, r *Reconciler) (*v1alpha1.LVMVolumeGroup, string) {
	t.Helper()
	group := onDemandLVG("20Gi")
	group.Spec.Local.NodeName = r.cfg.NodeName
	group.Spec.Type = internal.Local
	group.Finalizers = []string{internal.SdsNodeConfiguratorFinalizer}
	group.Labels = map[string]string{internal.LVGMetadataNameLabelKey: group.Name}
	path := utils.BuildFileDevicePath(odDir, group.Name, "d1")
	group.Status.VGUuid = "original"
	group.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: r.cfg.NodeName, FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{
		Name: "d1", FilePath: path, LoopDevice: "/dev/loop0",
	}}}}
	group.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied}}
	require.NoError(t, r.cl.Create(t.Context(), group))
	r.sdsCache.StoreDevices([]internal.Device{{Name: "/dev/root"}}, bytes.Buffer{})
	return group, path
}

func TestFileDeviceGroupMissing(t *testing.T) {
	ctx := t.Context()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := onDemandReconciler(t, mc)
	var logs bytes.Buffer
	log, err := logger.NewLoggerToWriter(&logs, logger.InfoLevel)
	require.NoError(t, err)
	r.log = log
	group, path := newRecordedFileGroup(t, r)
	expectVGAbsentOnNode(mc)
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil).AnyTimes()
	gomock.InOrder(
		mc.EXPECT().SetupLoopDevice(gomock.Any(), path).Return("losetup", "", errors.New("no such file")).Times(2),
		mc.EXPECT().SetupLoopDevice(gomock.Any(), path).Return("losetup", "/dev/loop8", nil),
		mc.EXPECT().SetLoopDirectIO(gomock.Any(), "/dev/loop8").Return("direct", nil),
	)
	reconcile := func() {
		t.Helper()
		result, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: group})
		require.NoError(t, err)
		require.Positive(t, result.RequeueAfter)
		require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
		c := conditions.Get(group.Status.Conditions, internal.TypeVGConfigurationApplied)
		require.NotNil(t, c)
		require.Equal(t, metav1.ConditionFalse, c.Status)
		for _, want := range []string{path, r.cfg.NodeName, "original", "mount"} {
			require.Contains(t, c.Message, want)
		}
		require.Equal(t, "original", group.Status.VGUuid)
	}
	reconcile()
	version := group.ResourceVersion
	logs.Reset()
	reconcile()
	require.Equal(t, version, group.ResourceVersion)
	require.Empty(t, logs.String())
	reconcile()
}

func TestFileDeviceGroupStaleEvent(t *testing.T) {
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := onDemandReconciler(t, mc)
	group, path := newRecordedFileGroup(t, r)
	group.Status.VGUuid = ""
	group.Status.Nodes = nil
	expectVGAbsentOnNode(mc)
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil).AnyTimes()
	mc.EXPECT().SetupLoopDevice(gomock.Any(), path).Return("losetup", "", errors.New("no such file")).AnyTimes()
	mc.EXPECT().EnsureFileDeviceDirectory(gomock.Any(), odDir).Return("mkdir", nil).AnyTimes()
	mc.EXPECT().GetFileAllocatedBytes(gomock.Any(), path).Return("stat", int64(0), utils.ErrFileDeviceAbsent).AnyTimes()
	mc.EXPECT().GetFilesystemSpace(gomock.Any(), odDir).Return("stat", internal.FilesystemSpace{TotalBytes: 100 * gibibyte, AvailableBytes: 50 * gibibyte}, nil).AnyTimes()
	result, err := r.Reconcile(t.Context(), controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: group})
	require.NoError(t, err)
	require.Positive(t, result.RequeueAfter)
}

func TestFileDeviceGroupUpdateRequiresOriginalVG(t *testing.T) {
	ctx := t.Context()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := onDemandReconciler(t, mc)
	group, path := newRecordedFileGroup(t, r)
	vg := internal.VGData{VGName: group.Spec.ActualVGNameOnTheNode, VGUUID: "original", VGTags: internal.LVMTags[0]}
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	replacement := vg
	replacement.VGUUID = "replacement"
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{replacement}, "vgs", bytes.Buffer{}, nil)
	result, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: group})
	require.NoError(t, err)
	require.Positive(t, result.RequeueAfter)
	c := readAppliedCondition(t, r, group.Name)
	require.Equal(t, metav1.ConditionFalse, c.Status)
	require.Contains(t, c.Message, "replacement")
	require.Contains(t, c.Message, "original")
	require.NotContains(t, c.Message, "mount")
	require.Contains(t, c.Message, "expected UUID original")

	r.sdsCache.StoreVGs([]internal.VGData{replacement}, bytes.Buffer{})
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil).Times(2)
	after, err := r.waitForFileGroup(ctx, group)
	require.NoError(t, err)
	require.Positive(t, after)
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	after, err = r.waitForFileGroup(ctx, group)
	require.NoError(t, err)
	require.Zero(t, after)
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "/dev/loop8", nil)
	loops, _, err := r.provisionFileDevices(ctx, group, fileDeviceIssues{}, true)
	require.NoError(t, err)
	require.Equal(t, []string{"/dev/loop8"}, loops)
}

func TestFileDeviceGroupPartialRecovery(t *testing.T) {
	ctx := t.Context()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := onDemandReconciler(t, mc)
	group, path := newRecordedFileGroup(t, r)
	group.Spec.FileDevices = []v1alpha1.LVMVolumeGroupFileDeviceSpec{fileEntry("d1", "4Gi"), fileEntry("d2", "4Gi")}
	require.NoError(t, r.cl.Update(ctx, group))
	second := utils.BuildFileDevicePath(group.Spec.FileDevices[1].Directory, group.Name, "d2")
	partial := internal.VGData{VGName: group.Spec.ActualVGNameOnTheNode, VGUUID: "original", VGAttr: "wz-pn-", VGTags: internal.LVMTags[0]}
	r.sdsCache.StoreVGs([]internal.VGData{partial}, bytes.Buffer{})
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{partial}, "vgs", bytes.Buffer{}, nil)
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "/dev/loop8", nil)
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), second).Return("losetup -j", "", nil)
	mc.EXPECT().SetupLoopDevice(gomock.Any(), second).Return("losetup", "/dev/loop9", nil)
	mc.EXPECT().SetLoopDirectIO(gomock.Any(), "/dev/loop9").Return("direct", nil)
	result, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: group})
	require.NoError(t, err)
	require.Positive(t, result.RequeueAfter)
	c := readAppliedCondition(t, r, group.Name)
	require.NotContains(t, c.Message, second, "the loop was attached successfully")
	require.NotContains(t, c.Message, path)
	require.Contains(t, c.Message, "VGReady")
	require.Contains(t, c.Message, "partial")
}

func TestFileDeviceGroupPartialMessage(t *testing.T) {
	for _, missing := range []string{"file", "disk", "unknown"} {
		t.Run(missing, func(t *testing.T) {
			ctx := t.Context()
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			r := onDemandReconciler(t, mc)
			group, path := newRecordedFileGroup(t, r)
			group.Spec.FileDevices = []v1alpha1.LVMVolumeGroupFileDeviceSpec{fileEntry("d1", "4Gi"), fileEntry("d2", "4Gi")}
			group.Spec.BlockDeviceSelector = &metav1.LabelSelector{}
			require.NoError(t, r.cl.Update(ctx, group))
			second := utils.BuildFileDevicePath(odDir, group.Name, "d2")
			node := &group.Status.Nodes[0]
			node.FileDevices[0].PVUuid = "file-1"
			node.FileDevices = append(node.FileDevices, v1alpha1.LVMVolumeGroupFileDevice{Name: "d2", FilePath: second, PVUuid: "file-2"})
			node.Devices = []v1alpha1.LVMVolumeGroupDevice{{PVUuid: "disk-b"}, {PVUuid: "disk-a"}}
			require.NoError(t, r.cl.Status().Update(ctx, group))
			vg := internal.VGData{VGName: group.Spec.ActualVGNameOnTheNode, VGUUID: "original", VGAttr: "wz-pn-", VGTags: internal.LVMTags[0]}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil).Times(2)
			mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "/dev/loop8", nil).Times(2)
			pv := func(uuid string) internal.PVData {
				return internal.PVData{VGName: vg.VGName, VGUuid: vg.VGUUID, PVName: missingPVName, PVUuid: uuid}
			}
			stale := pv("disk-a")
			stale.VGUuid = "other"
			pvs := []internal.PVData{stale}
			switch missing {
			case "file":
				pvs = append(pvs, pv("file-2"))
				mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), second).Return("losetup -j", "", nil).Times(2)
				mc.EXPECT().SetupLoopDevice(gomock.Any(), second).Return("losetup", "", errors.New("no such file")).Times(2)
			case "disk":
				pvs = append(pvs, pv("disk-b"), pv("disk-a"))
				mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), second).Return("losetup -j", "/dev/loop9", nil).Times(2)
			case "unknown":
				pvs = append(pvs, pv("file-2"))
				mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), second).Return("losetup -j", "", errors.New("query failed")).Times(2)
			}

			var version string
			for range 2 {
				r.sdsCache.StorePVs(pvs, bytes.Buffer{})
				result, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: group})
				require.NoError(t, err)
				require.Positive(t, result.RequeueAfter)
				require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
				c := conditions.Get(group.Status.Conditions, internal.TypeVGConfigurationApplied)
				require.Equal(t, reasonVGNotFound, c.Reason)
				require.Contains(t, c.Message, "partial")
				require.NotContains(t, c.Message, path)
				switch missing {
				case "file":
					require.Contains(t, c.Message, second)
					require.NotContains(t, c.Message, "disk-a")
				case "disk":
					require.Contains(t, c.Message, "disk is missing")
					require.Contains(t, c.Message, "Missing Physical Volume UUIDs: disk-a, disk-b")
					require.NotContains(t, c.Message, second)
					require.NotContains(t, c.Message, "mount")
				case "unknown":
					require.Contains(t, c.Message, "VGReady")
					require.NotContains(t, c.Message, second)
					require.NotContains(t, c.Message, "mount")
				}
				if version != "" {
					require.Equal(t, version, group.ResourceVersion)
				}
				version = group.ResourceVersion
				pvs[0], pvs[len(pvs)-1] = pvs[len(pvs)-1], pvs[0]
			}
		})
	}
}

func TestFileDeviceGroupMessageLimit(t *testing.T) {
	group := onDemandLVG("20Gi")
	group.Status.VGUuid = "original"
	group.Spec.FileDevices[0].Directory = "/" + strings.Repeat("x", conditions.MaxMessageLen)
	replaced := fileGroupMessage(group, "replacement")
	require.Contains(t, replaced, "replacement")
	for _, message := range []string{
		fileGroupMessage(group, ""),
		replaced,
		partialFileGroupMessage(group, []string{group.Spec.FileDevices[0].Directory}, nil),
	} {
		require.LessOrEqual(t, len([]rune(message)), conditions.MaxMessageLen)
		require.Contains(t, message, "original")
	}
	require.Equal(t, partialFileGroupMessage(group, []string{"/a", "/b"}, nil),
		partialFileGroupMessage(group, []string{"/b", "/a", "/b"}, nil))
}

func TestFileDeviceGroupReplaced(t *testing.T) {
	ctx := t.Context()
	p, d, pass, versions := recreatedGroup(t)
	group := mustGroup(t, p.Client)
	group.Spec.FileDevices = []v1alpha1.LVMVolumeGroupFileDeviceSpec{onDemandFD("20Gi")}
	require.NoError(t, p.Client.Update(ctx, &group))
	candidate := candidateOf(t, p, "2")
	stale := group.DeepCopy()
	stale.Status.VGUuid = ""
	require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, stale, candidate))
	require.Equal(t, "1", groupStatus(t, p.Client).VGUuid)
	for range 2 {
		group = mustGroup(t, p.Client)
		kept, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, []internal.LVMVolumeGroupCandidate{candidate}, map[string]v1alpha1.LVMVolumeGroup{"one": group})
		require.NoError(t, err)
		require.Empty(t, kept)
		require.NoError(t, p.Publish(ctx, pass))
		status := groupStatus(t, p.Client)
		require.Equal(t, "1", status.VGUuid)
		c := conditions.Get(status.Conditions, internal.TypeVGReady)
		require.NotNil(t, c)
		require.Equal(t, metav1.ConditionFalse, c.Status)
		require.Contains(t, c.Message, "UUID 1")
		require.Contains(t, c.Message, "UUID 2")
		require.NotContains(t, c.Message, "mount")
		require.False(t, status.ThinPools[0].Ready)
	}
	require.Len(t, *versions, 1)
	before := mustGroup(t, p.Client)
	require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, &before, candidateOf(t, p, "1")))
	status := groupStatus(t, p.Client)
	require.Equal(t, "1", status.VGUuid)
	require.Equal(t, metav1.ConditionTrue, conditions.Get(status.Conditions, internal.TypeVGReady).Status)
}

func TestFileDeviceGroupDeletionWithLostVolume(t *testing.T) {
	ctx := t.Context()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := onDemandReconciler(t, mc)
	group, path := newRecordedFileGroup(t, r)
	volume := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "lost"}}
	volume.Spec.LVMVolumeGroupName = group.Name
	require.NoError(t, r.cl.Create(ctx, volume))
	require.NoError(t, r.cl.Delete(ctx, group))
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	expectVGAbsentOnNode(mc)
	expectNoLivePVs(mc)
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil)
	mc.EXPECT().GetLoopBackingFile(gomock.Any(), "/dev/loop0").Return("losetup", internal.LoopBackingFile{}, nil)
	mc.EXPECT().RemoveFileDevice(gomock.Any(), path).Return("rm -f", nil)
	_, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: group})
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(r.cl.Get(ctx, client.ObjectKeyFromObject(group), group)))
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(volume), volume))
}
