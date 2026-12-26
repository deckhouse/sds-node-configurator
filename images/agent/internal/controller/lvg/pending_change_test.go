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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// The Volume Group is not in the cache, and without the wait the resource would be
// let go while vgcreate is about to make one.
func TestReconcileHoldsTheDeletionWhileAChangeIsUnfinished(t *testing.T) {
	ctx := context.Background()
	const vgName = "pending-vg"
	r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "lvg", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: vgName,
			Type:                  internal.Local,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "test_node"},
		},
	}
	require.NoError(t, r.cl.Create(ctx, lvg))
	require.NoError(t, r.cl.Delete(ctx, lvg))
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg))
	finish, confirm := utils.AbandonLVMChangeForTest("vgcreate", vgName)
	defer func() { finish(); confirm() }()

	res, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: lvg})
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)

	got := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), got))
	assert.Contains(t, got.Finalizers, internal.SdsNodeConfiguratorFinalizer)
	applied := conditions.Get(got.Status.Conditions, internal.TypeVGConfigurationApplied)
	require.NotNil(t, applied)
	assert.Equal(t, internal.ReasonTerminating, applied.Reason)
	assert.Contains(t, applied.Message, "vgcreate is left to end by itself")
}

func TestLabelsAreWipedAfterAnUnfinishedVGRemove(t *testing.T) {
	ctx := context.Background()
	const vgName = "removed-vg"
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	vgs := []internal.VGData{{VGName: vgName, VGUUID: "vg-uuid"}}
	r.sdsCache.StoreVGs(vgs, bytes.Buffer{})
	mc.EXPECT().GetAllVGs(gomock.Any()).Return(vgs, "vgs", bytes.Buffer{}, nil)
	r.sdsCache.StorePVs([]internal.PVData{
		{PVName: "/dev/sda", PVUuid: "a", VGName: vgName},
		{PVName: "/dev/sdb", PVUuid: "b", VGName: vgName},
		{PVName: "/dev/sdc", PVUuid: "c"},
	}, bytes.Buffer{})
	mc.EXPECT().RemoveVG(vgName).Return("vgremove", utils.ErrLVMChangePending)
	require.ErrorIs(t, r.deleteVGIfExist(ctx, vgName), utils.ErrLVMChangePending)

	// /dev/sdb was given to another Volume Group meanwhile.
	r.sdsCache.StorePVs([]internal.PVData{
		{PVName: "/dev/sda", PVUuid: "a"},
		{PVName: "/dev/sdb", PVUuid: "b", VGName: "other"},
		{PVName: "/dev/sdc", PVUuid: "c"},
	}, bytes.Buffer{})
	mc.EXPECT().RemovePV(vgName, []string{"/dev/sda"}).Return("pvremove", nil)
	mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sda"}).Return("udevadm", nil)
	require.NoError(t, r.wipeFreedPVs(ctx, vgName))
	require.NoError(t, r.wipeFreedPVs(ctx, vgName), "once is enough")
}

// pvremove itself is left running.
func TestUdevReadsTheDisksAgainAfterAnUnfinishedPVRemove(t *testing.T) {
	ctx := context.Background()
	const vgName, disk = "wiped-vg", "/dev/wiped"
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	vgs := []internal.VGData{{VGName: vgName, VGUUID: "vg-uuid"}}
	r.sdsCache.StoreVGs(vgs, bytes.Buffer{})
	mc.EXPECT().GetAllVGs(gomock.Any()).Return(vgs, "vgs", bytes.Buffer{}, nil)
	r.sdsCache.StorePVs([]internal.PVData{{PVName: disk, PVUuid: "a", VGName: vgName}}, bytes.Buffer{})
	mc.EXPECT().RemoveVG(vgName).Return("vgremove", nil)
	mc.EXPECT().RemovePV(vgName, []string{disk}).Return("pvremove", utils.ErrLVMChangePending)
	require.ErrorIs(t, r.deleteVGIfExist(ctx, vgName), utils.ErrLVMChangePending)

	lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: v1.ObjectMeta{Name: "lvg"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: vgName}}
	require.NoError(t, r.cl.Create(ctx, lvg))
	finish, confirm := utils.AbandonLVMChangeForTest("pvremove", vgName)
	waiting, err := r.waitForPendingChange(ctx, lvg)
	require.NoError(t, err)
	assert.True(t, waiting)

	finish()
	confirm()
	r.sdsCache.StorePVs(nil, bytes.Buffer{})
	mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{disk}).Return("udevadm", nil)
	waiting, err = r.waitForPendingChange(ctx, lvg)
	require.NoError(t, err)
	assert.False(t, waiting)
}

// pvremove takes all the disks of the Volume Group and fails if one of them does.
func TestUdevReadsTheDisksAgainAfterAFailedPVRemove(t *testing.T) {
	ctx := context.Background()
	const vgName = "partly-wiped-vg"
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	vgs := []internal.VGData{{VGName: vgName, VGUUID: "vg-uuid"}}
	r.sdsCache.StoreVGs(vgs, bytes.Buffer{})
	r.sdsCache.StorePVs([]internal.PVData{
		{PVName: "/dev/sda", PVUuid: "a", VGName: vgName},
		{PVName: "/dev/sdb", PVUuid: "b", VGName: vgName},
	}, bytes.Buffer{})
	disks := []string{"/dev/sda", "/dev/sdb"}
	failure := errors.New("/dev/sdb: device busy")
	gomock.InOrder(
		mc.EXPECT().GetAllVGs(gomock.Any()).Return(vgs, "vgs", bytes.Buffer{}, nil),
		mc.EXPECT().RemoveVG(vgName).Return("vgremove", nil),
		mc.EXPECT().RemovePV(vgName, disks).Return("pvremove", failure),
		// A disk that is gone does not take the others with it.
		mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sda"}).Return("udevadm", errors.New("no such device")),
		mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil),
	)
	require.ErrorIs(t, r.deleteVGIfExist(ctx, vgName), failure)
}

func TestARepeatedWipeKeepsTrackOfEveryDisk(t *testing.T) {
	ctx := context.Background()
	const vgName = "retried-vg"
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	r.rememberFreedPVs(vgName, []internal.PVData{
		{PVName: "/dev/sda", PVUuid: "a", VGName: vgName},
		{PVName: "/dev/sdb", PVUuid: "b", VGName: vgName},
		{PVName: "/dev/sdc", PVUuid: "c", VGName: vgName},
	})
	failure := errors.New("/dev/sdc: device busy")

	// /dev/sda is wiped already, /dev/sdb is wiped by the pvremove that fails.
	r.sdsCache.StorePVs([]internal.PVData{{PVName: "/dev/sdb", PVUuid: "b"}, {PVName: "/dev/sdc", PVUuid: "c"}}, bytes.Buffer{})
	gomock.InOrder(
		mc.EXPECT().RemovePV(vgName, []string{"/dev/sdb", "/dev/sdc"}).Return("pvremove", failure),
		mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sda"}).Return("udevadm", errors.New("no such device")),
		mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil),
		mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdc"}).Return("udevadm", nil),
	)
	require.ErrorIs(t, r.wipeFreedPVs(ctx, vgName), failure)

	// The next pvremove is left running: it still has /dev/sdc to itself.
	r.sdsCache.StorePVs([]internal.PVData{{PVName: "/dev/sdc", PVUuid: "c"}}, bytes.Buffer{})
	gomock.InOrder(
		mc.EXPECT().RemovePV(vgName, []string{"/dev/sdc"}).Return("pvremove", utils.ErrLVMChangePending),
		mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil),
	)
	require.ErrorIs(t, r.wipeFreedPVs(ctx, vgName), utils.ErrLVMChangePending)

	r.sdsCache.StorePVs(nil, bytes.Buffer{})
	mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdc"}).Return("udevadm", nil)
	require.NoError(t, r.wipeFreedPVs(ctx, vgName))
	require.NoError(t, r.wipeFreedPVs(ctx, vgName), "once is enough")
}

func TestARefusedReduceKeepsTheDisksOfTheUnfinishedOne(t *testing.T) {
	ctx := context.Background()
	const vgName = "reduced-vg"
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	mc.EXPECT().ReduceVG(gomock.Any(), vgName, gomock.Any()).Return("vgreduce", utils.ErrLVMChangePending).Times(2)
	for _, id := range []string{"a", "b"} {
		require.ErrorIs(t, r.reducePV(ctx, vgName, internal.PVData{PVName: "/dev/" + id, PVUuid: id}), utils.ErrLVMChangePending)
	}

	r.sdsCache.StorePVs([]internal.PVData{{PVName: "/dev/a", PVUuid: "a"}, {PVName: "/dev/b", PVUuid: "b", VGName: vgName}}, bytes.Buffer{})
	mc.EXPECT().RemovePV(vgName, []string{"/dev/a"}).Return("pvremove", nil)
	mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/a"}).Return("udevadm", nil)
	require.NoError(t, r.wipeFreedPVs(ctx, vgName))
}

func TestTheOwnerTagIsReplacedInOneCommand(t *testing.T) {
	ctx := context.Background()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	tag := internal.LVMVolumeGroupTag + "="
	mc.EXPECT().VGChangeReplaceTag(gomock.Any(), "vg", tag+"old", tag+"new").Return("vgchange", nil)
	updated, err := r.updateVGTagIfNeeded(ctx, &v1alpha1.LVMVolumeGroup{ObjectMeta: v1.ObjectMeta{Name: "new"}}, internal.VGData{VGName: "vg", VGTags: internal.LVMTags[0] + "," + tag + "old"})
	require.NoError(t, err)
	assert.True(t, updated)
}
