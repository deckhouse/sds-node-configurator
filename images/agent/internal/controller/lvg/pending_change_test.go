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
	f := newDeletePVsFixture(t)
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Return("vgremove", utils.ErrLVMChangePending)
	require.ErrorIs(t, f.r.deleteVGIfExist(t.Context(), f.lvg), utils.ErrLVMChangePending)
	f.removeVG()
	f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", nil)
	f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
	assert.Zero(t, f.reconcile(t).RequeueAfter)
}

// pvremove itself is left running.
func TestUdevReadsTheDisksAgainAfterAnUnfinishedPVRemove(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) { f.removeVG() }).Return("vgremove", nil)
	f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", utils.ErrLVMChangePending)
	require.ErrorIs(t, f.r.deleteVGIfExist(t.Context(), f.lvg), utils.ErrLVMChangePending)
	finish, confirm := utils.AbandonLVMChangeForTest("pvremove", thinPoolTestVG)
	assert.Positive(t, f.reconcile(t).RequeueAfter)
	finish()
	confirm()
	f.pvs = nil
	f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
	assert.Zero(t, f.reconcile(t).RequeueAfter)
}

func TestARepeatedWipeKeepsTrackOfEveryDisk(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.pvs = append(f.pvs, internal.PVData{PVName: "/dev/sda", PVUuid: "a", VGName: thinPoolTestVG, VGUuid: "vg-uuid"})
	bd := &v1alpha1.BlockDevice{ObjectMeta: v1.ObjectMeta{Name: "bd-a"}, Status: v1alpha1.BlockDeviceStatus{
		NodeName: "test_node", Path: "/dev/sda", PVUuid: "a", FsType: internal.LVMFSType,
	}}
	require.NoError(t, f.r.cl.Create(t.Context(), bd))
	failure := errors.New("/dev/sdb: device busy")
	gomock.InOrder(
		f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) {
			f.removeVG()
			f.pvs = append(f.pvs, internal.PVData{PVName: "/dev/sda", PVUuid: "a"})
		}).Return("vgremove", nil),
		f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", failure),
		f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", errors.New("no such device")),
		f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sda"}).Return("pvremove", nil),
		f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sda"}).Return("udevadm", nil),
	)
	require.ErrorIs(t, f.r.deleteVGIfExist(t.Context(), f.lvg), failure)
	require.Len(t, f.lvg.Status.ReleasingPhysicalVolumes, 1)
	assert.Equal(t, "b", f.lvg.Status.ReleasingPhysicalVolumes[0].PVUuid)
	f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", utils.ErrLVMChangePending)
	assert.Positive(t, f.reconcile(t).RequeueAfter)
	f.pvs = nil
	f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
	assert.Zero(t, f.reconcile(t).RequeueAfter)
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
