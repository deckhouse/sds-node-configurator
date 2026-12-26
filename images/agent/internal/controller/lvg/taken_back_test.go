/*
Copyright 2025 Flant JSC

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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// The strict mock is what says that the Volume Group itself is not touched.
func TestVGTakenBackFromTheModule(t *testing.T) {
	ctx := context.Background()
	r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
	r.sdsCache.StoreVGs([]internal.VGData{{VGName: "data-vg", VGUUID: "own", VGTags: internal.LVMVolumeGroupTag + "=lvg"}}, bytes.Buffer{})

	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "lvg", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "data-vg",
			Type:                  internal.Local,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName},
			BlockDeviceSelector:   &v1.LabelSelector{MatchLabels: map[string]string{"a": "b"}},
		},
	}
	require.NoError(t, r.cl.Create(ctx, lvg))
	lvg.Status.VGUuid = "own"
	require.NoError(t, r.cl.Status().Update(ctx, lvg))
	llv := &v1alpha1.LVMLogicalVolume{ObjectMeta: v1.ObjectMeta{Name: "volume"}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "lvg"}}
	require.NoError(t, r.cl.Create(ctx, llv))

	reconcile := func() (controller.Result, string) {
		t.Helper()
		current := &v1alpha1.LVMVolumeGroup{}
		require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), current))
		result, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: current})
		require.NoError(t, err)
		if err := r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), current); err != nil {
			require.True(t, apierrors.IsNotFound(err), "got %v", err)
			return result, "deleted"
		}
		applied := conditions.Get(current.Status.Conditions, internal.TypeVGConfigurationApplied)
		require.NotNil(t, applied)
		return result, applied.Message
	}

	result, message := reconcile()
	assert.NotZero(t, result.RequeueAfter, "the tag can be returned")
	assert.Contains(t, message, "Delete the LVMVolumeGroup lvg")

	require.NoError(t, r.cl.Delete(ctx, lvg))
	result, message = reconcile()
	assert.NotZero(t, result.RequeueAfter)
	assert.Contains(t, message, "1 LVMLogicalVolumes are still on it (volume)")

	require.NoError(t, r.cl.Delete(ctx, llv))
	_, message = reconcile()
	assert.Equal(t, "deleted", message)
}

func TestVGTakenBackNeedsTheVGTheResourceServed(t *testing.T) {
	lvg := func(uuid string) *v1alpha1.LVMVolumeGroup {
		return &v1alpha1.LVMVolumeGroup{
			Spec:   v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg"},
			Status: v1alpha1.LVMVolumeGroupStatus{VGUuid: uuid},
		}
	}
	vg := func(tags string) []internal.VGData {
		return []internal.VGData{{VGName: "vg", VGUUID: "own", VGTags: tags}}
	}

	assert.True(t, utils.VGTakenBack(lvg("own"), vg("")))
	assert.False(t, utils.VGTakenBack(lvg("own"), vg("a,"+internal.LVMTags[0])))
	assert.True(t, utils.VGTakenBack(lvg("own"), vg("x-"+internal.LVMTags[0])), "a tag that only contains it")
	assert.False(t, utils.VGTakenBack(lvg(""), vg("")), "it never had the tag")
	assert.False(t, utils.VGTakenBack(lvg("other"), vg("")), "another Volume Group")
	assert.False(t, utils.VGTakenBack(lvg("own"), nil))
}

// The cache still has the tag, and the volumes are not in the cache of the client yet.
func TestVGTakenBackSinceTheLastScanIsNotRemoved(t *testing.T) {
	ctx := context.Background()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	name := internal.LVMVolumeGroupTag + "=lvg"
	r.sdsCache.StoreVGs([]internal.VGData{{VGName: "data-vg", VGUUID: "own", VGTags: internal.LVMTags[0] + "," + name}}, bytes.Buffer{})
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "lvg", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "data-vg",
			Type:                  internal.Local,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName},
		},
	}
	require.NoError(t, r.cl.Create(ctx, lvg))
	lvg.Status.VGUuid = "own"
	require.NoError(t, r.cl.Status().Update(ctx, lvg))
	api := test_utils.NewFakeClient()
	llv := &v1alpha1.LVMLogicalVolume{ObjectMeta: v1.ObjectMeta{Name: "volume"}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "lvg"}}
	require.NoError(t, api.Create(ctx, llv))
	r.apiReader = api

	mc.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, errors.New("lvm does not answer"))
	requeue, err := r.reconcileLVGDeleteFunc(ctx, lvg)
	require.ErrorContains(t, err, "until its tags can be read")
	assert.True(t, requeue)

	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{{VGName: "data-vg", VGUUID: "own", VGTags: name}}, "vgs", bytes.Buffer{}, nil).Times(2)
	requeue, err = r.reconcileLVGDeleteFunc(ctx, lvg)
	require.NoError(t, err)
	assert.True(t, requeue, "held by the volume")

	require.NoError(t, api.Delete(ctx, llv))
	requeue, err = r.reconcileLVGDeleteFunc(ctx, lvg)
	require.NoError(t, err)
	assert.False(t, requeue)
	assert.True(t, apierrors.IsNotFound(r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg)))
}

// The cache has the group of the resource, and another one has its name by now.
func TestVGReplacedSinceTheLastScanIsNotRemoved(t *testing.T) {
	name := internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "="
	for what, live := range map[string]internal.VGData{
		"another group": {VGName: "data-vg", VGUUID: "other", VGTags: name + "lvg"},
		"another owner": {VGName: "data-vg", VGUUID: "own", VGTags: name + "lvg-2"},
	} {
		t.Run(what, func(t *testing.T) {
			ctx := context.Background()
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			r := reconcilerWithMockedCommands(t, mc)
			r.sdsCache.StoreVGs([]internal.VGData{{VGName: "data-vg", VGUUID: "own", VGTags: name + "lvg"}}, bytes.Buffer{})
			lvg := &v1alpha1.LVMVolumeGroup{
				ObjectMeta: v1.ObjectMeta{Name: "lvg", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
				Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "data-vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}},
			}
			require.NoError(t, r.cl.Create(ctx, lvg))
			lvg.Status.VGUuid = "own"
			require.NoError(t, r.cl.Status().Update(ctx, lvg))
			mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{live}, "vgs", bytes.Buffer{}, nil)

			requeue, err := r.reconcileLVGDeleteFunc(ctx, lvg)
			require.NoError(t, err)
			assert.False(t, requeue)
			assert.True(t, apierrors.IsNotFound(r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg)))
		})
	}
}

// Every write of the status of an LVMVolumeGroup being deleted wakes the agent.
func TestDeletionThatWaitsWritesTheStatusOnce(t *testing.T) {
	const file = "/var/lib/deckhouse/sds/file-devices/sds-lvg.d1.img"
	tag := internal.LVMVolumeGroupTag + "=lvg"
	for what, tc := range map[string]struct {
		cachedTags string
		lvm        func(mc *mock_utils.MockCommands)
	}{
		"a file device that is only in the status": {cachedTags: tag, lvm: func(mc *mock_utils.MockCommands) {
			mc.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, errors.New("lvm does not answer")).AnyTimes()
			mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), gomock.Any()).Return("losetup", "", errors.New("losetup failed")).AnyTimes()
			mc.EXPECT().GetLoopBackingFile(gomock.Any(), gomock.Any()).Return("losetup", internal.LoopBackingFile{}, errors.New("losetup failed")).AnyTimes()
		}},
		"a scan that does not end": {cachedTags: internal.LVMTags[0] + "," + tag, lvm: func(mc *mock_utils.MockCommands) {
			age := 0
			mc.EXPECT().GetAllVGs(gomock.Any()).DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
				age++
				return nil, "vgs", bytes.Buffer{}, fmt.Errorf("%w: started %ds ago", utils.ErrScanStillRunning, age)
			}).AnyTimes()
		}},
	} {
		t.Run(what, func(t *testing.T) {
			ctx := context.Background()
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			r := reconcilerWithMockedCommands(t, mc)
			r.sdsCache.StoreVGs([]internal.VGData{{VGName: "data-vg", VGUUID: "own", VGTags: tc.cachedTags}}, bytes.Buffer{})
			lvg := &v1alpha1.LVMVolumeGroup{
				ObjectMeta: v1.ObjectMeta{Name: "lvg", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
				Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "data-vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}},
			}
			require.NoError(t, r.cl.Create(ctx, lvg))
			lvg.Status.VGUuid = "own"
			lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: r.cfg.NodeName, FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{FilePath: file, LoopDevice: "/dev/loop7"}}}}
			require.NoError(t, r.cl.Status().Update(ctx, lvg))
			tc.lvm(mc)

			var versions []string
			for range 3 {
				_, err := r.reconcileLVGDeleteFunc(ctx, lvg)
				require.Error(t, err)
				require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg))
				versions = append(versions, lvg.ResourceVersion)
			}
			assert.Equal(t, versions[0], versions[1])
			assert.Equal(t, versions[1], versions[2])
		})
	}
}
