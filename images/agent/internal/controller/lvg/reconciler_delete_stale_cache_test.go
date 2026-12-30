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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type staleCacheFixture struct {
	r    *Reconciler
	mc   *mock_utils.MockCommands
	cl   client.WithWatch
	lvg  *v1alpha1.LVMVolumeGroup
	path string
}

func newStaleCacheFixture(t *testing.T) *staleCacheFixture {
	t.Helper()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	f := &staleCacheFixture{r: r, mc: mc, cl: r.cl.(client.WithWatch), lvg: deletingFileBackedLVG(t, r.cl)}
	f.path = utils.BuildFileDevicePath("/data", f.lvg.Name, "d10g")
	f.scan()
	return f
}

// scan is what a scan taken before the vgremove stores.
func (f *staleCacheFixture) scan() {
	f.r.sdsCache.StoreVGs([]internal.VGData{{VGName: "data-vg", VGUUID: "vg-uuid"}}, bytes.Buffer{})
	f.r.sdsCache.StorePVs([]internal.PVData{{PVName: "/dev/loop3", VGName: "data-vg", VGUuid: "vg-uuid"}}, bytes.Buffer{})
}

func (f *staleCacheFixture) expectTeardown() {
	orphan := []internal.PVData{{PVName: "/dev/loop3", PVUuid: "loop-pv"}}
	gomock.InOrder(
		f.mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{{VGName: "data-vg", VGUUID: "vg-uuid"}}, "vgs", bytes.Buffer{}, nil),
		f.mc.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/loop3", PVUuid: "loop-pv", VGName: "data-vg", VGUuid: "vg-uuid"}}, "pvs", bytes.Buffer{}, nil),
		f.mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{{VGName: "data-vg", VGUUID: "vg-uuid"}}, "vgs", bytes.Buffer{}, nil),
		f.mc.EXPECT().RemoveVG("data-vg").Return("vgremove", nil),
		f.mc.EXPECT().GetAllPVs(gomock.Any()).Return(orphan, "pvs", bytes.Buffer{}, nil),
		f.mc.EXPECT().GetLoopBackingFile(gomock.Any(), "/dev/loop3").Return("losetup", internal.LoopBackingFile{Path: f.path}, nil),
		f.mc.EXPECT().GetAllPVs(gomock.Any()).Return(orphan, "pvs", bytes.Buffer{}, nil),
		f.mc.EXPECT().RemovePV("data-vg", []string{"/dev/loop3"}).Return("pvremove", nil),
		f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/loop3"}).Return("udevadm trigger", nil),
		f.mc.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, nil),
		f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), f.path).Return("losetup -j", "/dev/loop3", nil),
		f.mc.EXPECT().DetachLoopDevice(gomock.Any(), "/dev/loop3").Return("losetup -d", nil),
		f.mc.EXPECT().RemoveFileDevice(gomock.Any(), f.path).Return("rm -f", nil),
	)
}

// interceptUpdate makes the finalizer updates go through update first.
func (f *staleCacheFixture) interceptUpdate(update func(attempt int, obj client.Object) error) {
	attempts := 0
	f.r.cl = interceptor.NewClient(f.cl, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			attempts++
			if err := update(attempts, obj); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
	})
}

func (f *staleCacheFixture) stored(t *testing.T) (*v1alpha1.LVMVolumeGroup, error) {
	t.Helper()
	got := &v1alpha1.LVMVolumeGroup{}
	return got, f.cl.Get(context.Background(), client.ObjectKeyFromObject(f.lvg), got)
}

func conflict(name string) error {
	return apierrors.NewConflict(schema.GroupResource{Group: "storage.deckhouse.io", Resource: "lvmvolumegroups"}, name, errors.New("the object has been modified"))
}

func TestDeleteReleasesTheFinalizerAfterAConflictInTheSamePass(t *testing.T) {
	ctx := context.Background()
	f := newStaleCacheFixture(t)
	f.expectTeardown()

	f.interceptUpdate(func(attempt int, _ client.Object) error {
		if attempt > 1 {
			return nil
		}
		// Another writer changes the resource after the reconciler has read it, so
		// the update is refused by the server itself.
		other, err := f.stored(t)
		require.NoError(t, err)
		other.Annotations = map[string]string{"written-by": "somebody"}
		return f.cl.Update(ctx, other)
	})

	requeue, err := f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
	require.NoError(t, err)
	assert.False(t, requeue)
	_, err = f.stored(t)
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

// The strict mock is the assertion: vgremove, pvremove and losetup run once.
func TestDeleteDoesNotRemoveTheVGAgainWhenTheFinalizerStays(t *testing.T) {
	ctx := context.Background()
	f := newStaleCacheFixture(t)
	f.expectTeardown()
	expectNoLivePVs(f.mc)
	expectVGAbsentOnNode(f.mc)

	f.interceptUpdate(func(int, client.Object) error { return errors.New("the API server is away") })
	requeue, err := f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
	require.NoError(t, err)
	assert.True(t, requeue)

	f.r.cl = f.cl
	lvg, err := f.stored(t)
	require.NoError(t, err)
	require.Contains(t, lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer)

	f.mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), f.path).Return("losetup -j", "", nil)
	f.mc.EXPECT().RemoveFileDevice(gomock.Any(), f.path).Return("rm -f", nil)
	_, err = f.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: lvg})
	require.NoError(t, err)
	_, err = f.stored(t)
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

// vgremove takes a name, so it must not run on the word of the cache.
func TestDeleteWhenAScanBringsTheRemovedVGBack(t *testing.T) {
	ctx := context.Background()

	for name, answer := range map[string]struct {
		vgs []internal.VGData
		err error
	}{
		"the VG is gone":              {},
		"another VG has its name now": {vgs: []internal.VGData{{VGName: "data-vg", VGUUID: "another"}}},
		"LVM cannot be queried":       {err: errors.New("lvm unavailable")},
	} {
		t.Run(name, func(t *testing.T) {
			f := newStaleCacheFixture(t)
			f.mc.EXPECT().GetAllVGs(gomock.Any()).Return(answer.vgs, "vgs", bytes.Buffer{}, answer.err)

			_, err := f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
			require.Error(t, err)
			lvg, err := f.stored(t)
			require.NoError(t, err)
			assert.Contains(t, lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer)
		})
	}
}

func TestFinalizerIsNotRemovedFromAResourceChangedMeanwhile(t *testing.T) {
	ctx := context.Background()

	t.Run("another spec", func(t *testing.T) {
		f := newStaleCacheFixture(t)
		fresh := f.lvg.DeepCopy()
		fresh.Generation++
		f.r.apiReader = readerOf(f.cl, fresh)
		f.interceptUpdate(func(int, client.Object) error { return conflict(f.lvg.Name) })

		removed, err := f.r.removeLVGFinalizerIfExist(ctx, f.lvg)
		require.ErrorContains(t, err, "was changed during its deletion")
		assert.False(t, removed)
	})

	t.Run("a new resource of the same name", func(t *testing.T) {
		f := newStaleCacheFixture(t)
		fresh := f.lvg.DeepCopy()
		fresh.UID = "another"
		f.r.apiReader = readerOf(f.cl, fresh)
		f.interceptUpdate(func(attempt int, _ client.Object) error {
			assert.Equal(t, 1, attempt)
			return conflict(f.lvg.Name)
		})

		removed, err := f.r.removeLVGFinalizerIfExist(ctx, f.lvg)
		require.NoError(t, err)
		assert.False(t, removed)
	})
}

func readerOf(cl client.WithWatch, lvg *v1alpha1.LVMVolumeGroup) client.Reader {
	return interceptor.NewClient(cl, interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			lvg.DeepCopyInto(obj.(*v1alpha1.LVMVolumeGroup))
			return nil
		},
	})
}

// The loop in the status is what an earlier pass has detached. Its file goes too.
func TestCleanupFileDevicesRemovesTheFileOfADetachedLoop(t *testing.T) {
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	expectNoLivePVs(mc)

	path := utils.BuildFileDevicePath("/data", "vg-a", "d10g")
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "vg-a"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "data-vg",
			FileDevices:           []v1alpha1.LVMVolumeGroupFileDeviceSpec{{Name: "d10g", Directory: "/data", Size: resource.MustParse("10Gi")}},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{Nodes: []v1alpha1.LVMVolumeGroupNode{{
			Name:        "test_node",
			FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{Name: "d10g", FilePath: path, LoopDevice: "/dev/loop3"}},
		}}},
	}

	gomock.InOrder(
		mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil),
		mc.EXPECT().GetLoopBackingFile(gomock.Any(), "/dev/loop3").Return("losetup", internal.LoopBackingFile{}, nil),
		mc.EXPECT().RemoveFileDevice(gomock.Any(), path).Return("rm -f", nil),
	)
	assert.NoError(t, r.cleanupFileDevices(context.Background(), lvg))
}

// losetup prints no backing file for a device it cannot read, too.
func TestCleanupFileDevicesKeepsTheFileOfALoopThatIsStillAPhysicalVolume(t *testing.T) {
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	path := utils.BuildFileDevicePath("/data", "vg-a", "d10g")
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "vg-a"},
		Status: v1alpha1.LVMVolumeGroupStatus{Nodes: []v1alpha1.LVMVolumeGroupNode{{
			Name:        "test_node",
			FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{Name: "d10g", FilePath: path, LoopDevice: "/dev/loop3"}},
		}}},
	}

	mc.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/loop3", VGName: "data-vg", VGUuid: "vg-uuid"}}, "pvs", bytes.Buffer{}, nil)
	mc.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("losetup -j", "", nil)
	mc.EXPECT().GetLoopBackingFile(gomock.Any(), "/dev/loop3").Return("losetup", internal.LoopBackingFile{}, nil)
	require.ErrorContains(t, r.cleanupFileDevices(context.Background(), lvg), "still a Physical Volume")
}
