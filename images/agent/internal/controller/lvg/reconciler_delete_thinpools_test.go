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
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type deleteThinPoolsFixture struct {
	r   *Reconciler
	mc  *mock_utils.MockCommands
	rec *events.FakeRecorder
	lvg *v1alpha1.LVMVolumeGroup
}

func newDeleteThinPoolsFixture(t *testing.T, pools ...string) *deleteThinPoolsFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	mc := mock_utils.NewMockCommands(ctrl)
	r := reconcilerWithMockedCommands(t, mc)
	rec := events.NewFakeRecorder(10)
	r.recorder = internal.WithoutProgressEvents(rec)

	lvg := thinPoolLVG(pools...)
	lvg.Finalizers = []string{internal.SdsNodeConfiguratorFinalizer}
	lvg.Spec.Type = internal.Local
	ctx := context.Background()
	require.NoError(t, r.cl.Create(ctx, lvg))
	require.NoError(t, r.cl.Delete(ctx, lvg))
	require.NoError(t, r.cl.Get(ctx, client.ObjectKey{Name: lvg.Name}, lvg))
	lvg.Status.Conditions = []v1.Condition{{
		Type:               internal.TypeVGConfigurationApplied,
		Status:             v1.ConditionFalse,
		Reason:             internal.ReasonTerminating,
		Message:            "trying to delete VG",
		LastTransitionTime: v1.Now(),
	}}
	require.NoError(t, r.cl.Status().Update(ctx, lvg))

	r.sdsCache.StoreVGs([]internal.VGData{{VGName: thinPoolTestVG, VGUUID: "vg-uuid"}}, bytes.Buffer{})
	r.sdsCache.StorePVs([]internal.PVData{{PVName: "/dev/sdb", VGName: thinPoolTestVG}}, bytes.Buffer{})

	return &deleteThinPoolsFixture{r: r, mc: mc, rec: rec, lvg: lvg}
}

func (f *deleteThinPoolsFixture) storeLVs(lvs ...internal.LVData) {
	f.r.sdsCache.StoreLVs(lvs, bytes.Buffer{})
}

// request runs a pass of the reconciler on the resource as the API server
// holds it now.
func (f *deleteThinPoolsFixture) request(t *testing.T) (controller.Result, error) {
	t.Helper()
	ctx := context.Background()
	got := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, got))
	return f.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: got})
}

func (f *deleteThinPoolsFixture) condition(t *testing.T) *v1.Condition {
	t.Helper()
	got := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, f.r.cl.Get(context.Background(), client.ObjectKey{Name: f.lvg.Name}, got))
	return conditions.Get(got.Status.Conditions, internal.TypeVGConfigurationApplied)
}

func drainEvents(rec *events.FakeRecorder) []string {
	var got []string
	for {
		select {
		case e := <-rec.Events:
			got = append(got, e)
		default:
			return got
		}
	}
}

func hiddenLV(name, attr string) internal.LVData {
	return internal.LVData{VGName: thinPoolTestVG, LVName: name, LVAttr: attr, LVSize: resource.MustParse("4Mi")}
}

func thinVolume(name, pool string) internal.LVData {
	return internal.LVData{VGName: thinPoolTestVG, LVName: name, LVAttr: "Vwi-a-tz--", PoolName: pool, LVSize: resource.MustParse("100Mi")}
}

func thickLV(name string) internal.LVData {
	return internal.LVData{VGName: thinPoolTestVG, LVName: name, LVAttr: "-wi-a-----", LVSize: resource.MustParse("1Gi")}
}

func TestDeleteRemovesTheOwnEmptyThinPoolBeforeTheVG(t *testing.T) {
	ctx := context.Background()
	f := newDeleteThinPoolsFixture(t, "tp1")
	f.storeLVs(
		thinPoolLV(thinPoolTestVG, "tp1", ""),
		hiddenLV("[tp1_tdata]", "Twi-ao----"),
		hiddenLV("[tp1_tmeta]", "ewi-ao----"),
		hiddenLV("[lvol0_pmspare]", "ewi-------"),
	)

	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(true, "lvremove", nil)

	requeue, err := f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
	require.NoError(t, err)
	assert.True(t, requeue)
	assert.Empty(t, drainEvents(f.rec))

	f.storeLVs()
	bd := &v1alpha1.BlockDevice{ObjectMeta: v1.ObjectMeta{Name: "bd-b"}, Status: v1alpha1.BlockDeviceStatus{
		NodeName: "test_node", Path: "/dev/sdb", PVUuid: "b", FsType: internal.LVMFSType,
	}}
	require.NoError(t, f.r.cl.Create(ctx, bd))
	gomock.InOrder(
		f.mc.EXPECT().GetAllVGs(gomock.Any()).DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
			vgs, _ := f.r.sdsCache.GetVGs()
			return vgs, "vgs", bytes.Buffer{}, nil
		}),
		f.mc.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/sdb", PVUuid: "b", VGUuid: "vg-uuid", VGName: thinPoolTestVG}}, "pvs", bytes.Buffer{}, nil),
		f.mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{{VGName: thinPoolTestVG, VGUUID: "vg-uuid"}}, "vgs", bytes.Buffer{}, nil),
		f.mc.EXPECT().RemoveVG(thinPoolTestVG).Return("vgremove", nil),
		f.mc.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/sdb", PVUuid: "b"}}, "pvs", bytes.Buffer{}, nil).Times(2),
		f.mc.EXPECT().RemovePV(gomock.Any(), []string{"/dev/sdb"}).Return("pvremove", nil),
		f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm trigger", nil),
	)

	_, _ = f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
	err = f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{})
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

// The pass that removes the own empty thin pools does not remove the Volume
// Group: it decides on the cache, which still shows the pools, and comes back
// on its own. A retry before the next scan finds the pools in the cache again,
// lvremove finds them gone, and the group is still left alone. vgremove comes
// on the first pass after a scan of the node has refreshed the cache without
// the pools: after a block uevent, or after 30 seconds without one.
func TestDeleteRemovesTheVolumeGroupOnlyOnAPassAfterTheScanShowsThePoolsGone(t *testing.T) {
	ctx := context.Background()
	f := newDeleteThinPoolsFixture(t, "tp1", "tp2")
	f.storeLVs(thinPoolLV(thinPoolTestVG, "tp1", ""), thinPoolLV(thinPoolTestVG, "tp2", ""))

	// RemoveVG and RemovePV are not expected on this pass or on the retry.
	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(true, "lvremove", nil)
	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp2").Return(true, "lvremove", nil)
	res, err := f.request(t)
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "the pass that removed the pools must come back without an event")
	require.NoError(t, f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{}))

	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(false, "lvremove", nil)
	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp2").Return(false, "lvremove", nil)
	res, err = f.request(t)
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "a retry before the scan must come back without an event")
	require.NoError(t, f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{}))
	assert.Equal(t, "trying to delete VG", f.condition(t).Message)
	assert.Empty(t, drainEvents(f.rec))

	// A scan has refreshed the cache without the pools.
	f.storeLVs()
	gomock.InOrder(
		f.expectVGRemoval(t, []string{"/dev/sdb"}, nil),
		f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm trigger", nil),
	)
	_, _ = f.request(t)
	err = f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{})
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

func TestDeleteRemovesAPoolTaggedForTheLVGButDroppedFromTheSpec(t *testing.T) {
	f := newDeleteThinPoolsFixture(t)
	f.storeLVs(thinPoolLV(thinPoolTestVG, "dropped", declaredThinPoolTag(f.lvg.Name)))

	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "dropped").Return(true, "lvremove", nil)

	requeue, err := f.r.reconcileLVGDeleteFunc(context.Background(), f.lvg)
	require.NoError(t, err)
	assert.True(t, requeue)
}

func TestDeleteKeepsWhatHoldsDataOrIsNotOwned(t *testing.T) {
	ctx := context.Background()
	f := newDeleteThinPoolsFixture(t, "tp-empty", "tp-busy")
	tag := declaredThinPoolTag(f.lvg.Name)
	busy := []internal.LVData{
		thinPoolLV(thinPoolTestVG, "tp-busy", tag),
		thinVolume("pvc-1", "tp-busy"),
		thinVolume("snap-1", "tp-busy"),
		thinPoolLV(thinPoolTestVG, "foreign", ""),
		thickLV("thick-1"),
		hiddenLV("[tp-busy_tdata]", "Twi-ao----"),
	}
	f.storeLVs(append([]internal.LVData{thinPoolLV(thinPoolTestVG, "tp-empty", "")}, busy...)...)

	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp-empty").Return(true, "lvremove", nil)

	requeue, err := f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
	require.NoError(t, err)
	assert.True(t, requeue)

	f.storeLVs(busy...)
	for range 2 {
		requeue, err = f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
		require.NoError(t, err)
		assert.True(t, requeue)
	}

	c := f.condition(t)
	require.NotNil(t, c)
	assert.Equal(t, v1.ConditionFalse, c.Status)
	assert.Equal(t, internal.ReasonTerminating, c.Reason)
	assert.Contains(t, c.Message, "thin pool tp-busy holds pvc-1, snap-1")
	assert.Contains(t, c.Message, "thin pool foreign is not declared by this LVMVolumeGroup")
	assert.Contains(t, c.Message, "logical volume thick-1")
	assert.NotContains(t, c.Message, "tp-empty")
	assert.NotContains(t, c.Message, "tdata")

	got := drainEvents(f.rec)
	require.Len(t, got, 1)
	assert.Contains(t, got[0], "Warning "+internal.ReasonVGHasLogicalVolumes)
	assert.Contains(t, got[0], "thin pool tp-busy holds pvc-1, snap-1")

	assert.NoError(t, f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{}))
}

// A pool that holds a thin volume blocks the deletion, and the reconciler
// comes back to it on its own: no event on the resource has to follow the
// removal of the volume. Once a scan of the node has refreshed the cache
// without the volume, a pass removes the pool, and once a scan has refreshed
// it without the pool, a pass removes the Volume Group.
func TestDeleteBlockedByAThinVolumeComesBackAndFinishesAfterTheScan(t *testing.T) {
	ctx := context.Background()
	f := newDeleteThinPoolsFixture(t, "tp1")
	f.storeLVs(thinPoolLV(thinPoolTestVG, "tp1", ""), thinVolume("pvc-1", "tp1"))

	// No command: the pool is not removed while the cache shows a volume in it.
	res, err := f.request(t)
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "a blocked deletion must come back without an event")
	assert.Contains(t, f.condition(t).Message, "thin pool tp1 holds pvc-1")

	// The volume is gone, and a scan has refreshed the cache.
	f.storeLVs(thinPoolLV(thinPoolTestVG, "tp1", ""))
	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(true, "lvremove", nil)
	res, err = f.request(t)
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter, "the pass that removed the pool must come back without an event")

	// The pool is gone, and a scan has refreshed the cache.
	f.storeLVs()
	gomock.InOrder(
		f.expectVGRemoval(t, []string{"/dev/sdb"}, nil),
		f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm trigger", nil),
	)
	_, _ = f.request(t)
	err = f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{})
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

func TestDeleteWaitsWhenLVMKeepsAPoolTheCacheShowsEmpty(t *testing.T) {
	ctx := context.Background()
	f := newDeleteThinPoolsFixture(t, "tp1")
	f.storeLVs(thinPoolLV(thinPoolTestVG, "tp1", ""))

	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(false, "lvremove", nil).Times(2)

	for range 2 {
		requeue, err := f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
		require.NoError(t, err)
		assert.True(t, requeue)
	}
	assert.Equal(t, "trying to delete VG", f.condition(t).Message)
	assert.Empty(t, drainEvents(f.rec))
}

func TestDeleteReportsAFailedPoolRemoval(t *testing.T) {
	f := newDeleteThinPoolsFixture(t, "tp1")
	f.storeLVs(thinPoolLV(thinPoolTestVG, "tp1", ""))

	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(false, "lvremove", errors.New("device busy"))

	requeue, err := f.r.reconcileLVGDeleteFunc(context.Background(), f.lvg)
	require.Error(t, err)
	assert.True(t, requeue)
	c := f.condition(t)
	assert.Equal(t, internal.ReasonTerminating, c.Reason)
	assert.Contains(t, c.Message, "unable to remove the empty thin pool tp1")
	assert.Contains(t, c.Message, "device busy")
}

func TestDeleteRemovesAPoolOnlyUnderTheSharedThinPoolLock(t *testing.T) {
	f := newDeleteThinPoolsFixture(t, "tp1")
	f.storeLVs(thinPoolLV(thinPoolTestVG, "tp1", ""))

	unlock, err := f.r.thinPools.Lock(context.Background(), thinPoolTestVG, "tp1")
	require.NoError(t, err)
	defer unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	requeue, err := f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.True(t, requeue)
}

// The removal of a pool is a detached command: at its deadline it returns to
// the reconciler and keeps running. The pool stays locked until its process
// exits, so that no other reconciler checks the space of the pool or creates a
// volume in it while the outcome of the removal is unknown.
func TestThinPoolLockOutlastsAPoolRemovalDeadline(t *testing.T) {
	f := newDeleteThinPoolsFixture(t, "tp1")
	require.Equal(t, reflect.ValueOf(utils.CommandDone).Pointer(), reflect.ValueOf(f.r.commandDone).Pointer(),
		"the constructor must use the live command completion signal")
	done := make(chan struct{})
	var finish sync.Once
	t.Cleanup(func() { finish.Do(func() { close(done) }) })
	f.r.commandDone = func(key string) <-chan struct{} {
		if key == "lvremove:"+thinPoolTestVG+"/tp1" {
			return done
		}
		return nil
	}
	f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(false, "lvremove", context.DeadlineExceeded)

	_, err := f.r.removeEmptyThinPoolLocked(context.Background(), thinPoolTestVG, "tp1")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, 1, f.r.thinPools.Refs(thinPoolTestVG, "tp1"), "the pool stays locked until the detached process exits")
	waiting, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	unlock, err := f.r.thinPools.Lock(waiting, thinPoolTestVG, "tp1")
	if unlock != nil {
		unlock()
	}
	require.ErrorIs(t, err, context.DeadlineExceeded, "another reconciler took the pool while the removal could still run")

	finish.Do(func() { close(done) })
	require.Eventually(t, func() bool { return f.r.thinPools.Len() == 0 }, 5*time.Second, time.Millisecond,
		"the pool is unlocked once the removal exits")
}

// The administrator replaces a Volume Group emptied by a deletion with another
// one under the same name between two passes of the deletion. A read of the
// volumes after a metadata command (MetadataExtender.readUnread) finds the
// volumes of the new group, or none, while the cache still holds the row of the
// old one. Neither list is stored under that row: the next pass of the
// deletion still sees the pool of the old group, and the group it removes is
// the one the scan finds, which is not the group of the resource, so the new
// group is left as it is.
func TestDeleteDoesNotRemoveAGroupReplacedUnderItsNameOnAReadOfItsVolumes(t *testing.T) {
	foreign := thinPoolLV(thinPoolTestVG, "foreign", "")
	foreign.VGUuid = "replacement"
	for _, tc := range []struct {
		name     string
		readback bool
		list     []internal.LVData
	}{
		{"no_read_of_the_volumes", false, nil},
		{"a_read_that_finds_no_volumes", true, nil},
		{"a_read_that_finds_the_volumes_of_the_new_group", true, []internal.LVData{foreign}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newDeleteThinPoolsFixture(t, "tp1")
			own := internal.VGData{VGName: thinPoolTestVG, VGUUID: "vg-uuid", VGTags: internal.LVMTags[0]}
			f.r.sdsCache.StoreVGs([]internal.VGData{own}, bytes.Buffer{})
			f.mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{own}, "vgs", bytes.Buffer{}, nil)
			f.lvg.Status.VGUuid = "vg-uuid"
			require.NoError(t, f.r.cl.Status().Update(ctx, f.lvg))
			pool := thinPoolLV(thinPoolTestVG, "tp1", "")
			pool.VGUuid = "vg-uuid"
			f.storeLVs(pool)
			f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(true, "lvremove", nil)
			res, err := f.request(t)
			require.NoError(t, err)
			require.Positive(t, res.RequeueAfter)

			replacement := internal.VGData{VGName: thinPoolTestVG, VGUUID: "replacement"}
			if tc.readback {
				extender := &MetadataExtender{
					Source: f.r.poolStatusSource, Log: logger.NewNop(), Commands: f.mc, ReadDeadline: time.Second,
					unread: map[string]unreadGroup{thinPoolTestVG: {vg: internal.VGData{VGName: thinPoolTestVG, VGUUID: "vg-uuid"}}},
				}
				f.mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(tc.list, "lvs", bytes.Buffer{}, nil)
				f.mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{replacement}, "vgs", bytes.Buffer{}, nil)
				readAgain(ctx, extender)
				require.Equal(t, "vg-uuid", f.r.sdsCache.FindVG(thinPoolTestVG).VGUUID)
				require.Nil(t, f.r.sdsCache.FindLV(thinPoolTestVG, "foreign"), "a volume of the new group is stored under the row of the old one")
			}

			// The pool of the old group is still in the cache until a scan: the
			// pass tries it again and does not go on to vgremove.
			f.mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{own}, "vgs", bytes.Buffer{}, nil)
			f.mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "tp1").Return(false, "lvremove", nil)
			res, err = f.request(t)
			require.NoError(t, err)
			require.Positive(t, res.RequeueAfter)

			// The scan finds the new group; the deletion leaves it alone.
			f.r.sdsCache.StoreVGs([]internal.VGData{replacement}, bytes.Buffer{})
			f.storeLVs()
			_, err = f.request(t)
			require.NoError(t, err)
			err = f.r.cl.Get(ctx, client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{})
			require.True(t, apierrors.IsNotFound(err), "got %v", err)
		})
	}
}

type reprobeCtxKey struct{}

// The agent's LVM is built without udev integration, so pvremove leaves the host
// udev database describing the disks as LVM2_member. A discoverer that takes the
// filesystem type from the last uevent of a device would then keep the
// BlockDevice of a disk freed by the deletion unconsumable until another uevent
// of the disk comes. The delete path therefore re-probes the Physical Volumes it
// removed, and only them: after pvremove succeeded, under the reconcile context —
// its values and its cancellation reach the context the command is given — and
// never when pvremove failed: the pass then returns the error and asks to be
// requeued, with no re-probe at all.
func TestDeleteReprobesThePhysicalVolumesItRemoved(t *testing.T) {
	pvs := []internal.PVData{
		{PVName: "/dev/sdb", VGName: thinPoolTestVG},
		{PVName: "/dev/sdc", VGName: "other-vg"},
		{PVName: "/dev/sdd", VGName: thinPoolTestVG},
	}

	t.Run("after_a_successful_pvremove", func(t *testing.T) {
		f := newDeleteThinPoolsFixture(t)
		f.r.sdsCache.StorePVs(pvs, bytes.Buffer{})
		f.storeLVs()
		ctx := context.WithValue(context.Background(), reprobeCtxKey{}, "reconcile")

		var fromReconcile bool
		gomock.InOrder(
			f.expectVGRemoval(t, []string{"/dev/sdb", "/dev/sdd"}, nil),
			f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdd"}).
				DoAndReturn(func(ctx context.Context, _ []string) (string, error) {
					fromReconcile = ctx.Value(reprobeCtxKey{}) == "reconcile"
					return "udevadm trigger", nil
				}),
		)

		// The error of the pass is not asserted: the fake client drops the
		// resource as soon as its finalizer comes off, so the final Delete of
		// the pass answers NotFound.
		_, _ = f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
		assert.True(t, fromReconcile, "the re-probe must run under the reconcile context")
		err := f.r.cl.Get(context.Background(), client.ObjectKey{Name: f.lvg.Name}, &v1alpha1.LVMVolumeGroup{})
		assert.True(t, apierrors.IsNotFound(err), "got %v", err)
	})

	t.Run("cancelled_with_the_reconcile", func(t *testing.T) {
		f := newDeleteThinPoolsFixture(t)
		f.r.sdsCache.StorePVs(pvs, bytes.Buffer{})
		f.storeLVs()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// The parent is cancelled while the command runs, and the context the
		// command is given must report it at once: a context detached from the
		// reconcile, by context.WithoutCancel or context.Background, would not.
		// What the cancellation stops in a real command is up to the command,
		// and is not asserted here.
		var errInCommand error
		gomock.InOrder(
			f.expectVGRemoval(t, []string{"/dev/sdb", "/dev/sdd"}, nil),
			f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdd"}).
				DoAndReturn(func(cmdCtx context.Context, _ []string) (string, error) {
					cancel()
					errInCommand = cmdCtx.Err()
					return "udevadm trigger", nil
				}),
		)

		// Only the context of the command is asserted: the rest of the pass
		// runs on the cancelled context.
		_, _ = f.r.reconcileLVGDeleteFunc(ctx, f.lvg)
		assert.ErrorIs(t, errInCommand, context.Canceled, "the context of the re-probe must be cancelled with the reconcile")
	})

	t.Run("reprobe_after_failed_pvremove_keeps_the_finalizer", func(t *testing.T) {
		f := newDeleteThinPoolsFixture(t)
		f.r.sdsCache.StorePVs(pvs, bytes.Buffer{})
		f.storeLVs()

		gomock.InOrder(
			f.expectVGRemoval(t, []string{"/dev/sdb", "/dev/sdd"}, errors.New("device busy")),
			f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdd"}).Return("udevadm trigger", nil),
		)

		requeue, err := f.r.reconcileLVGDeleteFunc(context.Background(), f.lvg)
		require.Error(t, err)
		assert.True(t, requeue)
		assert.Contains(t, f.condition(t).Message, "device busy")
		got := &v1alpha1.LVMVolumeGroup{}
		require.NoError(t, f.r.cl.Get(t.Context(), client.ObjectKeyFromObject(f.lvg), got))
		require.Contains(t, got.Finalizers, internal.SdsNodeConfiguratorFinalizer)
		require.Len(t, got.Status.ReleasingPhysicalVolumes, 2)
	})
}

func (f *deleteThinPoolsFixture) expectVGRemoval(t *testing.T, paths []string, removeErr error) *gomock.Call {
	t.Helper()
	var members, freed []internal.PVData
	for _, path := range paths {
		id := path[len(path)-1:]
		members = append(members, internal.PVData{PVName: path, PVUuid: id, VGUuid: "vg-uuid", VGName: thinPoolTestVG})
		freed = append(freed, internal.PVData{PVName: path, PVUuid: id})
		bd := &v1alpha1.BlockDevice{ObjectMeta: v1.ObjectMeta{Name: "bd-" + id}, Status: v1alpha1.BlockDeviceStatus{NodeName: "test_node", Path: path, PVUuid: id, FsType: internal.LVMFSType}}
		require.NoError(t, f.r.cl.Create(t.Context(), bd))
	}
	vgs, _ := f.r.sdsCache.GetVGs()
	before := f.mc.EXPECT().GetAllVGs(gomock.Any()).Return(vgs, "vgs", bytes.Buffer{}, nil)
	pv := f.mc.EXPECT().GetAllPVs(gomock.Any()).Return(members, "pvs", bytes.Buffer{}, nil).After(before)
	confirm := f.mc.EXPECT().GetAllVGs(gomock.Any()).Return(vgs, "vgs", bytes.Buffer{}, nil).After(pv)
	removed := f.mc.EXPECT().RemoveVG(thinPoolTestVG).Return("vgremove", nil).After(confirm)
	last := f.mc.EXPECT().GetAllPVs(gomock.Any()).Return(freed, "pvs", bytes.Buffer{}, nil).After(removed)
	for i, path := range paths {
		read := f.mc.EXPECT().GetAllPVs(gomock.Any()).Return(freed, "pvs", bytes.Buffer{}, nil).After(last)
		last = f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{path}).Return("pvremove", removeErr).After(read)
		if i+1 < len(paths) {
			last = f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{path}).Return("udevadm trigger", nil).After(last)
			if removeErr == nil {
				freed = freed[1:]
			}
		}
	}
	return last
}
