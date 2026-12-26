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

package llv

import (
	"bytes"
	"cmp"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const lostVGUUID = "vg-uuid"

func lostVG(attr, uuid string) []internal.VGData {
	return []internal.VGData{{VGName: deleteVGActual, VGUUID: uuid, VGAttr: attr, VGTags: internal.LVMTags[0]}}
}

// The strict mock has no lvcreate: a volume that was created is never created again.
func TestReconcile_CreatedVolumeThatIsNotFound(t *testing.T) {
	healthy, partial := lostVG("wz--n-", lostVGUUID), lostVG("wz-pn-", lostVGUUID)
	present := thickLV(utils.LLVTag(ownedLLV))
	present.VGUuid = lostVGUUID
	answers := func(vgs, after []internal.VGData, lvs []internal.LVData, lvsErr error) func(e *deletedVolumeEnv) {
		return func(e *deletedVolumeEnv) {
			reads := []any{
				e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(vgs, "vgs", bytes.Buffer{}, nil),
				e.mockCmds.EXPECT().GetAllLVs(gomock.Any()).Return(lvs, "lvs", bytes.Buffer{}, lvsErr),
			}
			if lvsErr == nil && len(lvs) == 0 {
				reads = append(reads, e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(after, "vgs", bytes.Buffer{}, nil).MinTimes(1).MaxTimes(2))
			}
			gomock.InOrder(reads...)
		}
	}
	for _, tc := range []struct {
		name     string
		cached   []internal.VGData
		lvm      func(e *deletedVolumeEnv)
		lvgUUID  string
		noUUID   bool
		wantLost bool
	}{
		{name: "LVM confirms that it is gone", cached: healthy, lvm: answers(healthy, healthy, nil, nil), wantLost: true},
		{name: "it was lost before the UUID was recorded", cached: healthy, lvm: answers(healthy, healthy, nil, nil), noUUID: true, wantLost: true},
		{name: "the LVMVolumeGroup follows another Volume Group of this name", cached: lostVG("wz--n-", "another"), lvgUUID: "another"},
		{name: "the Volume Group comes back after the read", cached: healthy, lvm: func(e *deletedVolumeEnv) {
			e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, nil).Times(2)
			e.mockCmds.EXPECT().GetAllLVs(gomock.Any()).Return(nil, "lvs", bytes.Buffer{}, nil)
		}},
		{name: "the Volume Group misses a disk", cached: partial},
		{name: "the Volume Group is not found", cached: []internal.VGData{{VGName: "other"}}},
		{name: "another Volume Group has the name", cached: lostVG("wz--n-", "another")},
		{name: "two Volume Groups have the name", cached: append(lostVG("wz--n-", "another"), healthy...)},
		{name: "the attributes were not read", cached: lostVG("", lostVGUUID)},
		{name: "the agent has just started and the cache is empty"},
		{name: "the cache lags behind LVM", cached: healthy, lvm: answers(healthy, nil, []internal.LVData{present}, nil)},
		{name: "LVM cannot be read", cached: healthy, lvm: answers(healthy, nil, nil, errLVM)},
		{name: "a disk goes away during the read", cached: healthy, lvm: answers(healthy, partial, nil, nil)},
		{name: "the Volume Group goes away during the read", cached: healthy, lvm: answers(healthy, nil, nil, nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.lvg.Status.VGUuid = cmp.Or(tc.lvgUUID, lostVGUUID)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			env.r.sdsCache = cache.New()
			env.r.sdsCache.StoreVGs(tc.cached, bytes.Buffer{})
			status := createdStatus()
			if !tc.noUUID {
				status.VGUuid = lostVGUUID
			}
			llv := env.newLiveLLV(ctx, t, status)
			if tc.lvm != nil {
				tc.lvm(env)
			}

			// The second pass of a lost volume does not read LVM again.
			for range map[bool]int{true: 2, false: 1}[tc.wantLost] {
				result, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
				require.NoError(t, err)
				assert.Positive(t, result.RequeueAfter)
				require.NoError(t, env.cl.Get(ctx, client.ObjectKeyFromObject(llv), llv))
			}

			if !tc.wantLost {
				assert.Equal(t, v1alpha1.PhaseCreated, llv.Status.Phase)
				return
			}
			assert.Equal(t, v1alpha1.PhaseFailed, llv.Status.Phase)
			assert.Contains(t, llv.Status.Reason, "is no longer in VG")
			assert.False(t, llv.Status.ActualSize.IsZero(), "sds-local-volume tells by the size a lost volume from one that was never created")

			// The administrator has put a Logical Volume in its place.
			env.r.sdsCache.StoreLVs([]internal.LVData{thickLV(utils.LLVTag(ownedLLV))}, bytes.Buffer{})
			_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
			require.NoError(t, err)
			require.NoError(t, env.cl.Get(ctx, client.ObjectKeyFromObject(llv), llv))
			assert.Equal(t, v1alpha1.PhaseCreated, llv.Status.Phase)
			assert.Empty(t, llv.Status.Reason)
		})
	}
}

func TestHoldLostVolume_LeavesAVolumeThatWasNeverCreated(t *testing.T) {
	for name, status := range map[string]*v1alpha1.LVMLogicalVolumeStatus{
		"no status": nil,
		"pending":   {Phase: v1alpha1.PhasePending},
		"failed":    {Phase: v1alpha1.PhaseFailed, Reason: "not enough space"},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			held, err := env.r.holdLostVolume(ctx, env.newLiveLLV(ctx, t, status), env.lvg)
			require.NoError(t, err)
			assert.False(t, held)
		})
	}
}

func TestLostVolumeFinder(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	llv := env.newLiveLLV(ctx, t, createdStatus())
	f := NewLostVolumeFinder(env.cl, env.r.log, env.r.sdsCache, "node-1")
	_, err := f.Discover(ctx)
	require.NoError(t, err, "the reconciler has not started yet")

	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer q.ShutDown()
	require.NoError(t, f.Source().Start(ctx, q))
	found := func() []string {
		t.Helper()
		_, err := f.Discover(ctx)
		require.NoError(t, err)
		var names []string
		for q.Len() > 0 {
			req, _ := q.Get()
			names = append(names, req.Name)
			q.Done(req)
		}
		return names
	}
	setStatus := func(phase, reason string) {
		t.Helper()
		llv.Status.Phase, llv.Status.Reason = phase, reason
		require.NoError(t, env.cl.Status().Update(ctx, llv))
	}

	assert.Equal(t, []string{ownedLLV}, found(), "the one being deleted is not among them")
	setStatus(v1alpha1.PhaseFailed, "Zero size for LV. ")
	assert.Equal(t, []string{ownedLLV}, found(), "failed for another reason")
	setStatus(v1alpha1.PhaseFailed, lostVolumeReason(deleteVGActual, ownedLV))
	assert.Empty(t, found())
	setStatus(v1alpha1.PhaseCreated, "")
	env.r.sdsCache.StoreLVs([]internal.LVData{thickLV(utils.LLVTag(ownedLLV))}, bytes.Buffer{})
	assert.Empty(t, found())
	env.r.sdsCache.StoreLVs(nil, bytes.Buffer{})
	f.nodeName = "node-2"
	assert.Empty(t, found(), "it is on another node")
}

// The scan drops the volume between holdLostVolume and the choice of what to do.
func TestReconcileLLVCreateFunc_NeverCreatesAVolumeAgain(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	requeue, err := env.r.ReconcileLVMLogicalVolume(ctx, env.newLiveLLV(ctx, t, createdStatus()), env.lvg)
	require.NoError(t, err)
	assert.True(t, requeue)
}

// The informer still has the resource as Pending.
func TestReconcileLLVCreateFunc_ReadsTheRecordOfTheCreation(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	stale := env.newLiveLLV(ctx, t, createdStatus()).DeepCopy()
	stale.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhasePending}
	requeue, err := env.r.reconcileLLVCreateFunc(ctx, stale, env.lvg)
	require.NoError(t, err)
	assert.True(t, requeue)
}

// The LVMVolumeGroup already has the UUID of another Volume Group of the same name.
func TestReconcile_RecordsTheUUIDReportedForTheVolume(t *testing.T) {
	lv := thickLV(utils.LLVTag(ownedLLV))
	lv.VGUuid = lostVGUUID
	for name, status := range map[string]*v1alpha1.LVMLogicalVolumeStatus{"it exists": createdStatus(), "it is created": nil} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.lvg.Status.VGUuid = "another"
			env.lvg.Status.VGFree, env.lvg.Status.VGSize = resource.MustParse("10Gi"), resource.MustParse("10Gi")
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			if status != nil {
				env.r.sdsCache.StoreLVs([]internal.LVData{lv}, bytes.Buffer{})
			} else {
				env.mockCmds.EXPECT().CreateThickLogicalVolume(deleteVGActual, ownedLV, gomock.Any(), false, gomock.Any()).Return("lvcreate", nil)
				env.read(lv)
			}
			llv := env.newLiveLLV(ctx, t, status)
			_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
			require.NoError(t, err)
			require.NoError(t, env.cl.Get(ctx, client.ObjectKeyFromObject(llv), llv))
			assert.Equal(t, v1alpha1.PhaseCreated, llv.Status.Phase)
			assert.Equal(t, lostVGUUID, llv.Status.VGUuid)
		})
	}
}
