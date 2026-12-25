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
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

var errLVM = errors.New("lvm does not answer")

func (e *deletedVolumeEnv) reconcile(ctx context.Context, t *testing.T) controller.Result {
	t.Helper()
	result, err := e.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: e.llv})
	require.NoError(t, err)
	return result
}

// assertHeld checks that the finalizer is in place and that the resource says why,
// without the Failed phase.
func (e *deletedVolumeEnv) assertHeld(ctx context.Context, t *testing.T, message string) {
	t.Helper()
	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, e.cl.Get(ctx, client.ObjectKey{Name: deleteLLVName}, got))
	assert.Contains(t, got.Finalizers, internal.SdsNodeConfiguratorFinalizer)
	assert.Equal(t, v1alpha1.PhaseCreated, got.Status.Phase)
	ready := conditions.Get(got.Status.Conditions, conditions.TypeReady)
	require.NotNil(t, ready)
	assert.Equal(t, v1.ConditionFalse, ready.Status)
	assert.Equal(t, conditions.ReasonDeleting, ready.Reason)
	assert.Contains(t, ready.Message, message)
}

// The LVMVolumeGroup was deleted first. The strict mock has no RemoveLV expected
// in any of the cases: nothing on the node is touched without the group.
func TestReconcile_DeletionWithoutTheLVMVolumeGroup(t *testing.T) {
	theLV := internal.LVData{VGName: deleteVGActual, LVName: deleteLVName}
	for _, tc := range []struct {
		name     string
		node, vg string
		lvm      func(e *deletedVolumeEnv)
		wantGone bool
		wantHeld string
	}{
		{
			name: "the Volume Group is there without the volume", node: "node-1", vg: deleteVGActual,
			lvm: func(e *deletedVolumeEnv) {
				e.expectNodeRead([]string{deleteVGActual}, internal.LVData{VGName: "other-vg", LVName: deleteLVName})
			},
			wantGone: true,
		},
		{
			name: "the Volume Group is gone too", node: "node-1", vg: deleteVGActual,
			lvm:      func(e *deletedVolumeEnv) { e.expectNodeRead([]string{"other-vg"}) },
			wantGone: true,
		},
		{
			name: "the volume is still there", node: "node-1", vg: deleteVGActual,
			lvm:      func(e *deletedVolumeEnv) { e.expectNodeRead([]string{deleteVGActual}, theLV) },
			wantHeld: "is still in VG " + deleteVGActual,
		},
		{
			name: "the Volume Groups cannot be read", node: "node-1", vg: deleteVGActual,
			lvm: func(e *deletedVolumeEnv) {
				e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, errLVM)
			},
			wantHeld: errLVM.Error(),
		},
		{
			name: "the Logical Volumes cannot be read", node: "node-1", vg: deleteVGActual,
			lvm: func(e *deletedVolumeEnv) {
				e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, nil)
				e.mockCmds.EXPECT().GetAllLVs(gomock.Any()).Return(nil, "lvs", bytes.Buffer{}, errLVM)
			},
			wantHeld: errLVM.Error(),
		},
		{
			name: "the previous scan still runs", node: "node-1", vg: deleteVGActual,
			lvm: func(e *deletedVolumeEnv) {
				e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, utils.ErrScanStillRunning)
			},
			wantHeld: "the previous scan is still running",
		},
		{
			name: "the disk comes back during the read", node: "node-1", vg: deleteVGActual,
			lvm: func(e *deletedVolumeEnv) {
				gomock.InOrder(
					e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, nil),
					e.mockCmds.EXPECT().GetAllLVs(gomock.Any()).Return(nil, "lvs", bytes.Buffer{}, nil),
					e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{{VGName: deleteVGActual}}, "vgs", bytes.Buffer{}, nil),
				)
			},
			wantHeld: "appeared or disappeared",
		},
		{name: "the status has no Volume Group", node: "node-1", wantHeld: "does not say in which Volume Group"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, tc.node, tc.vg)
			require.NoError(t, env.cl.Delete(ctx, env.lvg))
			if tc.lvm != nil {
				tc.lvm(env)
			}

			result := env.reconcile(ctx, t)
			assert.Equal(t, tc.wantGone, env.llvIsGone(ctx, t))
			if tc.wantGone {
				assert.Zero(t, result.RequeueAfter)
				return
			}
			assert.Equal(t, env.r.cfg.VolumeGroupScanInterval, result.RequeueAfter)
			env.assertHeld(ctx, t, tc.wantHeld)
		})
	}
}

// Without a node in the status the controller reports, or every agent would.
func TestReconcile_DeletionWithoutTheLVMVolumeGroupIsLeftToTheNodeOfTheVolume(t *testing.T) {
	for name, node := range map[string]string{"another node": "node-2", "no node": ""} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, node, deleteVGActual)
			require.NoError(t, env.cl.Delete(ctx, env.lvg))

			assert.Zero(t, env.reconcile(ctx, t).RequeueAfter)
			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: deleteLLVName}, got))
			assert.Contains(t, got.Finalizers, internal.SdsNodeConfiguratorFinalizer)
			assert.Empty(t, got.Status.Conditions)
		})
	}
}

func TestReconcile_DeletionWithoutTheLVMVolumeGroupWaitsForForeignFinalizers(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	require.NoError(t, env.cl.Delete(ctx, env.lvg))
	env.llv.Finalizers = append(env.llv.Finalizers, consumerFinalizer)
	require.NoError(t, env.cl.Update(ctx, env.llv))

	assert.Zero(t, env.reconcile(ctx, t).RequeueAfter)
	env.assertHeld(ctx, t, consumerFinalizer)
}

// A held deletion repeated with the same outcome must not write the status: the
// write would start the next pass at once.
func TestReconcile_HeldDeletionWritesTheStatusOnce(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	require.NoError(t, env.cl.Delete(ctx, env.lvg))
	env.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, errLVM).Times(2)

	env.reconcile(ctx, t)
	require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: deleteLLVName}, env.llv))
	version := env.llv.ResourceVersion
	env.reconcile(ctx, t)
	require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: deleteLLVName}, env.llv))
	assert.Equal(t, version, env.llv.ResourceVersion)
}

// The LVMVolumeGroup is in place, but the cache is empty, as right after a start
// of the agent.
func TestReconcile_DeletionWithAnEmptyCacheAsksLVM(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lvm      func(e *deletedVolumeEnv)
		wantGone bool
		wantHeld string
	}{
		{
			name: "the volume is there and is removed",
			lvm: func(e *deletedVolumeEnv) {
				e.expectNodeRead([]string{deleteVGActual}, internal.LVData{VGName: deleteVGActual, LVName: deleteLVName, LVAttr: "Vwi-a-tz--", PoolName: "test-pool", LvTags: utils.LLVTag(deleteLLVName)})
				e.expectRemoveLV(nil)
			},
			wantGone: true,
		},
		{
			name:     "the volume is gone",
			lvm:      func(e *deletedVolumeEnv) { e.expectNodeRead([]string{deleteVGActual}) },
			wantGone: true,
		},
		{
			name:     "the Volume Group is not found",
			lvm:      func(e *deletedVolumeEnv) { e.expectNodeRead(nil) },
			wantHeld: "its disk may be missing",
		},
		{
			name: "LVM cannot be read",
			lvm: func(e *deletedVolumeEnv) {
				e.mockCmds.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, errLVM)
			},
			wantHeld: errLVM.Error(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			env.r.sdsCache = cache.New()
			env.r.cfg.LLVRequeueInterval = env.r.cfg.VolumeGroupScanInterval
			tc.lvm(env)

			result := env.reconcile(ctx, t)
			assert.Equal(t, tc.wantGone, env.llvIsGone(ctx, t))
			if !tc.wantGone {
				assert.Positive(t, result.RequeueAfter)
				env.assertHeld(ctx, t, tc.wantHeld)
			}
		})
	}
}

func TestReconcile_DeletionAddsNoFinalizer(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	env.llv.Finalizers = []string{consumerFinalizer}
	require.NoError(t, env.cl.Update(ctx, env.llv))

	assert.Zero(t, env.reconcile(ctx, t).RequeueAfter)
	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: deleteLLVName}, got))
	assert.Equal(t, []string{consumerFinalizer}, got.Finalizers)
}

// Only a volume that has been in place holds on to a Logical Volume of its name
// that does not match: one that never was cannot have it as its own.
func TestReconcile_DeletionWithALogicalVolumeThatDoesNotMatch(t *testing.T) {
	thick := internal.LVData{VGName: deleteVGActual, LVName: deleteLVName, LVAttr: "-wi-a-----"}
	for name, created := range map[string]bool{"created volume": true, "volume that never was": false} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			if !created {
				env.llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseFailed}
				require.NoError(t, env.cl.Status().Update(ctx, env.llv))
			}
			env.r.sdsCache = cache.New()
			env.expectNodeRead([]string{deleteVGActual}, thick)

			env.reconcile(ctx, t)
			assert.Equal(t, !created, env.llvIsGone(ctx, t))
			if created {
				env.assertHeld(ctx, t, "does not match the volume")
			}
		})
	}
}

func TestReconcile_CleanupWaitsForTheScan(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	method := v1alpha1.VolumeCleanupRandomFillSinglePass
	env.llv.Spec.VolumeCleanup = &method
	require.NoError(t, env.cl.Update(ctx, env.llv))
	env.r.sdsCache = cache.New()
	env.expectNodeRead([]string{deleteVGActual}, internal.LVData{VGName: deleteVGActual, LVName: deleteLVName, LVAttr: "Vwi-a-tz--", PoolName: "test-pool", LvTags: utils.LLVTag(deleteLLVName)})

	env.reconcile(ctx, t)
	env.assertHeld(ctx, t, "cannot be cleaned up yet")
}

// The release is not a removal, and the trace must not read like one.
func TestReconcile_ReleaseWithoutTheVolumeGroupLeavesATrace(t *testing.T) {
	cleanup := v1alpha1.VolumeCleanupDiscard
	for _, tc := range []struct {
		name      string
		cleanup   *string
		vgs       []string
		wantEvent bool
	}{
		{name: "no Volume Group", wantEvent: true},
		{name: "no Volume Group, cleanup requested", cleanup: &cleanup, wantEvent: true},
		{name: "the Volume Group is there without the volume", vgs: []string{deleteVGActual}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			require.NoError(t, env.cl.Delete(ctx, env.lvg))
			env.llv.Spec.VolumeCleanup = tc.cleanup
			require.NoError(t, env.cl.Update(ctx, env.llv))
			env.llv.Status.ActualSize = resource.MustParse("3Gi")
			require.NoError(t, env.cl.Status().Update(ctx, env.llv))
			rec := events.NewFakeRecorder(5)
			env.r.recorder = internal.WithoutProgressEvents(rec)
			env.expectNodeRead(tc.vgs)

			env.reconcile(ctx, t)
			require.True(t, env.llvIsGone(ctx, t))
			if !tc.wantEvent {
				assert.Empty(t, rec.Events)
				return
			}
			require.Len(t, rec.Events, 1)
			event := <-rec.Events
			for _, want := range []string{
				"Warning " + eventReasonReleasedWithoutVG, "VG " + deleteVGActual + " is not found",
				"node node-1", "LV " + deleteLVName, "size 3Gi", "without removing",
			} {
				assert.Contains(t, event, want)
			}
			assert.Equal(t, tc.cleanup != nil, strings.Contains(event, "cleanup Discard was NOT performed"), event)
		})
	}
}

func TestReconcile_BlockDevicesOfALostVolumeGroupHoldTheDeletion(t *testing.T) {
	for _, tc := range []struct {
		name, node, vg string
		wantHeld       bool
	}{
		{name: "a disk of the Volume Group", node: "node-1", vg: deleteVGActual, wantHeld: true},
		{name: "a disk of the same Volume Group name on another node", node: "node-2", vg: deleteVGActual},
		{name: "a disk reused for another Volume Group", node: "node-1", vg: "new-vg"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			require.NoError(t, env.cl.Delete(ctx, env.lvg))
			require.NoError(t, env.cl.Create(ctx, &v1alpha1.BlockDevice{
				ObjectMeta: v1.ObjectMeta{Name: "dev-lost"},
				Status:     v1alpha1.BlockDeviceStatus{NodeName: tc.node, ActualVGNameOnTheNode: tc.vg},
			}))
			env.expectNodeRead(nil)

			env.reconcile(ctx, t)
			assert.Equal(t, !tc.wantHeld, env.llvIsGone(ctx, t))
			if tc.wantHeld {
				env.assertHeld(ctx, t, "dev-lost")
			}
		})
	}
}

// The cache may be unreadable, or behind the API server in either way.
func TestReconcile_ReleaseNeedsTheBlockDevicesOfTheAPIServer(t *testing.T) {
	unreadable := func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		return errors.New("no answer")
	}
	empty := func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return nil }
	type list = func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error

	for _, tc := range []struct {
		name       string
		cache, api list
		wantHeld   string
	}{
		{name: "the cache cannot be read", cache: unreadable, wantHeld: "BlockDevices cannot be read"},
		{name: "the API server cannot be read", cache: empty, api: unreadable, wantHeld: "BlockDevices cannot be read"},
		{name: "the cache has not seen the BlockDevice yet", cache: empty, wantHeld: "dev-lost"},
		{name: "only the cache still has the BlockDevice", api: empty, wantHeld: "dev-lost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			require.NoError(t, env.cl.Delete(ctx, env.lvg))
			require.NoError(t, env.cl.Create(ctx, &v1alpha1.BlockDevice{
				ObjectMeta: v1.ObjectMeta{Name: "dev-lost"},
				Status:     v1alpha1.BlockDeviceStatus{NodeName: "node-1", ActualVGNameOnTheNode: deleteVGActual},
			}))
			base, ok := env.cl.(client.WithWatch)
			require.True(t, ok)
			env.r.cl = interceptor.NewClient(base, interceptor.Funcs{List: tc.cache})
			env.r.apiReader = interceptor.NewClient(base, interceptor.Funcs{List: tc.api})
			env.expectNodeRead(nil)

			env.reconcile(ctx, t)
			env.assertHeld(ctx, t, tc.wantHeld)
		})
	}
}
