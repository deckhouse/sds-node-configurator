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
)

// The strict mock is what says that nothing on the node is touched meanwhile.
func TestDeleteIsHeldWhileTheDiskOfTheVGIsDisconnected(t *testing.T) {
	ctx := context.Background()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	expectVGAbsentOnNode(mc)

	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: v1.ObjectMeta{Name: "lvg", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "data-vg",
			Type:                  internal.Local,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName},
		},
	}
	require.NoError(t, r.cl.Create(ctx, lvg))
	require.NoError(t, r.cl.Delete(ctx, lvg))
	bd := &v1alpha1.BlockDevice{
		ObjectMeta: v1.ObjectMeta{Name: "dev-lost"},
		Status:     v1alpha1.BlockDeviceStatus{NodeName: r.cfg.NodeName, ActualVGNameOnTheNode: "data-vg"},
	}
	require.NoError(t, r.cl.Create(ctx, bd))

	get := func() (*v1alpha1.LVMVolumeGroup, error) {
		got := &v1alpha1.LVMVolumeGroup{}
		return got, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), got)
	}
	reconcile := func() controller.Result {
		t.Helper()
		current, err := get()
		require.NoError(t, err)
		result, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: current})
		require.NoError(t, err)
		return result
	}

	assert.NotZero(t, reconcile().RequeueAfter)
	held, err := get()
	require.NoError(t, err)
	assert.Contains(t, held.Finalizers, internal.SdsNodeConfiguratorFinalizer)
	applied := conditions.Get(held.Status.Conditions, internal.TypeVGConfigurationApplied)
	require.NotNil(t, applied)
	assert.Equal(t, internal.ReasonTerminating, applied.Reason)
	assert.Contains(t, applied.Message, "dev-lost")

	reconcile()
	again, err := get()
	require.NoError(t, err)
	assert.Equal(t, held.ResourceVersion, again.ResourceVersion, "the same reason is not written again")

	// The disk is lost for good, and its BlockDevice is deleted by hand.
	require.NoError(t, r.cl.Delete(ctx, bd))
	assert.Zero(t, reconcile().RequeueAfter)
	_, err = get()
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

// deletingLVG creates an LVMVolumeGroup that served the Volume Group data-vg with the
// UUID "own" and is being deleted.
func deletingLVG(t *testing.T, r *Reconciler) *v1alpha1.LVMVolumeGroup {
	t.Helper()
	ctx := context.Background()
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
	require.NoError(t, r.cl.Delete(ctx, lvg))
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg))
	return lvg
}

func TestDeleteIsHeldWhenAnotherVGHasTheNameOfTheLostOne(t *testing.T) {
	ctx := context.Background()
	r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
	r.sdsCache.StoreVGs([]internal.VGData{{VGName: "data-vg", VGUUID: "other"}}, bytes.Buffer{})
	lvg := deletingLVG(t, r)
	lost := &v1alpha1.BlockDevice{
		ObjectMeta: v1.ObjectMeta{Name: "dev-lost"},
		Status:     v1alpha1.BlockDeviceStatus{NodeName: r.cfg.NodeName, ActualVGNameOnTheNode: "data-vg", VGUuid: "own"},
	}
	require.NoError(t, r.cl.Create(ctx, lost))
	require.NoError(t, r.cl.Create(ctx, &v1alpha1.BlockDevice{
		ObjectMeta: v1.ObjectMeta{Name: "dev-other"},
		Status:     v1alpha1.BlockDeviceStatus{NodeName: r.cfg.NodeName, ActualVGNameOnTheNode: "data-vg", VGUuid: "other"},
	}))

	requeue, err := r.reconcileLVGDeleteFunc(ctx, lvg)
	require.NoError(t, err)
	assert.True(t, requeue)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg))
	assert.Contains(t, lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer)
	applied := conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied)
	require.NotNil(t, applied)
	assert.Contains(t, applied.Message, "dev-lost")
	assert.NotContains(t, applied.Message, "dev-other")

	require.NoError(t, r.cl.Delete(ctx, lost))
	requeue, err = r.reconcileLVGDeleteFunc(ctx, lvg)
	require.NoError(t, err)
	assert.False(t, requeue)
	assert.True(t, apierrors.IsNotFound(r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg)))
}

// The scan that loses the disk can come after the deletion has found the Volume Group
// in the cache.
func TestDeleteIsNotFinishedWhenTheVGLeavesTheCacheMeanwhile(t *testing.T) {
	ctx := context.Background()
	r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
	lvg := deletingLVG(t, r)

	requeue, err := r.reconcileLVGDeleteFunc(ctx, lvg)
	require.Error(t, err)
	assert.True(t, requeue)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg))
	assert.Contains(t, lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer)
}
