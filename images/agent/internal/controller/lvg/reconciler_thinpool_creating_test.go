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
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
)

func droppedPoolsReconciler(t *testing.T, cached ...internal.LVData) (*Reconciler, *mock_utils.MockCommands) {
	t.Helper()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r := reconcilerWithMockedCommands(t, mc)
	r.sdsCache.StoreVGs([]internal.VGData{{
		VGName: thinPoolTestVG, VGUUID: "vg-uuid", VGTags: internal.LVMTags[0] + "," + declaredThinPoolTag("vg-a"),
		VGSize: resource.MustParse("10Gi"), VGFree: resource.MustParse("8Gi"), VGExtentSize: resource.MustParse("4Mi"),
	}}, bytes.Buffer{})
	r.sdsCache.StoreLVs(cached, bytes.Buffer{})
	return r, mc
}

func readAppliedCondition(t *testing.T, r *Reconciler, name string) *v1.Condition {
	t.Helper()
	got := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, r.cl.Get(context.Background(), client.ObjectKey{Name: name}, got))
	return conditions.Get(got.Status.Conditions, internal.TypeVGConfigurationApplied)
}

// The only event between the creation and the change of the spec, the one of
// status.nodes, comes while the group is still Creating and is dropped, so no
// update pass sees the pools while they are declared. The cache still holds them
// as they were before the tag.
func TestThinPoolsDroppedRightAfterACreationWithNoUpdatePass(t *testing.T) {
	ctx := context.Background()
	r, mc := droppedPoolsReconciler(t, thinPoolLV(thinPoolTestVG, "empty", ""))

	lvg := thinPoolLVG("empty", "busy")
	lvg.Status.VGUuid = "vg-uuid"
	lvg.Status.Conditions = []v1.Condition{{
		Type: internal.TypeVGConfigurationApplied, Status: v1.ConditionFalse, Reason: internal.ReasonCreating, LastTransitionTime: v1.Now(),
	}}
	require.NoError(t, r.cl.Create(ctx, lvg))

	var node []internal.LVData
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Times(2).DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		return node, "lvs", bytes.Buffer{}, nil
	})
	mc.EXPECT().GetAllVGs(gomock.Any()).Times(2).Return([]internal.VGData{*r.sdsCache.FindVG(thinPoolTestVG)}, "vgs", bytes.Buffer{}, nil)
	mc.EXPECT().CreateThinPool(gomock.Any(), gomock.Any(), thinPoolTestVG, lvg.Name, gomock.Any()).Times(2).
		DoAndReturn(func(_ context.Context, name, vg, owner string, _ int64) (string, error) {
			rows := createdThinPool(vg, name)
			rows[0].LvTags = declaredThinPoolTag(owner)
			node = append(node, rows...)
			return "lvcreate", nil
		})
	unplaced, failed, err := r.createThinPools(ctx, lvg, internal.VGData{VGName: thinPoolTestVG, VGSize: resource.MustParse("10Gi"), VGFree: resource.MustParse("10Gi")}, resource.MustParse("4Mi"))
	require.NoError(t, err)
	require.Empty(t, unplaced)
	require.Empty(t, failed)
	node = append(node, thinLV(thinPoolTestVG, "pvc-1", "busy"))

	described := lvg.DeepCopy()
	described.Labels = map[string]string{internal.LVGMetadataNameLabelKey: lvg.Name}
	described.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: "test_node"}}
	require.False(t, r.shouldLVGWatcherReconcileUpdateEvent(lvg, described))

	dropped := described.DeepCopy()
	dropped.Spec.ThinPools = nil
	require.True(t, r.shouldLVGWatcherReconcileUpdateEvent(described, dropped))

	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(node, "lvs", bytes.Buffer{}, nil)
	mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "empty").Return(true, "lvremove", nil)

	requeueAfter, err := r.runEventReconcile(ctx, dropped, nil)
	require.NoError(t, err)
	assert.Positive(t, requeueAfter)

	cond := readAppliedCondition(t, r, lvg.Name)
	require.NotNil(t, cond)
	assert.Equal(t, internal.ReasonThinPoolHasVolumes, cond.Reason)
	assert.Contains(t, cond.Message, "thin pool busy")
	assert.Contains(t, cond.Message, "pvc-1")
}

func TestThinPoolsAreNotReportedAppliedWhenTheNodeCannotBeRead(t *testing.T) {
	ctx := context.Background()
	r, mc := droppedPoolsReconciler(t)
	lvg := thinPoolLVG()
	lvg.Status.VGUuid = "vg-uuid"
	require.NoError(t, r.cl.Create(ctx, lvg))
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).
		DoAndReturn(func(ctx context.Context, _ string) ([]internal.LVData, string, bytes.Buffer, error) {
			_, bounded := ctx.Deadline()
			assert.True(t, bounded, "a hung lvs would hold the only worker of the controller")
			return nil, "lvs", bytes.Buffer{}, context.DeadlineExceeded
		})

	requeueAfter, err := r.runEventReconcile(ctx, lvg, nil)
	require.NoError(t, err)
	assert.Positive(t, requeueAfter)

	cond := readAppliedCondition(t, r, lvg.Name)
	require.NotNil(t, cond)
	assert.Equal(t, v1.ConditionFalse, cond.Status)
	assert.Equal(t, internal.ReasonThinPoolReconcileFailed, cond.Reason)
}

// Pools left untagged by an earlier version: the first pass tags the one that is
// still declared; one that was dropped before that pass cannot be told from a
// pool somebody else made, and is left alone.
func TestUntaggedThinPoolsOfAnEarlierVersion(t *testing.T) {
	ctx := context.Background()
	r, mc := droppedPoolsReconciler(t)
	lvg := thinPoolLVG("declared")
	lvg.Status.VGUuid = "vg-uuid"
	require.NoError(t, r.cl.Create(ctx, lvg))
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return([]internal.LVData{
		thinPoolLV(thinPoolTestVG, "declared", ""),
		thinPoolLV(thinPoolTestVG, "dropped-earlier", ""),
	}, "lvs", bytes.Buffer{}, nil)
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{*r.sdsCache.FindVG(thinPoolTestVG)}, "vgs", bytes.Buffer{}, nil)
	mc.EXPECT().LVChangeAddTag(gomock.Any(), thinPoolTestVG, "declared", declaredThinPoolTag(lvg.Name)).Return("lvchange", nil)

	requeueAfter, err := r.runEventReconcile(ctx, lvg, nil)
	require.NoError(t, err)
	assert.Zero(t, requeueAfter)
	assert.Equal(t, internal.ReasonApplied, readAppliedCondition(t, r, lvg.Name).Reason)
}
