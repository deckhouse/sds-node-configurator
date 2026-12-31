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

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestReviewCreateObservationFailureNeedsRetry(t *testing.T) {
	ctx := context.Background()
	r, mc, group, vg, _ := creationBudgetFixture(t, 10<<30, 10<<30, 0)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1Gi"}, {Name: "second", Size: "1Gi"}}
	require.NoError(t, r.cl.Create(ctx, group))
	mc.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, nil)
	mc.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/example"}}, "pvs", bytes.Buffer{}, nil)
	mc.EXPECT().CreateVGLocal("vg", group.Name, []string{"/dev/example"}).Return("vgcreate", nil)
	mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/example"}).Return("udev", nil)
	mc.EXPECT().GetVG("vg").Return(vg, "vgs", bytes.Buffer{}, nil)
	mc.EXPECT().CreateThinPool(gomock.Any(), "first", "vg", gomock.Any(), int64(1<<30)).Return("lvcreate", nil)
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(nil, "lvs", bytes.Buffer{}, errors.New("temporary lvs read failure"))
	devices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Size: resource.MustParse("10Gi"), Path: "/dev/example", Consumable: true}}}
	retry, err := r.runEventReconcile(ctx, group, devices)
	require.ErrorContains(t, err, "temporary lvs read failure")
	var saved v1alpha1.LVMVolumeGroup
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), &saved))
	after := saved.DeepCopy()
	after.Spec.ThinPools[1].Size = "2Gi"
	accepted := r.ShouldReconcileUpdate(&saved, after)
	t.Logf("readback failure: retry=%s, error=%v, condition=%s, later spec edit accepted=%v", retry, err, appliedCondition(t, &saved).Reason, accepted)
	require.Positive(t, retry, "readback error must arrange another reconcile")
}

func TestReviewReplacementNeedsRetryAfterRemoval(t *testing.T) {
	ctx := context.Background()
	r, mc, group, vg, _ := creationBudgetFixture(t, 10<<30, 100<<20, 0)
	group.Status.VGUuid = vg.VGUUID
	group.Labels = map[string]string{internal.LVGMetadataNameLabelKey: group.Name}
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "new", Size: "1Gi"}}
	old := thinPoolLV("vg", "old", declaredThinPoolTag(group.Name))
	old.LVSize = resource.MustParse("9Gi")
	group.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "old", ActualSize: old.LVSize, Ready: true}}
	require.NoError(t, r.cl.Create(ctx, group))
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreLVs([]internal.LVData{old}, bytes.Buffer{})
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return([]internal.LVData{old}, "lvs", bytes.Buffer{}, nil)
	mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), "vg", "old").Return(true, "lvremove", nil)
	retry, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
	require.NoError(t, err)
	var saved v1alpha1.LVMVolumeGroup
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), &saved))
	afterScan := saved.DeepCopy()
	afterScan.Status.VGFree = resource.MustParse("9Gi")
	afterScan.Status.AllocatedSize = resource.MustParse("128Mi")
	afterScan.Status.ThinPools = nil
	accepted := r.ShouldReconcileUpdate(&saved, afterScan)
	t.Logf("old pool removed: retry=%s, message=%s, later free-space/pool-row update accepted=%v", retry, appliedCondition(t, &saved).Message, accepted)
	require.True(t, accepted, "space released by the old pool wakes its replacement")
	afterFree := saved.DeepCopy()
	afterFree.Status.VGFree = afterScan.Status.VGFree
	require.True(t, r.ShouldReconcileUpdate(&saved, afterFree), "the old row may still be present when discovery reports free space")
	require.False(t, r.ShouldReconcileUpdate(afterFree, afterScan), "removing the stale row alone must not trigger a second reconcile")
	require.Positive(t, retry, "freeing the old pool must arrange another reconcile")
}

func TestReviewUnplacedPoolRetriesUntilSpaceArrives(t *testing.T) {
	f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "new", Size: "1Gi"}}, nil, 0, 128*queueMi)
	ctx := context.Background()
	first, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
	require.NoError(t, err)
	require.Equal(t, f.r.requeueInterval(), first)
	require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), f.group))
	require.Contains(t, appliedCondition(t, f.group).Message, "thin pool new is not created yet")
	second, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
	require.NoError(t, err)
	require.Greater(t, second, first, "an unchanged shortage backs off")
	require.False(t, f.created["new"])
	// Space can come from outside this reconciliation, without removing a pool.
	f.free = 2 * queueGi
	require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), f.group))
	retry, err := f.r.reconcileLVGUpdateFunc(ctx, f.group, nil)
	require.NoError(t, err)
	require.Zero(t, retry)
	require.True(t, f.created["new"])
	require.Equal(t, f.r.requeueInterval(), f.r.noProgressRequeueAfter(f.group, "ThinPoolDeferred"), "successful placement resets the backoff")
}
