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

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestReviewNewGroupUnplacedPoolSchedulesRetry(t *testing.T) {
	const size = uint64(2) << 40
	r, commands, group, vg, _ := creationBudgetFixture(t, size, size, 0)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1536Gi", AllocationLimit: "150%"}, {Name: "second", Size: "1Ti", AllocationLimit: "150%"}}
	devices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Size: *byteQuantity(size), Path: "/dev/example", Consumable: true}}}
	ctx := context.Background()
	group.Labels = map[string]string{internal.LVGMetadataNameLabelKey: group.Name}
	var scanned *v1alpha1.LVMVolumeGroup
	require.NoError(t, r.cl.Create(ctx, group))

	failure43 := r.validateLVGForCreateFunc(ctx, group, devices)
	valid, reason := failure43.message == "", failure43.message
	require.True(t, valid, reason)

	l := newLVMState(t, vg, size, nil)
	commands.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/example"}}, "pvs", bytes.Buffer{}, nil)
	commands.EXPECT().CreateVGLocal("vg", "many", []string{"/dev/example"}).Return("vgcreate", nil)
	commands.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/example"}).Return("udev", nil)
	commands.EXPECT().GetVG("vg").Return(vg, "vgs", bytes.Buffer{}, nil)
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		if scanned == nil {
			fresh := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), fresh))
			before := fresh.DeepCopy()
			fresh.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: group.Spec.Local.NodeName}}
			require.False(t, r.ShouldReconcileUpdate(before, fresh), "discovery while Creating is filtered")
			require.NoError(t, r.cl.Status().Update(ctx, fresh))
			scanned = fresh.DeepCopy()
		}
		return append([]internal.LVData(nil), l.lvs...), "lvs", bytes.Buffer{}, nil
	})
	l.expect(commands)

	retry, err := r.reconcileLVGCreateFunc(ctx, group, devices)
	require.NoError(t, err)
	require.NotNil(t, scanned)
	saved := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), saved))
	require.False(t, r.ShouldReconcileUpdate(scanned, saved), "completion of Creating is filtered after discovery already wrote the nodes")
	afterFree := saved.DeepCopy()
	afterFree.Status.VGFree = resource.MustParse("2Ti")
	require.True(t, r.ShouldReconcileUpdate(saved, afterFree), "new free space wakes the unplaced second pool")
	require.False(t, r.ShouldReconcileUpdate(afterFree, afterFree.DeepCopy()), "the same observation must not wake the group again")
	require.Positive(t, retry, "unplaced pools need retry on create too")
	require.True(t, l.created["first"], "the first pool in the spec is created")
	require.False(t, l.created["second"], "the second pool does not fit next to the first")
}
