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
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	mock_utils "github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
)

func TestThinPoolPresentOnNodeMissingFromCache(t *testing.T) {
	ctx := context.Background()
	r, _, group, vg, _ := creationBudgetFixture(t, 10*queueGi, 8*queueGi, 0)
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	r.commands = mc
	r.cfg.CmdDeadlineDuration = time.Second
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Gi"}}
	group.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied, Message: "all configuration has been applied", LastTransitionTime: metav1.Now()}}
	require.NoError(t, r.cl.Create(ctx, group))
	var writes []metav1.Condition
	record := func(subresource string, obj client.Object) {
		if subresource == "status" {
			for _, condition := range obj.(*v1alpha1.LVMVolumeGroup).Status.Conditions {
				if condition.Type == internal.TypeVGConfigurationApplied {
					writes = append(writes, condition)
				}
			}
		}
	}
	r.cl = interceptor.NewClient(r.cl.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subresource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			record(subresource, obj)
			return cl.SubResource(subresource).Update(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, subresource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			record(subresource, obj)
			return cl.SubResource(subresource).Patch(ctx, obj, patch, opts...)
		},
	})
	// LVGClient retains its constructor's client; wrap its writes too.
	r.lvgCl = repository.NewLVGClient(r.cl, r.cl, r.log, r.metrics, r.cfg.NodeName, ReconcilerName, nil)
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", nil)
	live := thinPoolLV("vg", "pool", declaredThinPoolTag(group.Name))
	live.LVSize = *byteQuantity(queueGi)
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return([]internal.LVData{live}, "lvs", bytes.Buffer{}, nil)
	// No probe or create expectation: neither command may run for an existing pool.
	retry, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
	require.NoError(t, err)
	require.Zero(t, retry)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	require.Equal(t, metav1.ConditionTrue, appliedCondition(t, group).Status)
	require.Equal(t, internal.ReasonApplied, appliedCondition(t, group).Reason)
	require.NotEmpty(t, writes, "the status recorder must see the final Applied write")
	for _, condition := range writes {
		require.NotEqual(t, metav1.ConditionFalse, condition.Status,
			"existing pool must never produce False, including transient writes: %+v", condition)
	}
}

func TestThinPoolAbsenceReadFailureRetriesWithoutCreation(t *testing.T) {
	for _, readErr := range []error{errors.New("lvs unavailable"), context.DeadlineExceeded} {
		t.Run(readErr.Error(), func(t *testing.T) {
			ctx := context.Background()
			r, _, group, vg, _ := creationBudgetFixture(t, 10*queueGi, 8*queueGi, 0)
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			r.commands = mc
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Gi"}}
			require.NoError(t, r.cl.Create(ctx, group))
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", nil)
			mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
			mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").DoAndReturn(func(readCtx context.Context, _ string) ([]internal.LVData, string, bytes.Buffer, error) {
				_, bounded := readCtx.Deadline()
				require.True(t, bounded, "the live read must have the command deadline")
				return nil, "lvs", bytes.Buffer{}, readErr
			})
			retry, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
			require.NoError(t, err, "the retry is scheduled even when the condition write succeeds")
			require.Positive(t, retry)
			require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
			condition := appliedCondition(t, group)
			require.Equal(t, metav1.ConditionFalse, condition.Status)
			require.Equal(t, internal.ReasonThinPoolReconcileFailed, condition.Reason)
			require.Contains(t, condition.Message, readErr.Error())
		})
	}
}
