//go:build ce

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
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// Unsupported cleanup must leave the ordinary or source LLV intact. The mock
// permits only the ownership query; deleting the LV is an unexpected call.
func TestLogicalVolumeDeletionCleanupUnsupported(t *testing.T) {
	for _, source := range []bool{false, true} {
		for _, method := range []string{v1alpha1.VolumeCleanupRandomFillSinglePass, v1alpha1.VolumeCleanupRandomFillThreePass, v1alpha1.VolumeCleanupDiscard} {
			name := "ordinary/" + method
			if source {
				name = "source/" + method
			}
			t.Run(name, func(t *testing.T) {
				cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{})
				obj := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "volume", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}}, Spec: v1alpha1.LVMLogicalVolumeSpec{ActualLVNameOnTheNode: "lv", Type: internal.Thin, Thin: &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: "pool"}, VolumeCleanup: &method}}
				if source {
					obj.Spec.Source = &v1alpha1.LVMLogicalVolumeSource{Kind: "LVMLogicalVolumeSnapshot", Name: "origin"}
				}
				require.NoError(t, cl.Create(context.Background(), obj))
				before := obj.DeepCopy()
				sdsCache := cache.New()
				sdsCache.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "lv", PoolName: "pool", ThinID: "17"}, {VGName: "vg", LVName: "pool", MetadataLv: "meta", LVDmPath: "/test/pool"}, {VGName: "vg", LVName: "meta", LVDmPath: "/test/meta"}}, bytes.Buffer{})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				cmds := mock_utils.NewMockCommands(gomock.NewController(t))
				cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").DoAndReturn(func(context.Context, string, string) (internal.LVData, string, bytes.Buffer, error) {
					// If cleanup is accidentally enabled, cancellation stops ThinDump
					// before any process starts and gives a different error.
					cancel()
					return internal.LVData{VGName: "vg", LVName: "lv", LVUuid: "delete-uuid", PoolName: "pool", LVAttr: "Vwi-a-tz--", ThinID: "23", LvTags: utils.LLVTag("volume")}, "lvs", bytes.Buffer{}, nil
				})
				r := NewReconciler(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), sdsCache, cmds, nil, ReconcilerConfig{ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures})
				group := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg"}}
				retry, err := r.reconcileLLVDeleteFunc(ctx, obj, group)
				require.EqualError(t, err, "volume cleanup is not supported in your edition")
				require.False(t, retry)
				require.Equal(t, before, obj, "unsupported cleanup must preserve the object and finalizer")
				stored := &v1alpha1.LVMLogicalVolume{}
				require.NoError(t, cl.Get(context.Background(), client.ObjectKeyFromObject(obj), stored))
				require.Equal(t, before, stored, "unsupported cleanup must not persist a phase or finalizer change")
				require.Empty(t, r.runningCleanups.status, "unsupported cleanup must not claim the LV")
			})
		}
	}
}
