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

package llv_extender

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/llv"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
)

// snapshotVolumeTags are the tags the agent wrote on the volume of a snapshot,
// spelled out: a change of the tag the agent reads must turn the test red.
const snapshotVolumeTags = "storage.deckhouse.io/enabled=true,storage.deckhouse.io/lvmLogicalVolumeSnapshotName=snap"

// tagVolume gives the volume name in the pool the tags of a snapshot. With
// cached, the cache of the scanner shows them too; without, only lvs does.
func (e *thinPoolEnv) tagVolume(name string, cached bool) {
	e.pool.mu.Lock()
	lv := e.pool.lvs[name]
	lv.LvTags = snapshotVolumeTags
	e.pool.lvs[name] = lv
	lvs := make([]internal.LVData, 0, len(e.pool.lvs))
	for _, lv := range e.pool.lvs {
		lvs = append(lvs, lv)
	}
	e.pool.mu.Unlock()
	if cached {
		e.r.sdsCache.StoreLVs(lvs, bytes.Buffer{})
	}
}

func (e *thinPoolEnv) setPhase(t *testing.T, name, phase string) {
	t.Helper()
	obj := e.llv(t, name)
	obj.Status.Phase = phase
	require.NoError(t, e.cl.Status().Update(context.Background(), obj))
}

// A volume of percent size is grown by this reconciler as well as by the main
// one, which is why the volume of a snapshot under its name is checked by
// both. The LVMLogicalVolume goes through the main reconciler first, which
// fails it, and then through this one, which must neither publish Created for
// the volume — when it is as big as asked for — nor extend it — when it is
// smaller. Without the check here the main reconciler alone keeps neither from
// happening.
func TestLLVExtenderLeavesTheVolumeOfASnapshot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		lvSize string
	}{
		{name: "smaller than asked for", lvSize: "100Mi"},
		{name: "as big as asked for", lvSize: "600Mi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newThinPoolEnv(t)
			env.addLLV(t, "snap", internal.Thin, poolName, "50%", bytesOf(tc.lvSize))
			env.setPhase(t, "snap", v1alpha1.PhasePending)
			env.tagVolume("snap", true)

			env.lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: testNodeName}}
			require.NoError(t, env.cl.Status().Update(ctx, env.lvg))
			env.r.sdsCache.StoreVGs([]internal.VGData{{VGName: poolVG}}, bytes.Buffer{})
			cmds := mock_utils.NewMockCommands(gomock.NewController(t))
			cmds.EXPECT().GetLV(gomock.Any(), poolVG, "snap").Return(env.pool.lvs["snap"], "lvs", bytes.Buffer{}, nil)
			main := llv.NewReconciler(env.cl, env.cl, logger.NewNop(), monitoring.GetMetrics(""), env.r.sdsCache, cmds, nil, llv.ReconcilerConfig{NodeName: testNodeName, LLVRequeueInterval: time.Second, VolumeGroupScanInterval: time.Second, ThinPools: env.locks, PoolFigures: noFigures})
			_, err := main.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: env.llv(t, "snap")})
			require.NoError(t, err)
			require.Equal(t, v1alpha1.PhaseFailed, env.llv(t, "snap").Status.Phase, "the main reconciler fails the volume")

			env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy())

			require.Zero(t, env.pool.extendCount(), "the volume of a snapshot is not extended")
			got := env.llv(t, "snap")
			require.Equal(t, v1alpha1.PhaseFailed, got.Status.Phase, "the volume of a snapshot is not published as Created")
			require.Equal(t, bytesOf(tc.lvSize), env.pool.size("snap"))
		})
	}
}

// The cache may still show the volume of the LVMLogicalVolume while LVM
// already holds the volume of a snapshot under its name. The extension checks
// the tags in the listing it reads under the lock of the pool and does not
// extend the volume of a snapshot.
func TestLLVExtenderChecksTheTagsListedUnderThePoolLock(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "snap", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	env.tagVolume("snap", false)

	env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy())

	require.Zero(t, env.pool.extendCount(), "the volume lvs lists with the tag of a snapshot is not extended")
	got := env.llv(t, "snap")
	require.Equal(t, v1alpha1.PhaseFailed, got.Status.Phase)
	require.Contains(t, got.Status.Reason, poolVG+"/snap")
}
