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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
)

func dependencyReconciler(cl client.Client) *Reconciler {
	return NewReconciler(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), nil, nil,
		ReconcilerConfig{NodeName: "node-1", VolumeGroupScanInterval: time.Second, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures})
}

func TestReconcile_MissingLVMVolumeGroupIsReportedOnlyByTheNodeOfTheVolume(t *testing.T) {
	for name, tc := range map[string]struct {
		status *v1alpha1.LVMLogicalVolumeStatus
		writes bool
	}{
		"no status":    {},
		"no node":      {status: &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhasePending}},
		"another node": {status: &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, NodeName: "node-2"}},
		"this node":    {status: &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, NodeName: "node-1"}, writes: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{})
			llv := &v1alpha1.LVMLogicalVolume{ObjectMeta: v1.ObjectMeta{Name: "llv"}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "lost"}}
			require.NoError(t, cl.Create(ctx, llv))
			if tc.status != nil {
				llv.Status = tc.status
				require.NoError(t, cl.Status().Update(ctx, llv))
			}
			version := llv.ResourceVersion

			result, err := dependencyReconciler(cl).Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv.DeepCopy()})
			require.NoError(t, err)
			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(llv), got))
			assert.Equal(t, tc.writes, version != got.ResourceVersion)
			assert.Equal(t, tc.writes, result.RequeueAfter > 0)
		})
	}
}

func TestVolumesComeBackWhenTheirLVMVolumeGroupAppears(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cl := test_utils.NewFakeClient()
	for name, lvg := range map[string]string{"waiting-1": "lvg", "waiting-2": "lvg", "other": "other-lvg"} {
		require.NoError(t, cl.Create(ctx, &v1alpha1.LVMLogicalVolume{ObjectMeta: v1.ObjectMeta{Name: name}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: lvg}}))
	}

	informers := &informertest.FakeInformers{Scheme: cl.Scheme()}
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer queue.ShutDown()
	for _, src := range dependencyReconciler(cl).DependencySources(informers) {
		require.NoError(t, src.Start(ctx, queue))
		syncing, ok := src.(source.SyncingSource)
		require.True(t, ok)
		require.NoError(t, syncing.WaitForSync(ctx))
	}
	informer, err := informers.FakeInformerFor(ctx, &v1alpha1.LVMVolumeGroup{})
	require.NoError(t, err)

	lvgOn := func(nodes ...string) *v1alpha1.LVMVolumeGroup {
		lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: v1.ObjectMeta{Name: "lvg"}}
		for _, node := range nodes {
			lvg.Status.Nodes = append(lvg.Status.Nodes, v1alpha1.LVMVolumeGroupNode{Name: node})
		}
		return lvg
	}
	taken := func() []string {
		var names []string
		for queue.Len() > 0 {
			request, _ := queue.Get()
			queue.Done(request)
			names = append(names, request.Name)
		}
		return names
	}

	informer.Add(lvgOn("node-1"))
	assert.ElementsMatch(t, []string{"waiting-1", "waiting-2"}, taken())

	informer.Add(lvgOn("node-2"))
	informer.Add(lvgOn())
	assert.Empty(t, taken(), "a group that is not on this node yet")

	informer.Update(lvgOn(), lvgOn("node-1"))
	assert.ElementsMatch(t, []string{"waiting-1", "waiting-2"}, taken(), "the discoverer has described the node")

	recreated := lvgOn("node-1")
	recreated.UID = "another"
	informer.Update(lvgOn("node-1"), recreated)
	assert.ElementsMatch(t, []string{"waiting-1", "waiting-2"}, taken(), "the group was created again")

	withPool := lvgOn("node-1")
	withPool.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool"}}
	informer.Update(lvgOn("node-1"), withPool)
	assert.ElementsMatch(t, []string{"waiting-1", "waiting-2"}, taken(), "the thin pool was created after the group had been described")

	used := withPool.DeepCopy()
	used.Status.ThinPools[0].UsedSize = resource.MustParse("1Gi")
	informer.Update(withPool, used)
	informer.Update(used, lvgOn("node-1"))
	assert.Empty(t, taken(), "no new thin pool")

	informer.Update(lvgOn("node-1"), lvgOn("node-1"))
	informer.Delete(lvgOn("node-1"))
	assert.Empty(t, taken())
}
