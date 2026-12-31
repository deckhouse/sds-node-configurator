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
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

func TestReviewUnplacedRetryMustNotRecreateMissingPublishedPool(t *testing.T) {
	ctx := context.Background()
	fQueue := workqueue.NewTypedDelayingQueue[client.ObjectKey]()
	t.Cleanup(fQueue.ShutDown)
	stop := context.AfterFunc(testQueueContext(t), fQueue.ShutDown)
	defer stop()
	specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Gi"}, {Name: "new", Size: "2Gi"}}
	f := newQueueFixture(t, specs, map[string][2]uint64{"pool": {queueGi, 8 * queueMi}}, 8*queueMi, 128*queueMi)
	refresh := func() { require.NoError(t, f.r.cl.Get(ctx, client.ObjectKeyFromObject(f.group), f.group)) }
	f.group.Labels = map[string]string{internal.LVGMetadataNameLabelKey: f.group.Name}
	require.NoError(t, f.r.cl.Update(ctx, f.group))
	f.group.Status.VGUuid = "uuid"
	require.NoError(t, f.r.cl.Status().Update(ctx, f.group))
	publisher := &FiguresPublisher{Client: f.r.cl, Source: f.r.poolStatusSource, Node: f.r.cfg.NodeName, Log: f.r.log}
	require.NoError(t, publisher.Publish(ctx, f.r.poolStatusSource.Figures.Latest()))
	refresh()
	require.Len(t, f.group.Status.ThinPools, 1)
	f.r.cfg.VolumeGroupScanInterval = time.Millisecond
	retry, err := f.r.runEventReconcile(ctx, f.group, nil)
	require.NoError(t, err)
	require.Positive(t, retry, "the new unplaced pool schedules an automatic retry")
	require.False(t, f.created["pool"])
	fQueue.AddAfter(client.ObjectKeyFromObject(f.group), retry)
	// The next scan loses a previously published pool while another pool waits.
	f.lvs = slices.DeleteFunc(f.lvs, func(lv internal.LVData) bool { return lv.LVName == "pool" || lv.LVName == "[pool_tmeta]" })
	f.free += queueGi + 8*queueMi
	f.r.sdsCache.StoreVGLogicalVolumes("vg", f.lvs)
	refresh()
	d := setupDiscoverer(nil)
	d.cfg.NodeName = f.r.cfg.NodeName
	setDiscovererClient(d, f.r.cl)
	accepted, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, []internal.LVMVolumeGroupCandidate{{ActualVGNameOnTheNode: "vg"}}, map[string]v1alpha1.LVMVolumeGroup{"vg": *f.group.DeepCopy()})
	require.NoError(t, err)
	require.Empty(t, accepted)
	require.NoError(t, publisher.Publish(ctx, thinpoolusage.Pass{}))
	refresh()
	require.Len(t, f.group.Status.ThinPools, 1)
	require.False(t, f.group.Status.ThinPools[0].Ready)
	condition := meta.FindStatusCondition(f.group.Status.Conditions, internal.TypeVGReady)
	require.NotNil(t, condition)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, internal.ReasonScanFailed, condition.Reason)
	// The workqueue's timed retry is independent of the discovery candidate filter.
	key, shutdown := fQueue.Get()
	require.False(t, shutdown)
	refresh()
	_, err = f.r.runEventReconcile(ctx, f.group, nil)
	fQueue.Done(key)
	require.NoError(t, err)
	t.Logf("ScanFailed and retained row: automatic retry recreated published pool=%v", f.created["pool"])
	require.False(t, f.created["pool"], "a retained row must prevent automatic recreation on timed retries too")
	refresh()
	require.Len(t, f.group.Status.ThinPools, 1)
	require.False(t, f.group.Status.ThinPools[0].Ready)
	require.Equal(t, internal.ReasonScanFailed, meta.FindStatusCondition(f.group.Status.Conditions, internal.TypeVGReady).Reason)
}

// A queue with no retry must fail a test instead of blocking the suite forever.
func testQueueContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestMissingPublishedPoolCreationGuardUsesVGIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, uuid, row string
		created         bool
	}{
		{"same VG and pool", "uuid", "pool", false},
		{"replacement VG", "old-vg", "pool", true},
		{"unknown VG identity", "", "pool", true},
		{"new spec pool", "uuid", "other", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Gi"}}, nil, 8*queueMi, 2*queueGi)
			f.group.Status.VGUuid = tc.uuid
			f.group.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: tc.row, Ready: false}}
			require.NoError(t, f.r.cl.Status().Update(context.Background(), f.group))
			_, err := f.r.runEventReconcile(context.Background(), f.group, nil)
			require.NoError(t, err)
			require.Equal(t, tc.created, f.created["pool"])
		})
	}
}
