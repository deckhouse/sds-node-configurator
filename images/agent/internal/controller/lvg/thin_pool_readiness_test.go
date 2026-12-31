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

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
)

// Create drops status when the resource has a status subresource. The optional
// rows model a publisher writing before the import's condition update.
type importedPoolStatusClient struct {
	client.Client
	rows []v1alpha1.LVMVolumeGroupThinPoolStatus
}

func (c importedPoolStatusClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if group, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
		group.Status = v1alpha1.LVMVolumeGroupStatus{}
		if err := c.Client.Create(ctx, group, opts...); err != nil {
			return err
		}
		group.Status.ThinPools = c.rows
		return c.Client.Status().Update(ctx, group)
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestThinPoolRowsGateEveryDiscoveryPath(t *testing.T) {
	for _, path := range []string{"update", "no-diff", "import"} {
		for _, state := range []string{"empty", "partial", "complete-unreadable", "no-pools"} {
			t.Run(path+"/"+state, func(t *testing.T) {
				ctx := context.Background()
				base := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.BlockDevice{})
				bd := bdRaceBlockDevice(true)
				require.NoError(t, base.Create(ctx, bd))
				c := bdRaceCache(t)
				if state != "no-pools" {
					c.StoreLVs([]internal.LVData{
						{VGName: bdRaceVGName, VGUuid: bdRaceVGUUID, LVName: "a", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Gi")},
						{VGName: bdRaceVGName, VGUuid: bdRaceVGUUID, LVName: "b", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Gi")},
					}, bytes.Buffer{})
				}
				rows := []v1alpha1.LVMVolumeGroupThinPoolStatus(nil)
				if state == "partial" {
					rows = append(rows, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "a"})
				}
				if state == "complete-unreadable" {
					rows = append(rows, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "b", Ready: false, Message: "unreadable"}, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "a", Ready: true})
				}
				d := bdRaceDiscoverer(t, base, UncachedReader{Reader: base}, c)
				candidates, err := d.GetLVMVolumeGroupCandidates(ctx, map[string]v1alpha1.BlockDevice{bd.Name: *bd})
				require.NoError(t, err)
				require.Len(t, candidates, 1)
				candidate := candidates[0]
				if state != "no-pools" {
					require.Len(t, candidate.StatusThinPools, 2)
				}
				group := bdRaceLVG()
				kept := metav1.Condition{Type: "AgentReady", Status: metav1.ConditionTrue, Reason: "Kept", Message: "controller condition"}
				if path == "import" {
					vg := *c.FindVG(bdRaceVGName)
					vg.VGTags = "storage.deckhouse.io/enabled=true"
					c.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
					setDiscovererClient(d, importedPoolStatusClient{Client: base, rows: rows})
				} else {
					// A spec pool not found in LVM must not hold readiness.
					group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "never-created", Size: "1Gi"}}
					group.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"test": "selected"}}
					require.NoError(t, base.Create(ctx, group))
					if path == "no-diff" {
						require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, group, candidate))
						require.False(t, hasLVMVolumeGroupDiff(d.log, *group, candidate))
					} else {
						group.Status.VGSize = resource.Quantity{}
					}
					group.Status.ThinPools = rows
					group.Status.Conditions = []metav1.Condition{kept}
					require.NoError(t, base.Status().Update(ctx, group))
					require.Equal(t, path == "update", hasLVMVolumeGroupDiff(d.log, *group, candidate))
				}
				waiting := state == "empty" || state == "partial"
				requeue := d.LVMVolumeGroupDiscoverReconcile(ctx)
				var groups v1alpha1.LVMVolumeGroupList
				require.NoError(t, base.List(ctx, &groups))
				require.Len(t, groups.Items, 1)
				group = &groups.Items[0]
				ready := conditions.Get(group.Status.Conditions, internal.TypeVGReady)
				require.NotNil(t, ready)
				if waiting {
					require.Equal(t, metav1.ConditionUnknown, ready.Status)
					require.Equal(t, "WaitingForThinPoolStatus", ready.Reason)
					require.True(t, requeue, "cache lag needs an interval retry")
				} else {
					require.Equal(t, metav1.ConditionTrue, ready.Status)
					require.False(t, requeue)
				}
				require.True(t, equality.Semantic.DeepEqual(rows, group.Status.ThinPools), "discovery must never write pool rows")
				if path == "import" {
					require.Equal(t, metav1.ConditionTrue, conditions.Get(group.Status.Conditions, internal.TypeVGConfigurationApplied).Status)
				} else {
					require.Equal(t, kept.Reason, conditions.Get(group.Status.Conditions, kept.Type).Reason)
					require.Nil(t, conditions.Get(group.Status.Conditions, internal.TypeVGConfigurationApplied))
				}
				if waiting {
					group.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "a"}, {Name: "b", Ready: false}}
					require.NoError(t, base.Status().Update(ctx, group))
					require.False(t, d.LVMVolumeGroupDiscoverReconcile(ctx))
					require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), group))
					require.Equal(t, metav1.ConditionTrue, conditions.Get(group.Status.Conditions, internal.TypeVGReady).Status)
				}
			})
		}
	}
}

func TestThinPoolRowsGateAcceptableFalseAndRecheckAfterConflict(t *testing.T) {
	for _, change := range []string{"none", "appear", "disappear"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			d := setupDiscoverer(&DiscovererConfig{NodeName: "node"})
			base := d.cl
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "old"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"}}}
			rows := []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "a", Ready: false}}
			if change == "disappear" {
				group.Status.ThinPools = rows
			}
			require.NoError(t, base.Create(ctx, group))
			cl := &publicationInterleavingClient{Client: base}
			cl.beforeWrite = func(n int) error {
				// First write publishes nodes and sizes, second decides VGReady.
				if n != 2 || change == "none" {
					return nil
				}
				fresh := &v1alpha1.LVMVolumeGroup{}
				require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), fresh))
				fresh.Status.ThinPools = nil
				if change == "appear" {
					fresh.Status.ThinPools = rows
				}
				require.NoError(t, base.Status().Update(ctx, fresh))
				return apierrors.NewConflict(schema.GroupResource{Resource: "lvmvolumegroups"}, group.Name, errors.New("concurrent pool publication"))
			}
			setDiscovererClient(d, cl)
			candidate := internal.LVMVolumeGroupCandidate{ActualVGNameOnTheNode: "vg", VGSize: resource.MustParse("1Ti"), Nodes: map[string][]internal.LVMVGDevice{"node": {}}, UnnamedPVs: []string{"/dev/missing"}, StatusThinPools: []internal.ThinPoolInput{{LV: internal.LVData{LVName: "a"}}}}
			require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, group, candidate))
			ready := conditions.Get(group.Status.Conditions, internal.TypeVGReady)
			require.NotNil(t, ready)
			if change == "appear" {
				require.Equal(t, metav1.ConditionFalse, ready.Status)
				require.Equal(t, internal.ReasonBlockDeviceNotFound, ready.Reason)
			} else {
				require.Equal(t, metav1.ConditionUnknown, ready.Status)
				require.Equal(t, "WaitingForThinPoolStatus", ready.Reason)
			}
		})
	}
}

func TestFiguresPublisherWakesDiscoveryOnlyForAddedNames(t *testing.T) {
	ctx := context.Background()
	p, cl, pass, lvs := newPublication(t)
	wakeups := make(chan struct{}, 1)
	p.DiscoveryWakeups = wakeups
	require.NoError(t, p.Publish(ctx, pass))
	require.Len(t, wakeups, 1, "adding the first pool must wake discovery")
	<-wakeups
	require.NoError(t, p.Publish(ctx, pass))
	require.Empty(t, wakeups, "settled publication must stop the feedback loop")
	// Changing the allocation limit changes figures without adding a name.
	group := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", AllocationLimit: "300%"}}
	require.NoError(t, cl.Update(ctx, group))
	writes := cl.writes
	require.NoError(t, p.Publish(ctx, pass))
	require.Greater(t, cl.writes, writes)
	require.Empty(t, wakeups)
	// Cross a published occupancy cell (0.1% of this 1 TiB pool).
	// Occupancy changes alone must not start another discovery pass either.
	for key, pool := range pass.Pools {
		pool.Status.DataUsedBytes += 2 << 30
		pass.Pools[key] = pool
	}
	writes = cl.writes
	require.NoError(t, p.Publish(ctx, pass))
	require.Greater(t, cl.writes, writes)
	require.Empty(t, wakeups)
	// A removed pool does not need a readiness recheck.
	p.Source.Cache.StoreLVs(nil, bytes.Buffer{})
	require.NoError(t, p.Publish(ctx, pass))
	require.Empty(t, wakeups)
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	// Notifications coalesce and never block a measurement pass.
	wakeups <- struct{}{}
	require.NoError(t, p.Publish(ctx, pass))
	require.Len(t, wakeups, 1)
}

func TestFiguresPublisherWakeupFollowsSuccessfulRetry(t *testing.T) {
	for _, result := range []string{"forbidden", "deleted", "replaced", "conflict-add", "conflict-already-added"} {
		t.Run(result, func(t *testing.T) {
			ctx := context.Background()
			p, cl, pass, _ := newPublication(t)
			wakeups := make(chan struct{}, 1)
			p.DiscoveryWakeups = wakeups
			intercepted := &publicationInterleavingClient{Client: cl}
			intercepted.beforeWrite = func(n int) error {
				if n != 1 {
					return nil
				}
				group := &v1alpha1.LVMVolumeGroup{}
				require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
				switch result {
				case "forbidden":
					return apierrors.NewForbidden(schema.GroupResource{Resource: "lvmvolumegroups"}, group.Name, errors.New("denied"))
				case "deleted":
					require.NoError(t, cl.Delete(ctx, group))
					return apierrors.NewNotFound(schema.GroupResource{Resource: "lvmvolumegroups"}, group.Name)
				case "replaced":
					require.NoError(t, cl.Delete(ctx, group))
					group.ResourceVersion = ""
					group.UID = "replacement"
					require.NoError(t, cl.Create(ctx, group))
				case "conflict-already-added":
					// Another publisher won. The retried mutation must forget its earlier
					// intention to notify; this successful update adds no names.
					require.NoError(t, p.Publish(ctx, pass))
					require.Len(t, wakeups, 1)
					<-wakeups
				}
				return apierrors.NewConflict(schema.GroupResource{Resource: "lvmvolumegroups"}, group.Name, errors.New("changed"))
			}
			original := p.Client
			p.Client = intercepted
			// The competing publisher above must use the unwrapped client.
			intercepted.beforeWrite = func(hook func(int) error) func(int) error {
				return func(n int) error {
					p.Client = original
					defer func() { p.Client = intercepted }()
					return hook(n)
				}
			}(intercepted.beforeWrite)
			err := p.Publish(ctx, pass)
			if result == "forbidden" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if result == "conflict-add" {
				require.Len(t, wakeups, 1)
			} else {
				require.Empty(t, wakeups)
			}
		})
	}
}

// A pool-row wait is local to one group; the rest of the node's pass still runs.
func TestThinPoolWaitStillUpdatesNodeMetrics(t *testing.T) {
	ctx := context.Background()
	base := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.BlockDevice{})
	require.NoError(t, base.Create(ctx, bdRaceBlockDevice(true)))
	c := bdRaceCache(t)
	c.StoreLVs([]internal.LVData{{VGName: bdRaceVGName, VGUuid: bdRaceVGUUID, LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Gi")}}, bytes.Buffer{})
	waiting := bdRaceLVG()
	require.NoError(t, base.Create(ctx, waiting))
	other := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "metrics-other-group"},
		Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "metrics-other-vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: bdRaceNode}},
		Status: v1alpha1.LVMVolumeGroupStatus{
			VGSize: resource.MustParse("23Gi"),
			Nodes:  []v1alpha1.LVMVolumeGroupNode{{Name: bdRaceNode, FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{Name: "file", Size: resource.MustParse("3Gi")}}}},
		},
	}
	require.NoError(t, base.Create(ctx, other))
	d := bdRaceDiscoverer(t, base, UncachedReader{Reader: base}, c)
	// Seed old samples to distinguish refresh from values left by another pass.
	old := other.DeepCopy()
	old.Status.VGSize = resource.MustParse("1Gi")
	old.Status.Nodes[0].FileDevices[0].Size = resource.MustParse("1Gi")
	require.Empty(t, d.metrics.UpdateLVGStatusMetrics(map[string]v1alpha1.LVMVolumeGroup{old.Name: *old}))
	d.metrics.UpdateFileDeviceMetrics(map[string]v1alpha1.LVMVolumeGroup{old.Name: *old}, nil, nil)
	before := testutil.ToFloat64(d.metrics.ReconcilesCountTotal(DiscovererName))
	require.True(t, d.LVMVolumeGroupDiscoverReconcile(ctx), "the pool-row wait still requests a retry")
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(waiting), waiting))
	require.True(t, waitingForThinPoolStatus(waiting))
	assert.Equal(t, float64(other.Status.VGSize.Value()), testutil.ToFloat64(d.metrics.LVGVGSizeBytes(other.Name, other.Spec.ActualVGNameOnTheNode)))
	assert.Equal(t, before+1, testutil.ToFloat64(d.metrics.ReconcilesCountTotal(DiscovererName)), "the pass must reach its final accounting")
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	var found bool
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_file_device_size_bytes" {
			continue
		}
		for _, sample := range family.Metric {
			for _, label := range sample.Label {
				if label.GetName() == "lvg_name" && label.GetValue() == other.Name {
					found = true
					assert.Equal(t, float64(other.Status.Nodes[0].FileDevices[0].Size.Value()), sample.GetGauge().GetValue())
				}
			}
		}
	}
	require.True(t, found, "the other group's file device must be published")
}
