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

package controller

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

// newFakeClientWithLVGSetStatus mirrors NewFakeClient but declares the status
// subresource for LVMVolumeGroupSet, which provideLVMVolumeGroupsPerNode writes
// through as it records each created LVMVolumeGroup.
func newFakeClientWithLVGSetStatus() client.WithWatch {
	s := scheme.Scheme
	_ = metav1.AddMetaToScheme(s)
	_ = v1alpha1.AddToScheme(s)
	_ = v1.AddToScheme(s)

	return fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1alpha1.LVMVolumeGroupSet{}).
		Build()
}

// A file-only LVMVolumeGroupSet template carries no blockDeviceSelector;
// the child LVMVolumeGroup is admitted only if configureLVGBySet copies
// fileDevices over. Without it the child has neither selector nor
// fileDevices and is rejected by its own CEL rule.
func TestConfigureLVGBySet_CopiesFileDevices(t *testing.T) {
	fileDevices := []v1alpha1.LVMVolumeGroupFileDeviceSpec{
		{Name: "d50g", Directory: "/data/lvm-backing", Size: resource.MustParse("50Gi")},
	}
	lvgSet := &v1alpha1.LVMVolumeGroupSet{
		ObjectMeta: metav1.ObjectMeta{Name: "set-a"},
		Spec: v1alpha1.LVMVolumeGroupSetSpec{
			LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{
				ActualVGNameOnTheNode: "vg-file",
				Type:                  "Local",
				FileDevices:           fileDevices,
			},
		},
	}

	lvg := configureLVGBySet(lvgSet, v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-0"}})

	assert.Equal(t, fileDevices, lvg.Spec.FileDevices)
	assert.Nil(t, lvg.Spec.BlockDeviceSelector)
	assert.Equal(t, "node-0", lvg.Spec.Local.NodeName)
}

// Editing fileDevices on the set template (the documented "add an entry to
// grow capacity" flow) must propagate to already-created child LVGs.
func TestUpdateLVMVolumeGroupByConfiguredFromSet_PropagatesFileDevices(t *testing.T) {
	configured := &v1alpha1.LVMVolumeGroup{
		Spec: v1alpha1.LVMVolumeGroupSpec{
			FileDevices: []v1alpha1.LVMVolumeGroupFileDeviceSpec{
				{Name: "d10g", Directory: "/data", Size: resource.MustParse("10Gi")},
				{Name: "d20g", Directory: "/data", Size: resource.MustParse("20Gi")},
			},
		},
	}
	existing := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "set-a-0"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			FileDevices: []v1alpha1.LVMVolumeGroupFileDeviceSpec{
				{Name: "d10g", Directory: "/data", Size: resource.MustParse("10Gi")},
			},
		},
	}

	ctx := context.Background()
	cl := NewFakeClient()
	assert.NoError(t, cl.Create(ctx, existing))

	updated, err := updateLVMVolumeGroupByConfiguredFromSet(ctx, cl, existing, configured)
	assert.NoError(t, err)
	assert.True(t, updated)
	stored := &v1alpha1.LVMVolumeGroup{}
	if assert.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(existing), stored)) {
		assert.Equal(t, configured.Spec.FileDevices, stored.Spec.FileDevices)
	}
}

func TestConfigureLVGBySet_CopiesReleaseEmptyBlockDevices(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		lvgSet := &v1alpha1.LVMVolumeGroupSet{
			ObjectMeta: metav1.ObjectMeta{Name: "set-a"},
			Spec: v1alpha1.LVMVolumeGroupSetSpec{
				LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{
					ActualVGNameOnTheNode:    "vg-data",
					Type:                     "Local",
					BlockDeviceSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"pool": "a"}},
					ReleaseEmptyBlockDevices: enabled,
				},
			},
		}

		lvg := configureLVGBySet(lvgSet, v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-0"}})

		assert.Equal(t, enabled, lvg.Spec.ReleaseEmptyBlockDevices)
	}
}

func TestUpdateLVMVolumeGroupByConfiguredFromSet_PropagatesReleaseEmptyBlockDevices(t *testing.T) {
	ctx := context.Background()
	for _, enabled := range []bool{true, false} {
		configured := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ReleaseEmptyBlockDevices: enabled}}
		existing := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{Name: "set-a-0"},
			Spec:       v1alpha1.LVMVolumeGroupSpec{ReleaseEmptyBlockDevices: !enabled},
		}
		cl := NewFakeClient()
		assert.NoError(t, cl.Create(ctx, existing))

		updated, err := updateLVMVolumeGroupByConfiguredFromSet(ctx, cl, existing, configured)
		assert.NoError(t, err)
		assert.True(t, updated)
		assert.Equal(t, enabled, existing.Spec.ReleaseEmptyBlockDevices)

		stored := &v1alpha1.LVMVolumeGroup{}
		assert.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(existing), stored))
		assert.Equal(t, enabled, stored.Spec.ReleaseEmptyBlockDevices)

		updated, err = updateLVMVolumeGroupByConfiguredFromSet(ctx, cl, existing, configured)
		assert.NoError(t, err)
		assert.False(t, updated)
	}
}

// Existing children are matched by (node, VG name), not by generated name:
// configureLVGNameFromSet hands out the first free name, which need not be the
// one the node's group has, so matching by name would mint a duplicate LVG for
// a node that already has one — and a second backing file with it.
func TestMatchConfiguredLVGWithExistingOne(t *testing.T) {
	configured := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "set-a-3"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg-file",
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-0"},
		},
	}

	t.Run("matches_same_node_and_vg_under_a_different_name", func(t *testing.T) {
		existing := map[string]v1alpha1.LVMVolumeGroup{
			"set-a-0": {
				ObjectMeta: metav1.ObjectMeta{Name: "set-a-0"},
				Spec: v1alpha1.LVMVolumeGroupSpec{
					ActualVGNameOnTheNode: "vg-file",
					Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-0"},
				},
			},
		}

		got := matchConfiguredLVGWithExistingOne(configured, existing)
		if assert.NotNil(t, got) {
			assert.Equal(t, "set-a-0", got.Name)
		}
	})

	t.Run("does_not_match_another_node", func(t *testing.T) {
		existing := map[string]v1alpha1.LVMVolumeGroup{
			"set-a-0": {
				ObjectMeta: metav1.ObjectMeta{Name: "set-a-0"},
				Spec: v1alpha1.LVMVolumeGroupSpec{
					ActualVGNameOnTheNode: "vg-file",
					Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-1"},
				},
			},
		}

		assert.Nil(t, matchConfiguredLVGWithExistingOne(configured, existing))
	})

	t.Run("does_not_match_another_vg_on_the_same_node", func(t *testing.T) {
		existing := map[string]v1alpha1.LVMVolumeGroup{
			"other": {
				ObjectMeta: metav1.ObjectMeta{Name: "other"},
				Spec: v1alpha1.LVMVolumeGroupSpec{
					ActualVGNameOnTheNode: "vg-block",
					Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-0"},
				},
			},
		}

		assert.Nil(t, matchConfiguredLVGWithExistingOne(configured, existing))
	})
}

// The fleet rollout: a file-only set must create exactly one LVMVolumeGroup per
// selected node, each carrying the template's fileDevices and its own node
// name. Nothing here depends on BlockDevices — that is the whole point of
// spec.fileDevices, and a regression that reintroduced such a dependency would
// silently produce zero LVGs on a diskless fleet.
func TestProvideLVMVolumeGroupsPerNode_CreatesOneFileBackedLVGPerNode(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()

	fileDevices := []v1alpha1.LVMVolumeGroupFileDeviceSpec{
		{Name: "d10g", Directory: "/var/lib/deckhouse/sds/file-devices", Size: resource.MustParse("10Gi")},
	}
	lvgSet := &v1alpha1.LVMVolumeGroupSet{
		ObjectMeta: metav1.ObjectMeta{Name: "set-a"},
		Spec: v1alpha1.LVMVolumeGroupSetSpec{
			Strategy: strategyPerNode,
			LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{
				Metadata:              v1alpha1.LVMVolumeGroupTemplateMeta{Labels: map[string]string{"set": "a"}},
				ActualVGNameOnTheNode: "vg-file",
				Type:                  "Local",
				FileDevices:           fileDevices,
			},
		},
	}
	assert.NoError(t, cl.Create(ctx, lvgSet))

	nodes := map[string]v1.Node{
		"node-0": {ObjectMeta: metav1.ObjectMeta{Name: "node-0"}},
		"node-1": {ObjectMeta: metav1.ObjectMeta{Name: "node-1"}},
	}

	assert.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cl, cl, logger.NewNop(), monitoring.GetMetrics(""), lvgSet, nodes))

	var created v1alpha1.LVMVolumeGroupList
	assert.NoError(t, cl.List(ctx, &created))
	assert.Len(t, created.Items, len(nodes))

	byNode := map[string]v1alpha1.LVMVolumeGroup{}
	for _, lvg := range created.Items {
		byNode[lvg.Spec.Local.NodeName] = lvg
	}
	assert.Len(t, byNode, len(nodes), "every node must get its own LVMVolumeGroup")
	for node, lvg := range byNode {
		assert.Equal(t, fileDevices, lvg.Spec.FileDevices, "node %s lost the template's fileDevices", node)
		assert.Equal(t, "vg-file", lvg.Spec.ActualVGNameOnTheNode)
		assert.Equal(t, map[string]string{"set": "a"}, lvg.Labels)
		assert.Nil(t, lvg.Spec.BlockDeviceSelector)
	}
}

// Re-running the set over the same nodes must converge, not fan out: a second
// pass has to update the LVGs already there. Creating a second one per node
// would mean a second backing file per node on every controller restart.
func TestProvideLVMVolumeGroupsPerNode_IsIdempotentAndGrowsFileDevices(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()

	first := []v1alpha1.LVMVolumeGroupFileDeviceSpec{
		{Name: "d10g", Directory: "/var/lib/deckhouse/sds/file-devices", Size: resource.MustParse("10Gi")},
	}
	lvgSet := &v1alpha1.LVMVolumeGroupSet{
		ObjectMeta: metav1.ObjectMeta{Name: "set-a"},
		Spec: v1alpha1.LVMVolumeGroupSetSpec{
			Strategy: strategyPerNode,
			LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{
				ActualVGNameOnTheNode: "vg-file",
				Type:                  "Local",
				FileDevices:           first,
			},
		},
	}
	assert.NoError(t, cl.Create(ctx, lvgSet))

	nodes := map[string]v1.Node{"node-0": {ObjectMeta: metav1.ObjectMeta{Name: "node-0"}}}
	assert.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cl, cl, logger.NewNop(), monitoring.GetMetrics(""), lvgSet, nodes))

	// Grow the template the way an operator would: append, never edit in place
	// (existing entries are immutable by CEL rule).
	grown := append(append([]v1alpha1.LVMVolumeGroupFileDeviceSpec{}, first...),
		v1alpha1.LVMVolumeGroupFileDeviceSpec{Name: "d20g", Directory: "/var/lib/deckhouse/sds/file-devices", Size: resource.MustParse("20Gi")})
	lvgSet.Spec.LVGTemplate.FileDevices = grown

	assert.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cl, cl, logger.NewNop(), monitoring.GetMetrics(""), lvgSet, nodes))

	var after v1alpha1.LVMVolumeGroupList
	assert.NoError(t, cl.List(ctx, &after))
	if assert.Len(t, after.Items, 1, "the second pass must update, not create a second LVMVolumeGroup") {
		assert.Equal(t, grown, after.Items[0].Spec.FileDevices)
	}
}

// The set owns spec.fileDevices of the LVMVolumeGroups it creates, so an entry
// dropped from the template is dropped from the children too. That is only safe
// to do unconditionally because removing an entry no longer wedges the child:
// the apiserver accepts it, and if the entry still backs a live Physical Volume
// the agent reports drift on the child's condition rather than destroying
// anything. Before, the child's CEL rule rejected the update and the set
// retried the same failing write forever.
func TestProvideLVMVolumeGroupsPerNode_PropagatesFileDeviceRemoval(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()

	both := []v1alpha1.LVMVolumeGroupFileDeviceSpec{
		{Name: "keep", Directory: "/var/lib/deckhouse/sds/file-devices", Size: resource.MustParse("10Gi")},
		{Name: "dropped", Directory: "/var/lib/deckhouse/sds/file-devices", Size: resource.MustParse("10Gi")},
	}
	lvgSet := &v1alpha1.LVMVolumeGroupSet{
		ObjectMeta: metav1.ObjectMeta{Name: "set-shrink"},
		Spec: v1alpha1.LVMVolumeGroupSetSpec{
			Strategy: strategyPerNode,
			LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{
				ActualVGNameOnTheNode: "vg-file",
				Type:                  "Local",
				FileDevices:           both,
			},
		},
	}
	assert.NoError(t, cl.Create(ctx, lvgSet))

	nodes := map[string]v1.Node{"node-0": {ObjectMeta: metav1.ObjectMeta{Name: "node-0"}}}
	assert.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cl, cl, logger.NewNop(), monitoring.GetMetrics(""), lvgSet, nodes))

	var created v1alpha1.LVMVolumeGroupList
	assert.NoError(t, cl.List(ctx, &created))
	assert.Len(t, created.Items[0].Spec.FileDevices, 2)

	lvgSet.Spec.LVGTemplate.FileDevices = both[:1]
	assert.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cl, cl, logger.NewNop(), monitoring.GetMetrics(""), lvgSet, nodes))

	var after v1alpha1.LVMVolumeGroupList
	assert.NoError(t, cl.List(ctx, &after))
	if assert.Len(t, after.Items, 1) {
		if assert.Len(t, after.Items[0].Spec.FileDevices, 1, "the dropped entry must be removed from the child") {
			assert.Equal(t, "keep", after.Items[0].Spec.FileDevices[0].Name)
		}
	}
}

// Thin pools of the template reach the persisted child on creation and when
// the set adds a pool.
func TestProvideLVMVolumeGroupsPerNode_PropagatesThinPools(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()
	pools := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "40%", AllocationLimit: "150%"}}
	set := &v1alpha1.LVMVolumeGroupSet{
		ObjectMeta: metav1.ObjectMeta{Name: "pools"},
		Spec:       v1alpha1.LVMVolumeGroupSetSpec{Strategy: strategyPerNode, LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{ActualVGNameOnTheNode: "vg", Type: "Local", ThinPools: pools}},
	}
	assert.NoError(t, cl.Create(ctx, set))
	nodes := map[string]v1.Node{"node": {ObjectMeta: metav1.ObjectMeta{Name: "node"}}}
	assert.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cl, cl, logger.NewNop(), monitoring.GetMetrics(""), set, nodes))
	var children v1alpha1.LVMVolumeGroupList
	assert.NoError(t, cl.List(ctx, &children))
	if !assert.Len(t, children.Items, 1) {
		return
	}
	assert.Equal(t, pools, children.Items[0].Spec.ThinPools)
	pools = append(pools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "second", Size: "40%", AllocationLimit: "200%"})
	set.Spec.LVGTemplate.ThinPools = pools
	assert.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cl, cl, logger.NewNop(), monitoring.GetMetrics(""), set, nodes))
	assert.NoError(t, cl.List(ctx, &children))
	if assert.Len(t, children.Items, 1) {
		assert.Equal(t, pools, children.Items[0].Spec.ThinPools)
	}
}

// The first pass brings a child to the template and the second one, comparing
// by value, writes nothing. Neither changes the template.
func TestSetChildUpdateWritesOnceAndKeepsTemplate(t *testing.T) {
	assert.NoError(t, v1alpha1.AddToScheme(scheme.Scheme))
	ctx := context.Background()
	set := &v1alpha1.LVMVolumeGroupSet{Spec: v1alpha1.LVMVolumeGroupSetSpec{LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{
		ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{
			{Name: "pending", Size: "2Gi"},
			{Name: "pool", Size: "2Gi"},
		},
	}}}
	before := set.DeepCopy()
	child := configureLVGBySet(set, v1.Node{})
	child.Name = "child"
	child.Spec.ThinPools[1].Size = "1Gi"
	child.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool"}}
	updates := 0
	cl := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(child).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updates++
			return cl.Update(ctx, obj, opts...)
		},
	}).Build()
	for pass := 0; pass < 2; pass++ {
		configured := configureLVGBySet(set, v1.Node{})
		updated, err := updateLVMVolumeGroupByConfiguredFromSet(ctx, cl, child, configured)
		assert.NoError(t, err)
		assert.Equal(t, pass == 0, updated, "the first pass applies the size")
		var persisted v1alpha1.LVMVolumeGroup
		assert.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(child), &persisted))
		assert.Equal(t, "2Gi", persisted.Spec.ThinPools[1].Size)
		assert.Equal(t, before.Spec, set.Spec, "configuring or updating a child must not mutate the template")
	}
	assert.Equal(t, 1, updates, "the second pass must not write the object")
}
func TestSetListsDirectlyOnlyForMissingChildren(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprint(missing), func(t *testing.T) {
			ctx := context.Background()
			cl := newFakeClientWithLVGSetStatus()
			set := blockLVGSet("set", "vg")
			require.NoError(t, cl.Create(ctx, set))
			nodes := nodesByName("a", "b")
			for _, node := range nodes {
				require.NoError(t, cl.Create(ctx, configureNamedChild(set, node)))
			}
			directLists := 0
			reader := interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				directLists++
				return c.List(ctx, list, opts...)
			}})
			cached := interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if missing {
					if pools, ok := list.(*v1alpha1.LVMVolumeGroupList); ok {
						pools.Items = nil
						return nil
					}
				}
				return c.List(ctx, list, opts...)
			}})
			require.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cached, reader, logger.NewNop(), monitoring.GetMetrics(""), set, nodes))
			want := 0
			if missing {
				want = 1
			}
			require.Equal(t, want, directLists)
			var children v1alpha1.LVMVolumeGroupList
			require.NoError(t, cl.List(ctx, &children))
			require.Len(t, children.Items, 2)
		})
	}
}

// A cache that is not empty can still miss a child: here it shows the child
// of node a and the LVMVolumeGroups of another set, one of them on node b, but
// not the child of node b. The pass still confirms with one direct LIST and
// creates no second child on b.
func TestSetConfirmsPartialCacheMiss(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("set", "vg")
	require.NoError(t, cl.Create(ctx, set))
	other := blockLVGSet("other", "othervg")
	nodes := nodesByName("a", "b")
	for _, node := range nodes {
		require.NoError(t, cl.Create(ctx, configureNamedChild(set, node)))
		require.NoError(t, cl.Create(ctx, configureNamedChild(other, node)))
	}
	directLists := 0
	reader := interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		directLists++
		return c.List(ctx, list, opts...)
	}})
	cached := interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if err := c.List(ctx, list, opts...); err != nil {
			return err
		}
		if groups, ok := list.(*v1alpha1.LVMVolumeGroupList); ok {
			groups.Items = slices.DeleteFunc(groups.Items, func(g v1alpha1.LVMVolumeGroup) bool { return g.Name == "set-b" })
		}
		return nil
	}})
	var seen v1alpha1.LVMVolumeGroupList
	require.NoError(t, cached.List(ctx, &seen))
	require.Len(t, seen.Items, 3, "the cache shows the child of a and both LVMVolumeGroups of the other set")
	require.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cached, reader, logger.NewNop(), monitoring.GetMetrics(""), set, nodes))
	require.Equal(t, 1, directLists)
	var all v1alpha1.LVMVolumeGroupList
	require.NoError(t, cl.List(ctx, &all))
	children := make(map[string][]string)
	for _, group := range all.Items {
		if group.Spec.ActualVGNameOnTheNode == "vg" {
			children[group.Spec.Local.NodeName] = append(children[group.Spec.Local.NodeName], group.Name)
		}
	}
	require.Equal(t, map[string][]string{"a": {"set-a"}, "b": {"set-b"}}, children, "one child per node, the one the cache missed not duplicated")
	require.Len(t, all.Items, 4)
}

func configureNamedChild(set *v1alpha1.LVMVolumeGroupSet, node v1.Node) *v1alpha1.LVMVolumeGroup {
	child := configureLVGBySet(set, node)
	child.Name = set.Name + "-" + node.Name
	return child
}

// A pass that brings a child back to the template keeps in its snapshot of
// children what it wrote, not what it read before the write, also when the
// write was retried after a conflict, and the child the retry read when it
// found the child already in line with the template.
func TestSetChildSnapshotHoldsWrittenChild(t *testing.T) {
	for _, tc := range []string{"no conflict", "conflict", "converged"} {
		t.Run(tc, func(t *testing.T) {
			conflict := tc != "no conflict"
			ctx := context.Background()
			base := newFakeClientWithLVGSetStatus()
			set := blockLVGSet("set", "vg")
			set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Gi"}}
			require.NoError(t, base.Create(ctx, set))
			node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
			child := configureNamedChild(set, node)
			child.Spec.ThinPools[0].Size = "1Gi"
			require.NoError(t, base.Create(ctx, child))
			snapshot := lvgsByName(*child.DeepCopy())
			cl := interceptor.NewClient(base, interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if conflict {
					conflict = false
					return touchAndConflict(ctx, c, obj, tc == "converged")
				}
				return c.Update(ctx, obj, opts...)
			}})
			require.NoError(t, discardConflicts(provideLVMVolumeGroupsPerNode(ctx, cl, cl, logger.NewNop(), set, nodesByName("node"), snapshot)))
			var stored v1alpha1.LVMVolumeGroup
			require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &stored))
			require.Equal(t, "2Gi", stored.Spec.ThinPools[0].Size, "the pass brought the child to the template")
			held := snapshot[child.Name]
			require.Equal(t, stored.ResourceVersion, held.ResourceVersion, "the snapshot holds the written child")
			require.Equal(t, stored.Spec, held.Spec)
			require.Equal(t, stored.Annotations, held.Annotations)
		})
	}
}

// Every field the set manages takes part in the comparison: a child that
// differs in any of them is written, one equal in all of them is not. The
// stored child then carries every managed field of the template.
func TestSetChildUpdateComparesAllManagedFields(t *testing.T) {
	set := blockLVGSet("set", "vg")
	set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Gi"}}
	set.Spec.LVGTemplate.FileDevices = []v1alpha1.LVMVolumeGroupFileDeviceSpec{{Name: "disk", Directory: "/var/lib/disks", Size: resource.MustParse("1Gi")}}
	for _, field := range []string{"equal", "selector", "files", "pools", "release"} {
		t.Run(field, func(t *testing.T) {
			ctx := context.Background()
			child := configureNamedChild(set, v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}})
			switch field {
			case "selector":
				child.Spec.BlockDeviceSelector = nil
			case "files":
				child.Spec.FileDevices = nil
			case "pools":
				child.Spec.ThinPools[0].Size = "2Gi"
			case "release":
				child.Spec.ReleaseEmptyBlockDevices = true
			}
			cl := NewFakeClient()
			require.NoError(t, cl.Create(ctx, child))
			configured := configureLVGBySet(set, v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}})
			updated, err := updateLVMVolumeGroupByConfiguredFromSet(ctx, cl, child, configured)
			require.NoError(t, err)
			require.Equal(t, field != "equal", updated)
			var stored v1alpha1.LVMVolumeGroup
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(child), &stored))
			require.True(t, equality.Semantic.DeepEqual(configured.Spec.ThinPools, stored.Spec.ThinPools), "thin pools: %v", stored.Spec.ThinPools)
			require.True(t, equality.Semantic.DeepEqual(configured.Spec.BlockDeviceSelector, stored.Spec.BlockDeviceSelector), "block device selector: %v", stored.Spec.BlockDeviceSelector)
			require.True(t, equality.Semantic.DeepEqual(configured.Spec.FileDevices, stored.Spec.FileDevices), "file devices: %v", stored.Spec.FileDevices)
			require.Equal(t, configured.Spec.ReleaseEmptyBlockDevices, stored.Spec.ReleaseEmptyBlockDevices)
		})
	}
}
func TestInvalidSetNodesUseOnlyCache(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("empty", "vg")
	require.NoError(t, cl.Create(ctx, set))
	directLists := 0
	reader := interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		directLists++
		return c.List(ctx, list, opts...)
	}})
	_, err := reconcileLVMVolumeGroupSet(ctx, cl, reader, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.NoError(t, err)
	require.Zero(t, directLists)
}

func TestMissingChildrenUseAuthoritativeNames(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("set", "vg")
	require.NoError(t, cl.Create(ctx, set))
	live := configureLVGBySet(set, v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a"}})
	live.Name = "set-1"
	require.NoError(t, cl.Create(ctx, live))
	directLists := 0
	reader := interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		directLists++
		return c.List(ctx, list, opts...)
	}})
	// The cache misses the child of a both in List and in Get. The child is in
	// line with the template, so the pass neither reads nor writes it, and
	// goes on to create the children of b and c.
	cachedLists, cachedGets := 0, 0
	cached := interceptor.NewClient(cl, lagging(&cachedLists, &cachedGets))
	require.NoError(t, provideLVMVolumeGroupsPerNodeForTest(ctx, cached, reader, logger.NewNop(), monitoring.GetMetrics(""), set, nodesByName("a", "b", "c")))
	require.Equal(t, 1, directLists)
	require.Zero(t, cachedGets)
	var children v1alpha1.LVMVolumeGroupList
	require.NoError(t, cl.List(ctx, &children))
	require.Len(t, children.Items, 3)
	names := make(map[string]string)
	for _, child := range children.Items {
		names[child.Spec.Local.NodeName] = child.Name
	}
	require.Equal(t, map[string]string{"a": "set-1", "b": "set-0", "c": "set-2"}, names)
}

// A status retry may see a template edited after this pass started. The phase
// and Ready acknowledge only the generation the pass applied, so the newer one
// still goes through Pending in a pass of its own.
func TestSetPhaseObservesOnlyProcessedGeneration(t *testing.T) {
	ctx := context.Background()
	base := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("set", "vg")
	set.Generation = 1
	set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Gi"}}
	require.NoError(t, base.Create(ctx, set))
	node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{"set": "set"}}}
	require.NoError(t, base.Create(ctx, &node))
	child := configureNamedChild(set, node)
	child.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool"}}
	require.NoError(t, base.Create(ctx, child))
	edited := false
	type phaseWrite struct {
		phase      string
		generation int64
	}
	var phases []phaseWrite
	cl := interceptor.NewClient(base, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if written, ok := obj.(*v1alpha1.LVMVolumeGroupSet); ok {
				phases = append(phases, phaseWrite{written.Status.Phase, written.Status.ObservedGeneration})
			}
			return c.SubResource(subResource).Update(ctx, obj, opts...)
		},
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.LVMVolumeGroupSet); ok && !edited {
				edited = true
				var latest v1alpha1.LVMVolumeGroupSet
				if err := c.Get(ctx, key, &latest); err != nil {
					return err
				}
				latest.Generation++
				latest.Spec.LVGTemplate.ThinPools[0].Size = "2Gi"
				if err := c.Update(ctx, &latest); err != nil {
					return err
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	_, err := reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.NoError(t, err)
	require.True(t, edited)
	var stored v1alpha1.LVMVolumeGroup
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &stored))
	require.Equal(t, "1Gi", stored.Spec.ThinPools[0].Size, "the pass applies the template it started with")
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(set), set))
	require.EqualValues(t, 2, set.Generation)
	require.EqualValues(t, 1, set.Status.ObservedGeneration, "a phase write must only acknowledge the generation this pass processed")
	ready := conditions.Get(set.Status.Conditions, conditions.TypeReady)
	require.NotNil(t, ready)
	require.EqualValues(t, 1, ready.ObservedGeneration, "Ready must only acknowledge the generation this pass processed")
	phases = nil
	_, err = reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.NoError(t, err)
	// The set was Created for its first template; the edited one takes it
	// through Pending before Created again.
	require.NotEmpty(t, phases)
	require.Equal(t, phaseWrite{v1alpha1.PhasePending, 2}, phases[0], "the pass of the edited template first writes Pending")
	require.Equal(t, phaseWrite{phaseCreated, 2}, phases[len(phases)-1])
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &stored))
	require.Equal(t, "2Gi", stored.Spec.ThinPools[0].Size, "the pass of the edited template applies it")
	require.Equal(t, set.Generation, set.Status.ObservedGeneration)
	ready = conditions.Get(set.Status.Conditions, conditions.TypeReady)
	require.NotNil(t, ready)
	require.Equal(t, set.Generation, ready.ObservedGeneration)
}

// The last write of a pass is the Created phase. When the API server refuses
// it after the template reached the child and the children were counted, the
// pass fails, so the queue retries it; the set stays Pending until the retry
// writes Created.
func TestSetPassFailsWhenTheCreatedPhaseIsRefused(t *testing.T) {
	ctx := context.Background()
	base := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("set", "vg")
	set.Generation = 2
	set.Status.ObservedGeneration = 1
	set.Status.Phase = phaseCreated
	set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Gi"}}
	require.NoError(t, base.Create(ctx, set))
	node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{"set": "set"}}}
	require.NoError(t, base.Create(ctx, &node))
	child := configureNamedChild(set, node)
	child.Spec.ThinPools[0].Size = "1Gi"
	require.NoError(t, base.Create(ctx, child))
	failing := true
	rejected := 0
	cl := interceptor.NewClient(base, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if written, ok := obj.(*v1alpha1.LVMVolumeGroupSet); ok && failing && written.Status.Phase == phaseCreated {
				rejected++
				return fmt.Errorf("final phase unavailable")
			}
			return c.SubResource(subResource).Update(ctx, obj, opts...)
		},
	})
	_, err := reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.ErrorContains(t, err, "final phase unavailable")
	require.Equal(t, 1, rejected, "only the final phase write is refused")
	var storedChild v1alpha1.LVMVolumeGroup
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &storedChild))
	require.Equal(t, "2Gi", storedChild.Spec.ThinPools[0].Size, "the template reached the child before the phase write")
	var stored v1alpha1.LVMVolumeGroupSet
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(set), &stored))
	require.Equal(t, v1alpha1.PhasePending, stored.Status.Phase)
	require.Equal(t, 1, stored.Status.CurrentLVMVolumeGroupsCount, "the children were counted before the phase write")

	failing = false
	_, err = reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), &stored)
	require.NoError(t, err)
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(set), &stored))
	require.Equal(t, phaseCreated, stored.Status.Phase)
	require.Equal(t, stored.Generation, stored.Status.ObservedGeneration)
}

// A child the cache does not show yet is found by the confirming LIST, but
// the template reaches it only through what the cache reads: every attempt
// to write the child reads it first. While the cache misses it the pass
// writes nothing to it, neither creates nor deletes a group, and fails; the
// next pass, once the cache shows the child, brings it to the template. The
// pass builds its snapshot of children once.
func TestSetChildMissingFromCacheWaitsForTheCache(t *testing.T) {
	ctx := context.Background()
	base := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("set", "vg")
	set.Generation = 2
	set.Status.ObservedGeneration = 1
	set.Status.Phase = phaseCreated
	set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Gi"}}
	require.NoError(t, base.Create(ctx, set))
	node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{"set": "set"}}}
	require.NoError(t, base.Create(ctx, &node))
	child := configureNamedChild(set, node)
	child.Spec.ThinPools[0].Size = "1Gi"
	require.NoError(t, base.Create(ctx, child))
	directLists := 0
	direct := interceptor.NewClient(base, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		directLists++
		return c.List(ctx, list, opts...)
	}})
	groupWrites := 0
	countGroupWrites := func(next client.WithWatch) client.WithWatch {
		return interceptor.NewClient(next, interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
					groupWrites++
				}
				return c.Create(ctx, obj, opts...)
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
					groupWrites++
				}
				return c.Update(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
					groupWrites++
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
					groupWrites++
				}
				return c.Delete(ctx, obj, opts...)
			},
		})
	}
	cachedLists, cachedGets := 0, 0
	cached := countGroupWrites(interceptor.NewClient(base, lagging(&cachedLists, &cachedGets)))
	_, err := reconcileLVMVolumeGroupSet(ctx, cached, direct, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.Error(t, err)
	require.True(t, apierrors.IsNotFound(err), "the pass fails on the read of the child: %v", err)
	require.Equal(t, 1, directLists)
	require.Equal(t, 1, cachedLists, "the pass must build its child list once")
	require.Equal(t, 1, cachedGets, "the attempt to write the child reads it first")
	require.Zero(t, groupWrites, "nothing is written to, created or deleted from the groups while the cache misses the child")
	var stored v1alpha1.LVMVolumeGroup
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &stored))
	require.Equal(t, "1Gi", stored.Spec.ThinPools[0].Size)
	var children v1alpha1.LVMVolumeGroupList
	require.NoError(t, base.List(ctx, &children))
	require.Len(t, children.Items, 1)
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(set), set))
	require.Equal(t, phaseNotCreated, set.Status.Phase)

	_, err = reconcileLVMVolumeGroupSet(ctx, countGroupWrites(base), direct, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.NoError(t, err)
	require.Equal(t, 1, directLists, "the cache shows the child, no direct LIST is needed")
	require.Equal(t, 1, groupWrites, "the next pass writes the child once")
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &stored))
	require.Equal(t, "2Gi", stored.Spec.ThinPools[0].Size)
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(set), set))
	require.Equal(t, phaseCreated, set.Status.Phase)
	require.Equal(t, 1, set.Status.CurrentLVMVolumeGroupsCount)
}

// Every attempt to write a child reads it first, the first attempt too: the
// copy in the snapshot of the pass may be older than the child. Here another
// writer annotated the child after the pass read it, and the cache already
// shows that. The pass reads the child once and writes it once, with no
// conflict, keeping the annotation; the snapshot then holds the written child.
func TestSetChildEveryWriteAttemptReadsTheChild(t *testing.T) {
	ctx := context.Background()
	base := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("set", "vg")
	set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Gi"}}
	require.NoError(t, base.Create(ctx, set))
	node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
	child := configureNamedChild(set, node)
	child.Spec.ThinPools[0].Size = "1Gi"
	require.NoError(t, base.Create(ctx, child))
	snapshot := lvgsByName(*child.DeepCopy())
	var latest v1alpha1.LVMVolumeGroup
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &latest))
	latest.Annotations = map[string]string{"touched": "after the pass read the child"}
	require.NoError(t, base.Update(ctx, &latest))
	gets, writes := 0, 0
	cl := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
				gets++
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
				writes++
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	require.NoError(t, discardConflicts(provideLVMVolumeGroupsPerNode(ctx, cl, cl, logger.NewNop(), set, nodesByName("node"), snapshot)))
	require.Equal(t, 1, gets, "the first attempt reads the child")
	require.Equal(t, 1, writes, "the write of what was read does not conflict")
	var stored v1alpha1.LVMVolumeGroup
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &stored))
	require.Equal(t, "2Gi", stored.Spec.ThinPools[0].Size)
	require.Equal(t, map[string]string{"touched": "after the pass read the child"}, stored.Annotations)
	require.Equal(t, stored.ResourceVersion, snapshot[child.Name].ResourceVersion, "the snapshot holds the written child")
}

// The first attempt checks what it reads as every retry does, before any
// conflict: the child may have changed between the read of the pass and that
// first read. In "converged" another writer has already put the template on
// the child: the attempt finds it in line, writes nothing, and the snapshot
// takes the child as read. In "replaced" the child was deleted and its name
// taken by another LVMVolumeGroup with the same node and Volume Group name and
// another UID: the template does not reach it, and the pass fails.
func TestSetChildFirstAttemptChecksWhatItReads(t *testing.T) {
	for _, tc := range []string{"converged", "replaced"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			base := newFakeClientWithLVGSetStatus()
			set := blockLVGSet("set", "vg")
			set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Gi"}}
			require.NoError(t, base.Create(ctx, set))
			node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
			chosen := configureNamedChild(set, node)
			chosen.UID = "chosen"
			chosen.Spec.ThinPools[0].Size = "1Gi"
			snapshot := lvgsByName(*chosen.DeepCopy())
			stored := chosen.DeepCopy()
			if tc == "converged" {
				stored.Spec.ThinPools[0].Size = "2Gi"
				stored.Annotations = map[string]string{"touched": "before the first read"}
			} else {
				stored.UID = "other"
			}
			require.NoError(t, base.Create(ctx, stored))
			gets, writes := 0, 0
			cl := interceptor.NewClient(base, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
						gets++
					}
					return c.Get(ctx, key, obj, opts...)
				},
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
						writes++
					}
					return c.Update(ctx, obj, opts...)
				},
			})
			err := discardConflicts(provideLVMVolumeGroupsPerNode(ctx, cl, cl, logger.NewNop(), set, nodesByName("node"), snapshot))
			require.Equal(t, 1, gets, "the first attempt reads the child")
			require.Zero(t, writes, "the first attempt writes nothing")
			var latest v1alpha1.LVMVolumeGroup
			require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(chosen), &latest))
			if tc == "converged" {
				require.NoError(t, err)
				require.Equal(t, "2Gi", latest.Spec.ThinPools[0].Size)
				require.Equal(t, latest.ResourceVersion, snapshot[chosen.Name].ResourceVersion, "the snapshot takes the child as read")
				require.Equal(t, "2Gi", snapshot[chosen.Name].Spec.ThinPools[0].Size)
				return
			}
			require.ErrorContains(t, err, "is no longer the one the LVMVolumeGroupSet keeps")
			require.EqualValues(t, "other", latest.UID)
			require.Equal(t, "1Gi", latest.Spec.ThinPools[0].Size, "the template does not reach the object the pass did not choose")
		})
	}
}

// lagging stands for a cache that has not seen any LVMVolumeGroup yet: it
// lists none and answers NotFound for each. It counts both reads.
func lagging(lists, gets *int) interceptor.Funcs {
	return interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if groups, ok := list.(*v1alpha1.LVMVolumeGroupList); ok {
				*lists++
				groups.Items = nil
				return nil
			}
			return c.List(ctx, list, opts...)
		},
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
				*gets++
				return apierrors.NewNotFound(v1alpha1.SchemeGroupVersion.WithResource("lvmvolumegroups").GroupResource(), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}
}

// touchAndConflict stands for another writer that updates the child between
// the read of the pass and its write: it annotates the stored child and
// answers the write with a conflict, as the API server would. With withTemplate
// the other writer also puts on the child the thin pools the pass was about to
// write.
func touchAndConflict(ctx context.Context, c client.WithWatch, obj client.Object, withTemplate bool) error {
	var latest v1alpha1.LVMVolumeGroup
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), &latest); err != nil {
		return err
	}
	latest.Annotations = map[string]string{"touched": "between the read and the write"}
	if withTemplate {
		latest.Spec.ThinPools = obj.(*v1alpha1.LVMVolumeGroup).Spec.ThinPools
	}
	if err := c.Update(ctx, &latest); err != nil {
		return err
	}
	return apierrors.NewConflict(v1alpha1.SchemeGroupVersion.WithResource("lvmvolumegroups").GroupResource(), obj.GetName(), fmt.Errorf("the object has been modified"))
}

// The write of a child that conflicts is retried on the child read again, and
// only on the child the pass chose; each attempt reads the child first. In "newer" another writer annotated the
// child between the read of the pass and its write: the retry reads it again,
// puts the template on it and keeps the annotation. In "converged" the other
// writer has also put the template on the child: the retry reads it, finds it
// in line with the template and writes nothing more. In "replaced" the child
// was deleted after the conflict and its name taken by another LVMVolumeGroup
// with the same node and Volume Group name and another UID: the template does
// not reach it, and the pass fails, leaving the choice to the next pass.
func TestSetChildWriteRetriesOnConflict(t *testing.T) {
	for _, tc := range []string{"newer", "converged", "replaced"} {
		t.Run(tc, func(t *testing.T) {
			ctx := context.Background()
			base := newFakeClientWithLVGSetStatus()
			set := blockLVGSet("set", "vg")
			set.Generation = 1
			set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Gi"}}
			require.NoError(t, base.Create(ctx, set))
			node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{"set": "set"}}}
			require.NoError(t, base.Create(ctx, &node))
			child := configureNamedChild(set, node)
			child.UID = "chosen"
			child.Spec.ThinPools[0].Size = "1Gi"
			require.NoError(t, base.Create(ctx, child))
			gets, writes := 0, 0
			cl := interceptor.NewClient(base, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
					gets++
				}
				return c.Get(ctx, key, obj, opts...)
			}, Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*v1alpha1.LVMVolumeGroup); !ok {
					return c.Update(ctx, obj, opts...)
				}
				writes++
				if writes > 1 {
					return c.Update(ctx, obj, opts...)
				}
				if tc != "replaced" {
					return touchAndConflict(ctx, c, obj, tc == "converged")
				}
				if err := c.Delete(ctx, &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: obj.GetName()}}); err != nil {
					return err
				}
				other := configureNamedChild(set, node)
				other.UID = "other"
				other.Spec.ThinPools[0].Size = "1Gi"
				if err := c.Create(ctx, other); err != nil {
					return err
				}
				return apierrors.NewConflict(v1alpha1.SchemeGroupVersion.WithResource("lvmvolumegroups").GroupResource(), obj.GetName(), fmt.Errorf("the object has been modified"))
			}})
			_, err := reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
			var stored v1alpha1.LVMVolumeGroup
			require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(child), &stored))
			require.Equal(t, 2, gets, "each of the two attempts reads the child before it writes")
			if tc == "newer" {
				require.NoError(t, err)
				require.Equal(t, 2, writes, "one conflict, one retry")
				require.Equal(t, "2Gi", stored.Spec.ThinPools[0].Size, "the template reaches the child")
				require.Equal(t, map[string]string{"touched": "between the read and the write"}, stored.Annotations, "the change made in between is kept")
				require.Equal(t, phaseCreated, set.Status.Phase)
				return
			}
			if tc == "converged" {
				require.NoError(t, err)
				require.Equal(t, 1, writes, "a child the retry finds in line with the template is not written again")
				require.Equal(t, "2Gi", stored.Spec.ThinPools[0].Size)
				require.Equal(t, map[string]string{"touched": "between the read and the write"}, stored.Annotations)
				require.Equal(t, phaseCreated, set.Status.Phase)
				return
			}
			require.ErrorContains(t, err, "is no longer the one the LVMVolumeGroupSet keeps")
			require.False(t, apierrors.IsConflict(err))
			require.Equal(t, 1, writes, "no write reaches the object the pass did not choose")
			require.EqualValues(t, "other", stored.UID)
			require.Equal(t, "1Gi", stored.Spec.ThinPools[0].Size, "the template does not reach the object the pass did not choose")
			require.Equal(t, phaseNotCreated, set.Status.Phase)
		})
	}
}

// An unconfirmed cache miss must leave this generation available for a retry.
func TestSetChildListFailureDoesNotObserveGeneration(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("set", "vg")
	set.Generation = 2
	set.Status.ObservedGeneration = 1
	set.Status.Phase = phaseCreated
	require.NoError(t, cl.Create(ctx, set))
	node := v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", Labels: map[string]string{"set": "set"}}}
	require.NoError(t, cl.Create(ctx, &node))
	directLists := 0
	reader := interceptor.NewClient(cl, interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		directLists++
		return fmt.Errorf("child list failed")
	}})
	recorder := events.NewFakeRecorder(100)
	_, err := reconcileLVMVolumeGroupSet(ctx, cl, reader, recorder, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.ErrorContains(t, err, "child list failed")
	require.Equal(t, 1, directLists)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(set), set))
	require.EqualValues(t, 1, set.Status.ObservedGeneration)
	require.Equal(t, phaseCreated, set.Status.Phase)
	require.Empty(t, drainEvents(recorder))
	var children v1alpha1.LVMVolumeGroupList
	require.NoError(t, cl.List(ctx, &children))
	require.Empty(t, children.Items)
}

func provideLVMVolumeGroupsPerNodeForTest(ctx context.Context, cl client.Client, reader client.Reader, log logger.Logger, metrics monitoring.Metrics, set *v1alpha1.LVMVolumeGroupSet, nodes map[string]v1.Node) error {
	lvgs, err := getLVMVolumeGroupsForSet(ctx, cl, reader, metrics, set, nodes)
	if err != nil {
		return err
	}
	return discardConflicts(provideLVMVolumeGroupsPerNode(ctx, cl, reader, log, set, nodes, lvgs))
}
