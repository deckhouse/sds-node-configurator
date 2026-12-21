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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

// reconcileSet runs one pass over the set "set-a".
func reconcileSet(t *testing.T, cl client.Client) error {
	t.Helper()
	set := &v1alpha1.LVMVolumeGroupSet{}
	if err := cl.Get(context.Background(), client.ObjectKey{Name: "set-a"}, set); err != nil {
		return err
	}
	_, err := reconcileLVMVolumeGroupSet(context.Background(), cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	return err
}

func TestLVMVolumeGroupSetKeepsItsFinalizer(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()
	require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-0", Labels: map[string]string{"set": "set-a"}}}))
	require.NoError(t, cl.Create(ctx, blockLVGSet("set-a", "vg")))

	err := reconcileSet(t, cl)
	require.NoError(t, err)
	stored := &v1alpha1.LVMVolumeGroupSet{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "set-a"}, stored))
	assert.Contains(t, stored.Finalizers, internal.LVGSetFinalizer)

	// Deleted: no group is created any more, and the set goes.
	require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1", Labels: map[string]string{"set": "set-a"}}}))
	require.NoError(t, cl.Delete(ctx, stored))
	err = reconcileSet(t, cl)
	require.NoError(t, err)
	assert.True(t, apierrors.IsNotFound(cl.Get(ctx, client.ObjectKey{Name: "set-a"}, &v1alpha1.LVMVolumeGroupSet{})))
	var groups v1alpha1.LVMVolumeGroupList
	require.NoError(t, cl.List(ctx, &groups))
	assert.Len(t, groups.Items, 1, "no group for node-1")
}

// A pass that is creating a group when the set is deleted keeps the set: it
// goes only in the next pass, which creates nothing. Whoever waits for the set
// to go therefore knows that no group is created for it after that.
func TestLVMVolumeGroupSetDeletedDuringAPassGoesAfterIt(t *testing.T) {
	ctx := context.Background()
	s := scheme.Scheme
	_ = v1alpha1.AddToScheme(s)
	_ = v1.AddToScheme(s)
	deleted := false
	cl := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&v1alpha1.LVMVolumeGroupSet{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok && !deleted {
					// The set is deleted while this pass is about to create a group.
					deleted = true
					if err := c.Delete(ctx, &v1alpha1.LVMVolumeGroupSet{ObjectMeta: metav1.ObjectMeta{Name: "set-a"}}); err != nil {
						return err
					}
					set := &v1alpha1.LVMVolumeGroupSet{}
					if err := c.Get(ctx, client.ObjectKey{Name: "set-a"}, set); err != nil {
						return err
					}
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
	require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-0", Labels: map[string]string{"set": "set-a"}}}))
	require.NoError(t, cl.Create(ctx, blockLVGSet("set-a", "vg")))

	err := reconcileSet(t, cl)
	require.NoError(t, err)
	stored := &v1alpha1.LVMVolumeGroupSet{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "set-a"}, stored), "the set outlives the pass that was creating a group")
	assert.NotNil(t, stored.DeletionTimestamp)

	require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1", Labels: map[string]string{"set": "set-a"}}}))
	err = reconcileSet(t, cl)
	require.NoError(t, err)
	assert.True(t, apierrors.IsNotFound(cl.Get(ctx, client.ObjectKey{Name: "set-a"}, &v1alpha1.LVMVolumeGroupSet{})))
	var groups v1alpha1.LVMVolumeGroupList
	require.NoError(t, cl.List(ctx, &groups))
	assert.Len(t, groups.Items, 1, "the pass that sees the deletion creates nothing")
}

func TestLVGSetUpdatePredicatePassesTheDeletion(t *testing.T) {
	set := blockLVGSet("set-a", "vg")
	deleting := set.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	assert.True(t, shouldLVGSetWatcherReconcileUpdateEvent(set, deleting))
	assert.False(t, shouldLVGSetWatcherReconcileUpdateEvent(set, set.DeepCopy()))
}
