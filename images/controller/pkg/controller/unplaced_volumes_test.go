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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
)

type unplacedFixture struct {
	store  client.WithWatch
	r      *unplacedVolumes
	writes int
	asked  int
}

func newUnplacedFixture(t *testing.T, objs ...client.Object) *unplacedFixture {
	t.Helper()
	f := &unplacedFixture{store: fake.NewClientBuilder().WithScheme(releaseScheme(t)).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.LVMLogicalVolume{}, &v1alpha1.LVMLogicalVolumeSnapshot{}).Build()}
	cl := interceptor.NewClient(f.store, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			f.writes++
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	})
	reader := interceptor.NewClient(f.store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			f.asked++
			return c.Get(ctx, key, obj, opts...)
		},
	})
	f.r = &unplacedVolumes{cl: cl, reader: reader, recorder: withoutProgressEvents(events.NewFakeRecorder(100)), log: logger.NewNop()}
	return f
}

func (f *unplacedFixture) llv(t *testing.T, name string) *v1alpha1.LVMLogicalVolume {
	t.Helper()
	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, f.store.Get(context.Background(), client.ObjectKey{Name: name}, got))
	return got
}

func (f *unplacedFixture) llvs(t *testing.T, name string) *v1alpha1.LVMLogicalVolumeSnapshot {
	t.Helper()
	got := &v1alpha1.LVMLogicalVolumeSnapshot{}
	require.NoError(t, f.store.Get(context.Background(), client.ObjectKey{Name: name}, got))
	return got
}

func waitingLLVS(name, source string, status *v1alpha1.LVMLogicalVolumeSnapshotStatus) *v1alpha1.LVMLogicalVolumeSnapshot {
	llvs := releaseLLVS(name, source, status)
	llvs.DeletionTimestamp = nil
	return llvs
}

func TestUnplacedVolumesAreReportedOnce(t *testing.T) {
	ctx := context.Background()
	f := newUnplacedFixture(t,
		releaseLLV("orphan", "lost", false),
		releaseLLV("orphan-deleted", "lost", true, internal.AgentFinalizer, testForeignFinal),
		waitingLLVS("no-source", "lost-llv", nil),
		waitingLLVS("no-group", "orphan", &v1alpha1.LVMLogicalVolumeSnapshotStatus{Phase: v1alpha1.PhasePending}),
		releaseLLVS("deleted", "lost-llv", nil, internal.AgentFinalizer),
	)
	require.NoError(t, f.r.pass(ctx))

	orphan := f.llv(t, "orphan")
	assert.Equal(t, v1alpha1.PhaseFailed, orphan.Status.Phase)
	assert.Equal(t, "LVMVolumeGroup lost not found", orphan.Status.Reason)

	for name, tc := range map[string]struct {
		conds           []metav1.Condition
		phase           string
		reason, message string
	}{
		"orphan":         {orphan.Status.Conditions, orphan.Status.Phase, conditions.ReasonReconcileFailed, "lost not found"},
		"orphan-deleted": {f.llv(t, "orphan-deleted").Status.Conditions, f.llv(t, "orphan-deleted").Status.Phase, conditions.ReasonDeleting, "waiting for the finalizers " + testForeignFinal},
		"no-source":      {f.llvs(t, "no-source").Status.Conditions, f.llvs(t, "no-source").Status.Phase, conditions.ReasonPending, "source LVMLogicalVolume lost-llv does not exist"},
		"no-group":       {f.llvs(t, "no-group").Status.Conditions, f.llvs(t, "no-group").Status.Phase, conditions.ReasonPending, "LVMVolumeGroup lost of the source"},
		"deleted":        {f.llvs(t, "deleted").Status.Conditions, f.llvs(t, "deleted").Status.Phase, conditions.ReasonDeleting, "faq.html#removing-the-agents-finalizer-by-hand"},
	} {
		ready := conditions.Get(tc.conds, conditions.TypeReady)
		require.NotNil(t, ready, name)
		assert.Equal(t, metav1.ConditionFalse, ready.Status, name)
		assert.Equal(t, tc.reason, ready.Reason, name)
		assert.Contains(t, ready.Message, tc.message, name)
		assert.NotEmpty(t, tc.phase, "%s: the CRD does not accept an empty phase", name)
	}
	assert.Equal(t, []string{internal.AgentFinalizer}, f.llvs(t, "deleted").Finalizers, "nothing has proven the volume gone")

	assert.Equal(t, 5, f.writes)
	asked := f.asked
	require.NoError(t, f.r.pass(ctx))
	assert.Equal(t, 5, f.writes, "what is reported already is not written again")
	assert.Equal(t, asked, f.asked, "nor is the API server asked about it")
}

func TestVolumesWithAKnownNodeAreLeftToTheAgents(t *testing.T) {
	onNode := releaseLLV("on-node", "lost", false)
	onNode.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, NodeName: testPresentNode}
	f := newUnplacedFixture(t,
		releaseLVG("lvg", testPresentNode, false),
		releaseLLV("new", "lvg", false),
		onNode,
		releaseLLV("without-the-finalizer", "lost", true, testForeignFinal),
		waitingLLVS("of-new", "new", nil),
		waitingLLVS("placed", "lost-llv", &v1alpha1.LVMLogicalVolumeSnapshotStatus{Phase: v1alpha1.PhasePending, NodeName: testPresentNode}),
		waitingLLVS("failed", "lost-llv", &v1alpha1.LVMLogicalVolumeSnapshotStatus{Phase: v1alpha1.PhaseFailed}),
	)
	require.NoError(t, f.r.pass(context.Background()))
	assert.Zero(t, f.writes)
	assert.Zero(t, f.asked)
}

func TestUnplacedVolumesAreNotReportedOnTheWordOfTheCache(t *testing.T) {
	f := newUnplacedFixture(t, releaseLVG("lvg", testPresentNode, false), releaseLLV("new", "lvg", false), waitingLLVS("snap", "new", nil))
	f.r.cl = interceptor.NewClient(f.store, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1alpha1.LVMVolumeGroupList); ok {
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})
	require.NoError(t, f.r.pass(context.Background()))
	assert.Nil(t, f.llv(t, "new").Status)
	assert.Nil(t, f.llvs(t, "snap").Status)
	assert.NotZero(t, f.asked)
}

// The agent places the volume between the pass reading the cache and writing.
func TestUnplacedVolumeTakenByAnAgentMeanwhileIsNotOverwritten(t *testing.T) {
	ctx := context.Background()
	f := newUnplacedFixture(t, releaseLLV("llv", "lost", false))
	stale := f.llv(t, "llv")
	placed := stale.DeepCopy()
	placed.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, NodeName: testPresentNode}
	require.NoError(t, f.store.Status().Update(ctx, placed))

	require.NoError(t, f.r.reportLLV(ctx, stale))
	assert.Equal(t, v1alpha1.PhaseCreated, f.llv(t, "llv").Status.Phase)
}

func TestUnplacedVolumesWithoutTheSnapshotCRD(t *testing.T) {
	list := func(err error) interceptor.Funcs {
		return interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1alpha1.LVMLogicalVolumeSnapshotList); ok {
				return err
			}
			return c.List(ctx, list, opts...)
		}}
	}
	f := newUnplacedFixture(t)
	f.r.cl = interceptor.NewClient(f.store, list(&meta.NoKindMatchError{GroupKind: schema.GroupKind{Kind: kindLVMLogicalVolumeSnapshot}}))
	require.NoError(t, f.r.pass(context.Background()))
	f.r.cl = interceptor.NewClient(f.store, list(errors.New("away")))
	require.Error(t, f.r.pass(context.Background()))
}
