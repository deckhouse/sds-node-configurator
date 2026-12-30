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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const (
	ownedLLV = "owned-llv"
	ownedLV  = "owned-lv"
)

// newLiveLLV stores a thick volume next to the fixture of the deletion tests.
func (e *deletedVolumeEnv) newLiveLLV(ctx context.Context, t *testing.T, status *v1alpha1.LVMLogicalVolumeStatus) *v1alpha1.LVMLogicalVolume {
	t.Helper()
	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: v1.ObjectMeta{Name: ownedLLV, Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
		Spec:       v1alpha1.LVMLogicalVolumeSpec{ActualLVNameOnTheNode: ownedLV, Type: internal.Thick, LVMVolumeGroupName: e.lvg.Name, Size: "1Gi"},
	}
	require.NoError(t, e.cl.Create(ctx, llv))
	if status != nil {
		llv.Status = status
		require.NoError(t, e.cl.Status().Update(ctx, llv))
	}
	return llv
}

func createdStatus() *v1alpha1.LVMLogicalVolumeStatus {
	return &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, NodeName: "node-1", ActualVGNameOnTheNode: deleteVGActual, ActualSize: resource.MustParse("1Gi")}
}

func thickLV(tags string) internal.LVData {
	return internal.LVData{VGName: deleteVGActual, LVName: ownedLV, LVAttr: "-wi-a-----", LVSize: resource.MustParse("1Gi"), LvTags: tags}
}

func smallLV() internal.LVData {
	lv := thickLV("")
	lv.LVSize = resource.MustParse("512Mi")
	return lv
}

func (e *deletedVolumeEnv) read(lv internal.LVData) *gomock.Call {
	return e.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(lv, "lvs", bytes.Buffer{}, nil).Times(1)
}

func TestReconcile_LongDeviceName(t *testing.T) {
	ctx := t.Context()
	name := strings.Repeat("x", 118)
	for _, action := range []string{"create", "import", "extend", "delete"} {
		t.Run(action, func(t *testing.T) {
			env := newDeletedVolumeEnv(ctx, t)
			env.lvg.Status.VGFree, env.lvg.Status.VGSize = resource.MustParse("10Gi"), resource.MustParse("20Gi")
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			llv := env.newLiveLLV(ctx, t, nil)
			llv.Spec.ActualLVNameOnTheNode = name
			require.NoError(t, env.cl.Update(ctx, llv))
			lv := thickLV(utils.LLVTag(llv.Name))
			lv.LVName = name
			reconcile := func() {
				t.Helper()
				result, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
				require.NoError(t, err)
				require.Zero(t, result.RequeueAfter)
			}
			if action == "create" {
				env.mockCmds.EXPECT().GetVGLVs(deleteVGActual).Return(nil, "lvs", bytes.Buffer{}, nil)
				reconcile()
				require.NoError(t, env.cl.Get(ctx, client.ObjectKeyFromObject(llv), llv))
				require.Equal(t, v1alpha1.PhaseFailed, llv.Status.Phase)
				require.Contains(t, llv.Status.Reason, "125 bytes, exceeding the LVM limit of 124 by 1")
				require.Contains(t, llv.Status.Reason, "Recreate the LVMLogicalVolume with a shorter spec.actualLVNameOnTheNode")
				return
			}

			if action == "import" {
				env.mockCmds.EXPECT().GetVGLVs(deleteVGActual).Return([]internal.LVData{lv}, "lvs", bytes.Buffer{}, nil)
				retry, err := env.r.reconcileLLVCreateFunc(ctx, llv, env.lvg)
				require.NoError(t, err)
				require.True(t, retry)
				require.Nil(t, llv.Status)
			} else {
				llv.Status = createdStatus()
				require.NoError(t, env.cl.Status().Update(ctx, llv))
			}
			env.r.sdsCache.StoreLVs([]internal.LVData{lv}, bytes.Buffer{})
			switch action {
			case "extend":
				llv.Spec.Size = "2Gi"
				require.NoError(t, env.cl.Update(ctx, llv))
				extended := lv
				extended.LVSize = resource.MustParse("2Gi")
				gomock.InOrder(
					env.mockCmds.EXPECT().GetLV(deleteVGActual, name).Return(lv, "lvs", bytes.Buffer{}, nil),
					env.mockCmds.EXPECT().ExtendLV(extended.LVSize.Value(), deleteVGActual, name).Return("lvextend", nil),
					env.mockCmds.EXPECT().GetLV(deleteVGActual, name).Return(extended, "lvs", bytes.Buffer{}, nil),
				)
			case "delete":
				require.NoError(t, env.cl.Delete(ctx, llv))
				require.NoError(t, env.cl.Get(ctx, client.ObjectKeyFromObject(llv), llv))
				env.mockCmds.EXPECT().GetLV(deleteVGActual, name).Return(lv, "lvs", bytes.Buffer{}, nil)
				env.mockCmds.EXPECT().RemoveLV(deleteVGActual, name).Return("lvremove", nil)
				reconcile()
				require.Empty(t, llv.Finalizers)
				return
			}
			reconcile()
			require.NoError(t, env.cl.Get(ctx, client.ObjectKeyFromObject(llv), llv))
			require.Equal(t, v1alpha1.PhaseCreated, llv.Status.Phase)
			require.Equal(t, llv.Spec.Size, llv.Status.ActualSize.String())
		})
	}
}

func TestReconcile_ExistingLogicalVolume(t *testing.T) {
	tag := func(e *deletedVolumeEnv, err error) {
		e.mockCmds.EXPECT().LVChangeAddTagIfUnchanged(gomock.Any(), gomock.Any(), utils.LLVTag(ownedLLV)).Return("lvchange", err).Times(1)
	}
	for _, tc := range []struct {
		name       string
		status     *v1alpha1.LVMLogicalVolumeStatus
		cached     internal.LVData
		lvm        func(e *deletedVolumeEnv)
		wantPhase  string
		wantReason string
		wantTags   string
		wantRetry  bool
		staleSize  bool
	}{
		{name: "tagged, a retry after a failure", cached: thickLV(utils.LLVTag(ownedLLV)), wantPhase: v1alpha1.PhaseCreated, wantTags: utils.LLVTag(ownedLLV)},
		{name: "not tagged, never created", cached: thickLV(""), lvm: func(e *deletedVolumeEnv) { e.read(thickLV("")) }, wantPhase: v1alpha1.PhaseFailed, wantReason: "lvchange --addtag " + utils.LLVTag(ownedLLV), wantRetry: true},
		{name: "tagged for another volume", status: createdStatus(), cached: thickLV(utils.LLVTag("other")), lvm: func(e *deletedVolumeEnv) { e.read(thickLV(utils.LLVTag("other"))) }, wantPhase: v1alpha1.PhaseFailed, wantReason: "other", wantTags: utils.LLVTag("other"), wantRetry: true},
		{
			name: "served before the tags", status: createdStatus(), cached: thickLV("team=db"),
			lvm: func(e *deletedVolumeEnv) {
				e.read(thickLV("team=db"))
				tag(e, nil)
				e.read(thickLV("team=db," + utils.LLVTag(ownedLLV)))
			},
			wantPhase: v1alpha1.PhaseCreated, wantTags: "team=db," + utils.LLVTag(ownedLLV),
		},
		{
			name: "served before the tags, replaced since the scan", status: createdStatus(), cached: thickLV(""),
			lvm:       func(e *deletedVolumeEnv) { e.read(thickLV(utils.LLVTag("other"))) },
			wantPhase: v1alpha1.PhaseFailed, wantReason: "other", wantRetry: true,
		},
		{
			name: "served before the tags, extended since the scan", status: createdStatus(), cached: smallLV(),
			lvm:       func(e *deletedVolumeEnv) { e.read(thickLV("")); tag(e, nil); e.read(thickLV(utils.LLVTag(ownedLLV))) },
			wantPhase: v1alpha1.PhaseCreated, wantTags: utils.LLVTag(ownedLLV), staleSize: true,
		},
		{
			name: "served before the tags, tagged for another volume meanwhile", status: createdStatus(), cached: thickLV(""),
			lvm:       func(e *deletedVolumeEnv) { e.read(thickLV("")); tag(e, nil); e.read(thickLV(utils.LLVTag("other"))) },
			wantPhase: v1alpha1.PhaseCreated, wantRetry: true,
		},
		{
			name: "the tag cannot be written", status: createdStatus(), cached: thickLV(""),
			lvm:       func(e *deletedVolumeEnv) { e.read(thickLV("")); tag(e, errLVM) },
			wantPhase: v1alpha1.PhaseCreated, wantRetry: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			llv := env.newLiveLLV(ctx, t, tc.status)
			env.r.sdsCache.StoreLVs([]internal.LVData{tc.cached}, bytes.Buffer{})
			if tc.lvm != nil {
				tc.lvm(env)
			}
			if tc.staleSize {
				// Only the ownership is of interest here, not the extension that a
				// stale size leads to.
				owned, err := env.r.ensureLVIsOwn(ctx, llv, deleteVGActual)
				require.NoError(t, err)
				assert.True(t, owned)
				assert.Equal(t, v1alpha1.PhaseCreated, llv.Status.Phase)
				return
			}

			result, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
			require.NoError(t, err)
			assert.Equal(t, tc.wantRetry, result.RequeueAfter > 0)

			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, got))
			assert.Equal(t, tc.wantPhase, got.Status.Phase)
			assert.Contains(t, got.Status.Reason, tc.wantReason)
			assert.Equal(t, tc.wantTags, env.r.sdsCache.FindLV(deleteVGActual, ownedLV).Data.LvTags)
		})
	}
}

func TestReconcile_DoesNotExtendALogicalVolumeReplacedSinceTheScan(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	env.lvg.Status.VGFree, env.lvg.Status.VGSize = resource.MustParse("10Gi"), resource.MustParse("20Gi")
	require.NoError(t, env.cl.Update(ctx, env.lvg))
	llv := env.newLiveLLV(ctx, t, createdStatus())
	llv.Spec.Size = "2Gi"
	require.NoError(t, env.cl.Update(ctx, llv))
	env.r.sdsCache.StoreLVs([]internal.LVData{thickLV(utils.LLVTag(ownedLLV))}, bytes.Buffer{})
	env.read(thickLV(utils.LLVTag("other")))

	_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
	require.NoError(t, err)
	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, got))
	assert.Equal(t, v1alpha1.PhaseFailed, got.Status.Phase)
	assert.Contains(t, got.Status.Reason, "other")
}

func TestReconcile_DeletionRemovesOnlyTheOwnLogicalVolume(t *testing.T) {
	converted := thickLV(utils.LLVTag(ownedLLV))
	converted.LVAttr, converted.PoolName = "Vwi-a-tz--", "some-pool"
	contiguous := thickLV("")
	contiguous.LVAttr = "-wc-a-----"

	for _, tc := range []struct {
		name       string
		status     *v1alpha1.LVMLogicalVolumeStatus
		lv         internal.LVData
		tagged     string
		tagErr     error
		wantRemove bool
		wantHeld   string
	}{
		{name: "own", status: createdStatus(), lv: thickLV(utils.LLVTag(ownedLLV)), wantRemove: true},
		// lvcreate succeeded, the agent died before it wrote the status, and the
		// volume was converted by hand. Without the tag it passed for somebody
		// else's and stayed on the node with no resource.
		{name: "own, status never recorded, type changed", lv: converted, wantRemove: true},
		{name: "served before the tags", status: createdStatus(), lv: thickLV(""), tagged: utils.LLVTag(ownedLLV), wantRemove: true},
		{name: "served before the tags, tagged for another volume meanwhile", status: createdStatus(), lv: thickLV(""), tagged: utils.LLVTag("other"), wantHeld: "is not removed without its tag"},
		{name: "served before the tags, the tag cannot be written", status: createdStatus(), lv: thickLV(""), tagErr: errLVM, wantHeld: "is not removed without its tag"},
		{name: "served before the tags, allocation changed", status: createdStatus(), lv: contiguous, wantHeld: "does not match the volume"},
		{name: "of another volume", status: createdStatus(), lv: thickLV(utils.LLVTag("other"))},
		{name: "not created by the module", lv: thickLV("")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			llv := env.newLiveLLV(ctx, t, tc.status)
			require.NoError(t, env.cl.Delete(ctx, llv))
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, llv))
			env.r.sdsCache.StoreLVs([]internal.LVData{tc.lv}, bytes.Buffer{})
			calls := []any{env.read(tc.lv)}
			if tc.tagged != "" || tc.tagErr != nil {
				calls = append(calls, env.mockCmds.EXPECT().LVChangeAddTagIfUnchanged(gomock.Any(), tc.lv, utils.LLVTag(ownedLLV)).Return("lvchange", tc.tagErr))
			}
			if tc.tagged != "" {
				calls = append(calls, env.read(thickLV(tc.tagged)))
			}
			if tc.wantRemove {
				calls = append(calls, env.mockCmds.EXPECT().RemoveLV(deleteVGActual, ownedLV).Return("lvremove", nil).Times(1))
			}
			gomock.InOrder(calls...)

			_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
			require.NoError(t, err)

			got := &v1alpha1.LVMLogicalVolume{}
			err = env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, got)
			if tc.wantHeld == "" {
				require.Error(t, err, "the resource must be gone")
				return
			}
			require.NoError(t, err)
			assert.Contains(t, got.Finalizers, internal.SdsNodeConfiguratorFinalizer)
			require.NotEmpty(t, got.Status.Conditions)
			assert.Contains(t, got.Status.Conditions[0].Message, tc.wantHeld)
		})
	}
}

func TestCreateFunc_DoesNotExtendACloneReplacedSinceItsCreation(t *testing.T) {
	ctx := context.Background()
	env := newClonedVolumeEnv(ctx, t, "52Mi")
	gomock.InOrder(
		env.expectSourceIn(cloneThinPool),
		env.expectPoolListing(),
		env.expectReadSource(utils.LLVTag(cloneSrcName)),
		env.expectClone(),
		env.mockCmds.EXPECT().GetLV(cloneVGActual, cloneLVName).
			Return(internal.LVData{LVName: cloneLVName, VGName: cloneVGActual, LVSize: resource.MustParse("36Mi"), LvTags: utils.LLVTag("other")}, "lvs", bytes.Buffer{}, nil),
	)

	shouldRequeue, err := env.r.reconcileLLVCreateFunc(ctx, env.llv, env.lvg)
	require.ErrorContains(t, err, "other")
	assert.True(t, shouldRequeue)
	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: cloneLLVName}, got))
	if got.Status != nil {
		assert.NotEqual(t, v1alpha1.PhaseCreated, got.Status.Phase)
	}
}

// Erasing takes long, and the name can pass to another Logical Volume meanwhile.
func TestReconcile_OwnershipIsCheckedAgainAfterTheCleanup(t *testing.T) {
	for name, after := range map[string]string{"still own": ownedLLV, "replaced": "other"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			llv := env.newLiveLLV(ctx, t, createdStatus())
			method := v1alpha1.VolumeCleanupRandomFillSinglePass
			llv.Spec.VolumeCleanup = &method
			require.NoError(t, env.cl.Update(ctx, llv))
			require.NoError(t, env.cl.Delete(ctx, llv))
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, llv))
			own := thickLV(utils.LLVTag(ownedLLV))
			env.r.sdsCache.StoreLVs([]internal.LVData{own}, bytes.Buffer{})
			cleaned := false
			env.r.cleanup = func(context.Context, *v1alpha1.LVMLogicalVolume, *cache.LVData, string, string) (bool, error) {
				cleaned = true
				return false, nil
			}
			gomock.InOrder(
				env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(own, "lvs", bytes.Buffer{}, nil),
				env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(thickLV(utils.LLVTag(after)), "lvs", bytes.Buffer{}, nil),
			)
			if after == ownedLLV {
				env.mockCmds.EXPECT().RemoveLV(deleteVGActual, ownedLV).Return("lvremove", nil)
			}

			_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
			require.NoError(t, err)
			assert.True(t, cleaned)
			got := &v1alpha1.LVMLogicalVolume{}
			err = env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, got)
			if after == ownedLLV {
				require.Error(t, err, "the resource must be gone")
				return
			}
			require.NoError(t, err)
			require.NotEmpty(t, got.Status.Conditions)
			assert.Contains(t, got.Status.Conditions[0].Message, "not removed after the cleanup")
		})
	}
}

func TestReconcile_AFinishedCleanupIsNotRepeated(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	llv := env.newLiveLLV(ctx, t, createdStatus())
	method := v1alpha1.VolumeCleanupRandomFillSinglePass
	llv.Spec.VolumeCleanup = &method
	require.NoError(t, env.cl.Update(ctx, llv))
	require.NoError(t, env.cl.Delete(ctx, llv))
	own := thickLV(utils.LLVTag(ownedLLV))
	own.LVUuid = "uuid-1"
	env.r.sdsCache.StoreLVs([]internal.LVData{own}, bytes.Buffer{})
	cleanups := 0
	env.r.cleanup = func(context.Context, *v1alpha1.LVMLogicalVolume, *cache.LVData, string, string) (bool, error) {
		cleanups++
		return false, nil
	}
	gomock.InOrder(
		env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(own, "lvs", bytes.Buffer{}, nil),
		env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(internal.LVData{}, "lvs", bytes.Buffer{}, errLVM),
		env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(own, "lvs", bytes.Buffer{}, nil),
		env.mockCmds.EXPECT().RemoveLV(deleteVGActual, ownedLV).Return("lvremove", errLVM),
		// The volume was in use and may have been written to: it is erased again.
		env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(own, "lvs", bytes.Buffer{}, nil).Times(2),
		env.mockCmds.EXPECT().RemoveLV(deleteVGActual, ownedLV).Return("lvremove", nil),
	)

	for _, wantCleanups := range []int{1, 1, 2} {
		require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, llv))
		_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
		require.NoError(t, err)
		assert.Equal(t, wantCleanups, cleanups)
	}
	require.Error(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, llv), "the resource must be gone")
}

// The marker of a finished cleanup is for the Logical Volume that was erased, not
// for whatever has its name and tag by the next pass.
func TestReconcile_AnotherLogicalVolumeIsNotTakenForTheErasedOne(t *testing.T) {
	erased := thickLV(utils.LLVTag(ownedLLV))
	erased.LVUuid = "uuid-1"
	restored, extended, unknown := erased, erased, erased
	restored.LVUuid = "uuid-2"
	extended.LVSize = resource.MustParse("2Gi")
	unknown.LVUuid = ""

	for name, volumes := range map[string][2]internal.LVData{
		"restored under the same name and tag": {erased, restored},
		"extended":                             {erased, extended},
		"UUID not known":                       {unknown, unknown},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			llv := env.newLiveLLV(ctx, t, createdStatus())
			method := v1alpha1.VolumeCleanupRandomFillSinglePass
			llv.Spec.VolumeCleanup = &method
			require.NoError(t, env.cl.Update(ctx, llv))
			require.NoError(t, env.cl.Delete(ctx, llv))
			env.r.sdsCache.StoreLVs([]internal.LVData{erased}, bytes.Buffer{})
			cleanups := 0
			env.r.cleanup = func(context.Context, *v1alpha1.LVMLogicalVolume, *cache.LVData, string, string) (bool, error) {
				cleanups++
				return false, nil
			}
			gomock.InOrder(
				env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(volumes[0], "lvs", bytes.Buffer{}, nil),
				env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(internal.LVData{}, "lvs", bytes.Buffer{}, errLVM),
				env.mockCmds.EXPECT().GetLV(deleteVGActual, ownedLV).Return(volumes[1], "lvs", bytes.Buffer{}, nil).Times(2),
				env.mockCmds.EXPECT().RemoveLV(deleteVGActual, ownedLV).Return("lvremove", nil),
			)

			for range 2 {
				require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, llv))
				_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
				require.NoError(t, err)
			}
			assert.Equal(t, 2, cleanups)
		})
	}
}

// The strict mock has no lvcreate expected where the source is refused.
func TestCreateFunc_ClonesOnlyTheVolumeOfTheSource(t *testing.T) {
	for _, tc := range []struct {
		name, tags string
		created    bool
		wantErr    string
	}{
		{name: "own tag", tags: utils.LLVTag(cloneSrcName)},
		{name: "served before the tags, not tagged yet", created: true, wantErr: "has not been tagged"},
		{name: "tagged for another volume", tags: utils.LLVTag("other"), created: true, wantErr: "belonging to the LVMLogicalVolume other"},
		{name: "not tagged, never created", wantErr: "lvchange --addtag " + utils.LLVTag(cloneSrcName)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newClonedVolumeEnv(ctx, t, "36Mi")
			if tc.created {
				source := &v1alpha1.LVMLogicalVolume{}
				require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: cloneSrcName}, source))
				source.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, ActualSize: resource.MustParse("36Mi")}
				require.NoError(t, env.cl.Status().Update(ctx, source))
			}
			calls := []any{env.expectSourceIn(cloneThinPool), env.expectPoolListing(), env.expectReadSource(tc.tags)}
			if tc.wantErr == "" {
				calls = append(calls, env.expectClone(), env.expectGetLV(resource.MustParse("36Mi")))
			}
			gomock.InOrder(calls...)

			retry, err := env.r.reconcileLLVCreateFunc(ctx, env.llv, env.lvg)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			assert.True(t, retry, "the source can be handed over with the tag")
		})
	}
}

func TestCheckSourceLV_Snapshot(t *testing.T) {
	for name, tc := range map[string]struct {
		tags   string
		wantOK bool
	}{
		"own":                 {strings.Join(utils.NewEnabledTags(v1alpha1.LLVSNameTag, "snap"), ","), true},
		"of another snapshot": {strings.Join(utils.NewEnabledTags(v1alpha1.LLVSNameTag, "snap-2"), ","), false},
		"of a volume":         {utils.LLVTag("snap"), false},
		"of nobody":           {"", false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newClonedVolumeEnv(ctx, t, "36Mi")
			env.llv.Spec.Source = &v1alpha1.LVMLogicalVolumeSource{Kind: "LVMLogicalVolumeSnapshot", Name: "snap"}
			env.expectReadSource(tc.tags)

			err := env.r.checkSourceLV(ctx, env.llv, cloneVGActual, cloneSrcLVName)
			assert.Equal(t, tc.wantOK, err == nil, "%v", err)
		})
	}
}

// The agent has restarted and has not scanned the node yet: the Logical Volume comes
// from the listing, and is tagged before it is removed all the same.
func TestReconcile_DeletionTagsTheLogicalVolumeBeforeTheFirstScan(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	llv := env.newLiveLLV(ctx, t, createdStatus())
	require.NoError(t, env.cl.Delete(ctx, llv))
	require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, llv))
	listed := thickLV("")
	listed.LVUuid = "uuid-1"
	tagged := listed
	tagged.LvTags = utils.LLVTag(ownedLLV)
	env.expectLVListing(listed)
	gomock.InOrder(
		env.mockCmds.EXPECT().LVChangeAddTagIfUnchanged(gomock.Any(), listed, utils.LLVTag(ownedLLV)).Return("lvchange", nil),
		env.read(tagged),
		env.mockCmds.EXPECT().RemoveLV(deleteVGActual, ownedLV).Return("lvremove", nil),
	)

	_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
	require.NoError(t, err)
	require.Error(t, env.cl.Get(ctx, client.ObjectKey{Name: ownedLLV}, llv), "the resource must be gone")
}
