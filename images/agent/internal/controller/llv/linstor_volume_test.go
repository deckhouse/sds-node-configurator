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
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// The names are the output of the code of the migrator from sds-replicated-volume
// v0.9.5 and v0.10.1 for the LVMVolumeGroup test-lvg, see
// TestIsNamedByLINSTORMigrator.
const (
	linstorLV      = "db_00000"
	migratedLLV    = "db-0-1c291b12be066c7be468cca4e96fa801"
	migratedRival  = "db-1-1c291b12be066c7be468cca4e96fa801"
	linstorLVUUID  = "uuid-linstor"
	linstorTeamTag = "team=db"
)

func newMigratedLLV(ctx context.Context, t *testing.T, e *deletedVolumeEnv, name string, status *v1alpha1.LVMLogicalVolumeStatus) *v1alpha1.LVMLogicalVolume {
	t.Helper()
	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: v1.ObjectMeta{Name: name, Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}},
		Spec:       v1alpha1.LVMLogicalVolumeSpec{ActualLVNameOnTheNode: linstorLV, Type: internal.Thick, LVMVolumeGroupName: e.lvg.Name, Size: "1Gi"},
	}
	require.NoError(t, e.cl.Create(ctx, llv))
	if status != nil {
		llv.Status = status
		require.NoError(t, e.cl.Status().Update(ctx, llv))
	}
	return llv
}

func linstorData(tags string) internal.LVData {
	return internal.LVData{VGName: deleteVGActual, LVName: linstorLV, LVAttr: "-wi-ao----", LVSize: resource.MustParse("1028Mi"), LVUuid: linstorLVUUID, LvTags: tags}
}

func ptr[T any](v T) *T { return &v }

func failedBeforeUpgrade() *v1alpha1.LVMLogicalVolumeStatus {
	return &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseFailed, Reason: "failed before the upgrade"}
}

// The mock is strict: any LVM command that is not listed fails the test.
func TestReconcile_VolumeMigratedFromLINSTOR(t *testing.T) {
	readLV := func(e *deletedVolumeEnv, lv internal.LVData, err error) any {
		return e.mockCmds.EXPECT().GetLV(gomock.Any(), deleteVGActual, linstorLV).Return(lv, "lvs", bytes.Buffer{}, err)
	}
	tagLV := func(e *deletedVolumeEnv, err error) any {
		return e.mockCmds.EXPECT().LVChangeAddTagIfUnchanged(gomock.Any(), gomock.Cond(func(lv internal.LVData) bool { return lv.LVUuid == linstorLVUUID }), utils.LLVTag(migratedLLV)).Return("lvchange", err)
	}
	changed := func(change func(*internal.LVData)) internal.LVData {
		lv := linstorData("")
		change(&lv)
		return lv
	}
	const refusal = "lvchange --addtag "

	for _, tc := range []struct {
		name       string
		llvName    string
		status     *v1alpha1.LVMLogicalVolumeStatus
		onNode     internal.LVData
		readErr    error
		tagErr     error
		listErr    error
		rival      bool
		afterTag   *internal.LVData
		wantTagged bool
		wantPhase  string
		wantReason string
	}{
		{name: "accepted", onNode: linstorData(""), wantTagged: true, wantPhase: v1alpha1.PhaseCreated},
		{name: "accepted, the migration was interrupted by the upgrade", status: failedBeforeUpgrade(), onNode: linstorData(linstorTeamTag), wantTagged: true, wantPhase: v1alpha1.PhaseCreated},
		{name: "the tag cannot be written", status: failedBeforeUpgrade(), onNode: linstorData(""), wantTagged: true, tagErr: errLVM, wantPhase: v1alpha1.PhaseFailed, wantReason: "failed before the upgrade"},
		{name: "tagged for another volume while the claimants were listed", status: failedBeforeUpgrade(), onNode: linstorData(""), wantTagged: true, afterTag: ptr(linstorData(utils.LLVTag("other"))), wantPhase: v1alpha1.PhaseFailed, wantReason: "failed before the upgrade"},
		{name: "replaced while the claimants were listed", status: failedBeforeUpgrade(), onNode: linstorData(""), wantTagged: true, afterTag: ptr(changed(func(lv *internal.LVData) { lv.LVUuid, lv.LvTags = "uuid-2", utils.LLVTag(migratedLLV) })), wantPhase: v1alpha1.PhaseFailed, wantReason: "failed before the upgrade"},
		{name: "LVM cannot be read", status: failedBeforeUpgrade(), readErr: errLVM, wantPhase: v1alpha1.PhaseFailed, wantReason: "failed before the upgrade"},
		{name: "the other claimants cannot be read", onNode: linstorData(""), listErr: errLVM, wantPhase: v1alpha1.PhaseFailed, wantReason: refusal},
		{name: "two claimants", onNode: linstorData(""), rival: true, wantPhase: v1alpha1.PhaseFailed, wantReason: refusal},
		{name: "a name the migrator does not give", llvName: "db-0", onNode: linstorData(""), wantPhase: v1alpha1.PhaseFailed, wantReason: refusal},
		{name: "tagged for another volume since the scan", onNode: linstorData(utils.LLVTag("other")), wantPhase: v1alpha1.PhaseFailed, wantReason: "belonging to the LVMLogicalVolume other"},
		{name: "another type", onNode: changed(func(lv *internal.LVData) { lv.LVAttr, lv.PoolName = "Vwi-aotz--", "pool" }), wantPhase: v1alpha1.PhaseFailed, wantReason: refusal},
		{name: "smaller than requested", onNode: changed(func(lv *internal.LVData) { lv.LVSize = resource.MustParse("1020Mi") }), wantPhase: v1alpha1.PhaseFailed, wantReason: refusal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			rec := events.NewFakeRecorder(5)
			env.r.recorder = rec
			if tc.llvName == "" {
				tc.llvName = migratedLLV
			}
			llv := newMigratedLLV(ctx, t, env, tc.llvName, tc.status)
			if tc.rival {
				newMigratedLLV(ctx, t, env, migratedRival, nil)
			}
			if tc.listErr != nil {
				env.r.apiReader = interceptor.NewClient(env.cl.(client.WithWatch), interceptor.Funcs{
					List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
						return tc.listErr
					},
				})
			}
			env.r.sdsCache.StoreLVs([]internal.LVData{linstorData("")}, bytes.Buffer{})
			calls := []any{readLV(env, tc.onNode, tc.readErr)}
			if tc.wantTagged {
				calls = append(calls, tagLV(env, tc.tagErr))
			}
			if tc.wantTagged && tc.tagErr == nil {
				if tc.afterTag == nil {
					tc.afterTag = ptr(linstorData(strings.TrimPrefix(tc.onNode.LvTags+","+utils.LLVTag(migratedLLV), ",")))
				}
				calls = append(calls, readLV(env, *tc.afterTag, nil))
			}
			gomock.InOrder(calls...)

			result, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
			require.NoError(t, err)

			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: tc.llvName}, got))
			assert.Equal(t, tc.wantPhase, got.Status.Phase, got.Status.Reason)
			assert.Contains(t, got.Status.Reason, tc.wantReason)
			accepted := tc.wantPhase == v1alpha1.PhaseCreated
			assert.Equal(t, !accepted, result.RequeueAfter > 0, "a refused volume is checked again")
			tags := env.r.sdsCache.FindLV(deleteVGActual, linstorLV).Data.LvTags
			if !accepted {
				assert.Empty(t, rec.Events)
				assert.Empty(t, tags)
				assert.True(t, got.Status.ActualSize.IsZero())
				return
			}
			assert.Contains(t, tags, utils.LLVTag(migratedLLV))
			assert.Equal(t, "1028Mi", got.Status.ActualSize.String())
			require.Len(t, rec.Events, 1)
			event := <-rec.Events
			for _, want := range []string{"Normal " + eventReasonAdoptedFromLINSTOR, linstorLV, linstorLVUUID, utils.LLVTag(migratedLLV)} {
				assert.Contains(t, event, want)
			}
		})
	}
}

// The object of the request is as old as the informer cache. By the time of the
// decision the volume may ask for more, or be on its way out. The strict mock has no
// lvchange expected.
func TestReconcile_VolumeMigratedFromLINSTORChangedSinceTheRequest(t *testing.T) {
	for name, change := range map[string]func(ctx context.Context, t *testing.T, cl client.Client, llv *v1alpha1.LVMLogicalVolume){
		"a greater size": func(ctx context.Context, t *testing.T, cl client.Client, llv *v1alpha1.LVMLogicalVolume) {
			llv.Spec.Size = "2Gi"
			require.NoError(t, cl.Update(ctx, llv))
		},
		"already Created": func(ctx context.Context, t *testing.T, cl client.Client, llv *v1alpha1.LVMLogicalVolume) {
			llv.Status = createdStatus()
			require.NoError(t, cl.Status().Update(ctx, llv))
		},
		"being deleted": func(ctx context.Context, t *testing.T, cl client.Client, llv *v1alpha1.LVMLogicalVolume) {
			require.NoError(t, cl.Delete(ctx, llv))
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			stale := newMigratedLLV(ctx, t, env, migratedLLV, failedBeforeUpgrade())
			change(ctx, t, env.cl, stale.DeepCopy())
			before := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: migratedLLV}, before))
			env.r.sdsCache.StoreLVs([]internal.LVData{linstorData("")}, bytes.Buffer{})
			env.mockCmds.EXPECT().GetLV(gomock.Any(), deleteVGActual, linstorLV).Return(linstorData(""), "lvs", bytes.Buffer{}, nil).Times(1)

			result, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: stale})
			require.NoError(t, err)
			assert.Positive(t, result.RequeueAfter)
			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: migratedLLV}, got))
			assert.Equal(t, before.Status, got.Status)
		})
	}
}

// The agent stopped after it had tagged the Logical Volume and before it wrote the
// status. The tag is enough to go on, whoever claims the volume by then.
func TestReconcile_VolumeMigratedFromLINSTORAfterARestart(t *testing.T) {
	ctx := context.Background()
	env := newDeletedVolumeEnv(ctx, t)
	env.reconcilable(ctx, t, "node-1", deleteVGActual)
	llv := newMigratedLLV(ctx, t, env, migratedLLV, failedBeforeUpgrade())
	rival := newMigratedLLV(ctx, t, env, migratedRival, nil)
	own := linstorData(utils.LLVTag(migratedLLV))
	env.r.sdsCache.StoreLVs([]internal.LVData{own}, bytes.Buffer{})
	env.mockCmds.EXPECT().GetLV(gomock.Any(), deleteVGActual, linstorLV).Return(own, "lvs", bytes.Buffer{}, nil).Times(1) // for the rival

	for object, want := range map[*v1alpha1.LVMLogicalVolume]string{llv: v1alpha1.PhaseCreated, rival: v1alpha1.PhaseFailed} {
		_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: object})
		require.NoError(t, err)
		got := &v1alpha1.LVMLogicalVolume{}
		require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: object.Name}, got))
		assert.Equal(t, want, got.Status.Phase, object.Name)
	}
}

// Nothing is accepted on the way out: the Logical Volume is erased and removed only
// if it has been tagged before.
func TestReconcile_DeletionOfAVolumeMigratedFromLINSTOR(t *testing.T) {
	for _, tc := range []struct {
		name, tags string
		wantRemove bool
	}{
		{name: "never accepted"},
		{name: "tagged, the status not written", tags: utils.LLVTag(migratedLLV), wantRemove: true},
		{name: "tagged with team", tags: linstorTeamTag + "," + utils.LLVTag(migratedLLV), wantRemove: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newDeletedVolumeEnv(ctx, t)
			env.reconcilable(ctx, t, "node-1", deleteVGActual)
			llv := newMigratedLLV(ctx, t, env, migratedLLV, failedBeforeUpgrade())
			method := v1alpha1.VolumeCleanupRandomFillSinglePass
			llv.Spec.VolumeCleanup = &method
			require.NoError(t, env.cl.Update(ctx, llv))
			require.NoError(t, env.cl.Delete(ctx, llv))
			require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: migratedLLV}, llv))
			lv := linstorData(tc.tags)
			env.r.sdsCache.StoreLVs([]internal.LVData{lv}, bytes.Buffer{})
			cleaned := false
			env.r.cleanup = func(context.Context, *v1alpha1.LVMLogicalVolume, *cache.LVData, string, func() error) (bool, error) {
				cleaned = true
				return false, nil
			}
			reads := 1
			if tc.wantRemove {
				reads = 2
				env.expectGone(linstorLV).After(env.mockCmds.EXPECT().RemoveLVIfUnchanged(gomock.Any(), lv).Return("lvremove", nil).Times(1))
			}
			env.mockCmds.EXPECT().GetLV(gomock.Any(), deleteVGActual, linstorLV).Return(lv, "lvs", bytes.Buffer{}, nil).Times(reads)

			_, err := env.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: llv})
			require.NoError(t, err)
			assert.Equal(t, tc.wantRemove, cleaned)
			require.Error(t, env.cl.Get(ctx, client.ObjectKey{Name: migratedLLV}, &v1alpha1.LVMLogicalVolume{}), "the resource must be gone")
		})
	}
}
