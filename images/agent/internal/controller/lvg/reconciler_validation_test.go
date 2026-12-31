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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
)

func TestThinPoolLongDeviceName(t *testing.T) {
	name := strings.Repeat("p", 112)
	t.Run("growth and automatic metadata extension", func(t *testing.T) {
		r, _ := droppedPoolsReconciler(t)
		group := thinPoolLVG(name)
		group.Spec.ThinPools[0].Size = "2Gi"
		pool := thinPoolLV(thinPoolTestVG, name, declaredThinPoolTag(group.Name))
		err := r.reconcileThinPoolsIfNeeded(t.Context(), group, *r.sdsCache.FindVG(thinPoolTestVG), []internal.LVData{pool})
		require.ErrorAs(t, err, new(thinPoolNameError))
		require.ErrorContains(t, err, "6-byte pool suffix")
		var worker MetadataExtender
		job := metadataRequest{}
		job.key.VG, job.key.Pool = thinPoolTestVG, name
		succeeded, ran := worker.extend(t.Context(), job)
		require.False(t, succeeded)
		require.False(t, ran)
	})
	t.Run("new group still creates the other pool", func(t *testing.T) {
		r, mc := droppedPoolsReconciler(t)
		lvg := thinPoolLVG(name, "fits")
		require.NoError(t, r.cl.Create(t.Context(), lvg))
		mc.EXPECT().CreateThinPool(gomock.Any(), "fits", thinPoolTestVG, lvg.Name, gomock.Any()).Return("lvcreate", nil)
		vg := *r.sdsCache.FindVG(thinPoolTestVG)
		mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
		mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(createdThinPool(thinPoolTestVG, "fits"), "lvs", bytes.Buffer{}, nil)
		unplaced, failed, err := r.createThinPools(t.Context(), lvg, vg, resource.MustParse("4Mi"))
		require.Empty(t, unplaced)
		require.Empty(t, failed)
		require.ErrorAs(t, err, new(thinPoolNameError))
		require.ErrorContains(t, err, "125 bytes, exceeding the LVM limit of 124 by 1")
	})
	t.Run("existing group reports a permanent failure", func(t *testing.T) {
		r, mc := droppedPoolsReconciler(t)
		lvg := thinPoolLVG(name)
		lvg.Status.VGUuid = "vg-uuid"
		require.NoError(t, r.cl.Create(t.Context(), lvg))
		mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{*r.sdsCache.FindVG(thinPoolTestVG)}, "vgs", bytes.Buffer{}, nil)
		mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(nil, "lvs", bytes.Buffer{}, nil)
		after, err := r.runEventReconcile(t.Context(), lvg, nil)
		require.NoError(t, err)
		require.Zero(t, after)
		c := readAppliedCondition(t, r, lvg.Name)
		require.Equal(t, internal.ReasonThinPoolReconcileFailed, c.Reason)
		require.Contains(t, c.Message, name)
		require.Contains(t, c.Message, "6-byte pool suffix")
		require.Contains(t, c.Message, "spec.thinPools")
	})
	t.Run("a rejected name does not prevent removal of a dropped pool", func(t *testing.T) {
		r, mc := droppedPoolsReconciler(t)
		lvg := thinPoolLVG(name)
		lvg.Status.VGUuid = "vg-uuid"
		require.NoError(t, r.cl.Create(t.Context(), lvg))
		dropped := thinPoolLV(thinPoolTestVG, "dropped", declaredThinPoolTag(lvg.Name))
		mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{*r.sdsCache.FindVG(thinPoolTestVG)}, "vgs", bytes.Buffer{}, nil).Times(2)
		mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return([]internal.LVData{dropped}, "lvs", bytes.Buffer{}, nil).Times(2)
		gomock.InOrder(
			mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "dropped").Return(false, "lvremove", errors.New("busy")),
			mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "dropped").Return(true, "lvremove", nil),
		)
		after, err := r.runEventReconcile(t.Context(), lvg, nil)
		require.NoError(t, err)
		require.Positive(t, after)
		c := readAppliedCondition(t, r, lvg.Name)
		require.Contains(t, c.Message, name)
		require.Contains(t, c.Message, "busy")

		after, err = r.runEventReconcile(t.Context(), lvg, nil)
		require.NoError(t, err)
		require.Zero(t, after)
		c = readAppliedCondition(t, r, lvg.Name)
		require.Contains(t, c.Message, name)
		require.NotContains(t, c.Message, "busy")
	})
	t.Run("another failure still needs a retry", func(t *testing.T) {
		r, mc := droppedPoolsReconciler(t)
		lvg := thinPoolLVG(name, "retry")
		lvg.Status.VGUuid = "vg-uuid"
		require.NoError(t, r.cl.Create(t.Context(), lvg))
		dropped := thinPoolLV(thinPoolTestVG, "dropped", declaredThinPoolTag(lvg.Name))
		mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{*r.sdsCache.FindVG(thinPoolTestVG)}, "vgs", bytes.Buffer{}, nil).Times(2)
		mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return([]internal.LVData{dropped}, "lvs", bytes.Buffer{}, nil).Times(2)
		mc.EXPECT().RemoveEmptyThinPool(gomock.Any(), thinPoolTestVG, "dropped").Return(true, "lvremove", nil)
		mc.EXPECT().CreateThinPool(gomock.Any(), "retry", thinPoolTestVG, lvg.Name, gomock.Any()).Return("lvcreate", errors.New("no space"))
		after, err := r.runEventReconcile(t.Context(), lvg, nil)
		require.NoError(t, err)
		require.Positive(t, after)
		c := readAppliedCondition(t, r, lvg.Name)
		require.Contains(t, c.Message, name)
		require.Contains(t, c.Message, "no space")
	})
	t.Run("pool missing from the cache already exists on the node", func(t *testing.T) {
		r, mc := droppedPoolsReconciler(t)
		lvg := thinPoolLVG(name)
		lvg.Status.VGUuid = "vg-uuid"
		require.NoError(t, r.cl.Create(t.Context(), lvg))
		pool := thinPoolLV(thinPoolTestVG, name, declaredThinPoolTag(lvg.Name))
		mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{*r.sdsCache.FindVG(thinPoolTestVG)}, "vgs", bytes.Buffer{}, nil)
		mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return([]internal.LVData{pool}, "lvs", bytes.Buffer{}, nil)
		after, err := r.runEventReconcile(t.Context(), lvg, nil)
		require.NoError(t, err)
		require.Zero(t, after)
		require.Equal(t, internal.ReasonApplied, readAppliedCondition(t, r, lvg.Name).Reason)
	})
}

func TestThinPoolShrinkBackoff(t *testing.T) {
	r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
	var warnings bytes.Buffer
	log, err := logger.NewLoggerToWriter(&warnings, logger.WarningLevel)
	require.NoError(t, err)
	r.log = log
	lvg := thinPoolLVG("thin-pool-0")
	lvg.Spec.ThinPools[0].Size = "200Gi"
	lvg.Generation = 1
	lvg.Finalizers = []string{consumerFinalizer}
	require.NoError(t, r.cl.Create(t.Context(), lvg))
	r.sdsCache.StoreDevices([]internal.Device{{}}, bytes.Buffer{})
	r.sdsCache.StoreVGs([]internal.VGData{{VGName: thinPoolTestVG, VGSize: resource.MustParse("1Ti")}}, bytes.Buffer{})
	pool := thinPoolLV(thinPoolTestVG, "thin-pool-0", "")
	pool.LVSize = resource.MustParse("600Gi")
	r.sdsCache.StoreLVs([]internal.LVData{pool}, bytes.Buffer{})

	reconcile := func() time.Duration {
		t.Helper()
		result, err := r.Reconcile(t.Context(), controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: lvg})
		require.NoError(t, err)
		c := conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied)
		require.NotNil(t, c)
		require.Equal(t, v1.ConditionFalse, c.Status)
		require.Equal(t, internal.ReasonValidationFailed, c.Reason)
		require.Contains(t, c.Message, "200Gi is less than actual one")
		return result.RequeueAfter
	}
	require.Equal(t, 5*time.Second, reconcile())
	require.Equal(t, 10*time.Second, reconcile())
	for range 5 {
		reconcile()
	}
	require.Equal(t, 5*time.Minute, reconcile())
	require.Equal(t, 1, strings.Count(warnings.String(), "validation failed"))
	require.NotContains(t, warnings.String(), "will be requeued")

	old := lvg.DeepCopy()
	lvg.Generation++
	lvg.Spec.ThinPools[0].AllocationLimit = "150%"
	require.True(t, r.ShouldReconcileUpdate(old, lvg))
	require.NoError(t, r.cl.Update(t.Context(), lvg))
	require.Equal(t, 5*time.Second, reconcile())
	require.Equal(t, 10*time.Second, reconcile())

	pool.LVSize = resource.MustParse("610Gi")
	r.sdsCache.StoreLVs([]internal.LVData{pool}, bytes.Buffer{})
	require.Equal(t, 20*time.Second, reconcile())
	require.Equal(t, 40*time.Second, reconcile())

	old = lvg.DeepCopy()
	require.NoError(t, r.cl.Delete(t.Context(), lvg))
	require.NoError(t, r.cl.Get(t.Context(), client.ObjectKeyFromObject(lvg), lvg))
	require.True(t, r.ShouldReconcileUpdate(old, lvg))
	result, err := r.Reconcile(t.Context(), controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: lvg})
	require.NoError(t, err)
	require.Zero(t, result.RequeueAfter)
	require.Equal(t, internal.ReasonTerminating, conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied).Reason)
	require.Empty(t, r.noProgressRetries)
}

func TestValidationWakesOnFreedSpace(t *testing.T) {
	r, mc := droppedPoolsReconciler(t)
	lvg := thinPoolLVG("new")
	lvg.Spec.ThinPools[0].Size = "9Gi"
	lvg.Labels = map[string]string{internal.LVGMetadataNameLabelKey: lvg.Name}
	require.NoError(t, r.cl.Create(t.Context(), lvg))
	d := &Discoverer{cl: r.cl, lvgCl: r.lvgCl, metrics: r.metrics, log: r.log, sdsCache: r.sdsCache}
	d.cfg.NodeName = r.cfg.NodeName
	vg := r.sdsCache.FindVG(thinPoolTestVG)
	publish := func() {
		t.Helper()
		candidate := internal.LVMVolumeGroupCandidate{
			ActualVGNameOnTheNode: vg.VGName, VGUUID: vg.VGUUID, VGSize: vg.VGSize, VGFree: vg.VGFree, ExtentSize: vg.VGExtentSize,
			AllocatedSize: getVGAllocatedSize(*vg),
			Nodes:         map[string][]internal.LVMVGDevice{r.cfg.NodeName: {{BlockDevice: "disk", Path: "/dev/sdb"}}},
		}
		require.True(t, hasLVMVolumeGroupDiff(r.log, *lvg, candidate))
		require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(t.Context(), lvg, candidate))
	}
	publish()
	var after time.Duration
	var err error
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{*vg}, "vgs", bytes.Buffer{}, nil).Times(7)
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(nil, "lvs", bytes.Buffer{}, nil).Times(7)
	for range 7 {
		after, err = r.runEventReconcile(t.Context(), lvg, nil)
		require.NoError(t, err)
	}
	require.Equal(t, 5*time.Minute, after)
	require.Equal(t, internal.ReasonApplied, readAppliedCondition(t, r, lvg.Name).Reason)
	require.Contains(t, readAppliedCondition(t, r, lvg.Name).Message, "thin pool new is not created yet")
	old := lvg.DeepCopy()
	vg.VGFree = resource.MustParse("10Gi")
	r.sdsCache.StoreVGs([]internal.VGData{*vg}, bytes.Buffer{})
	publish()
	require.Equal(t, old.Spec, lvg.Spec)
	require.Equal(t, old.Status.Nodes, lvg.Status.Nodes)
	require.Positive(t, lvg.Status.VGFree.Cmp(old.Status.VGFree))
	require.True(t, r.ShouldReconcileUpdate(old, lvg))
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(nil, "lvs", bytes.Buffer{}, nil)
	mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{*vg}, "vgs", bytes.Buffer{}, nil).Times(2)
	rows := createdThinPool(thinPoolTestVG, "new")
	rows[0].LVSize = resource.MustParse("9Gi")
	rows[1].LVSize = resource.MustParse("128Mi")
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(rows, "lvs", bytes.Buffer{}, nil)
	mc.EXPECT().CreateThinPool(gomock.Any(), "new", thinPoolTestVG, lvg.Name, int64(9)<<30).Return("lvcreate", nil)
	after, err = r.runEventReconcile(t.Context(), lvg, nil)
	require.NoError(t, err)
	require.Zero(t, after)
	require.Equal(t, internal.ReasonApplied, readAppliedCondition(t, r, lvg.Name).Reason)
}

func TestValidationFilesystemRetry(t *testing.T) {
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).Return(internal.FilesystemInfo{}, errors.New("EIO")).AnyTimes()
	r := reconcilerWithMockedCommands(t, mc)
	lvg := slLVG(slEntry("40%"), "")
	require.NoError(t, r.cl.Create(t.Context(), lvg))
	for range 3 {
		after, err := r.reconcileLVGCreateFunc(t.Context(), lvg, nil)
		require.NoError(t, err)
		require.Contains(t, readAppliedCondition(t, r, lvg.Name).Message, "EIO")
		require.Equal(t, 5*time.Second, after)
	}
}

func TestValidationDefaultRetryAndCauseChange(t *testing.T) {
	r := setupReconciler()
	lvg := thinPoolLVG()
	require.NoError(t, r.cl.Create(t.Context(), lvg))
	retry := func(cause string) time.Duration {
		t.Helper()
		after, err := r.retryValidation(t.Context(), lvg, validationFailure{message: "same text", backoffCause: cause})
		require.NoError(t, err)
		return after
	}
	require.Equal(t, 5*time.Second, retry(poolShrink))
	require.Equal(t, 10*time.Second, retry(poolShrink))
	require.Equal(t, 5*time.Second, retry(poolsExceedFree))
	require.Equal(t, 10*time.Second, retry(poolsExceedFree))
	for range 3 {
		require.Equal(t, 5*time.Second, retry(""))
	}
	require.Empty(t, r.noProgressRetries)
}

func TestValidationUpdateEvents(t *testing.T) {
	r := setupReconciler()
	old := thinPoolLVG("pool")
	old.Labels = map[string]string{internal.LVGMetadataNameLabelKey: old.Name}
	old.Status.Conditions = []v1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: v1.ConditionFalse, Reason: internal.ReasonValidationFailed}}
	old.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", ActualSize: resource.MustParse("2Gi")}}
	check := func(next *v1alpha1.LVMVolumeGroup) {
		t.Helper()
		require.True(t, r.ShouldReconcileUpdate(old, next))
		next.Status.Conditions[0].Reason = internal.ReasonApplied
		next.Status.Conditions[0].Status = v1.ConditionTrue
		require.False(t, r.ShouldReconcileUpdate(old, next))
	}
	next := old.DeepCopy()
	next.Status.VGSize = resource.MustParse("11Gi")
	check(next)
	next = old.DeepCopy()
	next.Status.ThinPools[0].ActualSize = resource.MustParse("3Gi")
	check(next)
	next = old.DeepCopy()
	next.Status.ThinPools = nil
	check(next)
	next = old.DeepCopy()
	next.Status.ThinPools = append(next.Status.ThinPools, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "other"})
	check(next)
	next = old.DeepCopy()
	next.Status.Conditions = append(next.Status.Conditions, v1.Condition{Type: internal.TypeVGReady, Status: v1.ConditionFalse, Reason: internal.ReasonScanFailed})
	check(next)
	next = old.DeepCopy()
	next.Status.ThinPools[0].UsedSize = resource.MustParse("1Gi")
	require.False(t, r.ShouldReconcileUpdate(old, next))
}

func TestAppliedPoolGrowthWakesOnFreedSpace(t *testing.T) {
	r := setupReconciler()
	for _, size := range []string{"6Gi", "75%"} {
		t.Run(size, func(t *testing.T) {
			old := thinPoolLVG("pool")
			old.Labels = map[string]string{internal.LVGMetadataNameLabelKey: old.Name}
			old.Spec.ThinPools[0].Size = size
			old.Status.VGSize = resource.MustParse("8Gi")
			old.Status.VGFree = resource.MustParse("2Gi")
			old.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", ActualSize: resource.MustParse("1Gi"), Ready: true}}
			old.Status.Conditions = []v1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: v1.ConditionTrue, Reason: internal.ReasonApplied}}
			next := old.DeepCopy()
			next.Status.ThinPools[0].Message = "waiting for space"
			require.False(t, r.ShouldReconcileUpdate(old, next))
			next.Status.VGFree = resource.MustParse("6Gi")
			require.True(t, r.ShouldReconcileUpdate(old, next), "an existing pool below its target needs another reconcile")
			require.False(t, r.ShouldReconcileUpdate(next, old))
			next.Status.ThinPools[0].ActualSize = resource.MustParse("6Gi")
			require.False(t, r.ShouldReconcileUpdate(old, next), "pool has reached its target")
		})
	}
}

func TestAppliedPoolWaitIgnoresStatusWrites(t *testing.T) {
	r := setupReconciler()
	old := thinPoolLVG("existing", "waiting")
	old.Labels = map[string]string{internal.LVGMetadataNameLabelKey: old.Name}
	old.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "existing", ActualSize: resource.MustParse("1Gi")}}
	old.Status.Conditions = []v1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: v1.ConditionTrue, Reason: internal.ReasonApplied}}
	next := old.DeepCopy()
	next.Status.Conditions[0].Message = "thin pool waiting is not created yet"
	next.Status.Conditions[0].LastTransitionTime = v1.Now()
	require.False(t, r.ShouldReconcileUpdate(old, next))
	next.Status.ThinPools[0].UsedSize = resource.MustParse("512Mi")
	next.Status.ThinPools[0].ActualSize = resource.MustParse("2Gi")
	next.Status.ThinPools[0].Ready = true
	require.False(t, r.ShouldReconcileUpdate(old, next))
	next.Status.VGFree = resource.MustParse("9Gi")
	require.False(t, r.ShouldReconcileUpdate(old, next))
	next.Status.VGFree = resource.MustParse("11Gi")
	require.True(t, r.ShouldReconcileUpdate(old, next))
	next.Status.ThinPools = append(next.Status.ThinPools, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "waiting"})
	require.False(t, r.ShouldReconcileUpdate(old, next), "all requested pools are present")
}

func TestValidationCreateAfterDeviceGrowth(t *testing.T) {
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	var groups []internal.VGData
	mc.EXPECT().GetAllVGs(gomock.Any()).DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		return groups, "vgs", bytes.Buffer{}, nil
	}).AnyTimes()
	r := reconcilerWithMockedCommands(t, mc)
	r.sdsCache.StoreDevices([]internal.Device{{}}, bytes.Buffer{})
	bd := &v1alpha1.BlockDevice{
		ObjectMeta: v1.ObjectMeta{Name: "disk", Labels: map[string]string{"disk": "data"}},
		Status:     v1alpha1.BlockDeviceStatus{Size: resource.MustParse("10Gi"), NodeName: r.cfg.NodeName, Consumable: true, Path: "/dev/sdb"},
	}
	require.NoError(t, r.cl.Create(t.Context(), bd))
	lvg := thinPoolLVG("pool")
	lvg.Status = v1alpha1.LVMVolumeGroupStatus{}
	lvg.Spec.Type = internal.Local
	lvg.Spec.ThinPools[0].Size = "20Gi"
	lvg.Spec.BlockDeviceSelector = &v1.LabelSelector{MatchLabels: bd.Labels}
	require.NoError(t, r.cl.Create(t.Context(), lvg))
	reconcile := func() time.Duration {
		t.Helper()
		result, err := r.Reconcile(t.Context(), controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: lvg})
		require.NoError(t, err)
		return result.RequeueAfter
	}
	for range 6 {
		reconcile()
	}
	require.Equal(t, 5*time.Minute, reconcile())
	require.Equal(t, internal.ReasonValidationFailed, readAppliedCondition(t, r, lvg.Name).Reason)
	bd.Status.Size = resource.MustParse("30Gi")
	require.NoError(t, r.cl.Update(t.Context(), bd))
	old := lvg.DeepCopy()
	lvg.Labels[internal.LVGUpdateTriggerLabel] = "true"
	require.NoError(t, r.cl.Update(t.Context(), lvg))
	require.True(t, r.ShouldReconcileUpdate(old, lvg))
	mc.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, nil)
	mc.EXPECT().CreatePV(gomock.Any(), thinPoolTestVG, bd.Status.Path).Return("pvcreate", nil)
	mc.EXPECT().CreateVGLocal(thinPoolTestVG, lvg.Name, []string{bd.Status.Path}).Return("vgcreate", nil)
	mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{bd.Status.Path}).Return("udevadm", nil)
	vg := internal.VGData{VGName: thinPoolTestVG, VGSize: bd.Status.Size, VGFree: bd.Status.Size, VGExtentSize: resource.MustParse("4Mi")}
	mc.EXPECT().GetVG(thinPoolTestVG).Do(func(string) { groups = []internal.VGData{vg} }).Return(vg, "vgs", bytes.Buffer{}, nil)
	rows := createdThinPool(thinPoolTestVG, "pool")
	rows[0].LVSize = resource.MustParse("20Gi")
	rows[1].LVSize = resource.MustParse("128Mi")
	mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), thinPoolTestVG).Return(rows, "lvs", bytes.Buffer{}, nil)
	mc.EXPECT().CreateThinPool(gomock.Any(), "pool", thinPoolTestVG, lvg.Name, int64(20)<<30).Return("lvcreate", nil)
	require.Zero(t, reconcile())
	require.NotContains(t, lvg.Labels, internal.LVGUpdateTriggerLabel)
	require.Equal(t, internal.ReasonApplied, readAppliedCondition(t, r, lvg.Name).Reason)
	require.Empty(t, r.noProgressRetries)
}

func TestValidationReleaseBackoffIgnoresUsedBytes(t *testing.T) {
	f := newReleaseFixture(t, false)
	f.pvs[1].PVUsed = "8388608"
	first, after := f.pass()
	require.Equal(t, 5*time.Second, after)
	f.pvs[1].PVUsed = "4194304"
	second, after := f.pass()
	require.NotEqual(t, first, second)
	require.Equal(t, 10*time.Second, after)
	f.pvs[1].VGName = "another-vg"
	message, after := f.pass()
	require.Contains(t, message, "belongs to VG another-vg")
	require.Equal(t, 5*time.Second, after)
}

func TestValidationReleaseReadFailureAfterBusyPV(t *testing.T) {
	f := newReleaseFixture(t, true)
	f.pvs[1].PVUsed = "8388608"
	for range 6 {
		f.pass()
	}
	_, after := f.pass()
	require.Equal(t, 5*time.Minute, after)
	f.pvsErr = errors.New("temporary read failure")
	for range 3 {
		message, after := f.pass()
		require.Contains(t, message, "temporary read failure")
		require.Equal(t, 5*time.Second, after)
	}
	f.pvsErr = nil
	_, after = f.pass()
	require.Equal(t, 5*time.Second, after)
}

func TestValidationReleaseBackoffTracksEachDevice(t *testing.T) {
	f := newReleaseFixture(t, false)
	f.addBD(v1alpha1.BlockDevice{
		ObjectMeta: v1.ObjectMeta{Name: "bd-3"},
		Status:     v1alpha1.BlockDeviceStatus{NodeName: "test_node", PVUuid: "pv-3"},
	})
	node := &f.lvg.Status.Nodes[0]
	node.Devices = append(node.Devices, v1alpha1.LVMVolumeGroupDevice{BlockDevice: "bd-3", PVUuid: "pv-3"})
	third := f.pvs[1]
	third.PVUuid, third.PVName, third.PVUsed = "pv-3", "/dev/sdc", "4194304"
	f.pvs = append(f.pvs, third)
	_, after := f.pass()
	require.Equal(t, 5*time.Second, after)
	node.Devices[1], node.Devices[2] = node.Devices[2], node.Devices[1]
	_, after = f.pass()
	require.Equal(t, 10*time.Second, after)
	f.pvs[1].PVUsed, f.pvs[2].PVUsed = f.pvs[2].PVUsed, f.pvs[1].PVUsed
	_, after = f.pass()
	require.Equal(t, 5*time.Second, after, "the same reasons now belong to different devices")
}

func TestValidationPoolShrinkWithPercentageFileDevice(t *testing.T) {
	for _, tc := range []struct {
		size string
		want time.Duration
	}{
		{"200Gi", 10 * time.Second},
		{"50%", 5 * time.Second},
	} {
		t.Run(tc.size, func(t *testing.T) {
			pool := thinPoolLV(thinPoolTestVG, "pool", "")
			pool.LVSize = resource.MustParse("600Gi")
			r, mc := droppedPoolsReconciler(t, pool)
			vg := r.sdsCache.FindVG(thinPoolTestVG)
			vg.VGSize = resource.MustParse("1Ti")
			r.sdsCache.StoreVGs([]internal.VGData{*vg}, bytes.Buffer{})
			fsBytes := 2048 * gibibyte
			mc.EXPECT().GetFilesystemInfo(gomock.Any(), slDir).DoAndReturn(func(context.Context, string) (internal.FilesystemInfo, error) {
				return internal.FilesystemInfo{TotalBytes: fsBytes}, nil
			}).AnyTimes()
			lvg := slLVG(slEntry("50%"), "1Ti")
			lvg.Spec.ActualVGNameOnTheNode = thinPoolTestVG
			lvg.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: tc.size}}
			require.NoError(t, r.cl.Create(t.Context(), lvg))
			for _, want := range []time.Duration{5 * time.Second, tc.want} {
				after, err := r.runEventReconcile(t.Context(), lvg, nil)
				require.NoError(t, err)
				require.Contains(t, readAppliedCondition(t, r, lvg.Name).Message, "is less than actual one 600Gi")
				require.Equal(t, want, after)
			}
			fsBytes = 2500 * gibibyte
			failure, _ := r.validateLVGForUpdateFunc(t.Context(), lvg, nil)
			if tc.size == "50%" {
				require.NotContains(t, failure.message, "is less than actual one")
			} else {
				require.Contains(t, failure.message, "is less than actual one 600Gi")
			}
		})
	}
}

func TestValidationNonPoolLVRetry(t *testing.T) {
	r, _ := droppedPoolsReconciler(t, thickLV("conflict"))
	lvg := thinPoolLVG("conflict")
	require.NoError(t, r.cl.Create(t.Context(), lvg))
	for range 3 {
		after, err := r.runEventReconcile(t.Context(), lvg, nil)
		require.NoError(t, err)
		require.Contains(t, readAppliedCondition(t, r, lvg.Name).Message, "not a thin-pool")
		require.Equal(t, 5*time.Second, after)
	}
}

func TestValidationRetryOnCreate(t *testing.T) {
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	mc.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, nil).AnyTimes()
	r := reconcilerWithMockedCommands(t, mc)
	lvg := thinPoolLVG("pool")
	lvg.Spec.ThinPools[0].Size = "20Gi"
	require.NoError(t, r.cl.Create(t.Context(), lvg))
	bd := v1alpha1.BlockDevice{
		ObjectMeta: v1.ObjectMeta{Name: "disk"},
		Status:     v1alpha1.BlockDeviceStatus{Size: resource.MustParse("10Gi")},
	}
	retry := func(consumable bool) time.Duration {
		t.Helper()
		bd.Status.Consumable = consumable
		after, err := r.runEventReconcile(t.Context(), lvg, map[string]v1alpha1.BlockDevice{bd.Name: bd})
		require.NoError(t, err)
		c := conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied)
		require.NotNil(t, c)
		require.Equal(t, internal.ReasonValidationFailed, c.Reason)
		return after
	}
	require.Equal(t, 5*time.Second, retry(true))
	require.Equal(t, 10*time.Second, retry(true))
	for range 4 {
		require.Equal(t, 5*time.Second, retry(false))
	}
	require.Equal(t, 5*time.Second, retry(true))
	require.Equal(t, 10*time.Second, retry(true))
}

func TestNoProgressRetryOnReplacement(t *testing.T) {
	r := setupReconciler()
	lvg := thinPoolLVG()
	lvg.UID = "first"
	require.Equal(t, 5*time.Second, r.noProgressRequeueAfter(lvg, "shrink"))
	require.Equal(t, 10*time.Second, r.noProgressRequeueAfter(lvg, "shrink"))
	lvg.UID = "replacement"
	require.Equal(t, 5*time.Second, r.noProgressRequeueAfter(lvg, "shrink"))
	require.Len(t, r.noProgressRetries, 1)
}
