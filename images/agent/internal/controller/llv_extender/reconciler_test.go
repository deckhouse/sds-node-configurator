/*
Copyright 2025 Flant JSC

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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const testNodeName = "test_node"

func TestLLVExtender(t *testing.T) {
	t.Run("ShouldReconcileCreate", func(t *testing.T) {
		t.Run("local_lvg_returns_true", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{}
			lvg.Spec.Local.NodeName = testNodeName
			assert.True(t, r.ShouldReconcileCreate(lvg))
		})

		t.Run("non_local_lvg_returns_false", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{}
			lvg.Spec.Local.NodeName = "other_node"
			assert.False(t, r.ShouldReconcileCreate(lvg))
		})
	})

	t.Run("ShouldReconcileUpdate", func(t *testing.T) {
		t.Run("local_lvg_returns_true", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{}
			lvg.Spec.Local.NodeName = testNodeName
			assert.True(t, r.ShouldReconcileUpdate(nil, lvg))
		})

		t.Run("non_local_lvg_returns_false", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{}
			lvg.Spec.Local.NodeName = "other_node"
			assert.False(t, r.ShouldReconcileUpdate(nil, lvg))
		})
	})

	t.Run("shouldLLVExtenderReconcileEvent", func(t *testing.T) {
		t.Run("empty_status_returns_false", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{}
			assert.False(t, r.shouldLLVExtenderReconcileEvent(lvg))
		})

		t.Run("not_ready_phase_returns_false", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{
				Status: v1alpha1.LVMVolumeGroupStatus{
					Phase: "NotReady",
					Nodes: []v1alpha1.LVMVolumeGroupNode{
						{Name: testNodeName},
					},
					ExtentSize: resource.MustParse("4Mi"),
				},
			}
			assert.False(t, r.shouldLLVExtenderReconcileEvent(lvg))
		})

		t.Run("zero_extent_size_returns_false", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{
				Status: v1alpha1.LVMVolumeGroupStatus{
					Phase: internal.PhaseReady,
					Nodes: []v1alpha1.LVMVolumeGroupNode{
						{Name: testNodeName},
					},
				},
			}
			assert.False(t, r.shouldLLVExtenderReconcileEvent(lvg))
		})

		t.Run("all_conditions_met_returns_true", func(t *testing.T) {
			r := setupExtenderReconciler()
			lvg := &v1alpha1.LVMVolumeGroup{
				Status: v1alpha1.LVMVolumeGroupStatus{
					Phase: internal.PhaseReady,
					Nodes: []v1alpha1.LVMVolumeGroupNode{
						{Name: testNodeName},
					},
					ExtentSize: resource.MustParse("4Mi"),
				},
			}
			assert.True(t, r.shouldLLVExtenderReconcileEvent(lvg))
		})
	})
}

// A whole-VG volume must be left alone. The VG size LVM reports is the raw
// device sum and is not a multiple of the extent, so rounding a "100%FREE"
// request up asks for one extent more than the VG holds; the reconciler then
// decides the LV has to grow, finds no free space, and parks the volume in
// Failed with "unable to extend LV, err: not enough space". Whether a given
// disk hit it was decided by whether its VG size happened to be aligned, so a
// fifteen-OSD sds-elastic cluster lost a volume or two and never reached Ready.
func TestLLVExtenderPercentSizeVolumeIsNotExtended(t *testing.T) {
	const (
		vgNameOnNode = "test_vg"
		lvNameOnNode = "test_lv"
		lvgName      = "test_lvg"
		llvName      = "test_llv"
	)

	// 20470Mi is not a multiple of the 4Mi extent; the LV created with
	// `lvcreate -l 100%FREE` therefore stops at 20468Mi.
	vgSize := resource.MustParse("20470Mi")
	lvSize := resource.MustParse("20468Mi")
	extentSize := resource.MustParse("4Mi")

	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: metav1.ObjectMeta{Name: llvName},
		Spec: v1alpha1.LVMLogicalVolumeSpec{
			LVMVolumeGroupName:    lvgName,
			ActualLVNameOnTheNode: lvNameOnNode,
			Type:                  internal.Thick,
			Size:                  "100%FREE",
		},
		Status: &v1alpha1.LVMLogicalVolumeStatus{
			Phase:      v1alpha1.PhaseCreated,
			ActualSize: lvSize,
		},
	}

	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: lvgName},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: vgNameOnNode,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: testNodeName},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{
			VGSize:     vgSize,
			VGFree:     *resource.NewQuantity(0, resource.BinarySI),
			ExtentSize: extentSize,
		},
	}

	cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{}, &v1alpha1.LVMVolumeGroup{})
	r := NewReconciler(
		cl,
		cl,
		logger.NewNop(),
		monitoring.GetMetrics(""),
		cache.New(),
		utils.NewCommands(),
		nil,
		ReconcilerConfig{NodeName: testNodeName, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures},
	).(*Reconciler)

	ctx := context.Background()
	// Status is a subresource on the fake client, so it is written separately
	// from the object itself.
	llvStatus := llv.Status
	llv.Status = nil
	require.NoError(t, r.cl.Create(ctx, llv))
	llv.Status = llvStatus
	require.NoError(t, r.cl.Status().Update(ctx, llv))
	require.NoError(t, r.cl.Create(ctx, lvg))

	r.sdsCache.StoreLVs([]internal.LVData{{
		LVName: lvNameOnNode,
		LvTags: utils.LLVTag(llvName),
		VGName: vgNameOnNode,
		LVSize: lvSize,
	}}, bytes.Buffer{})

	shouldRetry := r.ReconcileLVMLogicalVolumeExtension(ctx, lvg)
	assert.False(t, shouldRetry, "a volume that already owns every free extent needs no retry")

	updated := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, r.cl.Get(ctx, client.ObjectKey{Name: llvName}, updated))
	require.NotNil(t, updated.Status)
	assert.Equal(t, v1alpha1.PhaseCreated, updated.Status.Phase,
		"the volume must stay Created; extending it would fail with \"not enough space\"")
}

// A "not enough space" verdict is computed from the group's free space, which
// lags behind the LV the agent has just created. The volume this test starts
// from is the shape a run leaves behind: the LV is already the size it asked
// for, but an earlier pass - which saw free extents that were in truth already
// spent - parked the volume in Failed. Nothing else ever revisits it, so the
// phase has to be cleared here, on the pass that finds the volume correct.
func TestLLVExtenderClearsAStaleFailure(t *testing.T) {
	const (
		vgNameOnNode = "test_vg"
		lvNameOnNode = "test_lv"
		lvgName      = "test_lvg"
		llvName      = "test_llv"
	)

	vgSize := resource.MustParse("20476Mi")
	lvSize := resource.MustParse("20476Mi")
	extentSize := resource.MustParse("4Mi")

	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: metav1.ObjectMeta{Name: llvName},
		Spec: v1alpha1.LVMLogicalVolumeSpec{
			LVMVolumeGroupName:    lvgName,
			ActualLVNameOnTheNode: lvNameOnNode,
			Type:                  internal.Thick,
			Size:                  "100%FREE",
		},
		Status: &v1alpha1.LVMLogicalVolumeStatus{
			Phase:      v1alpha1.PhaseFailed,
			Reason:     "unable to extend LV, err: not enough space",
			ActualSize: lvSize,
		},
	}

	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: lvgName},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: vgNameOnNode,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: testNodeName},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{
			VGSize:     vgSize,
			VGFree:     *resource.NewQuantity(0, resource.BinarySI),
			ExtentSize: extentSize,
		},
	}

	cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{}, &v1alpha1.LVMVolumeGroup{})
	r := NewReconciler(
		cl,
		cl,
		logger.NewNop(),
		monitoring.GetMetrics(""),
		cache.New(),
		utils.NewCommands(),
		nil,
		ReconcilerConfig{NodeName: testNodeName, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures},
	).(*Reconciler)

	ctx := context.Background()
	llvStatus := llv.Status
	llv.Status = nil
	require.NoError(t, r.cl.Create(ctx, llv))
	llv.Status = llvStatus
	require.NoError(t, r.cl.Status().Update(ctx, llv))
	require.NoError(t, r.cl.Create(ctx, lvg))

	r.sdsCache.StoreLVs([]internal.LVData{{
		LVName: lvNameOnNode,
		LvTags: utils.LLVTag(llvName),
		VGName: vgNameOnNode,
		LVSize: lvSize,
	}}, bytes.Buffer{})

	shouldRetry := r.ReconcileLVMLogicalVolumeExtension(ctx, lvg)
	assert.False(t, shouldRetry, "clearing the phase of a correct volume needs no retry")

	updated := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, r.cl.Get(ctx, client.ObjectKey{Name: llvName}, updated))
	require.NotNil(t, updated.Status)
	assert.Equal(t, v1alpha1.PhaseCreated, updated.Status.Phase,
		"a volume that is already the size it asked for must not stay Failed")
	assert.Empty(t, updated.Status.Reason, "the stale failure message must go with the phase")
}

func TestLLVExtenderComparesGrowthWithFreeSpace(t *testing.T) {
	const (
		vgNameOnNode = "test_vg"
		lvNameOnNode = "test_lv"
		lvgName      = "test_lvg"
		llvName      = "test_llv"
		poolName     = "test_pool"
	)

	extentSize := resource.MustParse("4Mi")
	q := resource.MustParse

	type testCase struct {
		name       string
		llvType    string
		size       string
		lvSize     resource.Quantity
		vgSize     resource.Quantity
		vgFree     resource.Quantity
		pool       *v1alpha1.LVMVolumeGroupThinPoolStatus
		extendTo   *resource.Quantity
		wantFailed bool
		noStatus   bool
	}

	extendTo := func(s string) *resource.Quantity {
		v := q(s)
		return &v
	}

	cases := []testCase{
		{
			name:     "thick_growth_fits_while_full_size_does_not",
			llvType:  internal.Thick,
			size:     "50%",
			lvSize:   q("40Gi"),
			vgSize:   q("100Gi"),
			vgFree:   q("12Gi"),
			extendTo: extendTo("50Gi"),
		},
		{
			name:     "thick_growth_equals_free_space",
			llvType:  internal.Thick,
			size:     "50%",
			lvSize:   q("40Gi"),
			vgSize:   q("100Gi"),
			vgFree:   q("10Gi"),
			extendTo: extendTo("50Gi"),
		},
		{
			name:     "thick_growth_of_volume_without_status",
			llvType:  internal.Thick,
			size:     "50%",
			lvSize:   q("40Gi"),
			vgSize:   q("100Gi"),
			vgFree:   q("10Gi"),
			extendTo: extendTo("50Gi"),
			noStatus: true,
		},
		{
			name:       "thick_growth_one_extent_over_free_space",
			llvType:    internal.Thick,
			size:       "50%",
			lvSize:     q("40Gi"),
			vgSize:     q("100Gi"),
			vgFree:     q("10236Mi"),
			wantFailed: true,
		},
		{
			name:    "thick_already_at_target",
			llvType: internal.Thick,
			size:    "50%",
			lvSize:  q("50Gi"),
			vgSize:  q("100Gi"),
			vgFree:  q("0"),
		},
		{
			name:    "thin_growth_fits_under_allocation_limit",
			llvType: internal.Thin,
			size:    "50%",
			lvSize:  q("60Gi"),
			vgSize:  q("100Gi"),
			pool: &v1alpha1.LVMVolumeGroupThinPoolStatus{
				Name:            poolName,
				Ready:           true,
				ActualSize:      q("100Gi"),
				AllocationLimit: "150%",
				AllocatedSize:   q("130Gi"),
				AvailableSpace:  q("20Gi"),
			},
			extendTo: extendTo("75Gi"),
		},
		{
			name:    "thin_growth_equals_allocation_headroom",
			llvType: internal.Thin,
			size:    "100%",
			lvSize:  q("100Gi"),
			vgSize:  q("100Gi"),
			pool: &v1alpha1.LVMVolumeGroupThinPoolStatus{
				Name:            poolName,
				Ready:           true,
				ActualSize:      q("100Gi"),
				AllocationLimit: "150%",
				AllocatedSize:   q("100Gi"),
				AvailableSpace:  q("50Gi"),
			},
			extendTo: extendTo("150Gi"),
		},
		{
			name:    "thin_growth_over_allocation_headroom",
			llvType: internal.Thin,
			size:    "50%",
			lvSize:  q("60Gi"),
			vgSize:  q("100Gi"),
			pool: &v1alpha1.LVMVolumeGroupThinPoolStatus{
				Name:            poolName,
				Ready:           true,
				ActualSize:      q("100Gi"),
				AllocationLimit: "150%",
				AllocatedSize:   q("140Gi"),
				AvailableSpace:  q("10Gi"),
			},
			wantFailed: true,
		},
		{
			name:    "thin_already_at_target",
			llvType: internal.Thin,
			size:    "50%",
			lvSize:  q("75Gi"),
			vgSize:  q("100Gi"),
			pool: &v1alpha1.LVMVolumeGroupThinPoolStatus{
				Name:            poolName,
				Ready:           true,
				ActualSize:      q("100Gi"),
				AllocationLimit: "150%",
				AllocatedSize:   q("150Gi"),
				AvailableSpace:  q("0"),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			ctrl := gomock.NewController(t)
			mockCmds := mock_utils.NewMockCommands(ctrl)

			cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{}, &v1alpha1.LVMVolumeGroup{})
			r := NewReconciler(
				cl,
				cl,
				logger.NewNop(),
				monitoring.GetMetrics(""),
				cache.New(),
				mockCmds,
				nil,
				ReconcilerConfig{NodeName: testNodeName, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures},
			).(*Reconciler)

			llv := &v1alpha1.LVMLogicalVolume{
				ObjectMeta: metav1.ObjectMeta{Name: llvName},
				Spec: v1alpha1.LVMLogicalVolumeSpec{
					LVMVolumeGroupName:    lvgName,
					ActualLVNameOnTheNode: lvNameOnNode,
					Type:                  tc.llvType,
					Size:                  tc.size,
				},
			}
			lvData := internal.LVData{LVName: lvNameOnNode, VGName: vgNameOnNode, LVSize: tc.lvSize, LvTags: utils.LLVTag(llvName)}
			lvg := &v1alpha1.LVMVolumeGroup{
				ObjectMeta: metav1.ObjectMeta{Name: lvgName},
				Spec: v1alpha1.LVMVolumeGroupSpec{
					ActualVGNameOnTheNode: vgNameOnNode,
					Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: testNodeName},
				},
				Status: v1alpha1.LVMVolumeGroupStatus{
					VGSize:     tc.vgSize,
					VGFree:     tc.vgFree,
					ExtentSize: extentSize,
				},
			}
			if tc.pool != nil {
				llv.Spec.Thin = &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: tc.pool.Name}
				lvData.PoolName = tc.pool.Name
				lvg.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{*tc.pool}
				listing := []internal.LVData{
					{LVName: tc.pool.Name, VGName: vgNameOnNode, LVAttr: "twi-aotz--", LVSize: tc.pool.ActualSize},
					lvData,
					{LVName: "other_lv", VGName: vgNameOnNode, PoolName: tc.pool.Name, LVSize: *resource.NewQuantity(tc.pool.AllocatedSize.Value()-tc.lvSize.Value(), resource.BinarySI)},
				}
				mockCmds.EXPECT().GetVGLogicalVolumes(gomock.Any(), vgNameOnNode).Return(listing, "lvs", bytes.Buffer{}, nil).AnyTimes()
			}

			require.NoError(t, r.cl.Create(ctx, llv))
			if !tc.noStatus {
				llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, ActualSize: tc.lvSize}
				require.NoError(t, r.cl.Status().Update(ctx, llv))
			}
			require.NoError(t, r.cl.Create(ctx, lvg))
			r.sdsCache.StoreLVs([]internal.LVData{lvData}, bytes.Buffer{})

			grows := tc.extendTo != nil
			if grows {
				extended := lvData
				extended.LVSize = *tc.extendTo
				gomock.InOrder(
					mockCmds.EXPECT().GetLV(gomock.Any(), vgNameOnNode, lvNameOnNode).Return(lvData, "lvs", bytes.Buffer{}, nil),
					mockCmds.EXPECT().ExtendLV(tc.extendTo.Value(), vgNameOnNode, lvNameOnNode).Return("lvextend", nil),
					mockCmds.EXPECT().GetLV(gomock.Any(), vgNameOnNode, lvNameOnNode).Return(extended, "lvs", bytes.Buffer{}, nil),
				)
			}

			shouldRetry := r.ReconcileLVMLogicalVolumeExtension(ctx, lvg)

			updated := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, r.cl.Get(ctx, client.ObjectKey{Name: llvName}, updated))
			require.NotNil(t, updated.Status)

			if tc.wantFailed {
				assert.True(t, shouldRetry, "a growth that does not fit yet is retried")
				assert.Equal(t, v1alpha1.PhaseFailed, updated.Status.Phase)
				assert.Contains(t, updated.Status.Reason, "not enough space")
				return
			}

			wantSize := tc.lvSize
			if grows {
				wantSize = *tc.extendTo
			}
			assert.False(t, shouldRetry)
			assert.Equal(t, v1alpha1.PhaseCreated, updated.Status.Phase)
			assert.Empty(t, updated.Status.Reason)
			assert.Equal(t, wantSize.Value(), updated.Status.ActualSize.Value())
		})
	}
}

// The main reconciler fails a volume whose name is taken by somebody else's Logical
// Volume. This one must not extend it, nor turn the volume Created since the size
// happens to be enough.
func TestExtenderDoesNotPublishUnverifiedClone(t *testing.T) {
	ctx := t.Context()
	r := setupExtenderReconciler()
	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "clone"},
		Spec: v1alpha1.LVMLogicalVolumeSpec{
			LVMVolumeGroupName: "group", ActualLVNameOnTheNode: "clone", Type: internal.Thin, Size: "50%",
			Thin:   &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: "pool"},
			Source: &v1alpha1.LVMLogicalVolumeSource{Kind: "LVMLogicalVolume", Name: "source"},
		},
	}
	require.NoError(t, r.cl.Create(ctx, llv))
	llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhasePending, OriginUUID: "source"}
	require.NoError(t, r.cl.Status().Update(ctx, llv))
	volumes, err := r.getAllLLVsWithPercentSize(ctx, "group")
	require.NoError(t, err)
	require.Empty(t, volumes)
	llv.Status.ActualSize = resource.MustParse("1Gi")
	require.NoError(t, r.cl.Status().Update(ctx, llv))
	volumes, err = r.getAllLLVsWithPercentSize(ctx, "group")
	require.NoError(t, err)
	require.Len(t, volumes, 1)
}

func TestLLVExtenderLeavesForeignLogicalVolumesAlone(t *testing.T) {
	const (
		vgName  = "test_vg"
		lvName  = "test_lv"
		lvgName = "test_lvg"
		llvName = "test_llv"
	)
	big, small := resource.MustParse("50Gi"), resource.MustParse("1Gi")

	for _, tc := range []struct {
		name    string
		created bool
		lv      internal.LVData
		fresh   *internal.LVData
	}{
		{name: "no tag, large enough", lv: internal.LVData{LVAttr: "-wi-a-----", LVSize: big}},
		{name: "created before the tags and not tagged yet", created: true, lv: internal.LVData{LVAttr: "-wi-a-----", LVSize: small}},
		{name: "no tag, too small", lv: internal.LVData{LVAttr: "-wi-a-----", LVSize: small}},
		{name: "tagged for another volume", lv: internal.LVData{LVAttr: "-wi-a-----", LVSize: small, LvTags: utils.LLVTag("other")}},
		{name: "own tag, but of another type", lv: internal.LVData{LVAttr: "Vwi-a-tz--", PoolName: "p", LVSize: small, LvTags: utils.LLVTag(llvName)}},
		{
			name:  "replaced since the scan",
			lv:    internal.LVData{LVAttr: "-wi-a-----", LVSize: small, LvTags: utils.LLVTag(llvName)},
			fresh: &internal.LVData{LVAttr: "-wi-a-----", LVSize: small, LvTags: utils.LLVTag("other")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mockCmds := mock_utils.NewMockCommands(gomock.NewController(t))
			cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{}, &v1alpha1.LVMVolumeGroup{})
			r := NewReconciler(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), mockCmds, nil,
				ReconcilerConfig{NodeName: testNodeName, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures}).(*Reconciler)
			lvg := &v1alpha1.LVMVolumeGroup{
				ObjectMeta: metav1.ObjectMeta{Name: lvgName},
				Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: vgName, Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: testNodeName}},
				Status:     v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("100Gi"), VGFree: resource.MustParse("90Gi"), ExtentSize: resource.MustParse("4Mi")},
			}
			llv := &v1alpha1.LVMLogicalVolume{
				ObjectMeta: metav1.ObjectMeta{Name: llvName},
				Spec:       v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: lvgName, ActualLVNameOnTheNode: lvName, Type: internal.Thick, Size: "50%"},
			}
			require.NoError(t, cl.Create(ctx, llv))
			llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseFailed, Reason: "by the main reconciler"}
			if tc.created {
				llv.Status.ActualVGNameOnTheNode = vgName
			}
			require.NoError(t, cl.Status().Update(ctx, llv))
			tc.lv.LVName, tc.lv.VGName = lvName, vgName
			r.sdsCache.StoreLVs([]internal.LVData{tc.lv}, bytes.Buffer{})
			if tc.fresh != nil {
				tc.fresh.LVName, tc.fresh.VGName = lvName, vgName
				mockCmds.EXPECT().GetLV(gomock.Any(), vgName, lvName).Return(*tc.fresh, "lvs", bytes.Buffer{}, nil)
			}

			r.ReconcileLVMLogicalVolumeExtension(ctx, lvg)

			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: llvName}, got))
			assert.Equal(t, v1alpha1.PhaseFailed, got.Status.Phase)
			assert.True(t, got.Status.ActualSize.IsZero())
		})
	}
}

func setupExtenderReconciler() *Reconciler {
	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{})
	r := NewReconciler(
		cl,
		cl,
		logger.NewNop(),
		monitoring.GetMetrics(""),
		cache.New(),
		utils.NewCommands(),
		nil,
		ReconcilerConfig{NodeName: testNodeName, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures},
	)
	return r.(*Reconciler)
}

// noFigures is the thin pool measurements of a node that measured nothing.
func noFigures() thinpoolusage.Pass { return thinpoolusage.Pass{} }

// The name of a deleted LVMVolumeGroup can go to one on another node, where an LV
// of the same name belongs to somebody else: it must not grow to the size of a
// volume that was created elsewhere. The strict mock has no call expected.
func TestLLVExtenderLeavesAVolumeOfAnotherNodeAlone(t *testing.T) {
	ctx := context.Background()
	cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{}, &v1alpha1.LVMVolumeGroup{})
	r := NewReconciler(
		cl, cl, logger.NewNop(), monitoring.GetMetrics(""), cache.New(),
		mock_utils.NewMockCommands(gomock.NewController(t)), nil,
		ReconcilerConfig{NodeName: testNodeName, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures},
	).(*Reconciler)

	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "llv"},
		Spec: v1alpha1.LVMLogicalVolumeSpec{
			LVMVolumeGroupName: "lvg", ActualLVNameOnTheNode: "lv", Type: internal.Thick, Size: "50%",
		},
	}
	require.NoError(t, cl.Create(ctx, llv))
	llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, NodeName: "lost_node", ActualVGNameOnTheNode: "vg"}
	require.NoError(t, cl.Status().Update(ctx, llv))

	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "lvg"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg",
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: testNodeName},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{
			VGSize: resource.MustParse("20Gi"), VGFree: resource.MustParse("19Gi"), ExtentSize: resource.MustParse("4Mi"),
		},
	}
	r.sdsCache.StoreLVs([]internal.LVData{{LVName: "lv", VGName: "vg", LVSize: resource.MustParse("1Gi")}}, bytes.Buffer{})

	assert.False(t, r.ReconcileLVMLogicalVolumeExtension(ctx, lvg))

	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "llv"}, got))
	assert.Equal(t, "lost_node", got.Status.NodeName)
	assert.Equal(t, v1alpha1.PhaseFailed, got.Status.Phase)
	assert.Contains(t, got.Status.Reason, "lost_node")
}
