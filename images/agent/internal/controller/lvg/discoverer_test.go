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

package lvg

/*
Copyright 2023 Flant JSC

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

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func TestLVMVolumeGroupDiscover(t *testing.T) {
	ctx := context.Background()

	t.Run("getThinPools_returns_only_thinPools", func(t *testing.T) {
		lvs := []internal.LVData{
			{
				LVName: "not_thinPool",
				LVAttr: "s",
			},
			{
				LVName: "thinPool1",
				LVAttr: "t",
			},
			{
				LVName: "thinPool2",
				LVAttr: "t",
			},
		}

		expected := []internal.LVData{
			{
				LVName: "thinPool1",
				LVAttr: "t",
			},
			{
				LVName: "thinPool2",
				LVAttr: "t",
			},
		}

		actual := getThinPools(lvs)
		assert.Equal(t, expected, actual)
	})

	t.Run("getThinPools_skips_lv_with_empty_attr_without_panicking", func(t *testing.T) {
		// An LV observed by lvs in a transient state may have an empty
		// lv_attr; getThinPools must not panic on it (index out of range).
		lvs := []internal.LVData{
			{
				LVName: "lv_with_empty_attr",
				LVAttr: "",
			},
			{
				LVName: "thinPool",
				LVAttr: "twi-aotz--",
			},
		}

		expected := []internal.LVData{
			{
				LVName: "thinPool",
				LVAttr: "twi-aotz--",
			},
		}

		actual := getThinPools(lvs)
		assert.Equal(t, expected, actual)
	})

	t.Run("checkVGHealth_returns_Operational", func(t *testing.T) {
		const (
			vgName = "testVg"
			vgUUID = "testUuid"
		)
		vgIssues := map[string]string{}
		pvIssues := map[string][]string{}
		lvIssues := map[string]map[string]string{}
		vg := internal.VGData{VGName: vgName, VGUUID: vgUUID}

		health, _ := checkVGHealth(vgIssues, pvIssues, lvIssues, vg)
		assert.Equal(t, health, internal.LVMVGHealthOperational)
	})

	t.Run("checkVGHealth_returns_NonOperational", func(t *testing.T) {
		const (
			vgName = "testVg"
			vgUUID = "testUuid"
		)
		vgIssues := map[string]string{
			vgName + vgUUID: "some-issue",
		}
		pvIssues := map[string][]string{}
		lvIssues := map[string]map[string]string{}
		vg := internal.VGData{VGName: vgName, VGUUID: vgUUID}

		health, _ := checkVGHealth(vgIssues, pvIssues, lvIssues, vg)
		assert.Equal(t, health, internal.LVMVGHealthNonOperational)
	})

	t.Run("checkVGHealth_keeps_VGReady_stable", func(t *testing.T) {
		vg := internal.VGData{VGName: "vg", VGUUID: "uuid"}
		key := vg.VGName + vg.VGUUID
		vgIssues := map[string]string{key: "VG error\n"}
		pvIssues := map[string][]string{key: {"PV 2\n", "PV 1\n"}}
		lvIssues := map[string]map[string]string{key: {"pool-b": "full", "pool-a": "missing\n"}}
		const want = "VG error\nPV 2\nPV 1\npool-a: missing\npool-b: full"

		d := setupDiscoverer(nil)
		lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "lvg"}}
		lvg.Spec.Local.NodeName = d.cfg.NodeName
		require.NoError(t, d.cl.Create(ctx, lvg))
		publish := func() string {
			t.Helper()
			health, message := checkVGHealth(vgIssues, pvIssues, lvIssues, vg)
			candidate := internal.LVMVolumeGroupCandidate{Health: health, Message: message}
			require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, lvg, candidate))
			got := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(lvg), got))
			require.Len(t, got.Status.Conditions, 1)
			require.Equal(t, internal.TypeVGReady, got.Status.Conditions[0].Type)
			assert.Equal(t, want, got.Status.Conditions[0].Message)
			return got.ResourceVersion
		}
		version := publish()
		require.Equal(t, version, publish())
		for range 100 {
			health, message := checkVGHealth(vgIssues, pvIssues, lvIssues, vg)
			require.Equal(t, internal.LVMVGHealthNonOperational, health)
			require.Equal(t, want, message)
		}
		require.Equal(t, []string{"b", "a"}, removeDuplicates([]string{"b", "a", "b"}))
	})

	t.Run("getUsedSizeMiB_returns_usedSize_in_M", func(t *testing.T) {
		size, err := resource.ParseQuantity("2Gi")
		if err != nil {
			t.Error(err)
		}

		lv := internal.LVData{
			LVSize:      size,
			DataPercent: "50",
		}
		expected := "1Gi"
		actual, err := lv.GetUsedSize()

		if assert.NoError(t, err) {
			assert.Equal(t, expected, actual.String())
		}
	})

	t.Run("sortPVsByVG_returns_sorted_pvs", func(t *testing.T) {
		const (
			firstVgName  = "firstVg"
			firstVgUUID  = "firstUUID"
			secondVgName = "secondVg"
			secondVgUUID = "secondUUID"
		)
		pvs := []internal.PVData{
			{
				PVName: "first",
				VGName: firstVgName,
				VGUuid: firstVgUUID,
			},
			{
				PVName: "second",
				VGName: secondVgName,
				VGUuid: secondVgUUID,
			},
		}

		vgs := []internal.VGData{
			{
				VGName: firstVgName,
				VGUUID: firstVgUUID,
			},
			{
				VGName: secondVgName,
				VGUUID: secondVgUUID,
			},
		}

		expected := map[string][]internal.PVData{
			firstVgName + firstVgUUID:   {pvs[0]},
			secondVgName + secondVgUUID: {pvs[1]},
		}

		actual := sortPVsByVG(pvs, vgs)
		assert.Equal(t, expected, actual)
	})

	t.Run("sortBlockDevicesByVG_returns_sorted_bds", func(t *testing.T) {
		const (
			nodeName     = "test_node"
			firstVgName  = "firstVg"
			firstVgUUID  = "firstUUID"
			secondVgName = "secondVg"
			secondVgUUID = "secondUUID"
		)
		vgs := []internal.VGData{
			{
				VGName: firstVgName,
				VGUUID: firstVgUUID,
			},
			{
				VGName: secondVgName,
				VGUUID: secondVgUUID,
			},
		}

		bds := map[string]v1alpha1.BlockDevice{
			"first": {
				ObjectMeta: metav1.ObjectMeta{Name: "first"},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:              nodeName,
					ActualVGNameOnTheNode: firstVgName,
					VGUuid:                firstVgUUID,
				},
			},
			"second": {
				ObjectMeta: metav1.ObjectMeta{Name: "second"},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:              nodeName,
					ActualVGNameOnTheNode: secondVgName,
					VGUuid:                secondVgUUID,
				},
			},
		}

		expected := map[string][]v1alpha1.BlockDevice{
			firstVgName + firstVgUUID:   {bds["first"]},
			secondVgName + secondVgUUID: {bds["second"]},
		}

		actual := sortBlockDevicesByVG(bds, vgs, nodeName)
		assert.Equal(t, expected, actual)
	})

	t.Run("sortLVsByVG_returns_sorted_LVs", func(t *testing.T) {
		const (
			firstVgName  = "firstVg"
			firstVgUUID  = "firstUUID"
			secondVgName = "secondVg"
			secondVgUUID = "secondUUID"
		)
		vgs := []internal.VGData{
			{
				VGName: firstVgName,
				VGUUID: firstVgUUID,
			},
			{
				VGName: secondVgName,
				VGUUID: secondVgUUID,
			},
		}
		lvs := []internal.LVData{
			{
				LVName: "first",
				VGName: firstVgName,
				VGUuid: firstVgUUID,
			},
			{
				LVName: "second",
				VGName: secondVgName,
				VGUuid: secondVgUUID,
			},
		}
		expected := map[string][]internal.LVData{
			firstVgName + firstVgUUID:   {lvs[0]},
			secondVgName + secondVgUUID: {lvs[1]},
		}

		actual := sortThinPoolsByVG(lvs, vgs)
		assert.Equal(t, expected, actual)
	})

	t.Run("configureCandidateNodesDevices_returns_candidates_nodes", func(t *testing.T) {
		const (
			vgName   = "test_vg"
			vgUUID   = "vg_uuid"
			nodeName = "test_node"
		)

		vg := internal.VGData{
			VGName: vgName,
			VGUUID: vgUUID,
		}

		size10G, err := resource.ParseQuantity("10G")
		if err != nil {
			t.Error(err)
		}
		size1G, err := resource.ParseQuantity("1G")
		if err != nil {
			t.Error(err)
		}

		pvs := []internal.PVData{
			{
				PVName: "test_pv1",
				PVSize: size10G,
				PVUuid: "pv_uuid1",
				VGName: vgName,
				VGUuid: vgUUID,
			},
			{
				PVName: "test_pv2",
				PVSize: size1G,
				PVUuid: "pv_uuid2",
				VGUuid: vgUUID,
				VGName: vgName,
			},
		}

		bds := []v1alpha1.BlockDevice{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "block_device1"},
				Status: v1alpha1.BlockDeviceStatus{
					Path:                  "test_pv1",
					Size:                  resource.MustParse("10G"),
					VGUuid:                vgUUID,
					ActualVGNameOnTheNode: vgName,
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "block_device2"},
				Status: v1alpha1.BlockDeviceStatus{
					Path:                  "test_pv2",
					Size:                  resource.MustParse("1G"),
					VGUuid:                vgUUID,
					ActualVGNameOnTheNode: vgName,
				},
			},
		}

		expected := map[string][]internal.LVMVGDevice{
			nodeName: {
				{
					Path:        "test_pv1",
					PVSize:      *resource.NewQuantity(size10G.Value(), resource.BinarySI),
					DevSize:     *resource.NewQuantity(size10G.Value(), resource.BinarySI),
					PVUUID:      "pv_uuid1",
					BlockDevice: "block_device1",
				},
				{
					Path:        "test_pv2",
					PVSize:      *resource.NewQuantity(size1G.Value(), resource.BinarySI),
					DevSize:     *resource.NewQuantity(size1G.Value(), resource.BinarySI),
					PVUUID:      "pv_uuid2",
					BlockDevice: "block_device2",
				},
			},
		}
		mp := map[string][]v1alpha1.BlockDevice{vgName + vgUUID: bds}
		ar := map[string][]internal.PVData{vgName + vgUUID: pvs}

		actual, _, _, unnamedPVs := setupDiscoverer(nil).configureCandidateNodeDevices(context.Background(), ar, mp, vg, nodeName)

		assert.Equal(t, expected, actual)
		assert.Empty(t, unnamedPVs, "every PV has a BlockDevice, so the device set is complete")
	})

	t.Run("sortBlockDevicesByVG", func(t *testing.T) {
		const nodeName = "test_node"

		bds := map[string]v1alpha1.BlockDevice{
			"first": {
				ObjectMeta: metav1.ObjectMeta{Name: "first"},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:              nodeName,
					VGUuid:                "firstUUID",
					ActualVGNameOnTheNode: "firstVG",
				},
			},
			"second": {
				ObjectMeta: metav1.ObjectMeta{Name: "second"},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:              nodeName,
					VGUuid:                "firstUUID",
					ActualVGNameOnTheNode: "firstVG",
				},
			},
		}

		vgs := []internal.VGData{
			{
				VGName: "firstVG",
				VGUUID: "firstUUID",
			},
		}
		actual := sortBlockDevicesByVG(bds, vgs, nodeName)
		assert.Equal(t, 1, len(actual))

		sorted := actual["firstVGfirstUUID"]
		assert.Equal(t, 2, len(sorted))
	})

	// A shared Volume Group is presented to several hosts under one VG UUID, and
	// the BlockDevice list this reads is cluster-wide, so without the node filter
	// another host's device lands in this node's group. Device paths repeat across
	// hosts, so it does not stay harmless: configureCandidateNodeDevices keys its
	// lookup by Status.Path, and getBlockDevicesNames feeds the auto-derived
	// spec.blockDeviceSelector — which nothing widens once it is written.
	t.Run("sortBlockDevicesByVG_drops_another_nodes_device_in_a_shared_VG", func(t *testing.T) {
		const (
			nodeName     = "test_node"
			sharedVGName = "shared-vg"
			sharedVGUUID = "sharedUUID"
			otherNode    = "other-node"
		)

		bds := map[string]v1alpha1.BlockDevice{
			"ours": {
				ObjectMeta: metav1.ObjectMeta{Name: "ours"},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:              nodeName,
					Path:                  "/dev/sdc",
					VGUuid:                sharedVGUUID,
					ActualVGNameOnTheNode: sharedVGName,
				},
			},
			"theirs": {
				ObjectMeta: metav1.ObjectMeta{Name: "theirs"},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:              otherNode,
					Path:                  "/dev/sdc",
					VGUuid:                sharedVGUUID,
					ActualVGNameOnTheNode: sharedVGName,
				},
			},
		}

		vgs := []internal.VGData{{VGName: sharedVGName, VGUUID: sharedVGUUID}}

		sorted := sortBlockDevicesByVG(bds, vgs, nodeName)[sharedVGName+sharedVGUUID]

		require.Len(t, sorted, 1, "only this node's BlockDevice belongs in this node's group")
		assert.Equal(t, "ours", sorted[0].Name)
	})

	t.Run("getVgType_returns_shared", func(t *testing.T) {
		vg := internal.VGData{VGShared: "shared"}
		expected := "Shared"

		actual := getVgType(vg)

		assert.Equal(t, expected, actual)
	})

	t.Run("getVgType_returns_local", func(t *testing.T) {
		vg := internal.VGData{VGShared: ""}
		expected := "Local"

		actual := getVgType(vg)

		assert.Equal(t, expected, actual)
	})

	t.Run("getSpecThinPools_returns_LVName_LVSize_map", func(t *testing.T) {
		const (
			vgName = "test_vg"
			vgUUID = "test_uuid"
		)

		vg := internal.VGData{VGName: vgName, VGUUID: vgUUID}

		firstSize, err := resource.ParseQuantity("1G")
		if err != nil {
			t.Error(err)
		}
		secondSize, err := resource.ParseQuantity("2G")
		if err != nil {
			t.Error(err)
		}

		thinPools := map[string][]internal.LVData{
			vgName + vgUUID: {
				{
					LVName: "first",
					LVSize: firstSize,
				},
				{
					LVName: "second",
					LVSize: secondSize,
				},
			},
		}

		expected := map[string]resource.Quantity{
			"first":  firstSize,
			"second": secondSize,
		}

		actual := getSpecThinPools(thinPools, vg)

		assert.Equal(t, expected, actual)
	})

	t.Run("CreateLVMVolumeGroup_creates_expected", func(t *testing.T) {
		const (
			LVMVGName             = "test_lvm"
			ActualVGNameOnTheNode = "test-vg"
			Type                  = "local"
			Health                = internal.LVMVGHealthOperational
			Message               = "No problems detected"
			VGUUID                = "test_uuid"
			NodeName              = "test-node"
		)

		d := setupDiscoverer(&DiscovererConfig{NodeName: NodeName})

		size10G := resource.MustParse("10G")
		size1G := resource.MustParse("1G")

		var (
			blockDevicesNames = []string{"first", "second"}
			specThinPools     = map[string]resource.Quantity{"first": size10G}
			statusThinPools   = []internal.ThinPoolInput{
				{
					LV: internal.LVData{LVName: "first_status_pool", LVSize: size10G, DataPercent: "40"},
				},
			}
			nodes = map[string][]internal.LVMVGDevice{
				"test-node-1": {
					{
						Path:        "test/path",
						PVSize:      size1G,
						DevSize:     size1G,
						PVUUID:      "test-pv-uuid",
						BlockDevice: "test-device",
					},
				},
			}
		)

		candidate := internal.LVMVolumeGroupCandidate{
			LVMVGName:             LVMVGName,
			ActualVGNameOnTheNode: ActualVGNameOnTheNode,
			BlockDevicesNames:     blockDevicesNames,
			SpecThinPools:         specThinPools,
			Type:                  Type,
			AllocatedSize:         size10G,
			Health:                Health,
			Message:               Message,
			StatusThinPools:       statusThinPools,
			VGSize:                size10G,
			VGUUID:                VGUUID,
			Nodes:                 nodes,
		}

		// No status.thinPools: the figures publisher writes them.
		expected := v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name:            LVMVGName,
				ResourceVersion: "1",
				OwnerReferences: []metav1.OwnerReference{},
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{
				ActualVGNameOnTheNode: ActualVGNameOnTheNode,
				ThinPools:             convertSpecThinPools(specThinPools),
				Type:                  Type,
				Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: NodeName},
				BlockDeviceSelector:   configureBlockDeviceSelector(candidate),
			},
			Status: v1alpha1.LVMVolumeGroupStatus{
				AllocatedSize: size10G,
				Nodes:         convertLVMVGNodes(nodes, nil),
				VGSize:        size10G,
				VGUuid:        VGUUID,
			},
		}

		lvg, created, err := d.CreateLVMVolumeGroupByCandidate(ctx, candidate)
		if assert.NoError(t, err) {
			assert.True(t, created, "the candidate is complete, so the import goes through")
			assert.Equal(t, &expected, lvg)
		}
	})

	t.Run("CreateLVMVolumeGroup_skips_creation_when_no_block_devices", func(t *testing.T) {
		const (
			NodeName = "test-node"
		)

		d := setupDiscoverer(&DiscovererConfig{NodeName: NodeName})

		candidate := internal.LVMVolumeGroupCandidate{
			LVMVGName:             "test-lvg-empty-bds",
			ActualVGNameOnTheNode: "test-vg",
			BlockDevicesNames:     []string{},
			Type:                  "Local",
			AllocatedSize:         resource.MustParse("10G"),
			VGSize:                resource.MustParse("10G"),
			VGUUID:                "test-uuid",
		}

		lvg, created, err := d.CreateLVMVolumeGroupByCandidate(ctx, candidate)
		assert.NoError(t, err)
		assert.NotNil(t, lvg)
		// Postponed, not created — and said so, rather than leaving the caller to
		// find out by writing a condition on a resource that is not there.
		assert.False(t, created)

		lvgs, err := d.GetAPILVMVolumeGroups(ctx)
		assert.NoError(t, err)
		_, exists := lvgs[candidate.LVMVGName]
		assert.False(t, exists, "LVG should not be created when BlockDevicesNames is empty")
	})

	t.Run("hasEmptyBlockDeviceSelector", func(t *testing.T) {
		t.Run("nil_selector_returns_true", func(t *testing.T) {
			lvg := &v1alpha1.LVMVolumeGroup{}
			assert.True(t, hasEmptyBlockDeviceSelector(lvg))
		})

		t.Run("empty_values_returns_true", func(t *testing.T) {
			lvg := &v1alpha1.LVMVolumeGroup{
				Spec: v1alpha1.LVMVolumeGroupSpec{
					BlockDeviceSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{
								Key:      internal.MetadataNameLabelKey,
								Operator: metav1.LabelSelectorOpIn,
								Values:   []string{},
							},
						},
					},
				},
			}
			assert.True(t, hasEmptyBlockDeviceSelector(lvg))
		})

		t.Run("populated_values_returns_false", func(t *testing.T) {
			lvg := &v1alpha1.LVMVolumeGroup{
				Spec: v1alpha1.LVMVolumeGroupSpec{
					BlockDeviceSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{
								Key:      internal.MetadataNameLabelKey,
								Operator: metav1.LabelSelectorOpIn,
								Values:   []string{"dev-abc123"},
							},
						},
					},
				},
			}
			assert.False(t, hasEmptyBlockDeviceSelector(lvg))
		})

		t.Run("no_metadata_name_expression_returns_false", func(t *testing.T) {
			lvg := &v1alpha1.LVMVolumeGroup{
				Spec: v1alpha1.LVMVolumeGroupSpec{
					BlockDeviceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"kubernetes.io/hostname": "node-1",
						},
					},
				},
			}
			assert.False(t, hasEmptyBlockDeviceSelector(lvg))
		})
	})

	t.Run("GetLVMVolumeGroup", func(t *testing.T) {
		const (
			LVMVGName = "test_lvm-1"
		)

		d := setupDiscoverer(nil)

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: LVMVGName,
			},
		}
		err := d.cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		defer func() {
			err = d.cl.Delete(ctx, lvg)
			if err != nil {
				t.Error(err)
			}
		}()

		actual, err := d.GetAPILVMVolumeGroups(ctx)
		if assert.NoError(t, err) {
			_, ok := actual[LVMVGName]
			assert.True(t, ok)
		}
	})

	t.Run("DeleteLVMVolumeGroup", func(t *testing.T) {
		const (
			LVMVGName = "test_lvm-2"
		)

		d := setupDiscoverer(nil)

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: LVMVGName,
			},
		}
		err := d.cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		actual, err := d.GetAPILVMVolumeGroups(ctx)
		if assert.NoError(t, err) {
			_, ok := actual[LVMVGName]
			assert.True(t, ok)
		}

		err = d.cl.Delete(ctx, lvg)
		if assert.NoError(t, err) {
			actual, err = d.GetAPILVMVolumeGroups(ctx)
			if err != nil {
				t.Error(err)
			}
			_, ok := actual[LVMVGName]
			assert.False(t, ok)
		}
	})

	t.Run("UpdateLVMVolumeGroup", func(t *testing.T) {
		const (
			LVMVGName = "test_lvm_x"
		)

		d := setupDiscoverer(nil)

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: LVMVGName,
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: d.cfg.NodeName}},
		}
		err := d.cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		actual, err := d.GetAPILVMVolumeGroups(ctx)
		if assert.NoError(t, err) {
			createdLvg, ok := actual[LVMVGName]
			assert.True(t, ok)

			candidate := internal.LVMVolumeGroupCandidate{
				LVMVGName:     LVMVGName,
				AllocatedSize: *resource.NewQuantity(1000, resource.BinarySI),
			}
			err = d.UpdateLVMVolumeGroupByCandidate(ctx, &createdLvg, candidate)
			if assert.NoError(t, err) {
				updated, err := d.GetAPILVMVolumeGroups(ctx)
				if assert.NoError(t, err) {
					updatedLvg, ok := updated[LVMVGName]
					assert.True(t, ok)

					assert.Equal(t, candidate.AllocatedSize.Value(), updatedLvg.Status.AllocatedSize.Value())
				}
			}
		}
	})

	t.Run("filterResourcesByNode_returns_current_node_resources", func(t *testing.T) {
		var (
			currentNode  = "test_node"
			vgName       = "test_vg"
			firstLVName  = "first_lv"
			secondLVName = "second_lv"

			lvs = map[string]v1alpha1.LVMVolumeGroup{
				firstLVName: {
					ObjectMeta: metav1.ObjectMeta{Name: firstLVName},
					Spec: v1alpha1.LVMVolumeGroupSpec{
						Type:                  internal.Local,
						ActualVGNameOnTheNode: vgName,
						Local: v1alpha1.LVMVolumeGroupLocalSpec{
							NodeName: "other-node",
						},
					},
				},
				secondLVName: {
					ObjectMeta: metav1.ObjectMeta{Name: secondLVName},
					Spec: v1alpha1.LVMVolumeGroupSpec{
						Type:                  internal.Local,
						ActualVGNameOnTheNode: vgName,
						Local: v1alpha1.LVMVolumeGroupLocalSpec{
							NodeName: currentNode,
						},
					},
				},
			}
		)

		expected := map[string]v1alpha1.LVMVolumeGroup{
			vgName: {
				ObjectMeta: metav1.ObjectMeta{Name: secondLVName},
				Spec: v1alpha1.LVMVolumeGroupSpec{
					Type:                  internal.Local,
					ActualVGNameOnTheNode: vgName,
					Local: v1alpha1.LVMVolumeGroupLocalSpec{
						NodeName: currentNode,
					},
				},
			},
		}

		actual := filterLVGsByNode(lvs, currentNode)

		assert.Equal(t, expected, actual)
	})

	t.Run("filterResourcesByNode_returns_no_resources_for_current_node", func(t *testing.T) {
		var (
			currentNode  = "test_node"
			anotherNode  = "another_node"
			firstLVName  = "first_lv"
			secondLVName = "second_lv"

			lvs = map[string]v1alpha1.LVMVolumeGroup{
				firstLVName: {
					ObjectMeta: metav1.ObjectMeta{Name: firstLVName},
					Spec: v1alpha1.LVMVolumeGroupSpec{
						Type: internal.Local,
						Local: v1alpha1.LVMVolumeGroupLocalSpec{
							NodeName: anotherNode,
						},
					},
				},
				secondLVName: {
					ObjectMeta: metav1.ObjectMeta{Name: secondLVName},
					Spec: v1alpha1.LVMVolumeGroupSpec{
						Type: internal.Local,
						Local: v1alpha1.LVMVolumeGroupLocalSpec{
							NodeName: anotherNode,
						},
					},
				},
			}
		)

		actual := filterLVGsByNode(lvs, currentNode)

		assert.Equal(t, 0, len(actual))
	})

	t.Run("hasLVMVolumeGroupDiff", func(t *testing.T) {
		t.Run("should_return_false", func(t *testing.T) {
			size10G, err := resource.ParseQuantity("10G")
			if err != nil {
				t.Error(err)
			}
			size1G, err := resource.ParseQuantity("1G")
			if err != nil {
				t.Error(err)
			}
			size13G, err := resource.ParseQuantity("13G")
			if err != nil {
				t.Error(err)
			}

			var (
				testLogger        = logger.NewNop()
				blockDevicesNames = []string{
					"first",
					"second",
				}
				specThinPools = map[string]resource.Quantity{
					"first":  size10G,
					"second": size1G,
				}
				specType        = "type"
				health          = internal.LVMVGHealthOperational
				message         = "all good"
				statusThinPools = []internal.ThinPoolInput{
					{
						LV: internal.LVData{LVName: "first", LVSize: size10G, DataPercent: "20"},
					},
					{
						LV: internal.LVData{LVName: "second", LVSize: size10G, DataPercent: "20"},
					},
				}
				nodes = map[string][]internal.LVMVGDevice{
					"test_node": {
						{
							Path:        "/test/ds",
							PVSize:      size1G,
							DevSize:     size13G,
							PVUUID:      "testUUID",
							BlockDevice: "something",
						},
					},
				}
			)
			candidate := internal.LVMVolumeGroupCandidate{
				BlockDevicesNames: blockDevicesNames,
				SpecThinPools:     specThinPools,
				Type:              specType,
				AllocatedSize:     size10G,
				Health:            health,
				Message:           message,
				StatusThinPools:   statusThinPools,
				VGSize:            size10G,
				Nodes:             nodes,
			}

			thinPools, err := thinPoolStatuses(v1alpha1.LVMVolumeGroup{}, statusThinPools)
			if err != nil {
				t.Error(err)
			}
			lvmVolumeGroup := v1alpha1.LVMVolumeGroup{
				Spec: v1alpha1.LVMVolumeGroupSpec{
					ThinPools: convertSpecThinPools(specThinPools),
					Type:      specType,
				},
				Status: v1alpha1.LVMVolumeGroupStatus{
					AllocatedSize: resource.MustParse("9765625Ki"),
					Nodes:         convertLVMVGNodes(nodes, nil),
					ThinPools:     thinPools,
					VGSize:        resource.MustParse("9765625Ki"),
				},
			}

			assert.False(t, hasLVMVolumeGroupDiff(testLogger, lvmVolumeGroup, candidate))
		})

		t.Run("should_return_true", func(t *testing.T) {
			size10G := resource.MustParse("10G")
			size1G := resource.MustParse("1G")
			size13G := resource.MustParse("13G")
			vgFree := resource.MustParse("5G")

			var (
				allocatedSize   = resource.MustParse("10G")
				statusThinPools = []internal.ThinPoolInput{
					{
						LV: internal.LVData{LVName: "first", LVSize: size10G, DataPercent: "20"},
					},
					{
						LV: internal.LVData{LVName: "second", LVSize: size10G, DataPercent: "20"},
					},
				}
				vgSize = resource.MustParse("10G")
				nodes  = map[string][]internal.LVMVGDevice{
					"test_node": {
						{
							Path:        "/test/ds",
							PVSize:      size1G,
							DevSize:     size13G,
							PVUUID:      "testUUID",
							BlockDevice: "something",
						},
						{
							Path:        "/test/ds2",
							PVSize:      size1G,
							DevSize:     size13G,
							PVUUID:      "testUUID2",
							BlockDevice: "something2",
						},
					},
				}
			)
			candidate := internal.LVMVolumeGroupCandidate{
				AllocatedSize:   size10G,
				StatusThinPools: statusThinPools,
				VGSize:          size10G,
				VGFree:          vgFree,
				Nodes:           nodes,
			}

			thinPools, err := thinPoolStatuses(v1alpha1.LVMVolumeGroup{}, statusThinPools)
			if err != nil {
				t.Error(err)
			}

			lvmVolumeGroup := v1alpha1.LVMVolumeGroup{
				Status: v1alpha1.LVMVolumeGroupStatus{
					AllocatedSize: allocatedSize,
					Nodes:         convertLVMVGNodes(nodes, nil),
					ThinPools:     thinPools,
					VGSize:        vgSize,
					VGFree:        *resource.NewQuantity(vgFree.Value()+10000, resource.BinarySI),
				},
			}

			assert.True(t, hasLVMVolumeGroupDiff(logger.NewNop(), lvmVolumeGroup, candidate))
		})

		t.Run("should_return_true_when_extent_size_differs", func(t *testing.T) {
			size10G := resource.MustParse("10G")

			candidate := internal.LVMVolumeGroupCandidate{
				AllocatedSize: size10G,
				VGSize:        size10G,
				ExtentSize:    resource.MustParse("4Mi"),
			}

			lvmVolumeGroup := v1alpha1.LVMVolumeGroup{
				Status: v1alpha1.LVMVolumeGroupStatus{
					AllocatedSize: resource.MustParse("9765625Ki"),
					VGSize:        resource.MustParse("9765625Ki"),
				},
			}

			assert.True(t, hasLVMVolumeGroupDiff(logger.NewNop(), lvmVolumeGroup, candidate))
		})
	})

	t.Run("updateLVGConditionIfNeeded", func(t *testing.T) {
		const (
			conType = "test-type"
			reason  = "test-reason"
			message = "test-message"
		)
		for _, tc := range []struct {
			name    string
			replace func(*v1alpha1.LVMVolumeGroup)
			written bool
		}{
			{name: "same_group", written: true},
			{name: "recreated_group", replace: func(fresh *v1alpha1.LVMVolumeGroup) { fresh.UID = "recreated" }},
			{name: "moved_to_another_node", replace: func(fresh *v1alpha1.LVMVolumeGroup) { fresh.Spec.Local.NodeName = "another-node" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				d := setupDiscoverer(nil)
				lvg := &v1alpha1.LVMVolumeGroup{
					ObjectMeta: metav1.ObjectMeta{Name: "test-lvg", UID: "original"},
					Spec:       v1alpha1.LVMVolumeGroupSpec{Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: d.cfg.NodeName}},
				}
				require.NoError(t, d.cl.Create(ctx, lvg.DeepCopy()))
				if tc.replace != nil {
					var fresh v1alpha1.LVMVolumeGroup
					require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(lvg), &fresh))
					tc.replace(&fresh)
					require.NoError(t, d.cl.Update(ctx, &fresh))
				}

				require.NoError(t, d.lvgCl.UpdateLVGConditionIfCurrent(ctx, lvg, metav1.ConditionTrue, conType, reason, message))

				var saved v1alpha1.LVMVolumeGroup
				require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(lvg), &saved))
				if !tc.written {
					require.Empty(t, saved.Status.Conditions, "a condition meant for another group must not be written to its replacement")
					return
				}
				require.Len(t, saved.Status.Conditions, 1)
				assert.Equal(t, metav1.ConditionTrue, saved.Status.Conditions[0].Status)
				assert.Equal(t, conType, saved.Status.Conditions[0].Type)
				assert.Equal(t, reason, saved.Status.Conditions[0].Reason)
				assert.Equal(t, message, saved.Status.Conditions[0].Message)
				assert.Equal(t, saved.Status.Conditions, lvg.Status.Conditions, "the caller's copy follows the written status")
			})
		}
	})
}

func setupDiscoverer(opts *DiscovererConfig) *Discoverer {
	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{})
	log := logger.NewNop()
	metrics := monitoring.GetMetrics("")
	if opts == nil {
		opts = &DiscovererConfig{NodeName: "test_node"}
	}

	sdsCache := cache.New()
	return NewDiscoverer(cl, UncachedReader{Reader: cl}, log, metrics, sdsCache, utils.NewCommands(), nil, *opts, NewPoolStatusSource(sdsCache, &thinpoolusage.Store{}))
}

// hasStatusFileDevicesDiff must match file devices by FilePath, not by slice
// position: the candidate slice is built in raw `lvm pvs` report order while
// status holds a previous reconcile's order, and a loop PV can be reported
// under /dev/loopN or an alias on different scans. A positional comparison
// would flag a spurious diff and churn status on every reconcile.
func TestHasStatusFileDevicesDiff(t *testing.T) {
	fdA := v1alpha1.LVMVolumeGroupFileDevice{
		FilePath:   "/data/sds-vg-a.d1.img",
		LoopDevice: "/dev/loop0",
		PVUuid:     "uuid-a",
		Size:       resource.MustParse("10Gi"),
	}
	fdB := v1alpha1.LVMVolumeGroupFileDevice{
		FilePath:   "/data/sds-vg-a.d2.img",
		LoopDevice: "/dev/loop1",
		PVUuid:     "uuid-b",
		Size:       resource.MustParse("20Gi"),
	}

	t.Run("same_set_different_order_is_not_a_diff", func(t *testing.T) {
		first := []v1alpha1.LVMVolumeGroupFileDevice{fdA, fdB}
		second := []v1alpha1.LVMVolumeGroupFileDevice{fdB, fdA}
		assert.False(t, hasStatusFileDevicesDiff(first, second))
	})

	t.Run("changed_loop_device_is_a_diff", func(t *testing.T) {
		moved := fdA
		moved.LoopDevice = "/dev/loop7"
		first := []v1alpha1.LVMVolumeGroupFileDevice{moved, fdB}
		second := []v1alpha1.LVMVolumeGroupFileDevice{fdA, fdB}
		assert.True(t, hasStatusFileDevicesDiff(first, second))
	})

	t.Run("different_length_is_a_diff", func(t *testing.T) {
		first := []v1alpha1.LVMVolumeGroupFileDevice{fdA, fdB}
		second := []v1alpha1.LVMVolumeGroupFileDevice{fdA}
		assert.True(t, hasStatusFileDevicesDiff(first, second))
	})

	t.Run("different_file_path_is_a_diff", func(t *testing.T) {
		renamed := fdB
		renamed.FilePath = "/data/sds-vg-a.d3.img"
		first := []v1alpha1.LVMVolumeGroupFileDevice{fdA, renamed}
		second := []v1alpha1.LVMVolumeGroupFileDevice{fdA, fdB}
		assert.True(t, hasStatusFileDevicesDiff(first, second))
	})
}

// setDiscovererClient routes status writes through the same injected client as
// discovery reads, including conflict and replacement hooks in tests.
func setDiscovererClient(d *Discoverer, cl client.Client) {
	d.cl = cl
	d.lvgCl = repository.NewLVGClient(cl, cl, d.log, d.metrics, d.cfg.NodeName, DiscovererName, nil)
}
