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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	mock_utils "github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

func partialVGFixture(t *testing.T, extra string) (*Discoverer, []internal.LVData) {
	t.Helper()
	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
	c := bdRaceCache(t)
	vgs, _ := c.GetVGs()
	vgs[0].VGAttr = "wz-pn-"
	c.StoreVGs(vgs, bytes.Buffer{})
	pvs, _ := c.GetPVs()
	c.StorePVs(append(pvs, internal.PVData{PVName: "[unknown]", PVUuid: "lost", VGName: bdRaceVGName, VGUuid: bdRaceVGUUID}), bytes.Buffer{})
	var rows []internal.LVData
	require.NoError(t, json.Unmarshal([]byte(`[
		{"lv_name":"intact","lv_attr":"twi-aotz--","data_lv":"[intact_tdata]","metadata_lv":"[intact_tmeta]"},
		{"lv_name":"[intact_tdata]","lv_attr":"Twi-ao----"},
		{"lv_name":"[intact_tmeta]","lv_attr":"ewi-ao----"},
		{"lv_name":"affected","lv_attr":"twi-aotz--","data_lv":"[affected_tdata]","metadata_lv":"[affected_tmeta]"},
		{"lv_name":"[affected_tdata]","lv_attr":"Twi-ao----"},
		{"lv_name":"[affected_tmeta]","lv_attr":"ewi-ao----"}`+extra+`]`), &rows))
	for i := range rows {
		rows[i].VGName, rows[i].VGUuid, rows[i].VGAttr = bdRaceVGName, bdRaceVGUUID, "wz-pn-"
		rows[i].LVSize = resource.MustParse("2Gi")
	}
	return bdRaceDiscoverer(t, cl, UncachedReader{Reader: cl}, c), rows
}

func TestPartialVGPublishesPoolHealthOnly(t *testing.T) {
	ctx := context.Background()
	d, rows := partialVGFixture(t, "")
	rows[4].LVAttr = "Twi-ao--p-"
	warning := "  WARNING: VG " + bdRaceVGName + " is missing PV abc-123 (last written to /dev/sdd).\n"
	d.sdsCache.StoreLVs(rows, *bytes.NewBufferString(warning))
	for _, row := range []internal.LVData{rows[0], rows[3]} {
		d.commands.(*mock_utils.MockCommands).EXPECT().GetLV(gomock.Any(), bdRaceVGName, row.LVName).
			Return(row, "lvs", *bytes.NewBufferString(warning), nil).AnyTimes()
	}
	lvg := bdRaceLVG()
	lvg.Status.VGFree = resource.MustParse("3Gi")
	lvg.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{
		{Name: "intact", Ready: false, Message: "previous failure", ActualSize: resource.MustParse("2Gi")},
		{Name: "affected", Ready: true, ActualSize: resource.MustParse("2Gi")},
	}
	require.NoError(t, d.cl.Create(ctx, lvg))
	require.NoError(t, d.cl.Status().Update(ctx, lvg))
	require.NoError(t, d.cl.Create(ctx, bdRaceBlockDevice(true)))
	publish := func() {
		p := FiguresPublisher{Client: d.cl, Node: bdRaceNode, Log: d.log, Source: NewPoolStatusSource(d.sdsCache, &thinpoolusage.Store{})}
		require.NoError(t, p.Publish(ctx, thinpoolusage.Pass{}))
	}
	var version string
	for range 2 {
		d.LVMVolumeGroupDiscoverReconcile(ctx)
		publish()
		var got v1alpha1.LVMVolumeGroup
		require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(lvg), &got))
		cond := bdRaceVGReadyCondition(t, got)
		require.NotNil(t, cond)
		assert.Equal(t, metav1.ConditionFalse, cond.Status)
		assert.Equal(t, internal.ReasonScanFailed, cond.Reason)
		require.Len(t, got.Status.ThinPools, 2)
		assert.True(t, got.Status.ThinPools[0].Ready)
		assert.Empty(t, got.Status.ThinPools[0].Message)
		assert.False(t, got.Status.ThinPools[1].Ready)
		assert.Contains(t, got.Status.ThinPools[1].Message, "missing")
		assert.Equal(t, "3Gi", got.Status.VGFree.String())
		assert.Equal(t, lvg.Status.Nodes, got.Status.Nodes)
		if version != "" {
			assert.Equal(t, version, got.ResourceVersion)
		}
		version = got.ResourceVersion
	}

	// A second scan can stop reporting even the affected pool itself.
	d.sdsCache.StoreLVs(rows[:3], bytes.Buffer{})
	d.LVMVolumeGroupDiscoverReconcile(ctx)
	var incomplete v1alpha1.LVMVolumeGroup
	require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(lvg), &incomplete))
	require.Len(t, incomplete.Status.ThinPools, 2)
	assert.True(t, incomplete.Status.ThinPools[0].Ready)
	assert.False(t, incomplete.Status.ThinPools[1].Ready)
	assert.Contains(t, incomplete.Status.ThinPools[1].Message, "Cannot verify")

	// Complete scans resume normal status publication.
	d.sdsCache = bdRaceCache(t)
	rows[4].LVAttr = "Twi-ao----"
	for i := range rows {
		rows[i].VGAttr = "wz--n-"
	}
	d.sdsCache.StoreLVs(rows, bytes.Buffer{})
	d.LVMVolumeGroupDiscoverReconcile(ctx)
	publish()
	var restored v1alpha1.LVMVolumeGroup
	require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(lvg), &restored))
	ready := bdRaceVGReadyCondition(t, restored)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionTrue, ready.Status)
	require.Len(t, restored.Status.ThinPools, 2)
	for _, tp := range restored.Status.ThinPools {
		assert.True(t, tp.Ready)
		assert.Empty(t, tp.Message)
	}
}

func TestPartialVGChecksComponents(t *testing.T) {
	for _, tc := range []struct {
		name, extra string
		change      func([]internal.LVData)
	}{
		{"pool", "", func(rows []internal.LVData) { rows[3].LVAttr = "twi-aotzp-" }},
		{"metadata", "", func(rows []internal.LVData) { rows[5].LVAttr = "ewi-ao--p-" }},
		{"unknown health", "", func(rows []internal.LVData) { rows[4].LVAttr = "Twi-ao--X-" }},
		{"suspended", "", func(rows []internal.LVData) { rows[4].LVAttr = "Twi-so----" }},
		{"failed", "", func(rows []internal.LVData) { rows[3].LVAttr = "twi-aotzF-" }},
		{"needs_check", "", func(rows []internal.LVData) { rows[3].LVAttr = "twi-cotz--" }},
		{"suspended needs_check", "", func(rows []internal.LVData) { rows[3].LVAttr = "twi-Cotz--" }},
		{"metadata read only", "", func(rows []internal.LVData) { rows[3].LVAttr = "twi-aotzM-" }},
		{"metadata full", "", func(rows []internal.LVData) { rows[3].MetadataPercent = "100.00" }},
		{"metadata unknown", "", func(rows []internal.LVData) { rows[3].MetadataPercent = "unknown" }},
		{"stale listing", "", func(rows []internal.LVData) { rows[5].VGAttr = "wz--n-" }},
		{"short attribute", "", func(rows []internal.LVData) { rows[5].LVAttr = "ewi" }},
		{"wrong VG UUID", "", func(rows []internal.LVData) { rows[5].VGUuid = "other" }},
		{"RAID image", `,{"lv_name":"[image]","lv_parent":"[affected_tdata]","lv_attr":"iwi-ao--p-"}`, nil},
		{"missing nested LV", "", func(rows []internal.LVData) { rows[4].PoolName = "[absent]" }},
		{"cycle", "", func(rows []internal.LVData) { rows[4].PoolName = "affected" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, rows := partialVGFixture(t, tc.extra)
			if tc.change != nil {
				tc.change(rows)
			}
			d.sdsCache.StoreLVs(rows, bytes.Buffer{})
			candidates, err := d.GetLVMVolumeGroupCandidates(context.Background(), nil)
			require.NoError(t, err)
			require.Len(t, candidates, 1)
			ready := make(map[string]bool)
			for _, pool := range candidates[0].StatusThinPools {
				ready[pool.LV.LVName] = pool.Ready
			}
			assert.Equal(t, map[string]bool{"intact": true, "affected": false}, ready)
		})
	}
}

func TestPartialVGKeepsUnrelatedErrors(t *testing.T) {
	d, rows := partialVGFixture(t, "")
	const diagnostic = "WARNING: Couldn't find device with uuid abc-123.\nFailed to read metadata.\n"
	d.sdsCache.StoreLVs(rows, *bytes.NewBufferString(diagnostic))
	for _, row := range []internal.LVData{rows[0], rows[3]} {
		d.commands.(*mock_utils.MockCommands).EXPECT().GetLV(gomock.Any(), bdRaceVGName, row.LVName).
			Return(row, "lvs", *bytes.NewBufferString(diagnostic), nil)
	}
	candidates, err := d.GetLVMVolumeGroupCandidates(context.Background(), nil)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Len(t, candidates[0].StatusThinPools, 2)
	for _, pool := range candidates[0].StatusThinPools {
		assert.False(t, pool.Ready)
		assert.Contains(t, pool.Message, "Failed to read metadata.")
	}
}

func TestPartialVGHealthyNestedPool(t *testing.T) {
	d, rows := partialVGFixture(t, `,{"lv_name":"[image]","lv_parent":"[intact_tdata]","lv_attr":"iwi-aor---"}`)
	rows[1].ParentLV = "intact"
	rows[2].ParentLV = "intact"
	rows[0].LVAttr, rows[0].DataPercent = "twi---tz--", "1.23"
	d.sdsCache.StoreLVs(rows, bytes.Buffer{})
	candidates, err := d.GetLVMVolumeGroupCandidates(context.Background(), nil)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Len(t, candidates[0].StatusThinPools, 2)
	for _, pool := range candidates[0].StatusThinPools {
		assert.True(t, pool.Ready, "%s: %s", pool.LV.LVName, pool.Message)
	}
}

// LVM2 v2_03_42: lib/metadata/lv.c (lv_attr_dup_with_info_and_seg_status)
// and lib/activate/activate.c (lv_info_with_seg_status). The used cache
// pool and the layered VDO pool have no standalone active device.
func TestPartialVGBackingPools(t *testing.T) {
	const extra = `,
		{"lv_name":"[cache]","lv_attr":"Cwi---C---","data_lv":"[cache_cdata]","metadata_lv":"[cache_cmeta]"},
		{"lv_name":"[cache_cdata]","lv_attr":"Cwi-ao----","lv_parent":"[cache]"},
		{"lv_name":"[cache_cmeta]","lv_attr":"ewi-ao----","lv_parent":"[cache]"},
		{"lv_name":"[intact_tdata_corig]","lv_attr":"owi-aoC---"},
		{"lv_name":"[vpool]","lv_attr":"dwi-------","data_lv":"[vpool_vdata]"},
		{"lv_name":"[vpool_vdata]","lv_attr":"Dwi-ao----"}`
	for _, tc := range []struct {
		name                 string
		change               func([]internal.LVData)
		cacheReady, vdoReady bool
	}{
		{"healthy", nil, true, true},
		{"cache needs_check", func(r []internal.LVData) { r[1].LVAttr = "Cwi-coC---" }, false, true},
		{"cache consumer inactive", func(r []internal.LVData) { r[1].LVAttr = "Cwi---C---" }, false, true},
		{"cache origin unknown", func(r []internal.LVData) { r[1].Origin = "" }, false, true},
		{"cache pool unknown", func(r []internal.LVData) { r[1].PoolName = "" }, false, true},
		{"cache failure", func(r []internal.LVData) { r[6].LVAttr = "Cwi---C-F-" }, false, true},
		{"cache state unknown", func(r []internal.LVData) { r[6].LVAttr = "Cwi-XXC---" }, false, true},
		{"cache data inactive", func(r []internal.LVData) { r[7].LVAttr = "Cwi-------" }, false, true},
		{"cache metadata partial", func(r []internal.LVData) { r[8].LVAttr = "ewi-ao--p-" }, false, true},
		{"cache metadata missing", func(r []internal.LVData) { r[6].MetadataLv = "" }, false, true},
		{"cache origin missing", func(r []internal.LVData) { r[9].LVName = "other" }, false, true},
		{"VDO consumer inactive", func(r []internal.LVData) { r[4].LVAttr = "vwi---v---" }, true, false},
		{"VDO pool unknown", func(r []internal.LVData) { r[4].PoolName = "" }, true, false},
		{"VDO pool partial", func(r []internal.LVData) { r[10].LVAttr = "dwi-----p-" }, true, false},
		{"VDO pool suspended", func(r []internal.LVData) { r[10].LVAttr = "dwi-s-----" }, true, false},
		{"VDO data missing", func(r []internal.LVData) { r[10].DataLV = "" }, true, false},
		{"VDO data partial", func(r []internal.LVData) { r[11].LVAttr = "Dwi-ao--p-" }, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, rows := partialVGFixture(t, extra)
			rows[1].LVAttr, rows[1].PoolName, rows[1].Origin = "Cwi-aoC---", "[cache]", "[intact_tdata_corig]"
			rows[4].LVAttr, rows[4].PoolName = "vwi-aov---", "[vpool]"
			if tc.change != nil {
				tc.change(rows)
			}
			d.sdsCache.StoreLVs(rows, bytes.Buffer{})
			candidates, err := d.GetLVMVolumeGroupCandidates(context.Background(), nil)
			require.NoError(t, err)
			require.Len(t, candidates, 1)
			ready := make(map[string]bool)
			for _, pool := range candidates[0].StatusThinPools {
				ready[pool.LV.LVName] = pool.Ready
			}
			assert.Equal(t, map[string]bool{"intact": tc.cacheReady, "affected": tc.vdoReady}, ready)
		})
	}
}
