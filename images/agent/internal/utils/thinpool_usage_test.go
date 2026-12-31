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

package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// Shaped like `lvs --reportformat json --units B --nosuffix` of LVM 2.03.
func TestParseThinPoolUsage(t *testing.T) {
	out := []byte(`{"report":[{"lv":[{"lv_size":"4286578688","data_percent":"71.25","lv_metadata_size":"209715200","metadata_percent":"3.10","chunk_size":"65536","lv_when_full":"queue","vg_free":"0","vg_extent_size":"4194304"}]}]}`)
	u, err := parseThinPoolUsage(out)
	require.NoError(t, err)
	assert.Equal(t, internal.ThinPoolUsage{
		DataBytes: 4286578688, MetadataBytes: 209715200, DataPercent: 71.25, MetadataPercent: 3.10,
		ChunkBytes: 65536, WhenFull: "queue", ExtentBytes: 4194304,
	}, u)

	_, err = parseThinPoolUsage([]byte(`{"report":[{"lv":[]}]}`))
	assert.Error(t, err)
}

func TestOnDemandSnapshotCharge(t *testing.T) {
	out := []byte(`{"report":[{"lv":[
		{"vg_name":"vg","lv_name":"tp","lv_attr":"twi-aotz--","lv_size":"4294967296","chunk_size":"65536","data_percent":"25.00","metadata_percent":"0.00"},
		{"vg_name":"vg","lv_name":"[tp_tmeta]","lv_size":"16777216"},
		{"vg_name":"vg","lv_name":"source","lv_size":"5368709120","pool_lv":"tp","lv_attr":"Vwi-a-tz--","data_percent":"0.00"},
		{"vg_name":"vg","lv_name":"snapshot","lv_uuid":"snap-uuid","lv_size":"5368709120","pool_lv":"tp","lv_attr":"Vri-a-tz-k","data_percent":"0.00"}
	]}]}`)
	allocated, _, err := parsePoolVolumes(out, "tp")
	require.NoError(t, err)
	require.GreaterOrEqual(t, allocated, int64(5<<30))
	require.Less(t, allocated, int64(6<<30))
}

func TestParsePoolVolumes(t *testing.T) {
	out := []byte(`{"report":[{"lv":[
		{"lv_name":"tp","lv_size":"4286578688","pool_lv":""},
		{"lv_name":"[tp_tdata]","lv_size":"4286578688","pool_lv":""},
		{"lv_name":"[tp_tmeta]","lv_size":"209715200","pool_lv":""},
		{"lv_name":"[lvol0_pmspare]","lv_size":"205520896","pool_lv":""},
		{"lv_name":"pvc-1","lv_size":"10737418240","pool_lv":"tp"},
		{"lv_name":"snap-1","lv_size":"10737418240","pool_lv":"tp"},
		{"lv_name":"other","lv_size":"1073741824","pool_lv":"tp2"}
	]}]}`)
	allocated, spare, err := parsePoolVolumes(out, "tp")
	require.NoError(t, err)
	assert.Equal(t, int64(2*10737418240), allocated)
	assert.Equal(t, int64(205520896), spare)
}
