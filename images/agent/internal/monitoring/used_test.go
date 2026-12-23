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

package monitoring

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

const usedTestSize = 1 << 30

func usedTestLV(attr, dataPercent string) internal.LVData {
	return internal.LVData{LVName: "lv", VGName: "vg-a", LVAttr: attr, LVSize: *resource.NewQuantity(usedTestSize, resource.BinarySI), DataPercent: dataPercent}
}

func TestUpdateLVMMetrics_UsedSeries(t *testing.T) {
	percent := func(v float64) *float64 { return &v }

	tests := []struct {
		name     string
		lv       internal.LVData
		pool     bool
		want     *float64
		wantErrs int
	}{
		{name: "active thick volume", lv: usedTestLV("-wi-ao----", ""), want: percent(100)},
		{name: "inactive thick volume", lv: usedTestLV("-wi-------", ""), want: percent(100)},
		{name: "active thin volume", lv: usedTestLV("Vwi-aotz--", "25.00"), want: percent(25)},
		{name: "active empty thin volume", lv: usedTestLV("Vwi-a-tz--", "0.00"), want: percent(0)},
		{name: "inactive thin volume", lv: usedTestLV("Vwi---tz--", "")},
		{name: "thin volume with a figure that does not parse", lv: usedTestLV("Vwi-aotz--", "n/a"), wantErrs: 1},
		{name: "active thin pool", pool: true, lv: usedTestLV("twi-aotz--", "25.00"), want: percent(25)},
		{name: "active empty thin pool", pool: true, lv: usedTestLV("twi-aotz--", "0.00"), want: percent(0)},
		{name: "inactive thin pool", pool: true, lv: usedTestLV("twi---tz--", "")},
		{name: "thin pool with a figure that does not parse", pool: true, lv: usedTestLV("twi-aotz--", "n/a"), wantErrs: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			size, usedBytes, usedPercent := lvmLogicalVolumeSizeBytes, lvmLogicalVolumeUsedBytes, lvmLogicalVolumeUsedPercent
			measured := usedTestLV("Vwi-aotz--", "50.00")
			if tt.pool {
				size, usedBytes, usedPercent = lvmThinPoolSizeBytes, lvmThinPoolUsedBytes, lvmThinPoolUsedPercent
				measured = usedTestLV("twi-aotz--", "50.00")
			}
			for _, vec := range []*prometheus.GaugeVec{size, usedBytes, usedPercent} {
				vec.Reset()
			}
			m := GetMetrics(testNode)
			managed := map[string]struct{}{"vg-a": {}}

			check := func(lv internal.LVData, want *float64, wantErrs int) {
				t.Helper()
				assert.Len(t, m.UpdateLVMMetrics(nil, []internal.LVData{lv}, managed), wantErrs)
				assert.Equal(t, float64(usedTestSize), testutil.ToFloat64(size))
				if want == nil {
					assert.Zero(t, testutil.CollectAndCount(usedBytes))
					assert.Zero(t, testutil.CollectAndCount(usedPercent))
					return
				}
				assert.Equal(t, *want, testutil.ToFloat64(usedPercent))
				assert.Equal(t, usedTestSize**want/100, testutil.ToFloat64(usedBytes))
			}

			check(tt.lv, tt.want, tt.wantErrs)
			// The same volume measured before and after: no value outlives its measurement.
			check(measured, percent(50), 0)
			check(tt.lv, tt.want, tt.wantErrs)
			check(measured, percent(50), 0)
		})
	}
}
