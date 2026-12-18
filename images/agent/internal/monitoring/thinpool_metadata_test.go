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

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func thinPoolLV(dataPercent, metadataPercent string) internal.LVData {
	return internal.LVData{
		LVName:          "tp",
		VGName:          "vg-a",
		LVAttr:          "twi-aotz--",
		LVSize:          resource.MustParse("10Gi"),
		DataPercent:     dataPercent,
		MetadataPercent: metadataPercent,
	}
}

func metadataSeries() int {
	return testutil.CollectAndCount(lvmThinPoolMetadataUsedPercent)
}

func TestUpdateLVMMetrics_PublishesThinPoolMetadataPercent(t *testing.T) {
	lvmThinPoolMetadataUsedPercent.Reset()
	m := GetMetrics(testNode)

	errs := m.UpdateLVMMetrics(nil, []internal.LVData{thinPoolLV("12.5", "87.25")}, map[string]struct{}{"vg-a": {}})

	assert.Empty(t, errs)
	assert.Equal(t, 1, metadataSeries())
	assert.Equal(t, 87.25, testutil.ToFloat64(lvmThinPoolMetadataUsedPercent.WithLabelValues(testNode, "vg-a", "tp")))
}

func TestUpdateLVMMetrics_PublishesAZeroMetadataPercentThatLVMReported(t *testing.T) {
	lvmThinPoolMetadataUsedPercent.Reset()
	m := GetMetrics(testNode)

	m.UpdateLVMMetrics(nil, []internal.LVData{thinPoolLV("0.00", "0.00")}, map[string]struct{}{"vg-a": {}})

	assert.Equal(t, 1, metadataSeries(), "a reported 0 is a figure, unlike a missing one")
}

func TestUpdateLVMMetrics_NoMetadataFigureMeansNoSeries(t *testing.T) {
	lvmThinPoolMetadataUsedPercent.Reset()
	lvmThinPoolUsedPercent.Reset()
	m := GetMetrics(testNode)

	errs := m.UpdateLVMMetrics(nil, []internal.LVData{thinPoolLV("12.5", "")}, map[string]struct{}{"vg-a": {}})

	assert.Empty(t, errs)
	assert.Equal(t, 0, metadataSeries(), "an empty metadata_percent must not be published as 0")
	assert.Equal(t, 1, testutil.CollectAndCount(lvmThinPoolUsedPercent), "the data figures are still published")
}

func TestUpdateLVMMetrics_UnparsableMetadataFigureMeansNoSeries(t *testing.T) {
	lvmThinPoolMetadataUsedPercent.Reset()
	m := GetMetrics(testNode)

	errs := m.UpdateLVMMetrics(nil, []internal.LVData{thinPoolLV("12.5", "n/a")}, map[string]struct{}{"vg-a": {}})

	assert.Len(t, errs, 1)
	assert.Equal(t, 0, metadataSeries())
}

// A figure that was published and then stops being readable must not linger at
// its last value, which would be as wrong as a 0.
func TestUpdateLVMMetrics_DropsTheMetadataSeriesWhenTheFigureGoesMissing(t *testing.T) {
	lvmThinPoolMetadataUsedPercent.Reset()
	m := GetMetrics(testNode)
	managed := map[string]struct{}{"vg-a": {}}

	m.UpdateLVMMetrics(nil, []internal.LVData{thinPoolLV("12.5", "90")}, managed)
	assert.Equal(t, 1, metadataSeries())

	m.UpdateLVMMetrics(nil, []internal.LVData{thinPoolLV("12.5", "")}, managed)
	assert.Equal(t, 0, metadataSeries())

	m.UpdateLVMMetrics(nil, []internal.LVData{thinPoolLV("12.5", "91")}, managed)
	assert.Equal(t, 1, metadataSeries())
	assert.Equal(t, 91.0, testutil.ToFloat64(lvmThinPoolMetadataUsedPercent.WithLabelValues(testNode, "vg-a", "tp")))
}
