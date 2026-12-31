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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// lvmInfoVersions returns the version label of every series of lvm_info on node
// with its value.
func lvmInfoVersions(t *testing.T, node string) map[string]float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_lvm_info" {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == node {
				out[labels["version"]] = sample.GetGauge().GetValue()
			}
		}
	}
	return out
}

// A node has one series of lvm_info, of the version published last; the series
// of other nodes stay.
func TestSetLVMVersionReplacesTheVersionOfItsNode(t *testing.T) {
	node, other := GetMetrics(t.Name()+"-node"), GetMetrics(t.Name()+"-other")
	other.SetLVMVersion("2.03.16(2)")
	node.SetLVMVersion("2.03.16(2)")
	node.SetLVMVersion("2.03.42(2)")
	assert.Equal(t, map[string]float64{"2.03.42(2)": 1}, lvmInfoVersions(t, node.node))
	assert.Equal(t, map[string]float64{"2.03.16(2)": 1}, lvmInfoVersions(t, other.node))
}
