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
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

func TestMetadataExtensionSeriesRemovedWithPool(t *testing.T) {
	m := GetMetrics(t.Name())
	for _, result := range []string{"success", "failure", "unknown"} {
		m.ThinPoolMetadataExtension("vg", "pool", result)
	}
	m.ThinPoolMetadataExtension("vg", "other", "unknown")
	m.DeleteThinPoolMetadataBudget("vg", "pool")
	require.True(t, thinPoolMetadataExtensions.DeleteLabelValues(t.Name(), "vg", "other", "unknown"))
	for _, result := range []string{"success", "failure", "unknown"} {
		require.False(t, thinPoolMetadataExtensions.DeleteLabelValues(t.Name(), "vg", "pool", result), result)
	}
}

// deficitSeries gathers the deficit series of the pool vg/pool of node, by
// reason.
func deficitSeries(t *testing.T, node string) map[string]float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	reasons := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_thin_pool_metadata_deficit_bytes" {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == node && labels["volume_group"] == "vg" && labels["thin_pool"] == "pool" {
				reasons[labels["reason"]] = sample.GetGauge().GetValue()
			}
		}
	}
	return reasons
}

// The deficit of a pool is published by its cause, one of three: vg_free,
// lvm_limit and below_threshold; the series of the other two are 0. A changed
// cause zeroes the series of the previous one, and the removal of a pool
// removes all three, below_threshold included.
func TestThinPoolMetadataMetricsKeepRawBytesAndReasons(t *testing.T) {
	node := t.Name()
	m := GetMetrics(node)
	for _, tc := range []struct {
		name, reason      string
		required, current int64
	}{
		{"no_space", "vg_free", 1 << 30, 128 << 20},
		{"lvm_limit", "lvm_limit", 24 << 30, 16192 << 20},
		{"below_threshold", "below_threshold", 1 << 30, 128 << 20},
		{"can_extend", "", 1 << 30, 128 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m.ResetThinPoolMetadataBudgets()
			m.SetThinPoolMetadataBudget("vg", "pool", big.NewInt(tc.required), tc.reason, tc.current)
			m.ThinPoolMetadataExtension("vg", "pool", "success")
			families, err := metrics.Registry.Gather()
			require.NoError(t, err)
			required := false
			counter := false
			for _, family := range families {
				for _, sample := range family.Metric {
					labels := map[string]string{}
					for _, label := range sample.Label {
						labels[label.GetName()] = label.GetValue()
					}
					if labels["node"] != node {
						continue
					}
					switch family.GetName() {
					case "sds_node_configurator_thin_pool_metadata_required_bytes":
						require.Equal(t, float64(tc.required), sample.GetGauge().GetValue())
						required = true
					case "sds_node_configurator_thin_pool_metadata_extensions_total":
						require.Equal(t, "success", labels["result"])
						counter = true
					}
				}
			}
			require.True(t, required)
			require.True(t, counter)
			reasons := deficitSeries(t, node)
			require.Len(t, reasons, 3)
			for reason, value := range reasons {
				want := float64(0)
				if reason == tc.reason {
					want = float64(tc.required - tc.current)
				}
				require.Equal(t, want, value, reason)
			}
		})
	}

	// A changed cause leaves the previous one at 0.
	m.ResetThinPoolMetadataBudgets()
	m.SetThinPoolMetadataBudget("vg", "pool", big.NewInt(1<<30), "below_threshold", 128<<20)
	m.SetThinPoolMetadataBudget("vg", "pool", big.NewInt(1<<30), "vg_free", 128<<20)
	require.Equal(t, map[string]float64{"vg_free": 1<<30 - 128<<20, "lvm_limit": 0, "below_threshold": 0}, deficitSeries(t, node))
	m.SetThinPoolMetadataBudget("vg", "pool", big.NewInt(1<<30), "below_threshold", 128<<20)
	require.Equal(t, map[string]float64{"vg_free": 0, "lvm_limit": 0, "below_threshold": 1<<30 - 128<<20}, deficitSeries(t, node))

	// The removal of the pool removes every cause; DeleteThinPoolMetadataBudget
	// is what the extender calls for a pool gone, not the reset of the node.
	m.DeleteThinPoolMetadataBudget("vg", "pool")
	require.Empty(t, deficitSeries(t, node), "the deficit series of a removed pool")
	m.SetThinPoolMetadataBudget("vg", "pool", big.NewInt(1<<30), "below_threshold", 128<<20)
	m.DeleteThinPoolMetadataRequirement("vg", "pool")
	require.Empty(t, deficitSeries(t, node), "the deficit series of a pool whose budget is gone")

	m.ResetThinPoolMetadataBudgets()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_thin_pool_metadata_required_bytes" {
			continue
		}
		for _, sample := range family.Metric {
			for _, label := range sample.Label {
				require.False(t, label.GetName() == "node" && label.GetValue() == t.Name(), "removed pools must disappear")
			}
		}
	}
}
