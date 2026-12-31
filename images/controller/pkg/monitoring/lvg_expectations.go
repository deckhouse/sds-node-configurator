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
	"context"
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpoolstatus"
)

// The series below are the controller's account of what the agents are expected
// to report. The agent of a node publishes its own figures, but when it stops
// answering, every series it published goes with it, and so does every alert
// built on them. These series come from the LVMVolumeGroup objects instead,
// whose status outlives the agent, so the rules can tell that an agent is
// missing where it is needed and whether its pools were at risk when it was
// last heard from.
var (
	lvgNodeMissingDesc = prometheus.NewDesc(
		namespace+"_lvg_node_missing",
		"1 while the LVMVolumeGroup carries the node-missing-since annotation, 0 otherwise; read identically by every controller replica.",
		[]string{"node", "lvm_volume_group"}, nil,
	)
	lvgExpectedDesc = prometheus.NewDesc(
		namespace+"_lvg_expected",
		"1 for every LVMVolumeGroup on a node: the agent of that node is expected to be up and to report on it.",
		[]string{"node", "lvm_volume_group"}, nil,
	)
	lvgThinPoolMetadataUsedRatioDesc = prometheus.NewDesc(
		namespace+"_lvg_thin_pool_metadata_used_ratio",
		"The last thin pool metadata occupancy the agent published in the LVMVolumeGroup status (metadataUsedSize / metadataSize), from 0 to 1. Absent while either figure is absent.",
		[]string{"node", "lvm_volume_group", "thin_pool"}, nil,
	)
	lvgThinPoolMetadataCriticalDesc = prometheus.NewDesc(
		namespace+"_lvg_thin_pool_metadata_critical",
		"1 when the agent published CriticalNotExtendable as the metadata verdict of the thin pool in the LVMVolumeGroup status (metadataVerdict), 0 when it published Normal. Absent while the status says Unknown or nothing: the figures of the status are not judged again.",
		[]string{"node", "lvm_volume_group", "thin_pool"}, nil,
	)
)

// LVGExpectations reports, on every scrape, the series above from the
// LVMVolumeGroups it lists. The series of a deleted group, or of a pool gone
// from its status, disappear with it.
//
// It keeps nothing between scrapes: a scrape that cannot list the groups
// reports nothing. The critical series of a pool is the metadata verdict the
// agent published in its row (thinpoolstatus.Verdict). The agent keeps a
// CriticalNotExtendable it published while no measurement judges the pool
// again — a pool it cannot measure, and one it measured from 80% occupied on
// a listing of the group that predates a command — and publishes Unknown for
// anything else it cannot judge; a pool whose row says Unknown or nothing has
// no critical series: the figures the status keeps are not judged again. The
// row keeps the occupancy rounded up to its cell, and the status of the group
// keeps the extent (status.extentSize), but none of them keeps the spare
// (pmspare) or the largest metadata of the pools of the group the verdict is
// judged on. A restart of the controller changes nothing: the next scrape
// reads the same status.
type LVGExpectations struct {
	Reader  client.Reader
	Timeout time.Duration
}

func NewLVGExpectations(reader client.Reader) *LVGExpectations {
	return &LVGExpectations{Reader: reader, Timeout: 10 * time.Second}
}

func (c *LVGExpectations) Describe(ch chan<- *prometheus.Desc) {
	ch <- lvgNodeMissingDesc
	ch <- lvgExpectedDesc
	ch <- lvgThinPoolMetadataUsedRatioDesc
	ch <- lvgThinPoolMetadataCriticalDesc
}

// Collect reports nothing when the groups cannot be listed. The rules read
// these series over a window, so a scrape without them does not raise an alert
// by itself.
func (c *LVGExpectations) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
	defer cancel()
	var groups v1alpha1.LVMVolumeGroupList
	if err := c.Reader.List(ctx, &groups); err != nil {
		return
	}
	for _, group := range groups.Items {
		nodes := lvgNodes(&group)
		missing := float64(0)
		if _, annotated := group.Annotations[v1alpha1.NodeMissingSinceAnnotation]; annotated {
			missing = 1
		}
		for _, node := range nodes {
			ch <- prometheus.MustNewConstMetric(lvgExpectedDesc, prometheus.GaugeValue, 1, node, group.Name)
			ch <- prometheus.MustNewConstMetric(lvgNodeMissingDesc, prometheus.GaugeValue, missing, node, group.Name)
		}
		for _, pool := range group.Status.ThinPools {
			critical, known := metadataCritical(pool)
			for _, node := range nodes {
				if ratio, ok := metadataUsedRatio(pool); ok {
					ch <- prometheus.MustNewConstMetric(lvgThinPoolMetadataUsedRatioDesc, prometheus.GaugeValue, ratio, node, group.Name, pool.Name)
				}
				if known {
					ch <- prometheus.MustNewConstMetric(lvgThinPoolMetadataCriticalDesc, prometheus.GaugeValue, critical, node, group.Name, pool.Name)
				}
			}
		}
	}
}

// metadataCritical gives the value of the critical series of a pool: from the
// verdict the agent published in its row. It reports false when there is none.
func metadataCritical(pool v1alpha1.LVMVolumeGroupThinPoolStatus) (float64, bool) {
	switch thinpoolstatus.Verdict(pool) {
	case thinpool.MetadataVerdictCriticalNotExtendable:
		return 1, true
	case thinpool.MetadataVerdictNormal:
		return 0, true
	default:
		return 0, false
	}
}

// lvgNodes names the nodes whose agent serves the group: the node of a local
// group from its spec, and every node its status lists, so that a group whose
// spec names no node is still accounted for once its agent has reported.
func lvgNodes(group *v1alpha1.LVMVolumeGroup) []string {
	seen := map[string]bool{}
	if group.Spec.Local.NodeName != "" {
		seen[group.Spec.Local.NodeName] = true
	}
	for _, node := range group.Status.Nodes {
		if node.Name != "" {
			seen[node.Name] = true
		}
	}
	out := make([]string, 0, len(seen))
	for node := range seen {
		out = append(out, node)
	}
	sort.Strings(out)
	return out
}

func metadataUsedRatio(pool v1alpha1.LVMVolumeGroupThinPoolStatus) (float64, bool) {
	if pool.MetadataSize == nil || pool.MetadataUsedSize == nil || pool.MetadataSize.Sign() <= 0 {
		return 0, false
	}
	return pool.MetadataUsedSize.AsApproximateFloat64() / pool.MetadataSize.AsApproximateFloat64(), true
}
