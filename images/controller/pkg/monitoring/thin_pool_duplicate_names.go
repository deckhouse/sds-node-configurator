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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

const (
	KindLVMVolumeGroup    = "LVMVolumeGroup"
	KindLVMVolumeGroupSet = "LVMVolumeGroupSet"
)

var thinPoolDuplicateNamesDesc = prometheus.NewDesc(
	namespace+"_thin_pool_duplicate_names",
	"1 for an LVMVolumeGroup, or the template of an LVMVolumeGroupSet, that repeats a thin pool name.",
	[]string{"kind", "name"}, nil,
)

// ThinPoolDuplicateNames reports, on every scrape, the objects whose thin pool
// list repeats a name. It keeps no state: a series disappears as soon as the
// repeat is removed or the object is deleted.
type ThinPoolDuplicateNames struct {
	Reader  client.Reader
	Timeout time.Duration
}

func NewThinPoolDuplicateNames(reader client.Reader) *ThinPoolDuplicateNames {
	return &ThinPoolDuplicateNames{Reader: reader, Timeout: 10 * time.Second}
}

func (c *ThinPoolDuplicateNames) Describe(ch chan<- *prometheus.Desc) {
	ch <- thinPoolDuplicateNamesDesc
}

// Collect skips a kind it cannot list rather than failing the whole scrape.
func (c *ThinPoolDuplicateNames) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
	defer cancel()
	var groups v1alpha1.LVMVolumeGroupList
	if err := c.Reader.List(ctx, &groups); err == nil {
		for _, group := range groups.Items {
			if repeatsThinPoolName(group.Spec.ThinPools) {
				ch <- prometheus.MustNewConstMetric(thinPoolDuplicateNamesDesc, prometheus.GaugeValue, 1, KindLVMVolumeGroup, group.Name)
			}
		}
	}
	var sets v1alpha1.LVMVolumeGroupSetList
	if err := c.Reader.List(ctx, &sets); err == nil {
		for _, set := range sets.Items {
			if repeatsThinPoolName(set.Spec.LVGTemplate.ThinPools) {
				ch <- prometheus.MustNewConstMetric(thinPoolDuplicateNamesDesc, prometheus.GaugeValue, 1, KindLVMVolumeGroupSet, set.Name)
			}
		}
	}
}

func repeatsThinPoolName(pools []v1alpha1.LVMVolumeGroupThinPoolSpec) bool {
	seen := make(map[string]bool, len(pools))
	for _, pool := range pools {
		if seen[pool.Name] {
			return true
		}
		seen[pool.Name] = true
	}
	return false
}
