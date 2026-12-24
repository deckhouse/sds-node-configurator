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
	"github.com/prometheus/client_golang/prometheus"
)

// ThinPoolOutsideSpecVolume is a volume of the module in a thin pool that
// spec.thinPools of its LVMVolumeGroup does not list.
type ThinPoolOutsideSpecVolume struct {
	LVG      string
	Node     string
	ThinPool string
	Resource string
	Volume   string
}

type thinPoolOutsideSpecCollector struct {
	desc *prometheus.Desc
	list func() []ThinPoolOutsideSpecVolume
}

func (c *thinPoolOutsideSpecCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
}

func (c *thinPoolOutsideSpecCollector) Collect(ch chan<- prometheus.Metric) {
	for _, v := range c.list() {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, 1, v.LVG, v.Node, v.ThinPool, v.Resource, v.Volume)
	}
}

func RegisterThinPoolOutsideSpecVolumes(reg prometheus.Registerer, list func() []ThinPoolOutsideSpecVolume) error {
	return reg.Register(&thinPoolOutsideSpecCollector{
		desc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "", "thin_pool_outside_spec_volume"),
			"1 for every LVMLogicalVolume and LVMLogicalVolumeSnapshot in a thin pool that is on the node but not in spec.thinPools of its LVMVolumeGroup. No series for the other volumes.",
			[]string{"lvm_volume_group", "node", "thin_pool", "resource", "volume"},
			nil,
		),
		list: list,
	})
}
