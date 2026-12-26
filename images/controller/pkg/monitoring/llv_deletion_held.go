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

// LLVDeletionHeld is an LVMLogicalVolume that is being deleted and still there.
type LLVDeletionHeld struct {
	Name   string
	LVG    string
	Node   string
	Reason string
	// Since is when the deletion was requested, in Unix seconds.
	Since float64
}

type llvDeletionHeldCollector struct {
	desc *prometheus.Desc
	list func() []LLVDeletionHeld
}

func (c *llvDeletionHeldCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
}

func (c *llvDeletionHeldCollector) Collect(ch chan<- prometheus.Metric) {
	for _, v := range c.list() {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, v.Since, v.Name, v.LVG, v.Node, v.Reason)
	}
}

func RegisterLLVDeletionHeld(reg prometheus.Registerer, list func() []LLVDeletionHeld) error {
	return reg.Register(&llvDeletionHeldCollector{
		desc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "", "lvm_logical_volume_deletion_held_since_timestamp_seconds"),
			"Unix time the deletion of an LVMLogicalVolume was requested at, while the resource is still there. No series for a volume being erased and for the volumes of a node that is not in the cluster.",
			[]string{"lvm_logical_volume", "lvm_volume_group", "node", "reason"},
			nil,
		),
		list: list,
	})
}
