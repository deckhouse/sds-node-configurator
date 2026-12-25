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

func TestForeignLoopCounterIsPublishedBeforeTheFirstEvent(t *testing.T) {
	const node = "node-without-foreign-loops"
	GetMetrics(node)

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "sds_node_configurator_foreign_loop_udev_events_skipped_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "node" && l.GetValue() == node {
					assert.Zero(t, m.GetCounter().GetValue())
					return
				}
			}
		}
	}
	t.Fatal("the counter has no series for the node")
}
