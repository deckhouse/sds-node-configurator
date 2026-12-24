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
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestThinPoolOutsideSpecVolumesFollowTheSource(t *testing.T) {
	current := []ThinPoolOutsideSpecVolume{{LVG: "vg-a", Node: "node-1", ThinPool: "tp", Resource: "lvmlogicalvolume", Volume: "llv"}}

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, RegisterThinPoolOutsideSpecVolumes(reg, func() []ThinPoolOutsideSpecVolume { return current }))

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP sds_node_configurator_thin_pool_outside_spec_volume 1 for every LVMLogicalVolume and LVMLogicalVolumeSnapshot in a thin pool that is on the node but not in spec.thinPools of its LVMVolumeGroup. No series for the other volumes.
# TYPE sds_node_configurator_thin_pool_outside_spec_volume gauge
sds_node_configurator_thin_pool_outside_spec_volume{lvm_volume_group="vg-a",node="node-1",resource="lvmlogicalvolume",thin_pool="tp",volume="llv"} 1
`)))

	current = nil
	count, err := testutil.GatherAndCount(reg)
	require.NoError(t, err)
	require.Zero(t, count)
}
