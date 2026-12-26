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

func TestLLVDeletionHeldFollowsTheSource(t *testing.T) {
	current := []LLVDeletionHeld{{Name: "llv", LVG: "vg-a", Node: "node-1", Reason: "Unconfirmed", Since: 100}}

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, RegisterLLVDeletionHeld(reg, func() []LLVDeletionHeld { return current }))

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP sds_node_configurator_lvm_logical_volume_deletion_held_since_timestamp_seconds Unix time the deletion of an LVMLogicalVolume was requested at, while the resource is still there. No series for a volume being erased and for the volumes of a node that is not in the cluster.
# TYPE sds_node_configurator_lvm_logical_volume_deletion_held_since_timestamp_seconds gauge
sds_node_configurator_lvm_logical_volume_deletion_held_since_timestamp_seconds{lvm_logical_volume="llv",lvm_volume_group="vg-a",node="node-1",reason="Unconfirmed"} 100
`)))

	current = nil
	count, err := testutil.GatherAndCount(reg)
	require.NoError(t, err)
	require.Zero(t, count)
}
