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

package bd

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// foreignLoopPartitionDevices is a node with one real disk and a guest's disk
// attached as a loop device that carries a partition table — the way the
// whole-node lsblk listing used to report it.
func foreignLoopPartitionDevices() []internal.Device {
	return []internal.Device{
		{Name: "/dev/sdb", KName: "/dev/sdb", Type: "disk", Serial: "SDB", Size: resource.MustParse("50Gi")},
		{Name: "/dev/loop100", KName: "/dev/loop100", Type: "loop", Size: resource.MustParse("20Gi"), PartTableType: "gpt"},
		{Name: "/dev/loop100p1", KName: "/dev/loop100p1", PkName: "/dev/loop100", Type: "part", Size: resource.MustParse("10Gi")},
	}
}

func candidateNames(t *testing.T, d *Discoverer, devices []internal.Device) []string {
	t.Helper()
	filtered, err := d.filterDevices(devices)
	require.NoError(t, err)
	names := make([]string, 0, len(filtered))
	for i := range filtered {
		names = append(names, filtered[i].Name)
	}
	return names
}

// The type check drops the loop but not its partition: "part" is a valid type,
// and nothing in filterDevices looks further up the chain. A partition on a
// guest's disk becomes a BlockDevice candidate unless the device list never
// carries it — which is what utils.DropForeignLoopDevices, applied by both
// GetBlockDevices and DeviceMap.Snapshot, is for.
func TestFilterDevices_ForeignLoopPartitionIsNotACandidate(t *testing.T) {
	d := setupDiscoverer()

	assert.Contains(t, candidateNames(t, d, foreignLoopPartitionDevices()), "/dev/loop100p1",
		"the hazard this guards against: filterDevices alone lets the partition through")

	listed := utils.DropForeignLoopDevices(foreignLoopPartitionDevices(), nil)
	assert.Equal(t, []string{"/dev/sdb"}, candidateNames(t, d, listed))
}

// What lsblk -e leaves behind if a descendant gets through anyway: the loop is
// gone from the list and its partition names an absent parent. The filter still
// drops it, so the discoverer neither offers it nor reports it as an orphan on
// every pass.
func TestFilterDevices_DescendantOfAnExcludedLoopIsNotAnOrphan(t *testing.T) {
	devices := foreignLoopPartitionDevices()
	withoutLoop := []internal.Device{devices[0], devices[2]}

	listed := utils.DropForeignLoopDevices(withoutLoop, nil)

	kNames := make(map[string]struct{}, len(listed))
	for i := range listed {
		kNames[listed[i].KName] = struct{}{}
	}
	assert.Empty(t, orphanedParents(listed, kNames))
	assert.Equal(t, []string{"/dev/sdb"}, candidateNames(t, setupDiscoverer(), listed))
}

// The agent's own file device keeps working the way it did: listed, and with
// its partition table left to the discoverer's own rules.
func TestFilterDevices_OwnedLoopPartitionIsUnchanged(t *testing.T) {
	d := setupDiscoverer()
	devices := foreignLoopPartitionDevices()

	listed := utils.DropForeignLoopDevices(devices, []string{"/dev/loop100"})

	assert.Len(t, listed, len(devices))
	assert.Equal(t, candidateNames(t, d, devices), candidateNames(t, d, listed))
}
