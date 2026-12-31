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

package lvg

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// Two VGs of a node may have thin pools of the same name (every VG of a
// LocalStorageClass with fileDevices has the pool "data"); the volumes of one
// are not allocated in the other.
func TestStatusThinPoolsCountTheVolumesOfTheirOwnVG(t *testing.T) {
	vgs := []internal.VGData{{VGName: "vg-a", VGUUID: "uuid-a"}, {VGName: "vg-b", VGUUID: "uuid-b"}}
	lvs := []internal.LVData{
		{LVName: "data", VGName: "vg-a", VGUuid: "uuid-a", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("10Gi")},
		{LVName: "data", VGName: "vg-b", VGUuid: "uuid-b", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("10Gi")},
		{LVName: "pvc-1", VGName: "vg-a", VGUuid: "uuid-a", LVAttr: "Vwi-a-tz--", PoolName: "data", LVSize: resource.MustParse("6Gi")},
		{LVName: "pvc-2", VGName: "vg-a", VGUuid: "uuid-a", LVAttr: "Vwi-a-tz--", PoolName: "data", LVSize: resource.MustParse("1Gi")},
	}
	thinPools := sortThinPoolsByVG(getThinPools(lvs), vgs)
	byPool := sortLVByThinPool(lvs)

	want := map[string]string{"vg-a": "7Gi", "vg-b": "0"}
	for _, vg := range vgs {
		tps := poolInputs(thinPools, byPool, vg, nil)
		rows, err := thinPoolStatuses(v1alpha1.LVMVolumeGroup{}, tps)
		if err != nil {
			t.Fatal(err)
		}
		if len(tps) != 1 {
			t.Fatalf("%s: %d thin pools, want 1", vg.VGName, len(tps))
		}
		if got := rows[0].AllocatedSize; got.Cmp(resource.MustParse(want[vg.VGName])) != 0 {
			t.Errorf("%s: the pool data has %s allocated, want %s", vg.VGName, got.String(), want[vg.VGName])
		}
	}
}
