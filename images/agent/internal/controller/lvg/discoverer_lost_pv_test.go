/*
Copyright 2025 Flant JSC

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
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
)

// The thin pool went away with a Physical Volume, and the group was cleaned by
// vgreduce --removemissing. The status has to follow the node: the reconciler takes
// a new device and creates the pool only when the lost one is not in the status.
func TestStatusFollowsAVGThatLostAPVWithItsThinPool(t *testing.T) {
	const lostPV = "pv-uuid-lost"
	lost := internal.PVData{PVName: bdRacePVName, VGName: bdRaceVGName, VGUuid: bdRaceVGUUID, PVUuid: lostPV}

	for name, tc := range map[string]struct {
		pvs      []internal.PVData
		released bool
	}{
		"the PV was removed from the group": {released: true},
		"the PV is only missing":            {pvs: []internal.PVData{lost}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			lvg := bdRaceLVG()
			lvg.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100%", AllocationLimit: "150%"}}
			lvg.Status.VGSize = resource.MustParse("30Gi")
			lvg.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", ActualSize: resource.MustParse("30Gi"), Ready: true}}
			lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: bdRaceNode, Devices: []v1alpha1.LVMVolumeGroupDevice{
				{BlockDevice: bdRaceBDName, PVUuid: "pv-uuid-sdc", Path: bdRacePVName},
				{BlockDevice: "dev-lost", PVUuid: lostPV, Path: "/dev/sdd"},
			}}}
			cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.BlockDevice{})
			status := lvg.Status
			require.NoError(t, cl.Create(ctx, lvg))
			lvg.Status = status
			require.NoError(t, cl.Status().Update(ctx, lvg))
			require.NoError(t, cl.Create(ctx, bdRaceBlockDevice(true)))

			sdsCache := bdRaceCache(t)
			pvs, _ := sdsCache.GetPVs()
			sdsCache.StorePVs(append(pvs, tc.pvs...), bytes.Buffer{})
			bdRaceDiscoverer(t, cl, UncachedReader{Reader: cl}, sdsCache).LVMVolumeGroupDiscoverReconcile(ctx)

			got := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(lvg), got))
			require.Len(t, got.Status.Nodes, 1)
			if !tc.released {
				assert.Len(t, got.Status.Nodes[0].Devices, 2)
				ready := conditions.Get(got.Status.Conditions, internal.TypeVGReady)
				require.NotNil(t, ready)
				assert.Contains(t, ready.Message, "Unable to find ThinPool pool")
				return
			}
			require.Len(t, got.Status.Nodes[0].Devices, 1)
			assert.Equal(t, bdRaceBDName, got.Status.Nodes[0].Devices[0].BlockDevice)
			assert.Equal(t, "10Gi", got.Status.VGSize.String())
			assert.Empty(t, got.Status.ThinPools, "a smaller pool created later is not compared with the lost one")
		})
	}
}

func TestPVsGoneFromVG(t *testing.T) {
	lvg := v1alpha1.LVMVolumeGroup{Status: v1alpha1.LVMVolumeGroupStatus{
		VGUuid: "vg",
		Nodes:  []v1alpha1.LVMVolumeGroupNode{{Devices: []v1alpha1.LVMVolumeGroupDevice{{BlockDevice: "a", PVUuid: "1"}, {BlockDevice: "b", PVUuid: "2"}, {BlockDevice: "c"}}}},
	}}
	healthy := internal.LVMVolumeGroupCandidate{VGUUID: "vg", Health: internal.LVMVGHealthOperational}
	left := []internal.PVData{{PVUuid: "1", VGUuid: "vg"}, {PVUuid: "2", VGUuid: "other"}}

	assert.Equal(t, []string{"b"}, pvsGoneFromVG(lvg, healthy, left))
	assert.Empty(t, pvsGoneFromVG(lvg, healthy, nil), "a listing without the group")
	assert.Empty(t, pvsGoneFromVG(lvg, internal.LVMVolumeGroupCandidate{VGUUID: "vg", Health: internal.LVMVGHealthNonOperational}, left))
	assert.Empty(t, pvsGoneFromVG(lvg, internal.LVMVolumeGroupCandidate{VGUUID: "new", Health: internal.LVMVGHealthOperational}, left), "another group under the name")
}

func TestBlockDeviceOfPV(t *testing.T) {
	pv := internal.PVData{PVName: "/dev/sdd", PVUuid: "new"}
	bd := func(name, path, uuid string, missing bool) v1alpha1.BlockDevice {
		b := v1alpha1.BlockDevice{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: v1alpha1.BlockDeviceStatus{Path: path, PVUuid: uuid}}
		if missing {
			b.Status.Conditions = []metav1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Status: metav1.ConditionTrue}}
		}
		return b
	}
	lost := bd("a-lost", "/dev/sdd", "old", true)

	for name, tc := range map[string]struct {
		bds  []v1alpha1.BlockDevice
		want string
	}{
		"the new disk has the path of the lost one":   {bds: []v1alpha1.BlockDevice{lost, bd("b-new", "/dev/sdd", "new", false)}, want: "b-new"},
		"the new BlockDevice is not updated yet":      {bds: []v1alpha1.BlockDevice{lost}},
		"the path in the BlockDevice is out of date":  {bds: []v1alpha1.BlockDevice{bd("b", "/dev/sdx", "new", false)}, want: "b"},
		"the UUID in the BlockDevice is not read yet": {bds: []v1alpha1.BlockDevice{bd("b", "/dev/sdd", "", false)}, want: "b"},
		"two names of one disk, one is Missing":       {bds: []v1alpha1.BlockDevice{bd("a", "/dev/sdd", "new", true), bd("b", "/dev/sdd", "new", false)}, want: "b"},
		"the UUID is stronger than the path":          {bds: []v1alpha1.BlockDevice{bd("a", "/dev/sdd", "old", false), bd("b", "/dev/sdx", "new", false)}, want: "b"},
		"nothing matches":                             {bds: []v1alpha1.BlockDevice{bd("a", "/dev/sde", "old", false)}},
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := blockDeviceOfPV(pv, tc.bds)
			assert.Equal(t, tc.want != "", ok)
			assert.Equal(t, tc.want, got.Name)
		})
	}
}
