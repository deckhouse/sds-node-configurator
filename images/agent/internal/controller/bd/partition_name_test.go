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
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func partitionDevices() (disk, lsblk, netlink internal.Device) {
	disk = internal.Device{
		Name: "/dev/sdb", KName: "/dev/sdb", Type: "disk", Size: resource.MustParse("20Gi"),
		Serial: "serial", Model: "QEMU HARDDISK", Wwn: "0x1234",
	}
	lsblk = internal.Device{
		Name: "/dev/sdb1", KName: "/dev/sdb1", PkName: disk.KName, Type: internal.PartType,
		Size: resource.MustParse("10Gi"), PartUUID: "part-1", Wwn: disk.Wwn,
	}
	netlink = lsblk
	netlink.Model, netlink.Serial = disk.Model, disk.Serial
	return disk, lsblk, netlink
}

func TestPartitionNameAcrossDiscoveryModes(t *testing.T) {
	const name = "dev-34e46c2ba7f2ca8d4d2fb4ef0d9d3c04cc05b0be"
	for _, tc := range []struct{ test, model, serial string }{
		{"model and serial", "QEMU HARDDISK", "serial"},
		{"no model", "", "serial"},
		{"no serial", "QEMU HARDDISK", ""},
	} {
		t.Run(tc.test, func(t *testing.T) {
			d := setupDiscoverer()
			disk, lsblk, netlink := partitionDevices()
			disk.Model, netlink.Model = tc.model, tc.model
			disk.Serial, netlink.Serial = tc.serial, tc.serial
			for _, dev := range []internal.Device{lsblk, netlink, lsblk} {
				candidates, _, err := d.getBlockDeviceCandidates([]internal.Device{disk, dev})
				require.NoError(t, err)
				require.Len(t, candidates, 1)
				require.Equal(t, name, candidates[0].Name)
				got := scanMaps(t, d, []internal.Device{disk, dev}, false)
				require.Len(t, got, 1)
				require.Equal(t, tc.serial, got[name].Status.Serial)
				require.Equal(t, dev.Model, got[name].Status.Model)
			}
		})
	}
	disk, _, _ := partitionDevices()
	got := scanMaps(t, setupDiscoverer(), []internal.Device{disk}, false)
	require.Contains(t, got, "dev-1beb08d60ce660efc23258b72b1c27aa6fc3812e")
}

func TestPartitionNameNetlinkUpgrade(t *testing.T) {
	const legacy = "dev-726b14c625d986c929f6a67bdcd7870727ddfeee"
	for _, tc := range []struct {
		name string
		busy bool
	}{{"free", false}, {"in VG", true}} {
		t.Run(tc.name, func(t *testing.T) {
			d := setupDiscoverer()
			disk, lsblk, netlink := partitionDevices()
			disk.Wwn, lsblk.Wwn, netlink.Wwn = "", "", ""
			if tc.busy {
				lsblk.FSType, netlink.FSType = internal.LVMFSType, internal.LVMFSType
				d.sdsCache.StorePVs([]internal.PVData{{
					PVName: netlink.Name, PVUuid: "pv", VGName: "group", VGUuid: "vg",
					VGTags: internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=group",
				}}, bytes.Buffer{})
			}
			c := internal.NewBlockDeviceCandidateByDevice(&netlink, d.cfg.NodeName, d.cfg.MachineID)
			c.Name = legacy
			if tc.busy {
				c.PVUuid, c.VGUuid, c.LVMVolumeGroupName, c.ActualVGNameOnTheNode = "pv", "vg", "group", "group"
			}
			old := c.AsAPIBlockDevice()
			old.UID = "original"
			require.NoError(t, d.cl.Create(t.Context(), &old))
			selector := &metav1.LabelSelector{MatchLabels: map[string]string{internal.MetadataNameLabelKey: legacy}}
			for _, dev := range []internal.Device{netlink, lsblk, netlink} {
				got := scanMaps(t, d, []internal.Device{disk, dev}, false)
				require.Len(t, got, 1)
				selected, err := d.bdCl.GetAPIBlockDevices(t.Context(), DiscovererName, selector)
				require.NoError(t, err)
				if !tc.busy {
					require.Empty(t, selected)
					free := got["dev-c7cb1f805483b139852381c9196ec904620cef51"]
					require.True(t, free.Status.Consumable)
					require.NotEqual(t, old.UID, free.UID)
					require.Equal(t, dev.Model, free.Status.Model)
					continue
				}
				require.Equal(t, old.UID, selected[legacy].UID)
				require.Equal(t, dev.Model, selected[legacy].Status.Model)
				require.Equal(t, "group", selected[legacy].Status.LVMVolumeGroupName)
				require.Equal(t, "pv", selected[legacy].Status.PVUuid)
				require.Equal(t, "vg", selected[legacy].Status.VGUuid)
				require.False(t, selected[legacy].Status.Consumable)
				require.Nil(t, meta.FindStatusCondition(selected[legacy].Status.Conditions, v1alpha1.BlockDeviceConditionMissing))
			}
		})
	}
}
