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

package udev

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/bd"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func TestDMUUIDFallback(t *testing.T) {
	for _, kind := range []string{"dm", "mpath"} {
		f := newFakeSysfs(t)
		f.writeFile(t, "dm-2", "size", "4294967296")
		f.writeFile(t, "dm-2", "queue/rotational", "0")
		dm := newTestDeviceMap(f.provider)
		event := map[string]string{"MAJOR": "253", "MINOR": "2", "DEVNAME": "dm-2", "DEVTYPE": "disk",
			"DM_NAME": "test", "ID_SERIAL_SHORT": "SGH503HGP0"}
		if kind == "mpath" {
			event["DM_UUID"] = "mpath-3600"
		}
		require.NoError(t, dm.HandleEvent("add", event))
		snapshot, errs, unknown := dm.Snapshot(nil)
		require.Empty(t, unknown)
		require.Empty(t, errs)
		require.Len(t, snapshot, 1)
		require.Equal(t, kind, snapshot[0].Type)
		// Netlink infers type from DM_UUID. Exercise the fallback with
		// the type retained but the UUID unavailable in the snapshot.
		snapshot[0].DMUUID = ""
		decoded, err := utils.NewCommands().UnmarshalDevices([]byte(fmt.Sprintf(`{"blockdevices":[{"name":"/dev/mapper/test","kname":"/dev/dm-2","type":%q,"serial":"SGH503HGP0","size":2199023255552}]}`, kind)))
		require.NoError(t, err)
		for source, devices := range map[string][]internal.Device{"lsblk": decoded, "netlink": snapshot} {
			t.Run(source+"/"+kind, func(t *testing.T) {
				cl := test_utils.NewFakeClient()
				c := cache.New()
				c.StoreDevices(devices, bytes.Buffer{})
				cfg := bd.DiscovererConfig{NodeName: "test-node", MachineID: "test-id", SysBlockPath: t.TempDir(), BlockDeviceScanInterval: time.Second}
				d := bd.NewDiscoverer(cl, logger.NewNop(), monitoring.GetMetrics(cfg.NodeName), c, cfg)
				for _, state := range []string{"unreadable", "empty", "grown"} {
					switch state {
					case "empty":
						dir := filepath.Join(cfg.SysBlockPath, "dm-2", "dm")
						require.NoError(t, os.MkdirAll(dir, 0700))
						require.NoError(t, os.WriteFile(filepath.Join(dir, "uuid"), nil, 0600))
					case "grown":
						devices[0].Size = resource.MustParse("3Ti")
						c.StoreDevices(devices, bytes.Buffer{})
					}
					result, err := d.Discover(t.Context())
					require.NoError(t, err)
					var list v1alpha1.BlockDeviceList
					require.NoError(t, cl.List(t.Context(), &list))
					if state != "unreadable" && kind == "dm" {
						require.Len(t, list.Items, 1)
						assert.Equal(t, "dev-5ae6d2df0e7b55e9751a6d83b27c4946fc4ebd61", list.Items[0].Name)
						assert.Zero(t, devices[0].Size.Cmp(list.Items[0].Status.Size))
						assert.Zero(t, result.RequeueAfter)
					} else {
						assert.Empty(t, list.Items)
						assert.Positive(t, result.RequeueAfter)
					}
				}
			})
		}
	}
}

func TestMultipath3PARIdentity(t *testing.T) {
	const lsblk = `{"blockdevices":[
		{"name":"/dev/sdf","kname":"/dev/sdf","type":"disk","fstype":"mpath_member","serial":"SGH503HGP0","wwn":"0x60002ac000000000000000330002ce66","size":2199023255552},
		{"name":"/dev/mapper/mpathan","kname":"/dev/dm-2","pkname":"/dev/sdf","type":"mpath","fstype":"LVM2_member","size":2199023255552},
		{"name":"/dev/sdi","kname":"/dev/sdi","type":"disk","fstype":"mpath_member","serial":"SGH503HGP0","wwn":"0x60002ac000000000000000390002ce66","size":549755813888},
		{"name":"/dev/mapper/mpathap","kname":"/dev/dm-19","pkname":"/dev/sdi","type":"mpath","fstype":"LVM2_member","size":549755813888}
	]}`
	decoded, err := utils.NewCommands().UnmarshalDevices([]byte(lsblk))
	require.NoError(t, err)
	f := newFakeSysfs(t)
	dm := newTestDeviceMap(f.provider)
	for _, lun := range []struct{ slave, minor, alias, index, wwid, sectors string }{
		{"sdf", "80", "mpathan", "2", "360002ac000000000000000330002ce66", "4294967296"},
		{"sdi", "128", "mpathap", "19", "360002ac000000000000000390002ce66", "1073741824"},
	} {
		mapper := "dm-" + lun.index
		for _, dev := range []string{lun.slave, mapper} {
			f.writeFile(t, dev, "size", lun.sectors)
			f.writeFile(t, dev, "queue/rotational", "0")
		}
		require.NoError(t, os.MkdirAll(filepath.Join(f.blockPath, mapper, "slaves", lun.slave), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(f.blockPath, mapper, "dm"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(f.blockPath, mapper, "dm", "uuid"), []byte("mpath-"+lun.wwid+"\n"), 0o644))
		require.NoError(t, dm.HandleEvent("add", map[string]string{
			"MAJOR": "8", "MINOR": lun.minor, "DEVNAME": lun.slave, "DEVTYPE": "disk",
			"ID_FS_TYPE": "mpath_member", "SCSI_IDENT_SERIAL": "SGH503HGP0", "ID_SCSI_SERIAL": "SGH503HGP0",
			"ID_SERIAL": lun.wwid, "ID_SERIAL_SHORT": lun.wwid[1:],
			"ID_WWN": "0x60002ac000000000", "ID_WWN_WITH_EXTENSION": "0x" + lun.wwid[1:],
		}))
		require.NoError(t, dm.HandleEvent("add", map[string]string{
			"MAJOR": "253", "MINOR": lun.index, "DEVNAME": mapper, "DEVTYPE": "disk",
			"DM_NAME": lun.alias, "DM_UUID": "mpath-" + lun.wwid, "ID_FS_TYPE": internal.LVMFSType,
		}))
	}
	snapshot, errs, unknown := dm.Snapshot(nil)
	require.Empty(t, unknown)
	require.Empty(t, errs)
	normalized := slices.Clone(decoded)
	for i := range normalized {
		normalized[i].Size = *resource.NewQuantity(decoded[i].Size.Value(), resource.BinarySI)
	}
	for i := range snapshot {
		if snapshot[i].Type == internal.MultiPathType {
			require.NotEmpty(t, snapshot[i].DMUUID)
		}
	}
	withoutUUID := slices.Clone(snapshot)
	for i := range withoutUUID {
		withoutUUID[i].DMUUID = ""
	}
	require.ElementsMatch(t, normalized, withoutUUID)
	expected := map[string]string{
		"pv-a": "dev-mpath-5297b1b648cb5996c946e2d61dd10b43ff3059cf",
		"pv-b": "dev-mpath-60b69207b1de61d3497faf9efd680c16e10fe5d5",
	}
	for source, devices := range map[string][]internal.Device{"lsblk": decoded, "netlink": snapshot} {
		t.Run(source, func(t *testing.T) {
			cl := test_utils.NewFakeClient()
			cfg := bd.DiscovererConfig{NodeName: "test-node", MachineID: "test-id", SysBlockPath: f.blockPath}
			if source == "netlink" {
				cfg.SysBlockPath = t.TempDir()
			}
			for pass := range 3 {
				c := cache.New()
				c.StoreDevices(devices, bytes.Buffer{})
				tags := internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=group"
				c.StorePVs([]internal.PVData{
					{PVName: "/dev/mapper/mpathan", PVUuid: "pv-a", VGName: "group", VGUuid: "vg", VGTags: tags},
					{PVName: "/dev/mapper/mpathap", PVUuid: "pv-b", VGName: "group", VGUuid: "vg", VGTags: tags},
				}, bytes.Buffer{})
				d := bd.NewDiscoverer(cl, logger.NewNop(), monitoring.GetMetrics(cfg.NodeName), c, cfg)
				_, err := d.Discover(t.Context())
				require.NoError(t, err)
				var list v1alpha1.BlockDeviceList
				require.NoError(t, cl.List(t.Context(), &list))
				names := map[string]string{}
				for _, obj := range list.Items {
					names[obj.Status.PVUuid] = obj.Name
				}
				assert.Equal(t, expected, names, "pass %d", pass)
				if pass == 1 {
					slices.Reverse(devices)
				}
			}
		})
	}
}
