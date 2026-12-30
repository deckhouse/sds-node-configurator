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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// addSysfsDevice gives a whole device the attributes Snapshot reads.
func (f *fakeSysfs) addSysfsDevice(t *testing.T, name string) {
	t.Helper()
	f.writeFile(t, name, "size", "2097152\n")
	f.writeFile(t, name, "queue/rotational", "0\n")
}

// addSlave records in /sys/block/<holder>/slaves that holder sits on slave.
func (f *fakeSysfs) addSlave(t *testing.T, holder, slave string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(f.blockPath, holder, "slaves", slave), 0o755))
}

func snapshotKNames(t *testing.T, dm *DeviceMap, owned []string) ([]string, []error) {
	t.Helper()
	devices, errs, unknown := dm.snapshot(nil, owned)
	require.Empty(t, unknown)
	names := make([]string, 0, len(devices))
	for i := range devices {
		names = append(names, devices[i].KName)
	}
	slices.Sort(names)
	return names, errs
}

// The netlink counterpart of the lsblk exclusion: the map holds every device the
// kernel announced, the snapshot hands on only the node's devices and the agent's
// own loops with what is stacked on them.
func TestSnapshot_LeavesOutForeignLoopsAndTheirDescendants(t *testing.T) {
	f := newFakeSysfs(t)
	dm := newTestDeviceMap(f.provider)

	add := func(env map[string]string) {
		t.Helper()
		require.NoError(t, dm.HandleEvent("add", env))
	}

	f.addSysfsDevice(t, "sda")
	add(map[string]string{"MAJOR": "8", "MINOR": "0", "DEVNAME": "sda", "DEVTYPE": "disk"})

	// The agent's own loop and an LV on it.
	f.addSysfsDevice(t, "loop5")
	add(map[string]string{"MAJOR": "7", "MINOR": "5", "DEVNAME": "/dev/loop5", "DEVTYPE": "disk", "ID_FS_TYPE": "LVM2_member"})
	f.addSysfsDevice(t, "dm-0")
	f.addSlave(t, "dm-0", "loop5")
	add(map[string]string{"MAJOR": "253", "MINOR": "0", "DEVNAME": "dm-0", "DEVTYPE": "disk", "DM_NAME": "vg--file-lv0", "DM_UUID": "LVM-own"})

	// A guest's disk on a foreign loop: the loop, its partition and an LV on the
	// partition. The loop and the partition have no sysfs attributes at all —
	// were they read, the snapshot would report them as unreadable.
	add(map[string]string{"MAJOR": "7", "MINOR": "100", "DEVNAME": "/dev/loop100", "DEVTYPE": "disk"})
	add(map[string]string{"MAJOR": "259", "MINOR": "7", "DEVNAME": "/dev/loop100p1", "DEVTYPE": "partition"})
	f.addSysfsDevice(t, "dm-7")
	f.addSlave(t, "dm-7", "loop100p1")
	add(map[string]string{"MAJOR": "253", "MINOR": "7", "DEVNAME": "dm-7", "DEVTYPE": "disk", "DM_NAME": "guest-root", "DM_UUID": "LVM-guest"})
	// A crypt target directly on a foreign loop.
	f.addSysfsDevice(t, "dm-8")
	f.addSlave(t, "dm-8", "loop101")
	add(map[string]string{"MAJOR": "253", "MINOR": "8", "DEVNAME": "dm-8", "DEVTYPE": "disk", "DM_NAME": "crypt", "DM_UUID": "CRYPT-LUKS2-x"})

	// Image-layer loops of an erofs snapshotter.
	for i := 200; i < 300; i++ {
		add(map[string]string{"MAJOR": "7", "MINOR": strconv.Itoa(i), "DEVNAME": fmt.Sprintf("/dev/loop%d", i), "DEVTYPE": "disk", "ID_FS_TYPE": "erofs"})
	}

	names, errs := snapshotKNames(t, dm, []string{"/dev/loop5"})

	assert.Empty(t, errs, "a foreign loop is dropped before its sysfs attributes are read")
	assert.Equal(t, []string{"/dev/dm-0", "/dev/loop5", "/dev/sda"}, names)
	assert.Equal(t, 7+100, dm.Len(), "the map itself still holds every device")
}

// Ownership is decided per snapshot, not when the event arrived: a loop the agent
// attaches after its add event becomes visible on the next pass, and one it gives
// up disappears.
func TestSnapshot_OwnershipIsReadAtSnapshotTime(t *testing.T) {
	f := newFakeSysfs(t)
	dm := newTestDeviceMap(f.provider)

	f.addSysfsDevice(t, "loop5")
	require.NoError(t, dm.HandleEvent("add", map[string]string{"MAJOR": "7", "MINOR": "5", "DEVNAME": "loop5", "DEVTYPE": "disk"}))

	names, errs := snapshotKNames(t, dm, nil)
	assert.Empty(t, errs)
	assert.Empty(t, names)

	names, errs = snapshotKNames(t, dm, []string{"/dev/loop5"})
	assert.Empty(t, errs)
	assert.Equal(t, []string{"/dev/loop5"}, names)
	devices, _, _ := dm.snapshot(nil, []string{"/dev/loop5"})
	require.Len(t, devices, 1)
	assert.Equal(t, "loop", devices[0].Type)
}

// A dm target with one leg on a foreign loop and one on a real disk stays in the
// list under the disk, as lsblk lists it: slaves are read in sorted order, so
// without steering the parent away from the loop it would name loop100 and be
// dropped together with whatever is stacked on it.
func TestSnapshot_KeepsMixedDeviceUnderItsNonLoopParent(t *testing.T) {
	f := newFakeSysfs(t)
	dm := newTestDeviceMap(f.provider)

	add := func(env map[string]string) {
		t.Helper()
		require.NoError(t, dm.HandleEvent("add", env))
	}

	f.addSysfsDevice(t, "sdb")
	add(map[string]string{"MAJOR": "8", "MINOR": "16", "DEVNAME": "sdb", "DEVTYPE": "disk"})
	add(map[string]string{"MAJOR": "7", "MINOR": "100", "DEVNAME": "/dev/loop100", "DEVTYPE": "disk"})

	f.addSysfsDevice(t, "dm-3")
	f.addSlave(t, "dm-3", "loop100")
	f.addSlave(t, "dm-3", "sdb")
	add(map[string]string{"MAJOR": "253", "MINOR": "3", "DEVNAME": "dm-3", "DEVTYPE": "disk", "DM_NAME": "mixed", "DM_UUID": "LVM-mixed"})

	f.addSysfsDevice(t, "dm-4")
	f.addSlave(t, "dm-4", "dm-3")
	add(map[string]string{"MAJOR": "253", "MINOR": "4", "DEVNAME": "dm-4", "DEVTYPE": "disk", "DM_NAME": "on-mixed", "DM_UUID": "CRYPT-LUKS2-y"})

	devices, errs, unknown := dm.snapshot(nil, nil)
	require.Empty(t, unknown)
	assert.Empty(t, errs)

	parents := make(map[string]string, len(devices))
	for i := range devices {
		parents[devices[i].KName] = devices[i].PkName
	}
	assert.Equal(t, map[string]string{
		"/dev/sdb":  "",
		"/dev/dm-3": "/dev/sdb",
		"/dev/dm-4": "/dev/dm-3",
	}, parents)
}

// The same, one level up: dm-1 sits on dm-0 and sdb, and dm-0 sits on a foreign
// loop only. dm-0 goes with its loop; dm-1 has to name sdb, not dm-0, or it would
// go too although it is reachable through a real disk.
func TestSnapshot_KeepsDeviceWhoseOtherLegIsOnlyIndirectlyOnAForeignLoop(t *testing.T) {
	f := newFakeSysfs(t)
	dm := newTestDeviceMap(f.provider)

	add := func(env map[string]string) {
		t.Helper()
		require.NoError(t, dm.HandleEvent("add", env))
	}

	f.addSysfsDevice(t, "sdb")
	add(map[string]string{"MAJOR": "8", "MINOR": "16", "DEVNAME": "sdb", "DEVTYPE": "disk"})
	add(map[string]string{"MAJOR": "7", "MINOR": "100", "DEVNAME": "/dev/loop100", "DEVTYPE": "disk"})

	f.addSysfsDevice(t, "dm-0")
	f.addSlave(t, "dm-0", "loop100")
	add(map[string]string{"MAJOR": "253", "MINOR": "0", "DEVNAME": "dm-0", "DEVTYPE": "disk", "DM_NAME": "on-loop", "DM_UUID": "CRYPT-LUKS2-a"})

	f.addSysfsDevice(t, "dm-1")
	f.addSlave(t, "dm-1", "dm-0")
	f.addSlave(t, "dm-1", "sdb")
	add(map[string]string{"MAJOR": "253", "MINOR": "1", "DEVNAME": "dm-1", "DEVTYPE": "disk", "DM_NAME": "mixed", "DM_UUID": "LVM-mixed"})

	// Stacked on foreign loops only, through two levels: dropped.
	f.addSysfsDevice(t, "dm-2")
	f.addSlave(t, "dm-2", "dm-0")
	add(map[string]string{"MAJOR": "253", "MINOR": "2", "DEVNAME": "dm-2", "DEVTYPE": "disk", "DM_NAME": "on-on-loop", "DM_UUID": "LVM-guest"})

	devices, errs, unknown := dm.snapshot(nil, nil)
	require.Empty(t, unknown)
	assert.Empty(t, errs)

	parents := make(map[string]string, len(devices))
	for i := range devices {
		parents[devices[i].KName] = devices[i].PkName
	}
	assert.Equal(t, map[string]string{
		"/dev/sdb":  "",
		"/dev/dm-1": "/dev/sdb",
	}, parents)
}
