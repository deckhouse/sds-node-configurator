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

// In the package because the classifier's sysfs root, its clock and the
// recently-forgotten set are unexported.

package utils

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const managedBackingFile = "/var/lib/deckhouse/sds/file-devices/sds-lvg-a.d0.img"

// loopEventFixture gives a test an empty registry, an empty recently-forgotten
// set, a controllable clock and a fake /sys/block, and puts all of it back.
type loopEventFixture struct {
	t        *testing.T
	sysBlock string
	now      time.Time
}

func newLoopEventFixture(t *testing.T) *loopEventFixture {
	t.Helper()
	f := &loopEventFixture{t: t, sysBlock: t.TempDir(), now: time.Unix(1_700_000_000, 0)}

	savedOwned := OwnedLoops()
	ownedLoops.mu.Lock()
	savedForgotten := ownedLoops.forgotten
	ownedLoops.devices = make(map[string]struct{})
	ownedLoops.forgotten = make(map[string]time.Time)
	ownedLoops.mu.Unlock()

	savedSysBlock, savedNow := sysBlockPath, loopEventNow
	sysBlockPath = f.sysBlock
	loopEventNow = func() time.Time { return f.now }

	t.Cleanup(func() {
		sysBlockPath, loopEventNow = savedSysBlock, savedNow
		ownedLoops.mu.Lock()
		ownedLoops.devices = make(map[string]struct{})
		ownedLoops.forgotten = savedForgotten
		ownedLoops.mu.Unlock()
		for _, dev := range savedOwned {
			RememberOwnedLoop(dev)
		}
	})
	return f
}

// bind writes /sys/block/<disk>/loop/backing_file the way the kernel shows it.
func (f *loopEventFixture) bind(disk, content string) {
	f.t.Helper()
	dir := filepath.Join(f.sysBlock, disk, "loop")
	require.NoError(f.t, os.MkdirAll(dir, 0o755))
	require.NoError(f.t, os.WriteFile(filepath.Join(dir, "backing_file"), []byte(content), 0o644))
}

func loopDisk(name string) map[string]string {
	return map[string]string{"SUBSYSTEM": "block", "DEVTYPE": "disk", "MAJOR": "7", "DEVNAME": "/dev/" + name}
}

func loopPartition(name string) map[string]string {
	return map[string]string{"SUBSYSTEM": "block", "DEVTYPE": "partition", "MAJOR": "259", "DEVNAME": "/dev/" + name}
}

func TestIsForeignLoopEvent_NotALoop(t *testing.T) {
	newLoopEventFixture(t)

	for _, env := range []map[string]string{
		{"DEVNAME": "/dev/sda", "MAJOR": "8", "DEVTYPE": "disk"},
		{"DEVNAME": "/dev/sda1", "MAJOR": "8", "DEVTYPE": "partition"},
		{"DEVNAME": "/dev/nvme0n1", "MAJOR": "259", "DEVTYPE": "disk"},
		{"DEVNAME": "/dev/dm-3", "MAJOR": "252", "DEVTYPE": "disk"},
		{"DEVNAME": "sda"},
		// Named like a loop but not on the loop major: not ours to judge.
		{"DEVNAME": "/dev/loop5", "MAJOR": "8", "DEVTYPE": "disk"},
		{"DEVNAME": "/dev/loop-control"},
		{"DEVNAME": "/dev/loopback0"},
		{},
	} {
		for _, action := range []string{"add", "change", "remove"} {
			assert.False(t, IsForeignLoopEvent(action, env), "%s %v must start a pass as before", action, env)
		}
	}
}

func TestIsForeignLoopEvent_ForeignLoop(t *testing.T) {
	f := newLoopEventFixture(t)
	// An erofs layer of containerd, and a guest's disk on a hypervisor.
	f.bind("loop12", "/var/lib/containerd/io.containerd.snapshotter.v1.erofs/snapshots/42/layer.erofs\n")
	f.bind("loop13", "/var/tmp/sds-lvg-a.d0.img.bak\n")

	for _, action := range []string{"add", "change", "remove"} {
		assert.True(t, IsForeignLoopEvent(action, loopDisk("loop12")), action)
		assert.True(t, IsForeignLoopEvent(action, loopDisk("loop13")), action)
		assert.True(t, IsForeignLoopEvent(action, loopPartition("loop12p1")), "partition, %s", action)
	}

	t.Run("an unbound loop has no backing file", func(t *testing.T) {
		assert.True(t, IsForeignLoopEvent("add", loopDisk("loop77")))
		assert.True(t, IsForeignLoopEvent("change", loopDisk("loop77")))
	})

	t.Run("kernel-style DEVNAME and a DEVPATH-only event", func(t *testing.T) {
		assert.True(t, IsForeignLoopEvent("change", map[string]string{"DEVNAME": "loop12", "MAJOR": "7"}))
		assert.True(t, IsForeignLoopEvent("change", map[string]string{"DEVPATH": "/devices/virtual/block/loop12/loop12p1"}))
	})
}

func TestIsForeignLoopEvent_OwnedViaRegistry(t *testing.T) {
	newLoopEventFixture(t)
	RememberOwnedLoop("/dev/loop3")

	// No sysfs at all for loop3: the registry alone has to be enough, including
	// for remove, where sysfs is always gone.
	for _, action := range []string{"add", "change", "remove"} {
		assert.False(t, IsForeignLoopEvent(action, loopDisk("loop3")), action)
		assert.False(t, IsForeignLoopEvent(action, loopPartition("loop3p2")), "partition, %s", action)
	}
	assert.True(t, IsForeignLoopEvent("remove", loopDisk("loop30")), "loop30 is not loop3")
}

func TestIsForeignLoopEvent_OwnedViaSysfsBackingFile(t *testing.T) {
	f := newLoopEventFixture(t)
	// Attached by a previous incarnation of the agent, or this one's attach whose
	// event outran the registration: not in the registry.
	f.bind("loop4", managedBackingFile+"\n")
	f.bind("loop5", managedBackingFile+" (deleted)\n")

	for _, action := range []string{"add", "change"} {
		assert.False(t, IsForeignLoopEvent(action, loopDisk("loop4")), action)
		assert.False(t, IsForeignLoopEvent(action, loopPartition("loop4p1")), "partition, %s", action)
		assert.False(t, IsForeignLoopEvent(action, loopDisk("loop5")), "a deleted managed backing file is still ours, %s", action)
	}

	// remove never reads sysfs: by then the device is gone, so whatever is left in
	// the tree is not evidence. Only the registry speaks for it.
	assert.True(t, IsForeignLoopEvent("remove", loopDisk("loop4")))
}

func TestIsForeignLoopEvent_UnreadableSysfsStartsAPass(t *testing.T) {
	f := newLoopEventFixture(t)
	// A directory where the attribute should be: a read error other than
	// "does not exist", which must not hide the device.
	require.NoError(t, os.MkdirAll(filepath.Join(f.sysBlock, "loop6", "loop", "backing_file"), 0o755))

	assert.False(t, IsForeignLoopEvent("change", loopDisk("loop6")))
	assert.False(t, IsForeignLoopEvent("add", loopPartition("loop6p1")))
}

// The agent's own detach: DetachLoopDevice forgets the loop the moment losetup
// returns, the resulting event comes later and finds no sysfs. It still has to
// start a pass, for a while, and only for a while — afterwards the minor is just
// a minor the kernel may hand to anyone.
func TestIsForeignLoopEvent_RecentlyForgottenLoop(t *testing.T) {
	f := newLoopEventFixture(t)
	RememberOwnedLoop("/dev/loop8")
	ForgetOwnedLoop("/dev/loop8")

	assert.False(t, IsOwnedLoop("/dev/loop8"), "the LVM filter must not keep a detached loop")
	for _, action := range []string{"change", "remove"} {
		assert.False(t, IsForeignLoopEvent(action, loopDisk("loop8")), action)
	}

	f.now = f.now.Add(recentlyForgottenLoopGrace + time.Second)
	assert.True(t, IsForeignLoopEvent("change", loopDisk("loop8")))
	assert.True(t, IsForeignLoopEvent("remove", loopDisk("loop8")))

	// The next forget sweeps the expired entry instead of keeping it forever.
	ForgetOwnedLoop("/dev/loop9")
	ownedLoops.mu.RLock()
	_, kept := ownedLoops.forgotten["/dev/loop8"]
	ownedLoops.mu.RUnlock()
	assert.False(t, kept)
}

func TestIsOwnedLoop(t *testing.T) {
	newLoopEventFixture(t)
	assert.False(t, IsOwnedLoop("/dev/loop1"))
	RememberOwnedLoop("/dev/loop1")
	assert.True(t, IsOwnedLoop("/dev/loop1"))
	assert.False(t, IsOwnedLoop("loop1"), "the registry holds /dev paths, as losetup prints them")
}
