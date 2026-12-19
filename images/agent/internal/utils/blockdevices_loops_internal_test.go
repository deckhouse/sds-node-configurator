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

package utils

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// erofsLoopCount is the order of magnitude of image-layer loop devices on the
// node this was found on (2435).
const erofsLoopCount = 2500

// lsblkRow is one entry of `lsblk -J -lpfb -no <lsblkColumns>`, spelled with the
// keys lsblk itself prints.
type lsblkRow struct {
	Name    string `json:"name"`
	MajMin  string `json:"maj:min"`
	Size    int64  `json:"size"`
	FSType  string `json:"fstype,omitempty"`
	Type    string `json:"type"`
	KName   string `json:"kname"`
	PkName  string `json:"pkname,omitempty"`
	Serial  string `json:"serial,omitempty"`
	HotPlug bool   `json:"hotplug"`
	Rota    bool   `json:"rota"`
}

func lsblkJSON(t testing.TB, rows []lsblkRow) []byte {
	t.Helper()
	out, err := json.Marshal(map[string][]lsblkRow{"blockdevices": rows})
	require.NoError(t, err)
	return out
}

func diskRows() []lsblkRow {
	return []lsblkRow{
		{Name: "/dev/sda", MajMin: "8:0", Size: 100 << 30, Type: "disk", KName: "/dev/sda", Serial: "SDA"},
		{Name: "/dev/sda1", MajMin: "8:1", Size: 1 << 30, Type: "part", KName: "/dev/sda1", PkName: "/dev/sda", FSType: "ext4"},
		{Name: "/dev/sdb", MajMin: "8:16", Size: 50 << 30, Type: "disk", KName: "/dev/sdb", Serial: "SDB"},
		{Name: "/dev/nvme0n1", MajMin: "259:0", Size: 200 << 30, Type: "disk", KName: "/dev/nvme0n1", Serial: "NVME"},
	}
}

// ownedLoopRows is the agent's file-backed Volume Group: one loop and an LV on it.
func ownedLoopRows() []lsblkRow {
	return []lsblkRow{
		{Name: "/dev/loop5", MajMin: "7:5", Size: 20 << 30, Type: "loop", KName: "/dev/loop5", FSType: internal.LVMFSType},
		{Name: "/dev/mapper/vg--file-lv0", MajMin: "253:0", Size: 5 << 30, Type: "lvm", KName: "/dev/dm-0", PkName: "/dev/loop5"},
	}
}

// foreignLoopRows is what an erofs node's full listing adds: n image-layer loops,
// plus the shapes a guest's disk can take on a loop device — a partition table,
// a device-mapper target on the loop and one on its partition.
func foreignLoopRows(n int) []lsblkRow {
	rows := make([]lsblkRow, 0, n+3)
	for i := 0; i < n; i++ {
		minor := i + 100
		rows = append(rows, lsblkRow{
			Name:   fmt.Sprintf("/dev/loop%d", minor),
			MajMin: fmt.Sprintf("7:%d", minor),
			Size:   64 << 20,
			Type:   "loop",
			KName:  fmt.Sprintf("/dev/loop%d", minor),
			FSType: "erofs",
		})
	}
	return append(rows,
		lsblkRow{Name: "/dev/loop100p1", MajMin: "259:7", Size: 10 << 30, Type: "part", KName: "/dev/loop100p1", PkName: "/dev/loop100"},
		lsblkRow{Name: "/dev/mapper/guest-root", MajMin: "253:7", Size: 8 << 30, Type: "lvm", KName: "/dev/dm-7", PkName: "/dev/loop100p1"},
		lsblkRow{Name: "/dev/mapper/crypt", MajMin: "253:8", Size: 8 << 30, Type: "crypt", KName: "/dev/dm-8", PkName: "/dev/loop101"},
	)
}

func knames(devices []internal.Device) []string {
	out := make([]string, 0, len(devices))
	for i := range devices {
		out = append(out, devices[i].KName)
	}
	return out
}

// lsblkExit produces a real *exec.ExitError with the given code, which is what
// tolerateVanishedOwnedLoops inspects.
func lsblkExit(t testing.TB, code int) error {
	t.Helper()
	err := exec.Command("sh", "-c", fmt.Sprintf("exit %d", code)).Run()
	var exitErr *exec.ExitError
	require.True(t, errors.As(err, &exitErr), "sh must exit with %d, got %v", code, err)
	return err
}

type lsblkCall struct {
	stdout []byte
	stderr string
	err    error
}

// fakeLsblk answers the whole-node listing and the owned-loop listing from the
// given replies and records what it was asked.
type fakeLsblk struct {
	node, owned lsblkCall
	calls       [][]string
}

func (f *fakeLsblk) run(_ context.Context, args []string) ([]byte, bytes.Buffer, string, error) {
	f.calls = append(f.calls, args)
	reply := f.owned
	if slices.Contains(args, "-e") {
		reply = f.node
	}
	var stderr bytes.Buffer
	stderr.WriteString(reply.stderr)
	return reply.stdout, stderr, fmt.Sprintf("lsblk %v", args), reply.err
}

var unmarshalDevices = commands{}.UnmarshalDevices

// -e replaces lsblk's default exclusion of RAM disks rather than adding to it.
// Without major 1 in the list every /dev/ramN with a size would come back as a
// type "disk" and be offered as a BlockDevice.
func TestLsblkNodeArgs_ExcludesLoopsAndKeepsRAMDisksExcluded(t *testing.T) {
	args := lsblkNodeArgs()

	i := slices.Index(args, "-e")
	require.GreaterOrEqual(t, i, 0, "the whole-node listing has to exclude by major")
	require.Less(t, i+1, len(args))
	assert.Equal(t, "1,7", args[i+1])
	assert.Equal(t, lsblkListArgs(), args[i+2:], "same columns and flags as the owned-loop listing")
}

func TestLsblkOwnedLoopArgs_NamesTheLoopsAfterTheOptions(t *testing.T) {
	args := lsblkOwnedLoopArgs([]string{"/dev/loop5", "/dev/loop6"})

	assert.NotContains(t, args, "-e", "an explicitly named device must not be subject to the exclusion")
	assert.Equal(t, []string{"--", "/dev/loop5", "/dev/loop6"}, args[len(args)-3:])
}

// With nothing owned there is nothing to add, and the pass costs one lsblk, as
// it did before.
func TestListBlockDevices_NoOwnedLoopsRunsOneCommand(t *testing.T) {
	f := &fakeLsblk{node: lsblkCall{stdout: lsblkJSON(t, diskRows())}}

	devices, cmdStr, _, err := listBlockDevices(context.Background(), f.run, unmarshalDevices, nil)

	require.NoError(t, err)
	assert.Len(t, f.calls, 1)
	assert.Equal(t, []string{"/dev/sda", "/dev/sda1", "/dev/sdb", "/dev/nvme0n1"}, knames(devices))
	assert.NotContains(t, cmdStr, ";")
}

// The agent's own loop, and the LV on it, are listed exactly as before — after
// the whole-node entries, in lsblk's order — and the dm target reachable from
// both sides appears once, with the PKNAME of the whole-node listing.
func TestListBlockDevices_MergesOwnedLoopsWithoutDuplicates(t *testing.T) {
	spanning := lsblkRow{Name: "/dev/mapper/vg--file-span", MajMin: "253:3", Size: 30 << 30, Type: "lvm", KName: "/dev/dm-3", PkName: "/dev/sdb"}
	node := append(diskRows(), spanning)

	ownedSide := spanning
	ownedSide.PkName = "/dev/loop5"
	owned := append(ownedLoopRows(), ownedSide)

	f := &fakeLsblk{
		node:  lsblkCall{stdout: lsblkJSON(t, node)},
		owned: lsblkCall{stdout: lsblkJSON(t, owned)},
	}

	devices, cmdStr, _, err := listBlockDevices(context.Background(), f.run, unmarshalDevices, []string{"/dev/loop5"})

	require.NoError(t, err)
	require.Len(t, f.calls, 2)
	assert.Equal(t, lsblkOwnedLoopArgs([]string{"/dev/loop5"}), f.calls[1])
	assert.Equal(t,
		[]string{"/dev/sda", "/dev/sda1", "/dev/sdb", "/dev/nvme0n1", "/dev/dm-3", "/dev/loop5", "/dev/dm-0"},
		knames(devices))
	assert.Equal(t, "/dev/sdb", devices[4].PkName, "the whole-node entry wins")
	assert.Equal(t, internal.LVMFSType, devices[5].FSType, "the PV signature of the agent's own loop is still seen")
	assert.Contains(t, cmdStr, "; ", "both invocations are named in the command string")
}

// The race the registry cannot rule out: an owned loop detached and removed after
// RefreshOwnedLoops. The rest is still listed and the pass goes on.
func TestListBlockDevices_OwnedLoopVanishedKeepsTheRest(t *testing.T) {
	f := &fakeLsblk{
		node: lsblkCall{stdout: lsblkJSON(t, diskRows())},
		owned: lsblkCall{
			stdout: lsblkJSON(t, ownedLoopRows()),
			stderr: "lsblk.dynamic: /dev/loop9: not a block device\n",
			err:    lsblkExit(t, lsblkExitSomeOK),
		},
	}

	devices, _, stderr, err := listBlockDevices(context.Background(), f.run, unmarshalDevices, []string{"/dev/loop5", "/dev/loop9"})

	require.NoError(t, err)
	assert.Equal(t, []string{"/dev/sda", "/dev/sda1", "/dev/sdb", "/dev/nvme0n1", "/dev/loop5", "/dev/dm-0"}, knames(devices))
	assert.Contains(t, stderr.String(), "/dev/loop9", "the warning is kept for the log")
}

func TestListBlockDevices_EveryOwnedLoopVanished(t *testing.T) {
	f := &fakeLsblk{
		node: lsblkCall{stdout: lsblkJSON(t, diskRows())},
		owned: lsblkCall{
			stderr: "lsblk.dynamic: /dev/loop5: not a block device\nlsblk.dynamic: /dev/loop9: failed to get sysfs name: No such file or directory\n",
			err:    lsblkExit(t, lsblkExitAllFailed),
		},
	}

	devices, _, _, err := listBlockDevices(context.Background(), f.run, unmarshalDevices, []string{"/dev/loop5", "/dev/loop9"})

	require.NoError(t, err)
	assert.Equal(t, []string{"/dev/sda", "/dev/sda1", "/dev/sdb", "/dev/nvme0n1"}, knames(devices))
}

// Everything but "this owned loop is gone" is still a failure of the pass.
func TestListBlockDevices_OwnedListingFailuresThatAreNotTheRace(t *testing.T) {
	cases := map[string]lsblkCall{
		"plain failure": {
			stderr: "lsblk.dynamic: failed to access sysfs directory: /sys/dev/block\n",
			err:    lsblkExit(t, 1),
		},
		"another message on a partial listing": {
			stdout: lsblkJSON(t, ownedLoopRows()),
			stderr: "lsblk.dynamic: /dev/loop9: not a block device\nlsblk.dynamic: /dev/loop5: failed to get whole-disk device number\n",
			err:    lsblkExit(t, lsblkExitSomeOK),
		},
		"a device that was not asked for": {
			stdout: lsblkJSON(t, ownedLoopRows()),
			stderr: "lsblk.dynamic: /dev/sda: not a block device\n",
			err:    lsblkExit(t, lsblkExitSomeOK),
		},
		"a partial listing that names nothing": {
			stdout: lsblkJSON(t, ownedLoopRows()),
			err:    lsblkExit(t, lsblkExitSomeOK),
		},
		"not an exit status at all": {
			err: context.DeadlineExceeded,
		},
		"a document that is not one": {
			stdout: []byte("{\"blockdevices\": ["),
		},
	}

	for name, owned := range cases {
		t.Run(name, func(t *testing.T) {
			f := &fakeLsblk{node: lsblkCall{stdout: lsblkJSON(t, diskRows())}, owned: owned}

			devices, _, _, err := listBlockDevices(context.Background(), f.run, unmarshalDevices, []string{"/dev/loop5", "/dev/loop9"})

			require.Error(t, err)
			assert.Nil(t, devices)
		})
	}
}

func TestListBlockDevices_NodeListingFailureFailsThePass(t *testing.T) {
	f := &fakeLsblk{node: lsblkCall{stderr: "boom", err: lsblkExit(t, 1)}}

	devices, cmdStr, _, err := listBlockDevices(context.Background(), f.run, unmarshalDevices, []string{"/dev/loop5"})

	require.Error(t, err)
	assert.Nil(t, devices)
	assert.NotContains(t, cmdStr, ";")
	assert.Len(t, f.calls, 1, "the owned listing is pointless without the node's")
}

// The listing an erofs node produced before this change — every image-layer
// loop, a guest's partition table on one of them, device-mapper targets on top —
// next to the agent's own file-backed Volume Group and the node's disks. Only
// the last two survive.
func TestDropForeignLoopDevices_ErofsNode(t *testing.T) {
	rows := append(diskRows(), foreignLoopRows(erofsLoopCount)...)
	rows = append(rows, ownedLoopRows()...)
	// A target with a leg on a foreign loop, reached from the disk: it is the
	// disk's holder as much as the loop's, and lsblk names the disk.
	rows = append(rows, lsblkRow{Name: "/dev/mapper/mixed", MajMin: "253:9", Size: 1 << 30, Type: "lvm", KName: "/dev/dm-9", PkName: "/dev/sdb"})

	devices, err := unmarshalDevices(lsblkJSON(t, rows))
	require.NoError(t, err)
	require.Len(t, devices, len(rows))

	kept := DropForeignLoopDevices(devices, []string{"/dev/loop5"})

	assert.Equal(t,
		[]string{"/dev/sda", "/dev/sda1", "/dev/sdb", "/dev/nvme0n1", "/dev/loop5", "/dev/dm-0", "/dev/dm-9"},
		knames(kept))
}

// lsblk -e already leaves the foreign loop out, so a descendant that got through
// names a parent the list does not hold. It has to go by the parent's name.
func TestDropForeignLoopDevices_DescendantOfAnAbsentLoop(t *testing.T) {
	devices := []internal.Device{
		{Name: "/dev/sda", KName: "/dev/sda", Type: "disk"},
		{Name: "/dev/loop100p1", KName: "/dev/loop100p1", PkName: "/dev/loop100", Type: "part"},
		{Name: "/dev/mapper/on-part", KName: "/dev/dm-1", PkName: "/dev/loop100p1", Type: "lvm"},
		{Name: "/dev/mapper/on-loop", KName: "/dev/dm-2", PkName: "/dev/loop101", Type: "crypt"},
		{Name: "/dev/mapper/on-dm", KName: "/dev/dm-3", PkName: "/dev/dm-2", Type: "lvm"},
		{Name: "/dev/mapper/orphan", KName: "/dev/dm-4", PkName: "/dev/sdc", Type: "lvm"},
	}

	kept := DropForeignLoopDevices(devices, nil)

	assert.Equal(t, []string{"/dev/sda", "/dev/dm-4"}, knames(kept),
		"an orphan of anything but a loop stays for the discoverer to report")
}

func TestDropForeignLoopDevices_OwnedLoopPartitionsStay(t *testing.T) {
	devices := []internal.Device{
		{Name: "/dev/loop5", KName: "/dev/loop5", Type: "loop"},
		{Name: "/dev/loop5p1", KName: "/dev/loop5p1", PkName: "/dev/loop5", Type: "part"},
		{Name: "/dev/loop6", KName: "/dev/loop6", Type: "loop"},
	}

	kept := DropForeignLoopDevices(devices, []string{"/dev/loop5"})

	assert.Equal(t, []string{"/dev/loop5", "/dev/loop5p1"}, knames(kept))
}

// A malformed parent chain must end the walk, not hang it.
func TestDropForeignLoopDevices_ParentCycle(t *testing.T) {
	devices := []internal.Device{
		{Name: "/dev/dm-1", KName: "/dev/dm-1", PkName: "/dev/dm-2", Type: "lvm"},
		{Name: "/dev/dm-2", KName: "/dev/dm-2", PkName: "/dev/dm-1", Type: "lvm"},
		{Name: "/dev/dm-3", KName: "/dev/dm-3", PkName: "/dev/dm-3", Type: "lvm"},
	}

	assert.Equal(t, []string{"/dev/dm-1", "/dev/dm-2", "/dev/dm-3"}, knames(DropForeignLoopDevices(devices, nil)))
}

func TestLoopOf(t *testing.T) {
	for in, want := range map[string]string{
		"/dev/loop3":        "/dev/loop3",
		"/dev/loop3p1":      "/dev/loop3",
		"loop12p10":         "/dev/loop12",
		"/dev/loop":         "",
		"/dev/loop-control": "",
		"/dev/sda":          "",
		"/dev/loop3x":       "",
		"":                  "",
	} {
		got, ok := LoopOf(in)
		assert.Equal(t, want, got, in)
		assert.Equal(t, want != "", ok, in)
	}
}

// What the old whole-node listing cost the Go side of a pass on an erofs node,
// against what is left of it now: lsblk's JSON for every loop has to be
// unmarshalled before anything can drop it.
func BenchmarkDeviceList_ErofsNode(b *testing.B) {
	full := append(diskRows(), foreignLoopRows(erofsLoopCount)...)
	full = append(full, ownedLoopRows()...)
	fullJSON := lsblkJSON(b, full)

	filtered := append(diskRows(), ownedLoopRows()...)
	filteredJSON := lsblkJSON(b, filtered)

	b.Run("all loops listed", func(b *testing.B) {
		for b.Loop() {
			devices, err := unmarshalDevices(fullJSON)
			if err != nil {
				b.Fatal(err)
			}
			_ = DropForeignLoopDevices(devices, []string{"/dev/loop5"})
		}
	})
	b.Run("foreign loops excluded", func(b *testing.B) {
		for b.Loop() {
			devices, err := unmarshalDevices(filteredJSON)
			if err != nil {
				b.Fatal(err)
			}
			_ = DropForeignLoopDevices(devices, []string{"/dev/loop5"})
		}
	})
}
