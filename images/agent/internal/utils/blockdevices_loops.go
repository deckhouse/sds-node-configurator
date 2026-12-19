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

// This file keeps loop devices the agent does not own out of the device list.
//
// On a node running containerd 2.x with the erofs snapshotter every image layer
// is a loop device, and a node with a few hundred images carries thousands of
// them (2435 on the node this was found on). None of them can ever become a
// BlockDevice — the discoverer drops type "loop" — yet a plain
// `lsblk -J -lpfb -no ...` reads every one of them, their udev properties and
// their sysfs attributes, on every cache fill: about 4.7 s of CPU per pass on
// that node, most of it in the kernel.
//
// So the listing is split in two:
//
//   - the whole node with the loop major excluded (`lsblk -e 1,7`). lsblk applies
//     the exclusion to the top-level entries of /sys/block only and never walks
//     an excluded device's partitions or holders (process_all_devices in
//     util-linux misc-utils/lsblk.c), so loopNpM and a device-mapper target
//     stacked on a loop disappear together with the loop. A holder that also sits
//     on a non-loop device is still reached through that one, with PKNAME naming
//     it rather than the loop.
//   - the agent's own loop devices (spec.fileDevices, the OwnedLoops registry)
//     named on the command line, which lists them with their partitions and
//     holders exactly as the whole-node listing used to. The agent needs those
//     entries: FSTYPE=LVM2_member and the PV-to-device relation of its
//     file-backed Volume Groups come from here.
//
// DropForeignLoopDevices then removes whatever still leads to a foreign loop —
// nothing, normally, but the device list feeds the BlockDevice discoverer, where
// a partition of a guest's disk is a perfectly valid candidate by type, and
// netlink discovery (udev.DeviceMap.Snapshot) has no lsblk to do the filtering.

package utils

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// lsblkColumns are the columns internal.Device is unmarshalled from.
const lsblkColumns = "name,MAJ:MIN,MOUNTPOINT,PARTUUID,PARTLABEL,HOTPLUG,MODEL,SERIAL,SIZE,FSTYPE,TYPE,WWN,KNAME,PKNAME,ROTA,PTTYPE"

// lsblk's exit codes when devices are named on the command line: some of them
// could not be listed, or none could (util-linux misc-utils/lsblk.c). stdout
// still carries a complete JSON document for the ones that could.
const (
	lsblkExitSomeOK    = 64
	lsblkExitAllFailed = 32
)

// lsblkListArgs is the flag set both listings share, so that the two halves of
// the device list are unmarshalled from the same shape.
func lsblkListArgs() []string {
	return []string{"-J", "-lpfb", "-no", lsblkColumns}
}

// lsblkNodeArgs lists the whole node except loop devices and everything stacked
// on them.
//
// The RAM disk major is repeated on purpose: lsblk hides /dev/ramN only as long
// as no -e or -I is given, and any explicit exclusion list replaces that default.
// A RAM disk reports type "disk", so dropping it here would turn every /dev/ramN
// with a size into a BlockDevice candidate.
func lsblkNodeArgs() []string {
	exclude := strconv.Itoa(internal.RAMDiskMajor) + "," + strconv.Itoa(internal.LoopDeviceMajor)
	return append([]string{"-e", exclude}, lsblkListArgs()...)
}

// lsblkOwnedLoopArgs lists the given loop devices with their partitions and
// holders.
func lsblkOwnedLoopArgs(owned []string) []string {
	args := append(lsblkListArgs(), "--")
	return append(args, owned...)
}

// lsblkRunner runs lsblk with args. It exists so the listing logic can be tested
// without a host: the real one is runLsblk.
type lsblkRunner func(ctx context.Context, args []string) (stdout []byte, stderr bytes.Buffer, cmdStr string, err error)

func runLsblk(ctx context.Context, args []string) ([]byte, bytes.Buffer, string, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, internal.LSBLKCmd, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.Bytes(), stderr, cmd.String(), err
}

// listBlockDevices is GetBlockDevices with its inputs made explicit: run is the
// lsblk runner, owned the agent's own loop devices.
//
// The command string and stderr it returns cover both invocations, joined, so
// that the line the scanner logs on failure shows what was actually run.
func listBlockDevices(ctx context.Context, run lsblkRunner, unmarshal func([]byte) ([]internal.Device, error), owned []string) ([]internal.Device, string, bytes.Buffer, error) {
	out, stderr, cmdStr, err := run(ctx, lsblkNodeArgs())
	if err != nil {
		return nil, cmdStr, stderr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmdStr, err, stderr.String())
	}

	devices, err := unmarshal(out)
	if err != nil {
		return nil, cmdStr, stderr, fmt.Errorf("unable to unmarshal devices, err: %w", err)
	}

	if len(owned) == 0 {
		return DropForeignLoopDevices(devices, owned), cmdStr, stderr, nil
	}

	ownedOut, ownedStderr, ownedCmdStr, ownedErr := run(ctx, lsblkOwnedLoopArgs(owned))
	cmdStr += "; " + ownedCmdStr
	stderr.Write(ownedStderr.Bytes())
	if err := tolerateVanishedOwnedLoops(ownedErr, ownedStderr.Bytes(), owned); err != nil {
		return nil, cmdStr, stderr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", ownedCmdStr, err, ownedStderr.String())
	}

	var ownedDevices []internal.Device
	// Every owned loop gone between the registry refresh and this call: lsblk
	// has nothing to report and may well have printed no document at all.
	if len(bytes.TrimSpace(ownedOut)) > 0 {
		ownedDevices, err = unmarshal(ownedOut)
		if err != nil {
			return nil, cmdStr, stderr, fmt.Errorf("unable to unmarshal the agent's own loop devices, err: %w", err)
		}
	}

	merged := mergeDeviceLists(devices, ownedDevices)
	return DropForeignLoopDevices(merged, owned), cmdStr, stderr, nil
}

// lsblkVanishedDevice is what lsblk prints for a device named on its command line
// that is not there (any more): the node is gone from /dev, or its sysfs entry is.
var lsblkVanishedDevice = regexp.MustCompile(`^[^:\s]+: (\S+): (not a block device|failed to get sysfs name.*)$`)

// tolerateVanishedOwnedLoops decides whether a failed owned-loop listing is a race
// rather than a failure.
//
// The registry is refreshed at the start of the pass, and a loop device can be
// detached and removed between that and this call — by the agent's own
// LVMVolumeGroup reconciler, or by hand. lsblk then lists the rest, warns about
// the missing one and exits 64 (or 32 when none was left). Failing the pass over
// that would take the node's whole device list, real disks included, down for a
// device that is simply no longer there; the next pass will not ask for it.
//
// Only that case is tolerated: every stderr line has to name one of the requested
// owned loops as missing. Anything else — another exit code, another message —
// is returned, as a failure of the whole-node listing always was.
func tolerateVanishedOwnedLoops(err error, stderr []byte, owned []string) error {
	if err == nil {
		return nil
	}

	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return err
	}
	if code := exitErr.ExitCode(); code != lsblkExitSomeOK && code != lsblkExitAllFailed {
		return err
	}

	requested := make(map[string]struct{}, len(owned))
	for _, dev := range owned {
		requested[dev] = struct{}{}
	}

	vanished := 0
	for _, line := range strings.Split(string(stderr), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		m := lsblkVanishedDevice.FindStringSubmatch(line)
		if m == nil {
			return err
		}
		if _, ok := requested[m[1]]; !ok {
			return err
		}
		vanished++
	}
	// A non-zero exit that says nothing about which device failed is not the race.
	if vanished == 0 {
		return err
	}

	return nil
}

// mergeDeviceLists appends the entries of extra whose KName base does not
// already hold, keeping the order of both.
//
// A KName can legitimately be in both: a device-mapper target with one leg on an
// owned loop and another on a disk is reached from either side. The whole-node
// entry wins — its PKNAME names the non-loop leg — and the second one is dropped
// here, because the discoverer treats two entries under one KName as an unusable
// record and warns about it on every pass.
func mergeDeviceLists(base, extra []internal.Device) []internal.Device {
	if len(extra) == 0 {
		return base
	}

	seen := make(map[string]struct{}, len(base)+len(extra))
	for i := range base {
		seen[base[i].KName] = struct{}{}
	}

	merged := make([]internal.Device, 0, len(base)+len(extra))
	merged = append(merged, base...)
	for _, dev := range extra {
		if _, dup := seen[dev.KName]; dup {
			continue
		}
		seen[dev.KName] = struct{}{}
		merged = append(merged, dev)
	}

	return merged
}

// loopKName matches the kernel name of a loop device and of its partitions,
// capturing the loop itself: /dev/loop3 and /dev/loop3p1 both yield /dev/loop3.
var loopKName = regexp.MustCompile(`^(/dev/loop[0-9]+)(p[0-9]+)?$`)

// LoopOf returns the loop device a kernel name belongs to — the device itself for
// /dev/loopN, its whole loop for a partition /dev/loopNpM — and false for
// anything else. A name without the /dev/ prefix is accepted too.
func LoopOf(kname string) (string, bool) {
	if kname != "" && !strings.HasPrefix(kname, "/dev/") {
		kname = "/dev/" + kname
	}
	m := loopKName.FindStringSubmatch(kname)
	if m == nil {
		return "", false
	}
	return m[1], true
}

// IsForeignLoopName reports whether kname is a loop device, or a partition of
// one, that is not among owned.
func IsForeignLoopName(kname string, owned map[string]struct{}) bool {
	loop, ok := LoopOf(kname)
	if !ok {
		return false
	}
	_, mine := owned[loop]
	return !mine
}

// OwnedLoopSet turns a list of loop devices, such as OwnedLoops returns, into
// the set IsForeignLoopName and DropForeignLoopDevices look names up in.
func OwnedLoopSet(owned []string) map[string]struct{} {
	set := make(map[string]struct{}, len(owned))
	for _, dev := range owned {
		if loop, ok := LoopOf(dev); ok {
			set[loop] = struct{}{}
		}
	}
	return set
}

// DropForeignLoopDevices removes from devices every loop device the agent does
// not own and everything that leads to one through PkName: its partitions, a
// device-mapper target on it, a partition of that target.
//
// The chain is followed by name as well as through the list, because the loop
// itself is normally absent — lsblk -e already left it out — while a descendant
// that got through anyway still names it as its parent. Without this such a
// descendant is an orphan to the discoverer, which warns about it on every pass,
// and, worse, a partition on a guest's disk passes the type check and becomes a
// BlockDevice candidate.
//
// The relative order of the survivors is preserved.
func DropForeignLoopDevices(devices []internal.Device, owned []string) []internal.Device {
	if len(devices) == 0 {
		return devices
	}

	ownedSet := OwnedLoopSet(owned)

	byKName := make(map[string]int, len(devices))
	for i := range devices {
		if devices[i].KName != "" {
			if _, dup := byKName[devices[i].KName]; !dup {
				byKName[devices[i].KName] = i
			}
		}
	}

	// verdict memoises the decision per entry, so a long chain of partitions and
	// holders is walked once rather than once per member.
	const (
		unknown = iota
		keep
		drop
	)
	verdict := make([]uint8, len(devices))

	isForeignEntry := func(dev *internal.Device) bool {
		if IsForeignLoopName(dev.KName, ownedSet) {
			return true
		}
		// A loop whose kernel name does not look like one is judged by the name it
		// has; one the registry does not know is not ours.
		_, mine := ownedSet[dev.KName]
		return dev.Type == internal.LoopDeviceType && !mine
	}

	decide := func(start int) uint8 {
		path := make([]int, 0, 4)
		result := uint8(keep)
		cur := start
		for steps := 0; steps <= len(devices); steps++ {
			if verdict[cur] != unknown {
				result = verdict[cur]
				break
			}
			path = append(path, cur)
			dev := &devices[cur]
			if isForeignEntry(dev) {
				result = drop
				break
			}
			parent := dev.PkName
			if parent == "" {
				break
			}
			if IsForeignLoopName(parent, ownedSet) {
				result = drop
				break
			}
			next, ok := byKName[parent]
			// An absent parent ends the walk: an orphan of anything but a foreign
			// loop is the discoverer's business, not this filter's.
			if !ok || next == cur {
				break
			}
			cur = next
		}
		for _, i := range path {
			verdict[i] = result
		}
		return result
	}

	kept := make([]internal.Device, 0, len(devices))
	for i := range devices {
		if decide(i) == keep {
			kept = append(kept, devices[i])
		}
	}

	return kept
}
