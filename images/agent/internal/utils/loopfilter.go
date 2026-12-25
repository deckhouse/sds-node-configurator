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

// This file answers a question every single LVM command has to ask: which loop
// devices on this node are ours?
//
// internal.LVMGlobalFilter rejects /dev/loop* because on a hypervisor a loop
// device is a virtual machine's disk and the LVM inside it is the guest's. The
// agent's own file-backed devices (spec.fileDevices) are loop devices too, so
// they have to be exempted by name — and the exemption has to be exact, because
// the guest's disk is very likely the neighbouring minor.
//
// The set is kept in process memory rather than resolved per invocation. Asking
// losetup on every LVM command would double the number of times the agent enters
// PID 1's namespace, and the agent runs several LVM commands per second per node.
// It stays truthful through two paths that between them cover every way the set
// can change:
//
//   - the commands that change it say so. SetupLoopDevice registers what it just
//     attached and DetachLoopDevice forgets it, both inside the Commands
//     implementation, so the very next LVM command in the same code path — the
//     pvcreate on a loop that was created three lines earlier — already sees it.
//     Nothing at the call sites has to remember to do this.
//   - the scanner reconciles the whole set once per cache fill (RefreshOwnedLoops),
//     which is what covers the cases no in-process bookkeeping can: loops attached
//     by a previous incarnation of the agent before a restart, and an operator
//     attaching a managed backing file by hand.

package utils

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// ownedLoops is the process-wide registry. Package-level state, deliberately: the
// LVM filter is assembled deep inside lvmStaticExtendedArgs, which every one of
// the ~30 command wrappers calls and none of them has a reason to know about loop
// ownership.
var ownedLoops = struct {
	mu      sync.RWMutex
	devices map[string]struct{}
	// forgotten is when each device last left the set through ForgetOwnedLoop.
	// Only IsForeignLoopEvent reads it; see recentlyForgottenLoopGrace.
	forgotten map[string]time.Time
	// listings is how many RefreshOwnedLoops are between starting to list the
	// loops and storing the result. While there is one, every change of the set is
	// kept in changes, by its number: the listing may have been taken before it.
	listings int
	seq      uint64
	changes  map[string]loopChange
	// applied is the seq at the start of the newest listing stored.
	applied uint64
}{devices: make(map[string]struct{}), forgotten: make(map[string]time.Time), changes: make(map[string]loopChange)}

type loopChange struct {
	seq   uint64
	owned bool
}

// recordLoopChange is called with ownedLoops.mu held.
func recordLoopChange(loopDev string, owned bool) {
	ownedLoops.seq++
	if ownedLoops.listings > 0 {
		ownedLoops.changes[loopDev] = loopChange{seq: ownedLoops.seq, owned: owned}
	}
}

func beginLoopListing() uint64 {
	ownedLoops.mu.Lock()
	defer ownedLoops.mu.Unlock()
	ownedLoops.listings++
	// A number of its own, so that of two listings the older one can be told.
	ownedLoops.seq++
	return ownedLoops.seq
}

func endLoopListing() {
	ownedLoops.mu.Lock()
	defer ownedLoops.mu.Unlock()
	ownedLoops.listings--
	if ownedLoops.listings == 0 {
		clear(ownedLoops.changes)
	}
}

// storeLoopListing replaces the set with a listing started at since, corrected by
// what the agent attached and detached meanwhile. A listing older than the one
// already stored is dropped.
func storeLoopListing(fresh map[string]struct{}, since uint64) (previous, current int) {
	ownedLoops.mu.Lock()
	defer ownedLoops.mu.Unlock()

	previous = len(ownedLoops.devices)
	if since < ownedLoops.applied {
		return previous, previous
	}
	for dev, change := range ownedLoops.changes {
		if change.seq <= since {
			continue
		}
		if change.owned {
			fresh[dev] = struct{}{}
		} else {
			delete(fresh, dev)
		}
	}
	ownedLoops.applied = since
	ownedLoops.devices = fresh
	return previous, len(fresh)
}

// recentlyForgottenLoopGrace is how long a detached loop still counts as the
// agent's own for the purpose of udev events, never for the LVM filter.
//
// DetachLoopDevice forgets the loop as soon as `losetup -d` returns, and the
// event that detach produces (a `change` from the kernel clearing the device,
// relayed by udevd) arrives after that, when the loop's sysfs attributes are
// already gone too. Without the grace the agent's own detach would be classified
// as a stranger's and would not start a pass; the periodic rescan would still
// catch it, but up to RescanInterval later. A minute is far longer than udevd
// takes to relay an event, and the cost of being wrong in this direction is one
// extra pass if the kernel hands the same minor to someone else meanwhile.
const recentlyForgottenLoopGrace = time.Minute

// loopEventNow is the clock of the grace above, a variable for tests.
var loopEventNow = time.Now

// RememberOwnedLoop records a loop device as this agent's, so LVM commands stop
// filtering it out. Called by SetupLoopDevice for a managed backing file; safe to
// call for a device already known.
func RememberOwnedLoop(loopDev string) {
	if loopDev == "" {
		return
	}
	ownedLoops.mu.Lock()
	defer ownedLoops.mu.Unlock()
	ownedLoops.devices[loopDev] = struct{}{}
	recordLoopChange(loopDev, true)
}

// RememberLoopIfManaged registers loopDev only when backingPath is a file this agent
// named itself, and is what SetupLoopDevice and FindLoopDeviceByFile call.
//
// A function rather than an inline condition at those two call sites because it is
// the whole ownership decision for the LVM filter: get it wrong in the permissive
// direction and a virtual machine's disk becomes visible to lvm again; get it wrong
// in the strict direction and the agent hides its own file-backed Volume Group from
// itself. Both call sites pass a path the agent is about to attach or has just found,
// never an arbitrary one.
func RememberLoopIfManaged(backingPath, loopDev string) {
	// The empty LVG name matches any managed basename: the question here is "did this
	// agent create the file", not "for which LVMVolumeGroup".
	if loopDev == "" || !IsManagedFileDevicePath(backingPath, "") {
		return
	}
	RememberOwnedLoop(loopDev)
}

// ForgetOwnedLoop drops a loop device from the registry, called when it is
// detached. Keeping a detached minor in the set would exempt whatever the kernel
// hands that number to next — quite possibly a virtual machine's disk.
func ForgetOwnedLoop(loopDev string) {
	if loopDev == "" {
		return
	}
	now := loopEventNow()
	ownedLoops.mu.Lock()
	defer ownedLoops.mu.Unlock()
	delete(ownedLoops.devices, loopDev)
	recordLoopChange(loopDev, false)
	for dev, at := range ownedLoops.forgotten {
		if now.Sub(at) > recentlyForgottenLoopGrace {
			delete(ownedLoops.forgotten, dev)
		}
	}
	ownedLoops.forgotten[loopDev] = now
}

// IsOwnedLoop reports whether loopDev (a /dev/loopN path, as losetup prints it)
// is in the registry right now.
func IsOwnedLoop(loopDev string) bool {
	ownedLoops.mu.RLock()
	defer ownedLoops.mu.RUnlock()
	_, ok := ownedLoops.devices[loopDev]
	return ok
}

func wasRecentlyOwnedLoop(loopDev string) bool {
	now := loopEventNow()
	ownedLoops.mu.RLock()
	defer ownedLoops.mu.RUnlock()
	at, ok := ownedLoops.forgotten[loopDev]
	return ok && now.Sub(at) <= recentlyForgottenLoopGrace
}

// loopDeviceName matches a loop disk (loop12) and a partition of one (loop12p1).
var loopDeviceName = regexp.MustCompile(`^loop([0-9]+)(p[0-9]+)?$`)

// loopMajor is internal.LoopDeviceMajor as udev reports it. Partitions of a loop
// are allocated from the extended range (259, blkext) once the loop's own minors
// run out, so the major cannot identify them; the name does.
var loopMajor = strconv.Itoa(internal.LoopDeviceMajor)

// IsForeignLoopEvent reports whether a udev event of the block subsystem is about
// a loop device, or a partition of one, that is not this agent's — the events the
// scanner does not start a pass for.
//
// On a node where containerd mounts image layers through the erofs snapshotter
// every layer is a loop device: thousands of them, and every container start or
// stop is a burst of add/change/remove events. None of them can change what a pass
// produces — internal.LVMGlobalFilter hides foreign loops from lvm and loop devices
// never become BlockDevices — yet each one used to re-arm the debounce and run a
// full pass, keeping the agent at the throttle rate and up to a core of CPU.
//
// The decision errs towards "not foreign", because that only costs a pass, while
// the other mistake silently stops the agent noticing its own spec.fileDevices
// being attached, extended (SetLoopCapacity emits `change`) or detached:
//
//   - anything that is not a loop disk or a loop partition is not foreign;
//   - a loop (for a partition, its parent) in the registry, or forgotten by
//     DetachLoopDevice within recentlyForgottenLoopGrace, is the agent's;
//   - otherwise, for every action except `remove`, the backing file in sysfs
//     decides: a file this agent named (IsManagedFileDevicePath, " (deleted)"
//     marker stripped like everywhere else) is the agent's. This is what covers
//     an attach whose event beats SetupLoopDevice's registration, and loops left
//     by a previous incarnation of the agent before the first RefreshOwnedLoops.
//     No backing file means an unbound loop: foreign. Any other read error: not
//     foreign;
//   - a `remove` has no sysfs left to ask, so the registry alone decides.
func IsForeignLoopEvent(action string, env map[string]string) bool {
	disk, ok := loopDiskOfEvent(env)
	if !ok {
		return false
	}

	dev := "/dev/" + disk
	if IsOwnedLoop(dev) || wasRecentlyOwnedLoop(dev) {
		return false
	}
	if action == "remove" {
		return true
	}

	owned, err := loopBackedByManagedFile(disk)
	if err != nil {
		return false
	}
	return !owned
}

// loopDiskOfEvent returns the loop disk ("loop12") an event is about, the parent
// one for a partition, and false for an event about anything else.
func loopDiskOfEvent(env map[string]string) (string, bool) {
	name := strings.TrimPrefix(env["DEVNAME"], "/dev/")
	if name == "" {
		name = path.Base(env["DEVPATH"])
	}

	m := loopDeviceName.FindStringSubmatch(name)
	if m == nil {
		return "", false
	}
	isPartition := m[2] != ""
	if !isPartition {
		if major, set := env["MAJOR"]; set && major != loopMajor {
			return "", false
		}
	}
	return "loop" + m[1], true
}

// loopBackedByManagedFile reads /sys/block/<disk>/loop/backing_file, which exists
// only while the loop is bound to a file.
func loopBackedByManagedFile(disk string) (bool, error) {
	data, err := os.ReadFile(filepath.Join(sysBlockPath, disk, "loop", "backing_file"))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	backing := parseBackingFile(string(data))
	return IsManagedFileDevicePath(backing.Path, ""), nil
}

// OwnedLoops returns the registry's contents, sorted so that the filter string
// built from it is stable across invocations. A changing filter would make the
// command line in the log different every time for no reason, and the commands
// the agent runs are compared by eye across scans more often than anything else
// here.
func OwnedLoops() []string {
	ownedLoops.mu.RLock()
	defer ownedLoops.mu.RUnlock()

	out := make([]string, 0, len(ownedLoops.devices))
	for dev := range ownedLoops.devices {
		out = append(out, dev)
	}
	slices.Sort(out)

	return out
}

// LVMGlobalFilterForOwnedLoops is the filter every LVM command the agent runs
// carries: this agent's own loop devices accepted; multipath maps that cannot be read
// and the devices this cluster published to workloads rejected by name;
// foreign storage layers rejected by prefix.
func LVMGlobalFilterForOwnedLoops() string {
	unreadable := UnreadableMultipathDevices()
	published := PublishedDevices().RejectPaths()
	rejects := make([]string, 0, len(unreadable)+len(published))
	rejects = append(rejects, unreadable...)
	rejects = append(rejects, published...)
	return internal.LVMGlobalFilterFor(OwnedLoops(), rejects)
}

// RefreshOwnedLoops rebuilds the registry from the node's actual loop devices,
// keeping the ones whose backing file this agent named (IsManagedFileDevicePath).
//
// It replaces the set rather than adding to it, which is the point: a loop the
// agent attached, then detached outside this process, has to leave. What the agent
// itself attaches or detaches while the loops are being listed is newer than the
// listing and stays as it is (storeLoopListing). Failure leaves
// the previous set in place and is reported — an empty set on a transient losetup
// failure would hide the node's own file-backed Volume Groups from the very scan
// that is about to decide whether they still exist.
func RefreshOwnedLoops(ctx context.Context, log logger.Logger, commands Commands, cmdTimeout time.Duration) error {
	type listing struct {
		cmd     string
		entries []internal.LoopDeviceEntry
	}
	since := beginLoopListing()
	defer endLoopListing()
	res, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (listing, error) {
		cmd, entries, err := commands.ListLoopDevices(ctx)
		return listing{cmd: cmd, entries: entries}, err
	})
	log.Trace(res.cmd)
	if err != nil {
		return fmt.Errorf("unable to list the node's loop devices, keeping the %d already known: %w", len(OwnedLoops()), err)
	}

	fresh := make(map[string]struct{}, len(res.entries))
	for _, entry := range res.entries {
		if entry.Device == "" || entry.Backing.Path == "" {
			continue
		}
		// The empty LVG name matches any managed basename: this is asking "did this
		// agent create the file", not "does it belong to a particular LVMVolumeGroup".
		// A deleted backing file still identifies its owner — the loop is live and its
		// PV is still in a Volume Group, so hiding it now would drop that group from
		// the cache.
		if !IsManagedFileDevicePath(entry.Backing.Path, "") {
			continue
		}
		fresh[entry.Device] = struct{}{}
	}

	previous, current := storeLoopListing(fresh, since)
	if previous != current {
		log.Debug(fmt.Sprintf("the agent's own loop devices: %s (was %d, now %d)",
			strings.Join(OwnedLoops(), ", "), previous, current))
	}

	return nil
}
