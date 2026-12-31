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

// This file runs the lvm scans — pvs, vgs, lvs over every device on the node —
// so that a deadline abandons the scan instead of killing it.
//
// A scan that outlives its deadline is a scan that blocked in the kernel on a
// device it should not have opened: a multipath map with no usable path, where a
// read does not fail but waits. The filter in multipathfilter.go keeps lvm away
// from the maps it can name; this is for the one it could not, and for whatever
// else a node may hold that behaves the same way.
//
// Killing such a scan does not end it. lvm reads devices through libaio, the
// wait is in io_getevents, and SIGKILL moves the process from that
// interruptible sleep into exit_aio, where it waits for the in-flight request
// uninterruptibly: a D-state process that no signal removes, with the device
// still open. Measured on a SAN stand: four lvm processes in exit_aio for three
// days and eighteen hours. Left alone, the same scan sleeps in S, still holding
// the device open, but it goes away the moment the map is dealt with —
// `dmsetup message <map> 0 fail_if_no_path` returns EIO to it — and a node
// reboot stops being the only cure.
//
// Abandoning also means not starting another. Each pass would otherwise add a
// scan to the pile, and each one would open the same device. One outstanding
// scan per command is the cap: the next pass reports that the previous scan is
// still running and does not run its own.

package utils

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
)

// ErrScanStillRunning is returned when a scan of the same kind, abandoned by an
// earlier deadline, has not finished yet.
var ErrScanStillRunning = errors.New("the previous scan is still running")

// ErrCommandStillRunning reports an earlier invocation that still owns its key.
var ErrCommandStillRunning = errors.New("the previous command is still running")

// ErrCommandNotStarted marks the error of a command whose process could not be
// started: it ran nothing.
var ErrCommandNotStarted = errors.New("the command did not start")

var outstandingScans struct {
	mu      sync.Mutex
	started map[string]*outstandingEntry
	// observer learns the moment a whole-node scan is abandoned by its waiting
	// deadline and the moment such an abandoned scan exits. It is called with mu
	// held, so the two calls for one process cannot arrive out of order.
	observer func(command string, abandoned bool)
}

// outstandingEntry is one claim of a key. A pointer identifies the claim, so the
// waiter that leaves at its deadline marks its own process and not a later one
// that took the key after the first exited.
type outstandingEntry struct {
	since time.Time
	done  chan struct{}
	// abandoned is set when the caller stopped waiting while the process ran.
	abandoned bool
}

// SetAbandonedScanObserver installs the function told when a pvs, vgs or lvs
// scan is abandoned by its deadline (true) and when an abandoned scan exits
// (false). A scan that is merely slow, or a scan whose caller had no deadline,
// is never reported: the observer exists for the scan nobody waits for anymore,
// which is the one that holds a device without anyone noticing.
//
// As it is installed, the observer is told the state of each of the three
// scans, which publishes their series from the start. It is the only one told
// the state, and is told under the lock that orders the abandonments and the
// exits: a state read without that lock and written after it could overwrite
// an abandonment reported in between.
func SetAbandonedScanObserver(observer func(command string, abandoned bool)) {
	outstandingScans.mu.Lock()
	defer outstandingScans.mu.Unlock()

	outstandingScans.observer = observer
	if observer == nil {
		return
	}
	for _, command := range []string{"pvs", "vgs", "lvs"} {
		entry, running := outstandingScans.started[command]
		observer(command, running && entry.abandoned)
	}
}

type scanOutcome struct {
	stdout bytes.Buffer
	stderr bytes.Buffer
	err    error
}

// runScanDetached starts cmd and waits for it until ctx ends. When the process
// finishes first its output and exit status are returned as cmd.Run would
// return them. When ctx ends first the call returns ctx.Err() and leaves the
// process to finish on its own: it is never signalled, its exit is reaped by the
// goroutine that waits for it, and until then no other scan under the same key
// is started.
//
// cmd must come from exec.Command, not exec.CommandContext, or the context would
// kill the process behind this function's back.
func runScanDetached(ctx context.Context, key string, cmd *exec.Cmd) (stdout, stderr bytes.Buffer, err error) {
	return runCommandDetached(ctx, key, cmd, logger.NewNop(), nil)
}

// runCommandDetached is the process executor of the scans (runScanDetached) and
// of the LVM commands started through runLVMCommand. LVM commands started with
// cmd.Run() do not go through it, and have neither its deadline nor its account
// of the processes left running. Deadlines stop waiting without signalling the
// process. A key remains occupied until Wait reaps the process, including after
// the caller has returned. The caller must construct cmd with exec.Command so
// cancellation cannot kill it.
func runCommandDetached(ctx context.Context, key string, cmd *exec.Cmd, log logger.Logger, metrics *monitoring.Metrics) (stdout, stderr bytes.Buffer, err error) {
	if err := ctx.Err(); err != nil {
		return stdout, stderr, err
	}
	entry, err := claimEntry(key)
	if err != nil {
		return stdout, stderr, err
	}
	command, target, nonScan := strings.Cut(key, ":")
	observed := nonScan && metrics != nil
	if observed {
		metrics.LVMCommandsOutstanding(command).Inc()
	}
	release := func() {
		if observed {
			metrics.LVMCommandsOutstanding(command).Dec()
		}
		releaseEntry(key, entry)
	}
	if nonScan && slices.Contains(LVMChangeCommands, command) {
		vg, _, _ := strings.Cut(target, "/")
		stdout, stderr, err = runChangeDetached(ctx, cmd, command, []string{vg}, release)
		if errors.Is(err, ErrLVMChangePending) && !errors.Is(err, ErrCommandNotStarted) && log.Logger != nil {
			log.Warn(fmt.Sprintf("LVM command %s exceeded its waiting context; waiting for exit and a fresh scan: %v", key, ctx.Err()))
		}
		return stdout, stderr, err
	}
	out := &scanOutcome{}
	cmd.Stdout = &out.stdout
	cmd.Stderr = &out.stderr
	if err := cmd.Start(); err != nil {
		release()
		return stdout, stderr, fmt.Errorf("%w: %w", ErrCommandNotStarted, err)
	}
	done := make(chan *scanOutcome, 1)
	go func() {
		out.err = cmd.Wait()
		release()
		done <- out
	}()
	select {
	case res := <-done:
		return res.stdout, res.stderr, res.err
	case <-ctx.Done():
		if !nonScan {
			markAbandoned(key, entry)
		}
		if nonScan && log.Logger != nil {
			log.Warn(fmt.Sprintf("LVM command %s exceeded its waiting context; leaving the process running and its key occupied until it exits: %v", key, ctx.Err()))
		}
		return stdout, stderr, ctx.Err()
	}
}

// OutstandingCommands reports every running detached command and its start time,
// including whole-node scans and commands whose callers stopped waiting.
func OutstandingCommands() map[string]time.Time {
	outstandingScans.mu.Lock()
	defer outstandingScans.mu.Unlock()

	out := make(map[string]time.Time, len(outstandingScans.started))
	for key, entry := range outstandingScans.started {
		out[key] = entry.since
	}

	return out
}

// CommandDone returns the completion signal of the current command under key,
// or nil when there is none. The signal belongs to that invocation even if the
// key is reused. A deadline does not close it: the process must finish first.
func CommandDone(key string) <-chan struct{} {
	outstandingScans.mu.Lock()
	defer outstandingScans.mu.Unlock()
	if entry := outstandingScans.started[key]; entry != nil {
		return entry.done
	}
	return nil
}

// OutstandingScans retains the whole-node scan keys used by the scanner.
func OutstandingScans() map[string]time.Time {
	out := OutstandingCommands()
	for key := range out {
		if key != "pvs" && key != "vgs" && key != "lvs" {
			delete(out, key)
		}
	}
	return out
}

func claimEntry(key string) (*outstandingEntry, error) {
	outstandingScans.mu.Lock()
	defer outstandingScans.mu.Unlock()

	if outstandingScans.started == nil {
		outstandingScans.started = make(map[string]*outstandingEntry)
	}
	if entry, running := outstandingScans.started[key]; running {
		return nil, fmt.Errorf("%w: %s started %s ago and was abandoned by its deadline; it holds whatever device it blocked on until that device is dealt with",
			outstandingError(key), key, time.Since(entry.since).Round(time.Second))
	}
	entry := &outstandingEntry{since: time.Now(), done: make(chan struct{})}
	outstandingScans.started[key] = entry

	return entry, nil
}

// releaseEntry frees the key held by entry and, when entry was abandoned, tells
// the observer that the abandoned scan is gone.
func releaseEntry(key string, entry *outstandingEntry) {
	outstandingScans.mu.Lock()
	defer outstandingScans.mu.Unlock()

	if outstandingScans.started[key] == entry {
		delete(outstandingScans.started, key)
	}
	if entry.done != nil {
		close(entry.done)
		entry.done = nil
	}
	if entry.abandoned && outstandingScans.observer != nil {
		outstandingScans.observer(key, false)
	}
}

// markAbandoned records that the caller of entry left at its deadline. A process
// that exited in the meantime has already released its key and is not marked:
// nothing is left running for the observer to report.
func markAbandoned(key string, entry *outstandingEntry) {
	outstandingScans.mu.Lock()
	defer outstandingScans.mu.Unlock()

	if outstandingScans.started[key] != entry {
		return
	}
	entry.abandoned = true
	if outstandingScans.observer != nil {
		outstandingScans.observer(key, true)
	}
}

func outstandingError(key string) error {
	if strings.Contains(key, ":") {
		return ErrCommandStillRunning
	}
	return ErrScanStillRunning
}

// LVCommandInFlight matches every operation for this exact VG/LV pair. A timed
// out command keeps its key until the process exits, even after its caller left.
func LVCommandInFlight(outstanding map[string]time.Time, vgName, lvName string) bool {
	for key := range outstanding {
		_, target, ok := strings.Cut(key, ":")
		if ok && target == vgName+"/"+lvName {
			return true
		}
	}
	return false
}

func ScanOutstanding(command string) bool {
	outstandingScans.mu.Lock()
	defer outstandingScans.mu.Unlock()
	for key, entry := range outstandingScans.started {
		if entry.abandoned && (key == command || strings.HasPrefix(key, command+" ")) {
			return true
		}
	}
	return false
}
