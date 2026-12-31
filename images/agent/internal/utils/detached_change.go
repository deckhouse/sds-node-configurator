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
	"errors"
	"fmt"
	"os/exec"
	"slices"
	"sync"
	"time"
)

// defaultChangeDeadline bounds the LVM commands of a Commands made without a
// deadline of its own.
const defaultChangeDeadline = 30 * time.Second

// ErrLVMChangePending is returned for a Volume Group or a device whose previous
// change did not finish in time, until its outcome is known.
var ErrLVMChangePending = errors.New("a previous LVM command did not finish in time")

// An LVM command that changes something reads the labels of the devices first, like a
// scan, and blocks on a dead one just the same. At its deadline it is left running for
// the reasons given in detached_scan.go, and for one more: killed between two writes,
// it leaves the Volume Group half changed.
//
// An abandoned command can still do its work at any moment, so nothing else is changed
// in the same Volume Group or on the same device until it exits and a scan that began
// after that has filled the cache: decisions are taken from the cache, and the one
// filled earlier does not have the outcome.
var lvmChanges = changeRegistry{pending: make(map[string]*pendingChange), activity: make(map[string]changeActivity), current: &LVMChangeSnapshot{}}

type changeRegistry struct {
	mu       sync.Mutex
	pending  map[string]*pendingChange
	activity map[string]changeActivity
	current  *LVMChangeSnapshot
}

// Unlike pending, activity also covers commands within their deadline. It only
// tells observers whether the latest scan can be trusted, never blocks a command.
type changeActivity struct {
	running  int
	lastExit time.Time
}

// A later scan can clear busy keys while an older scan waits for the API.
// Only readers of older snapshots keep the intervening batches alive: the
// registry points at the tail and has no reference back to old keys.
type LVMChangeSnapshot struct {
	cleared []string
	next    *LVMChangeSnapshot
}

func SnapshotLVMChanges() (*LVMChangeSnapshot, map[string]bool) {
	lvmChanges.mu.Lock()
	defer lvmChanges.mu.Unlock()
	return lvmChanges.current, lvmChanges.busyKeys()
}

func (s *LVMChangeSnapshot) ChangedKeys() map[string]bool {
	lvmChanges.mu.Lock()
	defer lvmChanges.mu.Unlock()
	keys := lvmChanges.busyKeys()
	for ; s != nil; s = s.next {
		for _, key := range s.cleared {
			keys[key] = true
		}
	}
	return keys
}

func (r *changeRegistry) busyKeys() map[string]bool {
	keys := make(map[string]bool, len(r.activity))
	for key := range r.activity {
		keys[key] = true
	}
	for key := range r.pending {
		keys[key] = true
	}
	return keys
}

type pendingChange struct {
	running  map[*lvmChange]struct{}
	command  string
	finished time.Time
}

type lvmChange struct {
	started   time.Time
	command   string
	keys      []string
	exited    bool
	abandoned bool
}

// runChange runs cmd within the deadline of c, or of ctx if it is sooner. keys are the
// Volume Group and the devices the command changes.
func (c commands) runChange(ctx context.Context, cmd *exec.Cmd, keys ...string) (stdout, stderr bytes.Buffer, err error) {
	deadline := c.deadline
	if deadline <= 0 {
		deadline = defaultChangeDeadline
	}
	ctx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	return runChangeDetached(ctx, cmd, lvmSubcommand(cmd), keys, nil)
}

// release belongs to the invocation, not the VG barrier. A pool lock can
// be released after Wait, without waiting for a scan that may need the pool.
func runChangeDetached(ctx context.Context, cmd *exec.Cmd, command string, keys []string, release func()) (stdout, stderr bytes.Buffer, err error) {
	out := &scanOutcome{}
	cmd.Stdout = &out.stdout
	cmd.Stderr = &out.stderr
	change := &lvmChange{command: command, keys: keys}
	if err := lvmChanges.start(ctx, cmd, change); err != nil {
		if release != nil {
			release()
			return stdout, stderr, fmt.Errorf("%w: %w", ErrCommandNotStarted, err)
		}
		return stdout, stderr, err
	}

	done := make(chan struct{})
	go func() {
		out.err = cmd.Wait()
		if release == nil {
			// Publish Succeeded before a confirming scan can clear pending.
			close(done)
		}
		lvmChanges.exit(change)
		if release != nil {
			release()
			close(done)
		}
	}()

	select {
	case <-done:
	case <-ctx.Done():
		if lvmChanges.abandon(change) {
			pending := &PendingChangeError{command: command, done: done, outcome: out}
			if release != nil {
				return stdout, stderr, errors.Join(pending, ctx.Err())
			}
			return stdout, stderr, pending
		}
		<-done
	}
	return out.stdout, out.stderr, out.err
}

// start checks the keys and starts cmd in one step: otherwise another command on them
// could be abandoned in between, and cmd would run after it on what was read before it.
func (r *changeRegistry) start(ctx context.Context, cmd *exec.Cmd, change *lvmChange) error {
	keys := change.keys
	r.mu.Lock()
	defer r.mu.Unlock()

	if err := r.check(keys); err != nil {
		return err
	}
	// Once started, the command is not stopped any more.
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, key := range keys {
		a := r.activity[key]
		a.running++
		r.activity[key] = a
	}
	change.started = time.Now()
	if err := cmd.Start(); err != nil {
		for _, key := range keys {
			a := r.activity[key]
			a.running--
			if a.running == 0 && a.lastExit.IsZero() {
				delete(r.activity, key)
			} else {
				r.activity[key] = a
			}
		}
		return err
	}
	return nil
}

// check is called with mu held.
func (r *changeRegistry) check(keys []string) error {
	var earliest *lvmChange
	var completed *pendingChange
	for _, key := range keys {
		if p, ok := r.pending[key]; ok {
			completed = p
			for change := range p.running {
				if earliest == nil || change.started.Before(earliest.started) {
					earliest = change
				}
			}
		}
	}
	if earliest != nil {
		return pendingError(earliest.command)
	}
	if completed != nil {
		return pendingError(completed.command)
	}
	return nil
}

// abandon returns false if the command has exited after all.
func (r *changeRegistry) abandon(change *lvmChange) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if change.exited {
		return false
	}
	change.abandoned = true
	for _, key := range change.keys {
		p := r.pending[key]
		if p == nil {
			p = &pendingChange{running: make(map[*lvmChange]struct{})}
			r.pending[key] = p
		}
		p.running[change] = struct{}{}
		p.command = change.command
	}
	return true
}

func (r *changeRegistry) exit(change *lvmChange) {
	r.mu.Lock()
	defer r.mu.Unlock()

	change.exited = true
	for _, key := range change.keys {
		if a, ok := r.activity[key]; ok {
			a.running--
			a.lastExit = time.Now()
			r.activity[key] = a
		}
	}
	if !change.abandoned {
		return
	}
	for _, key := range change.keys {
		delete(r.pending[key].running, change)
		r.pending[key].finished = time.Now()
	}
}

// LVMChangePending returns ErrLVMChangePending if the outcome of a change of any of
// the Volume Groups or devices is not known yet.
func LVMChangePending(keys ...string) error {
	lvmChanges.mu.Lock()
	defer lvmChanges.mu.Unlock()

	return lvmChanges.check(keys)
}

// pendingError gets into statuses, so it has nothing that changes between attempts.
func pendingError(command string) error {
	return &PendingChangeError{command: command}
}

// PendingChangeError is an ErrLVMChangePending that names the command.
type PendingChangeError struct {
	command string
	// Set for the command itself, not for the ones refused because of it.
	done    <-chan struct{}
	outcome *scanOutcome
}

// Succeeded says whether the command has done its work since. It is false while the
// command runs and for a command that was not started.
func (e *PendingChangeError) Succeeded() bool {
	if e.done == nil {
		return false
	}
	select {
	case <-e.done:
		return e.outcome.err == nil
	default:
		return false
	}
}

func (e *PendingChangeError) Error() string {
	return fmt.Sprintf("%s: %s is left to end by itself, and nothing is changed until LVM is read again after it", ErrLVMChangePending, e.command)
}

func (e *PendingChangeError) Unwrap() error { return ErrLVMChangePending }

// ConfirmLVMRead says that the cache is filled by a scan that began at started, so the
// outcome of every change that had ended by then is in it.
func ConfirmLVMRead(started time.Time) {
	lvmChanges.mu.Lock()
	defer lvmChanges.mu.Unlock()

	current := lvmChanges.current
	for key, a := range lvmChanges.activity {
		if a.running == 0 && a.lastExit.Before(started) {
			current.cleared = append(current.cleared, key)
			delete(lvmChanges.activity, key)
		}
	}
	for key, p := range lvmChanges.pending {
		if len(p.running) == 0 && p.finished.Before(started) {
			current.cleared = append(current.cleared, key)
			delete(lvmChanges.pending, key)
		}
	}
	if len(current.cleared) != 0 {
		current.next = &LVMChangeSnapshot{}
		lvmChanges.current = current.next
	}
}

// LVMChangeCommands are the subcommands ChangeOutstanding is asked about.
var LVMChangeCommands = []string{
	"lvchange", "lvconvert", "lvcreate", "lvextend", "lvremove", "pvcreate", "pvremove", "pvresize",
	"vgchange", "vgcreate", "vgextend", "vgreduce", "vgremove",
}

// ChangeOutstanding is ScanOutstanding for the commands that change something.
func ChangeOutstanding(command string) bool {
	lvmChanges.mu.Lock()
	defer lvmChanges.mu.Unlock()

	for _, p := range lvmChanges.pending {
		for change := range p.running {
			if change.command == command {
				return true
			}
		}
	}
	return false
}

func lvmSubcommand(cmd *exec.Cmd) string {
	for _, arg := range cmd.Args {
		if slices.Contains(LVMChangeCommands, arg) {
			return arg
		}
	}
	return "lvm"
}
