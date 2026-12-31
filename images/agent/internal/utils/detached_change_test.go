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
	"context"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEarliestUnfinishedChange(t *testing.T) {
	r := changeRegistry{pending: make(map[string]*pendingChange)}
	first := &lvmChange{command: "lvremove", keys: []string{"vg"}, started: time.Unix(1, 0)}
	second := &lvmChange{command: "lvcreate", keys: []string{"vg"}, started: time.Unix(2, 0)}
	r.abandon(first)
	r.abandon(second)
	require.ErrorContains(t, r.check(first.keys), "lvremove")
	r.exit(first)
	require.ErrorContains(t, r.check(first.keys), "lvcreate")
}

func TestRunChangeReturnsWhatTheProcessWrote(t *testing.T) {
	c := commands{deadline: time.Minute}
	cmd := exec.Command("/usr/bin/env", "sh", "-c", "echo out; echo err >&2; exit 5")
	stdout, stderr, err := c.runChange(context.Background(), cmd, t.Name())

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	assert.Equal(t, 5, exitErr.ExitCode())
	assert.Equal(t, "out\n", stdout.String())
	assert.Equal(t, "err\n", stderr.String())
	assert.NoError(t, LVMChangePending(t.Name()), "a command that ended in time holds nothing")
}

func TestChangeWithinDeadlineNeedsAFreshScanForReporting(t *testing.T) {
	key := t.Name()
	before, _ := SnapshotLVMChanges()
	cmd := exec.Command("/usr/bin/env", "true")
	require.NoError(t, lvmChanges.start(t.Context(), cmd, &lvmChange{keys: []string{key}}))
	started := time.Now()
	ConfirmLVMRead(started)
	assert.True(t, before.ChangedKeys()[key])
	assert.NoError(t, LVMChangePending(key))
	require.NoError(t, cmd.Wait())
	lvmChanges.exit(&lvmChange{keys: []string{key}})
	ConfirmLVMRead(started)
	assert.True(t, before.ChangedKeys()[key])
	ConfirmLVMRead(time.Now())
	after, busy := SnapshotLVMChanges()
	assert.False(t, busy[key])
	assert.False(t, after.ChangedKeys()[key])
	assert.True(t, before.ChangedKeys()[key], "older readers must still see the change")
	finish, confirm := AbandonLVMChangeForTest("lvcreate", "other")
	finish()
	confirm()
	assert.True(t, before.ChangedKeys()["other"])
	assert.True(t, after.ChangedKeys()["other"])
	assert.False(t, after.ChangedKeys()[key])
}

func TestAbandonedChangeHoldsItsKeysUntilLVMIsReadAgain(t *testing.T) {
	c := commands{deadline: 100 * time.Millisecond}
	vg, pv := t.Name()+"-vg", t.Name()+"-pv"
	cmd := exec.Command("/usr/bin/env", "sleep", "30")
	_, _, err := c.runChange(context.Background(), cmd, vg, pv)
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	require.ErrorIs(t, err, ErrLVMChangePending)
	require.NoError(t, cmd.Process.Signal(syscall.Signal(0)), "the process is not killed")

	refused := exec.Command("/usr/bin/env", "true")
	_, _, err = c.runChange(context.Background(), refused, pv)
	require.ErrorIs(t, err, ErrLVMChangePending)
	assert.Nil(t, refused.Process, "nothing is started on the same device")
	other := commands{deadline: 10 * time.Second}
	_, _, err = other.runChange(context.Background(), exec.Command("/usr/bin/env", "true"), t.Name()+"-other")
	require.NoError(t, err, "another Volume Group is not held")

	ConfirmLVMRead(time.Now())
	require.ErrorIs(t, LVMChangePending(vg), ErrLVMChangePending, "a read does not help while the command is running")

	began := time.Now()
	require.NoError(t, cmd.Process.Kill())
	require.Eventually(t, func() bool {
		lvmChanges.mu.Lock()
		defer lvmChanges.mu.Unlock()
		return len(lvmChanges.pending[vg].running) == 0
	}, 5*time.Second, 5*time.Millisecond)

	ConfirmLVMRead(began)
	require.ErrorIs(t, LVMChangePending(vg), ErrLVMChangePending, "a scan that began before the end may have missed the outcome")
	ConfirmLVMRead(time.Now())
	assert.NoError(t, LVMChangePending(vg, pv))
}

func TestRunChangeDoesNotStartAfterTheContextEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmd := exec.Command("/usr/bin/env", "true")
	_, _, err := commands{}.runChange(ctx, cmd, t.Name())
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, cmd.Process)
	assert.NoError(t, LVMChangePending(t.Name()))
}

func TestChangeOutstandingFollowsTheProcess(t *testing.T) {
	finish, confirm := AbandonLVMChangeForTest("vgextend", t.Name())
	defer confirm()
	assert.True(t, ChangeOutstanding("vgextend"))
	assert.False(t, ChangeOutstanding("vgremove"))
	finish()
	assert.False(t, ChangeOutstanding("vgextend"))
}

func TestLVMSubcommandNamesTheCommand(t *testing.T) {
	for _, c := range LVMChangeCommands {
		assert.Equal(t, c, lvmSubcommand(lvmCmd([]string{c, "vg"})))
	}
}

func TestPhysicalVolumeCommandsWaitForTheVolumeGroup(t *testing.T) {
	vg := t.Name()
	finish, confirm := AbandonLVMChangeForTest("lvcreate", vg)
	defer func() { finish(); confirm() }()

	_, err := commands{}.ResizePV(context.Background(), vg, "/dev/none")
	require.ErrorIs(t, err, ErrLVMChangePending)
	_, err = commands{}.CreatePV(context.Background(), vg, "/dev/none")
	require.ErrorIs(t, err, ErrLVMChangePending)
	_, err = commands{}.RemovePV(vg, []string{"/dev/none"})
	require.ErrorIs(t, err, ErrLVMChangePending)
}

func TestRunChange_IsNotStartedIfCancelledWhileItWaited(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.Command("/usr/bin/env", "true")
	lvmChanges.mu.Lock()
	got := make(chan error, 1)
	go func() {
		_, _, err := commands{}.runChange(ctx, cmd, t.Name())
		got <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	lvmChanges.mu.Unlock()

	require.ErrorIs(t, <-got, context.Canceled)
	require.Nil(t, cmd.Process)
}

func TestAnAbandonedChangeTellsHowItEnded(t *testing.T) {
	for script, succeeded := range map[string]bool{"sleep 0.3": true, "sleep 0.3; exit 5": false} {
		t.Run(script, func(t *testing.T) {
			c := commands{deadline: 50 * time.Millisecond}
			_, _, err := c.runChange(context.Background(), exec.Command("/usr/bin/env", "sh", "-c", script), t.Name())
			var pending, refused *PendingChangeError
			require.ErrorAs(t, err, &pending)
			assert.False(t, pending.Succeeded(), "it is still running")

			_, _, err = c.runChange(context.Background(), exec.Command("/usr/bin/env", "true"), t.Name())
			require.ErrorAs(t, err, &refused)

			<-pending.done
			assert.Equal(t, succeeded, pending.Succeeded())
			assert.False(t, refused.Succeeded(), "a command that was not started")
			ConfirmLVMRead(time.Now())
		})
	}
}
