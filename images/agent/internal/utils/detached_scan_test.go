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
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/logger"
)

func TestRunScanDetached_ReturnsWhatTheProcessWrote(t *testing.T) {
	cmd := exec.Command("/usr/bin/env", "sh", "-c", "echo out; echo err >&2; exit 3")

	stdout, stderr, err := runScanDetached(context.Background(), t.Name(), cmd)

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "a process that ran and exited non-zero is reported as cmd.Run would")
	assert.Equal(t, 3, exitErr.ExitCode())
	assert.Equal(t, "out\n", stdout.String())
	assert.Equal(t, "err\n", stderr.String())
	entry, err := claimEntry(t.Name())
	assert.NoError(t, err, "nothing is outstanding once the process has exited")
	if entry != nil {
		releaseEntry(t.Name(), entry)
	}
}

func TestRunScanDetached_DeadlineAbandonsTheProcessWithoutASignal(t *testing.T) {
	cmd := exec.Command("/usr/bin/env", "sleep", "30")
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, _, err := runScanDetached(ctx, t.Name(), cmd)

	assert.ErrorIs(t, err, context.DeadlineExceeded, "the caller learns that its deadline passed, nothing else")
	require.NotNil(t, cmd.Process)
	assert.NoError(t, cmd.Process.Signal(syscall.Signal(0)), "the process is still there: it was not killed")

	_, _, again := runScanDetached(context.Background(), t.Name(), exec.Command("/usr/bin/env", "true"))
	assert.ErrorIs(t, again, ErrScanStillRunning, "no second scan of the same kind while the abandoned one lives")

	require.NoError(t, cmd.Process.Kill())
	var entry *outstandingEntry
	assert.Eventually(t, func() bool {
		var err error
		entry, err = claimEntry(t.Name())
		return err == nil
	}, 5*time.Second, 20*time.Millisecond, "once the process is gone the key is released and a new scan may start")
	if entry != nil {
		releaseEntry(t.Name(), entry)
	}
}

func TestRunScanDetached_DifferentKindsDoNotBlockEachOther(t *testing.T) {
	cmd := exec.Command("/usr/bin/env", "sleep", "30")
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, _, err := runScanDetached(ctx, t.Name()+"-a", cmd)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	stdout, _, err := runScanDetached(context.Background(), t.Name()+"-b", exec.Command("/usr/bin/env", "echo", "ok"))
	require.NoError(t, err)
	assert.Equal(t, "ok\n", stdout.String())
}

// observeAbandoned installs an observer for the test and returns what it has
// been told so far, by key, in the order it was told.
func observeAbandoned(t *testing.T) func(key string) []bool {
	t.Helper()
	var mu sync.Mutex
	seen := map[string][]bool{}
	SetAbandonedScanObserver(func(command string, abandoned bool) {
		mu.Lock()
		defer mu.Unlock()
		seen[command] = append(seen[command], abandoned)
	})
	t.Cleanup(func() { SetAbandonedScanObserver(nil) })
	return func(key string) []bool {
		mu.Lock()
		defer mu.Unlock()
		return append([]bool(nil), seen[key]...)
	}
}

// The observer is told the state of the pvs, vgs and lvs scans as it is
// installed, which publishes their series before the first scan: an abandoned
// one as abandoned, the others as not.
func TestSetAbandonedScanObserver_PublishesTheStateOfEachScan(t *testing.T) {
	outstandingScans.mu.Lock()
	saved := outstandingScans.started
	outstandingScans.started = map[string]*outstandingEntry{"vgs": {since: time.Now(), abandoned: true}, "lvs": {since: time.Now()}}
	outstandingScans.mu.Unlock()
	t.Cleanup(func() {
		outstandingScans.mu.Lock()
		outstandingScans.started = saved
		outstandingScans.mu.Unlock()
	})
	seen := observeAbandoned(t)
	assert.Equal(t, []bool{false}, seen("pvs"), "a scan not running is published as not abandoned")
	assert.Equal(t, []bool{true}, seen("vgs"), "an abandoned scan is published as abandoned")
	assert.Equal(t, []bool{false}, seen("lvs"), "a scan still awaited is not abandoned")
}

func TestAbandonedScanObserver_AScanStillAwaitedIsNotReported(t *testing.T) {
	seen := observeAbandoned(t)
	key := t.Name()
	release := filepath.Join(t.TempDir(), "release")
	exit := func() { _ = os.WriteFile(release, nil, 0o600) }
	t.Cleanup(exit)
	started := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		cmd := exec.Command("/usr/bin/env", "sh", "-c", runUntilExists(release))
		close(started)
		_, _, err := runScanDetached(context.Background(), key, cmd)
		finished <- err
	}()
	<-started
	require.Eventually(t, func() bool { _, ok := OutstandingCommands()[key]; return ok }, 5*time.Second, 5*time.Millisecond,
		"the slow scan is running")

	assert.Empty(t, seen(key), "the observer hears nothing about a scan nobody left behind")

	exit()
	require.NoError(t, <-finished)
	assert.Empty(t, seen(key), "nor when it finishes")
}

func TestAbandonedScanObserver_FollowsTheDeadlineAndTheExitAsTheyHappen(t *testing.T) {
	seen := observeAbandoned(t)
	key := t.Name()
	release := filepath.Join(t.TempDir(), "release")
	cmd := exec.Command("/usr/bin/env", "sh", "-c", "while [ ! -e "+release+" ]; do sleep 0.02; done")
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, _, err := runScanDetached(ctx, key, cmd)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	assert.Equal(t, []bool{true}, seen(key), "the observer is told at the moment the caller leaves, before any scan pass")

	require.NoError(t, os.WriteFile(release, nil, 0o600))
	assert.Eventually(t, func() bool { return len(seen(key)) == 2 }, 5*time.Second, 10*time.Millisecond,
		"the observer is told when the abandoned process exits")
	assert.Equal(t, []bool{true, false}, seen(key))
}

func TestAbandonedScanObserver_ACommandThatIsNotAScanIsNeverReported(t *testing.T) {
	seen := observeAbandoned(t)
	key := "lvcreate:" + t.Name() + "/lv"
	cmd := exec.Command("/usr/bin/env", "sleep", "30")
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, _, err := runCommandDetached(ctx, key, cmd, logger.NewNop(), nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	assert.Empty(t, seen(key), "the gauge is about pvs, vgs and lvs; volume commands have their own")
}

func TestCommandDoneFollowsTheInvocation(t *testing.T) {
	key := "lvcreate:" + t.Name() + "/lv"
	first, err := claimEntry(key)
	require.NoError(t, err)
	t.Cleanup(func() { releaseEntry(key, first) })
	firstDone := CommandDone(key)
	require.NotNil(t, firstDone)
	select {
	case <-firstDone:
		t.Fatal("claim is not finished")
	default:
	}
	releaseEntry(key, first)
	select {
	case <-firstDone:
	default:
		t.Fatal("released claim did not signal completion")
	}
	require.Nil(t, CommandDone(key))
	second, err := claimEntry(key)
	require.NoError(t, err)
	t.Cleanup(func() { releaseEntry(key, second) })
	secondDone := CommandDone(key)
	require.NotNil(t, secondDone)
	releaseEntry(key, first)
	require.Equal(t, secondDone, CommandDone(key), "an earlier invocation cannot release the new claim")
	select {
	case <-secondDone:
		t.Fatal("old invocation closed the new signal")
	default:
	}
	releaseEntry(key, second)
	select {
	case <-secondDone:
	default:
		t.Fatal("second claim did not signal completion")
	}
}

func TestCommandDoneOutlastsTheProcessDeadline(t *testing.T) {
	key := "lvcreate:" + t.Name() + "/lv"
	release := filepath.Join(t.TempDir(), "release")
	cmd := exec.Command("/usr/bin/env", "sh", "-c", runUntilExists(release))
	t.Cleanup(func() { _ = os.WriteFile(release, nil, 0600) })
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, _, err := runCommandDetached(ctx, key, cmd, logger.NewNop(), nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	done := CommandDone(key)
	require.NotNil(t, done)
	select {
	case <-done:
		t.Fatal("deadline closed the signal before the process exited")
	default:
	}
	require.NoError(t, os.WriteFile(release, nil, 0600))
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("process exit did not signal completion")
	}
	require.Nil(t, CommandDone(key))
}

// A scan of one Volume Group counts for its command, and only once its deadline
// has left it behind: one that is merely running is not a stuck one.
func TestScanOutstandingCountsOnlyAbandonedScans(t *testing.T) {
	key := t.Name() + " vg"
	entry, err := claimEntry(key)
	assert.NoError(t, err)
	assert.False(t, ScanOutstanding(t.Name()))
	releaseEntry(key, entry)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, _, err = runScanDetached(ctx, key, exec.Command("/usr/bin/env", "sleep", "0.5"))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.True(t, ScanOutstanding(t.Name()))
	assert.False(t, ScanOutstanding(t.Name()+"x"))
	assert.Eventually(t, func() bool { return !ScanOutstanding(t.Name()) }, 5*time.Second, 20*time.Millisecond)
}

func TestAbandonScanLeavesTheNextRunAlone(t *testing.T) {
	key := t.Name()
	old, err := claimEntry(key)
	assert.NoError(t, err)
	releaseEntry(key, old)

	time.Sleep(time.Millisecond)
	current, err := claimEntry(key)
	assert.NoError(t, err)
	defer releaseEntry(key, current)
	markAbandoned(key, old)
	assert.False(t, ScanOutstanding(key))

	markAbandoned(key, current)
	assert.True(t, ScanOutstanding(key))
}
