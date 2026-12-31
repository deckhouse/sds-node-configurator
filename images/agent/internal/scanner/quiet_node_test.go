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

package scanner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pilebones/go-udev/netlink"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// awaitQuietPass waits until the loop has scheduled its next pass; the fake
// clock moves only what is scheduled.
func awaitQuietPass(t *testing.T, c *clocktesting.FakeClock) {
	t.Helper()
	require.Eventually(t, c.HasWaiters, time.Second, time.Millisecond, "no pass is scheduled on a quiet node")
}

// A node with no block uevent is scanned again 30 seconds after the scan of
// the last pass that completed, and again 30 seconds after that one: the
// state of LVM and the owners of the Volume Groups change without a block
// uevent. The period is config.Config.RescanInterval, not the 5 seconds of
// config.Config.VolumeGroupScanInterval next to it.
func TestScannerRescansAQuietNode(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := NewScanner(nil, nil, nil).(*scanner)
	s.clock = c
	steps := make(chan string, 16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.runEventLoop(ctx, logger.NewNop(), scannerTestConfig(), scannerEvents{}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) { steps <- "discover"; return controller.Result{}, nil })
	}()
	awaitScanner(t, c.HasWaiters)
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover")
	// The first discovery is followed by one early scan, a debounce later.
	awaitQuietPass(t, c)
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover")
	for range 2 {
		awaitQuietPass(t, c)
		c.Step(29 * time.Second)
		expectNoStep(t, steps)
		c.Step(time.Second)
		expectSteps(t, steps, "fill", "discover")
	}
	cancel()
	require.NoError(t, <-done)
}

// quietNode runs the loop of a scanner on a node whose LVM holds one managed
// Volume Group, "data", with an inactive thin pool, and on which no block
// uevent comes. owned says whether an LVMVolumeGroup of the node owns the
// group; activations fail as long as failActivations is above zero, one per
// failure. While lvsFailing is set, lvs fails at once. Every pass sends
// "fill" after the fill of the cache and "discover" from discovery;
// activations send "activate" or "activate-failed".
type quietNode struct {
	c               *clocktesting.FakeClock
	s               *scanner
	steps           chan string
	owned           bool
	activated       bool
	failActivations int
	lvsFailing      atomic.Bool
	// retryCap is the longest pause between the retries of a failed pass,
	// config.Config.VolumeGroupScanInterval; 5 seconds unless set.
	retryCap time.Duration
	discover func(context.Context) (controller.Result, error)
}

func newQuietNode(t *testing.T) *quietNode {
	n := &quietNode{c: clocktesting.NewFakeClock(time.Unix(10000, 0)), steps: make(chan string, 16), retryCap: 5 * time.Second}
	commands := mock_utils.NewMockCommands(gomock.NewController(t))
	owners := func(context.Context) utils.VGOwnership {
		var groups []v1alpha1.LVMVolumeGroup
		if n.owned {
			groups = append(groups, v1alpha1.LVMVolumeGroup{
				Spec:   v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "data", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"}},
				Status: v1alpha1.LVMVolumeGroupStatus{VGUuid: "vg-id"},
			})
		}
		return utils.NewVGOwnershipFromLVGs(groups, "node", "")
	}
	n.s = NewScanner(commands, owners, nil).(*scanner)
	n.s.clock = n.c
	mountInfo := filepath.Join(t.TempDir(), "mountinfo")
	require.NoError(t, os.WriteFile(mountInfo, []byte(hostMountInfo), 0o600))
	n.s.hostMountInfo = mountInfo

	vgs := []internal.VGData{{VGName: "data", VGUUID: "vg-id", VGTags: internal.LVMTags[0]}}
	inactive := []internal.LVData{{VGName: "data", VGUuid: "vg-id", LVName: "pool", LVAttr: "twi---tz--"}}
	active := []internal.LVData{{VGName: "data", VGUuid: "vg-id", LVName: "pool", LVAttr: "twi-a-tz--"}}
	commands.EXPECT().ListLoopDevices(gomock.Any()).AnyTimes().Return("losetup", nil, nil)
	commands.EXPECT().GetAllLVs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.LVData, string, bytes.Buffer, error) {
		if n.lvsFailing.Load() {
			return nil, "lvs", bytes.Buffer{}, errors.New("lvs exited at once with an error")
		}
		if n.activated {
			return active, "lvs", bytes.Buffer{}, nil
		}
		return inactive, "lvs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return(vgs, "vgs", bytes.Buffer{}, nil)
	commands.EXPECT().GetAllPVs(gomock.Any()).AnyTimes().Return(nil, "pvs", bytes.Buffer{}, nil)
	commands.EXPECT().GetBlockDevices(gomock.Any()).AnyTimes().Return(nil, "lsblk", bytes.Buffer{}, nil)
	commands.EXPECT().VGActivate(gomock.Any(), "data", false, gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, bool, []internal.LVData) (string, error) {
		if n.failActivations > 0 {
			n.failActivations--
			n.steps <- "activate-failed"
			return "vgchange", errors.New("vgchange failed for a while")
		}
		n.activated = true
		n.steps <- "activate"
		return "vgchange", nil
	})
	n.discover = func(context.Context) (controller.Result, error) {
		n.steps <- "discover"
		return controller.Result{}, nil
	}
	return n
}

func (n *quietNode) run(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	log := logger.NewNop()
	cfg := scannerTestConfig()
	cfg.CmdDeadlineDuration = time.Second
	cfg.VolumeGroupScanInterval = n.retryCap
	metrics := monitoring.GetMetrics("quiet-node")
	done := make(chan error, 1)
	go func() {
		done <- n.s.runEventLoop(ctx, log, cfg, scannerEvents{events: make(chan netlink.UEvent), handle: func(netlink.UEvent) {}}, func() error {
			if err := n.s.fillTheCache(ctx, log, cache.New(), cfg, metrics); err != nil {
				return err
			}
			n.steps <- "fill"
			return nil
		}, func(ctx context.Context) (controller.Result, error) { return n.discover(ctx) })
	}()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	awaitScanner(t, n.c.HasWaiters)
}

// A Volume Group handed over to the module with an inactive pool is owned
// only once the discoverer has created its LVMVolumeGroup, after the scan that
// found it, and no uevent has to follow. The pass on the quiet node scans LVM
// again and activates it. When the discovery that created the LVMVolumeGroup
// fails, its retry reuses the scan it failed on, which was activated by the
// owners from before the LVMVolumeGroup; the quiet pass after the retry is the
// one that scans LVM again.
func TestQuietPassActivatesAVolumeGroupOwnedAfterTheScanThatFoundIt(t *testing.T) {
	for _, discoveryFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("discoveryFails=%v", discoveryFails), func(t *testing.T) {
			n := newQuietNode(t)
			n.discover = func(context.Context) (controller.Result, error) {
				n.steps <- "discover"
				if !n.owned {
					// The discoverer creates the LVMVolumeGroup.
					n.owned = true
					if discoveryFails {
						return controller.Result{}, errors.New("a later discoverer failed")
					}
				}
				return controller.Result{}, nil
			}
			n.run(t)
			n.c.Step(time.Second)
			expectSteps(t, n.steps, "fill", "discover")
			if discoveryFails {
				awaitScanner(t, n.c.HasWaiters)
				n.c.Step(time.Second)
				expectSteps(t, n.steps, "discover")
			}
			awaitQuietPass(t, n.c)
			n.c.Step(30 * time.Second)
			expectSteps(t, n.steps, "activate", "fill", "discover")
		})
	}
}

// An activation that fails does not fail the pass, so nothing retries it
// sooner; the pass on the quiet node 30 seconds later activates again, and the
// one after it finds the Volume Group active and leaves it. The first
// discovery is followed by one early scan, whose activation fails as well.
func TestQuietPassRetriesAFailedActivation(t *testing.T) {
	n := newQuietNode(t)
	n.owned = true
	n.failActivations = 2
	n.run(t)
	n.c.Step(time.Second)
	expectSteps(t, n.steps, "activate-failed", "fill", "discover")
	awaitQuietPass(t, n.c)
	n.c.Step(time.Second)
	expectSteps(t, n.steps, "activate-failed", "fill", "discover")
	awaitQuietPass(t, n.c)
	n.c.Step(29 * time.Second)
	expectNoStep(t, n.steps)
	n.c.Step(time.Second)
	expectSteps(t, n.steps, "activate", "fill", "discover")
	awaitQuietPass(t, n.c)
	n.c.Step(30 * time.Second)
	expectSteps(t, n.steps, "fill", "discover")
	expectNoStep(t, n.steps)
}

// drainSteps returns the steps sent so far.
func drainSteps(steps <-chan string) []string {
	var got []string
	for {
		select {
		case step := <-steps:
			got = append(got, step)
		default:
			return got
		}
	}
}

// A post-discovery hook that keeps failing, as the publisher of snapshot
// presence does while the status of a snapshot cannot be written, fails every
// pass. Its retries reuse the scan of LVM they failed on, but only until that
// scan is 30 seconds old: the retry then scans LVM again, so that what changes
// without a block uevent is seen as on a node where every pass completes. Here
// the discoverer creates the LVMVolumeGroup of a Volume Group with an inactive
// pool, and the scan 30 seconds after the one that found it activates the
// group. The retry is not put off past that by its growing pause, also when
// the pause may grow longer than 30 seconds.
func TestQuietNodeScansLVMAgainWhileAHookKeepsFailing(t *testing.T) {
	for _, retryCap := range []time.Duration{5 * time.Second, time.Minute} {
		t.Run("retryCap="+retryCap.String(), func(t *testing.T) {
			n := newQuietNode(t)
			n.retryCap = retryCap
			require.NoError(t, n.s.AddPostDiscoverHook(func(context.Context) error {
				n.steps <- "hook failed"
				return errors.New("snapshot status update unavailable")
			}))
			n.discover = func(context.Context) (controller.Result, error) {
				// The discoverer creates the LVMVolumeGroup.
				n.owned = true
				n.steps <- "discover"
				return controller.Result{}, nil
			}
			n.run(t)
			n.c.Step(time.Second)
			expectSteps(t, n.steps, "fill", "discover", "hook failed")
			retries := 0
			for elapsed := time.Second; elapsed <= 30*time.Second; elapsed += time.Second {
				awaitQuietPass(t, n.c)
				n.c.Step(time.Second)
				// The pass the step started, if any, has completed once the
				// loop has scheduled the next one.
				awaitQuietPass(t, n.c)
				got := drainSteps(n.steps)
				if elapsed < 30*time.Second {
					if len(got) > 0 {
						require.Equal(t, []string{"discover", "hook failed"}, got,
							"a retry %s after the scan scanned LVM again", elapsed)
						retries++
					}
					continue
				}
				require.Equal(t, []string{"activate", "fill", "discover", "hook failed"}, got,
					"no scan of LVM 30 seconds after the last one with a failing hook")
			}
			require.Positive(t, retries, "no retry reused the scan")
			t.Logf("%d retries reused the scan before the one 30 seconds after it", retries)
		})
	}
}

// The retry of a pass whose hook fails comes when the scan it reuses turns 30
// seconds old, also when the hook took most of that time to fail: a hook that
// returns half a second before then leaves half a second, not the debounce.
// Only a pass that failed after the scan was already 30 seconds old waits the
// debounce, so that a pass that runs that long is not retried at once.
func TestQuietNodeRetryAfterASlowHookComesWhenTheScanTurns30SecondsOld(t *testing.T) {
	for _, tc := range []struct {
		name string
		// age is how old the scan is when the first hook fails, and wait
		// how long the retry waits after that.
		age, wait time.Duration
	}{
		{name: "fails before the scan is 30 seconds old", age: 29*time.Second + 500*time.Millisecond, wait: 500 * time.Millisecond},
		{name: "fails after the scan is 30 seconds old", age: 31 * time.Second, wait: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newQuietNode(t)
			hookStarted := make(chan struct{})
			releaseHook := make(chan struct{})
			var first sync.Once
			require.NoError(t, n.s.AddPostDiscoverHook(func(ctx context.Context) error {
				first.Do(func() {
					close(hookStarted)
					select {
					case <-releaseHook:
					case <-ctx.Done():
					}
				})
				n.steps <- "hook failed"
				return errors.New("snapshot status update unavailable")
			}))
			n.discover = func(context.Context) (controller.Result, error) {
				// The discoverer creates the LVMVolumeGroup.
				n.owned = true
				n.steps <- "discover"
				return controller.Result{}, nil
			}
			n.run(t)
			n.c.Step(time.Second)
			expectSteps(t, n.steps, "fill", "discover")
			<-hookStarted
			n.c.Step(tc.age)
			close(releaseHook)
			expectSteps(t, n.steps, "hook failed")
			awaitQuietPass(t, n.c)
			n.c.Step(tc.wait - time.Millisecond)
			expectNoStep(t, n.steps)
			n.c.Step(time.Millisecond)
			expectSteps(t, n.steps, "activate", "fill", "discover", "hook failed")
		})
	}
}

// A quiet node is scanned again when the last scan of LVM turns 30 seconds
// old, also when the pass that completed on it did not complete at once: a
// pass whose hook failed and was retried on the same scan, or a discovery that
// ran for a while. The next pass comes for what is left of the 30 seconds, not
// 30 seconds after the pass completed, which would leave the cache older than
// 30 seconds by the age of the scan when the pass completed.
func TestQuietNodeScansLVMAgainWhenTheLastScanTurns30SecondsOld(t *testing.T) {
	t.Run("a hook recovered on the retry", func(t *testing.T) {
		n := newQuietNode(t)
		hookStarted := make(chan struct{})
		releaseHook := make(chan struct{})
		calls := 0
		require.NoError(t, n.s.AddPostDiscoverHook(func(ctx context.Context) error {
			calls++
			if calls > 1 {
				n.steps <- "hook completed"
				return nil
			}
			close(hookStarted)
			select {
			case <-releaseHook:
			case <-ctx.Done():
			}
			n.steps <- "hook failed"
			return errors.New("snapshot status update unavailable")
		}))
		n.discover = func(context.Context) (controller.Result, error) {
			// The discoverer creates the LVMVolumeGroup.
			n.owned = true
			n.steps <- "discover"
			return controller.Result{}, nil
		}
		n.run(t)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "fill", "discover")
		<-hookStarted
		// The hook fails when the scan is 28 seconds old; the retry a second
		// later reuses the scan and completes.
		n.c.Step(28 * time.Second)
		close(releaseHook)
		expectSteps(t, n.steps, "hook failed")
		awaitQuietPass(t, n.c)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "discover", "hook completed")
		awaitQuietPass(t, n.c)
		n.c.Step(time.Second - time.Millisecond)
		expectNoStep(t, n.steps)
		n.c.Step(time.Millisecond)
		expectSteps(t, n.steps, "activate", "fill", "discover", "hook completed")
	})

	// After the first discovery the pass that completes on a reused scan
	// waits only what is left of the 30 seconds: here the first discovery
	// and its early scan complete at once, the hook of the next pass fails
	// when its scan is 28 seconds old and its retry a second later reuses
	// the scan, and the next scan comes a second after that.
	t.Run("a hook recovered on the retry after the first discovery", func(t *testing.T) {
		n := newQuietNode(t)
		hookStarted := make(chan struct{})
		releaseHook := make(chan struct{})
		calls := 0
		require.NoError(t, n.s.AddPostDiscoverHook(func(ctx context.Context) error {
			calls++
			if calls != 2 {
				n.steps <- "hook completed"
				return nil
			}
			close(hookStarted)
			select {
			case <-releaseHook:
			case <-ctx.Done():
			}
			n.steps <- "hook failed"
			return errors.New("snapshot status update unavailable")
		}))
		n.discover = func(context.Context) (controller.Result, error) {
			n.owned = true
			n.steps <- "discover"
			return controller.Result{}, nil
		}
		n.run(t)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "fill", "discover", "hook completed")
		awaitQuietPass(t, n.c)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "activate", "fill", "discover")
		<-hookStarted
		n.c.Step(28 * time.Second)
		close(releaseHook)
		expectSteps(t, n.steps, "hook failed")
		awaitQuietPass(t, n.c)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "discover", "hook completed")
		awaitQuietPass(t, n.c)
		n.c.Step(time.Second - time.Millisecond)
		expectNoStep(t, n.steps)
		n.c.Step(time.Millisecond)
		expectSteps(t, n.steps, "fill", "discover", "hook completed")
	})

	// The early scan after the first discovery comes no later than the scan
	// that turns 30 seconds old would: here the hook of the first discovery
	// fails when the scan is 28.5 seconds old, its retry a second later
	// completes on the scan, and the next scan comes when the scan turns 30
	// seconds old, half a second later, not after the early delay of a
	// second.
	t.Run("a first hook recovered with less than the early delay left", func(t *testing.T) {
		n := newQuietNode(t)
		hookStarted := make(chan struct{})
		releaseHook := make(chan struct{})
		calls := 0
		require.NoError(t, n.s.AddPostDiscoverHook(func(ctx context.Context) error {
			calls++
			if calls > 1 {
				n.steps <- "hook completed"
				return nil
			}
			close(hookStarted)
			select {
			case <-releaseHook:
			case <-ctx.Done():
			}
			n.steps <- "hook failed"
			return errors.New("snapshot status update unavailable")
		}))
		n.discover = func(context.Context) (controller.Result, error) {
			n.owned = true
			n.steps <- "discover"
			return controller.Result{}, nil
		}
		n.run(t)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "fill", "discover")
		<-hookStarted
		n.c.Step(28*time.Second + 500*time.Millisecond)
		close(releaseHook)
		expectSteps(t, n.steps, "hook failed")
		awaitQuietPass(t, n.c)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "discover", "hook completed")
		awaitQuietPass(t, n.c)
		n.c.Step(500*time.Millisecond - time.Millisecond)
		expectNoStep(t, n.steps)
		n.c.Step(time.Millisecond)
		expectSteps(t, n.steps, "activate", "fill", "discover", "hook completed")
	})

	t.Run("a discovery that ran for a while", func(t *testing.T) {
		n := newQuietNode(t)
		discoveryStarted := make(chan struct{})
		releaseDiscovery := make(chan struct{})
		calls := 0
		n.discover = func(ctx context.Context) (controller.Result, error) {
			calls++
			// The first discovery is quick and followed by one early scan,
			// whose discovery is the one that runs for a while.
			if calls == 2 {
				close(discoveryStarted)
				select {
				case <-releaseDiscovery:
				case <-ctx.Done():
				}
				// The discoverer creates the LVMVolumeGroup.
				n.owned = true
			}
			n.steps <- "discover"
			return controller.Result{}, nil
		}
		n.run(t)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "fill", "discover")
		awaitQuietPass(t, n.c)
		n.c.Step(time.Second)
		expectSteps(t, n.steps, "fill")
		<-discoveryStarted
		// The discovery completes when the scan is 10 seconds old.
		n.c.Step(10 * time.Second)
		close(releaseDiscovery)
		expectSteps(t, n.steps, "discover")
		awaitQuietPass(t, n.c)
		n.c.Step(20*time.Second - time.Millisecond)
		expectNoStep(t, n.steps)
		n.c.Step(time.Millisecond)
		expectSteps(t, n.steps, "activate", "fill", "discover")
	})
}

// A post-discovery hook that does not return — a write of a status to an API
// server that does not answer — does not hold the loop: the hooks of a pass
// run within one deadline, the pass whose hook missed it fails, and its retry
// comes as any other. When the scan of the pass turns 30 seconds old the node
// is scanned again, and the Volume Group the discovery of the pass made owned
// is activated by that scan.
func TestQuietNodeIsScannedAgainWhileAPostDiscoveryHookHangs(t *testing.T) {
	n := newQuietNode(t)
	n.s.hookDeadline = 50 * time.Millisecond
	started := make(chan struct{})
	var first sync.Once
	require.NoError(t, n.s.AddPostDiscoverHook(func(ctx context.Context) error {
		err := error(nil)
		first.Do(func() {
			close(started)
			<-ctx.Done()
			err = ctx.Err()
		})
		return err
	}))
	n.discover = func(context.Context) (controller.Result, error) {
		n.owned = true
		n.steps <- "discover"
		return controller.Result{}, nil
	}
	n.run(t)
	n.c.Step(time.Second)
	expectSteps(t, n.steps, "fill", "discover")
	<-started
	awaitQuietPass(t, n.c)
	n.c.Step(30 * time.Second)
	expectSteps(t, n.steps, "activate", "fill", "discover")
}

// The deadline of the post-discovery hooks of a pass is
// config.Config.RescanInterval: a hook does not hold the loop for longer than
// the period of a quiet node, and the deadline is not the 5 seconds of
// config.Config.VolumeGroupScanInterval next to it.
func TestPostDiscoveryHooksRunWithinTheRescanInterval(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := NewScanner(nil, nil, nil).(*scanner)
	s.clock = c
	deadlines := make(chan time.Duration, 1)
	require.NoError(t, s.AddPostDiscoverHook(func(ctx context.Context) error {
		deadline, ok := ctx.Deadline()
		if !ok {
			deadlines <- 0
			return nil
		}
		deadlines <- time.Until(deadline)
		return nil
	}))
	steps := make(chan string, 16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.runEventLoop(ctx, logger.NewNop(), scannerTestConfig(), scannerEvents{}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) { steps <- "discover"; return controller.Result{}, nil })
	}()
	awaitScanner(t, c.HasWaiters)
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover")
	left := <-deadlines
	require.Positive(t, left, "the hooks run with no deadline")
	require.LessOrEqual(t, left, config.DefaultRescanInterval, "the hooks run with a later deadline than the period of a quiet node")
	require.Greater(t, left, config.DefaultRescanInterval-5*time.Second, "the hooks run with a deadline shorter than the period of a quiet node")
	cancel()
	require.NoError(t, <-done)
}

// The deadline of the post-discovery hooks starts when the discovery of the
// pass returns: a discovery that runs long does not take its time from the
// hooks. With the deadline started before the discovery, a node where the
// discovery runs as long as the deadline would leave the hooks no time, every
// pass would fail on them, and the first discovery would never complete. The
// deadline is a context deadline, on real time, so the discovery of the test
// takes real time, and the deadline the hook gets is compared with the moment
// the discovery returned plus the deadline of the hooks.
func TestPostDiscoveryHooksDeadlineStartsWhenTheDiscoveryReturns(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := NewScanner(nil, nil, nil).(*scanner)
	s.clock = c
	deadlines := make(chan time.Time, 1)
	require.NoError(t, s.AddPostDiscoverHook(func(ctx context.Context) error {
		// The zero time, when there is no deadline.
		deadline, _ := ctx.Deadline()
		deadlines <- deadline
		return nil
	}))
	const discovery = 20 * time.Millisecond
	discovered := make(chan time.Time, 1)
	steps := make(chan string, 16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.runEventLoop(ctx, logger.NewNop(), scannerTestConfig(), scannerEvents{}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) {
			steps <- "discover"
			time.Sleep(discovery)
			discovered <- time.Now()
			return controller.Result{}, nil
		})
	}()
	awaitScanner(t, c.HasWaiters)
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover")
	returned, deadline := <-discovered, <-deadlines
	require.False(t, deadline.IsZero(), "the hooks run with no deadline")
	// Both times carry the monotonic clock, so the comparison does not depend
	// on the wall clock; started before the discovery, the deadline is at
	// least the 20 milliseconds of the discovery earlier.
	require.False(t, deadline.Before(returned.Add(config.DefaultRescanInterval)),
		"the deadline of the hooks is %s before the discovery returned plus the deadline: it started before the discovery", returned.Add(config.DefaultRescanInterval).Sub(deadline))
	cancel()
	require.NoError(t, <-done)
}

// The post-discovery hooks of a pass share one deadline: with a deadline of
// each, every hook that does not return would hold the loop for a deadline
// more, and the hooks of a pass would hold it for as many deadlines as there
// are hooks.
func TestPostDiscoveryHooksShareOneDeadline(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := NewScanner(nil, nil, nil).(*scanner)
	s.clock = c
	deadlines := make(chan time.Time, 2)
	for range 2 {
		require.NoError(t, s.AddPostDiscoverHook(func(ctx context.Context) error {
			// The zero time, when there is no deadline.
			deadline, _ := ctx.Deadline()
			deadlines <- deadline
			time.Sleep(time.Millisecond)
			return nil
		}))
	}
	steps := make(chan string, 16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.runEventLoop(ctx, logger.NewNop(), scannerTestConfig(), scannerEvents{}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) { steps <- "discover"; return controller.Result{}, nil })
	}()
	awaitScanner(t, c.HasWaiters)
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover")
	first, second := <-deadlines, <-deadlines
	require.False(t, first.IsZero(), "a hook runs with no deadline")
	require.Equal(t, first, second, "each hook of the pass runs with a deadline of its own")
	cancel()
	require.NoError(t, <-done)
}

// slowActivation is the commands of a scanner whose activation of a Volume
// Group calls step first, which moves the clock of the test.
type slowActivation struct {
	utils.Commands
	step func()
}

func (c slowActivation) VGActivate(ctx context.Context, vg string, shared bool, before []internal.LVData) (string, error) {
	c.step()
	return c.Commands.VGActivate(ctx, vg, shared, before)
}

// A scan that activates a Volume Group lists the logical volumes again, and
// the cache takes the rows of that second lvs with when it started, after the
// activation: the figures from them are not older than they are. Here the
// activation takes 4 s.
func TestScanAfterActivationTakesTheStartOfItsSecondLVS(t *testing.T) {
	n := newQuietNode(t)
	n.owned = true
	n.s.commands = slowActivation{n.s.commands, func() { n.c.Step(4 * time.Second) }}
	c := cache.New()
	before := n.c.Now()
	require.NoError(t, n.s.fillTheCache(context.Background(), logger.NewNop(), c, scannerTestConfig(), monitoring.GetMetrics(t.Name())))
	require.True(t, n.activated, "the scan activated nothing for the test to tell anything")
	_, _, started := c.MeasurementSnapshot()
	require.Equal(t, before.Add(4*time.Second), started, "the rows came from the lvs after the activation")
}
