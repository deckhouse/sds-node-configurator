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
	"sync/atomic"
	"testing"
	"time"

	"github.com/pilebones/go-udev/netlink"
	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/throttler"
)

// scannerTestConfig is the configuration the scanner of a test runs with: the
// periods of config.NewConfig, which differ from each other, so that a period
// taken for another shows. The throttle of the passes on uevents runs on real
// time, not on the fake clock of a test, so the test of it,
// TestScannerThrottlesThePassesOnUeventsByTheThrottleInterval, sets a
// ThrottleInterval of its own, below and above the other two periods.
func scannerTestConfig() config.Config {
	return config.Config{ThrottleInterval: 3 * time.Second, VolumeGroupScanInterval: 5 * time.Second, RescanInterval: config.DefaultRescanInterval}
}

func awaitScanner(t *testing.T, condition func() bool) {
	t.Helper()
	require.Eventually(t, condition, time.Second, time.Millisecond)
}

func expectSteps(t *testing.T, steps <-chan string, want ...string) {
	t.Helper()
	for _, step := range want {
		select {
		case got := <-steps:
			require.Equal(t, step, got)
		case <-time.After(time.Second):
			t.Fatalf("missing scanner step %q", step)
		}
	}
}

func TestScannerRunsRegisteredHooksOnEventAndTimer(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := NewScanner(nil, nil, nil).(*scanner)
	s.clock = c
	require.Error(t, s.AddPostDiscoverHook(nil))
	steps := make(chan string, 16)
	require.NoError(t, s.AddPostDiscoverHook(func(context.Context) error { steps <- "hook"; return nil }))
	events := make(chan netlink.UEvent)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.runEventLoop(ctx, logger.NewNop(), scannerTestConfig(), scannerEvents{events: events, handle: func(netlink.UEvent) {}}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) { steps <- "discover"; return controller.Result{}, nil })
	}()
	awaitScanner(t, c.HasWaiters)
	require.ErrorContains(t, s.AddPostDiscoverHook(func(context.Context) error { return nil }), "before the scanner starts")
	// The pre-registered hook is present on the first actual event transition.
	events <- netlink.UEvent{}
	expectSteps(t, steps, "fill", "discover", "hook")
	awaitScanner(t, func() bool { return !s.FirstDiscoveryCompleted().IsZero() })
	first := s.FirstDiscoveryCompleted()
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover", "hook")
	cancel()
	require.NoError(t, <-done)
	require.Equal(t, first, s.FirstDiscoveryCompleted(), "later passes must not move the first completion")
	t.Log("checked first event pass, timer pass, frozen registry, and immutable first completion")
}

// The pass a uevent runs at once is throttled by config.Config.ThrottleInterval
// and not by one of the two periods next to it: a uevent that comes later than
// the throttle interval after the last pass on a uevent runs a pass at once,
// and one that comes sooner leaves the pass to the debounce of the timer. The
// throttle runs on real time, so the throttle interval of each case is real:
// short where the pass must come at once, against the 5 and 30 seconds of the
// other two periods, and long where it must not, against a retry cap shorter
// than the time the case waits. The fake clock of the timer does not move until
// a case moves it, so a pass seen before that came on the uevent.
func TestScannerThrottlesThePassesOnUeventsByTheThrottleInterval(t *testing.T) {
	// passOnUevent sends a uevent and reports whether it ran a pass at once. A
	// pass that takes longer than its 10 milliseconds to show reads as no
	// pass, so it serves only where a missed pass is allowed: a pass that
	// shows late is read by the next call, whose send waits for the loop to
	// finish it.
	passOnUevent := func(t *testing.T, events chan<- netlink.UEvent, steps <-chan string) bool {
		t.Helper()
		events <- netlink.UEvent{}
		select {
		case step := <-steps:
			require.Equal(t, "fill", step)
			expectSteps(t, steps, "discover")
			return true
		case <-time.After(10 * time.Millisecond):
			return false
		}
	}
	run := func(t *testing.T, cfg config.Config) (*clocktesting.FakeClock, chan<- netlink.UEvent, <-chan string) {
		t.Helper()
		c := clocktesting.NewFakeClock(time.Unix(10000, 0))
		s := NewScanner(nil, nil, nil).(*scanner)
		s.clock = c
		steps := make(chan string, 16)
		events := make(chan netlink.UEvent)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- s.runEventLoop(ctx, logger.NewNop(), cfg, scannerEvents{events: events, handle: func(netlink.UEvent) {}}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) { steps <- "discover"; return controller.Result{}, nil })
		}()
		t.Cleanup(func() {
			cancel()
			require.NoError(t, <-done)
		})
		awaitScanner(t, c.HasWaiters)
		// The first uevent is not throttled: its pass must come, so it is
		// awaited as long as any step of the package.
		events <- netlink.UEvent{}
		expectSteps(t, steps, "fill", "discover")
		return c, events, steps
	}

	t.Run("a uevent later than the throttle interval runs a pass at once", func(t *testing.T) {
		cfg := scannerTestConfig()
		cfg.ThrottleInterval = 20 * time.Millisecond
		_, events, steps := run(t, cfg)
		// The other two periods are 5 and 30 seconds: taken for the throttle
		// interval, either would throttle every uevent of these 3 seconds.
		for deadline := time.Now().Add(3 * time.Second); !passOnUevent(t, events, steps); {
			require.True(t, time.Now().Before(deadline), "no uevent runs a pass at once for 3 seconds after a pass, with a throttle interval of %s", cfg.ThrottleInterval)
		}
	})

	t.Run("a uevent sooner than the throttle interval leaves the pass to the debounce", func(t *testing.T) {
		cfg := scannerTestConfig()
		cfg.ThrottleInterval = time.Minute
		cfg.VolumeGroupScanInterval = 20 * time.Millisecond
		c, events, steps := run(t, cfg)
		// The retry cap is 20 milliseconds: taken for the throttle interval,
		// it would let one of the uevents of this half a second run a pass.
		for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); {
			require.False(t, passOnUevent(t, events, steps), "a uevent runs a pass at once within the throttle interval of %s", cfg.ThrottleInterval)
		}
		awaitScanner(t, c.HasWaiters)
		c.Step(time.Second)
		expectSteps(t, steps, "fill", "discover")
	})
}

func TestScannerHookFailureRetriesWithoutUdevAndCompletesAfterAllHooks(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := NewScanner(nil, nil, nil).(*scanner)
	s.clock = c
	steps := make(chan string, 16)
	var logs bytes.Buffer
	log, err := logger.NewLoggerToWriter(&logs, logger.InfoLevel)
	require.NoError(t, err)
	var attempts atomic.Int32
	require.NoError(t, s.AddPostDiscoverHook(func(context.Context) error { steps <- "first hook"; return nil }))
	require.NoError(t, s.AddPostDiscoverHook(func(context.Context) error {
		steps <- "last hook"
		if attempts.Add(1) == 1 {
			return errors.New("publisher unavailable")
		}
		return nil
	}))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	// A nil event channel proves recovery does not require a udev event.
	go func() {
		done <- s.runEventLoop(ctx, log, scannerTestConfig(), scannerEvents{}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) { steps <- "discover"; return controller.Result{}, nil })
	}()
	awaitScanner(t, c.HasWaiters)
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover", "first hook", "last hook")
	awaitScanner(t, c.HasWaiters)
	require.True(t, s.FirstDiscoveryCompleted().IsZero(), "a failed final hook must not complete discovery")
	c.Step(time.Second)
	// The retry reuses the scan of the failed pass.
	expectSteps(t, steps, "discover", "first hook", "last hook")
	awaitScanner(t, func() bool { return !s.FirstDiscoveryCompleted().IsZero() })
	require.Equal(t, c.Now(), s.FirstDiscoveryCompleted())
	require.EqualValues(t, 2, attempts.Load())
	cancel()
	require.NoError(t, <-done)
	require.Contains(t, logs.String(), "publisher unavailable")
	require.Contains(t, logs.String(), "retrying in 1s")
}

func TestScannerFailedFillOrDiscoveryDoesNotRunHooks(t *testing.T) {
	for _, stage := range []string{"fill", "discover"} {
		t.Run(stage, func(t *testing.T) {
			c := clocktesting.NewFakeClock(time.Unix(10000, 0))
			s := NewScanner(nil, nil, nil).(*scanner)
			s.clock = c
			var hooks, discovers atomic.Int32
			require.NoError(t, s.AddPostDiscoverHook(func(context.Context) error { hooks.Add(1); return nil }))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- s.runEventLoop(ctx, logger.NewNop(), scannerTestConfig(), scannerEvents{}, func() error {
					if stage == "fill" {
						return errors.New("scan failed")
					}
					return nil
				}, func(context.Context) (controller.Result, error) {
					discovers.Add(1)
					return controller.Result{}, errors.New("discover failed")
				})
			}()
			awaitScanner(t, c.HasWaiters)
			c.Step(time.Second)
			awaitScanner(t, c.HasWaiters)
			require.Zero(t, hooks.Load())
			require.True(t, s.FirstDiscoveryCompleted().IsZero())
			if stage == "fill" {
				require.Zero(t, discovers.Load())
			} else {
				require.EqualValues(t, 1, discovers.Load())
			}
			cancel()
			require.NoError(t, <-done)
		})
	}
}

func expectNoStep(t *testing.T, steps <-chan string) {
	t.Helper()
	select {
	case got := <-steps:
		t.Fatalf("unexpected scanner step %q", got)
	case <-time.After(50 * time.Millisecond):
	}
}

// A discovery pass that keeps failing is retried after a pause that doubles
// from the debounce up to the scan interval, not every second, and the LVM
// scan it ran on is not repeated: only discovery and its hooks are, until
// they succeed or the scan is 30 seconds old, which the 12 seconds here do not
// reach (TestQuietNodeScansLVMAgainWhileAHookKeepsFailing is the retry after
// that). Success restores the debounce, and a udev event asks for a new scan.
func TestScannerRetriesDiscoveryWithGrowingPauseWithoutRescan(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := NewScanner(nil, nil, nil).(*scanner)
	s.clock = c
	steps := make(chan string, 16)
	var discovers atomic.Int32
	events := make(chan netlink.UEvent)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.runEventLoop(ctx, logger.NewNop(), scannerTestConfig(), scannerEvents{events: events, handle: func(netlink.UEvent) {}}, func() error { steps <- "fill"; return nil }, func(context.Context) (controller.Result, error) {
			steps <- "discover"
			if n := discovers.Add(1); n <= 4 || n == 6 {
				return controller.Result{}, errors.New("discover failed")
			}
			return controller.Result{}, nil
		})
	}()
	awaitScanner(t, c.HasWaiters)
	c.Step(time.Second)
	expectSteps(t, steps, "fill", "discover")
	// Pauses of 1, 2, 4 and then 5 seconds, the scan interval.
	for _, pause := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second} {
		awaitScanner(t, c.HasWaiters)
		if pause > time.Second {
			c.Step(pause - time.Second)
			expectNoStep(t, steps)
			c.Step(time.Second)
		} else {
			c.Step(pause)
		}
		expectSteps(t, steps, "discover")
	}
	awaitScanner(t, func() bool { return !s.FirstDiscoveryCompleted().IsZero() })
	// A udev event after success scans again; the failure that follows is
	// retried after the debounce again.
	events <- netlink.UEvent{}
	expectSteps(t, steps, "fill", "discover")
	awaitScanner(t, c.HasWaiters)
	c.Step(time.Second)
	expectSteps(t, steps, "discover")
	expectNoStep(t, steps)
	cancel()
	require.NoError(t, <-done)
}

type scannerEvents struct {
	events <-chan netlink.UEvent
	handle func(netlink.UEvent)
}

func (s *scanner) runEventLoop(ctx context.Context, log logger.Logger, cfg config.Config, events scannerEvents, fill func() error, discover func(context.Context) (controller.Result, error)) error {
	return s.listen(ctx, log, cfg, throttler.New(cfg.ThrottleInterval), func(context.Context) (<-chan netlink.UEvent, <-chan error, error) { return events.events, nil, nil }, fill, discover)
}
