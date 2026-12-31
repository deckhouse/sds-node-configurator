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
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/pilebones/go-udev/netlink"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/health"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// figuresNode is a quietNode whose scans fill one cache, from which a sampler
// of the thin pool figures reads its passes, as the agent assembles them: the
// cache wakes the sampler after every scan it stores, and the provider reads
// the snapshot of the last scan. The readiness probe of the agent reads the
// passes the sampler completes. The scanner, the sampler and the probe run on
// the one fake clock of the node.
//
// The wakes of the cache go through the test: while held is set, a wake is
// kept until release. The publisher of the sampler sends every pass it is
// handed to entered, and fails it while failing is set; ends learns when each
// pass ended.
type figuresNode struct {
	*quietNode
	cache   *cache.Cache
	sampler *thinpoolusage.Sampler
	probe   *health.Readiness
	entered chan thinpoolusage.Pass
	ends    *test_utils.PassEnds
	hook    func(context.Context) error

	mu      sync.Mutex
	held    bool
	kept    bool
	failing bool
}

type passPublisher func(context.Context, thinpoolusage.Pass) error

func (p passPublisher) Publish(ctx context.Context, pass thinpoolusage.Pass) error {
	return p(ctx, pass)
}

func newFiguresNode(t *testing.T, held bool) *figuresNode {
	n := &figuresNode{quietNode: newQuietNode(t), cache: cache.New(), entered: make(chan thinpoolusage.Pass, 64), ends: &test_utils.PassEnds{}, held: held}
	n.cache.StoreManagedVGs(slices.Values([]string{"data"}))
	n.sampler = &thinpoolusage.Sampler{
		Provider: &thinpoolusage.LVSProvider{Snapshot: func() thinpoolusage.Snapshot {
			lvs, managed, started := n.cache.MeasurementSnapshot()
			return thinpoolusage.Snapshot{LVs: lvs, Managed: managed, Started: started}
		}},
		Store: &thinpoolusage.Store{},
		Clock: n.c,
		Publishers: []thinpoolusage.Publisher{passPublisher(func(_ context.Context, pass thinpoolusage.Pass) error {
			n.entered <- pass
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.failing {
				return errors.New("the status of the group was not written")
			}
			return nil
		}), n.ends},
		WakeInterval: scannerTestConfig().ThrottleInterval,
	}
	n.cache.NotifyLVsScanned(func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.held {
			n.kept = true
			return
		}
		n.sampler.Wake()
	})
	n.probe = &health.Readiness{
		Clock: n.c, FirstDiscovery: n.s.FirstDiscoveryCompleted, CompletedFigures: n.sampler.Store.Completed,
		OutstandingScans: func() map[string]time.Time { return nil }, CommandDeadline: time.Second, Log: func(string) {},
	}
	return n
}

// release hands the sampler the wake kept, and every later one at once.
func (n *figuresNode) release(t *testing.T) {
	t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	require.True(t, n.kept, "no scan was stored to wake the sampler")
	n.held = false
	n.sampler.Wake()
}

func (n *figuresNode) fail(failing bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.failing = failing
}

// start runs the scanner and the sampler of the node until the test ends.
func (n *figuresNode) start(t *testing.T) {
	t.Helper()
	if n.hook != nil {
		require.NoError(t, n.s.AddPostDiscoverHook(n.hook))
	}
	ctx, cancel := context.WithCancel(context.Background())
	log := logger.NewNop()
	cfg := scannerTestConfig()
	cfg.CmdDeadlineDuration = time.Second
	metrics := monitoring.GetMetrics(t.Name())
	scanned, sampled := make(chan error, 1), make(chan error, 1)
	go func() {
		scanned <- n.s.runEventLoop(ctx, log, cfg, scannerEvents{events: make(chan netlink.UEvent), handle: func(netlink.UEvent) {}},
			func() error { return n.s.fillTheCache(ctx, log, n.cache, cfg, metrics) },
			func(context.Context) (controller.Result, error) { return controller.Result{}, nil })
	}()
	go func() { sampled <- n.sampler.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-scanned)
		require.NoError(t, <-sampled)
	})
	awaitScanner(t, n.c.HasWaiters)
}

// awaitPass returns the first pass the publisher is handed that read the scan
// whose lvs started at started, once that pass ended; the passes before it are
// dropped. The test steps the clock after it, and the wake interval before the
// next pass counts from the end of this one, which comes after the publisher
// is handed the pass.
func (n *figuresNode) awaitPass(t *testing.T, started time.Time, what string) thinpoolusage.Pass {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case pass := <-n.entered:
			if pass.Started.Equal(started) {
				n.ends.Await(t, pass.ID)
				return pass
			}
		case <-deadline:
			t.Fatalf("no pass read the scan started at %s: %s", started, what)
		}
	}
}

// settled waits until a pass id that does not fail is recorded completed, and
// returns what the probe says then; a failing pass leaves the completed pass
// as it was.
func (n *figuresNode) settled(t *testing.T, id uint64) error {
	t.Helper()
	n.mu.Lock()
	failing := n.failing
	n.mu.Unlock()
	if !failing {
		require.Eventually(t, func() bool { return n.sampler.Store.Completed().ID == id }, 2*time.Second, time.Millisecond, "the pass %d was not completed", id)
	}
	return n.probe.Check(nil)
}

// The agent is ready only on figures from a scan of LVM that started after
// its first discovery and the hooks after it completed, and the scanner scans
// LVM once more right after that discovery for them, so that a quiet node is
// ready long before its next periodic scan. The pass on the scan the first
// discovery ran on enters the publisher after that discovery completed and
// after the clock moved past it; its figures still come from a scan that
// started before the discovery completed, or exactly when it did, and keep
// the agent not ready. The order is held by the test: the first wake of the
// sampler reaches it only once the discovery is over.
func TestReadinessTakesFiguresOfAScanStartedAfterTheFirstDiscovery(t *testing.T) {
	for _, tc := range []struct {
		name string
		// hookTakes is the time the post-discovery hook takes on the fake
		// clock: the scan the first discovery ran on starts that much before
		// it completes.
		hookTakes time.Duration
	}{
		{name: "scan started before the discovery completed", hookTakes: time.Second},
		{name: "scan started exactly when the discovery completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newFiguresNode(t, true)
			// Only the hook after the first discovery is held.
			inHook, hookDone := make(chan struct{}), make(chan struct{})
			var once sync.Once
			n.hook = func(context.Context) error {
				once.Do(func() {
					close(inHook)
					<-hookDone
				})
				return nil
			}
			n.start(t)
			start := n.c.Now()
			n.c.Step(time.Second)
			scan := start.Add(time.Second)
			receive(t, inHook, "the post-discovery hook")
			n.c.Step(tc.hookTakes)
			close(hookDone)
			require.Eventually(t, func() bool { return !n.s.FirstDiscoveryCompleted().IsZero() }, 2*time.Second, time.Millisecond, "the first discovery did not complete")
			first := n.s.FirstDiscoveryCompleted()
			require.Equal(t, scan.Add(tc.hookTakes), first)
			awaitScanner(t, n.c.HasWaiters)

			n.c.Step(500 * time.Millisecond)
			n.release(t)
			pass := n.awaitPass(t, scan, "the pass on the scan of the first discovery")
			require.Equal(t, uint64(1), pass.ID)
			err := n.settled(t, 1)
			completed := n.sampler.Store.Completed()
			require.True(t, completed.Ended.After(first), "the pass ended at %s, not after the discovery completed at %s", completed.Ended, first)
			require.ErrorContains(t, err, "no published figures pass started after initial discovery completed")

			// The early scan comes a debounce after the first discovery; a pass
			// woken by it waits for the throttle after the pass before.
			n.c.Step(scannerTestConfig().ThrottleInterval)
			early := n.c.Now()
			pass = n.awaitPass(t, early, "the pass on the early scan")
			require.NoError(t, n.settled(t, pass.ID))
			require.Less(t, early.Sub(scan), scannerTestConfig().RescanInterval, "the agent became ready only on the periodic scan")
			t.Logf("first discovery at %s; not ready on the scan of %s, ready on the early scan of %s", first, scan, early)
		})
	}
}

// receive waits for ch to be closed.
func receive(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("no %s", what)
	}
}

// A quiet node, with no uevent and nothing changing in LVM, is scanned again
// every 30 seconds, every scan brings a pass, and the agent stays ready far
// past the age the probe allows figures to reach: each pass counts from the
// scan it read, on the clock of the scanner. When the passes stop completing,
// the probe fails once the last figures completed are older than that age.
// So it does when lvs starts failing at once and the scans are retried every
// few seconds: a scan whose lvs failed stores nothing, so it neither wakes a
// pass nor moves the start of the scan the figures count their age from.
func TestQuietNodeStaysReadyOnPeriodicScans(t *testing.T) {
	for _, tc := range []struct {
		name string
		// failing says whether the passes fail, and lvsFailing whether lvs
		// does, from the pass the agent became ready on.
		failing, lvsFailing bool
	}{
		{name: "passes complete"},
		{name: "passes stop completing", failing: true},
		{name: "lvs fails at once", lvsFailing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newFiguresNode(t, false)
			n.start(t)
			n.c.Step(time.Second)
			n.awaitPass(t, n.c.Now(), "the pass on the first scan")
			awaitScanner(t, n.c.HasWaiters)
			n.c.Step(scannerTestConfig().ThrottleInterval)
			last := n.c.Now()
			pass := n.awaitPass(t, last, "the pass on the early scan")
			require.NoError(t, n.settled(t, pass.ID))
			if tc.failing {
				n.fail(true)
			}
			rescan := scannerTestConfig().RescanInterval
			if tc.lvsFailing {
				n.lvsFailing.Store(true)
				// The failed scans are retried at most this far apart.
				rescan = scannerTestConfig().VolumeGroupScanInterval
			}
			for n.c.Since(last) <= health.FiguresMaxAge {
				awaitScanner(t, n.c.HasWaiters)
				n.c.Step(rescan)
				if tc.failing || tc.lvsFailing {
					// The passes go on and fail, and are retried, or no
					// scan stores anything to pass on; the completed pass
					// stays the last one before.
					err := n.probe.Check(nil)
					if n.c.Since(last) > health.FiguresMaxAge {
						require.ErrorContains(t, err, "older than", "the figures of %s are %s old", last, n.c.Since(last))
						break
					}
					require.NoError(t, err, "figures read %s ago", n.c.Since(last))
					continue
				}
				pass = n.awaitPass(t, n.c.Now(), "the pass on a periodic scan")
				require.NoError(t, n.settled(t, pass.ID), "figures read %s ago", n.c.Since(pass.Started))
			}
			if tc.lvsFailing {
				require.Equal(t, pass.ID, n.sampler.Store.Latest().ID, "a scan whose lvs failed woke a pass")
			}
			require.Greater(t, n.c.Since(last), health.FiguresMaxAge)
			t.Logf("scanned every %s for %s past the last figures of %s", rescan, n.c.Since(last), last)
		})
	}
}
