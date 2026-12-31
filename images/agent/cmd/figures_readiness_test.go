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

package main

import (
	"bytes"
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/healthz"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/lvg"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/health"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/scanner"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// discoveredScanner is a scanner whose first discovery completed at first.
type discoveredScanner struct {
	firstPassScanner
	first time.Time
}

func (s *discoveredScanner) FirstDiscoveryCompleted() time.Time { return s.first }

// The readiness probe the agent registers judges the figures of the thin pool
// measurement the agent assembles, and the sampler of that assembly takes a
// pass when the cache stores a full scan, reading the snapshot of that scan:
// the pass starts when the lvs of the scan started, not when the pass runs.
// So a scan whose lvs started before the first discovery ended does not make
// the agent ready, however late its pass runs; a scan started after it does,
// at once, without anything else waking the sampler. A pass that publishes
// the same scan again — woken by the allocation limit or a snapshot request —
// does not make the figures younger: they are too old five minutes after
// that lvs started, to the nanosecond.
func TestReadinessOfTheAssemblyCountsFromTheStartOfTheScan(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	start := time.Unix(10000, 0)
	c := clocktesting.NewFakeClock(start)
	sdsCache := cache.New()
	sdsCache.StoreManagedVGs(slices.Values([]string{"vg"}))
	lvs := test_utils.WithPoolFigures(t, []internal.LVData{
		{VGName: "vg", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Gi"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"},
		{VGName: "vg", LVName: "[pool_tmeta]", LVAttr: "ewi-ao----", LVSize: resource.MustParse("4Mi")},
	}, "0 12/100 1/8192 - rw discard_passdown queue_if_no_space -", nil)

	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{})
	log := logger.NewNop()
	cfg := &config.Config{NodeName: "own", CmdDeadlineDuration: time.Minute, ThrottleInterval: time.Millisecond}
	figures := newThinPoolFigures(cl, sdsCache, nil, cfg, log, monitoring.GetMetrics(""), c, lvg.NewVolumeUsageWriter(cl, sdsCache, "own", log), make(chan struct{}, 1))
	// It publishes nothing; it tells the test when a pass ended.
	ends := &test_utils.PassEnds{}
	figures.sampler.Publishers = append(figures.sampler.Publishers, ends)
	var added addedRunnables
	require.NoError(t, addThinPoolFigures(&added, figures))
	sampled := make(chan error, 1)
	go func() { sampled <- figures.sampler.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-sampled)
	})

	s := &discoveredScanner{first: start.Add(time.Second)}
	mgr := &probeManager{health: map[string]healthz.Checker{}, ready: map[string]healthz.Checker{}, ctx: ctx}
	require.NoError(t, addScannerAndProbes(mgr, s, func(scanner.PostDiscoverRegistrar) {}, scannerRuntime{log: log, cache: sdsCache, metrics: &monitoring.Metrics{}}, scannerProbes{
		clock: c, figures: figures.store, outstandingCommands: func() map[string]time.Time { return nil }, outstandingScans: func() map[string]time.Time { return nil },
		commandDeadline: time.Minute, inner: func(*http.Request) error { return nil }, warn: func(string) {},
	}))
	ready := func() error { return mgr.ready["readyz"](&http.Request{}) }
	// awaitPass waits for a pass completed after the one of ID after and
	// returns it once it ended. The test steps the clock after it, and the
	// wake interval before the next pass counts from the end of this one,
	// which comes after Store records it completed.
	awaitPass := func(after uint64, what string) thinpoolusage.Pass {
		t.Helper()
		require.Eventually(t, func() bool { return figures.store.Completed().ID > after }, 3*time.Second, time.Millisecond, what)
		pass := figures.store.Completed()
		ends.Await(t, pass.ID)
		return pass
	}

	// The lvs of the first scan started before the first discovery ended;
	// the scan is stored, and its pass runs, after it.
	c.Step(2 * time.Second)
	sdsCache.StoreLVsReadAt(slices.Clone(lvs), bytes.Buffer{}, start)
	first := awaitPass(0, "storing a full scan did not wake a pass")
	require.True(t, first.Started.Equal(start), "the pass started at %s, not when the lvs of its scan started, %s", first.Started, start)
	require.ErrorContains(t, ready(), "initial discovery", "figures of a scan started before the first discovery ended made the agent ready")

	c.Step(time.Second)
	scanned := c.Now()
	sdsCache.StoreLVsReadAt(slices.Clone(lvs), bytes.Buffer{}, scanned)
	second := awaitPass(first.ID, "storing a full scan after the first discovery did not wake a pass")
	require.True(t, second.Started.Equal(scanned), "the pass started at %s, not when the lvs of its scan started, %s", second.Started, scanned)
	require.NoError(t, ready(), "figures of a scan started after the first discovery")

	c.Step(health.FiguresMaxAge / 2)
	figures.source.WakeFigures()
	again := awaitPass(second.ID, "the wake of the source did not run a pass")
	require.True(t, again.Started.Equal(scanned), "a pass on the same scan started at %s, not when the lvs of the scan started, %s", again.Started, scanned)

	c.Step(health.FiguresMaxAge - c.Since(scanned))
	require.NoError(t, ready(), "figures exactly as old as the limit")
	c.Step(time.Nanosecond)
	require.ErrorContains(t, ready(), "older than", "a pass that published the same scan again made its figures younger")
}
