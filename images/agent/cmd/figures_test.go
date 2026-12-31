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
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/lvg"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// testThinPoolFigures is the production assembly of the thin pool figures of
// the node "own", on cl and c, with no commands.
func testThinPoolFigures(t *testing.T, cl client.Client, c *cache.Cache) thinPoolFigures {
	t.Helper()
	return thinPoolFiguresOn(t, cl, c, nil)
}

// thinPoolFiguresOn is testThinPoolFigures running commands, woken at once.
func thinPoolFiguresOn(t *testing.T, cl client.Client, c *cache.Cache, commands utils.Commands) thinPoolFigures {
	t.Helper()
	log := logger.NewNop()
	cfg := &config.Config{NodeName: "own", CmdDeadlineDuration: time.Minute, ThrottleInterval: time.Millisecond}
	return newThinPoolFigures(cl, c, commands, cfg, log, monitoring.GetMetrics(""), clock.RealClock{}, lvg.NewVolumeUsageWriter(cl, c, "own", log), make(chan struct{}, 1))
}

// Every reader of the thin pool measurements gets one store and one source of
// the figures read from it: the figures publisher, the metadata extender, the
// last publisher of the sampler, and, by run, the discoverer and the
// reconciler of the groups and the reconcilers of the volumes. A reader given
// a source of its own would judge pools apart from the others: the extender
// would not see the requests admission leaves, and the reserve of a growth
// would not see the steps it queued.
func TestThinPoolFigureReadersShareOneSource(t *testing.T) {
	c := cache.New()
	figures := testThinPoolFigures(t, test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{}), c)
	require.Same(t, figures.store, figures.source.Figures)
	require.Same(t, c, figures.source.Cache)
	require.Same(t, figures.store, figures.sampler.Store)
	require.Same(t, figures.source, figures.publisher.Source)
	require.Same(t, figures.source, figures.extender.Source)
	require.NotEmpty(t, figures.sampler.Publishers)
	require.Same(t, figures.extender, figures.sampler.Publishers[len(figures.sampler.Publishers)-1], "the extender publishes last")
	require.Contains(t, figures.sampler.Publishers, thinpoolusage.Publisher(figures.publisher))
	// A pass of the sampler of the assembly, stored where its readers find
	// it: the empty store of another assembly holds no pass, and an ID of 0.
	require.NoError(t, figures.sampler.Measure(context.Background()))
	require.NotZero(t, figures.store.Latest().ID, "the store must hold a pass for the test to tell anything")
	cfgs := newThinPoolReconcilerConfigs(&config.Config{NodeName: "own"}, figures.store.Latest)
	require.Equal(t, figures.store.Latest(), cfgs.llv.PoolFigures())
	require.Equal(t, figures.store.Latest(), cfgs.llvExtender.PoolFigures())

	// run hands the source of the assembly to the discoverer and the
	// reconciler of the groups, and the store to the reconcilers of the
	// volumes; it builds no other source. It registers the runnables of the
	// assembly, the worker of the extender with the sampler, with the
	// manager it runs (addThinPoolFigures): without the worker, the steps the
	// extender queues are never taken.
	//
	// run builds the assembly and the writer of the occupied sizes on the
	// one cache it builds, the one the scanner fills
	// (TestMainUsesScannerAndProbeAssembly): the tests above hand the
	// assembly a cache themselves, and an assembly built on a cache of its
	// own would wait for a scan that never comes, so the agent would never
	// get ready. main.go builds one cache, never binds sdsCache again, and
	// builds no cache.Cache by a literal. A cache built by a function of
	// another file or package and handed in its place is not seen here; in
	// this tree no production file of the package but main.go builds one.
	f, err := parser.ParseFile(token.NewFileSet(), "main.go", mainSource, 0)
	require.NoError(t, err)
	var run *ast.FuncDecl
	for _, decl := range f.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "run" {
			run = fn
		}
	}
	require.NotNil(t, run)
	calls := map[string][]string{}
	ast.Inspect(run.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := sourceText(t, call.Fun)
		switch name {
		case "lvg.NewDiscoverer", "lvg.NewReconciler", "newThinPoolReconcilerConfigs", "lvg.NewPoolStatusSource":
			calls[name] = append(calls[name], sourceText(t, call.Args[len(call.Args)-1]))
		case "addThinPoolFigures", "newThinPoolFigures", "lvg.NewVolumeUsageWriter":
			calls[name] = append(calls[name], sourceText(t, call))
		}
		return true
	})
	require.Equal(t, map[string][]string{
		"lvg.NewDiscoverer":            {"poolStatusSource"},
		"lvg.NewReconciler":            {"poolStatusSource"},
		"newThinPoolReconcilerConfigs": {"figuresStore.Latest"},
		"newThinPoolFigures":           {"newThinPoolFigures(mgr.GetClient(), sdsCache, commands, cfgParams, log, metrics, figuresClock, volumeUsage, discoveryWakeups)"},
		"lvg.NewVolumeUsageWriter":     {"lvg.NewVolumeUsageWriter(mgr.GetClient(), sdsCache, cfgParams.NodeName, log)"},
		"addThinPoolFigures":           {"addThinPoolFigures(mgr, figures)"},
	}, calls)
	var builds, literals []string
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			if sourceText(t, n.Fun) == "cache.New" {
				builds = append(builds, sourceText(t, n))
			}
		case *ast.CompositeLit:
			if n.Type != nil && strings.TrimPrefix(sourceText(t, n.Type), "&") == "cache.Cache" {
				literals = append(literals, sourceText(t, n))
			}
		}
		return true
	})
	require.Equal(t, []string{"cache.New()"}, builds, "main.go builds one cache")
	require.Empty(t, literals, "main.go builds a cache.Cache by a literal")
	var caches []string
	ast.Inspect(f, func(n ast.Node) bool {
		if assignment, ok := n.(*ast.AssignStmt); ok {
			for _, lhs := range assignment.Lhs {
				if sourceText(t, lhs) == "sdsCache" {
					caches = append(caches, sourceText(t, assignment))
				}
			}
		}
		return true
	})
	require.Equal(t, []string{"sdsCache := cache.New()"}, caches, "run binds sdsCache once, to the cache it builds")
	var bound string
	ast.Inspect(run.Body, func(n ast.Node) bool {
		if assignment, ok := n.(*ast.AssignStmt); ok && len(assignment.Rhs) == 4 {
			bound = sourceText(t, assignment)
		}
		return true
	})
	require.Equal(t, "figuresStore, poolStatusSource, figuresSampler, metadataExtender := figures.store, figures.source, figures.sampler, figures.extender", bound)
}

// The metadata extender of the assembly measures a pool through the sampler
// the agent registers, under its lock: while a pass of that sampler is held in
// its publishers, a measurement through the extender runs no lvs, does not
// return, and waits for the lock of the sampler in its MeasurePool; once the
// pass is let go, it runs lvs of the Volume Group of the pool through the
// commands of the assembly and returns. A measurement through another sampler,
// or straight through its provider, would run lvs while the pass is held.
func TestMetadataExtenderMeasuresUnderTheLockOfTheRegisteredSampler(t *testing.T) {
	key := thinpoolusage.PoolKey{VG: "vg", Pool: "pool"}
	c := cache.New()
	lvs := test_utils.WithPoolFigures(t, []internal.LVData{
		{VGName: "vg", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Gi"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"},
		{VGName: "vg", LVName: "[pool_tmeta]", LVAttr: "ewi-ao----", LVSize: resource.MustParse("4Mi")},
	}, "0 12/100 1/8192 - rw discard_passdown queue_if_no_space -", nil)
	c.StoreLVs(lvs, bytes.Buffer{})
	c.StoreManagedVGs(slices.Values([]string{"vg"}))
	commands := mock_utils.NewMockCommands(gomock.NewController(t))
	var lvsRuns atomic.Int32
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		lvsRuns.Add(1)
		return slices.Clone(lvs), "lvs", bytes.Buffer{}, nil
	})
	figures := thinPoolFiguresOn(t, test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{}), c, commands)
	var added addedRunnables
	require.NoError(t, addThinPoolFigures(&added, figures))
	var runner *thinpoolusage.Sampler
	for _, runnable := range added {
		if s, ok := runnable.(*thinpoolusage.Sampler); ok {
			require.Nil(t, runner, "two samplers registered")
			runner = s
		}
	}
	require.NotNil(t, runner, "no sampler registered")
	held, release := make(chan uint64, 1), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	runner.Publishers = append([]thinpoolusage.Publisher{figuresPublisher(func(_ context.Context, p thinpoolusage.Pass) error {
		held <- p.ID
		<-release
		return nil
	})}, runner.Publishers...)

	ctx := context.Background()
	passed := make(chan error, 1)
	go func() { passed <- runner.Measure(ctx) }()
	var passID uint64
	select {
	case passID = <-held:
	case <-time.After(3 * time.Second):
		t.Fatal("the pass of the registered sampler did not reach its publishers")
	}
	measured := make(chan error, 1)
	var measurement thinpoolusage.Pass
	go func() {
		var err error
		measurement, err = figures.extender.MeasurePool(ctx, key)
		measured <- err
	}()
	frame := funcName((*thinpoolusage.Sampler).MeasurePool)
	deadline := time.Now().Add(3 * time.Second)
	for !waitsForLockIn(frame) {
		select {
		case err := <-measured:
			t.Fatalf("the measurement of the extender returned (%v) while the pass is held", err)
		default:
		}
		require.Zero(t, lvsRuns.Load(), "the measurement of the extender ran lvs while the pass is held")
		if time.Now().After(deadline) {
			t.Fatalf("the measurement of the extender is not seen waiting for a lock in %s while the pass is held", frame)
		}
		time.Sleep(time.Millisecond)
	}
	require.Zero(t, lvsRuns.Load(), "the measurement of the extender ran lvs while the pass is held")
	once.Do(func() { close(release) })
	select {
	case err := <-measured:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("the measurement of the extender did not return after the pass")
	}
	require.NoError(t, <-passed)
	require.Equal(t, int32(1), lvsRuns.Load(), "the measurement of the extender did not run lvs of the group of the pool once")
	pool, ok := measurement.Pools[key]
	require.True(t, ok, "the measurement of the extender holds no pool %v", key)
	require.True(t, pool.Active, "the measurement of the extender holds the pool inactive")
	require.Empty(t, pool.Error, "the measurement of the extender holds the pool unmeasured")
	require.Greater(t, measurement.ID, passID, "the measurement of the extender is not taken after the pass")
	t.Logf("the measurement of the extender waited in %s; lvs runs: 0 while the pass was held, %d after", frame, lvsRuns.Load())
}

// addedRunnables is a manager that keeps what is added to it.
type addedRunnables []manager.Runnable

func (r *addedRunnables) Add(runnable manager.Runnable) error {
	*r = append(*r, runnable)
	return nil
}

// funcName is the name of the function fn in a stack trace.
func funcName(fn any) string {
	return runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
}

// waitsForLockIn reports whether a goroutine waits for a sync.Mutex that
// the function frame locks itself, not one locked by a function it calls.
func waitsForLockIn(frame string) bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	for _, g := range strings.Split(string(buf), "\n\n") {
		lines := strings.Split(g, "\n")
		if !strings.Contains(lines[0], "[sync.Mutex.Lock") {
			continue
		}
		var calls []string // the function lines, innermost first
		for _, line := range lines[1:] {
			if !strings.HasPrefix(line, "\t") {
				calls = append(calls, line)
			}
		}
		for i := 0; i+1 < len(calls); i++ {
			if strings.HasPrefix(calls[i], "sync.(*Mutex).Lock(") {
				if strings.HasPrefix(calls[i+1], frame+"(") {
					return true
				}
				break
			}
		}
	}
	return false
}
