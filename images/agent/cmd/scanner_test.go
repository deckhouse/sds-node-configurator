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
	_ "embed"
	"errors"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"
	crcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/scanner"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

type immediateManager struct{ ctx context.Context }

func (m immediateManager) Add(r manager.Runnable) error { return r.Start(m.ctx) }

func (immediateManager) GetCache() crcache.Cache {
	return &informertest.FakeInformers{Scheme: test_utils.NewFakeClient().Scheme()}
}

type firstPassScanner struct {
	hook    func(context.Context) error
	started bool
	called  bool
}

func (s *firstPassScanner) AddPostDiscoverHook(hook func(context.Context) error) error {
	if s.started {
		return errors.New("already started")
	}
	s.hook = hook
	return nil
}
func (*firstPassScanner) FirstDiscoveryCompleted() time.Time { return time.Time{} }
func (s *firstPassScanner) Run(ctx context.Context, _ logger.Logger, _ config.Config, _ *cache.Cache, _ *monitoring.Metrics, _ func(context.Context) (controller.Result, error)) error {
	s.started = true
	if s.hook == nil {
		return errors.New("first pass missed hook")
	}
	return s.hook(ctx)
}

func TestScannerSetupPrecedesActualRunnableStart(t *testing.T) {
	ctx := context.Background()
	s := &firstPassScanner{}
	err := addScanner(immediateManager{ctx}, s, func(hooks scanner.PostDiscoverRegistrar) {
		require.NoError(t, hooks.AddPostDiscoverHook(func(got context.Context) error { require.Equal(t, ctx, got); s.called = true; return nil }))
	}, func(ctx context.Context) error { return s.Run(ctx, logger.NewNop(), config.Config{}, nil, nil, nil) })
	require.NoError(t, err)
	require.True(t, s.started)
	require.True(t, s.called, "the first pass must see the hook registered by edition setup")
}

// Embedding binds the structural guard to the compiled source, including Go
// overlays, instead of reading a possibly different checkout at test runtime.
//
//go:embed main.go
var mainSource string

type probeManager struct {
	runnable      manager.Runnable
	health, ready map[string]healthz.Checker
	immediate     bool
	ctx           context.Context
}

func (m *probeManager) Add(r manager.Runnable) error {
	m.runnable = r
	if m.immediate {
		return r.Start(m.ctx)
	}
	return nil
}
func (*probeManager) GetCache() crcache.Cache {
	return &informertest.FakeInformers{Scheme: test_utils.NewFakeClient().Scheme()}
}
func (m *probeManager) AddHealthzCheck(name string, check healthz.Checker) error {
	m.health[name] = check
	return nil
}
func (m *probeManager) AddReadyzCheck(name string, check healthz.Checker) error {
	m.ready[name] = check
	return nil
}

type assemblyScanner struct {
	firstPassScanner
	first time.Time
	want  scannerRuntime
	t     *testing.T
}

func (s *assemblyScanner) FirstDiscoveryCompleted() time.Time { return s.first }
func (s *assemblyScanner) Run(ctx context.Context, log logger.Logger, cfg config.Config, c *cache.Cache, m *monitoring.Metrics, discover func(context.Context) (controller.Result, error)) error {
	require.Equal(s.t, s.want.log, log)
	require.Equal(s.t, s.want.cfg, cfg)
	require.Same(s.t, s.want.cache, c)
	require.Same(s.t, s.want.metrics, m)
	result, err := discover(ctx)
	require.NoError(s.t, err)
	require.Equal(s.t, controller.Result{RequeueAfter: 17 * time.Second}, result)
	return s.firstPassScanner.Run(ctx, log, cfg, c, m, discover)
}

type figuresPublisher func(context.Context, thinpoolusage.Pass) error

func (p figuresPublisher) Publish(ctx context.Context, pass thinpoolusage.Pass) error {
	return p(ctx, pass)
}

func TestScannerAndProbesUseRegisteredCallbacksAndFirstRun(t *testing.T) {
	for _, immediate := range []bool{false, true} {
		name := "deferred manager"
		if immediate {
			name = "immediate manager"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Unix(10000, 0)
			c := clocktesting.NewFakeClock(now)
			var discovers int
			runtime := scannerRuntime{log: logger.NewNop(), cfg: config.Config{NodeName: "node-one"}, cache: cache.New(), metrics: &monitoring.Metrics{}, discover: func(got context.Context) (controller.Result, error) {
				require.Equal(t, ctx, got)
				discovers++
				return controller.Result{RequeueAfter: 17 * time.Second}, nil
			}}
			s := &assemblyScanner{want: runtime, t: t}
			mgr := &probeManager{health: map[string]healthz.Checker{}, ready: map[string]healthz.Checker{}, immediate: immediate, ctx: ctx}
			figures := &thinpoolusage.Store{}
			provider := test_utils.InactivePools(runtime.cache.ExistingLVs)
			provider.Now = c.Now
			sampler := &thinpoolusage.Sampler{Provider: provider, Store: figures, Clock: c}
			require.NoError(t, sampler.Measure(ctx))
			commands, scans := map[string]time.Time{}, map[string]time.Time{}
			innerErr := errors.New("inner probe failed")
			req := &http.Request{}
			innerCalls := 0
			probes := scannerProbes{clock: c, figures: figures, outstandingCommands: func() map[string]time.Time { return commands }, outstandingScans: func() map[string]time.Time { return scans }, commandDeadline: 7 * time.Second, inner: func(got *http.Request) error {
				require.Same(t, req, got)
				innerCalls++
				return innerErr
			}, warn: func(string) {}}
			err := addScannerAndProbes(mgr, s, func(hooks scanner.PostDiscoverRegistrar) {
				require.NoError(t, hooks.AddPostDiscoverHook(func(got context.Context) error {
					require.Equal(t, ctx, got)
					s.called = true
					s.first = now.Add(-3 * time.Second)
					return nil
				}))
			}, runtime, probes)
			require.NoError(t, err)
			require.Len(t, mgr.health, 1)
			require.Len(t, mgr.ready, 1)
			require.NotNil(t, mgr.health["healthz"])
			require.NotNil(t, mgr.ready["readyz"])
			if !immediate {
				require.False(t, s.started)
				require.ErrorContains(t, mgr.ready["readyz"](req), "initial discovery")
				require.NoError(t, mgr.runnable.Start(ctx))
			}
			require.True(t, s.started)
			require.True(t, s.called, "the actual first Run must see edition hooks")
			require.Equal(t, 1, discovers)
			c.Step(time.Second)
			sampler.Publishers = []thinpoolusage.Publisher{figuresPublisher(func(context.Context, thinpoolusage.Pass) error { return errors.New("publication failed") })}
			require.ErrorContains(t, sampler.Measure(ctx), "publication failed")
			require.NotEqual(t, figures.Completed(), figures.Latest(), "failed publication must leave different completed and latest records")
			require.True(t, figures.Latest().Ended.IsZero())
			require.Equal(t, now, figures.Completed().Ended)
			require.NoError(t, mgr.ready["readyz"](req), "use completed figures, not the unpublished latest pass")
			require.ErrorIs(t, mgr.health["healthz"](req), innerErr)
			commands["lvcreate:vg/snapshot"] = now.Add(-time.Hour)
			require.NoError(t, mgr.health["healthz"](req), "every unfinished command suppresses liveness")
			require.Equal(t, 2, innerCalls, "the wrapped inner check is consulted even while its failure is suppressed")
			require.NoError(t, mgr.ready["readyz"](req), "non-scan commands must not affect readiness")
			scans["pvs"] = now.Add(-70*time.Second - time.Nanosecond)
			require.ErrorContains(t, mgr.ready["readyz"](req), "LVM scan pvs")
			delete(scans, "pvs")
			delete(commands, "lvcreate:vg/snapshot")
			c.Step(time.Hour)
			require.ErrorContains(t, mgr.ready["readyz"](req), "older than 5 minutes")
			require.ErrorIs(t, mgr.health["healthz"](req), innerErr, "figures freshness must not affect liveness")
			innerErr = nil
			require.NoError(t, mgr.health["healthz"](req), "stale figures must preserve a healthy inner check too")
		})
	}
	t.Log("checked both startup timings, registered probes, Run inputs, hooks, completed figures, all commands and scan-only readiness")
}

func sourceText(t *testing.T, n ast.Node) string {
	t.Helper()
	var b bytes.Buffer
	require.NoError(t, format.Node(&b, token.NewFileSet(), n))
	return b.String()
}

// Behavioral tests above execute the production assembly. This companion guard
// keeps run connected to it and to its real sources; it catches accidental
// rewiring of these explicit calls, not arbitrary interprocedural data flow.
func TestMainUsesScannerAndProbeAssembly(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "main.go", mainSource, 0)
	require.NoError(t, err)
	var run *ast.FuncDecl
	for _, decl := range f.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "run" {
			run = fn
		}
	}
	require.NotNil(t, run)
	var assembly *ast.CallExpr
	var constructions, registrations int
	for _, stmt := range run.Body.List {
		if assignment, ok := stmt.(*ast.AssignStmt); ok && len(assignment.Lhs) == 1 && sourceText(t, assignment.Lhs[0]) == "nodeScanner" {
			constructions++
			require.Equal(t, "scanner.NewScanner(commands, vgOwners, volumes)", sourceText(t, assignment.Rhs[0]))
		}
		if guard, ok := stmt.(*ast.IfStmt); ok {
			if init, ok := guard.Init.(*ast.AssignStmt); ok && len(init.Rhs) == 1 {
				if call, ok := init.Rhs[0].(*ast.CallExpr); ok && sourceText(t, call.Fun) == "addScannerAndProbes" {
					registrations++
					assembly = call
					require.Equal(t, "err != nil", sourceText(t, guard.Cond))
				}
			}
		}
	}
	require.Equal(t, 1, constructions)
	require.Equal(t, 1, registrations, "run must unconditionally register through the tested assembly")
	require.Len(t, assembly.Args, 5)
	require.Equal(t, "mgr", sourceText(t, assembly.Args[0]))
	require.Equal(t, "nodeScanner", sourceText(t, assembly.Args[1]))
	configure, ok := assembly.Args[2].(*ast.FuncLit)
	require.True(t, ok)
	require.Len(t, configure.Body.List, 1)
	require.Equal(t, "addLLVSReconciler(mgr, log, metrics, sdsCache, commands, thinPoolCfgs.llvs, hooks, nodeScanner.FirstDiscoveryCompleted, figuresSampler, poolStatusSource)", sourceText(t, configure.Body.List[0]))
	for arg, want := range map[int]map[string]string{
		3: {"log": "log", "cfg": "*cfgParams", "cache": "sdsCache", "metrics": "metrics", "discover": "onScan"},
		4: {"clock": "figuresClock", "figures": "figuresStore", "outstandingCommands": "utils.OutstandingCommands", "outstandingScans": "utils.OutstandingScans", "commandDeadline": "cfgParams.CmdDeadlineDuration", "inner": "healthz.Ping", "warn": "func(reason string) {\n\tlog.Warn(reason)\n}"},
	} {
		literal, ok := assembly.Args[arg].(*ast.CompositeLit)
		require.True(t, ok)
		got := map[string]string{}
		for _, element := range literal.Elts {
			kv, ok := element.(*ast.KeyValueExpr)
			require.True(t, ok)
			got[sourceText(t, kv.Key)] = sourceText(t, kv.Value)
		}
		require.Equal(t, want, got)
	}
	ast.Inspect(run.Body, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
				require.NotContains(t, []string{"Run", "AddHealthzCheck", "AddReadyzCheck"}, selector.Sel.Name, "run must not bypass the tested startup assembly")
			}
		}
		return true
	})
	t.Log("checked one scanner construction, one unconditional assembly call, 12 source bindings and absence of direct Run/probe-registration bypasses")
}

// mgr.Start blocks until the manager stops, so whatever run builds or
// registers after it exists only once the agent is shutting down: a scanner
// built there never runs, and its hooks and probes are never registered. The
// guard requires every call that builds the scanner or registers with the
// manager or the scanner, at any depth of run, to end before the one call of
// mgr.Start begins, and the scanner to be built and assembled by one call
// each. It compares positions in the source, which follow the
// order of execution in run as long as none of these calls sits in a deferred
// function, a goroutine or a closure called after mgr.Start. None does today:
// addLLVSReconciler sits in the closure that addScanner calls before it adds
// the scanner. A registration made in such a place, or inside a function run
// calls, is not seen here; the behavioral tests above run the assembly itself.
func TestRunStartsTheManagerAfterTheScannerIsAssembled(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "main.go", mainSource, 0)
	require.NoError(t, err)
	var run *ast.FuncDecl
	for _, decl := range f.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "run" {
			run = fn
		}
	}
	require.NotNil(t, run)
	registering := map[string]bool{
		"NewScanner": true, "addScannerAndProbes": true, "addLLVSReconciler": true,
		"AddPostDiscoverHook": true, "AddHealthzCheck": true, "AddReadyzCheck": true, "AddReconciler": true, "mgr.Add": true,
	}
	var starts []*ast.CallExpr
	var registrations []*ast.CallExpr
	ast.Inspect(run.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := ""
		switch fun := call.Fun.(type) {
		case *ast.Ident:
			name = fun.Name
		case *ast.SelectorExpr:
			name = fun.Sel.Name
			if sourceText(t, fun.X) == "mgr" {
				switch name {
				case "Start":
					starts = append(starts, call)
				case "Add":
					// A runnable added to the manager, too generic a name
					// to look for on any other receiver.
					name = "mgr.Add"
				}
			}
		}
		if registering[name] {
			registrations = append(registrations, call)
		}
		return true
	})
	require.Len(t, starts, 1, "run must start the manager exactly once")
	seen := map[string]int{}
	for _, call := range registrations {
		name := sourceText(t, call.Fun)
		require.Less(t, call.End(), starts[0].Pos(), "%s is called after mgr.Start", name)
		seen[name]++
	}
	for _, name := range []string{"scanner.NewScanner", "addScannerAndProbes", "addLLVSReconciler", "controller.AddReconciler", "mgr.Add"} {
		require.Positive(t, seen[name], "run no longer calls %s; the guard has to name what replaced it", name)
	}
	// The scanner is built and assembled once, on any branch: a second
	// assembly registers the LLVS reconciler again under the same name, which
	// controller-runtime refuses, and the agent does not start.
	for _, name := range []string{"scanner.NewScanner", "addScannerAndProbes", "addLLVSReconciler"} {
		require.Equal(t, 1, seen[name], "run calls %s %d times, at any depth; it must call it once", name, seen[name])
	}
	t.Logf("checked %d calls that build the scanner or register with the manager against the one mgr.Start", len(registrations))
}
