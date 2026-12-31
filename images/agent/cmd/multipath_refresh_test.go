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
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The periodic refresh of the unreadable multipath maps and the observer that
// carries their count to the gauge are wired in run, which no test executes;
// their behaviour is tested in the utils package. This guard keeps run
// connected to them: one observer installed with the gauge before the manager
// starts, and one runnable registered unconditionally that runs the refresh
// with the real clock and the named period. It catches a wiring dropped or
// rewired by accident, not every way the source could bypass it.
func TestMainRunsTheUnreadableMultipathRefresh(t *testing.T) {
	require.Equal(t, time.Minute, unreadableMultipathRefreshPeriod)

	f, err := parser.ParseFile(token.NewFileSet(), "main.go", mainSource, 0)
	require.NoError(t, err)
	var run *ast.FuncDecl
	for _, decl := range f.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "run" {
			run = fn
		}
	}
	require.NotNil(t, run)

	observer, refresher, start := -1, -1, -1
	for i, stmt := range run.Body.List {
		if expr, ok := stmt.(*ast.ExprStmt); ok && sourceText(t, expr) == "utils.SetUnreadableMultipathMapsObserver(metrics.SetUnreadableMultipathMaps)" {
			require.Equal(t, -1, observer, "one observer")
			observer = i
		}
		if assign, ok := stmt.(*ast.AssignStmt); ok && len(assign.Rhs) == 1 && sourceText(t, assign.Rhs[0]) == "mgr.Start(ctx)" {
			start = i
		}
		guard, ok := stmt.(*ast.IfStmt)
		if !ok {
			continue
		}
		init, ok := guard.Init.(*ast.AssignStmt)
		if !ok || len(init.Rhs) != 1 {
			continue
		}
		call, ok := init.Rhs[0].(*ast.CallExpr)
		if !ok || sourceText(t, call.Fun) != "mgr.Add" || len(call.Args) != 1 {
			continue
		}
		wrapper, ok := call.Args[0].(*ast.CallExpr)
		if !ok || sourceText(t, wrapper.Fun) != "manager.RunnableFunc" || len(wrapper.Args) != 1 {
			continue
		}
		body, ok := wrapper.Args[0].(*ast.FuncLit)
		if !ok || len(body.Body.List) == 0 {
			continue
		}
		if sourceText(t, body.Body.List[0]) != "utils.RefreshUnreadableMultipathDevicesEvery(ctx, log, clock.RealClock{}, unreadableMultipathRefreshPeriod)" {
			continue
		}
		require.Equal(t, -1, refresher, "one refresh runnable")
		require.Equal(t, "err != nil", sourceText(t, guard.Cond))
		require.Len(t, body.Body.List, 2)
		require.Equal(t, "return nil", sourceText(t, body.Body.List[1]))
		refresher = i
	}
	require.GreaterOrEqual(t, observer, 0, "run installs the observer of the unreadable multipath maps")
	require.GreaterOrEqual(t, refresher, 0, "run registers the periodic refresh of the unreadable multipath maps")
	require.GreaterOrEqual(t, start, 0, "run starts the manager")
	require.Less(t, observer, start, "the observer is installed before the manager starts the refresh")
	require.Less(t, refresher, start, "the refresh is registered before the manager starts")

	calls := 0
	ast.Inspect(f, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			switch sourceText(t, call.Fun) {
			case "utils.SetUnreadableMultipathMapsObserver", "utils.RefreshUnreadableMultipathDevicesEvery":
				calls++
			}
		}
		return true
	})
	require.Equal(t, 2, calls, "main.go installs no second observer and starts no second refresh")
	t.Log("checked the period, one observer and one refresh runnable at the top level of run before mgr.Start, and 2 calls of the two in main.go")
}
