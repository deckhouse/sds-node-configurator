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
	"embed"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

//go:embed *.go
var packageSources embed.FS

// An informer or an index registered on the cache of the manager before it
// starts makes the manager wait for that informer to sync before it starts
// any runnable: with the API server unavailable, the startup activation of the
// Volume Groups and the re-tagging would wait for it too. The scanner waits
// for BlockDevice only inside its runnable (TestScannerWaitsForBlockDeviceCache).
//
// In controller-runtime v0.23.3 the informer is registered by
// internal.Informers.Get, which the cache calls from GetInformer,
// GetInformerForKind, IndexField (through GetInformer; mgr.GetFieldIndexer
// returns that cache), and Get and List, which add the informer of the kind
// they read. The client of the manager reads a cached kind through the same
// Get and List. The check flags a call of GetInformer, GetInformerForKind,
// IndexField or GetFieldIndexer, and a Get or List called right on the result
// of GetCache or GetClient, as in mgr.GetCache().List(...).
//
// The check reads the calls in the files of this package and guards against
// an author adding such a call here by accident. It does not follow calls or
// values: a registration made by a function of another package, or a read
// through a client or a cache kept in a variable (c := mgr.GetClient(), then
// c.Get of a cached kind before mgr.Start), is not seen.
func TestRunRegistersNoInformerOnTheCache(t *testing.T) {
	registering := map[string]bool{"GetInformer": true, "GetInformerForKind": true, "IndexField": true, "GetFieldIndexer": true}
	reading := map[string]bool{"Get": true, "List": true}
	cached := map[string]bool{"GetCache": true, "GetClient": true}
	files, err := fs.Glob(packageSources, "*.go")
	require.NoError(t, err)
	read := 0
	scannerWaits := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := packageSources.ReadFile(name)
		require.NoError(t, err)
		f, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
		require.NoError(t, err)
		read++
		ast.PreorderStack(f, nil, func(n ast.Node, stack []ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && (registering[sel.Sel.Name] || reading[sel.Sel.Name] && callsOneOf(sel.X, cached)) {
					if sourceText(t, call) == "mgr.GetCache().GetInformer(ctx, &v1alpha1.BlockDevice{})" &&
						insideScannerRunnable(t, stack) {
						scannerWaits++
						return true
					}
					t.Errorf("%s calls %s", name, sourceText(t, call.Fun))
				}
			}
			return true
		})
	}
	require.NotZero(t, read)
	require.Equal(t, 1, scannerWaits)
	t.Logf("read the calls of %d files of the package", read)
}

func insideScannerRunnable(t *testing.T, stack []ast.Node) bool {
	var scanner bool
	for i, n := range stack {
		switch node := n.(type) {
		case *ast.FuncDecl:
			scanner = node.Name.Name == "addScanner"
		case *ast.FuncLit:
			if scanner && i >= 2 {
				wrap, ok := stack[i-1].(*ast.CallExpr)
				add, registered := stack[i-2].(*ast.CallExpr)
				return ok && registered && sourceText(t, wrap.Fun) == "manager.RunnableFunc" && sourceText(t, add.Fun) == "mgr.Add"
			}
		}
	}
	return false
}

// callsOneOf reports whether x is a call of a method or function named in
// names, as mgr.GetCache() is.
func callsOneOf(x ast.Expr, names map[string]bool) bool {
	call, ok := x.(*ast.CallExpr)
	if !ok {
		return false
	}
	switch fun := call.Fun.(type) {
	case *ast.SelectorExpr:
		return names[fun.Sel.Name]
	case *ast.Ident:
		return names[fun.Name]
	}
	return false
}
