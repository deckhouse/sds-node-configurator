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

package thinpoolusage

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestMeasurementSourceBoundaries(t *testing.T) {
	overlay := map[string]string{}
	if path := os.Getenv("MEASUREMENT_SOURCE_OVERLAY"); path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var o struct{ Replace map[string]string }
		if err := json.Unmarshal(b, &o); err != nil {
			t.Fatal(err)
		}
		overlay = o.Replace
	}
	// The measurement package, under the import bans, and the wiring of the
	// agent; the names are banned in both.
	dirs := []struct {
		name, root  string
		measurement bool
	}{{"thinpoolusage", ".", true}, {"cmd", "../../cmd", false}}
	files := map[string]int{}
	imports := 0
	for _, dir := range dirs {
		root := dir.root
		err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			files[dir.name]++
			abs, err := filepath.Abs(path)
			if err != nil {
				return err
			}
			if replacement, ok := overlay[abs]; ok {
				path = replacement
			}
			f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			inPackage := dir.measurement
			for _, imp := range f.Imports {
				imports++
				name, _ := strconv.Unquote(imp.Path.Value)
				if inPackage && (name == "os/exec" || strings.Contains(name, "/repository") || strings.Contains(name, "/kubutils") || strings.HasSuffix(name, "/internal/utils")) {
					t.Errorf("measurement package imports forbidden process/API boundary %s", name)
				}
			}
			ast.Inspect(f, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && (id.Name == "UnreadableMultipathDevices" || id.Name == "RefreshUnreadableMultipathDevices" || id.Name == "DM_TARGET_MSG") {
					t.Errorf("measurement package/wiring uses forbidden %s", id.Name)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	scanned := make([]string, 0, len(dirs))
	for _, dir := range dirs {
		scanned = append(scanned, fmt.Sprintf("%s:%d", dir.name, files[dir.name]))
		if files[dir.name] == 0 {
			t.Errorf("source scan incomplete: no production files of %s scanned", dir.name)
		}
	}
	t.Logf("scanned production files by directory %s and %d direct imports in the measurement package and cmd; drift guard covers direct imports/identifier references, not reflection, function values or transitive external implementations", strings.Join(scanned, " "), imports)
}
