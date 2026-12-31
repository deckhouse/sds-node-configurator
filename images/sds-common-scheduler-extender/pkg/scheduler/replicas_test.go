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

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

// countingIndexer stands for the manager's field indexer. Like the informer cache, it refuses a
// second registration of the same index. The pause widens the window in which concurrent first
// requests could each try to register it.
type countingIndexer struct {
	calls atomic.Int32
}

func (i *countingIndexer) IndexField(_ context.Context, _ client.Object, field string, _ client.IndexerFunc) error {
	time.Sleep(20 * time.Millisecond)
	if i.calls.Add(1) > 1 {
		return fmt.Errorf("indexer conflict: %s", field)
	}
	return nil
}

func testReplicaReader() *volumeReplicaReader {
	return newVolumeReplicaReader(&countingIndexer{})
}

// replicaGVK is the kind of a replica; the fake client resolves it only when its REST mapper does.
func replicaGVK() schema.GroupVersionKind {
	return srv.SchemeGroupVersion.WithKind("ReplicatedVolumeReplica")
}

// testRESTMapper serves the kinds the extender checks before reading them.
func testRESTMapper() *meta.DefaultRESTMapper {
	m := meta.NewDefaultRESTMapper(nil)
	m.Add(replicaGVK(), meta.RESTScopeRoot)
	return m
}

// withReplicaIndex adds the index listVolumeReplicas registers: the fake client takes indexes
// only when it is built.
func withReplicaIndex(b *fake.ClientBuilder) *fake.ClientBuilder {
	return b.WithIndex(&srv.ReplicatedVolumeReplica{}, IndexFieldRVRVolumeName, func(obj client.Object) []string {
		return []string{obj.(*srv.ReplicatedVolumeReplica).Spec.ReplicatedVolumeName}
	})
}

func volumeReplica(name, volume string) *srv.ReplicatedVolumeReplica {
	return &srv.ReplicatedVolumeReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       srv.ReplicatedVolumeReplicaSpec{ReplicatedVolumeName: volume},
	}
}

func replicaNames(replicas []srv.ReplicatedVolumeReplica) []string {
	names := make([]string, 0, len(replicas))
	for _, r := range replicas {
		names = append(names, r.Name)
	}
	return names
}

// The first requests arrive together: the index is registered exactly once, and every request
// reads the volume's replicas, and only them, by it.
func TestListVolumeReplicasRegistersTheIndexOnce(t *testing.T) {
	cl := withReplicaIndex(fake.NewClientBuilder().WithScheme(scheme.Scheme).WithRESTMapper(testRESTMapper())).
		WithObjects(volumeReplica("rv-1-0", "rv-1"), volumeReplica("rv-1-1", "rv-1"), volumeReplica("rv-2-0", "rv-2")).
		Build()
	indexer := &countingIndexer{}
	reader := newVolumeReplicaReader(indexer)

	const requests = 8
	var wg sync.WaitGroup
	errs := make([]error, requests)
	got := make([][]string, requests)
	for i := range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			replicas, err := reader.listVolumeReplicas(context.Background(), cl, "rv-1")
			errs[i], got[i] = err, replicaNames(replicas)
		}()
	}
	wg.Wait()

	require.NoError(t, errors.Join(errs...))
	require.EqualValues(t, 1, indexer.calls.Load())
	for i := range requests {
		require.ElementsMatch(t, []string{"rv-1-0", "rv-1-1"}, got[i], "request %d", i)
	}
}

// A kind that is not served yet is not marked as indexed: once it appears, the next request
// registers the index and reads by it.
func TestListVolumeReplicasRegistersTheIndexOnceTheKindIsServed(t *testing.T) {
	mapper := meta.NewDefaultRESTMapper(nil)
	cl := withReplicaIndex(fake.NewClientBuilder().WithScheme(scheme.Scheme).WithRESTMapper(mapper)).
		WithObjects(volumeReplica("rv-1-0", "rv-1")).
		Build()
	indexer := &countingIndexer{}
	reader := newVolumeReplicaReader(indexer)

	_, err := reader.listVolumeReplicas(context.Background(), cl, "rv-1")
	require.ErrorContains(t, err, "kind ReplicatedVolumeReplica is not served")
	require.Zero(t, indexer.calls.Load())

	mapper.Add(replicaGVK(), meta.RESTScopeRoot)
	for range 2 {
		replicas, err := reader.listVolumeReplicas(context.Background(), cl, "rv-1")
		require.NoError(t, err)
		require.Equal(t, []string{"rv-1-0"}, replicaNames(replicas))
		require.EqualValues(t, 1, indexer.calls.Load())
	}
}

const replicatedVolumeAPI = "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"

// replicaKindUses returns, for every place a file names the replica kind, the function it is in:
// ReplicatedVolumeReplica or ReplicatedVolumeReplicaList of the sds-replicated-volume API under
// any import name, a dot import included, and the string "ReplicatedVolumeReplica".
func replicaKindUses(fset *token.FileSet, file *ast.File) []string {
	alias := ""
	for _, imp := range file.Imports {
		if path, _ := strconv.Unquote(imp.Path.Value); path == replicatedVolumeAPI {
			alias = "v1alpha1"
			if imp.Name != nil {
				alias = imp.Name.Name
			}
		}
	}
	isKind := func(name string) bool {
		return name == "ReplicatedVolumeReplica" || name == "ReplicatedVolumeReplicaList"
	}
	var uses []string
	record := func(fn string, pos token.Pos) {
		uses = append(uses, fmt.Sprintf("%s (%s)", fn, fset.Position(pos)))
	}
	for _, decl := range file.Decls {
		fn := "package level"
		if f, ok := decl.(*ast.FuncDecl); ok {
			fn = f.Name.Name
			if f.Recv != nil && len(f.Recv.List) > 0 {
				fn = receiverTypeName(f.Recv.List[0].Type) + "." + fn
			}
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.SelectorExpr:
				if x, ok := n.X.(*ast.Ident); ok && alias != "" && x.Name == alias && isKind(n.Sel.Name) {
					record(fn, n.Pos())
				}
			case *ast.Ident:
				if alias == "." && isKind(n.Name) {
					record(fn, n.Pos())
				}
			case *ast.BasicLit:
				if n.Kind == token.STRING {
					if value, err := strconv.Unquote(n.Value); err == nil && value == "ReplicatedVolumeReplica" {
						record(fn, n.Pos())
					}
				}
			}
			return true
		})
	}
	return uses
}

func receiverTypeName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return receiverTypeName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return fmt.Sprintf("%T", expr)
}

// The replicas of a volume are read only by listVolumeReplicas: a read elsewhere would start the
// kind's informer before the index is registered, or list every replica of the cluster. The test
// parses every non-test Go file of the extender and requires every mention of the kind to be in
// that function.
//
// It guards against an oversight, not against intent, and it sees only the names: reading the
// kind by reflection or through an unstructured object whose kind is assembled at run time, or
// through a package outside this module that wraps the read, passes it. Test files are not read.
func TestOnlyListVolumeReplicasNamesTheReplicaKind(t *testing.T) {
	const allowed = "volumeReplicaReader.listVolumeReplicas"

	// The detector itself: a planted read under another import name and the kind as a string are
	// both reported.
	planted := `package p
import rv "` + replicatedVolumeAPI + `"
func plantedRead() { _ = rv.ReplicatedVolumeReplicaList{}; _ = "ReplicatedVolumeReplica" }
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "planted.go", planted, 0)
	require.NoError(t, err)
	require.Len(t, replicaKindUses(fset, file), 2, "the detector must report a planted read")

	root := filepath.Join("..", "..")
	files, uses := 0, 0
	var outside []string
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "testdata" || d.Name() == "vendor") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		files++
		for _, use := range replicaKindUses(fset, file) {
			uses++
			if !strings.HasPrefix(use, allowed+" ") {
				outside = append(outside, use)
			}
		}
		return nil
	})
	require.NoError(t, err)
	t.Logf("parsed %d files, found %d mentions of the replica kind", files, uses)
	require.Greater(t, files, 10, "the walk must reach the extender's sources")
	require.NotZero(t, uses, "listVolumeReplicas itself must be found")
	require.Empty(t, outside, "only %s may name the replica kind", allowed)
}
