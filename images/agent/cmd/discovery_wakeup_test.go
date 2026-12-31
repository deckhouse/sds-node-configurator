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
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
)

// This guard catches accidental disconnection of the publisher from the shared
// discovery retry chain. Execution is checked by TestPoolPublicationWakesDiscoveryAndRetries.
func TestMainConnectsPoolPublicationToSharedDiscovery(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "main.go", mainSource, 0)
	require.NoError(t, err)
	declarations, publishers, receivers, chains := 0, 0, 0, 0
	ast.Inspect(f, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.AssignStmt:
			if len(node.Lhs) == 1 && sourceText(t, node.Lhs[0]) == "discoveryWakeups" {
				declarations++
				require.Equal(t, "make(chan struct{}, 1)", sourceText(t, node.Rhs[0]))
			}
			if len(node.Lhs) == 1 && sourceText(t, node.Lhs[0]) == "discover" {
				chains++
				require.Contains(t, sourceText(t, node.Rhs[0]), "controller.WithSingleRetryChain(")
			}
		case *ast.CompositeLit:
			if sourceText(t, node.Type) == "lvg.FiguresPublisher" {
				for _, element := range node.Elts {
					kv, ok := element.(*ast.KeyValueExpr)
					if ok && sourceText(t, kv.Key) == "DiscoveryWakeups" {
						publishers++
						require.Equal(t, "discoveryWakeups", sourceText(t, kv.Value))
					}
				}
			}
		case *ast.CallExpr:
			if sourceText(t, node.Fun) == "mgr.Add" && len(node.Args) == 1 &&
				sourceText(t, node.Args[0]) == "poolPublicationDiscoveryWakeup(log, discoveryWakeups, onFilter)" {
				receivers++
			}
		}
		return true
	})
	require.Equal(t, 1, declarations)
	require.Equal(t, 1, publishers)
	require.Equal(t, 1, receivers)
	require.Equal(t, 1, chains)
}

func TestPoolPublicationWakesDiscoveryAndRetries(t *testing.T) {
	for _, firstError := range []bool{false, true} {
		name := "success"
		if firstError {
			name = "error"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			log := logger.NewNop()
			wakeups := make(chan struct{}, 1)
			events := make(chan string, 8)
			var passes atomic.Int32
			discover := controller.WithSingleRetryChain(ctx, log, controller.DiscoveryPassName,
				controller.DiscoverInOrder(
					func(context.Context) (controller.Result, error) {
						pass := passes.Add(1)
						events <- "block-devices"
						if pass == 1 {
							return controller.Result{RequeueAfter: 10 * time.Millisecond}, nil
						}
						return controller.Result{}, nil
					},
					func(context.Context) (controller.Result, error) {
						events <- "volume-groups"
						if firstError && passes.Load() == 1 {
							return controller.Result{}, errors.New("transient discovery error")
						}
						return controller.Result{}, nil
					},
				),
			)
			done := make(chan error, 1)
			go func() { done <- poolPublicationDiscoveryWakeup(log, wakeups, discover).Start(ctx) }()
			defer func() {
				cancel()
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(2 * time.Second):
					t.Error("wakeup handler did not stop on cancellation")
				}
			}()
			// Exactly one notification must run the ordered pass and its interval retry.
			wakeups <- struct{}{}
			for _, want := range []string{"block-devices", "volume-groups", "block-devices", "volume-groups"} {
				select {
				case got := <-events:
					require.Equal(t, want, got)
				case <-time.After(2 * time.Second):
					t.Fatal("pool publication did not run discovery and its shared retry")
				}
			}
			require.EqualValues(t, 2, passes.Load())
		})
	}
}
