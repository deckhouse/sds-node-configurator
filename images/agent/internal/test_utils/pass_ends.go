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

package test_utils

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// PassEnds is a publisher of a thinpoolusage.Sampler that publishes nothing and
// records the passes the sampler tells it ended.
//
// A test that drives a sampler on a fake clock must not move the clock between
// the moment it sees a pass — handed to a publisher, or recorded completed in
// Store — and the moment the pass ends: the sampler reads the clock once more
// after Store records the pass, and the wake interval before the next pass
// counts from that reading. A step taken in between moves the start of the
// interval, and the next pass waits for a time the test does not step to.
// Await closes that gap.
type PassEnds struct {
	last atomic.Uint64
}

var (
	_ thinpoolusage.Publisher       = (*PassEnds)(nil)
	_ thinpoolusage.PassEndObserver = (*PassEnds)(nil)
)

func (e *PassEnds) Publish(context.Context, thinpoolusage.Pass) error { return nil }

// PassEnded records id. The sampler runs its passes one at a time, in the order
// of their IDs, so the last ID told covers every pass before it.
func (e *PassEnds) PassEnded(id uint64, _ time.Time) { e.last.Store(id) }

// Await waits until the pass id, or a later one, ended.
func (e *PassEnds) Await(t testing.TB, id uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for e.last.Load() < id {
		if time.Now().After(deadline) {
			t.Fatalf("the pass %d did not end; the last pass that ended is %d", id, e.last.Load())
		}
		time.Sleep(time.Millisecond)
	}
}
