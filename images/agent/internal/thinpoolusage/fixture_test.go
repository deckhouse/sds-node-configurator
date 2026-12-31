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
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	clocktesting "k8s.io/utils/clock/testing"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// fakeProvider has the active thin pools vg/a and vg/healthy, and counts the
// reads made of it. A pass it reads started at started, or, while started is
// zero, when the read was made by clock.
type fakeProvider struct {
	mu      sync.Mutex
	reads   int
	clock   *clocktesting.FakeClock
	started time.Time
}

func (p *fakeProvider) pools() map[PoolKey]Pool {
	pools := map[PoolKey]Pool{}
	for _, name := range []string{"a", "healthy"} {
		pools[PoolKey{VG: "vg", Pool: name}] = Pool{LV: internal.LVData{VGName: "vg", LVName: name, LVAttr: "twi-a-tz--"}, Active: true, Volumes: map[string]Volume{}}
	}
	return pools
}

func (p *fakeProvider) ReadPools(context.Context, uint64) Reading {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reads++
	started := p.started
	if started.IsZero() {
		started = p.clock.Now()
	}
	return Reading{Pools: p.pools(), Started: started}
}

// scanned sets when the scan the passes read started.
func (p *fakeProvider) scanned(at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.started = at
}

func (p *fakeProvider) ReadPool(_ context.Context, _ uint64, key PoolKey) (map[PoolKey]Pool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reads++
	pools := map[PoolKey]Pool{}
	if pool, ok := p.pools()[key]; ok {
		pools[key] = pool
	}
	return pools, nil
}

// fixture is a sampler over a fakeProvider, on a fake clock.
type fixture struct {
	s     *Sampler
	p     *fakeProvider
	clock *clocktesting.FakeClock
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	x := &fixture{clock: clocktesting.NewFakeClock(time.Unix(1000, 0))}
	x.p = &fakeProvider{clock: x.clock}
	x.s = &Sampler{Provider: x.p, Store: &Store{}, Clock: x.clock}
	return x
}

func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatal("condition did not become true")
		}
		runtime.Gosched()
	}
}

func measure(t *testing.T, x *fixture) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- x.s.Measure(context.Background()) }()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("unexpected measurement stall")
		return nil
	}
}

type publisherFunc func(context.Context, Pass) error

func (f publisherFunc) Publish(c context.Context, p Pass) error { return f(c, p) }

type neutralPublisher struct{ publisherFunc }

func (neutralPublisher) ReadinessNeutral() string { return "neutral" }
