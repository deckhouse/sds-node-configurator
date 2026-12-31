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
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func TestCompletionRequiresAllPublishers(t *testing.T) {
	x := newFixture(t)
	if err := measure(t, x); err != nil {
		t.Fatal(err)
	}
	completed := x.s.Store.Completed()
	x.clock.Step(time.Second)
	calls := 0
	x.s.Publishers = []Publisher{publisherFunc(func(_ context.Context, p Pass) error {
		calls++
		delete(p.Pools, PoolKey{VG: "vg", Pool: "a"})
		return nil
	}), publisherFunc(func(_ context.Context, p Pass) error {
		calls++
		if len(p.Pools) != 2 {
			t.Error("publisher changed shared pass")
		}
		return errors.New("conflict")
	})}
	if err := measure(t, x); err == nil {
		t.Fatal("publisher error lost")
	}
	if calls != 2 || x.s.Store.Completed().ID != completed.ID {
		t.Error("completion moved on publisher failure")
	}
	if x.s.Store.Latest().ID != 2 {
		t.Error("figures not stored before publishing")
	}
	x.s.Publishers = nil
	if err := measure(t, x); err != nil {
		t.Fatal(err)
	}
	if p := x.s.Store.Completed(); p.ID != 3 || p.Started.IsZero() || p.Ended.IsZero() {
		t.Fatal("completion identity/timestamps missing")
	}
}

// A failing publisher neither keeps the publishers after it from the pass nor
// hides their errors, and the pass is not complete while any of them fails.
func TestFailingPublisherDoesNotStarveOthers(t *testing.T) {
	x := newFixture(t)
	first, second := errors.New("first failed"), errors.New("second failed")
	var called []string
	x.s.Publishers = []Publisher{
		publisherFunc(func(context.Context, Pass) error { called = append(called, "first"); return first }),
		publisherFunc(func(context.Context, Pass) error { called = append(called, "second"); return second }),
		publisherFunc(func(context.Context, Pass) error { called = append(called, "third"); return nil }),
	}
	err := measure(t, x)
	if !reflect.DeepEqual(called, []string{"first", "second", "third"}) {
		t.Fatalf("publishers called %v, want all three", called)
	}
	if !errors.Is(err, first) || !errors.Is(err, second) {
		t.Fatalf("pass error %v does not carry both failures", err)
	}
	if x.s.Store.Completed().ID != 0 || x.s.Store.Latest().ID != 1 {
		t.Fatal("a pass with a failed publisher was recorded as complete")
	}
}

// A publisher finds in Store.Latest the very pass it is handed. The agent
// rests on that: the metadata extender wakes the reconcile of a group from
// Publish of the first pass started after its step, and the reconcile judges
// the room of the group on Store.Latest, so a pass stored only after the
// publishers would leave it judging the pass before the step.
func TestPublisherSeesItsOwnPassAsLatest(t *testing.T) {
	x := newFixture(t)
	var seen [][2]Pass
	x.s.Publishers = []Publisher{publisherFunc(func(_ context.Context, p Pass) error {
		seen = append(seen, [2]Pass{p, x.s.Store.Latest()})
		return nil
	})}
	for i := 0; i < 2; i++ {
		if err := measure(t, x); err != nil {
			t.Fatal(err)
		}
		x.clock.Step(RetryInterval)
	}
	if len(seen) != 2 {
		t.Fatalf("publisher called %d times over two passes, want 2", len(seen))
	}
	for _, s := range seen {
		handed, latest := s[0], s[1]
		if latest.ID != handed.ID || !latest.Started.Equal(handed.Started) {
			t.Fatalf("during Publish of pass %d (started %v) Store.Latest is pass %d (started %v): a group woken after a metadata step would be reconciled on the pass before the step",
				handed.ID, handed.Started, latest.ID, latest.Started)
		}
	}
}

// The error of a publisher that does not hold readiness leaves the pass
// complete and reaches OnNeutralError under its name instead of Measure; a
// failing publisher that holds readiness still keeps the pass incomplete, with
// a neutral one next to it.
func TestReadinessNeutralPublisher(t *testing.T) {
	x := newFixture(t)
	neutralErr, holdingErr := errors.New("neutral failed"), errors.New("holding failed")
	type report struct {
		name string
		err  error
	}
	var reports []report
	x.s.OnNeutralError = func(name string, err error) { reports = append(reports, report{name, err}) }
	var holding error
	called := 0
	x.s.Publishers = []Publisher{
		neutralPublisher{func(context.Context, Pass) error { called++; return neutralErr }},
		publisherFunc(func(context.Context, Pass) error { called++; return holding }),
	}

	if err := measure(t, x); err != nil {
		t.Fatalf("the error of a readiness-neutral publisher failed the pass: %v", err)
	}
	if called != 2 || x.s.Store.Completed().ID != 1 || x.s.Store.Completed().Ended.IsZero() {
		t.Fatalf("a pass with only a readiness-neutral failure was not recorded as complete (calls %d, completed %d)", called, x.s.Store.Completed().ID)
	}
	if len(reports) != 1 || reports[0].name != "neutral" || !errors.Is(reports[0].err, neutralErr) {
		t.Fatalf("OnNeutralError got %v, want the neutral publisher's error once", reports)
	}

	holding = holdingErr
	err := measure(t, x)
	if !errors.Is(err, holdingErr) || errors.Is(err, neutralErr) {
		t.Fatalf("pass error %v, want the holding publisher's error alone", err)
	}
	if x.s.Store.Completed().ID != 1 || x.s.Store.Latest().ID != 2 {
		t.Fatal("a pass whose publisher holding readiness failed was recorded as complete")
	}
	if len(reports) != 2 {
		t.Fatalf("OnNeutralError called %d times over two passes, want 2", len(reports))
	}

	// Without OnNeutralError the neutral error is dropped, not returned.
	x.s.OnNeutralError, holding = nil, nil
	if err := measure(t, x); err != nil || x.s.Store.Completed().ID != 3 {
		t.Fatalf("pass without OnNeutralError: err %v, completed %d", err, x.s.Store.Completed().ID)
	}
}

// Passes never overlap: a pass that is still in its publishers holds the next
// one, however many wakes and retries come meanwhile.
func TestPassesDoNotOverlap(t *testing.T) {
	x := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{}, 8)
	release := make(chan struct{})
	var active, maxActive atomic.Int64
	x.s.Publishers = []Publisher{publisherFunc(func(_ context.Context, _ Pass) error {
		n := active.Add(1)
		for {
			m := maxActive.Load()
			if n <= m || maxActive.CompareAndSwap(m, n) {
				break
			}
		}
		entered <- struct{}{}
		<-release
		active.Add(-1)
		return errors.New("failed, so that a retry is due as well")
	})}
	done := make(chan error, 1)
	go func() { done <- x.s.Start(ctx) }()
	x.s.Wake()
	receive(t, entered, "the first pass")
	for range 5 {
		x.s.Wake()
		x.clock.Step(RetryInterval)
	}
	time.Sleep(100 * time.Millisecond)
	if maxActive.Load() != 1 || x.s.Store.Latest().ID != 1 {
		t.Fatal("overlapping passes")
	}
	close(release)
	eventually(t, func() bool { return x.s.Store.Latest().ID >= 2 })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runnable did not stop")
	}
	if maxActive.Load() != 1 {
		t.Error("publishers overlapped")
	}
}

func TestAdmissionMeasurementPreservesPeriodicPass(t *testing.T) {
	x := newFixture(t)
	publications := 0
	x.s.Publishers = []Publisher{publisherFunc(func(context.Context, Pass) error { publications++; return nil })}
	if err := measure(t, x); err != nil {
		t.Fatal(err)
	}
	before := x.s.Store.Completed()
	latest := x.s.Store.Latest()
	reads := x.p.reads
	x.clock.Step(time.Second)
	pass, err := x.s.MeasurePool(context.Background(), PoolKey{VG: "vg", Pool: "healthy"})
	if err != nil {
		t.Fatal(err)
	}
	if len(pass.Pools) != 1 || !pass.Pools[PoolKey{VG: "vg", Pool: "healthy"}].Active || pass.Ended.IsZero() {
		t.Fatalf("invalid local pass: %+v", pass)
	}
	if publications != 1 || !reflect.DeepEqual(before, x.s.Store.Completed()) || !reflect.DeepEqual(latest, x.s.Store.Latest()) {
		t.Fatal("admission must not publish or advance periodic completion")
	}
	if x.p.reads != reads+1 {
		t.Fatalf("admission read the provider %d times, want once", x.p.reads-reads)
	}
	t.Log("checked one requested pool, zero extra publication, unchanged latest/completed figures")
}
