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
	"sync/atomic"
	"testing"
	"time"
)

const testWakeInterval = 3 * time.Second

// startWaking starts the sampler of a fixture, with the wake interval given
// and a publisher that counts the passes it is handed, and returns the count.
// rearmed receives once a pass is over and the sampler waits again: the clock
// is stepped only after that, or the step could land before the end of the
// pass the sampler counts from.
func startWaking(t *testing.T, x *fixture, interval time.Duration) (passes *atomic.Int64, rearmed chan struct{}) {
	t.Helper()
	passes = &atomic.Int64{}
	rearmed = make(chan struct{}, 16)
	x.s.WakeInterval = interval
	x.s.rearmed = func() { rearmed <- struct{}{} }
	x.s.Publishers = []Publisher{publisherFunc(func(context.Context, Pass) error { passes.Add(1); return nil })}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- x.s.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("runnable did not stop")
		}
	})
	return passes, rearmed
}

// passOver waits until a pass is over and the sampler waits again.
func passOver(t *testing.T, rearmed chan struct{}) {
	t.Helper()
	select {
	case <-rearmed:
	case <-time.After(2 * time.Second):
		t.Fatal("no pass ended")
	}
}

// settled waits until the sampler has had the time to run a pass it might run
// without the clock moving, and reports the number of passes then.
func settled(passes *atomic.Int64) int64 {
	time.Sleep(100 * time.Millisecond)
	return passes.Load()
}

// A wake runs a pass of its own: the first one at once, as no pass has ended
// yet. Without a wake no pass runs.
func TestWakeRunsAnExtraPass(t *testing.T) {
	x := newFixture(t)
	passes, rearmed := startWaking(t, x, testWakeInterval)
	if n := settled(passes); n != 0 {
		t.Fatalf("%d passes before any wake", n)
	}
	x.s.Wake()
	passOver(t, rearmed)
	if n, id := passes.Load(), x.s.Store.Completed().ID; n != 1 || id != 1 {
		t.Fatalf("the wake made %d passes, completed pass %d; want one completed pass", n, id)
	}
}

// A wake that comes before the sampler starts is kept, not lost: the cache
// it was raised for is read by the first pass.
func TestWakeBeforeStartIsKept(t *testing.T) {
	x := newFixture(t)
	x.s.Wake()
	passes, rearmed := startWaking(t, x, testWakeInterval)
	passOver(t, rearmed)
	if n := passes.Load(); n != 1 {
		t.Fatalf("%d passes for a wake before the start", n)
	}
}

// Any number of wakes within WakeInterval of the end of a pass make one pass,
// and that pass waits for the interval to run out: a storm of wakes costs one
// extra pass per interval.
func TestWakesWithinTheIntervalMakeOnePass(t *testing.T) {
	x := newFixture(t)
	holding := make(chan struct{}, 1)
	x.s.holding = func() { holding <- struct{}{} }
	passes, rearmed := startWaking(t, x, testWakeInterval)
	x.s.Wake()
	passOver(t, rearmed)
	ended := x.s.Store.Completed().Ended
	for range 100 {
		x.s.Wake()
	}
	receive(t, holding, "the wake timer before advancing the clock")
	x.clock.Step(testWakeInterval - time.Millisecond)
	if n := settled(passes); n != 1 {
		t.Fatalf("%d passes %s after the previous pass ended, before the wake interval", n, x.clock.Since(ended))
	}
	x.clock.Step(time.Millisecond)
	passOver(t, rearmed)
	if n := passes.Load(); n != 2 {
		t.Fatalf("%d passes once the wake interval ran out, want 2", n)
	}
	if got := x.s.Store.Latest().Started.Sub(ended); got != testWakeInterval {
		t.Fatalf("the woken pass started %s after the previous ended, want %s", got, testWakeInterval)
	}
	// The wakes were all served by that pass: none is left for another.
	x.clock.Step(testWakeInterval)
	if n := settled(passes); n != 2 {
		t.Fatalf("%d passes: the wakes before the second pass made more than one", n)
	}
}

// A woken pass that fails is taken again RetryInterval after it ended,
// without another wake: no period brings the next pass any more.
func TestRetryFollowsAFailedWokenPass(t *testing.T) {
	x := newFixture(t)
	passes, rearmed := startWaking(t, x, testWakeInterval)
	failing := true
	x.s.Publishers = append(x.s.Publishers, publisherFunc(func(context.Context, Pass) error {
		if failing {
			failing = false
			return errors.New("write failed")
		}
		return nil
	}))
	x.clock.Step(RetryInterval / 2)
	x.s.Wake()
	passOver(t, rearmed)
	ended := x.clock.Now()
	x.clock.Step(RetryInterval - time.Millisecond)
	if n := settled(passes); n != 1 {
		t.Fatalf("%d passes before the retry of the failed woken pass was due", n)
	}
	x.clock.Step(time.Millisecond)
	passOver(t, rearmed)
	if n := passes.Load(); n != 2 {
		t.Fatalf("%d passes once the retry was due, want 2", n)
	}
	if got := x.clock.Since(ended); got != RetryInterval {
		t.Fatalf("the retry came %s after the failed pass ended, want %s", got, RetryInterval)
	}
}

// Without a wake interval, each wake is still served by one pass: wakes
// collapse whatever the interval.
func TestWakeWithoutIntervalRunsOncePerWake(t *testing.T) {
	x := newFixture(t)
	passes, rearmed := startWaking(t, x, 0)
	x.s.Wake()
	passOver(t, rearmed)
	if n := settled(passes); n != 1 {
		t.Fatalf("%d passes for one wake", n)
	}
}

// A wake does not hold back the retry of a failed pass: a wake that comes
// after the pass, with WakeInterval ending after the retry is due, both counted
// from the end of that pass, gets its pass when the retry is due. The first
// pass is woken and fails; the second wake comes while no pass runs, so the
// sampler waits for the wake interval (holding) before the retry is due, and
// the retry reaches it there and not in the wait for the retry alone. The pass
// is seen by the publisher it calls, not by Latest.Started, which a pass on the
// same scan does not move.
func TestWakeYieldsToTheRetry(t *testing.T) {
	x := newFixture(t)
	x.p.scanned(x.clock.Now())
	holding := make(chan struct{}, 4)
	x.s.holding = func() { holding <- struct{}{} }
	passes, rearmed := startWaking(t, x, 6*RetryInterval)
	failing := true
	x.s.Publishers = append(x.s.Publishers, publisherFunc(func(context.Context, Pass) error {
		if failing {
			failing = false
			return errors.New("write failed")
		}
		return nil
	}))
	x.s.Wake()
	passOver(t, rearmed)
	ended := x.clock.Now()
	x.clock.Step(RetryInterval / 2)
	x.s.Wake()
	receive(t, holding, "the hold of the wake")
	if n := settled(passes); n != 1 {
		t.Fatalf("%d passes before the retry was due", n)
	}
	x.clock.Step(RetryInterval/2 - time.Millisecond)
	if n := settled(passes); n != 1 {
		t.Fatalf("%d passes a millisecond before the retry was due", n)
	}
	x.clock.Step(time.Millisecond)
	passOver(t, rearmed)
	if n := passes.Load(); n != 2 {
		t.Fatalf("%d passes once the retry was due, want 2", n)
	}
	if got := x.clock.Since(ended); got != RetryInterval {
		t.Fatalf("the pass after the wake came %s after the failed pass ended, want the retry, %s", got, RetryInterval)
	}
}
