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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// failures is a set of publishers of a fixture, one per way a pass fails, that
// fail when told to and count the passes that reach them: a publisher that
// holds readiness (Measure returns its error), a ReadinessNeutral one, one
// that reports a failure from Publish without failing it (as the read of the
// recorded occupancy does), and one that hands its work off and reports its
// failure after the pass, when the test lets it (as the writer of usedSize
// does). The last one also calls, from within the pass it is handed, what the
// test puts in inPass, and is told when each pass ended (PassEndObserver),
// which it puts on ends.
type failures struct {
	mu      sync.Mutex
	fail    map[string]bool
	calls   map[string]int
	late    chan func()
	inPass  chan func()
	ends    chan time.Time
	reached atomic.Int64
}

// lateObserver is the last publisher of failures, told when each pass ended.
type lateObserver struct {
	publisherFunc
	ends chan time.Time
}

func (o lateObserver) PassEnded(_ uint64, ended time.Time) {
	select {
	case o.ends <- ended:
	default:
	}
}

var failureSources = []string{"publisher", "neutral", "reported", "late"}

func newFailures() *failures {
	return &failures{fail: map[string]bool{}, calls: map[string]int{}, late: make(chan func(), 8), inPass: make(chan func(), 8), ends: make(chan time.Time, 64)}
}

func (f *failures) failOnce(source string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[source] = true
}

func (f *failures) take(source string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[source]++
	failing := f.fail[source]
	f.fail[source] = false
	return failing
}

func (f *failures) count(source string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[source]
}

func (f *failures) publishers() []Publisher {
	return []Publisher{
		publisherFunc(func(context.Context, Pass) error {
			f.reached.Add(1)
			if f.take("publisher") {
				return errors.New("status write failed")
			}
			return nil
		}),
		neutralPublisher{func(context.Context, Pass) error {
			if f.take("neutral") {
				return errors.New("list failed")
			}
			return nil
		}},
		publisherFunc(func(ctx context.Context, _ Pass) error {
			if f.take("reported") {
				FailureReporter(ctx)()
			}
			return nil
		}),
		lateObserver{publisherFunc(func(ctx context.Context, _ Pass) error {
			select {
			case call := <-f.inPass:
				call()
			default:
			}
			if f.take("late") {
				f.late <- FailureReporter(ctx)
			}
			return nil
		}), f.ends},
	}
}

// startRetrying starts the sampler of x with the publishers of f, and the
// wake interval testWakeInterval, and returns the channel rearmed sends to
// once a pass is over.
func startRetrying(t *testing.T, x *fixture, f *failures) chan struct{} {
	t.Helper()
	return startRetryingEvery(t, x, f, testWakeInterval)
}

// startRetryingEvery is startRetrying with the wake interval given.
func startRetryingEvery(t *testing.T, x *fixture, f *failures, interval time.Duration) chan struct{} {
	t.Helper()
	rearmed := make(chan struct{}, 16)
	x.s.WakeInterval = interval
	x.s.rearmed = func() { rearmed <- struct{}{} }
	x.s.Publishers = f.publishers()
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
	return rearmed
}

// noPass checks that no pass started, without the clock moving, since the
// count of passes was want.
func noPass(t *testing.T, f *failures, want int64, what string) {
	t.Helper()
	time.Sleep(100 * time.Millisecond)
	if n := f.reached.Load(); n != want {
		t.Fatalf("%s: %d passes, want %d", what, n, want)
	}
}

// Each way a pass fails, once, brings a pass of its own RetryInterval after
// the failed pass ended, with no wake: the publisher that failed is called
// again, then. The failure the writer of usedSize reports comes after the pass
// ended, as the writer works outside of it.
func TestRetryAfterEachWayAPassFails(t *testing.T) {
	for _, source := range failureSources {
		t.Run(source, func(t *testing.T) {
			x := newFixture(t)
			f := newFailures()
			f.failOnce(source)
			rearmed := startRetrying(t, x, f)
			x.s.Wake()
			passOver(t, rearmed)
			ended := x.clock.Now()
			if source == "late" {
				select {
				case report := <-f.late:
					report()
				case <-time.After(2 * time.Second):
					t.Fatal("the late publisher did not hand its work off")
				}
			}
			x.clock.Step(RetryInterval - time.Millisecond)
			noPass(t, f, 1, "before the retry was due")
			x.clock.Step(time.Millisecond)
			passOver(t, rearmed)
			if got := f.count(source); got != 2 {
				t.Fatalf("the %s publisher was called %d times, want again on the retry", source, got)
			}
			if got := x.clock.Since(ended); got != RetryInterval {
				t.Fatalf("the retry came %s after the failed pass ended, want %s", got, RetryInterval)
			}
		})
	}
}

// A failure that becomes known after the pass ended, before the retry would be
// due, still brings the retry RetryInterval after the end of the pass, not
// after the failure came; one that comes later than that brings it at once.
func TestLateFailureRetriesFromTheEndOfThePass(t *testing.T) {
	for _, late := range []time.Duration{RetryInterval / 2, 2 * RetryInterval} {
		t.Run(late.String(), func(t *testing.T) {
			x := newFixture(t)
			f := newFailures()
			f.failOnce("late")
			rearmed := startRetrying(t, x, f)
			x.s.Wake()
			passOver(t, rearmed)
			ended := x.clock.Now()
			var report func()
			select {
			case report = <-f.late:
			case <-time.After(2 * time.Second):
				t.Fatal("the late publisher did not hand its work off")
			}
			x.clock.Step(late)
			report()
			if late < RetryInterval {
				x.clock.Step(RetryInterval - late - time.Millisecond)
				noPass(t, f, 1, "before the retry was due")
				x.clock.Step(time.Millisecond)
			}
			passOver(t, rearmed)
			if got := f.count("late"); got != 2 {
				t.Fatalf("the late publisher was called %d times, want again on the retry", got)
			}
			if got, want := x.clock.Since(ended), max(late, RetryInterval); got != want {
				t.Fatalf("the retry came %s after the failed pass ended, want %s", got, want)
			}
		})
	}
}

// A pass that does not fail calls off the retry of the failed pass before it:
// a failure, then a wake, whose pass does not fail before the retry was due,
// and no pass comes when the retry would have been due.
func TestSuccessfulPassCallsOffTheRetry(t *testing.T) {
	x := newFixture(t)
	f := newFailures()
	f.failOnce("publisher")
	rearmed := startRetrying(t, x, f)
	x.s.Wake()
	passOver(t, rearmed)
	x.s.Wake()
	x.clock.Step(testWakeInterval)
	passOver(t, rearmed)
	if n := f.reached.Load(); n != 2 {
		t.Fatalf("%d passes, want the failed one and the woken one", n)
	}
	x.clock.Step(RetryInterval)
	noPass(t, f, 2, "when the retry of the failed pass would have been due")
	x.clock.Step(3 * RetryInterval)
	noPass(t, f, 2, "long after")
}

// A pass that does not fail, and no wake after it: no pass comes, however long
// the node stays quiet. The sampler has no period.
func TestQuietAfterASuccessfulPass(t *testing.T) {
	x := newFixture(t)
	f := newFailures()
	rearmed := startRetrying(t, x, f)
	x.s.Wake()
	passOver(t, rearmed)
	for range 3 {
		x.clock.Step(RetryInterval)
		noPass(t, f, 1, "on a quiet node")
	}
}

// Two failures in a row bring two retries, each RetryInterval after the end
// of the pass before it.
func TestTwoFailuresBringTwoRetries(t *testing.T) {
	x := newFixture(t)
	f := newFailures()
	f.failOnce("neutral")
	rearmed := startRetrying(t, x, f)
	x.s.Wake()
	passOver(t, rearmed)
	f.failOnce("neutral")
	x.clock.Step(RetryInterval)
	passOver(t, rearmed)
	x.clock.Step(RetryInterval - time.Millisecond)
	noPass(t, f, 2, "before the second retry was due")
	x.clock.Step(time.Millisecond)
	passOver(t, rearmed)
	if got := f.count("neutral"); got != 3 {
		t.Fatalf("the neutral publisher was called %d times, want 3", got)
	}
	x.clock.Step(3 * RetryInterval)
	noPass(t, f, 3, "after the retry that did not fail")
}

// A retry reads the same scan as the pass it takes again, so its Started, and
// that of the pass it completes, is when that scan started: a retry does not
// make the figures look younger than the scan they come from.
func TestRetryKeepsTheStartOfTheScan(t *testing.T) {
	x := newFixture(t)
	scan := x.clock.Now()
	x.p.scanned(scan)
	f := newFailures()
	f.failOnce("publisher")
	rearmed := startRetrying(t, x, f)
	x.clock.Step(time.Second)
	x.s.Wake()
	passOver(t, rearmed)
	x.clock.Step(RetryInterval)
	passOver(t, rearmed)
	completed := x.s.Store.Completed()
	if completed.ID != 2 || !completed.Started.Equal(scan) {
		t.Fatalf("the retry completed pass %d started at %s, want pass 2 started when the scan did, %s", completed.ID, completed.Started, scan)
	}
}

// A failure reported after a later pass started is dropped, whether it comes
// while that pass runs or after it ended: that pass does the work again
// itself, and it did not fail.
func TestFailureOfAnEarlierPassIsDropped(t *testing.T) {
	for _, during := range []bool{true, false} {
		name := "after the later pass"
		if during {
			name = "during the later pass"
		}
		t.Run(name, func(t *testing.T) {
			x := newFixture(t)
			f := newFailures()
			f.failOnce("late")
			rearmed := startRetrying(t, x, f)
			x.s.Wake()
			passOver(t, rearmed)
			report := <-f.late
			reported := make(chan struct{})
			if during {
				f.inPass <- func() { report(); close(reported) }
			}
			x.s.Wake()
			x.clock.Step(testWakeInterval)
			passOver(t, rearmed)
			if during {
				select {
				case <-reported:
				default:
					t.Fatal("the failure of the first pass was not reported during the second")
				}
			} else {
				report()
			}
			x.clock.Step(RetryInterval)
			noPass(t, f, 2, "after the failure of the first pass came "+name)
		})
	}
}

// The wake interval and the retry count from the end of the pass, once Store
// records it complete, not from when its publishers returned: a reader of
// Store that holds it while the publishers finish, as Latest or Completed do
// as they copy a pass, delays that end, and the next pass comes no sooner for
// it. The last publisher takes the read lock of Store within the pass, the
// test waits until Measure waits for the lock to record the pass, moves the
// clock 4 s and lets it go: the publisher is told the pass ended then
// (PassEndObserver), a wake after the pass is served WakeInterval after it,
// and a failure the writer of usedSize reports a second later brings its
// retry RetryInterval after it.
func TestPauseCountsFromThePassRecorded(t *testing.T) {
	for _, late := range []bool{false, true} {
		name := "wake after a pass that did not fail"
		if late {
			name = "failure reported after the pass"
		}
		t.Run(name, func(t *testing.T) {
			x := newFixture(t)
			f := newFailures()
			if late {
				f.failOnce("late")
			}
			rearmed := startRetrying(t, x, f)
			held := make(chan struct{})
			f.inPass <- func() { x.s.Store.mu.RLock(); close(held) }
			x.s.Wake()
			var report func()
			if late {
				report = receiveReport(t, f)
			}
			receive(t, held, "the read lock of Store within the pass")
			// A writer waiting for the lock keeps new readers out.
			eventually(t, func() bool {
				if x.s.Store.mu.TryRLock() {
					x.s.Store.mu.RUnlock()
					return false
				}
				return true
			})
			x.clock.Step(4 * time.Second)
			x.s.Store.mu.RUnlock()
			passOver(t, rearmed)
			ended := x.clock.Now()
			select {
			case told := <-f.ends:
				if !told.Equal(ended) {
					t.Fatalf("the publisher was told the pass ended at %s, want %s, once it was recorded", told, ended)
				}
			default:
				t.Fatal("the publisher was not told when the pass ended")
			}
			pause := testWakeInterval
			if late {
				x.clock.Step(time.Second)
				report()
				pause = RetryInterval
			} else {
				x.s.Wake()
			}
			x.clock.Step(pause - x.clock.Since(ended) - time.Millisecond)
			noPass(t, f, 1, "a millisecond before the pause after the pass recorded")
			x.clock.Step(time.Millisecond)
			passOver(t, rearmed)
			if got := x.clock.Since(ended); got != pause {
				t.Fatalf("the next pass came %s after the pass was recorded, want %s", got, pause)
			}
		})
	}
}

// receiveReport returns the failure the late publisher of f handed off.
func receiveReport(t *testing.T, f *failures) func() {
	t.Helper()
	select {
	case report := <-f.late:
		return report
	case <-time.After(2 * time.Second):
		t.Fatal("the late publisher did not hand its work off")
		return nil
	}
}

// A failure reported while a wake waits for the wake interval brings the
// retry RetryInterval after the failed pass ended, not at the end of the
// interval: the wait takes the new due. Here the pass at 0 s hands its work
// off, a wake at 2 s waits for the interval of a minute, and the failure
// reported at 4 s brings the pass at 10 s.
func TestFailureReportedWhileAWakeWaitsBringsTheRetry(t *testing.T) {
	x := newFixture(t)
	f := newFailures()
	f.failOnce("late")
	holding := make(chan struct{}, 4)
	x.s.holding = func() { holding <- struct{}{} }
	rearmed := startRetryingEvery(t, x, f, time.Minute)
	x.s.Wake()
	passOver(t, rearmed)
	ended := x.clock.Now()
	report := receiveReport(t, f)
	x.clock.Step(2 * time.Second)
	x.s.Wake()
	receive(t, holding, "the hold of the wake")
	x.clock.Step(2 * time.Second)
	report()
	receive(t, holding, "the hold of the wake once the retry is due")
	x.clock.Step(RetryInterval - x.clock.Since(ended) - time.Millisecond)
	noPass(t, f, 1, "a millisecond before the retry was due")
	x.clock.Step(time.Millisecond)
	passOver(t, rearmed)
	if got := x.clock.Since(ended); got != RetryInterval {
		t.Fatalf("the retry came %s after the failed pass ended, want %s", got, RetryInterval)
	}
}

// A pass that does not fail leaves no timer behind: the sampler has no period,
// and it waits for a wake alone.
func TestNoTimerAfterASuccessfulPass(t *testing.T) {
	x := newFixture(t)
	f := newFailures()
	rearmed := startRetrying(t, x, f)
	x.s.Wake()
	passOver(t, rearmed)
	if x.clock.HasWaiters() {
		t.Fatal("a timer is armed after a pass that did not fail")
	}
}
