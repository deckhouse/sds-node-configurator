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
	"time"

	"k8s.io/utils/clock"
)

// RetryInterval is the time from the end of a failed pass to the pass that
// takes its work again.
const RetryInterval = 10 * time.Second

// Sampler takes the passes of the thin pool measurements. It has no period: a
// pass runs when Wake asks for one — the agent wakes it when a scan of LVM
// completes, on discovery, when the allocation limit of a pool changes and
// when snapshot admission asks the agent to extend the metadata of a pool for
// a snapshot — and RetryInterval after a pass that failed.
// A pass fails when Measure returns an error, when a ReadinessNeutral
// publisher fails, or when a part of the pass that runs outside of Publish,
// or does not fail it, reports its failure (FailureReporter). A pass that
// does not fail calls off the retry of the ones before it.
type Sampler struct {
	// Provider reads the figures of every pass and of every measurement of
	// a pool.
	Provider   Provider
	Store      *Store
	Clock      clock.Clock
	Publishers []Publisher
	OnError    func(error)
	// OnNeutralError receives the error of a ReadinessNeutral publisher with
	// its name; the pass completes regardless.
	OnNeutralError func(publisher string, err error)
	// WakeInterval is the least time from the end of a pass that did not
	// fail to a pass that Wake asks for.
	WakeInterval time.Duration
	mu           sync.Mutex // also serializes explicitly requested passes
	generation   uint64
	wakeInit     sync.Once
	wake         chan struct{}
	retry        retryState
	// rearmed, when set, is called by Start once a pass is over and the
	// timers are set again: tests step the fake clock only from then on.
	// holding, when set, is called once holdWake has set its timer.
	rearmed, holding func()
}

// retryState is the retry of a failed pass.
type retryState struct {
	mu sync.Mutex
	// at is when the retry is due; zero when none is.
	at time.Time
	// running is the ID of the pass Measure runs, zero when none runs, and
	// failed tells that a part of it reported its failure.
	running uint64
	failed  bool
	// last is the ID of the last pass Measure ran, and ended when it ended.
	last  uint64
	ended time.Time
	// changed tells Start that at changed.
	changedInit sync.Once
	changed     chan struct{}
}

func (r *retryState) changes() chan struct{} {
	r.changedInit.Do(func() { r.changed = make(chan struct{}, 1) })
	return r.changed
}

// poke tells Start that the retry changed; r.mu is held.
func (r *retryState) poke() {
	select {
	case r.changes() <- struct{}{}:
	default:
	}
}

func (s *Sampler) wakes() chan struct{} {
	s.wakeInit.Do(func() { s.wake = make(chan struct{}, 1) })
	return s.wake
}

// Wake asks Start for a pass. It never blocks. Wakes collapse: all those that
// come before the pass begins are served by that one pass. The first pass
// Start runs begins at once; a later one no sooner than WakeInterval after the
// previous pass ended, or when the retry of that pass, if it failed, is due,
// whichever comes first: a storm of wakes costs at most one pass per
// WakeInterval. A wake that comes while a pass runs asks for the next one, as
// that pass may have read the cache before the change.
func (s *Sampler) Wake() {
	select {
	case s.wakes() <- struct{}{}:
	default:
	}
}

type passContextKey struct{}

type passRef struct {
	s  *Sampler
	id uint64
}

// FailureReporter returns what a part of the pass ctx is handed to calls when
// it fails, if it runs outside of Publish or its failure does not fail the
// pass: the work of the pass is then taken again RetryInterval after the pass
// ended, or at once if that time has passed. A failure reported after a later
// pass started is dropped: that pass takes the work again itself. Outside of a
// pass the function does nothing.
func FailureReporter(ctx context.Context) func() {
	ref, ok := ctx.Value(passContextKey{}).(passRef)
	if !ok {
		return func() {}
	}
	return func() { ref.s.reportFailure(ref.id) }
}

func (s *Sampler) reportFailure(id uint64) {
	r := &s.retry
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case id == r.running:
		r.failed = true
	case r.running == 0 && id == r.last && r.at.IsZero():
		// A retry already due for the last pass is the one this failure
		// asks for: end sets none other than RetryInterval after the pass.
		r.at = r.ended.Add(RetryInterval)
		r.poke()
	}
}

// begin records the start of the pass id.
func (s *Sampler) begin(id uint64) {
	r := &s.retry
	r.mu.Lock()
	defer r.mu.Unlock()
	r.running, r.failed = id, false
}

// end records the end of the pass id at ended: a pass that failed sets the
// retry RetryInterval after ended, one that did not calls off the retry.
func (s *Sampler) end(id uint64, ended time.Time, failed bool) {
	r := &s.retry
	r.mu.Lock()
	defer r.mu.Unlock()
	failed = failed || r.failed
	r.running, r.failed, r.last, r.ended = 0, false, id, ended
	if failed {
		r.at = ended.Add(RetryInterval)
	} else {
		r.at = time.Time{}
	}
	r.poke()
}

// retryDue returns when the retry is due, zero when none is, and when the
// last pass ended, zero before the first one.
func (s *Sampler) retryDue() (due, ended time.Time) {
	r := &s.retry
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.at, r.ended
}

// Start runs the passes Wake asks for and the retries of the failed ones,
// one at a time, until ctx ends.
func (s *Sampler) Start(ctx context.Context) error {
	wake := s.wakes()
	for afterPass := false; ; afterPass = true {
		if !s.awaitPass(ctx, wake, afterPass) {
			return nil
		}
		// The pass reads the cache after this point, so it serves every
		// wake raised so far.
		select {
		case <-wake:
		default:
		}
		if err := s.Measure(ctx); err != nil && s.OnError != nil && ctx.Err() == nil {
			s.OnError(err)
		}
	}
}

// awaitPass waits until a pass is due: the retry of a failed pass, or a wake
// held by holdWake. It returns false when ctx ends.
func (s *Sampler) awaitPass(ctx context.Context, wake <-chan struct{}, afterPass bool) bool {
	changed := s.retry.changes()
	// The retry is read below; a change made before is in what is read.
	select {
	case <-changed:
	default:
	}
	for first := true; ; first = false {
		due, _ := s.retryDue()
		var retry <-chan time.Time
		var timer clock.Timer
		if !due.IsZero() {
			wait := due.Sub(s.Clock.Now())
			if wait <= 0 {
				return true
			}
			timer = s.Clock.NewTimer(wait)
			retry = timer.C()
		}
		if first && afterPass && s.rearmed != nil {
			s.rearmed()
		}
		select {
		case <-ctx.Done():
			stopTimer(timer)
			return false
		case <-retry:
			return true
		case <-changed:
			stopTimer(timer)
		case <-wake:
			stopTimer(timer)
			return s.holdWake(ctx, changed)
		}
	}
}

func stopTimer(t clock.Timer) {
	if t != nil {
		t.Stop()
	}
}

// holdWake waits until WakeInterval has passed since the previous pass ended
// (none before the first pass), or until the retry of that pass is due,
// whichever comes first. It returns false when ctx ends.
func (s *Sampler) holdWake(ctx context.Context, changed <-chan struct{}) bool {
	for {
		due, ended := s.retryDue()
		if ended.IsZero() {
			return true
		}
		wait := s.WakeInterval - s.Clock.Since(ended)
		if !due.IsZero() {
			wait = min(wait, due.Sub(s.Clock.Now()))
		}
		if wait <= 0 {
			return true
		}
		hold := s.Clock.NewTimer(wait)
		if s.holding != nil {
			s.holding()
		}
		select {
		case <-ctx.Done():
			hold.Stop()
			return false
		case <-hold.C():
			return true
		case <-changed:
			hold.Stop()
		}
	}
}

// Measure runs a pass: it reads the pools from Provider and hands them to every
// publisher. The pass is complete, and so recorded in Store, only when every
// publisher that holds readiness returned no error.
func (s *Sampler) Measure(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.next()
	reading := s.Provider.ReadPools(ctx, p.ID)
	p.Pools, p.Started = reading.Pools, reading.Started
	s.begin(p.ID)
	// Stored before the publishers run, so each of them finds in Store.Latest
	// the pass it is handed: the reconcile a publisher wakes (the metadata
	// extender wakes a group from Publish) judges the room on Store.Latest.
	s.Store.put(p, false)
	passCtx := context.WithValue(ctx, passContextKey{}, passRef{s: s, id: p.ID})
	var errs []error
	neutralFailed := false
	for _, pub := range s.Publishers {
		err := pub.Publish(passCtx, clonePass(p))
		if err == nil {
			continue
		}
		if neutral, ok := pub.(ReadinessNeutral); ok {
			neutralFailed = true
			if s.OnNeutralError != nil {
				s.OnNeutralError(neutral.ReadinessNeutral(), err)
			}
			continue
		}
		errs = append(errs, err)
	}
	err := errors.Join(errs...)
	if err == nil {
		p.Ended = s.Clock.Now()
		s.Store.put(p, true)
	}
	// The pass ends once Store records it: a reader of Store holding it
	// delays that, and the retry and the wake interval count from here.
	ended := s.Clock.Now()
	s.end(p.ID, ended, err != nil || neutralFailed)
	for _, pub := range s.Publishers {
		if observer, ok := pub.(PassEndObserver); ok {
			observer.PassEnded(p.ID, ended)
		}
	}
	return err
}

// MeasurePool obtains a fresh admission measurement through the same provider
// as the passes. It does not publish figures, and its Started, when its read
// began, is not that of a pass.
func (s *Sampler) MeasurePool(ctx context.Context, key PoolKey) (Pass, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.next()
	p.Started = s.Clock.Now()
	pools, err := s.Provider.ReadPool(ctx, p.ID, key)
	if err != nil {
		return Pass{}, err
	}
	p.Pools = pools
	p.Ended = s.Clock.Now()
	return p, nil
}

// next numbers a pass or the measurement of a pool, from one counter: a pass
// reads every pool, with the Started of the read of LVM they come from, the
// measurement of a pool reads the pool alone, Started when its read began.
func (s *Sampler) next() Pass {
	s.generation++
	return Pass{ID: s.generation}
}
