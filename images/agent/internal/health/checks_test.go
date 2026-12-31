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

package health

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/healthz"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

func TestReadinessConjunctionAndBoundaries(t *testing.T) {
	now := time.Unix(10000, 0)
	for _, tc := range []struct {
		name              string
		first, start, end time.Time
		scans             map[string]time.Time
		deadline          time.Duration // CommandDeadline; 7 seconds when zero
		want              string
	}{
		{name: "fresh published figures", first: now.Add(-20 * time.Second), start: now.Add(-10 * time.Second), end: now},
		{name: "discovery missing despite fresh figures", start: now.Add(-10 * time.Second), end: now, want: "initial discovery"},
		{name: "figures missing", first: now.Add(-20 * time.Second), want: "no published figures"},
		{name: "started before discovery ended", first: now.Add(-20 * time.Second), start: now.Add(-21 * time.Second), end: now, want: "no published figures"},
		{name: "started exactly at discovery end", first: now.Add(-20 * time.Second), start: now.Add(-20 * time.Second), end: now, want: "no published figures"},
		{name: "started one nanosecond after discovery", first: now.Add(-20 * time.Second), start: now.Add(-20*time.Second + time.Nanosecond), end: now},
		{name: "exact freshness limit", first: now.Add(-320 * time.Second), start: now.Add(-300 * time.Second), end: now.Add(-290 * time.Second)},
		{name: "one nanosecond too old", first: now.Add(-320 * time.Second), start: now.Add(-300*time.Second - time.Nanosecond), end: now.Add(-290 * time.Second), want: "older than"},
		// The limit is 300 seconds whatever the deadline of LVM commands: ten
		// deadlines above it do not extend it, ten deadlines below it do not
		// shorten it, and it counts from the start of the scan, however
		// recently the pass on it ended.
		{name: "ten deadlines above the limit", first: now.Add(-320 * time.Second), start: now.Add(-301 * time.Second), end: now, deadline: 60 * time.Second, want: "older than"},
		{name: "ten deadlines below the limit", first: now.Add(-320 * time.Second), start: now.Add(-21 * time.Second), end: now, deadline: 2 * time.Second},
		{name: "scan past the limit with a fresh pass", first: now.Add(-320 * time.Second), start: now.Add(-301 * time.Second), end: now, want: "older than"},
		{name: "unfinished figures", first: now.Add(-20 * time.Second), start: now.Add(-10 * time.Second), want: "older than"},
		{name: "scan at configured limit", first: now.Add(-20 * time.Second), start: now.Add(-10 * time.Second), end: now, scans: map[string]time.Time{"pvs": now.Add(-70 * time.Second)}},
		{name: "logical volume command does not gate readiness", first: now.Add(-20 * time.Second), start: now.Add(-10 * time.Second), end: now, scans: map[string]time.Time{"lvremove:vg/lv": now.Add(-1000 * time.Second)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &Readiness{Clock: clocktesting.NewFakeClock(now), FirstDiscovery: func() time.Time { return tc.first }, CompletedFigures: func() thinpoolusage.Pass {
				return thinpoolusage.Pass{Started: tc.start, Ended: tc.end, Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{{VG: "vg", Pool: "bad"}: {Error: "unreadable"}}}
			}, OutstandingScans: func() map[string]time.Time { return tc.scans }, CommandDeadline: 7 * time.Second, Log: func(string) {}}
			if tc.deadline != 0 {
				r.CommandDeadline = tc.deadline
			}
			err := r.Check(nil)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
	for _, key := range []string{"pvs", "vgs", "lvs"} {
		t.Run("old "+key, func(t *testing.T) {
			r := &Readiness{Clock: clocktesting.NewFakeClock(now), FirstDiscovery: func() time.Time { return now.Add(-20 * time.Second) }, CompletedFigures: func() thinpoolusage.Pass { return thinpoolusage.Pass{Started: now.Add(-10 * time.Second), Ended: now} }, OutstandingScans: func() map[string]time.Time {
				return map[string]time.Time{key: now.Add(-70*time.Second - time.Nanosecond)}
			}, CommandDeadline: 7 * time.Second, Log: func(string) {}}
			require.ErrorContains(t, r.Check(nil), "LVM scan "+key)
		})
	}
}

func TestReadinessLogsChangedReasonAtMostOncePerMinute(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	first := time.Time{}
	pass := thinpoolusage.Pass{}
	var lines []string
	r := &Readiness{Clock: c, FirstDiscovery: func() time.Time { return first }, CompletedFigures: func() thinpoolusage.Pass { return pass }, OutstandingScans: func() map[string]time.Time { return nil }, CommandDeadline: time.Second, Log: func(s string) { lines = append(lines, s) }}
	require.Error(t, r.Check(nil))
	require.Len(t, lines, 1)
	require.Contains(t, lines[0], "initial discovery")
	first = c.Now()
	c.Step(time.Second)
	require.Error(t, r.Check(nil))
	require.Len(t, lines, 1)
	c.Step(59*time.Second - time.Nanosecond)
	require.Error(t, r.Check(nil))
	require.Len(t, lines, 1)
	c.Step(time.Nanosecond)
	require.Error(t, r.Check(nil))
	require.Len(t, lines, 2)
	require.Contains(t, lines[1], "no published figures")
	c.Step(time.Minute)
	require.Error(t, r.Check(nil))
	require.Len(t, lines, 2)
	pass = thinpoolusage.Pass{Started: c.Now(), Ended: c.Now()}
	require.NoError(t, r.Check(nil))
	require.Len(t, lines, 3)
	require.Contains(t, lines[2], "condition: ready")
	c.Step(301 * time.Second)
	require.Error(t, r.Check(nil))
	require.Len(t, lines, 4)
	require.Contains(t, lines[3], "older than")
	t.Logf("checked %d logged readiness transitions and exact throttle boundaries", len(lines))
}

func TestLivenessPreservesInnerUnlessAnyCommandIsUnfinished(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	running := map[string]time.Time{}
	sentinel := errors.New("inner failure")
	calls, logs := 0, 0
	request := &http.Request{}
	check := Liveness(c, func() map[string]time.Time { return running }, func(got *http.Request) error { require.Same(t, request, got); calls++; return sentinel }, func(string) { logs++ })
	require.ErrorIs(t, check(request), sentinel)
	require.Equal(t, 1, calls)
	running["lvcreate:vg/snapshot"] = c.Now().Add(-time.Hour)
	require.NoError(t, check(request))
	require.Equal(t, 2, calls, "the inner check is consulted while a command is unfinished")
	require.Equal(t, 1, logs)
	c.Step(time.Minute - time.Nanosecond)
	require.NoError(t, check(request))
	require.Equal(t, 1, logs)
	c.Step(time.Nanosecond)
	require.NoError(t, check(request))
	require.Equal(t, 2, logs)
	delete(running, "lvcreate:vg/snapshot")
	require.ErrorIs(t, check(request), sentinel)
	require.Equal(t, 5, calls)
	// No discovery or figures state is needed by liveness, even after a long stall.
	c.Step(time.Hour)
	require.NoError(t, Liveness(c, func() map[string]time.Time { return nil }, healthz.Ping, func(string) {})(nil))
}

func TestLivenessLogsSuppressionOnlyWhenInnerFails(t *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	running := map[string]time.Time{"lvremove:vg/lv": c.Now().Add(-time.Hour)}
	var innerErr error
	calls := 0
	var lines []string
	check := Liveness(c, func() map[string]time.Time { return running }, func(*http.Request) error { calls++; return innerErr }, func(s string) { lines = append(lines, s) })

	require.NoError(t, check(nil))
	require.Equal(t, 1, calls)
	require.Empty(t, lines, "a healthy inner check suppresses nothing, so there is nothing to log")

	c.Step(time.Hour)
	require.NoError(t, check(nil))
	require.Empty(t, lines, "a healthy inner check stays silent however long the command runs")

	innerErr = errors.New("inner failure")
	require.NoError(t, check(nil), "a failing inner check must not fail liveness while a command is unfinished")
	require.Equal(t, 3, calls)
	require.Equal(t, []string{"liveness restart suppressed while an LVM command is unfinished"}, lines)

	innerErr = nil
	c.Step(time.Minute)
	require.NoError(t, check(nil))
	require.Len(t, lines, 1, "the restart is no longer suppressed once the inner check is healthy again")
	t.Logf("checked %d inner calls and %d suppression lines", calls, len(lines))
}

func TestReadinessReasonLogKeepsSuppressedChanges(t *testing.T) {
	start := time.Unix(10000, 0)
	const prefix = "agent readiness condition: "
	run := func(t *testing.T, steps []struct {
		after  time.Duration
		reason string
	}) []string {
		t.Helper()
		var l reasonLog
		var lines []string
		now := start
		for _, s := range steps {
			now = now.Add(s.after)
			l.changed(now, s.reason, func(line string) { lines = append(lines, line) })
		}
		return lines
	}
	type step = struct {
		after  time.Duration
		reason string
	}

	t.Run("a reason that came and went within the minute is logged", func(t *testing.T) {
		lines := run(t, []step{{0, "A"}, {time.Second, "B"}, {time.Second, "A"}, {time.Minute, "A"}})
		require.Equal(t, []string{prefix + "A", prefix + "A (within the last minute it also was: B)"}, lines)
	})
	t.Run("a steady change is logged after the minute", func(t *testing.T) {
		lines := run(t, []step{{0, "A"}, {time.Second, "B"}, {59*time.Second - time.Nanosecond, "B"}})
		require.Equal(t, []string{prefix + "A"}, lines)
		lines = run(t, []step{{0, "A"}, {time.Second, "B"}, {59 * time.Second, "B"}})
		require.Equal(t, []string{prefix + "A", prefix + "B"}, lines)
	})
	t.Run("several suppressed reasons go into one line", func(t *testing.T) {
		lines := run(t, []step{{0, "A"}, {time.Second, "B"}, {time.Second, "C"}, {time.Second, "D"}, {time.Minute, "D"}, {time.Second, "D"}})
		require.Equal(t, []string{prefix + "A", prefix + "D (within the last minute it also was: B; C)"}, lines)
		// After the window the logged reasons are forgotten: the same reason
		// stays silent, and the next change carries no tail.
		lines = run(t, []step{{0, "A"}, {time.Second, "B"}, {time.Second, "C"}, {time.Second, "D"}, {time.Minute, "D"}, {time.Minute, "D"}, {time.Minute, "E"}})
		require.Equal(t, []string{prefix + "A", prefix + "D (within the last minute it also was: B; C)", prefix + "E"}, lines)
	})
	t.Run("suppressed reasons are kept up to the limit", func(t *testing.T) {
		steps := []step{{0, "first"}}
		var want []string
		for i := range maxSuppressedReasons + 2 {
			r := fmt.Sprintf("R%d", i)
			steps = append(steps, step{time.Second, r})
			if i < maxSuppressedReasons {
				want = append(want, r)
			}
		}
		steps = append(steps, step{time.Minute, "last"})
		lines := run(t, steps)
		require.Equal(t, []string{prefix + "first", prefix + "last (within the last minute it also was: " + strings.Join(want, "; ") + ")"}, lines)
		t.Logf("suppressed %d changes, kept %d", maxSuppressedReasons+2, len(want))
	})
}

func TestConcurrentHealthProbes(_ *testing.T) {
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	r := &Readiness{Clock: c, FirstDiscovery: func() time.Time { return time.Time{} }, CompletedFigures: func() thinpoolusage.Pass { return thinpoolusage.Pass{} }, Log: func(string) {}}
	live := Liveness(c, func() map[string]time.Time { return map[string]time.Time{"lvremove:vg/lv": c.Now()} }, healthz.Ping, func(string) {})
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				_ = r.Check(nil)
				_ = live(nil)
			}
		}()
	}
	wg.Wait()
}
