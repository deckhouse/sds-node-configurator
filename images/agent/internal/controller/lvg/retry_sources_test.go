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

package lvg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// fixedPools is a provider whose every pass finds the pools given, read when
// the clock says.
type fixedPools struct {
	pools map[thinpoolusage.PoolKey]thinpoolusage.Pool
	clock *clocktesting.FakeClock
}

func (p fixedPools) ReadPools(context.Context, uint64) thinpoolusage.Reading {
	return thinpoolusage.Reading{Pools: p.pools, Started: p.clock.Now()}
}

func (p fixedPools) ReadPool(_ context.Context, _ uint64, key thinpoolusage.PoolKey) (map[thinpoolusage.PoolKey]thinpoolusage.Pool, error) {
	return map[thinpoolusage.PoolKey]thinpoolusage.Pool{key: p.pools[key]}, nil
}

// startSampler starts a sampler with the publishers given, on a fake clock, and
// asks it for a pass.
func startSampler(t *testing.T, pools map[thinpoolusage.PoolKey]thinpoolusage.Pool, publishers ...thinpoolusage.Publisher) (*thinpoolusage.Sampler, *clocktesting.FakeClock) {
	t.Helper()
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	s := &thinpoolusage.Sampler{Provider: fixedPools{pools: pools, clock: c}, Store: &thinpoolusage.Store{}, Clock: c, Publishers: publishers, WakeInterval: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Start(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	s.Wake()
	return s, c
}

// gatedVolumeStatus holds every write of the status of an LVMLogicalVolume
// until the test answers it, on answers, with the error the write returns.
type gatedVolumeStatus struct {
	client.Client
	attempts chan struct{}
	answers  chan error
}

func (c gatedVolumeStatus) Status() client.SubResourceWriter {
	return gatedVolumeStatusWriter{SubResourceWriter: c.Client.Status(), owner: c}
}

type gatedVolumeStatusWriter struct {
	client.SubResourceWriter
	owner gatedVolumeStatus
}

func (w gatedVolumeStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if _, ok := obj.(*v1alpha1.LVMLogicalVolume); ok {
		w.owner.attempts <- struct{}{}
		if err := <-w.owner.answers; err != nil {
			return err
		}
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func expectAttempt(t *testing.T, attempts <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-attempts:
	case <-time.After(3 * time.Second):
		t.Fatalf("no write of usedSize %s", what)
	}
}

func expectNoAttempt(t *testing.T, attempts <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-attempts:
		t.Fatalf("a write of usedSize %s", what)
	case <-time.After(100 * time.Millisecond):
	}
}

// The writer of usedSize writes outside the pass, so its failure comes after
// the pass ended: here 4 seconds after. The pass is taken again
// thinpoolusage.RetryInterval after it ended, not after the failure came, and
// that pass writes usedSize again.
func TestVolumeUsageWriteFailureRetriesThePass(t *testing.T) {
	p, _, pass, _ := newPublication(t)
	gated := gatedVolumeStatus{Client: p.Client, attempts: make(chan struct{}, 4), answers: make(chan error, 4)}
	w := NewVolumeUsageWriter(gated, p.Source.Cache, p.Node, logger.NewNop())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	t.Cleanup(func() { cancel(); close(gated.answers); require.NoError(t, <-done) })
	s, c := startSampler(t, pass.Pools, w)
	expectAttempt(t, gated.attempts, "after the first pass")
	require.Eventually(t, func() bool { return s.Store.Completed().ID == 1 }, 3*time.Second, time.Millisecond, "the pass did not complete before its write")
	ended := c.Now()
	c.Step(4 * time.Second)
	gated.answers <- errors.New("the API server refused the write")
	c.Step(thinpoolusage.RetryInterval - 4*time.Second - time.Millisecond)
	expectNoAttempt(t, gated.attempts, "before the retry was due")
	c.Step(time.Millisecond)
	expectAttempt(t, gated.attempts, "on the retry")
	gated.answers <- nil
	require.Equal(t, thinpoolusage.RetryInterval, c.Since(ended))
}

// failingOnceList fails its first list of the LVMVolumeGroups, and counts the
// lists.
type failingOnceList struct {
	client.Reader
	lists atomic.Int32
}

func (c *failingOnceList) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if c.lists.Add(1) == 1 {
		return errors.New("the cache of the client is gone")
	}
	return c.Reader.List(ctx, list, opts...)
}

// The occupancy series of a pool the pass cannot measure and that has none in
// this process come from the LVMVolumeGroup status, which the publisher of the
// metrics lists. A list that fails does not fail the pass, and the pass is
// taken again thinpoolusage.RetryInterval after it ended, and lists again.
func TestRecordedOccupancyListFailureRetriesThePass(t *testing.T) {
	p, _, pass, _ := newPublication(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Error = "the pool is suspended"
	pass.Pools[key] = pool
	reader := &failingOnceList{Reader: p.Client}
	metrics := monitoring.PassPublisher{Metrics: monitoring.GetMetrics(t.Name()), Recorded: RecordedOccupancy{Client: reader, Node: p.Node, Log: logger.NewNop()}.Read}
	s, c := startSampler(t, pass.Pools, metrics)
	require.Eventually(t, func() bool { return s.Store.Completed().ID == 1 }, 3*time.Second, time.Millisecond, "the pass whose list failed did not complete")
	require.Equal(t, int32(1), reader.lists.Load())
	c.Step(thinpoolusage.RetryInterval - time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, int32(1), reader.lists.Load(), "a list before the retry was due")
	c.Step(time.Millisecond)
	require.Eventually(t, func() bool { return reader.lists.Load() == 2 }, 3*time.Second, time.Millisecond, "the retry did not list again")
}

// unreadFixture is an extender, on a fake clock, whose step of the pool of the
// fixture succeeds and whose reads of the volumes of its Volume Group after the
// step fail as long as failures is above zero, one per failure; the step is
// held until release is closed. reads counts the reads of the volumes.
type unreadFixture struct {
	e        *MetadataExtender
	pass     thinpoolusage.Pass
	clock    *clocktesting.FakeClock
	reads    atomic.Int32
	failures atomic.Int32
	steps    atomic.Int32
	release  chan struct{}
	once     sync.Once
	// While holdReads is set, a read of the volumes that starts alone waits
	// up to readOverlap for another to start next to it; overlap is the most
	// reads that ran at once.
	holdReads atomic.Bool
	inflight  atomic.Int32
	overlap   atomic.Int32
}

const readOverlap = 300 * time.Millisecond

// releaseStep lets the step held go on.
func (f *unreadFixture) releaseStep() { f.once.Do(func() { close(f.release) }) }

func newUnreadFixture(t *testing.T, failures int32) *unreadFixture {
	t.Helper()
	e, commands, pass, lvs := extensionFixture(t)
	f := &unreadFixture{e: e, pass: pass, clock: clocktesting.NewFakeClock(time.Unix(10000, 0)), release: make(chan struct{})}
	f.failures.Store(failures)
	e.Clock = f.clock
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
		f.steps.Add(1)
		<-f.release
		return "lvextend", nil
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		f.reads.Add(1)
		n := f.inflight.Add(1)
		defer f.inflight.Add(-1)
		for {
			old := f.overlap.Load()
			if n <= old || f.overlap.CompareAndSwap(old, n) {
				break
			}
		}
		if f.holdReads.Load() && n == 1 {
			deadline := time.Now().Add(readOverlap)
			for f.inflight.Load() == 1 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
		}
		if f.failures.Add(-1) >= 0 {
			return nil, "lvs", bytes.Buffer{}, fmt.Errorf("unable to read volume group logical volumes: %w", context.DeadlineExceeded)
		}
		grown := append([]internal.LVData(nil), lvs...)
		for i := range grown {
			if grown[i].LVName == "[pool_tmeta]" {
				grown[i].LVSize = resource.MustParse("256Mi")
			}
		}
		return grown, "lvs", bytes.Buffer{}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Start(ctx) }()
	t.Cleanup(func() { f.releaseStep(); cancel(); require.NoError(t, <-done) })
	return f
}

func (f *unreadFixture) awaitReads(t *testing.T, n int32, what string) {
	t.Helper()
	require.Eventually(t, func() bool { return f.reads.Load() >= n }, 3*time.Second, time.Millisecond, what)
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, n, f.reads.Load(), what)
}

func (f *unreadFixture) noRead(t *testing.T, n int32, what string) {
	t.Helper()
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, n, f.reads.Load(), what)
}

// A read of the Volume Group after a metadata step that fails leaves the group
// to be read again, and the worker of the extender reads it again by itself:
// RetryInterval after the end of the pass whose step it was, though the failure
// became known after that pass ended, and RetryInterval after each read that
// failed again, however quiet the node is. A successful pass in between does
// not take the read off. Once the group is read, no read is due: the worker
// has no timer left. No read moves the start of the scan the figures count
// their age from, and the step is not taken again.
func TestUnreadGroupIsReadAgainByItself(t *testing.T) {
	f := newUnreadFixture(t, 3)
	_, _, scanned := f.e.Source.Cache.MeasurementSnapshot()
	require.NoError(t, f.e.Publish(context.Background(), f.pass))
	require.Eventually(t, func() bool { return f.steps.Load() == 1 }, 3*time.Second, time.Millisecond, "no step was taken for the test to tell anything")
	ended := f.clock.Now()
	f.clock.Step(4 * time.Second)
	f.releaseStep()
	f.awaitReads(t, 1, "the read after the step")

	f.clock.Step(thinpoolusage.RetryInterval - 4*time.Second - time.Millisecond)
	f.noRead(t, 1, "a read before it was due")
	f.clock.Step(time.Millisecond)
	f.awaitReads(t, 2, "the read due from the end of the pass")
	require.Equal(t, thinpoolusage.RetryInterval, f.clock.Since(ended))

	// A pass that finds nothing to do wakes the worker, which reads the group
	// again; the read fails, and the next is due RetryInterval after it.
	f.clock.Step(time.Second)
	pass := f.pass
	pool := pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}]
	pool.Status.MetadataUsedBytes = 1
	pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}] = pool
	require.NoError(t, f.e.Publish(context.Background(), pass))
	f.awaitReads(t, 3, "the read of a pass")
	f.clock.Step(thinpoolusage.RetryInterval - time.Millisecond)
	f.noRead(t, 3, "a read before the next one was due")
	f.clock.Step(time.Millisecond)
	f.awaitReads(t, 4, "the read due after the one that failed again")

	require.Eventually(t, func() bool {
		f.e.mu.Lock()
		defer f.e.mu.Unlock()
		return len(f.e.unread) == 0
	}, 3*time.Second, time.Millisecond, "the read that succeeded left the group unread")
	require.Eventually(t, func() bool { return !f.clock.HasWaiters() }, 3*time.Second, time.Millisecond, "the worker keeps a timer with nothing to read")
	f.clock.Step(3 * thinpoolusage.RetryInterval)
	f.noRead(t, 4, "a read with nothing left to read")
	_, _, after := f.e.Source.Cache.MeasurementSnapshot()
	require.True(t, after.Equal(scanned), "the reads moved the start of the scan from %s to %s", scanned, after)
	require.Equal(t, int32(1), f.steps.Load(), "the step was taken again")
}

// A read of the group that falls due while the worker is still busy with the
// step that left the group unread comes at once when the worker is free, on
// the clock as it stands, and from the worker alone: no second read of the
// same group runs next to it. Here the read after the step fails 12 seconds
// after the pass ended, past the time the next read was due.
func TestUnreadGroupDueWhileTheWorkerIsBusyIsReadOnceAtOnce(t *testing.T) {
	f := newUnreadFixture(t, 1)
	f.holdReads.Store(true)
	require.NoError(t, f.e.Publish(context.Background(), f.pass))
	require.Eventually(t, func() bool { return f.steps.Load() == 1 }, 3*time.Second, time.Millisecond, "no step was taken for the test to tell anything")
	f.clock.Step(thinpoolusage.RetryInterval + 2*time.Second)
	f.releaseStep()
	require.Eventually(t, func() bool { return f.reads.Load() >= 2 }, 3*time.Second, time.Millisecond, "the read due was not made once the worker was free")
	time.Sleep(readOverlap + 100*time.Millisecond)
	require.Equal(t, int32(2), f.reads.Load(), "the read after the step and the one due")
	require.Equal(t, int32(1), f.overlap.Load(), "two reads of the group ran at once")
	require.Eventually(t, func() bool {
		f.e.mu.Lock()
		defer f.e.mu.Unlock()
		return len(f.e.unread) == 0
	}, 3*time.Second, time.Millisecond, "the read that succeeded left the group unread")
}

// The read of a group left unread is due RetryInterval after the end of the
// pass whose step left it so, however many passes end while the step runs:
// the sampler numbers the passes and the measurements of single pools from
// one counter, so the passes that end meanwhile can be far apart in number
// from the one that queued the step.
func TestUnreadGroupKeepsTheDueOfItsPassWhileOtherPassesEnd(t *testing.T) {
	f := newUnreadFixture(t, 1)
	f.pass.ID = 1
	require.NoError(t, f.e.Publish(context.Background(), f.pass))
	require.Eventually(t, func() bool { return f.steps.Load() == 1 }, 3*time.Second, time.Millisecond, "no step was taken for the test to tell anything")
	ended := f.clock.Now()
	f.clock.Step(4 * time.Second)
	for id := f.pass.ID + 2; id <= f.pass.ID+32; id += 2 {
		later := f.pass
		later.ID = id
		require.NoError(t, f.e.Publish(context.Background(), later))
	}
	f.releaseStep()
	f.awaitReads(t, 1, "the read after the step")
	f.clock.Step(thinpoolusage.RetryInterval - 4*time.Second - time.Millisecond)
	f.noRead(t, 1, "a read before it was due")
	f.clock.Step(time.Millisecond)
	f.awaitReads(t, 2, "the read due from the end of the pass that queued the step")
	require.Equal(t, thinpoolusage.RetryInterval, f.clock.Since(ended))
}

// A read of a group left unread that falls due while the worker is busy with a
// step comes before the next step the worker has queued: while the group stays
// outdated no pass divides its room, so a read put off until the queue is
// worked through would keep the room of the group closed for the length of
// every step queued behind it. Here two pools of the group have a step queued
// by one pass; the read after the first step fails 12 seconds after that pass
// ended, past the time the next read was due.
func TestUnreadGroupDueIsReadBeforeTheNextQueuedStep(t *testing.T) {
	e, commands, pass, lvs := extensionFixture(t)
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	e.Clock = c
	second := lvs[0]
	second.LVName, second.MetadataLv = "second", "[second_tmeta]"
	lvs = append(lvs, second, internal.LVData{VGName: "one", VGUuid: "1", LVName: "[second_tmeta]", LVSize: resource.MustParse("128Mi")})
	e.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	group := mustGroup(t, e.Client)
	group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "second", Size: "1Ti", AllocationLimit: "150%"})
	require.NoError(t, e.Client.Update(context.Background(), &group))
	pool := pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}]
	pool.LV = second
	pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "second"}] = pool

	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	events := make(chan string, 10)
	var steps, reads atomic.Int32
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", gomock.Any(), gomock.Any()).Times(2).DoAndReturn(func(_ context.Context, _, name string, _ uint64) (string, error) {
		if steps.Add(1) == 1 {
			close(entered)
			<-release
		} else {
			events <- "step of " + name
		}
		return "lvextend", nil
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		if reads.Add(1) == 1 {
			return nil, "lvs", bytes.Buffer{}, errors.New("lvs exited without a report")
		}
		events <- "read of the group"
		return lvs, "lvs", bytes.Buffer{}, nil
	})
	require.NoError(t, e.Publish(context.Background(), pass))
	e.mu.Lock()
	queued := len(e.queue)
	e.mu.Unlock()
	require.Equal(t, 2, queued, "the pass queued no step for each of the two pools for the test to tell anything")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Start(ctx) }()
	t.Cleanup(func() {
		once.Do(func() { close(release) })
		cancel()
		require.NoError(t, <-done)
	})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("the first step was not taken")
	}
	c.Step(thinpoolusage.RetryInterval + 2*time.Second)
	once.Do(func() { close(release) })
	for _, want := range []string{"read of the group", "step of second"} {
		select {
		case got := <-events:
			require.Equal(t, want, got, "the read due when the first step ended did not come before the next step")
		case <-time.After(3 * time.Second):
			t.Fatalf("no %s", want)
		}
	}
}

// unreadEvent is a step or a read of the volumes of a Volume Group, and when
// it came on the clock of the extender, counted from its start.
type unreadEvent struct {
	what string
	at   time.Duration
}

// unreadGroups is the extender of extensionFixture on a fake clock with one
// group per Volume Group named, each with the pool "pool" of the fixture in
// spec.thinPools; passes[vg] measures the pool of vg alone, and all measures
// them all. Every step succeeds; the step of the group hold, if any, waits
// until release is closed. fail says whether the nth read of the volumes of a
// group, from 1, fails; the first is the read after its step. Each step and
// each read is put on events as it starts. The worker is not started until
// run.
//
// With ops set, a step or a read goes to ops instead, as it ends (unreadOp):
// it takes the time takes says on the clock, and during, if set, is called
// at its end, before the worker gets its outcome.
type unreadGroups struct {
	e       *MetadataExtender
	clock   *clocktesting.FakeClock
	start   time.Time
	passes  map[string]thinpoolusage.Pass
	all     thinpoolusage.Pass
	events  chan unreadEvent
	release chan struct{}
	once    sync.Once
	ops     chan unreadOp
	takes   func(op unreadOp, n int32) time.Duration
	during  func(op unreadOp, n int32)
}

// unreadOp is a step or a read of the volumes of a group the worker made, its
// start and end on the clock of the extender, counted from its start, and
// whether the read failed; or, with publish set, a Publish at the end of one.
type unreadOp struct {
	step, publish bool
	vg            string
	start, end    time.Duration
	failed        bool
}

// event puts the step or read of vg, the nth of the group for a read, on
// events, or makes it take its time and puts it on ops.
func (f *unreadGroups) event(step bool, vg string, n int32, failed bool) {
	op := unreadOp{step: step, vg: vg, start: f.clock.Since(f.start), failed: failed}
	if f.ops == nil {
		what := "read of "
		if step {
			what = "step of "
		}
		f.events <- unreadEvent{what + vg, op.start}
		return
	}
	if d := f.takes(op, n); d > 0 {
		f.clock.Step(d)
	}
	op.end = f.clock.Since(f.start)
	f.ops <- op
	if f.during != nil {
		f.during(op, n)
	}
}

func newUnreadGroups(t *testing.T, vgs []string, hold string, fail func(vg string, n int32) bool) *unreadGroups {
	t.Helper()
	require.Equal(t, "one", vgs[0], "the group of the fixture comes first")
	e, commands, pass, lvs := extensionFixture(t)
	f := &unreadGroups{e: e, clock: clocktesting.NewFakeClock(time.Unix(10000, 0)), passes: map[string]thinpoolusage.Pass{}, events: make(chan unreadEvent, 64), release: make(chan struct{})}
	f.start = f.clock.Now()
	e.Clock = f.clock
	base := mustGroup(t, e.Client)
	one := *e.Source.Cache.FindVG("one")
	pool := pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}]
	f.all = pass
	f.all.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{}
	var allVGs []internal.VGData
	var allLVs []internal.LVData
	for i, name := range vgs {
		uuid := fmt.Sprint(i + 1)
		vg := one
		vg.VGName, vg.VGUUID = name, uuid
		allVGs = append(allVGs, vg)
		groupLVs := make([]internal.LVData, len(lvs))
		for j, lv := range lvs {
			lv.VGName, lv.VGUuid = name, uuid
			groupLVs[j] = lv
		}
		allLVs = append(allLVs, groupLVs...)
		if name != "one" {
			commands.EXPECT().GetVG(name).AnyTimes().Return(vg, "vgs", bytes.Buffer{}, nil)
			group := base.DeepCopy()
			group.Name, group.ResourceVersion, group.UID = fmt.Sprintf("group-%d", i+1), "", ""
			group.Spec.ActualVGNameOnTheNode, group.Status.VGUuid = name, uuid
			require.NoError(t, e.Client.Create(context.Background(), group))
		}
		key := thinpoolusage.PoolKey{VG: name, Pool: "pool"}
		groupPool := pool
		groupPool.LV = groupLVs[0]
		alone := pass
		alone.Pools = map[thinpoolusage.PoolKey]thinpoolusage.Pool{key: groupPool}
		f.passes[name] = alone
		f.all.Pools[key] = groupPool
		var steps atomic.Int32
		commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), name, "pool", gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
			f.event(true, name, steps.Add(1), false)
			if name == hold {
				<-f.release
			}
			return "lvextend", nil
		})
		var reads atomic.Int32
		commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), name).AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
			n := reads.Add(1)
			failed := fail(name, n)
			f.event(false, name, n, failed)
			if failed {
				return nil, "lvs", bytes.Buffer{}, fmt.Errorf("unable to read volume group logical volumes: %w", context.DeadlineExceeded)
			}
			return groupLVs, "lvs", bytes.Buffer{}, nil
		})
	}
	e.Source.Cache.StoreVGs(allVGs, bytes.Buffer{})
	e.Source.Cache.StoreLVs(allLVs, bytes.Buffer{})
	e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) { return f.all, nil }
	return f
}

// run starts the worker.
func (f *unreadGroups) run(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.e.Start(ctx) }()
	t.Cleanup(func() { f.once.Do(func() { close(f.release) }); cancel(); require.NoError(t, <-done) })
}

// publish publishes the pass at the time on the clock, which is when it ends.
func (f *unreadGroups) publish(t *testing.T, pass thinpoolusage.Pass) {
	t.Helper()
	require.NoError(t, f.e.Publish(context.Background(), pass))
}

// expect takes the events want, in that order, and then no other for a while.
func (f *unreadGroups) expect(t *testing.T, want ...unreadEvent) {
	t.Helper()
	for _, w := range want {
		select {
		case got := <-f.events:
			require.Equal(t, w, got, "the events came in another order or at other times; want %v", want)
		case <-time.After(3 * time.Second):
			t.Fatalf("no %s at %s; want %v", w.what, w.at, want)
		}
	}
	select {
	case got := <-f.events:
		t.Fatalf("%s at %s after %v", got.what, got.at, want)
	case <-time.After(100 * time.Millisecond):
	}
}

// at moves the clock to d from its start once the worker waits on its timer.
func (f *unreadGroups) at(t *testing.T, d time.Duration) {
	t.Helper()
	require.Eventually(t, f.clock.HasWaiters, 3*time.Second, time.Millisecond, "the worker has no timer with a group left unread")
	f.clock.Step(d - f.clock.Since(f.start))
}

// idle checks the worker has no timer and nothing left unread.
func (f *unreadGroups) idle(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.e.mu.Lock()
		defer f.e.mu.Unlock()
		return len(f.e.unread) == 0
	}, 3*time.Second, time.Millisecond, "a group is left unread")
	require.Eventually(t, func() bool { return !f.clock.HasWaiters() }, 3*time.Second, time.Millisecond, "the worker keeps a timer with nothing to read")
	f.clock.Step(3 * thinpoolusage.RetryInterval)
	f.expect(t)
}

func read(vg string, at time.Duration) unreadEvent { return unreadEvent{"read of " + vg, at} }
func step(vg string, at time.Duration) unreadEvent { return unreadEvent{"step of " + vg, at} }

// Each group left unread is read again on a due of its own: RetryInterval
// after the end of the pass whose step left it so, then RetryInterval after
// each of its own reads that failed. A read of one group, failed or
// successful, neither brings forward nor puts off the read of another. Here
// one pass at 0 s leaves the group one unread and one at 3 s the group two;
// the read of one at 10 s fails while two waits for 13 s, and two is read
// successfully at 13 s while one goes on failing until 30 s.
func TestUnreadGroupsAreReadEachOnItsOwnDue(t *testing.T) {
	failures := map[string]int32{"one": 3, "two": 1}
	f := newUnreadGroups(t, []string{"one", "two"}, "", func(vg string, n int32) bool { return n <= failures[vg] })
	f.publish(t, f.passes["one"])
	f.clock.Step(3 * time.Second)
	f.publish(t, f.passes["two"])
	f.run(t)
	f.expect(t, step("one", 3*time.Second), read("one", 3*time.Second), step("two", 3*time.Second), read("two", 3*time.Second))
	f.at(t, 10*time.Second-time.Millisecond)
	f.expect(t)
	f.at(t, 10*time.Second)
	f.expect(t, read("one", 10*time.Second))
	f.at(t, 13*time.Second)
	f.expect(t, read("two", 13*time.Second))
	f.at(t, 20*time.Second)
	f.expect(t, read("one", 20*time.Second))
	f.at(t, 30*time.Second-time.Millisecond)
	f.expect(t)
	f.at(t, 30*time.Second)
	f.expect(t, read("one", 30*time.Second))
	f.idle(t)
}

// The same for three groups left unread by passes ending 3 s apart: each is
// read on its own due, whichever of the others fail or succeed meanwhile.
func TestThreeUnreadGroupsAreReadEachOnItsOwnDue(t *testing.T) {
	failures := map[string]int32{"one": 2, "two": 3, "three": 1}
	f := newUnreadGroups(t, []string{"one", "two", "three"}, "", func(vg string, n int32) bool { return n <= failures[vg] })
	f.publish(t, f.passes["one"])
	f.clock.Step(3 * time.Second)
	f.publish(t, f.passes["two"])
	f.clock.Step(3 * time.Second)
	f.publish(t, f.passes["three"])
	f.run(t)
	f.expect(t, step("one", 6*time.Second), read("one", 6*time.Second), step("two", 6*time.Second), read("two", 6*time.Second), step("three", 6*time.Second), read("three", 6*time.Second))
	for _, want := range []unreadEvent{read("one", 10*time.Second), read("two", 13*time.Second), read("three", 16*time.Second), read("one", 20*time.Second), read("two", 23*time.Second), read("two", 33*time.Second)} {
		f.at(t, want.at-time.Millisecond)
		f.expect(t)
		f.at(t, want.at)
		f.expect(t, want)
	}
	f.idle(t)
}

// A read due of any group left unread comes before the next step queued,
// whichever group fell due and whatever other group waits for a later due.
// Here one pass at 0 s queues a step for each of three groups, and the first
// step holds the worker until 12 s, past the due of every group. The group one
// is read after its step and, its read due since 10 s, again at once; its next
// read is due at 22 s. The group two, left unread by its step at 12 s, was due
// since 10 s too, and is read again before the step of three, not at 22 s.
func TestUnreadGroupDueIsReadBeforeTheNextStepWhateverGroupWaits(t *testing.T) {
	failures := map[string]int32{"one": 2, "two": 1}
	f := newUnreadGroups(t, []string{"one", "two", "three"}, "one", func(vg string, n int32) bool { return n <= failures[vg] })
	f.publish(t, f.all)
	f.e.mu.Lock()
	var queued []string
	for _, job := range f.e.queue {
		queued = append(queued, job.key.VG)
	}
	f.e.mu.Unlock()
	require.Equal(t, []string{"one", "two", "three"}, queued, "the pass did not queue a step for each group in the order the test reads")
	f.run(t)
	f.expect(t, step("one", 0))
	f.clock.Step(12 * time.Second)
	f.once.Do(func() { close(f.release) })
	f.expect(t, read("one", 12*time.Second), read("one", 12*time.Second), step("two", 12*time.Second), read("two", 12*time.Second), read("two", 12*time.Second), step("three", 12*time.Second), read("three", 12*time.Second))
	f.at(t, 22*time.Second)
	f.expect(t, read("one", 22*time.Second))
	f.idle(t)
}

// unreadSchedule is the schedule of the groups left unread the worker has to
// keep, which the test tracks from what the worker did, step by step: each
// group left unread is due RetryInterval after the end of the pass whose step
// left it so, then RetryInterval after the end of each of its own reads that
// failed; a group is read again only once it is due, or after a Publish that
// came while it was left unread, which reads every group left unread. A step
// is taken while no group is due, or while a group is due that was read again
// since the previous step and fell due again by the end of the reads before
// the step (overtakes): the worker reads each group due at most once before a
// step, so a step overtakes a due read by those reads at most, never by two
// steps.
type unreadSchedule struct {
	t       *testing.T
	passEnd map[string]time.Duration
	due     map[string]time.Duration
	woken   map[string]bool
	stepped string
	// readSinceStep holds the groups read again since the last step.
	readSinceStep map[string]bool
	overtakes     int
}

func (m *unreadSchedule) take(op unreadOp) {
	t := m.t
	t.Helper()
	switch {
	case op.publish:
		for vg := range m.due {
			m.woken[vg] = true
		}
	case op.step:
		for vg, due := range m.due {
			switch {
			case due > op.start:
			case m.readSinceStep[vg]:
				m.overtakes++
			default:
				t.Errorf("step of %s at %s while the read of %s, due at %s and not read again since the previous step, waits", op.vg, op.start, vg, due)
			}
		}
		m.readSinceStep = map[string]bool{}
		m.stepped = op.vg
	case m.stepped == op.vg:
		// The read after the step of the group.
		m.stepped = ""
		if _, left := m.due[op.vg]; op.failed && !left {
			m.due[op.vg] = m.passEnd[op.vg] + thinpoolusage.RetryInterval
		}
	default:
		due, left := m.due[op.vg]
		switch {
		case !left:
			t.Errorf("read of %s at %s, which is not left unread", op.vg, op.start)
		case op.start < due && !m.woken[op.vg]:
			t.Errorf("read of %s at %s before it is due at %s, with no Publish since it was left unread", op.vg, op.start, due)
		}
		delete(m.woken, op.vg)
		if m.readSinceStep == nil {
			m.readSinceStep = map[string]bool{}
		}
		m.readSinceStep[op.vg] = true
		if op.failed {
			m.due[op.vg] = op.end + thinpoolusage.RetryInterval
		} else {
			delete(m.due, op.vg)
		}
	}
}

// next is the earliest due of the groups left unread, and false when none is.
func (m *unreadSchedule) next() (time.Duration, bool) {
	next, left := time.Duration(0), false
	for _, due := range m.due {
		if !left || due < next {
			next, left = due, true
		}
	}
	return next, left
}

// The worker keeps the due of every group left unread however its steps, the
// reads of the other groups, a Publish and the failure or success of each read
// fall around it. The test enumerates schedules of two and three groups, the
// steps of all queued by passes ending 3 s apart and the read after each step
// failing: steps that take no time or 4 s; reads made again that take no time
// or 4 s; the read after the step of one of the groups, or none, that takes
// 6 s; the reads made again of each group failing once before one succeeds,
// or not at all; and a Publish, or none, at the end of the first read made
// again, before the worker gets its outcome.
// For every step and read the worker makes, the schedule the test tracks
// (unreadSchedule) says whether it was due; once the worker waits, the test
// moves the clock to a millisecond before the earliest due, where a timer set
// sooner brings a read before its due, and then to the due.
func TestUnreadSchedulesHoldWhateverComesAroundThem(t *testing.T) {
	type schedule struct {
		vgs                   []string
		stepTakes, readTakes  time.Duration
		slowReadback          string
		failsAgain            map[string]bool
		publishWithinReadback bool
	}
	var schedules []schedule
	for _, vgs := range [][]string{{"one", "two"}, {"one", "two", "three"}} {
		for _, stepTakes := range []time.Duration{0, 4 * time.Second} {
			for _, readTakes := range []time.Duration{0, 4 * time.Second} {
				for _, slow := range append([]string{""}, vgs...) {
					for mask := range 1 << len(vgs) {
						for _, publish := range []bool{false, true} {
							fails := map[string]bool{}
							for i, vg := range vgs {
								fails[vg] = mask&(1<<i) != 0
							}
							schedules = append(schedules, schedule{vgs, stepTakes, readTakes, slow, fails, publish})
						}
					}
				}
			}
		}
	}
	for _, sc := range schedules {
		name := fmt.Sprintf("%d groups, steps %s, reads %s, slow read after the step of %q, failing again %v, publish %t", len(sc.vgs), sc.stepTakes, sc.readTakes, sc.slowReadback, sc.failsAgain, sc.publishWithinReadback)
		t.Run(name, func(t *testing.T) {
			f := newUnreadGroups(t, sc.vgs, "", func(vg string, n int32) bool { return n == 1 || n == 2 && sc.failsAgain[vg] })
			f.ops = make(chan unreadOp, 256)
			f.takes = func(op unreadOp, n int32) time.Duration {
				switch {
				case op.step:
					return sc.stepTakes
				case n == 1 && op.vg == sc.slowReadback:
					return 6 * time.Second
				case n == 1:
					return 0
				}
				return sc.readTakes
			}
			published := false
			f.during = func(op unreadOp, n int32) {
				if !sc.publishWithinReadback || published || op.step || n != 2 {
					return
				}
				published = true
				f.ops <- unreadOp{publish: true, start: f.clock.Since(f.start)}
				require.NoError(t, f.e.Publish(context.Background(), f.passes[op.vg]))
			}
			m := &unreadSchedule{t: t, passEnd: map[string]time.Duration{}, due: map[string]time.Duration{}, woken: map[string]bool{}}
			for i, vg := range sc.vgs {
				if i > 0 {
					f.clock.Step(3 * time.Second)
				}
				m.passEnd[vg] = f.clock.Since(f.start)
				f.publish(t, f.passes[vg])
			}
			driveUnreadSchedule(t, f, m)
		})
	}
}

// A step overtakes a due read by the reads before it at most, never by two
// steps: the worker reads each group due at most once before a step, so a group
// whose read failed and that falls due again while the worker reads others
// waits for the step that follows, and is read before the next one. Here the
// steps of one, two and three leave the three unread, due at 10 s; their reads
// take 6 s each and fail once more, so the group read first is due again at
// 26 s, before the reads end at 28 s; passes for four and five, published 5 s
// into the third read, at 27 s, queue two steps. The step at 28 s overtakes the
// group read first, and the read of that group comes before the second step.
// The step of four leaves four unread, due at 37 s, after the group read
// second (32 s) and before the one read third (38 s), so the worker reads it
// second to last and the step of five at 52 s finds no group due. No two
// groups fall due at the same time but the three at 10 s, whose order does
// not change what follows: the worker reads groups due together in no set
// order, and a pass published at the end of a read would make the due of the
// pass and that of the failed read one, letting the order decide whether the
// step of five overtakes four as well.
func TestStepOvertakesADueReadByOneRoundOfReadsAtMost(t *testing.T) {
	f := newUnreadGroups(t, []string{"one", "two", "three", "four", "five"}, "", func(_ string, n int32) bool { return n <= 2 })
	f.ops = make(chan unreadOp, 256)
	m := &unreadSchedule{t: t, passEnd: map[string]time.Duration{}, due: map[string]time.Duration{}, woken: map[string]bool{}}
	reads := 0
	f.takes = func(op unreadOp, n int32) time.Duration {
		if op.step || n == 1 {
			return 0
		}
		if n != 2 {
			return 6 * time.Second
		}
		if reads++; reads != 3 {
			return 6 * time.Second
		}
		f.clock.Step(5 * time.Second)
		end := f.clock.Since(f.start)
		for _, vg := range []string{"four", "five"} {
			m.passEnd[vg] = end
		}
		f.ops <- unreadOp{publish: true, start: end}
		for _, vg := range []string{"four", "five"} {
			require.NoError(t, f.e.Publish(context.Background(), f.passes[vg]))
		}
		return time.Second
	}
	for _, vg := range []string{"one", "two", "three"} {
		m.passEnd[vg] = 0
		f.publish(t, f.passes[vg])
	}
	driveUnreadSchedule(t, f, m)
	require.Equal(t, 1, m.overtakes, "the schedule does not show a step overtaking a due read")
}

// driveUnreadSchedule starts the worker of f, whose ops are set, and checks
// every step and read it makes against m until nothing is left unread: once
// the worker waits, it moves the clock to a millisecond before the earliest
// due of m, where a timer set sooner brings a read before its due, and then to
// the due.
func driveUnreadSchedule(t *testing.T, f *unreadGroups, m *unreadSchedule) {
	t.Helper()
	f.run(t)
	drain := func() {
		for {
			select {
			case op := <-f.ops:
				m.take(op)
			default:
				return
			}
		}
	}
	idle := func() bool {
		f.e.mu.Lock()
		defer f.e.mu.Unlock()
		return len(f.e.queue) == 0 && len(f.e.pending) == 0 && len(f.e.unread) == 0
	}
	// settle drains what the worker did until it waits on its timer,
	// and reports true then, or until it is done, and reports false.
	// The timer must stay for a while: a wakeup pending as the worker
	// sets it takes the worker on at once.
	settle := func() bool {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			drain()
			switch {
			case f.clock.HasWaiters():
				time.Sleep(20 * time.Millisecond)
				if f.clock.HasWaiters() && len(f.ops) == 0 {
					return true
				}
			case idle():
				return false
			default:
				time.Sleep(time.Millisecond)
			}
		}
		t.Fatal("the worker neither waits on its timer nor is done")
		return false
	}
	for range 60 {
		if !settle() {
			break
		}
		next, left := m.next()
		require.True(t, left, "the worker waits on a timer with no group left unread")
		require.Greater(t, next, f.clock.Since(f.start), "the worker waits while a read is due")
		// A timer set before the earliest due fires here, and the read
		// it brings is before its due (unreadSchedule).
		f.clock.Step(next - time.Millisecond - f.clock.Since(f.start))
		if !settle() {
			break
		}
		f.clock.Step(time.Millisecond)
	}
	drain()
	_, left := m.next()
	require.False(t, left, "a group is left unread: %v", m.due)
	require.Empty(t, f.ops)
}

// The read of a group a step left unread is due RetryInterval after the end
// of the pass of the step as the sampler tells it (PassEnded), once Store
// recorded the pass, not as Publish returned: here the sampler tells the pass
// ended 4 s after Publish returned, and the read comes 10 s after that.
func TestUnreadGroupIsDueFromTheEndTheSamplerTells(t *testing.T) {
	f := newUnreadGroups(t, []string{"one"}, "", func(_ string, n int32) bool { return n == 1 })
	pass := f.passes["one"]
	pass.ID = 7
	f.publish(t, pass)
	f.clock.Step(4 * time.Second)
	f.e.PassEnded(pass.ID, f.clock.Now())
	f.run(t)
	f.expect(t, step("one", 4*time.Second), read("one", 4*time.Second))
	f.at(t, 14*time.Second-time.Millisecond)
	f.expect(t)
	f.at(t, 14*time.Second)
	f.expect(t, read("one", 14*time.Second))
	f.idle(t)
}

// The sampler tells the extender the end of a pass before Measure returns,
// and the retry of the pass and the wake interval count from the time it
// tells: PassEnded does not wait for the worker, which holds the lock of the
// extender while it ends a step, or the pass would end later than that time,
// and the next pass and the read of the group come early.
func TestPassEndedDoesNotWaitForTheWorker(t *testing.T) {
	f := newUnreadGroups(t, []string{"one"}, "", func(_ string, n int32) bool { return n == 1 })
	pass := f.passes["one"]
	pass.ID = 7
	f.publish(t, pass)
	ended := f.clock.Now()
	told := make(chan struct{})
	f.e.mu.Lock()
	go func() {
		f.e.PassEnded(pass.ID, ended)
		close(told)
	}()
	select {
	case <-told:
	case <-time.After(2 * time.Second):
		f.e.mu.Unlock()
		<-told
		t.Fatal("PassEnded waited for the lock of the worker")
	}
	f.e.mu.Unlock()
	f.run(t)
	f.expect(t, step("one", 0), read("one", 0))
	f.at(t, 10*time.Second-time.Millisecond)
	f.expect(t)
	f.at(t, 10*time.Second)
	f.expect(t, read("one", 10*time.Second))
	f.idle(t)
}

// A step that ran no command — its fresh measurement failed, as when the lvs
// of its Volume Group timed out — changed nothing in its pool, so it does not
// count as completed: a pass started before it, the same scan as before, still
// queues the step, and lvextend runs then. A step whose command ran does
// count: that same pass, published again after it, queues none.
func TestStepThatRanNoCommandDoesNotCountAsCompleted(t *testing.T) {
	e, commands, pass, lvs := extensionFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	var measured atomic.Int32
	e.MeasurePool = func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error) {
		if measured.Add(1) == 1 {
			return thinpoolusage.Pass{}, fmt.Errorf("measure the pool: %w", context.DeadlineExceeded)
		}
		return pass, nil
	}
	ran := make(chan struct{}, 4)
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
		ran <- struct{}{}
		return "lvextend", nil
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Start(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	settled := func(what string) {
		t.Helper()
		require.Eventually(t, func() bool {
			e.mu.Lock()
			defer e.mu.Unlock()
			return len(e.queue) == 0 && !e.pending[key]
		}, 3*time.Second, time.Millisecond, what)
	}
	require.NoError(t, e.Publish(context.Background(), pass))
	settled("the step whose measurement failed was not taken")
	require.Equal(t, int32(1), measured.Load())
	require.Empty(t, ran, "lvextend ran on a failed measurement")
	require.NoError(t, e.Publish(context.Background(), pass))
	select {
	case <-ran:
	case <-time.After(3 * time.Second):
		t.Fatal("the pass started before a step that ran no command queued no step")
	}
	settled("the step that ran lvextend did not complete")
	require.NoError(t, e.Publish(context.Background(), pass))
	e.mu.Lock()
	queued := len(e.queue)
	e.mu.Unlock()
	require.Zero(t, queued, "a pass started before a step whose command ran queued it again")
}

// A step whose lvextend did not start ran no command: it does not count as
// completed, and the same pass, published again, queues the step, which runs
// lvextend then. lvextend does not start while another command of its Volume
// Group, the growth of a neighbour pool among them, still holds the key of the
// group (utils.ErrCommandStillRunning), nor when its process cannot be started
// (utils.ErrCommandNotStarted). A step whose lvextend started and outlived its
// deadline does count: that same pass, published again, queues none.
//
// The row "lvextend of the agent not started" runs the first lvextend through
// the agent's own commands, whose nsenter is absent where the tests run, so the
// error the step gets is the one the executor makes of a process that did not
// start. Where that nsenter exists the row is skipped: it would run lvm.
func TestStepWhoseCommandDidNotStartDoesNotCountAsCompleted(t *testing.T) {
	for _, tc := range []struct {
		name     string
		first    error
		executor bool
		started  bool
	}{
		{"key of the group taken", fmt.Errorf("the key lvextend:one is taken: %w", utils.ErrCommandStillRunning), false, false},
		{"process not started", fmt.Errorf("unable to extend thin pool metadata: %w: fork/exec /usr/sbin/nsenter: no such file or directory", utils.ErrCommandNotStarted), false, false},
		{"lvextend of the agent not started", nil, true, false},
		{"started, past its deadline", fmt.Errorf("unable to extend thin pool metadata: %w", context.DeadlineExceeded), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.executor {
				if _, err := os.Stat(internal.NSENTERCmd); !errors.Is(err, fs.ErrNotExist) {
					t.Skipf("%s is present (%v): lvextend would run", internal.NSENTERCmd, err)
				}
			}
			e, commands, pass, lvs := extensionFixture(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			var attempts atomic.Int32
			ran := make(chan struct{}, 4)
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(ctx context.Context, vg, pool string, size uint64) (string, error) {
				if attempts.Add(1) == 1 {
					if tc.executor {
						return utils.NewCommandsWithExecution(logger.NewNop(), nil, time.Second).ExtendThinPoolMetadata(ctx, vg, pool, size)
					}
					return "lvextend", tc.first
				}
				ran <- struct{}{}
				return "lvextend", nil
			})
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- e.Start(ctx) }()
			t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
			require.NoError(t, e.Publish(context.Background(), pass))
			require.Eventually(t, func() bool {
				e.mu.Lock()
				defer e.mu.Unlock()
				return attempts.Load() == 1 && len(e.queue) == 0 && !e.pending[key]
			}, 3*time.Second, time.Millisecond, "the first step was not attempted")
			require.NoError(t, e.Publish(context.Background(), pass))
			if tc.started {
				// A step queued again is pending until it ends, and its
				// lvextend is a second attempt.
				e.mu.Lock()
				queued := len(e.queue) != 0 || e.pending[key]
				e.mu.Unlock()
				require.False(t, queued, "a pass started before a step whose command started queued it again")
				require.Equal(t, int32(1), attempts.Load(), "a pass started before a step whose command started ran lvextend again")
				return
			}
			select {
			case <-ran:
			case <-time.After(3 * time.Second):
				t.Fatal("the pass started before a step whose command did not start queued no step")
			}
		})
	}
}

// passCounter is a publisher that counts the passes it is handed.
type passCounter struct{ passes *atomic.Int32 }

func (c passCounter) Publish(context.Context, thinpoolusage.Pass) error {
	c.passes.Add(1)
	return nil
}

// A group whose read after a step failed on the read of the Volume Group, not
// of its volumes, is read again by the worker on its timer, the group as well
// as its volumes, and the read that succeeds wakes no pass of the figures: it
// changes what the cache holds of the group, and the next pass any event wakes
// takes it. The extender here is the last publisher of a sampler, as the agent
// assembles it, behind a publisher that counts the passes; the first read of
// the Volume Group, after the step, fails.
func TestTimerReadOfTheGroupReadsItAndWakesNoPass(t *testing.T) {
	e, _, pass, rows := extensionFixture(t)
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	e.Clock = c
	commands := commandsWithPoolTagging(t)
	expectManagedVG(commands)
	e.Commands = commands
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "one", "pool", gomock.Any()).Times(1).Return("extend", nil)
	var vgsReads, lvsReads, passes atomic.Int32
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		lvsReads.Add(1)
		return rows, "lvs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		if vgsReads.Add(1) == 1 {
			return nil, "vgs", bytes.Buffer{}, errors.New("vgs failed")
		}
		_, vgs := e.Source.Cache.PoolSnapshot()
		return vgs, "vgs", bytes.Buffer{}, nil
	})
	s := &thinpoolusage.Sampler{Clock: c, Provider: fixedPools{pools: pass.Pools, clock: c}, Store: e.Source.Figures, WakeInterval: time.Second, Publishers: []thinpoolusage.Publisher{passCounter{&passes}, e}}
	e.Source.WakeFigures = s.Wake
	e.MeasurePool = s.MeasurePool
	ctx, cancel := context.WithCancel(context.Background())
	worker, runner := make(chan error, 1), make(chan error, 1)
	go func() { worker <- e.Start(ctx) }()
	go func() { runner <- s.Start(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-worker); require.NoError(t, <-runner) })
	s.Wake()
	require.Eventually(t, func() bool { return vgsReads.Load() == 1 }, 3*time.Second, time.Millisecond, "no read of the Volume Group after the step")
	require.Eventually(t, c.HasWaiters, 3*time.Second, time.Millisecond, "the worker has no timer with the group left unread")
	require.True(t, e.Source.Cache.FindVG("one").Outdated)
	c.Step(thinpoolusage.RetryInterval)
	require.Eventually(t, func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		return len(e.unread) == 0
	}, 3*time.Second, time.Millisecond, "the timer did not read the group")
	require.Equal(t, int32(2), vgsReads.Load(), "reads of the Volume Group")
	require.Equal(t, int32(2), lvsReads.Load(), "reads of its volumes")
	require.False(t, e.Source.Cache.FindVG("one").Outdated)
	require.Never(t, func() bool { return passes.Load() > 1 }, 150*time.Millisecond, time.Millisecond, "the read on the timer woke a pass")
}
