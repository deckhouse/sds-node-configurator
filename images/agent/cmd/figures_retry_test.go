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
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/lvg"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// failingVolumeStatus counts the writes of the status of an LVMLogicalVolume
// on attempts and refuses the first one once the test closes refuse.
type failingVolumeStatus struct {
	client.Client
	attempts chan struct{}
	refuse   chan struct{}
	once     *sync.Once
}

func (c failingVolumeStatus) Status() client.SubResourceWriter {
	return failingVolumeStatusWriter{c.Client.Status(), c}
}

type failingVolumeStatusWriter struct {
	client.SubResourceWriter
	c failingVolumeStatus
}

func (w failingVolumeStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if _, ok := obj.(*v1alpha1.LVMLogicalVolume); ok {
		w.c.attempts <- struct{}{}
		refused := false
		w.c.once.Do(func() {
			select {
			case <-w.c.refuse:
				refused = true
			case <-ctx.Done():
			}
		})
		if refused {
			return errors.New("the write of the status of the LVMLogicalVolume was refused")
		}
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// passEnds tells, on its channel, when each pass the sampler hands it ended
// (thinpoolusage.PassEndObserver).
type passEnds chan time.Time

func (passEnds) Publish(context.Context, thinpoolusage.Pass) error { return nil }

func (e passEnds) PassEnded(_ uint64, ended time.Time) { e <- ended }

// The writer of status.usedSize of the logical volumes the agent assembles is
// registered with the sampler and is a publisher of its passes, and its failure,
// which it reports after the pass ended, brings the retry of the pass
// thinpoolusage.RetryInterval after the end of the pass, not after the
// failure came. The scan stored at 0 s wakes the sampler; the pass hands the
// writer the volume, which the scan no longer lists, so the writer clears its
// usedSize; the write is refused at 4 s, and the next write comes at 10 s.
// The clock moves only once the sampler told the end of the pass, the time
// the retry counts from.
func TestAssembledWriterOfUsedSizeRetriesThePass(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	sdsCache := cache.New()
	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{})
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}}}
	volume := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "vol"}, Spec: v1alpha1.LVMLogicalVolumeSpec{ActualLVNameOnTheNode: "vol", LVMVolumeGroupName: "group", Type: "Thin"},
		Status: &v1alpha1.LVMLogicalVolumeStatus{Phase: "Created", UsedSize: resource.NewQuantity(3, resource.BinarySI)}}
	require.NoError(t, cl.Create(ctx, group))
	require.NoError(t, cl.Create(ctx, volume))
	writes := failingVolumeStatus{Client: cl, attempts: make(chan struct{}, 8), refuse: make(chan struct{}), once: &sync.Once{}}
	log := logger.NewNop()
	usage := lvg.NewVolumeUsageWriter(writes, sdsCache, "own", log)
	figures := newThinPoolFigures(writes, sdsCache, nil, &config.Config{NodeName: "own", ThrottleInterval: time.Minute, CmdDeadlineDuration: time.Minute}, log, monitoring.GetMetrics(""), c, usage, make(chan struct{}, 1))
	var registered addedRunnables
	require.NoError(t, addThinPoolFigures(&registered, figures))
	ends := make(passEnds, 4)
	figures.sampler.Publishers = append([]thinpoolusage.Publisher{ends}, figures.sampler.Publishers...)
	var wg sync.WaitGroup
	for _, r := range registered {
		wg.Add(1)
		go func() { defer wg.Done(); _ = r.Start(ctx) }()
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	attempt := func(what string) {
		t.Helper()
		select {
		case <-writes.attempts:
		case <-time.After(3 * time.Second):
			t.Fatal(what)
		}
	}
	sdsCache.StoreLVsReadAt(nil, bytes.Buffer{}, c.Now())
	var ended time.Time
	select {
	case ended = <-ends:
	case <-time.After(3 * time.Second):
		t.Fatal("the scan stored did not bring a pass")
	}
	require.Equal(t, uint64(1), figures.store.Completed().ID, "the first pass did not complete")
	attempt("the registered writer of usedSize took no pass")
	c.Step(4 * time.Second)
	close(writes.refuse)
	require.Eventually(t, c.HasWaiters, 3*time.Second, time.Millisecond, "the refused write armed no retry")
	c.Step(thinpoolusage.RetryInterval - c.Since(ended) - time.Millisecond)
	select {
	case <-writes.attempts:
		t.Fatalf("a write %s after the pass ended, before the retry", c.Since(ended))
	case <-time.After(100 * time.Millisecond):
	}
	c.Step(time.Millisecond)
	attempt("no write on the retry, RetryInterval after the pass ended")
	require.Eventually(t, func() bool {
		var got v1alpha1.LVMLogicalVolume
		return cl.Get(ctx, client.ObjectKey{Name: "vol"}, &got) == nil && got.Status != nil && got.Status.UsedSize == nil
	}, 3*time.Second, time.Millisecond, "the retry did not write the status")
}
