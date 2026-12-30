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

package scanner

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pilebones/go-udev/netlink"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/udev"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/udev/crawler"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type listenRun struct {
	events        chan netlink.UEvent
	errs          chan error
	reconnected   chan struct{}
	stopListening context.CancelFunc
	done          chan error
	fills         atomic.Int32
	passes        atomic.Int32
	skipped       atomic.Int32
}

func startListen(t *testing.T, rescan time.Duration, fill func(n int32) error) *listenRun {
	t.Helper()
	return startListenWith(t, &scanner{}, config.Config{RescanInterval: rescan}, fill)
}

func startListenWith(t *testing.T, s *scanner, cfg config.Config, fill func(n int32) error) *listenRun {
	t.Helper()
	return startListenWithLogger(t, s, cfg, logger.NewNop(), fill)
}

func startListenWithLogger(t *testing.T, s *scanner, cfg config.Config, log logger.Logger, fill func(n int32) error) *listenRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &listenRun{
		events:        make(chan netlink.UEvent),
		errs:          make(chan error),
		reconnected:   make(chan struct{}, 1),
		stopListening: cancel,
		done:          make(chan error, 1),
	}
	s.debounce = 10 * time.Millisecond
	s.onForeignLoopEvent = func() { r.skipped.Add(1) }
	if s.crawl == nil {
		s.crawl = func(context.Context) ([]crawler.Device, error) { return []crawler.Device{}, nil }
	}
	go func() {
		var previous context.Context
		r.done <- s.listen(
			ctx,
			log,
			cfg,
			&sync.Once{},
			func(monitorCtx context.Context) (<-chan netlink.UEvent, <-chan error, error) {
				if previous != nil {
					<-previous.Done()
					close(r.events)
					r.events = make(chan netlink.UEvent)
					r.reconnected <- struct{}{}
				}
				previous = monitorCtx
				return r.events, r.errs, nil
			},
			func() error { return fill(r.fills.Add(1)) },
			func(context.Context) (controller.Result, error) {
				r.passes.Add(1)
				return controller.Result{}, nil
			},
		)
	}()
	return r
}

func (r *listenRun) stop(t *testing.T) {
	t.Helper()
	r.stopListening()
	select {
	case err := <-r.done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("listen did not return after quit")
	}
}

func TestListen_RescansTheNodeWithoutUdevEvents(t *testing.T) {
	r := startListen(t, 50*time.Millisecond, func(int32) error { return nil })

	require.Eventually(t, func() bool { return r.passes.Load() >= 4 }, 5*time.Second, 5*time.Millisecond,
		"thin pool usage changes without a udev event, so the node has to be re-scanned on its own")

	r.stop(t)
	assert.Equal(t, r.fills.Load(), r.passes.Load())
}

func TestListen_RetriesAFailedRescanOnTheNextPeriod(t *testing.T) {
	r := startListen(t, 50*time.Millisecond, func(n int32) error {
		if n == 2 {
			return errors.New("lvs failed")
		}
		return nil
	})

	require.Eventually(t, func() bool { return r.passes.Load() >= 3 }, 5*time.Second, 5*time.Millisecond)

	r.stop(t)
	assert.Equal(t, r.fills.Load()-1, r.passes.Load())
}

func TestListen_AnEventDrivenPassPostponesTheRescan(t *testing.T) {
	start := time.Now()
	r := startListen(t, 300*time.Millisecond, func(int32) error { return nil })

	require.Eventually(t, func() bool { return r.passes.Load() == 1 }, time.Second, time.Millisecond)

	time.Sleep(time.Until(start.Add(200 * time.Millisecond)))
	r.events <- netlink.UEvent{Action: netlink.CHANGE, Env: map[string]string{"DEVNAME": "sda"}}

	require.Eventually(t, func() bool { return r.passes.Load() == 3 }, time.Second, time.Millisecond)
	time.Sleep(time.Until(start.Add(450 * time.Millisecond)))
	assert.Equal(t, int32(3), r.passes.Load(), "the rescan is due 300ms after the last pass, not after the start")

	require.Eventually(t, func() bool { return r.passes.Load() == 4 }, time.Second, time.Millisecond)
	r.stop(t)
}

// Minors far above anything a test machine has, so /sys/block of the machine
// running the test has no say: such a loop has no backing file and is foreign.
const foreignLoopBase = 900000

func foreignLoopBurst(n int) []netlink.UEvent {
	events := make([]netlink.UEvent, 0, 3*n)
	for i := range n {
		minor := strconv.Itoa(foreignLoopBase + i)
		disk := map[string]string{
			"SUBSYSTEM": "block", "DEVTYPE": "disk", "MAJOR": "7", "MINOR": minor,
			"DEVNAME": "/dev/loop" + minor,
		}
		part := map[string]string{
			"SUBSYSTEM": "block", "DEVTYPE": "partition", "MAJOR": "259", "MINOR": minor,
			"DEVNAME": "/dev/loop" + minor + "p1",
		}
		events = append(events,
			netlink.UEvent{Action: netlink.ADD, Env: disk},
			netlink.UEvent{Action: netlink.CHANGE, Env: part},
			netlink.UEvent{Action: netlink.REMOVE, Env: disk},
		)
	}
	return events
}

// The incident: containerd's erofs snapshotter keeps a loop device per image
// layer, and every container start or stop is a burst of their events. None of
// them may start a pass — neither through the throttler nor by re-arming the
// debounce timer, which would run one a second after the burst.
func TestListen_ForeignLoopEventsStartNoPass(t *testing.T) {
	r := startListen(t, time.Hour, func(int32) error { return nil })
	require.Eventually(t, func() bool { return r.passes.Load() == 1 }, time.Second, time.Millisecond,
		"the pass the scanner starts with")

	burst := foreignLoopBurst(100)
	for _, ev := range burst {
		r.events <- ev
	}
	time.Sleep(20 * 10 * time.Millisecond)

	assert.Equal(t, int32(1), r.fills.Load())
	assert.Equal(t, int32(1), r.passes.Load())
	assert.Equal(t, int32(len(burst)), r.skipped.Load())
	r.stop(t)
}

// What the agent has to keep noticing: its own file devices being attached,
// extended (SetLoopCapacity emits change) and detached, and any other disk.
func TestListen_OwnLoopAndOtherDeviceEventsStillStartAPass(t *testing.T) {
	const ownLoop = "/dev/loop" + "899999"
	utils.RememberOwnedLoop(ownLoop)
	t.Cleanup(func() { utils.ForgetOwnedLoop(ownLoop) })

	for name, ev := range map[string]netlink.UEvent{
		"own loop":           {Action: netlink.CHANGE, Env: map[string]string{"MAJOR": "7", "MINOR": "899999", "DEVNAME": ownLoop}},
		"own loop partition": {Action: netlink.ADD, Env: map[string]string{"MAJOR": "259", "MINOR": "1", "DEVNAME": ownLoop + "p1"}},
		"sda":                {Action: netlink.CHANGE, Env: map[string]string{"MAJOR": "8", "MINOR": "0", "DEVNAME": "/dev/sda"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := startListen(t, time.Hour, func(int32) error { return nil })
			require.Eventually(t, func() bool { return r.passes.Load() == 1 }, time.Second, time.Millisecond)

			// Foreign noise around it must not swallow it either.
			for _, fe := range foreignLoopBurst(5) {
				r.events <- fe
			}
			r.events <- ev

			require.Eventually(t, func() bool { return r.passes.Load() == 3 }, time.Second, time.Millisecond,
				"one pass from the throttler, one when the debounce runs out")
			assert.Equal(t, int32(15), r.skipped.Load())
			r.stop(t)
		})
	}
}

// With netlink discovery the device map has to keep mirroring the node, foreign
// loops included: the events skip the pass, not the bookkeeping.
func TestListen_ForeignLoopEventsStillUpdateTheDeviceMap(t *testing.T) {
	s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir())}
	cfg := config.Config{RescanInterval: time.Hour}
	cfg.Features.NetlinkBlockDeviceDiscovery = true
	r := startListenWith(t, s, cfg, func(int32) error { return nil })
	require.Eventually(t, func() bool { return r.passes.Load() == 1 }, time.Second, time.Millisecond)

	minor := strconv.Itoa(foreignLoopBase)
	disk := map[string]string{"MAJOR": "7", "MINOR": minor, "DEVTYPE": "disk", "DEVNAME": "/dev/loop" + minor}

	r.events <- netlink.UEvent{Action: netlink.ADD, Env: disk}
	require.Eventually(t, func() bool { return s.deviceMap.Len() == 1 }, time.Second, time.Millisecond)

	r.events <- netlink.UEvent{Action: netlink.REMOVE, Env: disk}
	require.Eventually(t, func() bool { return s.deviceMap.Len() == 0 }, time.Second, time.Millisecond)

	time.Sleep(10 * 10 * time.Millisecond)
	assert.Equal(t, int32(1), r.passes.Load())
	assert.Equal(t, int32(2), r.skipped.Load())
	r.stop(t)
}
