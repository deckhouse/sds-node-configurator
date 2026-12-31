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

package utils

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clocktesting "k8s.io/utils/clock/testing"

	"github.com/deckhouse/sds-common-lib/logger"
)

// mpathd with its only path active again: the status line of statusAfterDrain
// once the path came back.
const statusMpathdAlive = "mpathd: 0 4194304 multipath 2 0 0 0 1 1 A 0 1 2 8:112 A 0 0 1\n"

var mpathdDevices = []string{"/dev/dm-70", "/dev/mapper/mpathd"}

// A map whose every path has failed still lists its slaves, so only the status
// report tells it apart. When the report cannot be read, the map the last report
// that was read found without an active path stays in the set: dropping it
// would let the next lvm command open it and block there. It leaves the set on
// the first report read that finds a path active again, and a map the last
// report found alive is not taken for dead meanwhile.
func TestUnreadableMultipathDevices_KeepsMapsTheLastReportFoundDeadWhileTheReportIsUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name      string
		statusErr error
	}{
		{name: "the report is held back by one left running", statusErr: errMultipathStatusStillRunning},
		{name: "the report failed", statusErr: errors.New("dmsetup: signal: killed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := withFakeSysBlock(t)
			withMultipathStatus(t, statusAfterDrain, nil)
			log := testLog(t)

			fakeDM(t, root, "dm-70", "mpath-361452900326008fc40024000000004dd", "mpathd", 1)
			fakeDM(t, root, "dm-72", "mpath-361452900326008fc40024000000004df", "mpathf", 2)
			require.Equal(t, mpathdDevices, RefreshUnreadableMultipathDevices(log),
				"the report finds every path of mpathd failed")

			multipathStatus = func() ([]byte, error) { return nil, tc.statusErr }
			require.Equal(t, mpathdDevices, RefreshUnreadableMultipathDevices(log),
				"without a report, the map the last report found dead stays out of lvm, and the live one stays in")
			unreadableMaps.refreshed = time.Now().Add(-unreadableMapsTTL)
			require.Equal(t, mpathdDevices, UnreadableMultipathDevices(),
				"the rebuild the TTL starts keeps it as well")
			require.Equal(t, mpathdDevices, RefreshUnreadableMultipathDevices(log),
				"and so does every later rebuild without a report")

			multipathStatus = func() ([]byte, error) { return []byte(statusMpathdAlive), nil }
			require.Empty(t, RefreshUnreadableMultipathDevices(log),
				"the first report read that finds a path active lets the map back")

			multipathStatus = func() ([]byte, error) { return nil, tc.statusErr }
			require.Empty(t, RefreshUnreadableMultipathDevices(log),
				"a report missing after that keeps nothing: the last one read found no map dead")
		})
	}
}

// The map is kept for as long as it exists. Once sysfs no longer has it, it
// leaves the set, and a map that shows up later under the same name, while the
// report is still unavailable, is a new map no report has judged: multipathd
// recreates the map of a LUN under its old alias when the paths come back.
func TestUnreadableMultipathDevices_ForgetsAMapThatLeftSysfsWhileTheReportIsUnavailable(t *testing.T) {
	root := withFakeSysBlock(t)
	withMultipathStatus(t, statusAfterDrain, nil)
	log := testLog(t)

	fakeDM(t, root, "dm-70", "mpath-361452900326008fc40024000000004dd", "mpathd", 1)
	require.Equal(t, mpathdDevices, RefreshUnreadableMultipathDevices(log))

	multipathStatus = func() ([]byte, error) { return nil, errMultipathStatusStillRunning }
	require.NoError(t, os.RemoveAll(filepath.Join(root, "dm-70")))
	require.Empty(t, RefreshUnreadableMultipathDevices(log), "a map gone from sysfs is not in the set")

	fakeDM(t, root, "dm-70", "mpath-361452900326008fc40024000000004dd", "mpathd", 1)
	require.Empty(t, RefreshUnreadableMultipathDevices(log),
		"the map recreated under the old name with its slaves is not taken for the one the last report found dead")
}

// countObserver records what the observer of the set is told.
type countObserver struct {
	mu     sync.Mutex
	counts []int
}

func (o *countObserver) observe(count int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.counts = append(o.counts, count)
}

func (o *countObserver) told() []int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]int(nil), o.counts...)
}

// lockedBuffer is a log the loop under test writes from its own goroutine
// while the test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func withCountObserver(t *testing.T) *countObserver {
	t.Helper()
	o := &countObserver{}
	SetUnreadableMultipathMapsObserver(o.observe)
	t.Cleanup(func() { SetUnreadableMultipathMapsObserver(nil) })
	return o
}

// The observer is told the size of the set as it is installed and on every
// rebuild, whichever caller rebuilds it: the refresh before a pass of the
// scanner, the periodic refresh, and a caller that found the cached set older
// than its TTL. A cached answer is not a rebuild and tells it nothing.
func TestSetUnreadableMultipathMapsObserver_IsToldOnInstallAndOnEveryRebuild(t *testing.T) {
	root := withFakeSysBlock(t)
	log := testLog(t)
	fakeDM(t, root, "dm-2", "mpath-3600dead", "mpathbb", 0)
	RefreshUnreadableMultipathDevices(log)

	o := withCountObserver(t)
	require.Equal(t, []int{1}, o.told(), "installed, it is told the set as it stands")

	fakeDM(t, root, "dm-3", "mpath-3600dead2", "mpathcc", 0)
	UnreadableMultipathDevices()
	require.Equal(t, []int{1}, o.told(), "a cached answer within the TTL is not a rebuild")

	unreadableMaps.refreshed = time.Now().Add(-unreadableMapsTTL)
	UnreadableMultipathDevices()
	require.Equal(t, []int{1, 2}, o.told(), "the rebuild the TTL starts tells it")

	require.NoError(t, os.RemoveAll(filepath.Join(root, "dm-2")))
	RefreshUnreadableMultipathDevices(log)
	require.Equal(t, []int{1, 2, 1}, o.told(), "a refresh tells it")

	SetUnreadableMultipathMapsObserver(nil)
	RefreshUnreadableMultipathDevices(log)
	require.Equal(t, []int{1, 2, 1}, o.told(), "an observer removed is told nothing")
}

func expectRefresh(t *testing.T, refreshes <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-refreshes:
	case <-time.After(5 * time.Second):
		t.Fatalf("no refresh: %s", what)
	}
}

func expectNoRefresh(t *testing.T, refreshes <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-refreshes:
		t.Fatalf("unexpected refresh: %s", what)
	case <-time.After(100 * time.Millisecond):
	}
}

// The periodic refresh rebuilds the set at once and then once a period, with
// no pass of the scanner, and every rebuild reaches the gauge through the
// observer and the log through the announcement. It stops with its context.
func TestRefreshUnreadableMultipathDevicesEvery_RefreshesOncePerPeriodUntilTheContextEnds(t *testing.T) {
	const period = time.Minute
	root := withFakeSysBlock(t)
	refreshes := make(chan struct{}, 16)
	multipathStatus = func() ([]byte, error) {
		refreshes <- struct{}{}
		return nil, nil
	}
	o := withCountObserver(t)
	out := &lockedBuffer{}
	log, err := logger.NewLoggerToWriter(out, logger.InfoLevel)
	require.NoError(t, err)
	c := clocktesting.NewFakeClock(time.Unix(10000, 0))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RefreshUnreadableMultipathDevicesEvery(ctx, log, c, period)
	}()
	t.Cleanup(func() { cancel(); <-done })

	expectRefresh(t, refreshes, "the first one runs at start")
	require.Eventually(t, c.HasWaiters, 5*time.Second, time.Millisecond, "the loop waits on its ticker")
	c.Step(period - time.Second)
	expectNoRefresh(t, refreshes, "before the period has passed")

	fakeDM(t, root, "dm-2", "mpath-3600dead", "mpathbb", 0)
	c.Step(time.Second)
	expectRefresh(t, refreshes, "once the period has passed")
	require.Eventually(t, func() bool { return strings.Contains(out.String(), "BlockDevice candidates (was 0): 1: mpathbb") },
		5*time.Second, time.Millisecond, "the map that died between two refreshes is announced")
	require.Equal(t, []int{0, 0, 1}, o.told(), "and counted: the install, the first refresh, the second one")

	c.Step(period)
	expectRefresh(t, refreshes, "and again a period later")

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop did not stop with its context")
	}
	c.Step(period)
	expectNoRefresh(t, refreshes, "after the context ended")
}
