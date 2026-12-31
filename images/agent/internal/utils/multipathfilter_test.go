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
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// fakeDM writes the sysfs shape the scan reads: dm/uuid, dm/name and a slaves
// directory holding one entry per path.
func fakeDM(t *testing.T, root, dev, uuid, name string, paths int) {
	t.Helper()

	dmDir := filepath.Join(root, dev, "dm")
	require.NoError(t, os.MkdirAll(dmDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dmDir, "uuid"), []byte(uuid+"\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dmDir, "name"), []byte(name+"\n"), 0o644))

	slaves := filepath.Join(root, dev, "slaves")
	require.NoError(t, os.MkdirAll(slaves, 0o755))
	for i := 0; i < paths; i++ {
		require.NoError(t, os.MkdirAll(filepath.Join(slaves, "sd"+string(rune('a'+i))), 0o755))
	}
}

func withFakeSysBlock(t *testing.T) string {
	t.Helper()

	root := t.TempDir()
	saved := sysBlockPath
	sysBlockPath = root
	withMultipathStatus(t, "", errors.New("no dmsetup in tests"))
	ResetUnreadableMultipathCache()
	t.Cleanup(func() {
		sysBlockPath = saved
		ResetUnreadableMultipathCache()
	})

	return root
}

// withMultipathStatus makes the scan read a fixed status report instead of
// asking the host's dmsetup.
func withMultipathStatus(t *testing.T, report string, err error) {
	t.Helper()

	saved := multipathStatus
	multipathStatus = func() ([]byte, error) { return []byte(report), err }
	ResetUnreadableMultipathCache()
	t.Cleanup(func() {
		multipathStatus = saved
		ResetUnreadableMultipathCache()
	})
}

// The report of the client node the second shape was found on: mpathd and
// mpathg keep one failed path each behind queue_if_no_path, mpathf has one
// active path next to a failed one, mpathc has no path at all.
const statusAfterDrain = `mpathd: 0 4194304 multipath 2 0 0 0 1 1 E 0 1 2 8:112 F 1 0 1
mpathf: 0 2097152 multipath 2 0 0 0 1 1 A 0 2 2 65:64 F 1 0 1 8:0 A 0 0 1
mpathg: 0 4194304 multipath 2 0 0 0 1 1 E 0 1 2 65:240 F 1 0 1
mpathc: 0 2097152 multipath 0 0 0 0
`

func TestUnreadableMultipathDevices(t *testing.T) {
	root := withFakeSysBlock(t)

	// A multipath map that still has paths must not be skipped: LVM on top of a
	// SAN LUN is a supported layout and the agent has to keep seeing it.
	fakeDM(t, root, "dm-1", "mpath-3600healthy", "mpathaa", 2)
	// A multipath map with no paths left is the one that blocks readers.
	fakeDM(t, root, "dm-2", "mpath-3600dead", "mpathbb", 0)
	// Another dm target with no slaves is not a multipath map and is left alone.
	fakeDM(t, root, "dm-3", "CRYPT-LUKS2-abc", "luks-abc", 0)

	// A plain disk is not a dm device at all.
	require.NoError(t, os.MkdirAll(filepath.Join(root, "sda"), 0o755))

	got := UnreadableMultipathDevices()

	assert.Equal(t, []string{"/dev/dm-2", "/dev/mapper/mpathbb"}, got,
		"only the pathless multipath map is reported, by both spellings LVM may scan")
}

func TestUnreadableMultipathDevices_MapsWithOnlyFailedPaths(t *testing.T) {
	root := withFakeSysBlock(t)
	withMultipathStatus(t, statusAfterDrain, nil)

	fakeDM(t, root, "dm-70", "mpath-361452900326008fc40024000000004dd", "mpathd", 1)
	fakeDM(t, root, "dm-72", "mpath-361452900326008fc40024000000004df", "mpathf", 2)
	fakeDM(t, root, "dm-73", "mpath-361452900326008fc40024000000004e1", "mpathg", 1)
	fakeDM(t, root, "dm-71", "mpath-361452900326008fc40024000000004d9", "mpathc", 0)

	got := UnreadableMultipathDevices()

	assert.Equal(t, []string{
		"/dev/dm-70", "/dev/dm-71", "/dev/dm-73",
		"/dev/mapper/mpathc", "/dev/mapper/mpathd", "/dev/mapper/mpathg",
	}, got, "maps whose every path is failed are skipped like maps with no path; the map with an active path stays")
}

func TestUnreadableMultipathDevices_StatusUnavailableFallsBackToSysfs(t *testing.T) {
	root := withFakeSysBlock(t)
	withMultipathStatus(t, "", errors.New("dmsetup: command not found"))

	fakeDM(t, root, "dm-70", "mpath-3600failed", "mpathd", 1)
	fakeDM(t, root, "dm-71", "mpath-3600dead", "mpathc", 0)

	assert.Equal(t, []string{"/dev/dm-71", "/dev/mapper/mpathc"}, UnreadableMultipathDevices(),
		"without the status report only the slave-less map can be told apart, and that one still is")
}

func TestMapsWithoutActivePath(t *testing.T) {
	cases := []struct {
		name   string
		report string
		want   []string
	}{
		{
			name:   "client node after drain",
			report: statusAfterDrain,
			want:   []string{"mpathc", "mpathd", "mpathg"},
		},
		{
			name:   "queue_if_no_path feature tokens do not pass for path state",
			report: "mpathx: 0 8 multipath 2 1 queue_if_no_path 0 1 1 E 0 1 2 8:16 F 1 0 1 \n",
			want:   []string{"mpathx"},
		},
		{
			name:   "an active group state is not an active path",
			report: "mpathy: 0 8 multipath 0 0 1 1 A 0 1 2 8:32 F 3 0 1 \n",
			want:   []string{"mpathy"},
		},
		{
			name:   "two groups, the second one alive",
			report: "mpathz: 0 8 multipath 0 1 alua 2 2 E 0 1 2 8:48 F 1 0 1 A 0 1 2 8:64 A 0 0 1 \n",
			want:   nil,
		},
		{
			name:   "nothing to report",
			report: "No devices found\n",
			want:   nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := mapsWithoutActivePath([]byte(tc.report))

			names := make([]string, 0, len(got))
			for name := range got {
				names = append(names, name)
			}
			sort.Strings(names)
			if tc.want == nil {
				assert.Empty(t, names)
				return
			}
			assert.Equal(t, tc.want, names)
		})
	}
}

func TestRefreshUnreadableMultipathDevices_IgnoresTheCacheAge(t *testing.T) {
	root := withFakeSysBlock(t)

	fakeDM(t, root, "dm-1", "mpath-3600healthy", "mpathaa", 2)
	require.Empty(t, UnreadableMultipathDevices(), "nothing is unreadable yet, and the cache now holds that answer")

	// The map loses its paths while the cache is fresh.
	require.NoError(t, os.RemoveAll(filepath.Join(root, "dm-1", "slaves")))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "dm-1", "slaves"), 0o755))

	assert.Empty(t, UnreadableMultipathDevices(), "the cached answer is served within the TTL")
	assert.Equal(t, []string{"/dev/dm-1", "/dev/mapper/mpathaa"}, RefreshUnreadableMultipathDevices(testLog(t)),
		"a refresh sees the map as it is now")
	assert.Equal(t, []string{"/dev/dm-1", "/dev/mapper/mpathaa"}, UnreadableMultipathDevices(),
		"and the cache serves the refreshed answer afterwards")
}

func TestRefreshUnreadableMultipathDevices_AnnouncesTheSetOnceAndOnChange(t *testing.T) {
	root := withFakeSysBlock(t)
	withMultipathStatus(t, statusAfterDrain, nil)
	log, out := capturingLog(t)

	fakeDM(t, root, "dm-72", "mpath-361452900326008fc40024000000004df", "mpathf", 2)
	RefreshUnreadableMultipathDevices(log)
	assert.Contains(t, out.String(), "multipath maps with no usable path, kept out of lvm scans and BlockDevice candidates: none",
		"an empty set is said in words the first time")

	out.Reset()
	RefreshUnreadableMultipathDevices(log)
	assert.Empty(t, out.String(), "nothing changed, nothing to say: the set is rebuilt every pass")

	fakeDM(t, root, "dm-70", "mpath-361452900326008fc40024000000004dd", "mpathd", 1)
	fakeDM(t, root, "dm-71", "mpath-361452900326008fc40024000000004d9", "mpathc", 0)
	out.Reset()
	RefreshUnreadableMultipathDevices(log)
	assert.Contains(t, out.String(), "(was 0): 2: mpathc, mpathd",
		"a change names the maps by the alias multipath -ll shows")

	assert.Equal(t, 2, CountUnreadableMultipathMaps(UnreadableMultipathDevices()), "one count per map, not per spelling")
}

// While the status report is held back by one left running, the log says so
// once, and says once more when the report is read again; the passes in
// between are quiet.
func TestRefreshUnreadableMultipathDevices_SaysOnceThatTheReportIsHeldBack(t *testing.T) {
	withFakeSysBlock(t)
	withMultipathStatus(t, "", errMultipathStatusStillRunning)
	log, out := capturingLog(t)
	const held = "dmsetup status of an earlier lvm scan pass is still running"

	RefreshUnreadableMultipathDevices(log)
	assert.Equal(t, 1, strings.Count(out.String(), held), "the report held back is said")
	RefreshUnreadableMultipathDevices(log)
	assert.Equal(t, 1, strings.Count(out.String(), held), "and not again on the next pass")

	multipathStatus = func() ([]byte, error) { return nil, nil }
	RefreshUnreadableMultipathDevices(log)
	assert.Contains(t, out.String(), "the multipath status report is read again")
	out.Reset()
	RefreshUnreadableMultipathDevices(log)
	assert.NotContains(t, out.String(), "read again", "the report read again is said once")
}

func TestUnreadableMultipathDevices_NoSysfs(t *testing.T) {
	root := withFakeSysBlock(t)
	require.NoError(t, os.RemoveAll(root))

	assert.Empty(t, UnreadableMultipathDevices(),
		"an unreadable /sys/block yields no rejects rather than an error: the filter must stay valid")
}

func TestLVMGlobalFilterForRejectsPathlessMaps(t *testing.T) {
	filter := internal.LVMGlobalFilterFor(
		[]string{"/dev/loop7"},
		[]string{"/dev/dm-2", "/dev/mapper/mpathbb"},
	)

	assert.Equal(t,
		`devices/global_filter=["a|^/dev/loop7$|","r|^/dev/dm-2$|","r|^/dev/mapper/mpathbb$|","r|^/dev/rbd|","r|^/dev/drbd|","r|^/dev/nbd|","r|^/dev/loop|","r|^/dev/mapper/shlun-|"]`,
		filter,
		"accepts first, then the named rejects, then the static foreign-device rejects")
}

func TestLVMGlobalFilterForRefusesMangledPaths(t *testing.T) {
	// The value is spliced into a config string whose field separator is `|`, so
	// anything that could break out of the pattern is dropped rather than escaped.
	filter := internal.LVMGlobalFilterFor(nil, []string{
		`/dev/mapper/evil|","a|.*`,
		"/dev/dm-",
		`/dev/sda"`,
		"/dev/sd a",
		"/dev/mapper/[x]",
		"../../etc/passwd",
		"/etc/passwd",
	})

	assert.Equal(t, internal.LVMGlobalFilter, filter,
		"no candidate is a canonical device path, so the filter stays the static one")
	assert.False(t, strings.Contains(filter, "evil"), "a mangled path never reaches the filter")
}

func TestLVMGlobalFilterForAcceptsEverySpellingOfAPublishedDevice(t *testing.T) {
	// The published-devices scan names a device under every spelling lvm may
	// reach it by, whole disks and partitions included; all of them are legal.
	filter := internal.LVMGlobalFilterFor(nil, []string{
		"/dev/sda", "/dev/sdc1", "/dev/nvme0n1p2", "/dev/block/253:5", "/dev/dm-5", "/dev/mapper/mpatha-part1",
	})

	assert.Equal(t,
		`devices/global_filter=["r|^/dev/sda$|","r|^/dev/sdc1$|","r|^/dev/nvme0n1p2$|","r|^/dev/block/253:5$|","r|^/dev/dm-5$|","r|^/dev/mapper/mpatha-part1$|","r|^/dev/rbd|","r|^/dev/drbd|","r|^/dev/nbd|","r|^/dev/loop|","r|^/dev/mapper/shlun-|"]`,
		filter)
}

func TestLVMGlobalFilterForEscapesRegexMetacharactersInNames(t *testing.T) {
	// A device-mapper name may carry `.` and `+`, and both are regex
	// metacharacters. Left as they are, `r|^/dev/mapper/vg0-data.1$|` would also
	// reject /dev/mapper/vg0-dataX1 — a device of the node's own, taken out over a
	// lookalike. Bracket expressions pin the rule to the one path it names.
	filter := internal.LVMGlobalFilterFor(nil, []string{
		"/dev/mapper/vg0-data.1", "/dev/mapper/a+b", "/dev/mapper/mpath.a+1",
	})

	assert.Equal(t,
		`devices/global_filter=["r|^/dev/mapper/vg0-data[.]1$|","r|^/dev/mapper/a[+]b$|","r|^/dev/mapper/mpath[.]a[+]1$|","r|^/dev/rbd|","r|^/dev/drbd|","r|^/dev/nbd|","r|^/dev/loop|","r|^/dev/mapper/shlun-|"]`,
		filter)
}

func TestLVMGlobalFilterForEmptyInputs(t *testing.T) {
	assert.Equal(t, internal.LVMGlobalFilter, internal.LVMGlobalFilterFor(nil, nil))
	assert.Equal(t, internal.LVMGlobalFilterAcceptingLoops([]string{"/dev/loop3"}),
		internal.LVMGlobalFilterFor([]string{"/dev/loop3"}, nil),
		"the loop-only builder stays a special case of the general one")
}

// dmsetup asks every device-mapper device for its status and filters by
// --target only afterwards, so the multipath scan reaches the thin pools too.
// Without --noflush the kernel commits a thin pool's metadata to answer, and a
// pool whose metadata device is slow or failing would stall or fail the scan
// that decides the lvm filter.
func TestMultipathStatusArgs_DoNotFlushThinPools(t *testing.T) {
	args := multipathStatusArgs()
	status := slices.Index(args, "status")
	require.NotEqual(t, -1, status, "the command is a dmsetup status: %v", args)
	assert.Contains(t, args[status+1:], "--noflush", "the status request must not flush other targets: %v", args)
	assert.Contains(t, args[status+1:], "multipath", "the report is filtered to the multipath target: %v", args)
}

// The status report must end at its deadline even when the process it started
// cannot be stopped: the deadline kills nsenter, but a dmsetup in
// uninterruptible sleep stays and keeps the output pipe open, and without a
// bound on that wait the scan pass waited for it. Here a grandchild holds the
// pipe the same way.
func TestMultipathStatusOutput_EndsAtTheDeadline(t *testing.T) {
	waitForMultipathStatusExit(t)
	shortenMultipathStatusWaitDelay(t)
	cmd, _ := reportOutlivedByAGrandchild(t)

	done := make(chan error, 1)
	go func() {
		_, err := multipathStatusOutput(cmd)
		done <- err
	}()
	select {
	case err := <-done:
		require.Error(t, err, "output cut short by the deadline is not a report")
		require.NotNil(t, cmd.Process, "the report is started")
	case <-time.After(2 * time.Second):
		t.Fatal("the status report waited for a process that outlived its deadline")
	}
}

// waitForMultipathStatusExit waits for a report left behind by an earlier test
// to exit, now and at the end of the test, so that no test sees the report of
// another as still running.
func waitForMultipathStatusExit(t *testing.T) {
	t.Helper()
	exited := func() bool { return !multipathStatusRunning.Load() }
	require.Eventually(t, exited, 10*time.Second, 10*time.Millisecond)
	t.Cleanup(func() { require.Eventually(t, exited, 10*time.Second, 10*time.Millisecond) })
}

// shortenMultipathStatusWaitDelay cuts the wait for the output pipe after the
// deadline from the second of the agent to 20 milliseconds for the test:
// the package's tests run many times, and the length of the wait is not what
// they check, only that the report ends while its grandchild still lives.
func shortenMultipathStatusWaitDelay(t *testing.T) {
	t.Helper()
	saved := multipathStatusWaitDelay
	multipathStatusWaitDelay = 20 * time.Millisecond
	t.Cleanup(func() { multipathStatusWaitDelay = saved })
}

// reportOutlivedByAGrandchild returns a status report whose process starts a
// grandchild that holds the output pipe, as a dmsetup stuck in the kernel
// does, and lives far longer than any wait of the test. The deadline of the
// report comes as soon as the grandchild is started: the command reacts to the
// end of its context the same way, deadline or cancellation, so the context is
// cancelled then, and the deadline always finds the grandchild alive, however
// slowly the shell starts.
// The returned function kills the grandchild — the moment the process left
// behind exits; the end of the test kills it too.
func reportOutlivedByAGrandchild(t *testing.T) (*exec.Cmd, func()) {
	t.Helper()
	started := filepath.Join(t.TempDir(), "started")
	ctx, cancel := context.WithCancel(context.Background())
	// The shell leads a process group of its own and writes its pid, the id of
	// the group, once the grandchild is forked.
	cmd := exec.CommandContext(ctx, "/usr/bin/env", "sh", "-c", "sleep 30 & echo $$ > "+started+".tmp && mv "+started+".tmp "+started+"; wait")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	group := func() int {
		data, err := os.ReadFile(started)
		if err != nil {
			return 0
		}
		pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
		if err != nil {
			return 0
		}
		return pid
	}
	go func() {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for group() == 0 {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
		cancel()
	}()
	kill := func() {
		if pid := group(); pid > 0 {
			_ = syscall.Kill(-pid, syscall.SIGKILL)
		}
	}
	t.Cleanup(func() {
		cancel()
		kill()
	})
	return cmd, kill
}

// A status report abandoned at its deadline leaves its dmsetup behind, stuck
// in the kernel. The next scan pass must not start another one while it
// lives: a pass comes every few seconds, and each would leave one more
// process stuck on the same lock. The pass goes without the report, as when
// the report fails, and the report is asked for again once the process left
// behind has exited. Here a grandchild outlives the deadline the same way.
func TestMultipathStatusOutput_DoesNotStartWhileThePreviousOneLives(t *testing.T) {
	waitForMultipathStatusExit(t)
	shortenMultipathStatusWaitDelay(t)
	first, exitLeftBehind := reportOutlivedByAGrandchild(t)
	_, err := multipathStatusOutput(first)
	require.Error(t, err, "output cut short by the deadline is not a report")
	require.NotNil(t, first.Process, "the first report is started")

	marker := filepath.Join(t.TempDir(), "started")
	second := exec.Command("/usr/bin/env", "sh", "-c", "echo started > "+marker)
	_, err = multipathStatusOutput(second)
	require.Error(t, err, "a pass while the previous report lives goes without one")
	require.Nil(t, second.Process, "no second report is started while the previous one lives")
	require.NoFileExists(t, marker, "no second report is started while the previous one lives")

	exitLeftBehind()
	require.Eventually(t, func() bool {
		out, err := multipathStatusOutput(exec.Command("/usr/bin/env", "echo", "report"))
		return err == nil && string(out) == "report\n"
	}, 10*time.Second, 10*time.Millisecond, "the report is asked for again once the process left behind has exited")
}
