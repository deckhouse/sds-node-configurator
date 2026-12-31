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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/onsi/gomega/gbytes"
	"github.com/pilebones/go-udev/netlink"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/bd"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/udev"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/udev/crawler"
)

func disk(name, minor string) crawler.Device {
	return crawler.Device{KObj: "/devices/block/" + name, Env: map[string]string{
		"DEVNAME": name, "DEVTYPE": "disk", "MAJOR": "8", "MINOR": minor,
	}}
}

func netlinkConfig() config.Config {
	cfg := config.Config{RescanInterval: config.DefaultRescanInterval, CmdDeadlineDuration: 30 * time.Second}
	cfg.Features.NetlinkBlockDeviceDiscovery = true
	return cfg
}

func advance(d time.Duration) {
	synctest.Wait()
	<-time.After(d)
	synctest.Wait()
}

func TestCrawlChecksEverySysfsBlockEntry(t *testing.T) {
	root := t.TempDir()
	class := filepath.Join(root, "class", "block")
	require.NoError(t, os.MkdirAll(class, 0o755))
	for _, name := range []string{"sda", "sda1"} {
		target := filepath.Join(root, "devices", "block", name)
		require.NoError(t, os.MkdirAll(target, 0o755))
		require.NoError(t, os.Symlink(target, filepath.Join(class, name)))
	}
	require.NoError(t, os.WriteFile(filepath.Join(class, "sda", "uevent"), []byte("DEVNAME=sda\nMAJOR=8\nMINOR=0\n"), 0o644))
	devices, err := crawler.BlockDevices(t.Context(), class)
	require.NoError(t, err)
	require.Len(t, devices, 2)
	require.Equal(t, "sda", devices[0].Env["DEVNAME"])
	require.ErrorContains(t, devices[1].Err, "sda1")
	_, err = crawler.BlockDevices(t.Context(), filepath.Join(root, "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestInitialCrawlDrainsEventsBeforeFirstPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(context.Context) ([]crawler.Device, error) {
			<-release
			return []crawler.Device{disk("sda", "0")}, nil
		}}
		r := startListenWith(t, s, netlinkConfig(), func(int32) error { return nil })
		defer r.stop(t)
		synctest.Wait()
		r.events <- netlink.UEvent{Action: netlink.ADD, Env: disk("sdb", "16").Env}
		advance(2 * config.DefaultRescanInterval)
		require.Contains(t, s.deviceMap.All(), "8:16")
		assert.Zero(t, r.fills.Load())
		assert.Zero(t, r.passes.Load())
		close(release)
		advance(time.Second)
		require.Len(t, s.deviceMap.All(), 2)
		require.Equal(t, int32(1), r.passes.Load())
	})
}

func TestInitialCrawlRetriesBeforePublishing(t *testing.T) {
	// The devicemap-crawler restart spec in e2e/tests/sds_node_configurator_test.go matches this line.
	const devicemapInitialCrawlLogPattern = `"logger":"(?:[^"]*\.)?scanner"[^\n]*initial crawl found \d+ block devices`
	for _, failures := range []int{1, 3} {
		synctest.Test(t, func(t *testing.T) {
			out := gbytes.NewBuffer()
			log, err := logger.NewLoggerToWriter(out, logger.InfoLevel)
			require.NoError(t, err)
			var attempts []time.Time
			s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(context.Context) ([]crawler.Device, error) {
				attempts = append(attempts, time.Now())
				if len(attempts) <= failures {
					return nil, context.DeadlineExceeded
				}
				return []crawler.Device{disk("sda", "0")}, nil
			}}
			r := startListenWithLogger(t, s, netlinkConfig(), log.Named("main").Named("scanner"), func(int32) error {
				assert.Contains(t, s.deviceMap.All(), "8:0")
				return nil
			})
			defer r.stop(t)
			advance(500 * time.Millisecond)
			failed := string(out.Contents())
			require.Contains(t, failed, "initial device crawl failed")
			require.NotContains(t, failed, "initial crawl found")
			assert.Zero(t, r.fills.Load())
			assert.Zero(t, r.passes.Load())
			advance(10 * time.Second)
			require.Equal(t, int32(2), r.passes.Load(), "first discovery and its readiness scan")
			startup := string(out.Contents())
			require.Regexp(t, devicemapInitialCrawlLogPattern, startup)
			require.Regexp(t, `"level":"info"[^\n]*initial crawl found 1 block devices`, startup)
			advance(deviceCrawlInterval)
			require.Len(t, attempts, failures+2)
			require.Equal(t, 1, strings.Count(string(out.Contents()), "initial crawl found"))
			for i := 1; i <= failures; i++ {
				require.Equal(t, time.Second<<(i-1), attempts[i].Sub(attempts[i-1]))
			}
		})
	}
}

func TestListenShutdownDuringCrawl(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(ctx context.Context) ([]crawler.Device, error) {
			<-release
			assert.ErrorIs(t, ctx.Err(), context.Canceled)
			return []crawler.Device{disk("sda", "0")}, nil
		}}
		r := startListenWith(t, s, netlinkConfig(), func(int32) error { return nil })
		synctest.Wait()
		r.stop(t)
		require.Zero(t, r.fills.Load())
	})
}

func TestListenUnexpectedQueueClosureIsFatal(t *testing.T) {
	r := startListen(t, time.Minute, func(int32) error { return nil })
	defer r.stopListening()
	close(r.events)
	require.ErrorContains(t, <-r.done, "EventChan")
}

func TestListenQueueClosureOnShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		r := startListen(t, time.Minute, func(int32) error {
			<-release
			return nil
		})
		advance(time.Second)
		require.Equal(t, int32(1), r.fills.Load())
		r.stopListening()
		close(r.events)
		close(release)
		r.stop(t)
	})
}

func TestInitialCrawlAfterMonitorError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := make(chan struct{}), make(chan struct{})
		var attempts int
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(context.Context) ([]crawler.Device, error) {
			attempts++
			if attempts == 1 {
				<-first
				return []crawler.Device{}, nil
			}
			<-second
			return []crawler.Device{disk("sda", "0")}, nil
		}}
		r := startListenWith(t, s, netlinkConfig(), func(int32) error { return nil })
		defer r.stop(t)
		synctest.Wait()
		r.errs <- syscall.ENOBUFS
		<-r.reconnected
		close(first)
		advance(time.Minute)
		assert.Zero(t, r.fills.Load())
		close(second)
		advance(time.Second)
		require.Equal(t, 2, attempts)
		require.Equal(t, int32(1), r.passes.Load())
		require.Contains(t, s.deviceMap.All(), "8:0")
	})
}

func TestPeriodicCrawlFindsMissedDisk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var walks atomic.Int32
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(context.Context) ([]crawler.Device, error) {
			if walks.Add(1) == 1 {
				return []crawler.Device{disk("sda", "0")}, nil
			}
			return []crawler.Device{disk("sdb", "16")}, nil
		}}
		var seen atomic.Value
		r := startListenWith(t, s, netlinkConfig(), func(int32) error {
			seen.Store(s.deviceMap.All())
			return nil
		})
		defer r.stop(t)
		advance(time.Second)
		require.Contains(t, seen.Load(), "8:0")
		advance(4 * time.Minute)
		require.NotContains(t, seen.Load(), "8:16")
		advance(time.Minute)
		require.Contains(t, seen.Load(), "8:16", "missed add must reach discovery without another event")
		require.NotContains(t, seen.Load(), "8:0", "missed remove must reach discovery too")
	})
}

func TestHiddenPathDoesNotBlockDeviceRemoval(t *testing.T) {
	ctx := t.Context()
	class := t.TempDir()
	path := filepath.Join(class, "nvme0c0n1")
	require.NoError(t, os.Mkdir(path, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(path, "uevent"), []byte("DEVTYPE=disk\n"), 0o644))
	mounts := filepath.Join(t.TempDir(), "mountinfo")
	require.NoError(t, os.WriteFile(mounts, []byte(hostMountInfo), 0o644))
	s := &scanner{hostMountInfo: mounts, deviceMap: udev.NewDeviceMapWithSysfs(t.TempDir(), udev.NewSysFSDataProvider(class, class))}
	c := cache.New()
	cl := test_utils.NewFakeClient()
	d := bd.NewDiscoverer(cl, logger.NewNop(), monitoring.GetMetrics("node"), c, bd.DiscovererConfig{NodeName: "node"})
	require.NoError(t, cl.Create(ctx, &v1alpha1.BlockDevice{
		ObjectMeta: metav1.ObjectMeta{Name: "gone"},
		Status:     v1alpha1.BlockDeviceStatus{Path: "/dev/gone", NodeName: "node", Consumable: true},
	}))
	scan := func(hidden string) int {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(path, "hidden"), []byte(hidden), 0o644))
		_, err := s.deviceMap.FillFromCrawler(ctx, func(ctx context.Context) ([]crawler.Device, error) {
			return crawler.BlockDevices(ctx, class)
		})
		require.NoError(t, err)
		require.Empty(t, s.deviceMap.All())
		devices, stderr, err := s.scanDevicesNetlink(logger.NewNop())
		require.NoError(t, err)
		require.Empty(t, devices)
		c.StoreDeviceScan(devices, stderr, len(s.unknownDevices) > 0)
		_, err = d.Discover(ctx)
		require.NoError(t, err)
		var list v1alpha1.BlockDeviceList
		require.NoError(t, cl.List(ctx, &list))
		return len(list.Items)
	}
	require.Equal(t, 1, scan("0\n"))
	require.Contains(t, s.unknownDevices["name:nvme0c0n1"], "MAJOR")
	assert.Zero(t, scan("1\n"))
	assert.Empty(t, s.unknownDevices)
}

func TestUnreadableDeviceDoesNotBlockInitialLVMScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		class := t.TempDir()
		for _, disk := range []struct{ entry, name, major, minor string }{
			{"snc-a", "snc-a", "8", "0"},
			{"snc-b", "snc-b", "8", "16"},
			{"etherd!e0.0", "etherd/e0.0", "152", "0"},
		} {
			path := filepath.Join(class, disk.entry)
			require.NoError(t, os.MkdirAll(filepath.Join(path, "queue"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(path, "queue/rotational"), []byte("0\n"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(path, "size"), []byte("20971520\n"), 0o644))
			data := "MAJOR=" + disk.major + "\nMINOR=" + disk.minor + "\nDEVNAME=" + disk.name + "\nDEVTYPE=disk\n"
			require.NoError(t, os.WriteFile(filepath.Join(path, "uevent"), []byte(data), 0o644))
		}
		db := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(db, "b8:0"), []byte("E:ID_SERIAL_SHORT=healthy\n"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(db, "b152:0"), []byte("E:ID_SERIAL_SHORT=aoe\n"), 0o644))
		bad := filepath.Join(db, "b8:16")
		require.NoError(t, os.Mkdir(bad, 0o755))
		mounts := filepath.Join(db, "mountinfo")
		require.NoError(t, os.WriteFile(mounts, []byte(hostMountInfo), 0o644))
		mc := mock_utils.NewMockCommands(gomock.NewController(t))
		mc.EXPECT().ListLoopDevices(gomock.Any()).Return("losetup", nil, nil).AnyTimes()
		mc.EXPECT().GetAllLVs(gomock.Any()).Return(nil, "lvs", bytes.Buffer{}, nil).MinTimes(2)
		mc.EXPECT().GetAllVGs(gomock.Any()).Return(nil, "vgs", bytes.Buffer{}, nil).MinTimes(2)
		mc.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, nil).MinTimes(2)
		s := &scanner{commands: mc, hostMountInfo: mounts,
			deviceMap: udev.NewDeviceMapWithSysfs(db, udev.NewSysFSDataProvider(class, class)),
			crawl:     func(ctx context.Context) ([]crawler.Device, error) { return crawler.BlockDevices(ctx, class) }}
		c := cache.New()
		cfg := netlinkConfig()
		metrics := monitoring.GetMetrics("partial-crawl")
		cl := test_utils.NewFakeClient()
		discoverer := bd.NewDiscoverer(cl, logger.NewNop(), metrics, c, bd.DiscovererConfig{
			NodeName: "node", MachineID: "test", MissingBlockDeviceRetention: time.Hour,
		})
		require.NoError(t, cl.Create(t.Context(), &v1alpha1.BlockDevice{
			ObjectMeta: metav1.ObjectMeta{Name: "expired"},
			Status: v1alpha1.BlockDeviceStatus{Path: "/dev/expired", NodeName: "node", Conditions: []metav1.Condition{{
				Type: v1alpha1.BlockDeviceConditionMissing, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonDeviceNotFound,
				LastTransitionTime: metav1.NewTime(time.Now().Add(-2 * time.Hour)),
			}}},
		}))
		for _, name := range []string{"snc-b", "in-use", "gone"} {
			require.NoError(t, cl.Create(t.Context(), &v1alpha1.BlockDevice{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Status:     v1alpha1.BlockDeviceStatus{Path: "/dev/" + name, NodeName: "node", Consumable: name != "in-use"},
			}))
		}
		discover := func() map[string]v1alpha1.BlockDevice {
			t.Helper()
			_, err := discoverer.Discover(t.Context())
			require.NoError(t, err)
			var list v1alpha1.BlockDeviceList
			require.NoError(t, cl.List(t.Context(), &list))
			result := make(map[string]v1alpha1.BlockDevice)
			for _, device := range list.Items {
				result[device.Status.Path] = device
			}
			return result
		}
		var out bytes.Buffer
		log, err := logger.NewLoggerToWriter(&out, logger.InfoLevel)
		require.NoError(t, err)
		r := startListenWith(t, s, cfg, func(int32) error {
			return s.fillTheCache(t.Context(), log, c, cfg, metrics)
		})
		defer r.stop(t)
		advance(deviceCrawlInterval + time.Minute)
		require.GreaterOrEqual(t, r.passes.Load(), int32(2))
		require.Contains(t, s.deviceMap.All(), "8:0")
		require.NotContains(t, s.deviceMap.All(), "8:16")
		require.True(t, c.DevicesIncomplete())
		require.Equal(t, 1, strings.Count(out.String(), "cannot read block device snc-b"))
		require.Contains(t, out.String(), "b8:16")
		got := discover()
		require.Contains(t, got, "/dev/snc-a")
		aoe := got["/dev/etherd/e0.0"]
		require.Equal(t, int64(20971520*512), aoe.Status.Size.Value())
		require.Equal(t, "snc-b", got["/dev/snc-b"].Name)
		require.Contains(t, got, "/dev/gone")
		require.Contains(t, got, "/dev/expired")
		require.Contains(t, got, "/dev/in-use")
		require.Empty(t, got["/dev/in-use"].Status.Conditions)
		require.NoError(t, os.Remove(bad))
		require.NoError(t, os.WriteFile(bad, []byte("E:ID_SERIAL_SHORT=recovered\n"), 0o644))
		advance(deviceCrawlInterval)
		require.False(t, c.DevicesIncomplete())
		require.Equal(t, "recovered", s.deviceMap.All()["8:16"].Serial)
		got = discover()
		require.Equal(t, aoe.Name, got["/dev/etherd/e0.0"].Name)
		require.Contains(t, got, "/dev/snc-b")
		require.NotEqual(t, "snc-b", got["/dev/snc-b"].Name)
		require.NotContains(t, got, "/dev/gone")
		require.NotContains(t, got, "/dev/expired")
		require.NotEmpty(t, got["/dev/in-use"].Status.Conditions)
		require.Equal(t, v1alpha1.BlockDeviceConditionMissing, got["/dev/in-use"].Status.Conditions[0].Type)
	})
}

func TestFailedBlockListingKeepsStartupClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		class := filepath.Join(t.TempDir(), "missing")
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(ctx context.Context) ([]crawler.Device, error) {
			return crawler.BlockDevices(ctx, class)
		}}
		r := startListenWith(t, s, netlinkConfig(), func(int32) error { return nil })
		defer r.stop(t)
		advance(deviceCrawlInterval + time.Minute)
		require.Zero(t, r.fills.Load())
		require.Zero(t, r.passes.Load())
		require.NoError(t, os.Mkdir(class, 0o755))
		advance(31 * time.Second)
		require.Positive(t, r.passes.Load())
	})
}

func TestFailedFillDoesNotReplayAddAfterRemove(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir())}
		fail := make(chan struct{})
		r := startListenWith(t, s, netlinkConfig(), func(n int32) error {
			if n == 2 {
				<-fail
				return errors.New("lvs failed")
			}
			return nil
		})
		defer r.stop(t)
		advance(time.Second)
		require.Equal(t, int32(1), r.passes.Load())

		env := disk("sda", "0").Env
		r.events <- netlink.UEvent{Action: netlink.ADD, Env: env}
		synctest.Wait()
		require.Contains(t, s.deviceMap.All(), "8:0")
		// Queue REMOVE before the failed fill can send the stale ADD again.
		go func() { r.events <- netlink.UEvent{Action: netlink.REMOVE, Env: env} }()
		synctest.Wait()
		close(fail)
		advance(time.Second)

		require.Equal(t, int32(3), r.fills.Load())
		require.Equal(t, int32(2), r.passes.Load())
		require.Empty(t, s.deviceMap.All(), "retrying the fill must not restore a removed disk")
	})
}

func TestPeriodicCrawlPreservesConcurrentEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var walks atomic.Int32
		old, added, missed := disk("sda", "0"), disk("sdb", "16"), disk("sdc", "32")
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(context.Context) ([]crawler.Device, error) {
			if walks.Add(1) == 1 {
				return []crawler.Device{old}, nil
			}
			<-release
			return []crawler.Device{old, missed}, nil
		}}
		r := startListenWith(t, s, netlinkConfig(), func(int32) error { return nil })
		defer r.stop(t)
		advance(deviceCrawlInterval)
		require.Equal(t, int32(2), walks.Load())
		r.events <- netlink.UEvent{Action: netlink.ADD, Env: added.Env}
		r.events <- netlink.UEvent{Action: netlink.REMOVE, Env: old.Env}
		synctest.Wait()
		require.Contains(t, s.deviceMap.All(), "8:16")
		require.NotContains(t, s.deviceMap.All(), "8:0")
		close(release)
		synctest.Wait()
		got := s.deviceMap.All()
		require.Contains(t, got, "8:32")
		require.Contains(t, got, "8:16")
		require.NotContains(t, got, "8:0")
	})
}

func TestMonitorErrorRecrawlsAndKeepsListening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var walks atomic.Int32
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(context.Context) ([]crawler.Device, error) {
			if walks.Add(1) == 1 {
				return []crawler.Device{}, nil
			}
			return []crawler.Device{disk("sdb", "16")}, nil
		}}
		r := startListenWith(t, s, netlinkConfig(), func(int32) error { return nil })
		defer r.stop(t)
		advance(time.Second)
		r.events <- netlink.UEvent{Action: netlink.ADD, Env: disk("sda", "0").Env}
		advance(time.Second)
		require.Contains(t, s.deviceMap.All(), "8:0")
		require.Equal(t, int32(1), walks.Load(), "ordinary events do not trigger a crawl")
		r.errs <- syscall.ENOBUFS
		<-r.reconnected
		synctest.Wait()
		require.Equal(t, int32(2), walks.Load())
		require.NotContains(t, s.deviceMap.All(), "8:0")
		require.Contains(t, s.deviceMap.All(), "8:16")
		r.events <- netlink.UEvent{Action: netlink.REMOVE, Env: disk("sdb", "16").Env}
		synctest.Wait()
		require.Empty(t, s.deviceMap.All())
	})
}

func TestStuckCrawlDoesNotBlockPassesOrStartAnotherWalk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var walks atomic.Int32
		s := &scanner{deviceMap: udev.NewDeviceMap(t.TempDir()), crawl: func(context.Context) ([]crawler.Device, error) {
			switch walks.Add(1) {
			case 1:
				return []crawler.Device{disk("sda", "0")}, nil
			case 2:
				<-release
				return []crawler.Device{}, nil
			case 3:
				return []crawler.Device{disk("sdc", "32")}, errors.New("unreadable uevent")
			default:
				return []crawler.Device{disk("sdd", "48")}, nil
			}
		}}
		r := startListenWith(t, s, netlinkConfig(), func(int32) error { return nil })
		defer r.stop(t)
		advance(deviceCrawlInterval)
		before := r.passes.Load()
		r.errs <- syscall.EBADF
		<-r.reconnected
		r.errs <- syscall.ENOBUFS
		<-r.reconnected
		r.events <- netlink.UEvent{Action: netlink.ADD, Env: disk("sdb", "16").Env}
		advance(deviceCrawlInterval)
		require.Greater(t, r.passes.Load()-before, int32(5))
		require.Equal(t, int32(2), walks.Load())
		close(release)
		synctest.Wait()
		require.Equal(t, int32(3), walks.Load(), "one pending retry for both monitor errors")
		got := s.deviceMap.All()
		require.Contains(t, got, "8:0", "discard even a successful result past the deadline")
		require.Contains(t, got, "8:16")
		require.NotContains(t, got, "8:32", "do not publish partial results")
		advance(deviceCrawlInterval)
		require.Contains(t, s.deviceMap.All(), "8:48")
	})
}

func TestLsblkRescansWithoutCrawling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var walks int
		s := &scanner{crawl: func(context.Context) ([]crawler.Device, error) {
			walks++
			return nil, nil
		}}
		r := startListenWith(t, s, config.Config{}, func(int32) error { return nil })
		defer r.stop(t)
		advance(5*time.Minute + time.Second)
		require.Equal(t, int32(11), r.passes.Load())
		r.errs <- syscall.ENOBUFS
		<-r.reconnected
		advance(time.Second)
		require.Equal(t, int32(12), r.passes.Load())
		require.Zero(t, walks)
	})
}
