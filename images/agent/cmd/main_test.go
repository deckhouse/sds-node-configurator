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
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	crcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/scanner"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type scannerCache struct {
	informertest.FakeInformers
	started bool
	waiting chan struct{}
	synced  chan error
}

// Informers registered before startup join the manager's cache barrier.
// Later GetInformer calls wait only in the calling runnable.
func (c *scannerCache) WaitForCacheSync(ctx context.Context) bool {
	c.started = true
	return len(c.InformersByGVK) == 0 || c.wait(ctx) == nil
}

func (c *scannerCache) GetInformer(ctx context.Context, obj client.Object, opts ...crcache.InformerGetOption) (crcache.Informer, error) {
	if _, ok := obj.(*v1alpha1.BlockDevice); !ok {
		return nil, errors.New("expected BlockDevice informer")
	}
	informer, err := c.FakeInformers.GetInformer(ctx, obj, opts...)
	if err != nil || !c.started {
		return informer, err
	}
	return informer, c.wait(ctx)
}

func (c *scannerCache) wait(ctx context.Context) error {
	close(c.waiting)
	select {
	case <-ctx.Done():
		return errors.New("informer sync timed out")
	case err := <-c.synced:
		return err
	}
}

func TestScannerWaitsForBlockDeviceCache(t *testing.T) {
	for _, scenario := range []string{"scan after sync", "other runnable starts", "cancel during sync", "sync error"} {
		t.Run(scenario, func(t *testing.T) {
			testScannerStartup(t, scenario)
		})
	}
}

func testScannerStartup(t *testing.T, scenario string) {
	ctx, cancel := context.WithCancel(t.Context())
	c := &scannerCache{
		FakeInformers: informertest.FakeInformers{Scheme: test_utils.NewFakeClient().Scheme()},
		waiting:       make(chan struct{}),
		synced:        make(chan error, 1),
	}
	defer cancel()
	defer close(c.synced)
	mgr, err := manager.New(&rest.Config{Host: "https://unused.invalid"}, manager.Options{
		Scheme:   c.Scheme,
		NewCache: func(*rest.Config, crcache.Options) (crcache.Cache, error) { return c, nil },
		Metrics:  server.Options{BindAddress: "0"},
	})
	require.NoError(t, err)
	started := make(chan struct{})
	require.NoError(t, addScanner(mgr, &firstPassScanner{}, func(scanner.PostDiscoverRegistrar) {}, func(context.Context) error {
		close(started)
		return nil
	}))
	other := make(chan struct{})
	require.NoError(t, mgr.Add(manager.RunnableFunc(func(context.Context) error {
		close(other)
		return nil
	})))
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	const timeout = 3 * time.Second
	select {
	case <-c.waiting:
	case <-time.After(timeout):
		t.Fatal("no wait for BlockDevice informer")
	}
	select {
	case <-started:
		t.Fatal("scanner started before cache sync")
	default:
	}
	var wantErr error
	switch scenario {
	case "scan after sync":
		c.synced <- nil
		select {
		case <-started:
		case <-time.After(timeout):
			t.Fatal("scanner did not start after sync")
		}
		cancel()
	case "other runnable starts":
		select {
		case <-other:
		case <-time.After(timeout):
			t.Fatal("BlockDevice sync blocked another runnable")
		}
		cancel()
	case "cancel during sync":
		cancel()
	case "sync error":
		wantErr = errors.New("informer failed")
		c.synced <- wantErr
	}
	select {
	case err := <-done:
		require.ErrorIs(t, err, wantErr)
	case <-time.After(timeout):
		t.Fatal("mgr.Start did not return")
	}
	if scenario != "scan after sync" {
		select {
		case <-started:
			t.Fatal("scanner started without a synchronized informer")
		default:
		}
	}
}

func TestFilterDiscoveryWaitsForScannerCache(t *testing.T) {
	calls := 0
	onScan, onFilter := afterFirstScan(func(context.Context) (controller.Result, error) {
		calls++
		return controller.Result{}, nil
	})
	_, err := onFilter(t.Context())
	assert.NoError(t, err)
	assert.Zero(t, calls)
	_, err = onScan(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, 1, calls)
	_, err = onFilter(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, 2, calls)
}

const (
	reattachNode    = "node-0"
	reattachBaseDir = "/var/lib/deckhouse/sds/file-devices"
)

func reattachLVG(name, nodeName string, entries ...v1alpha1.LVMVolumeGroupFileDeviceSpec) v1alpha1.LVMVolumeGroup {
	return v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg-" + name,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: nodeName},
			FileDevices:           entries,
		},
	}
}

func reattachEntry(name, dir string) v1alpha1.LVMVolumeGroupFileDeviceSpec {
	return v1alpha1.LVMVolumeGroupFileDeviceSpec{
		Name:      name,
		Directory: dir,
		Size:      resource.MustParse("1Gi"),
	}
}

// paths flattens the collector's result so a test can assert on what losetup would
// actually be pointed at.
func paths(items []utils.LVGWithFileDevices) []string {
	var out []string
	for _, item := range items {
		for _, fd := range item.FileDevices {
			out = append(out, fd.FilePath)
		}
	}
	return out
}

// A spec-derived path outside the configured base directory must never reach
// losetup.
//
// The apiserver's pattern on spec.fileDevices[].directory rejects a malformed path
// but not one that is merely somewhere else, and this collector is the only
// file-device path whose input is not already known to be ours: the status-derived
// paths were written by the discoverer, which records a backing file only when it
// matched the managed naming pattern. Without the check here, an LVMVolumeGroup
// naming /etc would have the agent run `losetup --find` against
// /etc/sds-<lvg>.<entry>.img at every startup — attaching an arbitrary host file as
// a block device, and, since spec.fileDevices removed `loop` from LVMGlobalFilter,
// exposing whatever LVM metadata it carries to the agent's lvm.
func TestCollectFileDevicesToReattach_ConfinesSpecPathsToTheBaseDirectory(t *testing.T) {
	log := logger.NewNop()

	t.Run("an entry inside the base directory is collected", func(t *testing.T) {
		lvgs := []v1alpha1.LVMVolumeGroup{
			reattachLVG("lvg-a", reattachNode, reattachEntry("d1", reattachBaseDir)),
		}
		got := collectFileDevicesToReattach(log, lvgs, reattachNode, reattachBaseDir)
		assert.Equal(t, []string{reattachBaseDir + "/sds-lvg-a.d1.img"}, paths(got))
	})

	t.Run("a subdirectory of the base directory is collected", func(t *testing.T) {
		lvgs := []v1alpha1.LVMVolumeGroup{
			reattachLVG("lvg-a", reattachNode, reattachEntry("d1", reattachBaseDir+"/pool-1")),
		}
		got := collectFileDevicesToReattach(log, lvgs, reattachNode, reattachBaseDir)
		assert.Equal(t, []string{reattachBaseDir + "/pool-1/sds-lvg-a.d1.img"}, paths(got))
	})

	t.Run("an entry outside the base directory is skipped", func(t *testing.T) {
		for _, dir := range []string{"/etc", "/var/lib/kubelet", "/", "/var/lib/deckhouse/sds/file-devices-elsewhere"} {
			lvgs := []v1alpha1.LVMVolumeGroup{
				reattachLVG("lvg-a", reattachNode, reattachEntry("d1", dir)),
			}
			got := collectFileDevicesToReattach(log, lvgs, reattachNode, reattachBaseDir)
			assert.Empty(t, paths(got), "directory %q must not be reattached", dir)
		}
	})

	// The legacy base directory is the one path outside the configured base that
	// must still be reattached: entries created before the node tree moved to
	// /var/lib/deckhouse/sds keep naming it, `directory` is immutable, and their
	// backing files really are there. A node that reboots before the discoverer
	// wrote status.nodes[].fileDevices has only the spec to go on, and skipping
	// the entry brings the Volume Group up short of its loop Physical Volume.
	t.Run("an entry in the legacy base directory is collected", func(t *testing.T) {
		for _, dir := range []string{internal.LegacyFileDevicesDirectory, internal.LegacyFileDevicesDirectory + "/pool-1"} {
			lvgs := []v1alpha1.LVMVolumeGroup{
				reattachLVG("lvg-a", reattachNode, reattachEntry("d1", dir)),
			}
			got := collectFileDevicesToReattach(log, lvgs, reattachNode, reattachBaseDir)
			assert.Equal(t, []string{dir + "/sds-lvg-a.d1.img"}, paths(got), "directory %q must be reattached", dir)
		}
	})

	t.Run("the parent of the legacy base directory is skipped", func(t *testing.T) {
		lvgs := []v1alpha1.LVMVolumeGroup{
			reattachLVG("lvg-a", reattachNode, reattachEntry("d1", "/opt/deckhouse/sds")),
		}
		got := collectFileDevicesToReattach(log, lvgs, reattachNode, reattachBaseDir)
		assert.Empty(t, paths(got))
	})

	t.Run("a '..' escape is skipped", func(t *testing.T) {
		// validateFileDevice rejects '..' before provisioning, but nothing rejects
		// it before this collector runs. filepath.Clean resolves it, so the check
		// sees the path it would really open.
		lvgs := []v1alpha1.LVMVolumeGroup{
			reattachLVG("lvg-a", reattachNode, reattachEntry("d1", reattachBaseDir+"/../../../etc")),
		}
		got := collectFileDevicesToReattach(log, lvgs, reattachNode, reattachBaseDir)
		assert.Empty(t, paths(got))
	})

	t.Run("a bad entry does not take the good ones down with it", func(t *testing.T) {
		lvgs := []v1alpha1.LVMVolumeGroup{
			reattachLVG("lvg-a", reattachNode,
				reattachEntry("bad", "/etc"),
				reattachEntry("good", reattachBaseDir),
			),
		}
		got := collectFileDevicesToReattach(log, lvgs, reattachNode, reattachBaseDir)
		assert.Equal(t, []string{reattachBaseDir + "/sds-lvg-a.good.img"}, paths(got))
	})

	// An empty base directory is what the unit tests of the reconciler use and what
	// a zero-value config would carry; it must not silently start filtering.
	t.Run("an empty base directory disables the check", func(t *testing.T) {
		lvgs := []v1alpha1.LVMVolumeGroup{
			reattachLVG("lvg-a", reattachNode, reattachEntry("d1", "/somewhere/else")),
		}
		got := collectFileDevicesToReattach(log, lvgs, reattachNode, "")
		assert.Equal(t, []string{"/somewhere/else/sds-lvg-a.d1.img"}, paths(got))
	})
}

type reattachManager struct {
	manager.Manager
	cached client.Client
	api    client.Reader
}

func (m reattachManager) GetClient() client.Client    { return m.cached }
func (m reattachManager) GetAPIReader() client.Reader { return m.api }

func TestStartupReattachesPathMissingFromCachedStatus(t *testing.T) {
	ctx := t.Context()
	cached, api := test_utils.NewFakeClient(), test_utils.NewFakeClient()
	lvg := reattachLVG("lvg-a", reattachNode, reattachEntry("d1", "/mnt/data"))
	require.NoError(t, cached.Create(ctx, lvg.DeepCopy()))

	const path = "/mnt/data/sds-lvg-a.d1.img"
	lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{
		Name:        reattachNode,
		FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{Name: "d1", FilePath: path}},
	}}
	require.NoError(t, api.Create(ctx, &lvg))

	cmd := mock_utils.NewMockCommands(gomock.NewController(t))
	cmd.EXPECT().FindLoopDeviceByFile(gomock.Any(), path).Return("find", "", nil)
	cmd.EXPECT().SetupLoopDevice(gomock.Any(), path).Return("setup", "/dev/loop7", nil)
	cmd.EXPECT().SetLoopDirectIO(gomock.Any(), "/dev/loop7").Return("direct", nil)
	mgr := reattachManager{cached: cached, api: api}
	require.NoError(t, reattachFileDevicesAtStartup(ctx, logger.NewNop(), mgr, cmd, reattachNode, reattachBaseDir, time.Second))
}

// Status-derived paths bypass the base-directory check on purpose: the discoverer
// only records a backing file whose basename matched the managed pattern, so such a
// path is one this agent created — and refusing it would leave a loop device
// unattached after a reboot for a Volume Group that is perfectly healthy, merely
// configured before the base directory was narrowed.
func TestCollectFileDevicesToReattach_KeepsStatusPaths(t *testing.T) {
	lvg := reattachLVG("lvg-a", reattachNode)
	lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{
		Name: reattachNode,
		FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{
			Name:       "d1",
			FilePath:   "/mnt/data/sds-lvg-a.d1.img",
			LoopDevice: "/dev/loop0",
		}},
	}}

	got := collectFileDevicesToReattach(logger.NewNop(), []v1alpha1.LVMVolumeGroup{lvg}, reattachNode, reattachBaseDir)
	assert.Equal(t, []string{"/mnt/data/sds-lvg-a.d1.img"}, paths(got))
}

// Another node's LVMVolumeGroups are not this agent's to reattach, and a spec entry
// already covered by a status entry must not be listed twice — losetup --nooverlap
// would cope, but the duplicate spends a host command per startup for nothing.
func TestCollectFileDevicesToReattach_FiltersByNodeAndDeduplicates(t *testing.T) {
	sameFile := reattachBaseDir + "/sds-lvg-a.d1.img"

	local := reattachLVG("lvg-a", reattachNode, reattachEntry("d1", reattachBaseDir))
	local.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{
		Name:        reattachNode,
		FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{Name: "d1", FilePath: sameFile, LoopDevice: "/dev/loop0"}},
	}}
	foreign := reattachLVG("lvg-b", "node-1", reattachEntry("d1", reattachBaseDir))

	got := collectFileDevicesToReattach(logger.NewNop(), []v1alpha1.LVMVolumeGroup{local, foreign}, reattachNode, reattachBaseDir)

	assert.Equal(t, []string{sameFile}, paths(got))
	if assert.Len(t, got, 1) {
		assert.Equal(t, "lvg-a", got[0].LVGName)
		assert.Equal(t, "/dev/loop0", got[0].FileDevices[0].LoopDevice,
			"the status entry carries the recorded loop and must win over the bare spec path")
	}
}
