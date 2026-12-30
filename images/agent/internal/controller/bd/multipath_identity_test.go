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

package bd

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const (
	oldName = "dev-5ae6d2df0e7b55e9751a6d83b27c4946fc4ebd61"
	nameA   = "dev-mpath-5297b1b648cb5996c946e2d61dd10b43ff3059cf"
	nameB   = "dev-mpath-60b69207b1de61d3497faf9efd680c16e10fe5d5"
	wwidA   = "360002ac000000000000000330002ce66"
	wwidB   = "360002ac000000000000000390002ce66"
)

func multipathFixture(t *testing.T, busy bool) (*Discoverer, []internal.Device, v1alpha1.BlockDevice) {
	t.Helper()
	d := setupDiscoverer()
	d.cfg.SysBlockPath = t.TempDir()
	d.publishedDevices = func() utils.PublishedBlockDevices { return utils.PublishedBlockDevices{} }
	d.unreadableMultipathDevices = func() []string { return nil }
	d.multipathPaths = func() map[string]struct{} { return nil }
	devs := []internal.Device{
		{Name: "/dev/mapper/mpathan", KName: "/dev/dm-2", Type: "mpath", DMUUID: "mpath-" + wwidA, Size: resource.MustParse("2Ti"), Serial: "SGH503HGP0", WWNInherited: "0x" + wwidA[1:]},
		{Name: "/dev/mapper/mpathap", KName: "/dev/dm-19", Type: "mpath", DMUUID: "mpath-" + wwidB, Size: resource.MustParse("512Gi"), Serial: "SGH503HGP0", WWNInherited: "0x" + wwidB[1:]},
	}
	if busy {
		for i := range devs {
			devs[i].FSType = internal.LVMFSType
		}
	}
	old := internal.NewBlockDeviceCandidateByDevice(&devs[0], d.cfg.NodeName, d.cfg.MachineID)
	old.Name = oldName
	return d, devs, old.AsAPIBlockDevice()
}

func scanMaps(t *testing.T, d *Discoverer, devices []internal.Device, retry bool) map[string]v1alpha1.BlockDevice {
	t.Helper()
	d.sdsCache.StoreDevices(devices, bytes.Buffer{})
	gotRetry, err := d.blockDeviceReconcile(t.Context())
	require.NoError(t, err)
	require.Equal(t, retry, gotRetry)
	got, err := d.bdCl.GetAPIBlockDevices(t.Context(), DiscovererName, nil)
	require.NoError(t, err)
	return got
}

func TestMultipathOccupiedMigration(t *testing.T) {
	for _, by := range []string{"WWN", "PV"} {
		t.Run(by, func(t *testing.T) {
			d, devs, old := multipathFixture(t, true)
			if by == "PV" {
				old.Status.Wwn = ""
				old.Status.PVUuid = "pv-a"
				tags := internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=group"
				d.sdsCache.StorePVs([]internal.PVData{
					{PVName: devs[0].Name, PVUuid: "pv-a", VGName: "group", VGUuid: "vg", VGTags: tags},
					{PVName: devs[1].Name, PVUuid: "pv-b", VGName: "group", VGUuid: "vg", VGTags: tags},
				}, bytes.Buffer{})
			}
			old.Status.Path = "/dev/mapper/previous"
			old.Labels["user"] = "keep"
			require.NoError(t, d.cl.Create(t.Context(), &old))
			a, b := devs[0], devs[1]
			for _, pass := range [][]internal.Device{{b, a}, {b}, {a, b}, {a}, {b, a}} {
				got := scanMaps(t, d, pass, false)
				require.Len(t, got, 2)
				assert.Equal(t, a.Name, got[oldName].Status.Path)
				assert.Equal(t, "keep", got[oldName].Labels["user"])
				assert.Equal(t, b.Name, got[nameB].Status.Path)
			}
		})
	}
}

func TestMultipathAmbiguousOwner(t *testing.T) {
	for _, reason := range []string{"duplicate WWN", "no evidence", "duplicate map"} {
		t.Run(reason, func(t *testing.T) {
			d, devs, old := multipathFixture(t, true)
			var log bytes.Buffer
			d.log, _ = logger.NewLoggerToWriter(&log, logger.TraceLevel)
			switch reason {
			case "duplicate WWN":
				devs[1].WWNInherited = devs[0].WWNInherited
			case "no evidence":
				old.Status.Wwn = ""
			case "duplicate map":
				devs[1].DMUUID = devs[0].DMUUID
			}
			require.NoError(t, d.cl.Create(t.Context(), &old))
			for range 2 {
				got := scanMaps(t, d, devs, true)
				require.Len(t, got, 1)
				assert.Equal(t, old.ResourceVersion, got[oldName].ResourceVersion)
				assert.Contains(t, log.String(), wwidA)
				if reason != "duplicate map" {
					assert.Contains(t, log.String(), wwidB)
				}
				slices.Reverse(devs)
			}
		})
	}
}

func TestMultipathShortWWNIsNotProofOfOwnership(t *testing.T) {
	d, devs, old := multipathFixture(t, true)
	old.Status.Wwn = "0x60002ac000000000"
	devs[1].WWNInherited = old.Status.Wwn
	require.NoError(t, d.cl.Create(t.Context(), &old))
	got := scanMaps(t, d, devs[1:], true)
	require.Len(t, got, 1)
	require.Equal(t, old.ResourceVersion, got[oldName].ResourceVersion)
}

func TestLegacyWWIDBinding(t *testing.T) {
	d, devs, old := multipathFixture(t, true)
	rec := events.NewFakeRecorder(5)
	d.cfg.Recorder = rec
	old.Status.Wwn = ""
	old.Status.PVUuid = "cloned"
	require.NoError(t, d.cl.Create(t.Context(), &old))
	var log bytes.Buffer
	d.log, _ = logger.NewLoggerToWriter(&log, logger.TraceLevel)
	var pvs []internal.PVData
	for i := range devs {
		devs[i].WWNInherited = ""
		pvs = append(pvs, internal.PVData{
			PVName: devs[i].Name, PVUuid: "cloned", VGUuid: "vg", VGName: "group",
			VGTags: internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=group",
		})
	}
	d.sdsCache.StorePVs(pvs, bytes.Buffer{})
	ambiguous := scanMaps(t, d, devs, true)
	require.Equal(t, old.ResourceVersion, ambiguous[oldName].ResourceVersion)
	require.Len(t, rec.Events, 1)
	assert.Contains(t, <-rec.Events, "Warning MultipathIdentityConflict")
	log.Reset()
	for i := range devs {
		d.sdsCache.StorePVs(pvs[i:i+1], bytes.Buffer{})
		got := scanMaps(t, d, devs[i:i+1], i == 1)
		assert.Equal(t, wwidA, got[oldName].Annotations["storage.deckhouse.io/multipath-wwid"])
		assert.Equal(t, devs[0].Name, got[oldName].Status.Path)
	}
	assert.Contains(t, log.String(), wwidA)
	assert.Contains(t, log.String(), wwidB)
	require.Len(t, rec.Events, 1)
	assert.Contains(t, <-rec.Events, "conflict with pinned WWID "+wwidA)
}

func TestDMIdentityOutage(t *testing.T) {
	t.Run("expired Missing survives outage and clears on recovery", func(t *testing.T) {
		d, devs, old := multipathFixture(t, true)
		d.cfg.MissingBlockDeviceRetention = time.Hour
		old.Status.Conditions = missingBD(oldName, metav1.ConditionTrue, v1alpha1.ReasonDeviceNotFound, time.Now().Add(-2*time.Hour)).Status.Conditions
		require.NoError(t, d.cl.Create(t.Context(), &old))
		devs[0].DMUUID = ""
		got := scanMaps(t, d, devs[:1], true)
		require.Equal(t, old.ResourceVersion, got[oldName].ResourceVersion)
		devs[0].DMUUID = "mpath-" + wwidA
		got = scanMaps(t, d, devs[:1], false)
		require.Contains(t, got, oldName)
		require.Nil(t, missingTrue(got[oldName]))
	})
	for _, fs := range []string{"", internal.LVMFSType} {
		t.Run("dm-"+fs, func(t *testing.T) {
			d, devs, _ := multipathFixture(t, false)
			dev := devs[0]
			dev.Type, dev.DMUUID, dev.FSType = "dm", "CRYPT-LUKS2-abc", fs
			before := scanMaps(t, d, []internal.Device{dev}, false)
			require.Contains(t, before, oldName)
			dev.DMUUID = ""
			got := scanMaps(t, d, []internal.Device{dev}, true)
			assert.Equal(t, before, got)
			dev.DMUUID = "CRYPT-LUKS2-abc"
			got = scanMaps(t, d, []internal.Device{dev}, false)
			assert.Equal(t, before[oldName].Status.Conditions, got[oldName].Status.Conditions)
		})
	}
	t.Run("ordinary DM partition without parent", func(t *testing.T) {
		d, _, _ := multipathFixture(t, false)
		part := internal.Device{Name: "/dev/mapper/plain1", KName: "/dev/dm-3", PkName: "/dev/dm-2",
			Type: "part", Size: resource.MustParse("100Gi"), PartUUID: "part-a", DMUUID: "part1-CRYPT-LUKS2-abc"}
		got := scanMaps(t, d, []internal.Device{part}, false)
		assert.Contains(t, got, "dev-3a6e9717baa322c012db0c229de2971c3ee9b1ab")
	})
}

func TestLegacyBusyMap(t *testing.T) {
	for _, scenario := range []string{"dm to mpath", "free status, busy now"} {
		t.Run(scenario, func(t *testing.T) {
			d, devs, old := multipathFixture(t, true)
			if scenario == "dm to mpath" {
				old.Status.Type = "dm"
			} else {
				old.Status.Consumable = true
				old.Status.FsType = ""
			}
			require.NoError(t, d.cl.Create(t.Context(), &old))
			got := scanMaps(t, d, devs[:1], false)
			assert.Equal(t, "mpath", got[oldName].Status.Type)
			assert.False(t, got[oldName].Status.Consumable)
			assert.Equal(t, internal.LVMFSType, got[oldName].Status.FsType)
			assert.NotContains(t, got, nameA)
		})
	}
}

func TestFreeMapKeepsIdentity(t *testing.T) {
	d, devs, old := multipathFixture(t, false)
	old.Labels["example.org/rack"] = "west"
	old.Annotations = map[string]string{"example.org/owner": "ops"}
	old.OwnerReferences = []metav1.OwnerReference{{Name: "owner", Kind: "Test", APIVersion: "v1", UID: "123"}}
	require.NoError(t, d.cl.Create(t.Context(), &old))
	devs[0].Name, devs[1].Name = devs[1].Name, devs[0].Name
	for range 2 {
		got := scanMaps(t, d, devs, false)
		require.Len(t, got, 2)
		require.Contains(t, got, oldName)
		assert.Equal(t, devs[0].Name, got[oldName].Status.Path)
		assert.Equal(t, "west", got[oldName].Labels["example.org/rack"])
		assert.Equal(t, "ops", got[oldName].Annotations["example.org/owner"])
		assert.Equal(t, old.OwnerReferences, got[oldName].OwnerReferences)
		assert.Equal(t, wwidA, got[oldName].Annotations["storage.deckhouse.io/multipath-wwid"])
		devs[0].WWNInherited = ""
		devs[0].Name, devs[1].Name = devs[1].Name, devs[0].Name
	}
	devs[1].Name = "/dev/mapper/other"
	require.Len(t, scanMaps(t, d, devs[1:], false), 1)
	got := scanMaps(t, d, devs, false)
	require.Len(t, got, 2)
	require.Contains(t, got, nameA)
	require.Contains(t, got, nameB)
}

func TestMultipathUnresolvedAlias(t *testing.T) {
	for _, busy := range []bool{false, true} {
		d, devs, _ := multipathFixture(t, busy)
		var log bytes.Buffer
		d.log, _ = logger.NewLoggerToWriter(&log, logger.TraceLevel)
		before := scanMaps(t, d, devs, false)
		devs[0].Name, devs[0].WWNInherited, devs[0].DMUUID = "/dev/mapper/renamed", "", ""
		for range 3 {
			got := scanMaps(t, d, devs[:1], true)
			assert.Equal(t, before[nameA].ResourceVersion, got[nameA].ResourceVersion)
			assert.Equal(t, before[nameB].ResourceVersion, got[nameB].ResourceVersion)
		}
		d.unreadableMultipathDevices = func() []string { return []string{devs[0].KName} }
		assert.Equal(t, before, scanMaps(t, d, devs[:1], true))
		d.unreadableMultipathDevices = func() []string { return nil }
		assert.Contains(t, log.String(), "renamed")
		assert.Contains(t, log.String(), nameB)
		devs[0].DMUUID = "mpath-" + wwidA
		got := scanMaps(t, d, devs[:1], false)
		assert.Equal(t, devs[0].Name, got[nameA].Status.Path)
		if busy {
			assert.Len(t, got[nameB].Status.Conditions, 2)
		} else {
			assert.NotContains(t, got, nameB)
		}
	}
}

func TestKnownDMGrowsWhileUnreadable(t *testing.T) {
	d, devs, _ := multipathFixture(t, false)
	dev := devs[0]
	dev.Type, dev.DMUUID = "dm", "CRYPT-abc"
	require.Contains(t, scanMaps(t, d, []internal.Device{dev}, false), oldName)
	dev.DMUUID, dev.Size = "", resource.MustParse("3Ti")
	got := scanMaps(t, d, []internal.Device{dev}, true)
	assert.Zero(t, dev.Size.Cmp(got[oldName].Status.Size))
}

func TestAmbiguousFreeMapMetadata(t *testing.T) {
	d, devs, old := multipathFixture(t, false)
	var log bytes.Buffer
	d.log, _ = logger.NewLoggerToWriter(&log, logger.TraceLevel)
	old.Status.Wwn = ""
	old.Labels["example.org/rack"] = "west"
	old.Annotations = map[string]string{"example.org/owner": "ops"}
	old.OwnerReferences = []metav1.OwnerReference{{Name: "owner", Kind: "Test", APIVersion: "v1", UID: "123"}}
	require.NoError(t, d.cl.Create(t.Context(), &old))
	got := scanMaps(t, d, devs, false)
	require.Len(t, got, 2)
	for _, obj := range got {
		assert.NotContains(t, obj.Labels, "example.org/rack")
		assert.NotContains(t, obj.Annotations, "example.org/owner")
		assert.Empty(t, obj.OwnerReferences)
	}
	for _, key := range []string{oldName, "example.org/rack", "example.org/owner", "Test/owner"} {
		assert.Contains(t, log.String(), key)
	}
}

func TestTwoLegacyFreeMaps(t *testing.T) {
	d, devs, known := multipathFixture(t, false)
	unknown := known.DeepCopy()
	unknown.Status.Path, unknown.Status.Wwn = devs[1].Name, ""
	unknown.Name = "dev-second"
	require.NoError(t, d.cl.Create(t.Context(), &known))
	require.NoError(t, d.cl.Create(t.Context(), unknown))
	got := scanMaps(t, d, devs, false)
	require.Len(t, got, 2)
	assert.Equal(t, wwidA, got[oldName].Annotations[internal.MultipathWWIDAnnotation])
	assert.Equal(t, devs[1].Name, got[nameB].Status.Path)
}

func TestMultipathPartitionIdentity(t *testing.T) {
	d, devs, _ := multipathFixture(t, false)
	part := internal.Device{
		Name: "/dev/mapper/mpathan1", KName: "/dev/dm-3", PkName: devs[0].KName,
		Type: "part", Size: resource.MustParse("100Gi"), PartUUID: "part-a", DMUUID: "part1-mpath-" + wwidA,
	}
	require.Empty(t, scanMaps(t, d, []internal.Device{part}, true))
	devs[0].DMUUID = ""
	require.Empty(t, scanMaps(t, d, []internal.Device{devs[0], part}, true))
	devs[0].DMUUID = "mpath-" + wwidB
	require.Empty(t, scanMaps(t, d, []internal.Device{devs[0], part}, true))
	devs[0].DMUUID = "mpath-" + wwidA
	got := scanMaps(t, d, []internal.Device{part, devs[0]}, false)
	require.Contains(t, got, "dev-mpath-351e89eab0a2d36c815b4a97ce3b0e352822c8ce")
	part.PartUUID = ""
	part.Serial = "must-not-be-used"
	require.Equal(t, got, scanMaps(t, d, []internal.Device{part, devs[0]}, true))
}

func TestNonMultipathNamesUnchanged(t *testing.T) {
	d, _, _ := multipathFixture(t, false)
	devs := []internal.Device{
		{Name: "/dev/sda", KName: "/dev/sda", Type: "disk", Serial: "SGH503HGP0", Size: resource.MustParse("2Ti")},
		{Name: "/dev/mapper/plain", KName: "/dev/dm-1", Type: "dm", DMUUID: "other-mpath-123", Serial: "parent-serial-xyz", Model: "TestModel", Size: resource.MustParse("2Ti")},
		{Name: "/dev/sdb1", KName: "/dev/sdb1", Type: "part", PkName: "/dev/sdb", PartUUID: "part-a", Size: resource.MustParse("512Gi")},
	}
	got := scanMaps(t, d, devs, false)
	require.Len(t, got, 3)
	assert.Equal(t, devs[0].Name, got["dev-5ae6d2df0e7b55e9751a6d83b27c4946fc4ebd61"].Status.Path)
	assert.Equal(t, devs[1].Name, got["dev-e53f91bb54ed880f2b056344b67ed11b2c86ec43"].Status.Path)
	assert.Equal(t, devs[2].Name, got["dev-3a6e9717baa322c012db0c229de2971c3ee9b1ab"].Status.Path)
}

type migrationClient struct {
	client.Client
	failDelete bool
}

func (c migrationClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if c.failDelete {
		return errors.New("delete failed")
	}
	return c.Client.Delete(ctx, obj, opts...)
}

func (c migrationClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if err := c.Get(ctx, client.ObjectKey{Name: oldName}, &v1alpha1.BlockDevice{}); err == nil {
		return errors.New("old BlockDevice is still present")
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestMultipathFreeMigration(t *testing.T) {
	for _, scenario := range []string{"replace", "delete failure", "finalizer"} {
		t.Run(scenario, func(t *testing.T) {
			d, devs, old := multipathFixture(t, false)
			old.Status.Wwn = ""
			if scenario == "finalizer" {
				old.Finalizers = []string{"example.org/hold"}
			}
			require.NoError(t, d.cl.Create(t.Context(), &old))
			d.cl = migrationClient{Client: d.cl, failDelete: scenario == "delete failure"}
			got := scanMaps(t, d, devs[:1], scenario != "replace")
			require.Len(t, got, 1)
			if scenario == "replace" {
				assert.True(t, got[nameA].Status.Consumable)
			} else {
				assert.Contains(t, got, oldName)
			}
		})
	}
}

func TestMultipathNoFallbackToSerial(t *testing.T) {
	d, devs, _ := multipathFixture(t, false)
	devs[0].DMUUID = ""
	got := scanMaps(t, d, devs, true)
	require.Len(t, got, 1)
	require.Contains(t, got, nameB)
	devs[0].DMUUID = "mpath-"
	require.Equal(t, got, scanMaps(t, d, devs[:1], true))
	devs[0].DMUUID = "mpath-" + wwidA
	devs[0].Serial, devs[0].WWNInherited = "", ""
	require.Contains(t, scanMaps(t, d, devs[:1], false), nameA)
}

func TestMultipath3PARPartitions(t *testing.T) {
	for _, fs := range []string{"", internal.LVMFSType} {
		t.Run("partitions_"+fs, func(t *testing.T) {
			d := setupDiscoverer()
			d.publishedDevices = func() utils.PublishedBlockDevices { return utils.PublishedBlockDevices{} }
			d.unreadableMultipathDevices = func() []string { return nil }
			d.multipathPaths = func() map[string]struct{} { return nil }
			size := resource.MustParse("100Gi")
			devices := []internal.Device{
				{Name: "/dev/sdf", KName: "/dev/sdf", Type: "disk", FSType: "mpath_member", Serial: "SGH503HGP0", Wwn: "0x60002ac000000000000000330002ce66"},
				{Name: "/dev/mapper/mpathan", KName: "/dev/dm-2", PkName: "/dev/sdf", Type: "mpath", DMUUID: "mpath-360002ac000000000000000330002ce66", Size: resource.MustParse("2Ti")},
				{Name: "/dev/mapper/mpathan1", KName: "/dev/dm-3", PkName: "/dev/dm-2", Type: "part", Size: size, PartUUID: "part-a", FSType: fs},
				{Name: "/dev/mapper/mpathan2", KName: "/dev/dm-4", PkName: "/dev/dm-2", Type: "part", Size: size, PartUUID: "part-b", FSType: fs},
			}
			d.sdsCache.StoreDevices(devices, bytes.Buffer{})
			if fs != "" {
				tags := internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=group"
				d.sdsCache.StorePVs([]internal.PVData{
					{PVName: devices[2].Name, PVUuid: "pv-a", VGName: "group", VGUuid: "vg", VGTags: tags},
					{PVName: devices[3].Name, PVUuid: "pv-b", VGName: "group", VGUuid: "vg", VGTags: tags},
				}, bytes.Buffer{})
			}
			candidates, _, err := d.getBlockDeviceCandidates(devices)
			require.NoError(t, err)
			require.Len(t, candidates, 2)
			require.NotEqual(t, candidates[0].Name, candidates[1].Name)
			require.Equal(t, "dev-mpath-351e89eab0a2d36c815b4a97ce3b0e352822c8ce", candidates[0].Name)
			_, err = d.blockDeviceReconcile(t.Context())
			require.NoError(t, err)
			var list v1alpha1.BlockDeviceList
			require.NoError(t, d.cl.List(t.Context(), &list))
			var parts []string
			for _, obj := range list.Items {
				t.Logf("%s -> %s (%s, %s)", obj.Name, obj.Status.Path, obj.Status.PartUUID, obj.Status.PVUuid)
				parts = append(parts, obj.Status.PartUUID)
			}
			assert.ElementsMatch(t, []string{"part-a", "part-b"}, parts)
		})
	}
}
