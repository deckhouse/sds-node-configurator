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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/bd"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
)

func TestMultipath3PARSelector(t *testing.T) {
	lun := func(slave, mapper, path, wwn string) []internal.Device {
		return []internal.Device{
			{Name: slave, KName: slave, Type: "disk", FSType: "mpath_member", Serial: "SGH503HGP0", Wwn: wwn},
			{Name: path, KName: mapper, PkName: slave, Type: "mpath", DMUUID: "mpath-3" + wwn[2:], Size: resource.MustParse("512Gi")},
		}
	}
	a := lun("/dev/sdf", "/dev/dm-2", "/dev/mapper/mpathan", "0x60002ac000000000000000330002ce66")
	b := lun("/dev/sdi", "/dev/dm-19", "/dev/mapper/mpathap", "0x60002ac000000000000000390002ce66")
	for _, scenario := range []struct {
		name  string
		scans [][]internal.Device
	}{
		{"second_lun_appears", [][]internal.Device{append(a, b...)}},
		{"first_lun_disappears_then_second_appears", [][]internal.Device{nil, b}},
		{"first_lun_returns", [][]internal.Device{nil, b, append(a, b...)}},
		{"first_lun_returns_alone", [][]internal.Device{nil, a}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := t.Context()
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			r := reconcilerWithMockedCommands(t, mc)
			cfg := bd.DiscovererConfig{NodeName: "test-node", MachineID: "test-id"}
			scan := func(devices []internal.Device) {
				c := cache.New()
				c.StoreDevices(devices, bytes.Buffer{})
				r.sdsCache.StoreDevices(devices, bytes.Buffer{})
				d := bd.NewDiscoverer(r.cl, r.log, r.metrics, c, cfg)
				_, err := d.Discover(ctx)
				require.NoError(t, err)
				var list v1alpha1.BlockDeviceList
				require.NoError(t, r.cl.List(ctx, &list))
				t.Logf("scan: %d devices, %d BlockDevices", len(devices), len(list.Items))
				for _, obj := range list.Items {
					t.Logf("%s -> %s (%s)", obj.Name, obj.Status.Path, obj.Status.Wwn)
				}
			}
			scan(a)
			var initial v1alpha1.BlockDeviceList
			require.NoError(t, r.cl.List(ctx, &initial))
			require.Len(t, initial.Items, 1)
			lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}}
			lvg.Spec.Local.NodeName = cfg.NodeName
			lvg.Spec.Type = internal.Local
			lvg.Spec.ActualVGNameOnTheNode = "vg"
			lvg.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{
				internal.MetadataNameLabelKey: initial.Items[0].Name,
			}}
			for _, devices := range scenario.scans {
				scan(devices)
			}
			selected, err := r.bdCl.GetAPIBlockDevices(ctx, ReconcilerName, lvg.Spec.BlockDeviceSelector)
			require.NoError(t, err)
			selected = filterBlockDevicesByNodeName(selected, lvg.Spec.Local.NodeName)
			if ok, reason := validateSpecBlockDevices(lvg, selected); !ok {
				assert.Equal(t, "first_lun_disappears_then_second_appears", scenario.name)
				t.Log(reason)
				return
			}
			if failure := r.validateLVGForCreateFunc(ctx, lvg, selected); failure.message != "" {
				assert.Equal(t, "first_lun_disappears_then_second_appears", scenario.name)
				t.Log(failure.message)
				return
			}
			mc.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, nil)
			mc.EXPECT().CreatePV(gomock.Any(), "vg", gomock.Any()).DoAndReturn(func(_ context.Context, _, path string) (string, error) {
				assert.Equal(t, a[1].Name, path, "pvcreate")
				return "pvcreate", nil
			})
			mc.EXPECT().CreateVGLocal("vg", "group", gomock.Any()).DoAndReturn(func(_, _ string, paths []string) (string, error) {
				assert.Equal(t, []string{a[1].Name}, paths, "vgcreate")
				return "vgcreate", nil
			})
			mc.EXPECT().UdevadmTrigger(gomock.Any(), gomock.Any()).Return("udevadm trigger", nil)
			require.NoError(t, r.createVGComplex(ctx, lvg, selected))
		})
	}
}

func TestPendingGroupCannotUseLegacyMultipathName(t *testing.T) {
	ctx := t.Context()
	r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
	cache := r.sdsCache
	const oldName = "dev-5ae6d2df0e7b55e9751a6d83b27c4946fc4ebd61"
	cfg := bd.DiscovererConfig{NodeName: "test-node", MachineID: "test-id"}
	lvg := &v1alpha1.LVMVolumeGroup{}
	lvg.Spec.Local.NodeName = cfg.NodeName
	lvg.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
		Key: internal.MetadataNameLabelKey, Operator: metav1.LabelSelectorOpIn, Values: []string{oldName},
	}}}
	dev := internal.Device{
		Name: "/dev/mapper/mpathan", KName: "/dev/dm-2", Type: "mpath", Serial: "SGH503HGP0",
		DMUUID: "mpath-360002ac000000000000000330002ce66", Size: resource.MustParse("2Ti"),
	}
	old := internal.NewBlockDeviceCandidateByDevice(&dev, cfg.NodeName, cfg.MachineID)
	old.Name = oldName
	obj := old.AsAPIBlockDevice()
	require.NoError(t, r.cl.Create(ctx, &obj))
	stale, err := r.bdCl.GetAPIBlockDevices(ctx, ReconcilerName, lvg.Spec.BlockDeviceSelector)
	require.NoError(t, err)
	require.Len(t, stale, 1)

	cache.StoreDevices([]internal.Device{dev}, bytes.Buffer{})
	d := bd.NewDiscoverer(r.cl, r.log, r.metrics, cache, cfg)
	_, err = d.Discover(ctx)
	require.NoError(t, err)
	after, err := r.bdCl.GetAPIBlockDevices(ctx, ReconcilerName, lvg.Spec.BlockDeviceSelector)
	require.NoError(t, err)
	require.Empty(t, after)
	ok, reason := validateSpecBlockDevices(lvg, after)
	require.False(t, ok)
	require.Contains(t, reason, oldName)
	require.Contains(t, reason, "WWID")
	failure := r.validateLVGForCreateFunc(ctx, lvg, stale)
	require.Contains(t, failure.message, "legacy multipath name")
}

func TestPinnedMapVGValidation(t *testing.T) {
	r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
	r.cfg.SysBlockPath = t.TempDir()
	dev := internal.Device{Name: "/dev/mapper/test", KName: "/dev/dm-7", Type: "mpath", Size: resource.MustParse("10Gi")}
	c := internal.NewBlockDeviceCandidateByDevice(&dev, "node", "machine")
	c.Name = "dev-old"
	obj := c.AsAPIBlockDevice()
	obj.Annotations = map[string]string{internal.MultipathWWIDAnnotation: "3600"}
	group := &v1alpha1.LVMVolumeGroup{}
	selected := map[string]v1alpha1.BlockDevice{c.Name: obj}
	for _, uuid := range []string{"mpath-3600", "mpath-3601", ""} {
		dev.DMUUID = uuid
		r.sdsCache.StoreDevices([]internal.Device{dev}, bytes.Buffer{})
		create := r.validateLVGForCreateFunc(t.Context(), group, selected)
		extend, _ := r.validateLVGForUpdateFunc(t.Context(), group, selected)
		assert.Equal(t, dev.DMUUID == "mpath-3600", create.message == "", create.message)
		assert.Equal(t, dev.DMUUID == "mpath-3600", extend.message == "", extend.message)
	}
}

func TestLegacyDMValidation(t *testing.T) {
	for _, uuid := range []string{"", "mpath-3600", "CRYPT-LUKS2-a", "LVM-b", "RAID-c"} {
		for _, kind := range []string{"dm", "part", "dm-child"} {
			t.Run(kind+"/"+uuid, func(t *testing.T) {
				r := reconcilerWithMockedCommands(t, mock_utils.NewMockCommands(gomock.NewController(t)))
				r.cfg.SysBlockPath = t.TempDir()
				dm := internal.Device{Name: "/dev/mapper/example", KName: "/dev/dm-999999", Type: "dm", DMUUID: uuid}
				devices := []internal.Device{dm}
				switch kind {
				case "part":
					devices = append(devices, internal.Device{Name: dm.Name + "1", KName: "/dev/dm-999998", PkName: dm.KName, Type: "part", PartUUID: "part"})
				case "dm-child":
					devices = append(devices, internal.Device{Name: dm.Name + "-child", KName: "/dev/dm-999998", PkName: dm.KName, Type: "dm", DMUUID: "CRYPT-child"})
				}
				r.sdsCache.StoreDevices(devices, bytes.Buffer{})
				c := internal.NewBlockDeviceCandidateByDevice(&devices[len(devices)-1], "node", "machine")
				c.Name = "dev-old"
				group := &v1alpha1.LVMVolumeGroup{}
				selected := map[string]v1alpha1.BlockDevice{c.Name: c.AsAPIBlockDevice()}
				create := r.validateLVGForCreateFunc(t.Context(), group, selected)
				extend, _ := r.validateLVGForUpdateFunc(t.Context(), group, selected)
				allowed := uuid != "" && (uuid != "mpath-3600" || kind == "dm-child")
				assert.Equal(t, allowed, create.message == "", create.message)
				assert.Equal(t, allowed, extend.message == "", extend.message)
				if uuid == "" {
					assert.Contains(t, create.message, "DM_UUID")
					assert.Contains(t, extend.message, "DM_UUID")
					group.Name = "pending"
					require.NoError(t, r.cl.Create(t.Context(), group))
					retry, err := r.reconcileLVGCreateFunc(t.Context(), group, selected)
					require.NoError(t, err)
					require.Equal(t, r.requeueInterval(), retry)
					after, err := r.reconcileLVGUpdateFunc(t.Context(), group, selected)
					require.NoError(t, err)
					require.Equal(t, r.requeueInterval(), after)
					require.Len(t, group.Status.Conditions, 1)
					assert.Equal(t, internal.TypeVGConfigurationApplied, group.Status.Conditions[0].Type)
					assert.Equal(t, metav1.ConditionFalse, group.Status.Conditions[0].Status)
					assert.Contains(t, group.Status.Conditions[0].Message, "DM_UUID")
					dir := filepath.Join(r.cfg.SysBlockPath, "dm-999999", "dm")
					require.NoError(t, os.MkdirAll(dir, 0700))
					require.NoError(t, os.WriteFile(filepath.Join(dir, "uuid"), []byte("\n"), 0600))
					create = r.validateLVGForCreateFunc(t.Context(), group, selected)
					extend, _ = r.validateLVGForUpdateFunc(t.Context(), group, selected)
					assert.Empty(t, create.message)
					assert.Empty(t, extend.message)
					require.NoError(t, os.WriteFile(filepath.Join(dir, "uuid"), []byte("mpath-3600\n"), 0600))
					create = r.validateLVGForCreateFunc(t.Context(), group, selected)
					assert.Equal(t, kind == "dm-child", create.message == "", create.message)
					require.NoError(t, os.WriteFile(filepath.Join(dir, "uuid"), []byte("CRYPT-LUKS2-a\n"), 0600))
					create = r.validateLVGForCreateFunc(t.Context(), group, selected)
					assert.Empty(t, create.message)
				}
			})
		}
	}
}
