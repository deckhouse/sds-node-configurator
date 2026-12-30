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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/bd"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
)

func TestPendingGroupCannotUseClonedPartitionByLegacyName(t *testing.T) {
	t.Run("different serial", func(t *testing.T) { checkClonedPartition(t, "clone") })
	t.Run("unknown WWN and serial", func(t *testing.T) { checkClonedPartition(t, "") })
}

func checkClonedPartition(t *testing.T, serial string) {
	t.Helper()
	ctx := t.Context()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	mc.EXPECT().CreatePV(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	mc.EXPECT().CreateVGLocal(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	r := reconcilerWithMockedCommands(t, mc)
	cfg := bd.DiscovererConfig{NodeName: "test-node", MachineID: "test-id"}
	disk := internal.Device{Name: "/dev/sdb", KName: "/dev/sdb", Type: "disk", Serial: serial, Size: resource.MustParse("20Gi")}
	part := internal.Device{
		Name: "/dev/sdb1", KName: "/dev/sdb1", PkName: disk.KName, Type: internal.PartType,
		PartUUID: "part-1", Size: resource.MustParse("10Gi"),
	}
	old := internal.NewBlockDeviceCandidateByDevice(&part, cfg.NodeName, cfg.MachineID)
	old.Model, old.Serial = "QEMU HARDDISK", "serial"
	old.Name = "dev-726b14c625d986c929f6a67bdcd7870727ddfeee"
	obj := old.AsAPIBlockDevice()
	obj.UID = "original"
	require.NoError(t, r.cl.Create(ctx, &obj))

	lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}}
	lvg.Spec.Local.NodeName = cfg.NodeName
	lvg.Spec.Type = internal.Local
	lvg.Spec.ActualVGNameOnTheNode = "vg"
	lvg.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{internal.MetadataNameLabelKey: old.Name}}

	r.sdsCache.StoreDevices([]internal.Device{disk, part}, bytes.Buffer{})
	d := bd.NewDiscoverer(r.cl, r.log, r.metrics, r.sdsCache, cfg)
	_, err := d.Discover(ctx)
	require.NoError(t, err)
	selected, err := r.bdCl.GetAPIBlockDevices(ctx, ReconcilerName, lvg.Spec.BlockDeviceSelector)
	require.NoError(t, err)
	assert.False(t, selected[old.Name].Status.Consumable, "the previous name must not offer the clone")
	if valid, _ := validateSpecBlockDevices(lvg, selected); valid && r.validateLVGForCreateFunc(ctx, lvg, selected).message == "" {
		mc.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, nil)
		require.NoError(t, r.createVGComplex(ctx, lvg, selected))
	}
	require.Empty(t, selected)
	devices, err := r.bdCl.GetAPIBlockDevices(ctx, ReconcilerName, nil)
	require.NoError(t, err)
	require.Len(t, devices, 1)
	clone := devices["dev-c7cb1f805483b139852381c9196ec904620cef51"]
	require.Equal(t, part.Name, clone.Status.Path)
	require.True(t, clone.Status.Consumable)
	require.NotEqual(t, obj.UID, clone.UID)
}
