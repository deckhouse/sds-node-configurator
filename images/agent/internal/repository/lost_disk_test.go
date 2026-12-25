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

package repository

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
)

func TestLostDiskSign(t *testing.T) {
	ctx := context.Background()
	empty := test_utils.NewFakeClient()
	was := v1alpha1.BlockDeviceStatus{NodeName: "node", ActualVGNameOnTheNode: "vg", VGUuid: "uuid", Wwn: "w", Serial: "s"}
	with := func(statuses ...v1alpha1.BlockDeviceStatus) client.Reader {
		cl := test_utils.NewFakeClient()
		for i, status := range statuses {
			require.NoError(t, cl.Create(ctx, &v1alpha1.BlockDevice{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("dev-%d", i+1)}, Status: status}))
		}
		return cl
	}
	broken := interceptor.NewClient(empty, interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		return errors.New("away")
	}})

	for name, tc := range map[string]struct {
		maps        int
		cached, api client.Reader
		want        string
	}{
		"nothing":                       {cached: empty, api: empty},
		"a dead multipath map":          {maps: 1, cached: empty, api: empty, want: "multipath maps"},
		"a device with the name":        {cached: with(v1alpha1.BlockDeviceStatus{NodeName: "node", ActualVGNameOnTheNode: "vg"}), api: empty, want: "dev-1"},
		"a device with the UUID":        {cached: empty, api: with(v1alpha1.BlockDeviceStatus{NodeName: "node", ActualVGNameOnTheNode: "renamed", VGUuid: "uuid"}), want: "dev-1"},
		"a device of another node":      {cached: empty, api: with(v1alpha1.BlockDeviceStatus{NodeName: "other", ActualVGNameOnTheNode: "vg", VGUuid: "uuid"})},
		"a device of another VG":        {cached: empty, api: with(v1alpha1.BlockDeviceStatus{NodeName: "node", ActualVGNameOnTheNode: "other"})},
		"another VG of the same name":   {cached: empty, api: with(v1alpha1.BlockDeviceStatus{NodeName: "node", ActualVGNameOnTheNode: "vg", VGUuid: "other"})},
		"a device of another LVG":       {cached: empty, api: with(v1alpha1.BlockDeviceStatus{NodeName: "node", ActualVGNameOnTheNode: "vg", LVMVolumeGroupName: "other"})},
		"the disk is free now":          {cached: empty, api: with(was, v1alpha1.BlockDeviceStatus{NodeName: "node", Wwn: "w", Serial: "s", Consumable: true})},
		"the disk is in another VG now": {cached: empty, api: with(was, v1alpha1.BlockDeviceStatus{NodeName: "node", Wwn: "w", Serial: "s", VGUuid: "other"})},
		"another disk is free":          {cached: empty, api: with(was, v1alpha1.BlockDeviceStatus{NodeName: "node", Wwn: "w", Serial: "s2", Consumable: true}), want: "dev-1"},
		"a clone with the PartUUID": {cached: empty, api: with(
			v1alpha1.BlockDeviceStatus{NodeName: "node", VGUuid: "uuid", PartUUID: "p", Wwn: "w", Serial: "s"},
			v1alpha1.BlockDeviceStatus{NodeName: "node", VGUuid: "other", PartUUID: "p", Wwn: "w2", Serial: "s2"}), want: "dev-1"},
		"a clone with the PV UUID": {cached: empty, api: with(
			v1alpha1.BlockDeviceStatus{NodeName: "node", VGUuid: "uuid", PVUuid: "p", Serial: "s"},
			v1alpha1.BlockDeviceStatus{NodeName: "node", VGUuid: "other", PVUuid: "p", Serial: "s2"}), want: "dev-1"},
		"another partition of the disk": {cached: empty, api: with(
			v1alpha1.BlockDeviceStatus{NodeName: "node", VGUuid: "uuid", PartUUID: "p", Wwn: "w", Serial: "s"},
			v1alpha1.BlockDeviceStatus{NodeName: "node", Consumable: true, PartUUID: "p2", Wwn: "w", Serial: "s"}), want: "dev-1"},
		"the partition is free now": {cached: empty, api: with(
			v1alpha1.BlockDeviceStatus{NodeName: "node", VGUuid: "uuid", PartUUID: "p", Wwn: "w"},
			v1alpha1.BlockDeviceStatus{NodeName: "node", Consumable: true, PartUUID: "p", Wwn: "w"})},
		"the free one is missing too": {cached: empty, api: with(was, v1alpha1.BlockDeviceStatus{NodeName: "node", Wwn: "w", Serial: "s", Consumable: true,
			Conditions: []metav1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Status: metav1.ConditionUnknown}}}), want: "dev-1"},
		"the API server does not answer": {cached: empty, api: broken, want: "cannot be read"},
	} {
		t.Run(name, func(t *testing.T) {
			got := LostDiskSign(ctx, logger.NewNop(), VGOnNode{Node: "node", Name: "vg", UUID: "uuid", LVMVolumeGroup: "lvg"}, tc.maps, tc.cached, tc.api)
			if tc.want == "" {
				assert.Empty(t, got)
				return
			}
			assert.Contains(t, got, tc.want)
		})
	}
}
