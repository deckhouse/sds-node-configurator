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
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// A pass completes when the figures publisher writes what it has of every
// group, and a pool the pass does not measure is no failure of the
// publication: its row keeps what was published of it and says why. Group a
// holds an inactive pool and pools LVM reports suspended (s) and needing a
// check (C, c); group b holds no pool at all. The pass reads them as the agent
// does, from the snapshot of the last scan, and completes; every pool of a has
// its row, the inactive one ready and the others not.
func TestPassCompletesOverPoolsItDoesNotMeasure(t *testing.T) {
	var report internal.LVReport
	const scan = `{"report":[{"lv":[
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"inactive","lv_attr":"twi---tz--","lv_size":"1073741824","chunk_size":"65536","metadata_lv":"[inactive_tmeta]"},
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"[inactive_tmeta]","lv_attr":"ewi-------","lv_size":"4194304"},
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"suspended","lv_attr":"twi-s-tz--","lv_size":"1073741824","chunk_size":"65536","metadata_lv":"[suspended_tmeta]","data_percent":"10.00","metadata_percent":"10.00"},
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"[suspended_tmeta]","lv_attr":"ewi-ao----","lv_size":"4194304"},
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"checked","lv_attr":"twi-C-tz--","lv_size":"1073741824","chunk_size":"65536","metadata_lv":"[checked_tmeta]","data_percent":"10.00","metadata_percent":"10.00"},
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"[checked_tmeta]","lv_attr":"ewi-ao----","lv_size":"4194304"},
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"check","lv_attr":"twi-c-tz--","lv_size":"1073741824","chunk_size":"65536","metadata_lv":"[check_tmeta]","data_percent":"10.00","metadata_percent":"10.00"},
 {"vg_name":"a","vg_uuid":"a-id","lv_name":"[check_tmeta]","lv_attr":"ewi-ao----","lv_size":"4194304"}
 ]}]}`
	require.NoError(t, json.Unmarshal([]byte(scan), &report))
	c := cache.New()
	c.StoreLVsReadAt(report.Report[0].LV, bytes.Buffer{}, time.Unix(9000, 0))
	c.StoreVGs([]internal.VGData{
		{VGName: "a", VGUUID: "a-id", VGSize: resource.MustParse("10Gi"), VGFree: resource.MustParse("5Gi")},
		{VGName: "b", VGUUID: "b-id", VGSize: resource.MustParse("10Gi"), VGFree: resource.MustParse("10Gi")},
	}, bytes.Buffer{})
	c.StoreManagedVGs(slices.Values([]string{"a", "b"}))
	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{})
	for _, vg := range []string{"a", "b"} {
		require.NoError(t, cl.Create(context.Background(), &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{Name: "group-" + vg},
			Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: vg, Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"}},
			Status:     v1alpha1.LVMVolumeGroupStatus{VGUuid: vg + "-id"},
		}))
	}
	store := &thinpoolusage.Store{}
	publisher := &FiguresPublisher{Client: cl, Source: NewPoolStatusSource(c, store), Node: "node", Log: logger.NewNop(), DiscoveryWakeups: make(chan struct{}, 1)}
	s := &thinpoolusage.Sampler{
		Provider: &thinpoolusage.LVSProvider{Snapshot: func() thinpoolusage.Snapshot {
			lvs, managed, started := c.MeasurementSnapshot()
			return thinpoolusage.Snapshot{LVs: lvs, Managed: managed, Started: started}
		}},
		Store: store, Clock: clocktesting.NewFakeClock(time.Unix(10000, 0)), Publishers: []thinpoolusage.Publisher{publisher},
	}

	require.NoError(t, s.Measure(context.Background()))
	completed := store.Completed()
	require.Equal(t, uint64(1), completed.ID, "the pass did not complete")
	unmeasured := 0
	for key, pool := range completed.Pools {
		if pool.Error != "" {
			unmeasured++
		}
		require.True(t, key.Pool == "inactive" || pool.Error != "", "the pool %s was measured", key.Pool)
	}
	require.Equal(t, 3, unmeasured, "pools the pass did not measure, the inactive one apart")

	var a, b v1alpha1.LVMVolumeGroup
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group-a"}, &a))
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group-b"}, &b))
	rows := map[string]v1alpha1.LVMVolumeGroupThinPoolStatus{}
	for _, row := range a.Status.ThinPools {
		rows[row.Name] = row
	}
	require.Len(t, rows, 4, "rows of group a")
	require.True(t, rows["inactive"].Ready, "an inactive pool is not ready: %s", rows["inactive"].Message)
	for _, name := range []string{"suspended", "checked", "check"} {
		require.False(t, rows[name].Ready, "the pool %s, not measured, is ready", name)
		require.Contains(t, rows[name].Message, "Pool measurement unavailable", name)
	}
	require.Empty(t, b.Status.ThinPools, "rows of group b")
	t.Logf("pass %d completed over %d pools not measured and a group without pools", completed.ID, unmeasured)
}
