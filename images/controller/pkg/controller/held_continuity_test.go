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

package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
)

func TestReviewHeldSignalSurvivesNextSlowSnapshotConfirmation(t *testing.T) {
	group := withMissingSince(releaseLVG("group", testGoneNode, true, internal.AgentFinalizer), time.Hour)
	f := newReleaseFixture(t, testGrace, nil, group)
	read := 0
	during := float64(-1)
	f.r.reader = interceptor.NewClient(f.cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, ok := list.(*v1alpha1.LVMLogicalVolumeSnapshotList); ok {
			read++
			if read == 2 {
				// A scrape while this API call is blocked sees the same gauge state.
				found, value := missingNodeMetric(t, "missing_node_resources_held", map[string]string{"resource": strings.ToLower(kindLVMVolumeGroup), "node": testGoneNode, "reason": heldReasonVolumesLeft})
				require.True(t, found, "the previous series must remain registered during the next LIST")
				during = value
			}
			return errors.New("snapshot list timed out")
		}
		return c.List(ctx, list, opts...)
	}})
	require.NoError(t, f.r.pass(context.Background(), releaseNow))
	require.Equal(t, float64(1), testutil.ToFloat64(f.r.metrics.MissingNodeResourcesHeld(kindLVMVolumeGroup, testGoneNode, heldReasonVolumesLeft)))
	require.NoError(t, f.r.pass(context.Background(), releaseNow.Add(time.Minute)))
	t.Logf("held gauge before=1 during-next-list=%v after=1", during)
	require.Equal(t, float64(1), during, "waiting for the next API result must not clear an already-established alert signal")
	// Once the node returns, the next completed pass must remove stale series.
	require.NoError(t, f.cl.Create(context.Background(), &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: testGoneNode}}))
	require.NoError(t, f.r.pass(context.Background(), releaseNow.Add(2*time.Minute)))
	found, _ := missingNodeMetric(t, "missing_node_resources_held", map[string]string{"node": testGoneNode})
	require.False(t, found, "stale held series must be deleted, not merely set to zero")
	found, _ = missingNodeMetric(t, "lvm_volume_group_node_missing_timestamp_seconds", map[string]string{"lvm_volume_group": "group", "node": testGoneNode})
	require.False(t, found, "the node-missing series must also be retired")
}

// Inspect exported series without creating a missing series through WithLabelValues.
func missingNodeMetric(t *testing.T, suffix string, labels map[string]string) (bool, float64) {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_"+suffix {
			continue
		}
		for _, metric := range family.Metric {
			matched := 0
			for _, label := range metric.Label {
				if want, ok := labels[label.GetName()]; ok && want == label.GetValue() {
					matched++
				}
			}
			if matched == len(labels) {
				return true, metric.GetGauge().GetValue()
			}
		}
	}
	return false, 0
}
