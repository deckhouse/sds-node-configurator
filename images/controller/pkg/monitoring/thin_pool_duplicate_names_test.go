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

package monitoring

import (
	"context"
	"sort"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

func duplicateSeries(t *testing.T, c prometheus.Collector) []string {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	require.NoError(t, registry.Register(c))
	families, err := registry.Gather()
	require.NoError(t, err)
	var out []string
	for _, family := range families {
		require.Equal(t, "sds_node_configurator_thin_pool_duplicate_names", family.GetName())
		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			require.Equal(t, float64(1), m.GetGauge().GetValue())
			out = append(out, labels["kind"]+"/"+labels["name"])
		}
	}
	sort.Strings(out)
	return out
}

func pools(names ...string) []v1alpha1.LVMVolumeGroupThinPoolSpec {
	out := make([]v1alpha1.LVMVolumeGroupThinPoolSpec, 0, len(names))
	for _, name := range names {
		out = append(out, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: name, Size: "1Gi"})
	}
	return out
}

// A series appears for every LVMVolumeGroup and LVMVolumeGroupSet template that
// repeats a thin pool name, and disappears when the repeat is removed or the
// object is deleted.
func TestThinPoolDuplicateNames(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	ctx := context.Background()
	repeated := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "repeated"}, Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: pools("a", "b", "a")}}
	distinct := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "distinct"}, Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: pools("a", "b")}}
	set := &v1alpha1.LVMVolumeGroupSet{ObjectMeta: metav1.ObjectMeta{Name: "set"}, Spec: v1alpha1.LVMVolumeGroupSetSpec{LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{ThinPools: pools("x", "x")}}}
	cleanSet := &v1alpha1.LVMVolumeGroupSet{ObjectMeta: metav1.ObjectMeta{Name: "clean-set"}, Spec: v1alpha1.LVMVolumeGroupSetSpec{LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{ThinPools: pools("x")}}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(repeated, distinct, set, cleanSet).Build()
	c := NewThinPoolDuplicateNames(cl)
	require.Equal(t, []string{"LVMVolumeGroup/repeated", "LVMVolumeGroupSet/set"}, duplicateSeries(t, c))

	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(repeated), repeated))
	repeated.Spec.ThinPools = pools("a", "b")
	require.NoError(t, cl.Update(ctx, repeated))
	require.Equal(t, []string{"LVMVolumeGroupSet/set"}, duplicateSeries(t, c), "the series goes once the repeat is removed")

	require.NoError(t, cl.Delete(ctx, set))
	require.Empty(t, duplicateSeries(t, c), "the series goes with the object")
}
