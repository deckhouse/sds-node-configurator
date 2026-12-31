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
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpoolstatus"
)

// expectationSeries renders every series of the collector as
// "<name>{<labels sorted>} <value>", sorted.
func expectationSeries(t *testing.T, c prometheus.Collector) []string {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	require.NoError(t, registry.Register(c))
	families, err := registry.Gather()
	require.NoError(t, err)
	var out []string
	for _, family := range families {
		for _, m := range family.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			sort.Strings(labels)
			out = append(out, fmt.Sprintf("%s%v %g", family.GetName(), labels, m.GetGauge().GetValue()))
		}
	}
	sort.Strings(out)
	return out
}

func quantity(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

func TestLVGExpectations(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))

	atRisk := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "vg-a"},
		Spec:       v1alpha1.LVMVolumeGroupSpec{Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-a"}},
		Status: v1alpha1.LVMVolumeGroupStatus{
			Nodes: []v1alpha1.LVMVolumeGroupNode{{Name: "node-a"}},
			ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{
				{Name: "full", MetadataSize: quantity("100Mi"), MetadataUsedSize: quantity("95Mi"), MetadataVerdict: v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable},
				{Name: "unmeasured", MetadataSize: quantity("100Mi"), MetadataVerdict: v1alpha1.ThinPoolMetadataVerdictUnknown},
			},
		},
	}
	// Spec names no node: the status of the agent that reported it does.
	reported := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "vg-b"},
		Status:     v1alpha1.LVMVolumeGroupStatus{Nodes: []v1alpha1.LVMVolumeGroupNode{{Name: "node-b"}}},
	}
	// Neither spec nor status names a node: no agent is expected for it.
	nowhere := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "vg-c"}}
	// Only the spec names the node, before its agent has reported: the agent
	// is expected all the same.
	created := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "vg-d"},
		Spec:       v1alpha1.LVMVolumeGroupSpec{Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-d"}},
	}

	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(atRisk, reported, nowhere, created).Build()
	collector := NewLVGExpectations(reader)

	assert.Equal(t, []string{
		"sds_node_configurator_lvg_expected[lvm_volume_group=vg-a node=node-a] 1",
		"sds_node_configurator_lvg_expected[lvm_volume_group=vg-b node=node-b] 1",
		"sds_node_configurator_lvg_expected[lvm_volume_group=vg-d node=node-d] 1",
		"sds_node_configurator_lvg_node_missing[lvm_volume_group=vg-a node=node-a] 0",
		"sds_node_configurator_lvg_node_missing[lvm_volume_group=vg-b node=node-b] 0",
		"sds_node_configurator_lvg_node_missing[lvm_volume_group=vg-d node=node-d] 0",
		"sds_node_configurator_lvg_thin_pool_metadata_critical[lvm_volume_group=vg-a node=node-a thin_pool=full] 1",
		"sds_node_configurator_lvg_thin_pool_metadata_used_ratio[lvm_volume_group=vg-a node=node-a thin_pool=full] 0.95",
	}, expectationSeries(t, collector), "one expected series per group and node, the verdict of every pool whose status tells one, and the occupancy only where both sizes are known")

	ctx := context.Background()
	atRisk.Status.ThinPools = atRisk.Status.ThinPools[1:]
	require.NoError(t, reader.Update(ctx, atRisk))
	require.NoError(t, reader.Delete(ctx, reported))

	assert.Equal(t, []string{
		"sds_node_configurator_lvg_expected[lvm_volume_group=vg-a node=node-a] 1",
		"sds_node_configurator_lvg_expected[lvm_volume_group=vg-d node=node-d] 1",
		"sds_node_configurator_lvg_node_missing[lvm_volume_group=vg-a node=node-a] 0",
		"sds_node_configurator_lvg_node_missing[lvm_volume_group=vg-d node=node-d] 0",
	}, expectationSeries(t, collector), "the series of a deleted group and of a pool gone from the status disappear")
}

// lvgWithPool is a group on node-a with the thin pool tp of the given verdict
// and figures: 1 TiB with a 512 KiB chunk and a limit of 150%, whose 128 MiB of
// metadata keep 110 MiB, past the 80% threshold, in a Volume Group of 4 MiB
// extents with vgFree free. The status keeps the extent of the group, as the
// agent writes it for every group, so the figures of the row and the group are
// enough to judge the pool again: what the collector must not do.
func lvgWithPool(verdict, vgFree string) *v1alpha1.LVMVolumeGroup {
	return &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "vg"},
		Spec:       v1alpha1.LVMVolumeGroupSpec{Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-a"}},
		Status: v1alpha1.LVMVolumeGroupStatus{
			Nodes:      []v1alpha1.LVMVolumeGroupNode{{Name: "node-a"}},
			VGFree:     resource.MustParse(vgFree),
			ExtentSize: resource.MustParse("4Mi"),
			ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "tp", MetadataVerdict: verdict,
				ActualSize: resource.MustParse("1Ti"), AllocationLimit: "150%", ChunkSize: quantity("512Ki"),
				MetadataSize: quantity("128Mi"), MetadataUsedSize: quantity("110Mi")}},
		},
	}
}

// requireJudgedOtherwise requires the figures of the row of the pool and of
// its group, the extent among them, to judge the pool again to a verdict, and
// to another one than the row publishes, with the metadata volume and the
// spare taken as the metadata size: only then does a series that follows the
// row tell the collector from one that judges the pool again. Without the
// extent of the group no verdict is judged at all (thinpool.JudgeMetadata),
// and a collector judging the pool again would report nothing for a row that
// publishes none, as the right one does.
func requireJudgedOtherwise(t *testing.T, group *v1alpha1.LVMVolumeGroup, msg string) {
	t.Helper()
	row := group.Status.ThinPools[0]
	figures, err := thinpoolstatus.MetadataFigures(row)
	require.NoError(t, err)
	figures.MetadataVolume, figures.Spare, figures.LargestMetadata = figures.MetadataSize, figures.MetadataSize, figures.MetadataSize
	figures.VGFree, err = thinpoolstatus.Bytes(group.Status.VGFree)
	require.NoError(t, err)
	figures.Extent, err = thinpoolstatus.Bytes(group.Status.ExtentSize)
	require.NoError(t, err)
	again := thinpool.JudgeMetadata(figures)
	require.NotEqual(t, thinpool.MetadataVerdictUnknown, again, "%s: the figures of the row and the group must judge the pool again for the test to tell anything", msg)
	require.NotEqual(t, thinpoolstatus.Verdict(row), again, "%s: judged again, the pool must get another verdict than the row publishes for the test to tell anything", msg)
}

// criticalSeries renders the critical series of the collector, or nothing when
// it has none.
func criticalSeries(t *testing.T, c prometheus.Collector) []string {
	t.Helper()
	var out []string
	for _, series := range expectationSeries(t, c) {
		if strings.HasPrefix(series, "sds_node_configurator_lvg_thin_pool_metadata_critical") {
			out = append(out, series)
		}
	}
	return out
}

// A pool gets the verdict the agent published in its row, whatever its
// figures tell: 1 for CriticalNotExtendable, 0 for Normal, no series for
// Unknown or an empty field. Judged with the extent of the group, the figures
// of each row tell the opposite of what it publishes — room for the step of
// one extent under a CriticalNotExtendable, no room and a failed extension
// under Normal — or tell CriticalNotExtendable for a row that publishes none.
func TestLVGExpectationsJudgeAPoolLikeTheAgent(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	const one = "sds_node_configurator_lvg_thin_pool_metadata_critical[lvm_volume_group=vg node=node-a thin_pool=tp] 1"
	const zero = "sds_node_configurator_lvg_thin_pool_metadata_critical[lvm_volume_group=vg node=node-a thin_pool=tp] 0"
	for _, tc := range []struct {
		name, verdict, vgFree string
		failed                bool
		want                  []string
	}{
		{"critical_with_room", v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, "1Ti", false, []string{one}},
		{"normal_without_room_failed", v1alpha1.ThinPoolMetadataVerdictNormal, "0", true, []string{zero}},
		{"unknown_without_room_failed", v1alpha1.ThinPoolMetadataVerdictUnknown, "0", true, nil},
		{"empty_without_room_failed", "", "0", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := lvgWithPool(tc.verdict, tc.vgFree)
			if tc.failed {
				group.Status.ThinPools[0].MetadataExtensionFailedAt = &metav1.Time{Time: time.Now()}
			}
			requireJudgedOtherwise(t, group, tc.name)
			reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(group).Build()
			assert.Equal(t, tc.want, criticalSeries(t, NewLVGExpectations(reader)))
		})
	}
}

// The critical series of a pool follows the verdict in its row on every
// scrape, and nothing of an earlier scrape counts, so a controller started
// anew, with no scrape before, reports the same. A row that says Unknown, or
// nothing, has no series, whatever its figures and the extent of the group
// tell, the failure of an extension included.
func TestLVGExpectationsFollowThePublishedVerdictOnEveryScrape(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	ctx := context.Background()
	const one = "sds_node_configurator_lvg_thin_pool_metadata_critical[lvm_volume_group=vg node=node-a thin_pool=tp] 1"
	const zero = "sds_node_configurator_lvg_thin_pool_metadata_critical[lvm_volume_group=vg node=node-a thin_pool=tp] 0"

	group := lvgWithPool(v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, "1Gi")
	failList := false
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(group).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if failList {
					return errors.New("list refused")
				}
				return c.List(ctx, list, opts...)
			},
		}).Build()
	collector := NewLVGExpectations(reader)
	change := func(change func(*v1alpha1.LVMVolumeGroup)) {
		t.Helper()
		require.NoError(t, reader.Get(ctx, client.ObjectKeyFromObject(group), group))
		change(group)
		require.NoError(t, reader.Update(ctx, group))
	}
	// expect checks the collector that has seen every scrape before, and a
	// collector of a controller started anew, which has seen none.
	expect := func(want []string, msg string) {
		t.Helper()
		assert.Equal(t, want, criticalSeries(t, collector), msg)
		assert.Equal(t, want, criticalSeries(t, NewLVGExpectations(reader)), msg+", after a restart of the controller")
	}
	// judgedOtherwise is expect for a row the figures of the status judge
	// otherwise than it publishes.
	judgedOtherwise := func(want []string, msg string) {
		t.Helper()
		require.NoError(t, reader.Get(ctx, client.ObjectKeyFromObject(group), group))
		requireJudgedOtherwise(t, group, msg)
		expect(want, msg)
	}
	verdict := func(verdict string) func(*v1alpha1.LVMVolumeGroup) {
		return func(g *v1alpha1.LVMVolumeGroup) { g.Status.ThinPools[0].MetadataVerdict = verdict }
	}

	judgedOtherwise([]string{one}, "CriticalNotExtendable in the status, though the figures leave room")

	change(verdict(v1alpha1.ThinPoolMetadataVerdictUnknown))
	judgedOtherwise(nil, "Unknown with room for the step: no series")

	change(func(g *v1alpha1.LVMVolumeGroup) {
		g.Status.VGFree = resource.MustParse("0")
		g.Status.ThinPools[0].MetadataExtensionFailedAt = &metav1.Time{Time: time.Now()}
	})
	judgedOtherwise(nil, "Unknown past the threshold, without room and with a failed extension: still no series")

	change(verdict(v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable))
	expect([]string{one}, "the scrape before the failed one reports the critical series")
	failList = true
	assert.Empty(t, expectationSeries(t, collector), "a scrape that cannot list the groups reports nothing, not the series of the last one it listed")
	failList = false
	expect([]string{one}, "and the next one reads the status again")

	change(verdict(v1alpha1.ThinPoolMetadataVerdictNormal))
	judgedOtherwise([]string{zero}, "Normal in the status, though the figures leave no room")

	change(verdict(""))
	judgedOtherwise(nil, "no verdict in the status: no series")

	change(func(g *v1alpha1.LVMVolumeGroup) { g.Status.ThinPools = nil })
	expect(nil, "a pool gone from the status has no series")
}

func TestLVGExpectationsPublishesMissingNodeFlag(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	group := lvgWithPool(v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, "0")
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(group).Build()
	for _, missing := range []bool{false, true, false} {
		group.Annotations = map[string]string{}
		flag := "0"
		if missing {
			group.Annotations[v1alpha1.NodeMissingSinceAnnotation] = "2026-11-05T01:00:00Z"
			flag = "1"
		}
		require.NoError(t, reader.Update(context.Background(), group))
		for replica := 0; replica < 2; replica++ {
			require.Contains(t, expectationSeries(t, NewLVGExpectations(reader)), "sds_node_configurator_lvg_node_missing[lvm_volume_group=vg node=node-a] "+flag)
		}
	}
}
