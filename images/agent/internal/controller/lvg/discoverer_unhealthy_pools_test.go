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
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func unhealthyPoolsGroup(d *Discoverer) *v1alpha1.LVMVolumeGroup {
	group := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "one",
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: d.cfg.NodeName},
			ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{
				{Name: "first"}, {Name: "second"},
			},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{VGUuid: "1"},
	}
	for _, name := range []string{"first", "second", "removed"} {
		used := resource.MustParse("3Mi")
		group.Status.ThinPools = append(group.Status.ThinPools, v1alpha1.LVMVolumeGroupThinPoolStatus{
			Name: name, Ready: true, ActualSize: resource.MustParse("1Gi"), UsedSize: resource.MustParse("64Mi"),
			MetadataVerdict: v1alpha1.ThinPoolMetadataVerdictNormal, MetadataUsedSize: &used,
		})
	}
	conditions.Set(&group.Status.Conditions, metav1.Condition{Type: internal.TypeVGReady, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied})
	conditions.Set(&group.Status.Conditions, metav1.Condition{Type: "AgentReady", Status: metav1.ConditionTrue, Reason: "Ready"})
	return group
}

func TestReconcileUnhealthyLVMVolumeGroups_PublishesUnreadablePools(t *testing.T) {
	for _, missingVG := range []bool{true, false} {
		name := "missing_pool"
		if missingVG {
			name = "missing_vg"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			d := setupDiscoverer(nil)
			cl := &countingClient{Client: d.cl}
			setDiscovererClient(d, cl)
			group := unhealthyPoolsGroup(d)
			require.NoError(t, cl.Create(ctx, group))
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(group), group))
			before := group.DeepCopy()
			var candidates []internal.LVMVolumeGroupCandidate
			if !missingVG {
				candidates = []internal.LVMVolumeGroupCandidate{{ActualVGNameOnTheNode: "one",
					StatusThinPools: []internal.ThinPoolInput{{LV: internal.LVData{LVName: "first", LVSize: resource.MustParse("1Gi")}}}}}
			}
			lvgs := map[string]v1alpha1.LVMVolumeGroup{"one": *group.DeepCopy()}
			kept, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, slices.Clone(candidates), lvgs)
			require.NoError(t, err)
			assert.Empty(t, kept)
			assert.Empty(t, lvgs)
			require.Equal(t, 1, cl.writes, "pool failures and VGReady must be published together")

			var saved v1alpha1.LVMVolumeGroup
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(group), &saved))
			condition := meta.FindStatusCondition(saved.Status.Conditions, internal.TypeVGReady)
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionFalse, condition.Status)
			assert.Equal(t, internal.ReasonScanFailed, condition.Reason)
			assert.Equal(t, meta.FindStatusCondition(before.Status.Conditions, "AgentReady"), meta.FindStatusCondition(saved.Status.Conditions, "AgentReady"))
			require.Len(t, saved.Status.ThinPools, len(before.Status.ThinPools))
			for i, pool := range saved.Status.ThinPools {
				want := before.Status.ThinPools[i]
				if missingVG || pool.Name == "second" {
					assert.False(t, pool.Ready, "pool %s cannot be measured", pool.Name)
					message := "Unable to find ThinPool second"
					if missingVG {
						message = "Unable to find VG one (it should be created with special tag storage.deckhouse.io/enabled=true)"
					}
					assert.Equal(t, message, pool.Message)
					assert.Equal(t, message, condition.Message)
					assert.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, pool.MetadataVerdict)
					want.Ready, want.Message, want.MetadataVerdict = false, pool.Message, v1alpha1.ThinPoolMetadataVerdictUnknown
				}
				assert.Equal(t, want, pool, "figures stay published; present pools and pools dropped from spec stay untouched")
			}

			_, err = d.ReconcileUnhealthyLVMVolumeGroups(ctx, candidates, map[string]v1alpha1.LVMVolumeGroup{"one": saved})
			require.NoError(t, err)
			assert.Equal(t, 1, cl.writes, "an unchanged failure must not write again")
		})
	}
}

func TestReconcileUnhealthyLVMVolumeGroups_RetriesPoolFailuresAgainstCurrentStatus(t *testing.T) {
	ctx := context.Background()
	d := setupDiscoverer(nil)
	base := d.cl
	group := unhealthyPoolsGroup(d)
	require.NoError(t, base.Create(ctx, group))
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), group))
	cl := &countingClient{Client: base, conflict: true}
	cl.beforeConflict = func() {
		var fresh v1alpha1.LVMVolumeGroup
		require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), &fresh))
		fresh.Status.ThinPools[0], fresh.Status.ThinPools[1] = fresh.Status.ThinPools[1], fresh.Status.ThinPools[0]
		used := resource.MustParse("7Mi")
		fresh.Status.ThinPools[0].MetadataUsedSize = &used
		conditions.Set(&fresh.Status.Conditions, metav1.Condition{Type: "Concurrent", Status: metav1.ConditionTrue, Reason: "Updated"})
		require.NoError(t, base.Status().Update(ctx, &fresh))
	}
	setDiscovererClient(d, cl)
	candidates := []internal.LVMVolumeGroupCandidate{{ActualVGNameOnTheNode: "one",
		StatusThinPools: []internal.ThinPoolInput{{LV: internal.LVData{LVName: "first", LVSize: resource.MustParse("1Gi")}}}}}
	_, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, candidates, map[string]v1alpha1.LVMVolumeGroup{"one": *group})
	require.NoError(t, err)
	require.Equal(t, 2, cl.writes, "the conflict must retry")
	var saved v1alpha1.LVMVolumeGroup
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), &saved))
	require.Len(t, saved.Status.ThinPools, 3)
	assert.Equal(t, "second", saved.Status.ThinPools[0].Name)
	assert.False(t, saved.Status.ThinPools[0].Ready)
	assert.Equal(t, "Unable to find ThinPool second", saved.Status.ThinPools[0].Message)
	assert.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, saved.Status.ThinPools[0].MetadataVerdict)
	require.NotNil(t, saved.Status.ThinPools[0].MetadataUsedSize)
	assert.Equal(t, int64(7<<20), saved.Status.ThinPools[0].MetadataUsedSize.Value(), "the retry keeps the newer occupancy")
	assert.Equal(t, group.Status.ThinPools[0], saved.Status.ThinPools[1], "the present pool must not be changed by position")
	assert.NotNil(t, meta.FindStatusCondition(saved.Status.Conditions, "Concurrent"))
}

func TestReconcileUnhealthyLVMVolumeGroups_RejectsReplacedGroup(t *testing.T) {
	ctx := context.Background()
	d := setupDiscoverer(nil)
	group := unhealthyPoolsGroup(d)
	require.NoError(t, d.cl.Create(ctx, group))
	require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	stale := group.DeepCopy()
	stale.UID = "old"
	_, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, nil, map[string]v1alpha1.LVMVolumeGroup{"one": *stale})
	require.NoError(t, err)
	var saved v1alpha1.LVMVolumeGroup
	require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &saved))
	assert.Equal(t, group.Status, saved.Status, "the failure must not reach another object")
}

func TestReconcileUnhealthyLVMVolumeGroups_PoolsRecoverOnPublication(t *testing.T) {
	ctx := context.Background()
	d := setupDiscoverer(nil)
	lvs, vg, pass := publicationFixture(t)
	group := unhealthyPoolsGroup(d)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool"}}
	group.Status.ThinPools = group.Status.ThinPools[:1]
	group.Status.ThinPools[0].Name = "pool"
	require.NoError(t, d.cl.Create(ctx, group))
	_, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, nil, map[string]v1alpha1.LVMVolumeGroup{"one": *group})
	require.NoError(t, err)
	var failed v1alpha1.LVMVolumeGroup
	require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &failed))
	require.False(t, failed.Status.ThinPools[0].Ready)

	d.sdsCache.StoreLVs(lvs, bytes.Buffer{})
	d.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	publisher := &FiguresPublisher{Client: d.cl, Source: NewPoolStatusSource(d.sdsCache, &thinpoolusage.Store{}), Node: d.cfg.NodeName, Log: d.log}
	require.NoError(t, publisher.Publish(ctx, pass))
	var recovered v1alpha1.LVMVolumeGroup
	require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &recovered))
	require.Len(t, recovered.Status.ThinPools, 1)
	assert.True(t, recovered.Status.ThinPools[0].Ready)
	assert.Empty(t, recovered.Status.ThinPools[0].Message)
	assert.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, recovered.Status.ThinPools[0].MetadataVerdict)
	assert.NotEqual(t, failed.Status.ThinPools[0].MetadataUsedSize.Value(), recovered.Status.ThinPools[0].MetadataUsedSize.Value())
}

func TestDiscoveryThenPublisher_MissingResources(t *testing.T) {
	for _, missingVG := range []bool{true, false} {
		name := "missing_pool"
		if missingVG {
			name = "missing_vg"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			d := setupDiscoverer(nil)
			lvs, vg, pass := publicationFixture(t)
			group := unhealthyPoolsGroup(d)
			group.Spec.ThinPools[0].Name = "pool"
			group.Status.ThinPools = group.Status.ThinPools[:2]
			group.Status.ThinPools[0].Name = "pool"
			require.NoError(t, d.cl.Create(ctx, group))
			var candidates []internal.LVMVolumeGroupCandidate
			if !missingVG {
				d.sdsCache.StoreLVs(lvs, bytes.Buffer{})
				d.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				candidates = []internal.LVMVolumeGroupCandidate{{ActualVGNameOnTheNode: vg.VGName,
					StatusThinPools: []internal.ThinPoolInput{{LV: lvs[0]}}}}
			}
			_, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, candidates, map[string]v1alpha1.LVMVolumeGroup{"one": *group})
			require.NoError(t, err)
			var discovered v1alpha1.LVMVolumeGroup
			require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &discovered))
			require.Len(t, discovered.Status.ThinPools, 2)
			for i, pool := range discovered.Status.ThinPools {
				if missingVG || pool.Name == "second" {
					require.False(t, pool.Ready)
					message := "Unable to find ThinPool second"
					if missingVG {
						message = "Unable to find VG one (it should be created with special tag storage.deckhouse.io/enabled=true)"
					}
					require.Equal(t, message, pool.Message)
					require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, pool.MetadataVerdict)
					require.Equal(t, group.Status.ThinPools[i].MetadataUsedSize, pool.MetadataUsedSize)
				}
			}
			publisher := &FiguresPublisher{Client: d.cl, Source: NewPoolStatusSource(d.sdsCache, &thinpoolusage.Store{}), Node: d.cfg.NodeName, Log: d.log}
			// Even a successful earlier measurement must not replace the failure
			// rows of a Volume Group that the latest discovery no longer sees.
			require.NoError(t, publisher.Publish(ctx, pass))
			var published v1alpha1.LVMVolumeGroup
			require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &published))
			if missingVG {
				assert.Equal(t, discovered.Status.ThinPools, published.Status.ThinPools)
			} else {
				require.Len(t, published.Status.ThinPools, 2, "publication keeps the missing requested pool as evidence that it existed")
				assert.Equal(t, "pool", published.Status.ThinPools[0].Name)
				assert.True(t, published.Status.ThinPools[0].Ready)
				assert.Equal(t, "second", published.Status.ThinPools[1].Name)
				assert.False(t, published.Status.ThinPools[1].Ready)
				assert.Equal(t, discovered.Status.ThinPools[1], published.Status.ThinPools[1])
			}
			condition := meta.FindStatusCondition(published.Status.Conditions, internal.TypeVGReady)
			require.NotNil(t, condition)
			assert.Equal(t, metav1.ConditionFalse, condition.Status)
			assert.Equal(t, internal.ReasonScanFailed, condition.Reason)
		})
	}
}

func TestReconcileUnhealthyLVMVolumeGroups_RetrySkipsPoolRemovedFromSpec(t *testing.T) {
	ctx := context.Background()
	d := setupDiscoverer(nil)
	base := d.cl
	group := unhealthyPoolsGroup(d)
	require.NoError(t, base.Create(ctx, group))
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), group))
	cl := &countingClient{Client: base, conflict: true}
	cl.beforeConflict = func() {
		var fresh v1alpha1.LVMVolumeGroup
		require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), &fresh))
		fresh.Spec.ThinPools = fresh.Spec.ThinPools[:1]
		fresh.Generation++
		require.NoError(t, base.Update(ctx, &fresh))
	}
	setDiscovererClient(d, cl)
	candidates := []internal.LVMVolumeGroupCandidate{{ActualVGNameOnTheNode: "one",
		StatusThinPools: []internal.ThinPoolInput{{LV: internal.LVData{LVName: "first", LVSize: resource.MustParse("1Gi")}}}}}
	_, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, candidates, map[string]v1alpha1.LVMVolumeGroup{"one": *group})
	require.NoError(t, err)
	require.Equal(t, 2, cl.writes, "the spec changes between the first write and its retry")
	var saved v1alpha1.LVMVolumeGroup
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), &saved))
	require.Len(t, saved.Spec.ThinPools, 1)
	assert.Equal(t, "first", saved.Spec.ThinPools[0].Name)
	assert.Equal(t, group.Status.ThinPools, saved.Status.ThinPools, "absence becomes expected when the pool leaves spec; its row must stay untouched")
}

func TestReconcileUnhealthyLVMVolumeGroups_JoinsPoolMessages(t *testing.T) {
	for _, smaller := range []bool{false, true} {
		name := "two_missing_pools"
		if smaller {
			name = "smaller_and_missing_pools"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			d := setupDiscoverer(nil)
			group := unhealthyPoolsGroup(d)
			require.NoError(t, d.cl.Create(ctx, group))
			candidate := internal.LVMVolumeGroupCandidate{ActualVGNameOnTheNode: "one", VGSize: resource.MustParse("2Gi")}
			firstMessage := "Unable to find ThinPool first"
			conditionMessage := "Unable to find ThinPool first; Unable to find ThinPool second"
			if smaller {
				candidate.StatusThinPools = []internal.ThinPoolInput{{LV: internal.LVData{LVName: "first", LVSize: resource.MustParse("512Mi")}}}
				firstMessage = ""
				conditionMessage = "ThinPool first on the node has size 512Mi which is less than status one 1Gi; Unable to find ThinPool second"
			}
			_, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, []internal.LVMVolumeGroupCandidate{candidate}, map[string]v1alpha1.LVMVolumeGroup{"one": *group})
			require.NoError(t, err)
			var saved v1alpha1.LVMVolumeGroup
			require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &saved))
			condition := meta.FindStatusCondition(saved.Status.Conditions, internal.TypeVGReady)
			require.NotNil(t, condition)
			assert.Equal(t, conditionMessage, condition.Message)
			assert.Equal(t, firstMessage, saved.Status.ThinPools[0].Message)
			assert.Equal(t, "Unable to find ThinPool second", saved.Status.ThinPools[1].Message)
		})
	}
}

// statusVersions records every version of the status of an LVMVolumeGroup
// that a status write saved, in order.
type statusVersions struct {
	client.Client
	versions *[]v1alpha1.LVMVolumeGroupStatus
}

func (c statusVersions) Status() client.SubResourceWriter {
	return statusVersionWriter{SubResourceWriter: c.Client.Status(), versions: c.versions}
}

type statusVersionWriter struct {
	client.SubResourceWriter
	versions *[]v1alpha1.LVMVolumeGroupStatus
}

func (w statusVersionWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	err := w.SubResourceWriter.Update(ctx, obj, opts...)
	if group, ok := obj.(*v1alpha1.LVMVolumeGroup); ok && err == nil {
		*w.versions = append(*w.versions, *group.Status.DeepCopy())
	}
	return err
}

// recreatedGroup is the group "group" of two pools, pool and second, whose
// rows carry CriticalNotExtendable and a failed extension of the Volume Group
// of UUID 1, now recreated under the same name with UUID 2, as the cache has
// it, with pools of the same names in it. The pass lists both pools unreadable:
// a measured one would get a fresh verdict, which would hide what the rows
// carry. Status writes go through recorded, which keeps every version saved.
func recreatedGroup(t *testing.T) (*FiguresPublisher, *Discoverer, thinpoolusage.Pass, *[]v1alpha1.LVMVolumeGroupStatus) {
	t.Helper()
	ctx := context.Background()
	p, cl, pass, lvs := newPublication(t)
	second := lvs[0]
	second.LVName = "second"
	second.MetadataLv = "[second_tmeta]"
	lvs = append(lvs, second, internal.LVData{VGName: "one", LVName: "[second_tmeta]", LVSize: resource.MustParse("128Mi")})
	for i := range lvs {
		if lvs[i].VGUuid != "" {
			lvs[i].VGUuid = "2"
		}
	}
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	p.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "2", VGFree: resource.MustParse("10Gi")}}, bytes.Buffer{})
	group := mustGroup(t, cl)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti"}, {Name: "second", Size: "1Ti"}}
	require.NoError(t, cl.Update(ctx, &group))
	failed := metav1.Now()
	used := resource.MustParse("120Mi")
	group.Status.VGUuid = "1"
	group.Status.ThinPools = nil
	for _, name := range []string{"pool", "second"} {
		group.Status.ThinPools = append(group.Status.ThinPools, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: name, ActualSize: resource.MustParse("1Ti"),
			AllocationLimit: "150%", MetadataSize: resource.NewQuantity(128<<20, resource.BinarySI), MetadataUsedSize: &used,
			MetadataVerdict: v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, MetadataExtensionFailedAt: failed.DeepCopy()})
	}
	require.NoError(t, cl.Status().Update(ctx, &group))
	versions := &[]v1alpha1.LVMVolumeGroupStatus{}
	recorded := statusVersions{Client: cl, versions: versions}
	p.Client = recorded
	d := NewDiscoverer(recorded, UncachedReader{Reader: recorded}, logger.NewNop(), monitoring.GetMetrics(""), p.Source.Cache, utils.NewCommands(), nil, DiscovererConfig{NodeName: "node"}, p.Source)
	unreadable := withPool(pass, thinpoolusage.PoolKey{VG: "one", Pool: "pool"}, func(pool *thinpoolusage.Pool) { pool.Error = "the device does not respond" })
	unreadable = withPool(unreadable, thinpoolusage.PoolKey{VG: "one", Pool: "second"}, func(pool *thinpoolusage.Pool) {
		pool.LV = second
		pool.Error = "the device does not respond"
	})
	return p, d, unreadable, versions
}

// requireNothingOfTheOldGroup checks that status has the rows of both pools,
// each Unknown and without a failure: nothing of the Volume Group gone, and
// no verdict of the new one, whose pools are not measured.
func requireNothingOfTheOldGroup(t *testing.T, status v1alpha1.LVMVolumeGroupStatus, msg string) {
	t.Helper()
	var names []string
	for _, row := range status.ThinPools {
		names = append(names, row.Name)
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, row.MetadataVerdict, "%s: %s", msg, row.Name)
		require.Nil(t, row.MetadataExtensionFailedAt, "%s: %s", msg, row.Name)
	}
	require.Equal(t, []string{"pool", "second"}, names, msg)
}

// carried names the rows of status that carry a verdict or a failure of the
// Volume Group gone.
func carried(status v1alpha1.LVMVolumeGroupStatus) []string {
	var rows []string
	for _, row := range status.ThinPools {
		if row.MetadataVerdict == v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable {
			rows = append(rows, row.Name+": critical")
		}
		if row.MetadataExtensionFailedAt != nil {
			rows = append(rows, row.Name+": failed")
		}
	}
	return rows
}

// The write of the discoverer that puts the UUID of a Volume Group recreated
// under the same name into the status drops the verdicts and the failures of
// every row in the same write: the first version of the status with the new
// UUID carries neither, for any pool.
func TestRecreatedGroupFirstStatusCarriesNothingOfTheOld(t *testing.T) {
	p, d, _, versions := recreatedGroup(t)
	group := mustGroup(t, p.Client)
	require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(context.Background(), &group, candidateOf(t, p, "2")))
	first := slices.IndexFunc(*versions, func(s v1alpha1.LVMVolumeGroupStatus) bool { return s.VGUuid == "2" })
	require.GreaterOrEqual(t, first, 0, "the discoverer wrote the new UUID")
	require.Empty(t, carried((*versions)[first]), "the first version with the new UUID")
	require.Len(t, (*versions)[first].ThinPools, 2)
	for _, row := range (*versions)[first].ThinPools {
		require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, row.MetadataVerdict)
	}
}

// Discoverer first, then the figures publisher: the pools of the new group,
// not measured, are Unknown and carry no failure after the publisher.
func TestRecreatedGroupDiscovererThenPublisher(t *testing.T) {
	p, d, unreadable, _ := recreatedGroup(t)
	ctx := context.Background()
	group := mustGroup(t, p.Client)
	require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, &group, candidateOf(t, p, "2")))
	require.NoError(t, p.Publish(ctx, unreadable))
	status := mustGroup(t, p.Client).Status
	require.Equal(t, "2", status.VGUuid)
	requireNothingOfTheOldGroup(t, status, "after the publisher")
}

// The figures publisher first, then the discoverer: the status read right
// after the write of the publisher, which the discoverer has not overwritten
// yet, and after the write of the discoverer carries nothing of the old group:
// the publisher keeps a verdict only within the Volume Group the status names.
func TestRecreatedGroupPublisherThenDiscoverer(t *testing.T) {
	p, d, unreadable, versions := recreatedGroup(t)
	ctx := context.Background()
	require.NoError(t, p.Publish(ctx, unreadable))
	afterPublisher := mustGroup(t, p.Client)
	require.Equal(t, "1", afterPublisher.Status.VGUuid, "the publisher writes before the discoverer for the test to tell anything")
	require.NotEmpty(t, *versions, "the publisher wrote the rows")
	requireNothingOfTheOldGroup(t, afterPublisher.Status, "after the publisher")
	require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, &afterPublisher, candidateOf(t, p, "2")))
	status := mustGroup(t, p.Client).Status
	require.Equal(t, "2", status.VGUuid)
	requireNothingOfTheOldGroup(t, status, "after the discoverer")
	for i, version := range *versions {
		requireNothingOfTheOldGroup(t, version, fmt.Sprintf("version %d saved", i))
	}
}

// A pool or a Volume Group gone from the node keeps the CriticalNotExtendable
// published for it, in the write of the discoverer and in the rows the figures
// publisher keeps for a requested pool it does not find: nothing measures it
// to tell otherwise. Any other verdict turns Unknown.
func TestMissingPoolKeepsCritical(t *testing.T) {
	for _, missingVG := range []bool{true, false} {
		t.Run(map[bool]string{true: "missing_vg", false: "missing_pool"}[missingVG], func(t *testing.T) {
			ctx := context.Background()
			d := setupDiscoverer(nil)
			lvs, vg, pass := publicationFixture(t)
			group := unhealthyPoolsGroup(d)
			group.Spec.ThinPools[0].Name = "pool"
			group.Status.ThinPools = group.Status.ThinPools[:2]
			group.Status.ThinPools[0].Name = "pool"
			group.Status.ThinPools[1].MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable
			require.NoError(t, d.cl.Create(ctx, group))
			var candidates []internal.LVMVolumeGroupCandidate
			if !missingVG {
				d.sdsCache.StoreLVs(lvs, bytes.Buffer{})
				d.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				candidates = []internal.LVMVolumeGroupCandidate{{ActualVGNameOnTheNode: vg.VGName, StatusThinPools: []internal.ThinPoolInput{{LV: lvs[0]}}}}
			}
			_, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, candidates, map[string]v1alpha1.LVMVolumeGroup{"one": *group})
			require.NoError(t, err)
			var discovered v1alpha1.LVMVolumeGroup
			require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &discovered))
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, discovered.Status.ThinPools[1].MetadataVerdict, "the discoverer keeps the verdict of a missing pool")
			if missingVG {
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, discovered.Status.ThinPools[0].MetadataVerdict, "any other verdict turns Unknown")
				return
			}
			discovered.Status.ThinPools[1].Ready = true
			discovered.Status.ThinPools[1].Message = ""
			require.NoError(t, d.cl.Status().Update(ctx, &discovered))
			publisher := &FiguresPublisher{Client: d.cl, Source: NewPoolStatusSource(d.sdsCache, &thinpoolusage.Store{}), Node: d.cfg.NodeName, Log: d.log}
			require.NoError(t, publisher.Publish(ctx, pass))
			var published v1alpha1.LVMVolumeGroup
			require.NoError(t, d.cl.Get(ctx, client.ObjectKeyFromObject(group), &published))
			require.Equal(t, "second", published.Status.ThinPools[1].Name)
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, published.Status.ThinPools[1].MetadataVerdict, "the publisher keeps the verdict of a missing requested pool")
		})
	}
}
