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
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/health"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// refusedGroupList refuses to list LVMVolumeGroups, the first read of both the
// figures publisher and the metadata extender.
type refusedGroupList struct{ client.Client }

var errGroupListRefused = errors.New("group list refused")

func (c refusedGroupList) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*v1alpha1.LVMVolumeGroupList); ok {
		return errGroupListRefused
	}
	return c.Client.List(ctx, list, opts...)
}

func passPublisherErrors(t *testing.T, node, publisher string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "sds_node_configurator_thin_pool_pass_publisher_errors_total" {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == node && labels["publisher"] == publisher {
				return sample.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// Of the publishers of the measurement pass only the metadata extender does not
// hold readiness.
func TestOnlyMetadataExtenderIsReadinessNeutral(t *testing.T) {
	for name, publisher := range map[string]thinpoolusage.Publisher{
		"FiguresPublisher":  &FiguresPublisher{},
		"VolumeUsageWriter": &VolumeUsageWriter{},
		"PassPublisher":     monitoring.PassPublisher{},
	} {
		if _, neutral := publisher.(thinpoolusage.ReadinessNeutral); neutral {
			t.Errorf("%s does not hold readiness", name)
		}
	}
	var extender thinpoolusage.Publisher = &MetadataExtender{}
	neutral, ok := extender.(thinpoolusage.ReadinessNeutral)
	require.True(t, ok, "MetadataExtender holds readiness")
	require.Equal(t, "metadata_extender", neutral.ReadinessNeutral())
}

// A failed metadata extender neither keeps the pass from completing nor the
// agent from being ready: its error goes to the log and to
// thin_pool_pass_publisher_errors_total, as the agent wires it. A failed figures
// publisher next to it still keeps the pass incomplete.
func TestMetadataExtenderErrorDoesNotHoldReadiness(t *testing.T) {
	p, cl, _, _ := newPublication(t)
	ctx := context.Background()
	m := monitoring.GetMetrics(t.Name())
	var out bytes.Buffer
	log, err := logger.NewLoggerToWriter(&out, logger.InfoLevel)
	require.NoError(t, err)
	extender := NewMetadataExtender(refusedGroupList{cl}, p.Source, nil, "node", logger.NewNop(), m, noMeasurement, time.Minute)
	require.ErrorIs(t, extender.Publish(ctx, thinpoolusage.Pass{}), errGroupListRefused, "the extender must fail on its own")

	discovered := time.Now()
	store := &thinpoolusage.Store{}
	sampler := &thinpoolusage.Sampler{Provider: test_utils.InactivePools(p.Source.Cache.ExistingLVs), Store: store, Clock: clock.RealClock{}, Publishers: []thinpoolusage.Publisher{p, extender}, OnNeutralError: m.ThinPoolPassNeutralErrors(log)}
	readiness := &health.Readiness{Clock: clock.RealClock{}, FirstDiscovery: func() time.Time { return discovered.Add(-time.Second) }, CompletedFigures: store.Completed, OutstandingScans: func() map[string]time.Time { return nil }, CommandDeadline: time.Minute, Log: func(string) {}}

	require.NoError(t, sampler.Measure(ctx), "a failed metadata extender failed the pass")
	require.NotZero(t, store.Completed().ID, "a pass with a failed metadata extender was not recorded as complete")
	require.NoError(t, readiness.Check(nil), "not ready while only the metadata extender fails")
	require.Equal(t, float64(1), passPublisherErrors(t, t.Name(), "metadata_extender"))
	require.Contains(t, out.String(), errGroupListRefused.Error())
	require.Contains(t, out.String(), "metadata_extender")

	completed := store.Completed().ID
	p.Client = refusedGroupList{cl}
	err = sampler.Measure(ctx)
	require.ErrorIs(t, err, errGroupListRefused, "a failed figures publisher must fail the pass")
	require.Equal(t, completed, store.Completed().ID, "a pass with a failed figures publisher was recorded as complete")
	require.Equal(t, float64(2), passPublisherErrors(t, t.Name(), "metadata_extender"))
}

func TestCapacityConditionIgnoresDisappearedGroup(t *testing.T) {
	r, commands, group, vg, lvs :=
		creationBudgetFixture(t, 8<<40, 1<<40, 0)
	_ = commands
	_ = vg
	_ = lvs
	r.metrics = monitoring.GetMetrics(t.Name())
	ctx := context.Background()
	group.UID = "old-group"
	require.NoError(t, r.cl.Create(ctx, group))
	require.NoError(t, r.cl.Delete(ctx, group))
	err := r.lvgCl.UpdateLVGConditionIfCurrent(ctx, group, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonThinPoolAddressLimit, capacityMessage("pool", resource.MustParse("1Ti")))
	t.Logf("returned NotFound=%v error=%v", apierrors.IsNotFound(err), err)
	require.NoError(t, err, "a disappeared LVG needs no capacity condition and must not be returned as a status-write failure")
}

func TestCapacityConditionPreservesOtherWriteErrors(t *testing.T) {
	for _, phase := range []string{"get", "update"} {
		for _, name := range []string{"notfound", "forbidden", "conflict", "other"} {
			t.Run(phase+"/"+name, func(t *testing.T) {
				r, commands, group, vg, lvs := creationBudgetFixture(t, 8<<40, 1<<40, 0)
				_ = commands
				_ = vg
				_ = lvs
				require.NoError(t, r.cl.Create(context.Background(), group))
				resource := schema.GroupResource{Group: "storage.deckhouse.io", Resource: "lvmvolumegroups"}
				var expected error
				switch name {
				case "notfound":
					expected = apierrors.NewNotFound(resource, group.Name)
				case "forbidden":
					expected = apierrors.NewForbidden(resource, group.Name, fmt.Errorf("denied"))
				case "conflict":
					expected = apierrors.NewConflict(resource, group.Name, fmt.Errorf("changed"))
				default:
					expected = fmt.Errorf("transport failed")
				}
				wrapped := &countingClient{Client: r.cl}
				if phase == "update" {
					wrapped.fail = expected
					r.cl = wrapped
				} else {
					r.cl = &conditionReadErrorClient{Client: r.cl, err: expected}
				}
				r.lvgCl = repository.NewLVGClient(r.cl, r.cl, r.log, r.metrics, r.cfg.NodeName, ReconcilerName, nil)
				err := r.lvgCl.UpdateLVGConditionIfCurrent(context.Background(), group, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonThinPoolAddressLimit, "capacity reached")
				if name == "notfound" {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, expected)
				}
				if phase == "update" {
					require.Positive(t, wrapped.writes)
				}
			})
		}
	}
}

type conditionReadErrorClient struct {
	client.Client
	err error
}

func (c *conditionReadErrorClient) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return c.err
}

// The Volume Group grew before the reconcile — pvresize after a LUN grew, or
// vgextend — so the reconcile sizes the percentage pools by the group as vgs
// reports it, while status.vgSize and possibly the cache still hold the
// smaller size. A pool that falls short of the target the reconcile chose
// reports that shortfall: the record carries the target and the Volume Group
// the reconcile decided on, and neither the publication nor the clean-up of
// a pass recomputes the target from status.vgSize or from the cache.
func TestDataShortageAfterGroupGrewKeepsTheTargetOfTheReconcile(t *testing.T) {
	for _, tc := range []struct {
		name string
		// status and cache are the sizes status.vgSize and the cache hold;
		// vgs reports 2560 GiB in every case.
		status, cache uint64
	}{
		{"control_nothing_stale", 2560 * queueGi, 2560 * queueGi},
		{"status_stale_cache_fresh", 2 * queueTi, 2560 * queueGi},
		{"status_and_cache_stale", 2 * queueTi, 2 * queueTi},
	} {
		t.Run(tc.name, func(t *testing.T) {
			specs := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "50%", AllocationLimit: "150%"}, {Name: "b", Size: "50%", AllocationLimit: "150%"}}
			// Each pool needs 280 GiB more to reach 1280 GiB, half of the
			// group as vgs reports it; 551 GiB are free, so a reaches its
			// target and b falls short of it.
			pools := map[string][2]uint64{"a": {1000 * queueGi, 3 * queueGi}, "b": {1000 * queueGi, 3 * queueGi}}
			f := newQueueFixture(t, specs, pools, 3*queueGi, 551*queueGi)
			f.group.Status.VGSize = *byteQuantity(tc.status)
			require.NoError(t, f.r.cl.Status().Update(context.Background(), f.group))
			cached := *f.r.sdsCache.FindVG("vg")
			cached.VGSize = *byteQuantity(tc.cache)
			f.r.sdsCache.StoreVGs([]internal.VGData{cached}, bytes.Buffer{})

			f.reconcile()
			require.Equal(t, int64(tc.status), f.group.Status.VGSize.Value(), "status.vgSize is written by the discoverer, not by the reconcile")
			require.Equal(t, int64(1280*queueGi), f.grown["a"])
			require.Less(t, f.grown["b"], int64(1280*queueGi), "b must fall short for the test to tell anything")

			want := "Thin pool b data growth reached " + byteQuantity(uint64(f.grown["b"])).String() + ", below requested " + resource.NewQuantity(int64(1280*queueGi), resource.BinarySI).String()
			require.Contains(t, f.poolMessage("b"), want)
			// The next pass of the publisher retires what is obsolete before
			// it publishes; the shortfall is not.
			lvs, _ := f.r.sdsCache.PoolSnapshot()
			f.r.poolStatusSource.clearObsoleteDataShortages(f.group, lvs)
			require.Contains(t, f.poolMessage("b"), want)
			require.NotContains(t, f.poolMessage("a"), "below requested")
		})
	}
}

// A shortfall recorded below a target the group no longer gives — the Volume
// Group shrank since, and the pool is at the smaller target — is retired by
// the reconcile that finds the pool at its target, although no view of the
// group is larger than the one the record was sized by.
func TestDataShortageRetiredByReconcileAtTheTarget(t *testing.T) {
	spec := v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "a", Size: "50%", AllocationLimit: "150%"}
	f := newQueueFixture(t, []v1alpha1.LVMVolumeGroupThinPoolSpec{spec}, map[string][2]uint64{"a": {1280 * queueGi, 3 * queueGi}}, 3*queueGi, 100*queueGi)
	larger := *f.r.sdsCache.FindVG("vg")
	larger.VGSize = *byteQuantity(3 * queueTi)
	f.r.poolStatusSource.SetDataShortage(f.group, spec, larger, *byteQuantity(1536 * queueGi), "recorded below 1536Gi")
	require.Contains(t, f.poolMessage("a"), "recorded below 1536Gi", "the record must be published before the reconcile for the test to tell anything")
	f.reconcile()
	require.Zero(t, f.grows["a"])
	require.NotContains(t, f.poolMessage("a"), "recorded below 1536Gi")
}

// setCachedDataShortage records a shortage of the pool of spec as a reconcile
// that decided on the Volume Group of the cache would: at the target that
// group gives the entry.
func setCachedDataShortage(s *PoolStatusSource, group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, message string) {
	vg := s.Cache.FindVG(group.Spec.ActualVGNameOnTheNode)
	lv := s.Cache.FindLV(group.Spec.ActualVGNameOnTheNode, spec.Name)
	if vg == nil || lv == nil {
		return
	}
	target, _, err := boundedPoolTarget(spec, vg.VGSize, lv.Data, extentSizeForThinPoolAlign(group, vg))
	if err != nil {
		return
	}
	s.SetDataShortage(group, spec, *vg, target, message)
}

func TestLegacyPercentageEntriesRetainTheirOwnShortfall(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) { exerciseLegacyEntryObservations(t, reverse, false) })
	}
}
func TestLegacyPercentageAndAbsoluteEntriesKeepPhysicalAndRequestBudgets(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) { exerciseLegacyEntryObservations(t, reverse, true) })
	}
}
func TestLegacyPercentageReadbackFailuresRecoverEveryEntry(t *testing.T) {
	exerciseLegacyEntryObservations(t, false, false, true)
}
func exerciseLegacyEntryObservations(t *testing.T, reverse, absolute bool, failures ...bool) {
	injectFailure := len(failures) > 0 && failures[0]
	ctx := context.Background()
	const ti = uint64(1 << 40)
	const gi = uint64(1 << 30)
	initial := 6 * gi
	if absolute {
		initial = 7 * gi
	}
	// The pool takes the limit of its last entry in every physical step: 150%
	// in the order below, 300% when reverse swaps the entries. Growing to
	// 2 TiB at a 128 KiB chunk, the metadata step takes 2 GiB at 150% and
	// 5 GiB at 300%, the spare included, so the group has 3 GiB less free space
	// at 150% and the data reach the same size in either order, short of their
	// target. A reserve after the metadata step taken by the limit of each
	// entry, 300% for the first, would hold back space the data then could
	// not take.
	if !reverse {
		initial -= 3 * gi
	}
	r, commands, group, vg, _ := creationBudgetFixture(t, 8*ti, initial, 0)
	r.poolStatusSource = NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
	group.UID = "legacy-group"
	group.Generation = 3
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "25%", AllocationLimit: "300%"}, {Name: "pool", Size: "25%", AllocationLimit: "150%"}}
	if absolute {
		group.Spec.ThinPools[1].Size = byteQuantity(2*ti - gi).String()
	}
	if reverse {
		group.Spec.ThinPools[0], group.Spec.ThinPools[1] = group.Spec.ThinPools[1], group.Spec.ThinPools[0]
	}
	lvs := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: *byteQuantity(2*ti - 3*gi), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "other", LVSize: *byteQuantity(8*ti - initial - (2*ti - 3*gi) - 2*gi)}}
	remaining := initial
	dataSteps, metadataSteps, reads := 0, 0, 0
	balance := func() {
		sum := remaining
		for _, lv := range lvs {
			sum += uint64(lv.LVSize.Value())
		}
		require.Equal(t, 8*ti, sum)
	}
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, _, _ string, desired uint64) (string, error) {
		balance()
		metadataSteps++
		require.GreaterOrEqual(t, remaining, 2*(desired-uint64(lvs[1].LVSize.Value())))
		remaining -= 2 * (desired - uint64(lvs[1].LVSize.Value()))
		lvs[1].LVSize = *byteQuantity(desired)
		lvs[2].LVSize = *byteQuantity(desired)
		return "metadata", nil
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		balance()
		if metadataSteps == 0 && dataSteps == 0 {
			return lvs, "lvs", bytes.Buffer{}, nil
		}
		reads++
		if injectFailure && (reads == 2 || reads == 3) {
			return nil, "lvs", bytes.Buffer{}, fmt.Errorf("temporary data readback failure")
		}
		return lvs, "lvs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		balance()
		x := vg
		x.VGFree = *byteQuantity(remaining)
		return []internal.VGData{x}, "vgs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", gomock.Any(), false).AnyTimes().DoAndReturn(func(_ context.Context, _, _ string, size int64, _ bool) (string, error) {
		balance()
		require.GreaterOrEqual(t, size, lvs[0].LVSize.Value())
		require.LessOrEqual(t, size, lvs[0].LVSize.Value()+int64(remaining))
		dataSteps++
		if injectFailure && dataSteps == 1 {
			return "grow", fmt.Errorf("completed data refusal")
		}
		remaining -= uint64(size - lvs[0].LVSize.Value())
		lvs[0].LVSize = *resource.NewQuantity(size, resource.BinarySI)
		balance()
		return "grow", nil
	})
	require.NoError(t, r.cl.Create(ctx, group))
	sync := func() {
		x := vg
		x.VGFree = *byteQuantity(remaining)
		r.sdsCache.StoreVGs([]internal.VGData{x}, bytes.Buffer{})
		r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
	}
	run := func() {
		sync()
		enableReadableMetadata(t, r)
		_, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
		require.NoError(t, err)
		require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
		for _, c := range group.Status.Conditions {
			logOnFailure(t, "condition %s/%s: %s", c.Status, c.Reason, c.Message)
		}
	}
	sync()
	failure396, _ := r.validateLVGForUpdateFunc(ctx, group, nil)
	valid, why := failure396.message == "", failure396.message
	require.True(t, valid, why)
	run()
	if injectFailure {
		require.Equal(t, 1, dataSteps)
		require.Equal(t, 1, metadataSteps)
		require.Equal(t, gi, remaining)
		run()
		require.Equal(t, 2, dataSteps, "a failed data command and both failed readbacks leave the data growth to the next reconcile")
	}
	require.GreaterOrEqual(t, metadataSteps, 1)
	require.GreaterOrEqual(t, dataSteps, 1)
	require.Zero(t, remaining)
	require.Len(t, r.poolStatusSource.shortages, 1)
	beforeRetry := dataSteps
	released := gi
	if absolute {
		released = 4 << 20
		require.Equal(t, int64(2*ti-gi), lvs[0].LVSize.Value())
	}
	lvs[3].LVSize.Sub(*byteQuantity(released))
	remaining = released
	run()
	logOnFailure(t, "after free data=%d metadata=%d free=%d shortage=%+v", dataSteps, metadataSteps, remaining, r.poolStatusSource.shortages)
	require.Equal(t, beforeRetry+1, dataSteps, "both existing percentage entries observed the same partial result; the space freed later is taken by the next reconcile")
	require.Zero(t, remaining)
	balance()
	sync()
	failure424, _ := r.validateLVGForUpdateFunc(ctx, group, nil)
	valid, why = failure424.message == "", failure424.message
	require.True(t, valid, why)
	if absolute {
		require.Equal(t, int64(2*ti-gi+(4<<20)), lvs[0].LVSize.Value(), "partial free is consumed while the fixed entry remains within the existing one-extent shrink tolerance")
	}
}

func TestEntryObservationsKeepExactIdentityAndIndependentCleanup(t *testing.T) {
	for _, change := range []string{"reorder", "one_satisfied", "one_cleared", "one_removed", "limit", "size", "uid", "generation", "vg", "vg_size", "missing_pool"} {
		t.Run(change, func(t *testing.T) {
			r, commands, group, vg, lvs := creationBudgetFixture(t, 8<<40, 1<<40, 0)
			_ = commands
			_ = lvs
			group.UID = "entry-owner"
			group.Generation = 3
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "25%", AllocationLimit: "300%"}, {Name: "pool", Size: "50%", AllocationLimit: "150%"}, {Name: "pool", Size: "2Ti", AllocationLimit: "150%"}}
			actual := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki")}}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", actual)
			source := NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
			specs := append([]v1alpha1.LVMVolumeGroupThinPoolSpec(nil), group.Spec.ThinPools...)
			for i, spec := range specs {
				setCachedDataShortage(source, group, spec, fmt.Sprint(i))
			}
			key := thinpoolusage.PoolKey{VG: "vg", Pool: "pool"}
			// The independent record as the MetadataExtender writes it: the
			// UUID of the Volume Group the cache holds and a target the
			// metadata have not reached.
			source.recordMetadataIssue(key, r.sdsCache.FindVG("vg").VGUUID, 4<<30, "independent metadata issue")
			require.Len(t, source.shortages[key], 3)
			independent := "independent metadata issue"
			want := 3
			// A change of the spec raises the generation, as the API server
			// does for it; the records of the older generation go.
			switch change {
			case "reorder":
				group.Spec.ThinPools[0], group.Spec.ThinPools[2] = group.Spec.ThinPools[2], group.Spec.ThinPools[0]
				group.Generation++
				want = 0
			case "one_satisfied":
				actual[0].LVSize = resource.MustParse("2Ti")
				want = 1
			case "one_cleared":
				setCachedDataShortage(source, group, specs[0], "")
				want = 2
			case "one_removed":
				group.Spec.ThinPools = group.Spec.ThinPools[1:]
				group.Generation++
				want = 0
			case "limit":
				group.Spec.ThinPools[0].AllocationLimit = "250%"
				group.Generation++
				want = 0
			case "size":
				group.Spec.ThinPools[0].Size = "26%"
				group.Generation++
				want = 0
			case "uid":
				group.UID = "replacement"
				want = 0
			case "generation":
				group.Generation++
				want = 0
			case "vg":
				vg.VGUUID = "replacement"
				r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				want = 0
				// The record was made in the Volume Group that is gone.
				independent = ""
			case "vg_size":
				vg.VGSize = resource.MustParse("12Ti")
				r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				want = 1
			case "missing_pool":
				actual = nil
				want = 0
			}
			r.sdsCache.StoreVGLogicalVolumes("vg", actual)
			source.clearObsoleteDataShortages(group, actual)
			require.Len(t, source.shortages[key], want)
			require.Equal(t, independent, source.options(thinpoolusage.Pass{}, r.log).Shortages[key])
			if change == "one_satisfied" {
				// Only the entry the pool has not reached yet keeps its record.
				require.Equal(t, specs[1], source.shortages[key][0].spec)
			}
		})
	}
}

func TestSinglePercentageRecoversTransientMetadataReadback(t *testing.T) {
	for _, outcome := range []string{"metadata_readback", "metadata_error", "metadata_unknown", "data_readback", "data_error", "data_unknown", "metadata_two_readbacks", "data_two_readbacks"} {
		t.Run(outcome, func(t *testing.T) { exerciseSingleObservationRetry(t, outcome) })
	}
}
func exerciseSingleObservationRetry(t *testing.T, outcome string) {
	ctx := context.Background()
	const ti = uint64(1 << 40)
	const mi = uint64(1 << 20)
	initial := ti + 512*mi
	r, commands, group, vg, _ := creationBudgetFixture(t, 8*ti, initial, 0)
	r.poolStatusSource = NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "25%", AllocationLimit: "150%"}}
	lvs := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "other", LVSize: *byteQuantity(8*ti - initial - ti - (2 << 30))}}
	if strings.HasSuffix(outcome, "two_readbacks") {
		group.Spec.ThinPools = append(group.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "other-pool", Size: "512Gi", AllocationLimit: "150%"})
		lvs[3].LVSize.Sub(resource.MustParse("512Gi"))
		lvs = append(lvs, internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "other-pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("512Gi"), ChunkSize: resource.MustParse("128Ki")})
	}
	remaining := initial
	dataSteps, metadataSteps, reads := 0, 0, 0
	balance := func() {
		sum := remaining
		for _, lv := range lvs {
			sum += uint64(lv.LVSize.Value())
		}
		require.Equal(t, 8*ti, sum)
	}
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", uint64(2<<30)).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
		balance()
		metadataSteps++
		remaining -= 2 << 30
		lvs[1].LVSize = resource.MustParse("2Gi")
		lvs[2].LVSize = resource.MustParse("2Gi")
		if outcome == "metadata_error" {
			return "metadata", fmt.Errorf("completed metadata error")
		}
		if outcome == "metadata_unknown" {
			return "metadata", context.DeadlineExceeded
		}
		return "metadata", nil
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		balance()
		if metadataSteps == 0 && dataSteps == 0 {
			return lvs, "lvs", bytes.Buffer{}, nil
		}
		reads++
		if (strings.HasPrefix(outcome, "metadata") && (reads == 1 || outcome == "metadata_two_readbacks" && reads == 2)) || (strings.HasPrefix(outcome, "data") && (reads == 2 || outcome == "data_two_readbacks" && reads == 3)) {
			return nil, "lvs", bytes.Buffer{}, fmt.Errorf("one transient readback failure")
		}
		return lvs, "lvs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		balance()
		x := vg
		x.VGFree = *byteQuantity(remaining)
		return []internal.VGData{x}, "vgs", bytes.Buffer{}, nil
	})
	commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", int64(2*ti-1536*mi), false).AnyTimes().DoAndReturn(func(context.Context, string, string, int64, bool) (string, error) {
		balance()
		dataSteps++
		lvs[0].LVSize.Add(*byteQuantity(remaining))
		remaining = 0
		balance()
		if outcome == "data_error" {
			return "grow", fmt.Errorf("completed data error")
		}
		if outcome == "data_unknown" {
			return "grow", context.DeadlineExceeded
		}
		return "grow", nil
	})
	require.NoError(t, r.cl.Create(ctx, group))
	run := func() {
		x := vg
		x.VGFree = *byteQuantity(remaining)
		r.sdsCache.StoreVGs([]internal.VGData{x}, bytes.Buffer{})
		r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
		enableReadableMetadata(t, r)
		_, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
		require.NoError(t, err)
		require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
		for _, c := range group.Status.Conditions {
			logOnFailure(t, "condition %s/%s: %s", c.Status, c.Reason, c.Message)
		}
	}
	run()
	require.Equal(t, 1, metadataSteps)
	if strings.HasPrefix(outcome, "metadata") {
		require.Zero(t, dataSteps)
	} else {
		require.Equal(t, 1, dataSteps)
	}
	run()
	run()
	logOnFailure(t, "after retries data=%d metadata=%d free=%d shortages=%d", dataSteps, metadataSteps, remaining, len(r.poolStatusSource.shortages))
	require.Equal(t, 1, dataSteps, "a completed metadata step and one transient lvs failure must not permanently strand the funded percentage data growth")
	require.Zero(t, remaining)
	require.NotEmpty(t, r.poolStatusSource.shortages)
	balance()
}

func TestPercentageMetadataSkipsKnownUnreadablePool(t *testing.T) {
	ctx := context.Background()
	r, commands, group, vg, _ := creationBudgetFixture(t, 2<<40, (1<<40)-(2<<30), 0)
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%", AllocationLimit: "150%"}}
	group.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", Ready: false, Message: "known unreadable pool"}}
	actual := internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]", LVDmPath: "/dev/mapper/vg-pool"}
	lvs := []internal.LVData{actual, {VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}}
	sum := uint64(vg.VGFree.Value())
	for _, lv := range lvs {
		sum += uint64(lv.LVSize.Value())
	}
	require.Equal(t, uint64(2<<40), sum, "physical pool, tmeta, spare and free exactly balance the VG")
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
	r.sdsCache.StoreManagedVGs(func(yield func(string) bool) { yield("vg") })
	store := &thinpoolusage.Store{}
	sampler := &thinpoolusage.Sampler{Provider: test_utils.LVSMeasurement{LVs: r.sdsCache.ExistingLVs, Unreadable: map[string]string{"pool": "known unreadable pool"}}, Store: store, Clock: clock.RealClock{}}
	require.NoError(t, sampler.Measure(ctx))
	key := thinpoolusage.PoolKey{VG: "vg", Pool: "pool"}
	require.Equal(t, "known unreadable pool", store.Latest().Pools[key].Error)
	r.poolStatusSource = NewPoolStatusSource(r.sdsCache, store)
	require.NoError(t, r.cl.Create(ctx, group))
	calls := 0
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
		calls++
		return "metadata", errors.New("completed metadata refusal")
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
	err := r.reconcileThinPoolsIfNeeded(ctx, group, vg, lvs)
	t.Logf("metadata calls=%d latest error=%q reconcile error=%v", calls, store.Latest().Pools[key].Error, err)
	require.Zero(t, calls, "the percentage growth path must not mutate metadata of a pool already measured unreadable")
	var deferral *thinPoolGrowthDeferred
	require.ErrorAs(t, err, &deferral, "an unreadable pool defers its growth instead of failing the group")
	readable := test_utils.WithPoolFigures(t, r.sdsCache.ExistingLVs(), readablePoolStatus, nil)
	sampler.Provider = test_utils.LVSMeasurement{LVs: func() []internal.LVData { return slices.Clone(readable) }}
	require.NoError(t, sampler.Measure(ctx))
	require.Empty(t, store.Latest().Pools[key].Error)
	require.Error(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, lvs))
	require.Equal(t, 1, calls, "readable recovery reaches the completed-error metadata command despite stale published Ready=false")
}

// readablePoolStatus is the kernel status of a readable pool of these tests:
// one block of its metadata of 1 GiB used, none of its data.
const readablePoolStatus = "5 1/262144 0/16384 - rw discard_passdown queue_if_no_space - 1"

func enableReadableMetadata(t *testing.T, r *Reconciler) {
	t.Helper()
	measureMetadataPools(t, r, "")
}
func measureMetadataPools(t *testing.T, r *Reconciler, unreadable string) {
	t.Helper()
	measureMetadataPoolsWith(t, r, unreadable, nil)
}

// measureMetadataPoolsWith measures every thin pool in the cache, with the
// thin-pool status line given for a pool by its name.
func measureMetadataPoolsWith(t *testing.T, r *Reconciler, unreadable string, status map[string]string) {
	t.Helper()
	lvs, _ := r.sdsCache.PoolSnapshot()
	pools := 0
	for _, lv := range lvs {
		if isThinPool(lv) {
			pools++
		}
	}
	figured := test_utils.WithPoolFigures(t, lvs, test_utils.Readable, status)
	measurement := test_utils.LVSMeasurement{LVs: func() []internal.LVData { return slices.Clone(figured) }}
	if unreadable != "" {
		measurement.Unreadable = map[string]string{unreadable: "known unreadable pool"}
	}
	store := &thinpoolusage.Store{}
	sampler := &thinpoolusage.Sampler{Provider: measurement, Store: store, Clock: clock.RealClock{}}
	require.NoError(t, sampler.Measure(context.Background()))
	require.Len(t, store.Latest().Pools, pools)
	for _, pool := range store.Latest().Pools {
		if pool.LV.LVName == unreadable {
			require.Equal(t, "known unreadable pool", pool.Error)
		} else {
			require.Empty(t, pool.Error)
			require.True(t, pool.Active)
			require.Positive(t, pool.Status.MetadataTotalBytes)
		}
	}
	r.poolStatusSource.Figures = store
}

func TestPercentageMetadataWaitsForMeasurement(t *testing.T) {
	for _, source := range []string{"absent", "unmeasured", "readable"} {
		t.Run(source, func(t *testing.T) {
			r, commands, group, vg, lvs := creationBudgetFixture(t, 2<<40, (1<<40)-(2<<30), 0)
			_ = lvs
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%", AllocationLimit: "150%"}}
			actual := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}}
			r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			r.sdsCache.StoreVGLogicalVolumes("vg", actual)
			if source == "unmeasured" {
				r.poolStatusSource = NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
			}
			if source == "readable" {
				enableReadableMetadata(t, r)
			}
			require.NoError(t, r.cl.Create(context.Background(), group))
			calls := 0
			commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "pool", gomock.Any()).AnyTimes().DoAndReturn(func(context.Context, string, string, uint64) (string, error) {
				calls++
				return "metadata", errors.New("completed command refusal")
			})
			commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().Return(actual, "lvs", bytes.Buffer{}, nil)
			err := r.reconcileThinPoolsIfNeeded(context.Background(), group, vg, actual)
			require.Error(t, err)
			var deferral *thinPoolGrowthDeferred
			want := 0
			if source == "readable" {
				want = 1
				require.NotErrorAs(t, err, &deferral, "a readable pool reaches the command and reports its refusal")
			} else {
				require.ErrorAs(t, err, &deferral, "without a measurement the step waits instead of failing the group")
			}
			require.Equal(t, want, calls)
		})
	}
}

func TestUnreadableMetadataPoolDoesNotBlockAnotherPool(t *testing.T) {
	r, commands, group, vg, lvs := creationBudgetFixture(t, 4<<40, (2<<40)-(3<<30), 0)
	_ = lvs
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "bad", Size: "37%", AllocationLimit: "150%"}, {Name: "good", Size: "37%", AllocationLimit: "150%"}}
	actual := []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "bad", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[bad_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "good", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[good_tmeta]"}, {VGName: "vg", VGUuid: "uuid", LVName: "[bad_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[good_tmeta]", LVSize: resource.MustParse("1Gi")}, {VGName: "vg", VGUuid: "uuid", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("1Gi")}}
	sum := vg.VGFree.Value()
	for _, lv := range actual {
		sum += lv.LVSize.Value()
	}
	require.Equal(t, vg.VGSize.Value(), sum)
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	r.sdsCache.StoreVGLogicalVolumes("vg", actual)
	measureMetadataPools(t, r, "bad")
	require.NoError(t, r.cl.Create(context.Background(), group))
	commands.EXPECT().ExtendThinPoolMetadata(gomock.Any(), "vg", "good", gomock.Any()).Times(1).Return("metadata", errors.New("completed refusal"))
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().Return(actual, "lvs", bytes.Buffer{}, nil)
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
	err := r.reconcileThinPoolsIfNeeded(context.Background(), group, vg, actual)
	require.ErrorContains(t, err, "completed refusal")
	require.NotContains(t, err.Error(), "bad", "the unreadable pool waits for a measurement; only the refusal of the other pool fails the round")
}

const (
	// The pool of the publication fixture has 1 TiB of data: its cell is
	// 0.1% of them rounded up.
	dataCell = uint64(1099511628)
	// The pass of the fixture measures 256 MiB of metadata: their cell is
	// 0.1% of them rounded up.
	metadataCell = uint64(268436)
)

var cellKey = thinpoolusage.PoolKey{VG: "one", Pool: "pool"}

func publishOccupancy(t *testing.T, p *FiguresPublisher, pass thinpoolusage.Pass, data, metadata uint64) v1alpha1.LVMVolumeGroupThinPoolStatus {
	t.Helper()
	pool := pass.Pools[cellKey]
	pool.Status.DataUsedBytes, pool.Status.MetadataUsedBytes = data, metadata
	pass.Pools[cellKey] = pool
	require.NoError(t, p.Publish(context.Background(), pass))
	rows := groupStatus(t, p.Client).ThinPools
	require.Len(t, rows, 1)
	return rows[0]
}

// status.thinPools publishes the occupancy of a pool in cells, rounded up:
// usedSize in cells of 0.1% of actualSize, at least 64 MiB, metadataUsedSize
// in cells of 0.1% of metadataSize, at least 128 KiB, neither past its size.
// A pass that leaves both in their cells writes nothing; a pass that moves
// one into another cell writes it.
func TestPoolOccupancyIsPublishedInCells(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	row := publishOccupancy(t, p, pass, 17, 32<<20)
	require.Equal(t, int64(dataCell), row.UsedSize.Value(), "usedSize is the cell of 17 bytes")
	require.Equal(t, int64(125*metadataCell), row.MetadataUsedSize.Value(), "metadataUsedSize is the cell of 32 MiB")
	require.Equal(t, int64(256<<20), row.MetadataSize.Value())

	writes := cl.writes
	publishOccupancy(t, p, pass, dataCell, 125*metadataCell)
	require.Equal(t, writes, cl.writes, "the occupancy stayed in its cells and was written")

	row = publishOccupancy(t, p, pass, dataCell+1, 125*metadataCell)
	require.Equal(t, writes+1, cl.writes, "the data moved into another cell and were not written")
	require.Equal(t, int64(2*dataCell), row.UsedSize.Value())

	row = publishOccupancy(t, p, pass, dataCell+1, 125*metadataCell+1)
	require.Equal(t, writes+2, cl.writes, "the metadata moved into another cell and were not written")
	require.Equal(t, int64(126*metadataCell), row.MetadataUsedSize.Value())

	row = publishOccupancy(t, p, pass, 1<<40-1, 256<<20-1)
	require.Equal(t, int64(1<<40), row.UsedSize.Value(), "usedSize past actualSize")
	require.Equal(t, int64(256<<20), row.MetadataUsedSize.Value(), "metadataUsedSize past metadataSize")

	row = publishOccupancy(t, p, pass, 0, 0)
	require.Equal(t, int64(0), row.UsedSize.Value(), "nothing used is published as nothing")
	require.Equal(t, int64(0), row.MetadataUsedSize.Value())

	// A pool the pass does not measure keeps what was published of it, byte
	// for byte, off the cells of its size too: a value an earlier release
	// published, or one published before the pool grew, is not rounded again
	// without a measurement, whatever percentage lvs reports for the pool.
	group := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, p.Client.Get(context.Background(), client.ObjectKey{Name: "group"}, group))
	group.Status.ThinPools[0].UsedSize = *resource.NewQuantity(int64(3*dataCell+5), resource.BinarySI)
	offGrid := resource.NewQuantity(int64(7*metadataCell+5), resource.BinarySI)
	group.Status.ThinPools[0].MetadataUsedSize = offGrid
	require.NoError(t, p.Client.Status().Update(context.Background(), group))
	pool := pass.Pools[cellKey]
	pool.Active = false
	pass.Pools[cellKey] = pool
	require.NoError(t, p.Publish(context.Background(), pass))
	row = groupStatus(t, cl).ThinPools[0]
	require.Equal(t, int64(3*dataCell+5), row.UsedSize.Value(), "the usedSize of a pool without a measurement was rounded again or replaced")
	require.NotNil(t, row.MetadataUsedSize)
	require.Equal(t, int64(7*metadataCell+5), row.MetadataUsedSize.Value(), "the metadataUsedSize of a pool without a measurement was rounded again or replaced")
}

// The verdict on the metadata of a measured pool is judged on the exact
// occupancy of the measurement, not on its cell: a pool one byte below 80% is
// Normal, though its published cell is at 80%. A reader that judged the pool
// on its status would read the cell and judge it CriticalNotExtendable; no
// reader does: the agent and the controller report the verdict the row
// publishes (thinpoolstatus.Verdict).
func TestMeasuredVerdictIsJudgedOnTheExactOccupancy(t *testing.T) {
	p, _, pass, _ := newPublication(t)
	// Nothing free in the Volume Group: 128 MiB of metadata need 256 MiB
	// for this pool, and the step cannot be made.
	p.Source.Cache.StoreVGs([]internal.VGData{{VGName: "one", VGUUID: "1", VGFree: resource.MustParse("0")}}, bytes.Buffer{})
	pool := pass.Pools[cellKey]
	pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
	pass.Pools[cellKey] = pool
	// 80% of 128 MiB is 107374182.4 bytes; the cell of 128 MiB is 134218
	// bytes, and 800 of them are 107374400.
	const below, at, cell = uint64(107374182), uint64(107374183), uint64(134218)

	row := publishOccupancy(t, p, pass, 17, below)
	require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, row.MetadataVerdict, "the measured verdict was judged on the cell")
	require.Equal(t, int64(800*cell), row.MetadataUsedSize.Value())
	require.True(t, thinpool.OccupiedAtLeast(uint64(row.MetadataUsedSize.Value()), 128<<20, thinpool.MetadataCriticalPercent), "the cell the row keeps is past 80%: a verdict judged on it would be another")

	row = publishOccupancy(t, p, pass, 17, at)
	require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, row.MetadataVerdict)
}

// PoolStatus, which snapshot admission, the metadata extension and the
// growth of a pool judge on, keeps the exact figures of the pass: only what
// the publisher writes is rounded.
func TestPoolStatusKeepsTheExactFigures(t *testing.T) {
	p, _, pass, _ := newPublication(t)
	status, err := p.Source.PoolStatus(mustGroup(t, p.Client), pass, "pool", p.Log)
	require.NoError(t, err)
	require.Equal(t, int64(17), status.UsedSize.Value())
	require.Equal(t, int64(32<<20), status.MetadataUsedSize.Value())
}

// writerFixture is the publication fixture with a discoverer of the same node
// on the same client and cache.
func writerFixture(t *testing.T) (*Discoverer, *FiguresPublisher, *countingClient, thinpoolusage.Pass, []internal.LVData) {
	t.Helper()
	p, cl, pass, lvs := newPublication(t)
	d := NewDiscoverer(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), p.Source.Cache, utils.NewCommands(), nil, DiscovererConfig{NodeName: "node"}, p.Source)
	return d, p, cl, pass, lvs
}

func TestPublisherIgnoresThinPoolListingOrder(t *testing.T) {
	p, cl, pass, lvs := newPublication(t)
	first := lvs[0]
	first.LVName, first.MetadataLv = "aaa", ""
	p.Source.Cache.StoreLVs(append(lvs, first), bytes.Buffer{})
	require.NoError(t, p.Publish(t.Context(), pass))
	rows := groupStatus(t, cl).ThinPools
	require.Len(t, rows, 2)
	require.Equal(t, "aaa", rows[0].Name)
	require.Equal(t, lvs[0].LVName, rows[1].Name)
	writes := cl.writes
	p.Source.Cache.StoreLVs(append([]internal.LVData{first}, lvs...), bytes.Buffer{})
	require.NoError(t, p.Publish(t.Context(), pass))
	require.Equal(t, writes, cl.writes)
}

func groupStatus(t *testing.T, cl client.Client) v1alpha1.LVMVolumeGroupStatus {
	t.Helper()
	group := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group"}, group))
	return group.Status
}

// candidateOf is the candidate of the discoverer for the Volume Group "one" of
// the fixture as the cache now describes it, pools included.
func candidateOf(t *testing.T, p *FiguresPublisher, uuid string) internal.LVMVolumeGroupCandidate {
	t.Helper()
	lvs, vgs := p.Source.Cache.PoolSnapshot()
	require.Len(t, vgs, 1)
	vg := vgs[0]
	return internal.LVMVolumeGroupCandidate{ActualVGNameOnTheNode: "one", VGUUID: uuid, VGSize: resource.MustParse("9Ti"), VGFree: resource.MustParse("7Ti"),
		Nodes:           map[string][]internal.LVMVGDevice{"node": {{Path: "/dev/a", BlockDevice: "a", PVSize: resource.MustParse("9Ti"), DevSize: resource.MustParse("9Ti")}}},
		StatusThinPools: poolInputs(sortThinPoolsByVG(getThinPools(lvs), []internal.VGData{vg}), sortLVByThinPool(lvs), vg, nil, lvs)}
}

// publishRows runs a pass of the figures publisher over what the cache of r
// holds, as the sampler does after the discovery wakes it.
func publishRows(t *testing.T, r *Reconciler) {
	t.Helper()
	source := r.poolStatusSource
	if source == nil {
		source = NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
	}
	p := &FiguresPublisher{Client: r.cl, Source: source, Node: r.cfg.NodeName, Log: logger.NewNop()}
	require.NoError(t, p.Publish(context.Background(), thinpoolusage.Pass{}))
}

// The rows of status.thinPools have one writer, the figures publisher, and of
// them the metadata extender sets only the failed extension of the metadata.
// The discoverer writes the rest of the status it describes and leaves the
// rows as they are, whatever pools its scan found: a second writer computing them
// from its own scan and an older pass would write figures the publisher has
// already replaced.
func TestDiscovererLeavesThePoolRowsToThePublisher(t *testing.T) {
	d, p, cl, pass, _ := writerFixture(t)
	ctx := context.Background()
	require.NoError(t, p.Publish(ctx, pass))
	published := groupStatus(t, cl).ThinPools
	require.Len(t, published, 1, "the publisher wrote the row of the pool")

	// The scan finds another pool, and the pool of the fixture changed.
	lvs, _ := p.Source.Cache.PoolSnapshot()
	other := lvs[0]
	other.LVName = "other"
	other.MetadataLv = ""
	lvs[0].DataPercent = "99.0"
	p.Source.Cache.StoreLVs(append(lvs, other), bytes.Buffer{})

	group := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
	candidate := candidateOf(t, p, "1")
	require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, group, candidate))
	status := groupStatus(t, cl)
	require.Equal(t, int64(7<<40), status.VGFree.Value(), "the discoverer wrote what it describes")
	require.True(t, equality.Semantic.DeepEqual(published, status.ThinPools), "the discoverer rewrote the rows of the pools: %+v", status.ThinPools)

	// Nor does a difference in the pools alone make the discoverer write.
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
	require.False(t, hasLVMVolumeGroupDiff(logger.NewNop(), *group, candidate), "a change of the pools alone is a write of the discoverer")

	// An imported group starts without rows: the publisher writes them.
	candidate.LVMVGName = "imported"
	candidate.BlockDevicesNames = []string{"a"}
	imported, created, err := d.CreateLVMVolumeGroupByCandidate(ctx, candidate)
	require.NoError(t, err)
	require.True(t, created)
	require.Empty(t, imported.Status.ThinPools, "the import wrote the rows of the pools")
}

// The discoverer wakes the publisher after every pass over a scan, so a pool
// that LVM created or removed reaches status.thinPools on the pass it wakes:
// the measurement has no period. It does so whatever the pass ends in: this
// one finds no BlockDevice and no managed Volume Group and writes nothing,
// and the cache it ran over is still the one the publisher reads.
func TestDiscovererWakesThePublisher(t *testing.T) {
	d, p, cl, _, _ := writerFixture(t)
	var wakes atomic.Int64
	p.Source.WakeFigures = func() { wakes.Add(1) }
	writes := cl.writes
	d.LVMVolumeGroupDiscoverReconcile(context.Background())
	require.Equal(t, writes, cl.writes, "the pass was to write nothing")
	require.Equal(t, int64(1), wakes.Load(), "one pass of the discoverer, one wake")
}

// A pool created or removed on the node reaches status.thinPools on the pass
// that the discoverer wakes.
func TestNewAndRemovedPoolsReachTheStatusOnTheWokenPass(t *testing.T) {
	d, p, counting, _, lvs := writerFixture(t)
	// The publisher writes from the goroutine of the sampler while the test
	// reads: the counters of countingClient are not for that.
	cl := counting.Client
	p.Client = cl
	setDiscovererClient(d, cl)
	sampler := &thinpoolusage.Sampler{Provider: test_utils.InactivePools(p.Source.Cache.ExistingLVs), Store: p.Source.Figures, Clock: clock.RealClock{},
		Publishers: []thinpoolusage.Publisher{p}, WakeInterval: 10 * time.Millisecond}
	p.Source.WakeFigures = sampler.Wake
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sampler.Start(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })

	pools := func() []string {
		var names []string
		for _, row := range groupStatus(t, cl).ThinPools {
			names = append(names, row.Name)
		}
		return names
	}
	within := func(want []string) {
		t.Helper()
		// The sampler has no period and nothing else wakes it here: only
		// the pass the discoverer wakes can make it.
		require.Eventually(t, func() bool { return slices.Equal(pools(), want) }, 2*time.Second, 5*time.Millisecond, "pools %v, want %v", pools(), want)
	}

	d.LVMVolumeGroupDiscoverReconcile(ctx)
	within([]string{"pool"})

	created := lvs[0]
	created.LVName = "created"
	created.MetadataLv = ""
	p.Source.Cache.StoreLVs(append(slices.Clone(lvs), created), bytes.Buffer{})
	d.LVMVolumeGroupDiscoverReconcile(ctx)
	within([]string{"created", "pool"})

	p.Source.Cache.StoreLVs([]internal.LVData{created}, bytes.Buffer{})
	d.LVMVolumeGroupDiscoverReconcile(ctx)
	within([]string{"created"})
}

// A changed allocationLimit reaches availableSpace through the publisher,
// the one writer of the rows: the reconcile that sees the spec and the rows
// disagree on the limit wakes the publisher, so the lowered limit is in the
// status within the throttle of the wakes rather than on whatever wakes the
// measurement next. The reconcile writes no row itself, neither the limit
// nor, for the pool at its addressable maximum, the message that names it:
// that goes into its condition, and into the row with the publisher's pass
// over the topology the cache holds. A reconcile that finds the limit in the
// rows does not wake the publisher.
func TestReconcileWakesThePublisherOnAChangedAllocationLimit(t *testing.T) {
	ctx := context.Background()
	r, group, maximum := cappedPoolReconciler(t)
	r.poolStatusSource = NewPoolStatusSource(r.sdsCache, &thinpoolusage.Store{})
	var wakes atomic.Int64
	r.poolStatusSource.WakeFigures = func() { wakes.Add(1) }
	r.sdsCache.StoreDevices([]internal.Device{{Name: "/dev/a"}}, bytes.Buffer{})
	group.Finalizers = []string{internal.SdsNodeConfiguratorFinalizer}
	group.Labels = map[string]string{internal.LVGMetadataNameLabelKey: group.Name}
	group.Spec.ThinPools[0].AllocationLimit = "100%"
	group.Status.ThinPools[0] = v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "pool", Ready: true, ActualSize: maximum, AllocationLimit: "150%", AvailableSpace: resource.MustParse("1536Mi")}
	row := group.Status.ThinPools[0]
	require.NoError(t, r.cl.Create(ctx, group))
	reconcile := func() *v1alpha1.LVMVolumeGroup {
		t.Helper()
		fresh := &v1alpha1.LVMVolumeGroup{}
		require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), fresh))
		_, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: fresh})
		require.NoError(t, err)
		require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), fresh))
		return fresh
	}

	saved := reconcile()
	require.Equal(t, int64(1), wakes.Load(), "the reconcile that saw the limit change did not wake the publisher")
	require.Len(t, saved.Status.ThinPools, 1)
	require.True(t, equality.Semantic.DeepEqual(row, saved.Status.ThinPools[0]), "the reconcile wrote the row of the pool: %+v", saved.Status.ThinPools[0])
	condition := appliedCondition(t, saved)
	require.Equal(t, internal.ReasonThinPoolAddressLimit, condition.Reason, "the reconcile ran to the report of the pool at its maximum")
	require.Contains(t, condition.Message, capacityMessage("pool", maximum))

	// The publisher has written the limit: nothing to wake it for.
	saved.Status.ThinPools[0].AllocationLimit = "100%"
	require.NoError(t, r.cl.Status().Update(ctx, saved))
	reconcile()
	require.Equal(t, int64(1), wakes.Load(), "a reconcile with the limit already in the rows woke the publisher")
}
