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
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func drainLVGStatusEvents(recorder *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case event := <-recorder.Events:
			events = append(events, event)
		default:
			return events
		}
	}
}

// The shared client rejects stale identities and emits only condition transitions.
func TestLVGStatusClientRecordsEvents(t *testing.T) {
	for _, writer := range []string{"discovery", "capacity"} {
		t.Run(writer, func(t *testing.T) {
			ctx := context.Background()
			cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}}}
			require.NoError(t, cl.Create(ctx, group))
			fake := record.NewFakeRecorder(10)
			recorder := internal.WithoutProgressEvents(conditions.FromLegacyRecorder(fake))
			d := NewDiscoverer(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), utils.NewCommands(), repository.NewLVGClient(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), "own", DiscovererName, recorder), DiscovererConfig{NodeName: "own"}, testPoolSource())
			r := NewReconciler(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), utils.NewCommands(), recorder, ReconcilerConfig{NodeName: "own"}, testPoolSource())
			write := func(expected *v1alpha1.LVMVolumeGroup, reason, message string) error {
				if writer == "discovery" {
					return d.lvgCl.UpdateLVGConditionIfCurrent(ctx, expected, metav1.ConditionFalse, internal.TypeVGReady, reason, message)
				}
				return r.lvgCl.UpdateLVGConditionIfCurrent(ctx, expected, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, message)
			}
			reason, message := "ScanFailed", "LVM scan failed"
			if writer == "capacity" {
				reason, message = internal.ReasonThinPoolAddressLimit, "pool reached its address limit"
			}
			require.NoError(t, write(group, reason, message))
			require.Equal(t, []string{"Warning " + reason + " " + message}, drainLVGStatusEvents(fake))
			require.NoError(t, write(group, reason, message))
			require.Empty(t, drainLVGStatusEvents(fake), "an unchanged condition must not repeat its event")
			require.NoError(t, write(group, reason, "new diagnostics"))
			require.Empty(t, drainLVGStatusEvents(fake), "message changes are not condition transitions")

			stale := group.DeepCopy()
			stale.UID = "replaced"
			require.NoError(t, write(stale, "RejectedIdentity", "must not be written"))
			require.Empty(t, drainLVGStatusEvents(fake), "a rejected status write must not emit an event")
			fresh := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(group), fresh))
			conditionType := internal.TypeVGReady
			if writer == "capacity" {
				conditionType = internal.TypeVGConfigurationApplied
			}
			condition := conditions.Get(fresh.Status.Conditions, conditionType)
			require.NotNil(t, condition)
			require.Equal(t, reason, condition.Reason)
		})
	}
}

type lvgEventStatusClient struct {
	client.Client
	conflicts int
	fail      bool
	writes    int
}

type lvgEventStatusWriter struct {
	client.SubResourceWriter
	owner *lvgEventStatusClient
}

func (c *lvgEventStatusClient) Status() client.SubResourceWriter {
	return lvgEventStatusWriter{SubResourceWriter: c.Client.Status(), owner: c}
}

func (w lvgEventStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	w.owner.writes++
	if w.owner.conflicts > 0 {
		w.owner.conflicts--
		return apierrors.NewConflict(v1alpha1.SchemeGroupVersion.WithResource("lvmvolumegroups").GroupResource(), obj.GetName(), errors.New("retry status"))
	}
	if w.owner.fail {
		return errors.New("status refused")
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func TestLVGStatusClientEventsFollowSuccessfulWrites(t *testing.T) {
	for _, writer := range []string{"discovery", "capacity"} {
		for _, failed := range []bool{false, true} {
			name := writer + "/conflict"
			if failed {
				name = writer + "/refused"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				base := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
				group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}}}
				require.NoError(t, base.Create(ctx, group))
				cl := &lvgEventStatusClient{Client: base, fail: failed}
				if !failed {
					cl.conflicts = 1
				}
				fake := record.NewFakeRecorder(10)
				recorder := internal.WithoutProgressEvents(conditions.FromLegacyRecorder(fake))
				var err error
				reason := "ScanFailed"
				if writer == "discovery" {
					d := NewDiscoverer(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), utils.NewCommands(), repository.NewLVGClient(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), "own", DiscovererName, recorder), DiscovererConfig{NodeName: "own"}, testPoolSource())
					err = d.lvgCl.UpdateLVGConditionIfCurrent(ctx, group, metav1.ConditionFalse, internal.TypeVGReady, reason, "diagnostics")
				} else {
					r := NewReconciler(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), utils.NewCommands(), recorder, ReconcilerConfig{NodeName: "own"}, testPoolSource())
					reason = internal.ReasonThinPoolAddressLimit
					err = r.lvgCl.UpdateLVGConditionIfCurrent(ctx, group, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, "diagnostics")
				}
				if failed {
					require.ErrorContains(t, err, "status refused")
					require.Empty(t, drainLVGStatusEvents(fake), "a failed write must not announce its condition")
				} else {
					require.NoError(t, err)
					require.Equal(t, 2, cl.writes, "the conflict must really retry")
					require.Equal(t, []string{"Warning " + reason + " diagnostics"}, drainLVGStatusEvents(fake), "only the successful attempt records an event")
				}
			})
		}
	}
}

// Exercise discovery's decision paths, not a condition passed directly to its client.
func TestDiscoveryVGReadyEventReasons(t *testing.T) {
	for _, reason := range []string{internal.ReasonScanFailed, "NoBlockDevices", internal.ReasonBlockDeviceNotFound, internal.ReasonUpdated} {
		t.Run(reason, func(t *testing.T) {
			ctx := context.Background()
			base := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}}}
			require.NoError(t, base.Create(ctx, group))
			cl := interceptor.NewClient(base, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if reason == "NoBlockDevices" {
					if _, ok := list.(*v1alpha1.BlockDeviceList); ok {
						return errors.New("block device list refused")
					}
				}
				return c.List(ctx, list, opts...)
			}})
			fake := record.NewFakeRecorder(10)
			lvgCl := repository.NewLVGClient(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), "own", DiscovererName, conditions.FromLegacyRecorder(fake))
			d := NewDiscoverer(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), utils.NewCommands(), lvgCl, DiscovererConfig{NodeName: "own"}, testPoolSource())
			candidate := internal.LVMVolumeGroupCandidate{ActualVGNameOnTheNode: "vg"}
			switch reason {
			case "NoBlockDevices":
				require.True(t, d.LVMVolumeGroupDiscoverReconcile(ctx))
			case internal.ReasonScanFailed:
				candidate.Health, candidate.Message = internal.NonOperational, "LVM scan failed"
				require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, group, candidate))
			case internal.ReasonBlockDeviceNotFound:
				candidate.UnnamedPVs = []string{"/dev/missing"}
				require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, group, candidate))
			default:
				require.NoError(t, d.UpdateLVMVolumeGroupByCandidate(ctx, group, candidate))
			}
			fresh := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(group), fresh))
			condition := conditions.Get(fresh.Status.Conditions, internal.TypeVGReady)
			require.NotNil(t, condition)
			status, kind := metav1.ConditionFalse, "Warning"
			if reason == internal.ReasonUpdated {
				status, kind = metav1.ConditionTrue, "Normal"
			}
			require.Equal(t, reason, condition.Reason)
			require.Equal(t, status, condition.Status)
			require.Equal(t, []string{kind + " " + reason + " " + condition.Message}, drainLVGStatusEvents(fake))
		})
	}
}

func TestReportUnappliedConfigurationRecordsCapacityEvent(t *testing.T) {
	ctx := context.Background()
	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "40Ti"}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("40Ti"), ExtentSize: resource.MustParse("4Mi")}}
	require.NoError(t, cl.Create(ctx, group))
	fake := record.NewFakeRecorder(10)
	r := NewReconciler(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), utils.NewCommands(), conditions.FromLegacyRecorder(fake), ReconcilerConfig{NodeName: "own"}, testPoolSource())
	r.sdsCache.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "pool", LVAttr: "twi-a-tz--", ChunkSize: resource.MustParse("128Ki")}}, bytes.Buffer{})
	for i := 0; i < 2; i++ {
		_, reported, err := r.reportUnappliedConfiguration(ctx, group, nil, "", "", "", false)
		require.NoError(t, err)
		require.True(t, reported)
		fresh := &v1alpha1.LVMVolumeGroup{}
		require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(group), fresh))
		condition := conditions.Get(fresh.Status.Conditions, internal.TypeVGConfigurationApplied)
		require.NotNil(t, condition)
		require.Equal(t, internal.ReasonThinPoolAddressLimit, condition.Reason)
		require.Equal(t, metav1.ConditionFalse, condition.Status)
		require.Contains(t, condition.Message, "addressable maximum")
		events := drainLVGStatusEvents(fake)
		if i == 0 {
			require.Equal(t, []string{"Warning " + condition.Reason + " " + condition.Message}, events)
		} else {
			require.Empty(t, events)
		}
	}
}

// Import decides Applied from the scanned spec. A concurrent API edit between
// Create and the condition write must not certify that new configuration.
func TestDiscoveryImportRejectsChangedConfiguration(t *testing.T) {
	for _, change := range []string{"generation", "spec", "deletion", "unchanged"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			base := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
			changed := false
			cl := interceptor.NewClient(base, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if err := c.Create(ctx, obj, opts...); err != nil {
					return err
				}
				// A real CREATE response has gone through serialization, including the
				// canonical quantity representation that subsequent GETs return.
				return c.Get(ctx, client.ObjectKeyFromObject(obj), obj)
			}, Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				err := c.Get(ctx, key, obj, opts...)
				group, ok := obj.(*v1alpha1.LVMVolumeGroup)
				if err != nil || !ok || changed {
					return err
				}
				changed = true
				switch change {
				case "generation":
					group.Generation++
				case "spec":
					group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "new-pool", Size: "1Gi"}}
				case "deletion":
					group.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
				}
				// Return the current API view, while the import still holds the scanned one.
				return nil
			}})
			sdsCache := bdRaceCache(t)
			sdsCache.StorePVs([]internal.PVData{{PVName: "/dev/loop3", VGName: bdRaceVGName, VGUuid: bdRaceVGUUID, PVSize: resource.MustParse("10Gi")}}, bytes.Buffer{})
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			const directory = "/var/lib/deckhouse/sds/file-devices"
			mc.EXPECT().GetLoopBackingFile(gomock.Any(), "/dev/loop3").Return("losetup", internal.LoopBackingFile{Path: utils.BuildFileDevicePath(directory, bdRaceLVGName, "d1")}, nil).AnyTimes()
			mc.EXPECT().GetFilesystemSpace(gomock.Any(), gomock.Any()).Return("stat", internal.FilesystemSpace{AvailableBytes: 1 << 40, TotalBytes: 1 << 40}, nil).AnyTimes()
			d := NewDiscoverer(cl, UncachedReader{Reader: cl}, logger.NewNop(), monitoring.GetMetrics(""), sdsCache, mc, nil, DiscovererConfig{NodeName: bdRaceNode, FileDevicesDirectory: directory}, NewPoolStatusSource(sdsCache, &thinpoolusage.Store{}))
			fake := record.NewFakeRecorder(10)
			d.lvgCl = repository.NewLVGClient(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), bdRaceNode, DiscovererName, conditions.FromLegacyRecorder(fake))
			require.False(t, d.LVMVolumeGroupDiscoverReconcile(ctx))
			require.True(t, changed, "the import must reach its first condition write")
			fresh := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, base.Get(ctx, client.ObjectKey{Name: bdRaceLVGName}, fresh))
			applied := conditions.Get(fresh.Status.Conditions, internal.TypeVGConfigurationApplied)
			events := drainLVGStatusEvents(fake)
			if change == "unchanged" {
				require.NotNil(t, applied)
				require.Equal(t, metav1.ConditionTrue, applied.Status)
				require.Equal(t, internal.ReasonApplied, applied.Reason)
				require.Contains(t, events, "Normal Applied all configuration has been applied")
			} else {
				require.Nil(t, applied, "the scanned configuration cannot certify a changed object")
				for _, event := range events {
					require.NotContains(t, event, " Applied ")
				}
			}
		})
	}
}

// The scan belongs to this agent even if the object supplied for publication has
// already been refreshed after reassignment. Equality of the two objects alone
// must not authorize a write for another node.
func TestLVGStatusClientRejectsReassignedNode(t *testing.T) {
	for _, refreshed := range []bool{false, true} {
		t.Run(fmt.Sprint(refreshed), func(t *testing.T) {
			ctx := context.Background()
			base := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}}}
			require.NoError(t, base.Create(ctx, group))
			observed := group.DeepCopy()
			group.Spec.Local.NodeName = "other"
			require.NoError(t, base.Update(ctx, group))
			if refreshed {
				observed = group.DeepCopy()
			}
			cl := &lvgEventStatusClient{Client: base}
			lvgCl := repository.NewLVGClient(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), "own", DiscovererName, nil)
			mutated := false
			written, err := lvgCl.UpdateLVGStatusIfCurrent(ctx, observed, func(fresh *v1alpha1.LVMVolumeGroup) {
				mutated = true
				fresh.Status.VGUuid = "scan-from-own-node"
			})
			require.NoError(t, err)
			require.False(t, written)
			require.False(t, mutated)
			require.Zero(t, cl.writes)
			fresh := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), fresh))
			require.Empty(t, fresh.Status.VGUuid)
		})
	}
}

// testPoolSource is a source of thin pool figures with nothing measured, for
// a test of what does not read them.
func testPoolSource() *PoolStatusSource {
	return NewPoolStatusSource(cache.New(), &thinpoolusage.Store{})
}
