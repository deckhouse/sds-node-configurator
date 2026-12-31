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

package llv

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// The tags are spelled out rather than built from the constants of the code
// under test: they are what the agent wrote on the volumes of snapshots, and a
// change of either constant must turn these tests red.
const (
	managedTag      = "storage.deckhouse.io/enabled=true"
	snapshotNameTag = "storage.deckhouse.io/lvmLogicalVolumeSnapshotName=snap"
	snapshotUIDTag  = "storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=snapshot-uid"
)

// snapshotVolumes are volumes under the name of an LVMLogicalVolume that carry
// a tag of the volume of a snapshot, each in the pool of the LVMLogicalVolume,
// so that only the tag tells them from its own volume. "unknown attr" has an
// lv_attr the agent does not parse, which on its own counts as belonging;
// "unmanaged" lacks the tag of the module, for which utils.ReadValueFromTags
// reports no key at all; "uid only" carries the second tag of a snapshot and
// not the first.
var snapshotVolumes = map[string]internal.LVData{
	"known attr":   {VGName: "vg", LVName: "lv", LVAttr: "Vwi-a-tz--", PoolName: "pool", LvTags: managedTag + "," + snapshotNameTag},
	"unknown attr": {VGName: "vg", LVName: "lv", LVAttr: "", PoolName: "pool", LvTags: managedTag + "," + snapshotNameTag},
	"unmanaged":    {VGName: "vg", LVName: "lv", LVAttr: "Vwi-a-tz--", PoolName: "pool", LvTags: snapshotNameTag},
	"uid only":     {VGName: "vg", LVName: "lv", LVAttr: "Vwi-a-tz--", PoolName: "pool", LvTags: managedTag + "," + snapshotUIDTag},
}

// absentVolume is the answer of GetLV for vg/lv once it is removed.
func absentVolume() error { return &utils.LVNotFoundError{VGName: "vg", LVName: "lv"} }

// plainVolume is the control: the volume of "known attr" without the tag of a
// snapshot.
var plainVolume = internal.LVData{VGName: "vg", LVName: "lv", LVUuid: "plain-uuid", LVAttr: "Vwi-a-tz--", PoolName: "pool", LvTags: managedTag + "," + utils.LLVTag("volume")}

func TestPreviouslyRestoredVolumeInAnotherPoolCanBeDeleted(t *testing.T) {
	ctx := t.Context()
	volume := plainVolume
	volume.PoolName = "snapshot-pool"
	volume.LVSize = resource.MustParse("1Gi")
	cl, obj, r, cmds := liveVolumeFixture(t, "2Gi", volume)
	obj.Finalizers = []string{internal.SdsNodeConfiguratorFinalizer}
	obj.Spec.Source = &v1alpha1.LVMLogicalVolumeSource{Kind: "LVMLogicalVolumeSnapshot", Name: "old-snapshot"}
	require.NoError(t, cl.Update(ctx, obj))
	obj.Status = &v1alpha1.LVMLogicalVolumeStatus{
		Phase: v1alpha1.PhaseCreated, ActualSize: volume.LVSize, ActualVGNameOnTheNode: "vg", NodeName: "own",
	}
	require.NoError(t, cl.Status().Update(ctx, obj))
	key := client.ObjectKeyFromObject(obj)
	reconcile := func() {
		require.NoError(t, cl.Get(ctx, key, obj))
		_, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: obj})
		require.NoError(t, err)
	}
	// Validation reports the mismatch without extending the existing volume.
	reconcile()
	require.NoError(t, cl.Get(ctx, key, obj))
	require.Equal(t, v1alpha1.PhaseFailed, obj.Status.Phase)
	require.Contains(t, obj.Status.Reason, "doesn't match")
	require.NoError(t, cl.Delete(ctx, obj))
	gomock.InOrder(
		cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").Return(volume, "lvs", bytes.Buffer{}, nil),
		cmds.EXPECT().RemoveLVIfUnchanged(gomock.Any(), volume).Return("lvremove", nil),
		cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").Return(internal.LVData{}, "lvs", bytes.Buffer{}, absentVolume()),
	)
	reconcile()
	require.True(t, apierrors.IsNotFound(cl.Get(ctx, key, obj)))
}

// The volume of a snapshot under the name of a deleting LVMLogicalVolume is not
// its volume: the agent neither cleans it up nor removes it, and lets the
// LVMLogicalVolume go, as for any volume that does not belong to it. Each
// fixture is run with and without a cleanup method: a cleanup that is reached
// fails the deletion, and an lvremove that is reached is a call the mock does
// not expect. The control, the same volume without the tag of a snapshot, is
// cleaned up and removed: without it the fixtures would pass on a deletion
// that never removes anything.
func TestLogicalVolumeDeletionLeavesTheVolumeOfASnapshot(t *testing.T) {
	type fixture struct {
		volume           internal.LVData
		cleanup, control bool
	}
	cases := map[string]fixture{}
	for name, volume := range snapshotVolumes {
		cases[name] = fixture{volume: volume}
		cases[name+", cleanup"] = fixture{volume: volume, cleanup: true}
	}
	cases["control"] = fixture{volume: plainVolume, control: true}
	cases["control, cleanup"] = fixture{volume: plainVolume, control: true, cleanup: true}
	t.Logf("deletion fixtures: %d", len(cases))
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			obj := &v1alpha1.LVMLogicalVolume{ObjectMeta: v1.ObjectMeta{Name: "volume", Finalizers: []string{internal.SdsNodeConfiguratorFinalizer}}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "group", ActualLVNameOnTheNode: "lv", Type: internal.Thin, Thin: &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: "pool"}}}
			if tc.cleanup {
				// Discard is refused for a thin volume, without touching a
				// device: a cleanup that is reached fails the pass, and that
				// is all the test needs of it.
				method := v1alpha1.VolumeCleanupDiscard
				obj.Spec.VolumeCleanup = &method
			}
			group := &v1alpha1.LVMVolumeGroup{ObjectMeta: v1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}}, Status: v1alpha1.LVMVolumeGroupStatus{Nodes: []v1alpha1.LVMVolumeGroupNode{{Name: "own"}}}}
			cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{})
			require.NoError(t, cl.Create(ctx, obj))
			require.NoError(t, cl.Delete(ctx, obj))
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(obj), obj))
			require.NoError(t, cl.Create(ctx, group))
			cmds := mock_utils.NewMockCommands(gomock.NewController(t))
			c := cache.New()
			c.StoreLVs([]internal.LVData{tc.volume}, bytes.Buffer{})
			first := cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").Return(tc.volume, "lvs", bytes.Buffer{}, nil)
			if tc.control && !tc.cleanup {
				rm := cmds.EXPECT().RemoveLVIfUnchanged(gomock.Any(), tc.volume).Return("lvremove", nil).After(first)
				cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").Return(internal.LVData{}, "lvs", bytes.Buffer{}, absentVolume()).After(rm)
			}
			r := NewReconciler(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), c, cmds, nil, ReconcilerConfig{NodeName: "own", LLVRequeueInterval: time.Second, VolumeGroupScanInterval: time.Second, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures})

			_, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: obj})
			require.NoError(t, err)

			got := &v1alpha1.LVMLogicalVolume{}
			err = cl.Get(ctx, client.ObjectKeyFromObject(obj), got)
			if tc.control && tc.cleanup {
				require.NoError(t, err, "the cleanup the control reached keeps the finalizer")
				require.Equal(t, []string{internal.SdsNodeConfiguratorFinalizer}, got.Finalizers)
				require.Contains(t, got.Status.Reason, "cleanup", "the control reaches the cleanup")
				return
			}
			require.True(t, apierrors.IsNotFound(err), "the LVMLogicalVolume is let go: %v", err)
		})
	}
}

// liveVolumeFixture is a thin LVMLogicalVolume of 1Gi on the node, not being
// deleted, with volume in the cache of the scanner under its name.
func liveVolumeFixture(t *testing.T, size string, volume internal.LVData) (client.Client, *v1alpha1.LVMLogicalVolume, *Reconciler, *mock_utils.MockCommands) {
	t.Helper()
	ctx := context.Background()
	obj := &v1alpha1.LVMLogicalVolume{ObjectMeta: v1.ObjectMeta{Name: "volume"}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "group", ActualLVNameOnTheNode: "lv", Type: internal.Thin, Thin: &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: "pool"}, Size: size}}
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: v1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "own"}}, Status: v1alpha1.LVMVolumeGroupStatus{
		Nodes:      []v1alpha1.LVMVolumeGroupNode{{Name: "own"}},
		ExtentSize: resource.MustParse("4Mi"),
		ThinPools:  []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", ActualSize: resource.MustParse("10Gi"), AllocationLimit: "150%", AvailableSpace: resource.MustParse("10Gi"), Ready: true}},
	}}
	cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{})
	require.NoError(t, cl.Create(ctx, obj))
	require.NoError(t, cl.Create(ctx, group))
	c := cache.New()
	c.StoreVGs([]internal.VGData{{VGName: "vg"}}, bytes.Buffer{})
	volume.LVSize = resource.MustParse("1Gi")
	c.StoreLVs([]internal.LVData{volume}, bytes.Buffer{})
	cmds := mock_utils.NewMockCommands(gomock.NewController(t))
	r := NewReconciler(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), c, cmds, nil, ReconcilerConfig{NodeName: "own", LLVRequeueInterval: time.Second, VolumeGroupScanInterval: time.Second, ThinPools: &thinpoolalloc.Locks{}, PoolFigures: noFigures})
	return cl, obj, r, cmds
}

// A live LVMLogicalVolume whose name on the node is taken by the volume of a
// snapshot does not take the volume: it fails validation, and the agent rechecks
// ownership on the node without modifying the volume. The control, the same volume
// without the tag of a snapshot, is taken: it is the size asked for, and the
// LVMLogicalVolume becomes Created.
func TestLogicalVolumeDoesNotTakeTheVolumeOfASnapshot(t *testing.T) {
	cases := map[string]internal.LVData{"control": plainVolume}
	for name, volume := range snapshotVolumes {
		cases[name] = volume
	}
	t.Logf("validation fixtures: %d", len(cases))
	for name, volume := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cl, obj, r, cmds := liveVolumeFixture(t, "1Gi", volume)
			if name != "control" {
				cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").Return(volume, "lvs", bytes.Buffer{}, nil)
			}

			_, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: obj})
			require.NoError(t, err)

			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(obj), got))
			if name == "control" {
				require.Equal(t, v1alpha1.PhaseCreated, got.Status.Phase)
				return
			}
			require.Equal(t, v1alpha1.PhaseFailed, got.Status.Phase)
			require.Equal(t, "LV lv of VG vg is tagged as belonging to an LVMLogicalVolumeSnapshot", got.Status.Reason)
		})
	}
}

// The cache of the scanner may still show a volume of the LVMLogicalVolume
// where LVM already holds the volume of a snapshot under the same name. The
// extension checks the tags of the volume in the listing it reads under the
// lock of the pool to count the space, and runs no lvextend on the volume of
// a snapshot: the mock fails the test on one. The control, the same listing
// without the tag, extends the volume.
func TestLogicalVolumeExtensionChecksTheTagsListedUnderThePoolLock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		listed internal.LVData
	}{
		{name: "snapshot", listed: snapshotVolumes["known attr"]},
		{name: "control", listed: plainVolume},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cl, obj, r, cmds := liveVolumeFixture(t, "2Gi", plainVolume)
			cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").Return(plainVolume, "lvs", bytes.Buffer{}, nil)
			listed := tc.listed
			listed.LVSize = resource.MustParse("1Gi")
			cmds.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return([]internal.LVData{listed}, "lvs", bytes.Buffer{}, nil)
			if tc.name == "control" {
				extend := cmds.EXPECT().ExtendLV(int64(2<<30), "vg", "lv").Return("lvextend", nil)
				grown := plainVolume
				grown.LVSize = resource.MustParse("2Gi")
				cmds.EXPECT().GetLV(gomock.Any(), "vg", "lv").Return(grown, "lvs", bytes.Buffer{}, nil).After(extend)
			}

			_, err := r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMLogicalVolume]{Object: obj})
			require.NoError(t, err)

			got := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(obj), got))
			if tc.name == "control" {
				require.Equal(t, v1alpha1.PhaseCreated, got.Status.Phase)
				return
			}
			require.NotEqual(t, v1alpha1.PhaseCreated, got.Status.Phase)
			require.Contains(t, got.Status.Reason, "vg/lv")
		})
	}
}

// A clone grows to the requested size with lvextend called straight from the
// creation, past the extension above. The volume it grows is the one LVM
// reports right after the clone; when that volume carries the tag of a
// snapshot, lvextend is not run (the mock fails the test on one). The control
// — a clone without the tag that grows as before — is
// TestReconcileLLVCreateFunc_ClonedVolumeExtendedToRequestedSize.
func TestClonedVolumeGrowthChecksTheTagsOfTheClone(t *testing.T) {
	ctx := context.Background()
	env := newClonedVolumeEnv(ctx, t, "52Mi")
	cloned := internal.LVData{LVName: cloneLVName, VGName: cloneVGActual, LVSize: resource.MustParse("36Mi"), LvTags: managedTag + "," + snapshotNameTag}
	gomock.InOrder(
		env.expectSourceIn(cloneThinPool),
		env.expectPoolListing(),
		env.expectReadSource(utils.LLVTag(cloneSrcName)),
		env.expectClone(),
		env.mockCmds.EXPECT().GetLV(gomock.Any(), cloneVGActual, cloneLVName).Return(cloned, "lvs", bytes.Buffer{}, nil),
	)

	shouldRequeue, err := env.r.reconcileLLVCreateFunc(ctx, env.llv, env.lvg)
	require.Error(t, err)
	require.True(t, shouldRequeue)

	stored := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, env.cl.Get(ctx, client.ObjectKey{Name: cloneLLVName}, stored))
	require.NotEqual(t, v1alpha1.PhaseCreated, stored.Status.Phase)
}
