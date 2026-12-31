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
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// A creation command that fails creates nothing and names its pool in the
// condition; one that did not finish, past its deadline or behind an earlier
// lvcreate of the same pool that still owns the key, is no failure: the pass
// is retried without a condition.
func TestFailedCreationReportsConfigurationCondition(t *testing.T) {
	for _, command := range []struct {
		name     string
		err      error
		reported bool
	}{
		{"failed", errors.New("creation unavailable"), true},
		{"key_busy", fmt.Errorf("unable to create thin pool: %w: lvcreate:vg/alpha started 31s ago", utils.ErrCommandStillRunning), false},
		{"deadline", fmt.Errorf("unable to create thin pool: unable to run cmd: lvcreate, err: %w", context.DeadlineExceeded), false},
	} {
		for _, path := range []string{"create", "update"} {
			t.Run(command.name+"/"+path, func(t *testing.T) {
				ctx := context.Background()
				r, _, group, vg, _ := creationBudgetFixture(t, 10<<30, 10<<30, 0)
				mc := mock_utils.NewMockCommands(gomock.NewController(t))
				r.commands = mc
				group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "alpha", Size: "1Gi"}}
				require.NoError(t, r.cl.Create(ctx, group))
				mc.EXPECT().CreateThinPool(gomock.Any(), "alpha", "vg", gomock.Any(), int64(1<<30)).Return("lvcreate", command.err).Times(1)
				if command.reported {
					// What the failed command left is read before the pool
					// is reported.
					mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(nil, "lvs", bytes.Buffer{}, nil)
					mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
				}
				if path == "create" {
					mc.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/example"}}, "pvs", bytes.Buffer{}, nil)
					mc.EXPECT().CreateVGLocal("vg", group.Name, []string{"/dev/example"}).Return("vgcreate", nil)
					mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/example"}).Return("udev", nil)
					mc.EXPECT().GetVG("vg").Return(vg, "vgs", bytes.Buffer{}, nil)
					devices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Size: resource.MustParse("10Gi"), Path: "/dev/example", Consumable: true}}}
					retry, err := r.reconcileLVGCreateFunc(ctx, group, devices)
					require.Positive(t, retry)
					if !command.reported {
						require.NoError(t, err, "a creation that did not finish is not a failure")
					}
				} else {
					vg.VGTags = declaredThinPoolTag(group.Name)
					mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
					mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(nil, "lvs", bytes.Buffer{}, nil)
					r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
					retry, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
					require.NoError(t, err)
					require.Positive(t, retry)
				}
				if !command.reported {
					for _, c := range group.Status.Conditions {
						if c.Type == internal.TypeVGConfigurationApplied {
							require.NotContains(t, []string{internal.ReasonThinPoolCreationFailed, internal.ReasonThinPoolReconcileFailed}, c.Reason, "a creation that did not finish must leave no failure: %s", c.Message)
						}
					}
					return
				}
				condition := appliedCondition(t, group)
				require.Equal(t, "False", string(condition.Status))
				require.Contains(t, condition.Message, "unable to create thin-pool alpha")
				require.Contains(t, condition.Message, "creation unavailable")
			})
		}
	}
}

// Creating a pool must not write provisional rows of status.thinPools, not
// even try to, through either client of the reconciler: r.cl, which publishes
// the pools, or r.lvgCl, which writes the conditions. The update path of a
// group already applied writes its condition Updating through r.lvgCl before
// creating the pool; that write is expected and allowed. The condition Updating is written before the pool is
// created: written after, it would leave a pool created that the condition
// never announced if its write failed.
func TestCreatedThinPoolHasNoStatusWrite(t *testing.T) {
	for _, path := range []string{"create", "update"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			r, _, group, vg, _ := creationBudgetFixture(t, 8<<40, 8<<40, 0)
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			r.commands = mc
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti"}}
			group.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionTrue, Reason: internal.ReasonApplied}}
			require.NoError(t, r.cl.Create(ctx, group))
			// The writes of r.cl fail, so the stored status alone cannot show
			// an attempt whose error was ignored; the counter does.
			rowWrites := 0
			base := r.cl
			r.cl = poolRowWriteCounter{Client: &failingGroupStatus{Client: base, group: group.Name, err: errors.New("status unavailable")}, attempts: &rowWrites}
			reasons := &[]string{}
			r.lvgCl = repository.NewLVGClient(appliedReasons{Client: poolRowWriteCounter{Client: base, attempts: &rowWrites}, reasons: reasons}, base, logger.NewNop(), r.metrics, r.cfg.NodeName, ReconcilerName, nil)
			l := newLVMState(t, vg, 8<<40, nil)
			l.lvmChunk = 512 << 10
			l.hook = func(command, _ string) {
				if command == "create" && path == "update" {
					require.Contains(t, *reasons, internal.ReasonUpdating, "the update path writes its condition before it creates the pool")
				}
			}
			l.expect(mc)
			if path == "create" {
				_, failed, err := r.createThinPools(ctx, group, vg, resource.MustParse("4Mi"))
				require.NoError(t, err)
				require.Empty(t, failed)
			} else {
				require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, nil))
				require.Contains(t, *reasons, internal.ReasonUpdating, "the update path writes its condition through r.lvgCl")
			}
			require.Zero(t, rowWrites, "creating a pool must not attempt to write rows of status.thinPools")
			var fresh v1alpha1.LVMVolumeGroup
			require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(group), &fresh))
			require.Empty(t, fresh.Status.ThinPools)
		})
	}
}

// poolRowWriteCounter counts the attempts to write an LVMVolumeGroup status
// whose status.thinPools differ from the stored ones, through Status() or
// SubResource("status"), whatever the wrapped writer answers. Other status
// writes, of the conditions among them, are not counted. The stored rows are
// read through the wrapped client before each write. An update is judged by
// the object it sends; a patch by what its body would make of the stored
// object, as the rows it sets may be in the body alone. A patch of a type
// other than a merge patch is counted whatever it holds.
type poolRowWriteCounter struct {
	client.Client
	attempts *int
}

func (c poolRowWriteCounter) Status() client.SubResourceWriter {
	return poolRowWriter{SubResourceWriter: c.Client.Status(), owner: c}
}

func (c poolRowWriteCounter) SubResource(subResource string) client.SubResourceClient {
	inner := c.Client.SubResource(subResource)
	if subResource != "status" {
		return inner
	}
	return poolRowStatusClient{SubResourceReader: inner, poolRowWriter: poolRowWriter{SubResourceWriter: c.Client.Status(), owner: c}}
}

type poolRowStatusClient struct {
	client.SubResourceReader
	poolRowWriter
}

type poolRowWriter struct {
	client.SubResourceWriter
	owner poolRowWriteCounter
}

func (w poolRowWriter) count(ctx context.Context, obj client.Object) {
	group, ok := obj.(*v1alpha1.LVMVolumeGroup)
	if !ok {
		return
	}
	var stored v1alpha1.LVMVolumeGroup
	if err := w.owner.Get(ctx, client.ObjectKeyFromObject(group), &stored); err != nil || !equality.Semantic.DeepEqual(stored.Status.ThinPools, group.Status.ThinPools) {
		*w.owner.attempts++
	}
}

func (w poolRowWriter) Create(ctx context.Context, obj, subResource client.Object, opts ...client.SubResourceCreateOption) error {
	if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok {
		*w.owner.attempts++
	}
	return w.SubResourceWriter.Create(ctx, obj, subResource, opts...)
}

func (w poolRowWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	w.count(ctx, obj)
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func (w poolRowWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if _, ok := obj.(*v1alpha1.LVMVolumeGroup); ok && w.patchChangesRows(ctx, obj, patch) {
		*w.owner.attempts++
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

// patchChangesRows tells whether patch, applied to the stored object, changes
// its status.thinPools. Whatever it cannot judge counts as a change.
func (w poolRowWriter) patchChangesRows(ctx context.Context, obj client.Object, patch client.Patch) bool {
	if patch.Type() != types.MergePatchType && patch.Type() != types.StrategicMergePatchType {
		return true
	}
	var stored v1alpha1.LVMVolumeGroup
	if err := w.owner.Get(ctx, client.ObjectKeyFromObject(obj), &stored); err != nil {
		return true
	}
	body, err := patch.Data(obj)
	if err != nil {
		return true
	}
	original, err := json.Marshal(&stored)
	if err != nil {
		return true
	}
	patched, err := strategicpatch.StrategicMergePatch(original, body, &v1alpha1.LVMVolumeGroup{})
	if err != nil {
		return true
	}
	var result v1alpha1.LVMVolumeGroup
	if err := json.Unmarshal(patched, &result); err != nil {
		return true
	}
	return !equality.Semantic.DeepEqual(stored.Status.ThinPools, result.Status.ThinPools)
}

// A pool is created with its size aligned to the extent, as the check of its
// room aligns it: a size off the extent grid is not handed to LVM as it is.
func TestPendingPoolIsCreatedWithItsAlignedSize(t *testing.T) {
	const requested, aligned = int64(1025 << 20), int64(1028 << 20)
	for _, path := range []string{"create", "update"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			r, _, group, vg, _ := creationBudgetFixture(t, 8<<40, 8<<40, 0)
			mc := mock_utils.NewMockCommands(gomock.NewController(t))
			mc.EXPECT().LVChangeAddTag(gomock.Any(), "vg", "pool", declaredThinPoolTag(group.Name)).AnyTimes().Return("tag", nil)
			r.commands = mc
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1025Mi"}}
			require.NoError(t, r.cl.Create(ctx, group))
			l := newLVMState(t, vg, 8<<40, nil)
			l.expect(mc)
			if path == "create" {
				_, failed, err := r.createThinPools(ctx, group, vg, resource.MustParse("4Mi"))
				require.NoError(t, err)
				require.Empty(t, failed)
			} else {
				require.NoError(t, r.reconcileThinPoolsIfNeeded(ctx, group, vg, nil))
			}
			require.Equal(t, []int64{aligned}, l.createSizes["pool"], "the pool is created with the aligned size, not %d", requested)
		})
	}
}

// A legacy spec may name a pool twice. An entry whose data do not fit is named
// with the room its data need; the entry whose data fit creates the pool at
// its own size.
func TestDuplicatePendingEntriesAreCreatedAtTheSizeOfTheEntryThatFits(t *testing.T) {
	ctx := context.Background()
	r, _, group, vg, _ := creationBudgetFixture(t, 8<<40, 101<<30, 0)
	commands := mock_utils.NewMockCommands(gomock.NewController(t))
	r.commands = commands
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti", AllocationLimit: "150%"}, {Name: "pool", Size: "100Gi", AllocationLimit: "150%"}}
	require.NoError(t, r.cl.Create(ctx, group))
	l := newLVMState(t, vg, 101<<30, nil)
	l.expect(commands)
	// The 1Ti entry does not fit and waits for the group to grow; the pass
	// reports it so, and nothing else.
	err := r.reconcileThinPoolsIfNeeded(ctx, group, vg, nil)
	var deferral *thinPoolGrowthDeferred
	require.ErrorAs(t, err, &deferral)
	require.Empty(t, deferral.message)
	require.Equal(t, "thin pool pool is not created yet: it needs 1099511627776, the Volume Group has 108447924224 free for it; the thin pools of the group share free space in the order of spec.thinPools, and the metadata the others need now is held back; give the Volume Group more space", deferral.unplaced)
	require.Equal(t, []int64{100 << 30}, l.createSizes["pool"], "the entry that fits creates the pool at its size")
}
