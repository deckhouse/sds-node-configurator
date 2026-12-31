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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// createdThinPool is a pool of 1 GiB as lvcreate lists it, with 4 MiB of
// metadata: more than the 2 MiB 1 GiB at 64 KiB and 150% need, so its
// creation takes no metadata step.
func createdThinPool(vg, name string) []internal.LVData {
	pool := thinPoolLV(vg, name, "")
	pool.MetadataLv = "[" + name + "_tmeta]"
	return []internal.LVData{pool, {VGName: vg, LVName: "[" + name + "_tmeta]", LVSize: resource.MustParse("4Mi")}}
}

// A failed command must not prevent a later pool from using the observed space.
func TestCreateThinPoolsGoesOnAfterAFailure(t *testing.T) {
	r, mc, lvg, vg, _ := creationBudgetFixture(t, 10<<30, 10<<30, 0)
	lvg.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "too-big", Size: "8Gi"}, {Name: "fits", Size: "1Gi"}}
	ctx := context.Background()
	require.NoError(t, r.cl.Create(ctx, lvg))
	gomock.InOrder(
		mc.EXPECT().CreateThinPool(gomock.Any(), "too-big", "vg", gomock.Any(), int64(8<<30)).Return("lvcreate", errors.New("command refused")),
		mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(nil, "lvs", bytes.Buffer{}, nil),
		mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil),
		mc.EXPECT().CreateThinPool(gomock.Any(), "fits", "vg", gomock.Any(), int64(1<<30)).Return("lvcreate", nil),
		mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(createdThinPool("vg", "fits"), "lvs", bytes.Buffer{}, nil),
		mc.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil),
	)
	unplaced, failed, err := r.createThinPools(ctx, lvg, vg, resource.MustParse("4Mi"))
	require.NoError(t, err)
	assert.Empty(t, unplaced)
	assert.Contains(t, failed, "too-big")
	assert.Contains(t, failed, "command refused")
	assert.NotContains(t, failed, "fits")
}

func TestCreateThinPoolsReportsNothingWhenAllAreCreated(t *testing.T) {
	for _, size := range []string{"1Gi", "100%"} {
		t.Run(size, func(t *testing.T) {
			r, mc, lvg, vg, _ := creationBudgetFixture(t, 10<<30, 10<<30, 0)
			lvg.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: size}}
			ctx := context.Background()
			require.NoError(t, r.cl.Create(ctx, lvg))
			l := newLVMState(t, vg, 10<<30, nil)
			l.expect(mc)
			unplaced, failed, err := r.createThinPools(ctx, lvg, vg, resource.MustParse("4Mi"))
			require.NoError(t, err)
			assert.Empty(t, unplaced)
			assert.Empty(t, failed)
			assert.True(t, l.created["a"])
		})
	}
}

func TestCreateThinPoolsStopsOnASizeItCannotRead(t *testing.T) {
	r, _, lvg, vg, _ := creationBudgetFixture(t, 10<<30, 10<<30, 0)
	lvg.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "bad", Size: "lots"}, {Name: "later", Size: "1Gi"}}
	_, _, err := r.createThinPools(context.Background(), lvg, vg, resource.MustParse("4Mi"))
	assert.Error(t, err)
}

// The failed second command leaves less free space and changes the extent.
// The third pool is planned from what the read after the failure shows: it
// fits that free space, and its size is aligned to that extent.
func TestPoolCreationContinuesWithObservedBudgetAfterFailure(t *testing.T) {
	for _, path := range []string{"create", "update"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			r, mc, group, vg, _ := creationBudgetFixture(t, 10<<30, 10<<30, 0)
			group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "first", Size: "1Gi"}, {Name: "failed", Size: "1Gi"}, {Name: "third", Size: "1025Mi"}, {Name: "also-failed", Size: "1Gi"}, {Name: "unplaced", Size: "9Gi"}}
			require.NoError(t, r.cl.Create(ctx, group))
			var lvs []internal.LVData
			creates, reads := 0, 0
			mc.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
				reads++
				return lvs, "lvs", bytes.Buffer{}, nil
			})
			mc.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
				return []internal.VGData{vg}, "vgs", bytes.Buffer{}, nil
			})
			mc.EXPECT().LVChangeAddTag(gomock.Any(), "vg", gomock.Any(), declaredThinPoolTag(group.Name)).AnyTimes().Return("tag", nil)
			mc.EXPECT().CreateThinPool(gomock.Any(), gomock.Any(), "vg", gomock.Any(), gomock.Any()).Times(4).DoAndReturn(func(_ context.Context, name, _, _ string, data int64) (string, error) {
				creates++
				switch name {
				case "first":
					require.Equal(t, 1, creates)
					lvs = append(lvs, createdThinPool("vg", name)...)
				case "failed":
					require.Equal(t, 2, creates)
					vg.VGExtentSize = resource.MustParse("8Mi")
					// Enough for the data of third at the new extent.
					vg.VGFree = resource.MustParse("1040Mi")
					lvs = append(lvs, internal.LVData{VGName: "vg", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("128Mi")})
					return "lvcreate", errors.New("second command refused")
				case "third":
					require.Equal(t, 3, creates)
					require.GreaterOrEqual(t, reads, 2, "the failed command must be observed")
					require.Equal(t, int64(1032<<20), data, "use the observed extent")
					lvs = append(lvs, createdThinPool("vg", name)...)
					vg.VGFree = resource.MustParse("2Gi")
				case "also-failed":
					require.Equal(t, 4, creates)
					return "lvcreate", errors.New("fourth command refused")
				default:
					t.Fatalf("unexpected creation of %s", name)
				}
				return "lvcreate", nil
			})
			devices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Size: resource.MustParse("10Gi"), Path: "/dev/example", Consumable: true}}}
			if path == "create" {
				initial := vg
				mc.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/example"}}, "pvs", bytes.Buffer{}, nil)
				mc.EXPECT().CreateVGLocal("vg", group.Name, []string{"/dev/example"}).Return("vgcreate", nil)
				mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/example"}).Return("udev", nil)
				mc.EXPECT().GetVG("vg").Return(initial, "vgs", bytes.Buffer{}, nil)
				retry, _ := r.reconcileLVGCreateFunc(ctx, group, devices)
				require.Positive(t, retry)
			} else {
				vg.VGTags = declaredThinPoolTag(group.Name)
				r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
				retry, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
				require.NoError(t, err)
				require.Positive(t, retry)
			}
			condition := appliedCondition(t, group)
			require.Equal(t, "False", string(condition.Status))
			wantReason := internal.ReasonThinPoolCreationFailed
			if path == "update" {
				wantReason = internal.ReasonThinPoolReconcileFailed
			}
			require.Equal(t, wantReason, condition.Reason)
			require.Contains(t, condition.Message, "failed")
			require.Contains(t, condition.Message, "second command refused")
			require.Contains(t, condition.Message, "also-failed")
			require.Contains(t, condition.Message, "fourth command refused")
			require.Contains(t, condition.Message, "unplaced")
			require.Equal(t, 4, creates)
		})
	}
}
