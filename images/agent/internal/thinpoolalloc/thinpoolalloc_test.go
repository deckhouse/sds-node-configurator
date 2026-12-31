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

package thinpoolalloc

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/ondemand"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type listerFunc func(vgName string) ([]internal.LVData, string, bytes.Buffer, error)

func (f listerFunc) GetVGLogicalVolumes(_ context.Context, vgName string) ([]internal.LVData, string, bytes.Buffer, error) {
	return f(vgName)
}

func testLVG() *v1alpha1.LVMVolumeGroup {
	return &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "lvg"},
		Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg"},
		Status: v1alpha1.LVMVolumeGroupStatus{
			VGUuid:    "original",
			ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", ActualSize: resource.MustParse("1Gi"), AllocationLimit: "100%"}},
		},
	}
}

func listing(allocated string) listerFunc {
	return func(string) ([]internal.LVData, string, bytes.Buffer, error) {
		return []internal.LVData{
			{LVName: "pool", VGName: "vg", VGUuid: "original", LVAttr: "twi-aotz--", LVSize: resource.MustParse("1Gi")},
			{LVName: "lv", VGName: "vg", PoolName: "pool", LVAttr: "Vwi-a-tz--", LVSize: resource.MustParse(allocated)},
			{LVName: "lv", VGName: "other-vg", PoolName: "pool", LVAttr: "Vwi-a-tz--", LVSize: resource.MustParse("1Gi")},
		}, "lvs", bytes.Buffer{}, nil
	}
}

func TestCheckSpaceRefusalIsErrNotEnoughSpace(t *testing.T) {
	err := CheckSpace(context.Background(), logger.NewNop(), listing("800Mi"), testLVG(), "pool", "new", "", resource.MustParse("400Mi"), nil, nil)
	require.ErrorIs(t, err, ErrNotEnoughSpace)
	assert.Equal(t,
		"not enough space: thin pool pool of VG vg has 800Mi allocated out of 1Gi allowed by allocationLimit 100% (pool size 1Gi), 224Mi left, 400Mi requested",
		err.Error())

	assert.NoError(t, CheckSpace(context.Background(), logger.NewNop(), listing("600Mi"), testLVG(), "pool", "new", "", resource.MustParse("400Mi"), nil, nil))
}

func TestCheckSpaceRefusesPartialVGWithReadyPool(t *testing.T) {
	lvg := testLVG()
	lvg.Status.ThinPools[0].Ready = true
	lvg.Status.Phase = v1alpha1.PhaseReady
	partial := listerFunc(func(vg string) ([]internal.LVData, string, bytes.Buffer, error) {
		lvs, cmd, stderr, err := listing("100Mi")(vg)
		lvs[0].VGAttr = "wz-pn-"
		return lvs, cmd, stderr, err
	})
	for _, name := range []string{"new", "lv"} {
		t.Run(name, func(t *testing.T) {
			err := CheckSpace(context.Background(), logger.NewNop(), partial, lvg, "pool", name, "", resource.MustParse("200Mi"), nil, nil)
			require.ErrorContains(t, err, "partial")
			assert.NotErrorIs(t, err, ErrNotEnoughSpace)
		})
	}
	for _, reason := range []string{internal.ReasonScanFailed, internal.ReasonNodeNotDescribed} {
		lvg.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGReady, Status: metav1.ConditionFalse, Reason: reason}}
		err := CheckSpace(context.Background(), logger.NewNop(), listing("100Mi"), lvg, "pool", "lv", "", resource.MustParse("200Mi"), nil, nil)
		require.ErrorContains(t, err, reason)
	}
}

type potentials map[string]int64

func (p potentials) PotentialDataBytes(vgName, poolName, vgUUID string) (int64, bool) {
	v, ok := p[vgName+"/"+poolName]
	return v, ok && vgUUID == "original"
}

func TestOnDemandSnapshotDoesNotAdmitFourGiB(t *testing.T) {
	const gib = 1 << 30
	p := ondemand.Pool{Key: "vg/pool", Filesystem: "fs", DataBytes: 4 * gib, FileBytes: 4 * gib, LimitBytes: 16 * gib, AllocationLimitPercent: 100}
	fs := map[string]ondemand.Filesystem{"fs": {AvailableBytes: 3*gib - 1<<20}}
	used := uint64(0)
	pass := thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{
		{VG: "vg", Pool: "pool"}: {Active: true, Volumes: map[string]thinpoolusage.Volume{"snap": {UsedBytes: &used}}},
	}}
	for _, snapshot := range []bool{false, true} {
		lvs, _, _, _ := listing("5Gi")("vg")
		lvs[0].LVSize = resource.MustParse("4Gi")
		p.AllocatedBytes = 5 * gib
		request := "2Gi"
		if snapshot {
			lvs = append(lvs, internal.LVData{LVName: "snap", VGName: "vg", PoolName: "pool", LVAttr: "Vri-a-tz-k", LVSize: resource.MustParse("5Gi")})
			// Even an earlier pass charging the full size cannot promise missing disk space.
			p.AllocatedBytes += 5 * gib
			request = "4Gi"
		}
		list := listerFunc(func(string) ([]internal.LVData, string, bytes.Buffer, error) { return lvs, "lvs", bytes.Buffer{}, nil })
		size := ondemand.Plan([]ondemand.Pool{p}, fs)[p.Key].PotentialDataBytes
		err := CheckSpace(t.Context(), logger.NewNop(), list, testLVG(), "pool", "new", "", resource.MustParse(request), MeasuredCharge(pass), potentials{p.Key: size})
		require.ErrorIs(t, err, ErrNotEnoughSpace)
	}
}

func TestCheckSpaceIgnoresSavedPotentialDuringRestart(t *testing.T) {
	group := testLVG()
	group.Status.ThinPools[0].PotentialSize = resource.MustParse("2Gi")
	group.Status.ThinPools[0].AvailableSpace = resource.MustParse("1248Mi")
	locks := &Locks{}
	locks.SetPotentialSource(&ondemand.Grower{})
	err := CheckSpace(t.Context(), logger.NewNop(), listing("800Mi"), group, "pool", "new", "", resource.MustParse("400Mi"), nil, locks)
	require.ErrorIs(t, err, ErrNotEnoughSpace)
}

func TestCheckSpaceRejectsReplacedVGCapacity(t *testing.T) {
	for _, uuid := range []string{"replacement", ""} {
		list := listerFunc(func(vg string) ([]internal.LVData, string, bytes.Buffer, error) {
			rows, cmd, stderr, err := listing("800Mi")(vg)
			rows[0].VGUuid = uuid
			return rows, cmd, stderr, err
		})
		group := testLVG()
		check := func() error {
			return CheckSpace(t.Context(), logger.NewNop(), list, group, "pool", "new", "", resource.MustParse("400Mi"), nil, potentials{"vg/pool": 2 << 30})
		}
		require.ErrorIs(t, check(), ErrNotEnoughSpace, "stale group status")
		group.Status.VGUuid = uuid
		require.ErrorIs(t, check(), ErrNotEnoughSpace, "stale grower")
	}
}

func TestCheckSpaceUsesThePotentialSizeOfAnOnDemandPool(t *testing.T) {
	locks := &Locks{}
	assert.Error(t, CheckSpace(context.Background(), logger.NewNop(), listing("800Mi"), testLVG(), "pool", "new", "", resource.MustParse("400Mi"), nil, locks),
		"no source registered: the current size")

	locks.SetPotentialSource(potentials{"vg/pool": 2 << 30})
	assert.NoError(t, CheckSpace(context.Background(), logger.NewNop(), listing("800Mi"), testLVG(), "pool", "new", "", resource.MustParse("400Mi"), nil, locks))
	err := CheckSpace(context.Background(), logger.NewNop(), listing("800Mi"), testLVG(), "pool", "new", "", resource.MustParse("1300Mi"), nil, locks)
	require.ErrorIs(t, err, ErrNotEnoughSpace, "the potential size is a limit too")

	locks.SetPotentialSource(potentials{"vg/pool": 512 << 20})
	assert.NoError(t, CheckSpace(context.Background(), logger.NewNop(), listing("600Mi"), testLVG(), "pool", "new", "", resource.MustParse("400Mi"), nil, locks),
		"a potential below the current size does not shrink the limit")

	var none *Locks
	_, ok := none.PotentialDataBytes("vg", "pool", "original")
	assert.False(t, ok)
}

func TestCheckSpaceFailuresOtherThanSpaceAreNotErrNotEnoughSpace(t *testing.T) {
	failing := listerFunc(func(string) ([]internal.LVData, string, bytes.Buffer, error) {
		return nil, "lvs", bytes.Buffer{}, errors.New("exit status 5")
	})
	err := CheckSpace(context.Background(), logger.NewNop(), failing, testLVG(), "pool", "new", "", resource.MustParse("400Mi"), nil, nil)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrNotEnoughSpace)

	unlisted := listerFunc(func(string) ([]internal.LVData, string, bytes.Buffer, error) {
		t.Fatal("lvs ran for a pool the LVMVolumeGroup does not have")
		return nil, "", bytes.Buffer{}, nil
	})
	err = CheckSpace(context.Background(), logger.NewNop(), unlisted, testLVG(), "missing", "new", "", resource.MustParse("400Mi"), nil, nil)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrNotEnoughSpace)
}

func TestLocksSerializeOnePoolOnly(t *testing.T) {
	ctx := context.Background()
	var locks Locks

	unlock, err := locks.Lock(ctx, "vg", "pool")
	require.NoError(t, err)

	other, err := locks.Lock(ctx, "vg", "other-pool")
	require.NoError(t, err)
	other()

	acquired := make(chan func(), 1)
	go func() {
		next, err := locks.Lock(ctx, "vg", "pool")
		assert.NoError(t, err)
		acquired <- next
	}()
	require.Eventually(t, func() bool { return locks.Refs("vg", "pool") == 2 }, 5*time.Second, time.Millisecond)
	select {
	case <-acquired:
		t.Fatal("the pool was locked twice")
	default:
	}

	unlock()
	unlock()
	select {
	case next := <-acquired:
		next()
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter did not get the released pool")
	}
	assert.Zero(t, locks.Len())
}

func TestLockGivesUpAfterLockWait(t *testing.T) {
	ctx := context.Background()
	var locks Locks

	unlock, err := locks.Lock(ctx, "vg", "pool")
	require.NoError(t, err)

	started := time.Now()
	_, err = locks.Lock(ctx, "vg", "pool")
	require.ErrorIs(t, err, ErrBusy)
	assert.GreaterOrEqual(t, time.Since(started), LockWait)
	assert.Equal(t, 1, locks.Refs("vg", "pool"))

	unlock()
	assert.Zero(t, locks.Len())
}

func TestCheckSpaceChargesWriteProtectedVolumesAtTheirMeasuredSize(t *testing.T) {
	used := uint64(100 << 20)
	snapshot := internal.LVData{LVName: "snap", LVUuid: "snap-uuid", VGName: "vg", PoolName: "pool", LVAttr: "Vri-a-tz-k", LVSize: resource.MustParse("800Mi")}
	pass := thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{
		{VG: "vg", Pool: "pool"}: {Active: true, Volumes: map[string]thinpoolusage.Volume{"snap": {LV: snapshot, UsedBytes: &used}}},
	}}
	lister := listerFunc(func(string) ([]internal.LVData, string, bytes.Buffer, error) {
		return []internal.LVData{
			{LVName: "pool", VGName: "vg", LVAttr: "twi-aotz--", LVSize: resource.MustParse("1Gi")},
			snapshot,
		}, "lvs", bytes.Buffer{}, nil
	})

	err := CheckSpace(context.Background(), logger.NewNop(), lister, testLVG(), "pool", "new", "", resource.MustParse("400Mi"), nil, nil)
	require.ErrorIs(t, err, ErrNotEnoughSpace)

	assert.NoError(t, CheckSpace(context.Background(), logger.NewNop(), lister, testLVG(), "pool", "new", "", resource.MustParse("400Mi"), MeasuredCharge(pass), nil))
	assert.ErrorIs(t, CheckSpace(context.Background(), logger.NewNop(), lister, testLVG(), "pool", "new", "", resource.MustParse("400Mi"), MeasuredCharge(thinpoolusage.Pass{}), nil), ErrNotEnoughSpace)
}

// It was free of unfinished commands when the wait began.
func TestLock_RefusesAfterThePreviousHolderLeftACommandRunning(t *testing.T) {
	const vgName = "locks-pending-vg"
	locks := &Locks{}
	unlock, err := locks.Lock(context.Background(), vgName, "pool")
	require.NoError(t, err)

	got := make(chan error, 1)
	go func() {
		_, err := locks.Lock(context.Background(), vgName, "pool")
		got <- err
	}()
	finish, confirm := utils.AbandonLVMChangeForTest("lvcreate", vgName)
	defer func() { finish(); confirm() }()
	unlock()

	require.ErrorIs(t, <-got, utils.ErrLVMChangePending)
	assert.Zero(t, locks.Len(), "the lock is let go")
}
