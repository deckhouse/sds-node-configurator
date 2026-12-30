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
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type listerFunc func(vgName string) ([]internal.LVData, string, bytes.Buffer, error)

func (f listerFunc) GetVGLVs(vgName string) ([]internal.LVData, string, bytes.Buffer, error) {
	return f(vgName)
}

func testLVG() *v1alpha1.LVMVolumeGroup {
	return &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "lvg"},
		Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "vg"},
		Status: v1alpha1.LVMVolumeGroupStatus{
			ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", ActualSize: resource.MustParse("1Gi"), AllocationLimit: "100%"}},
		},
	}
}

func listing(allocated string) listerFunc {
	return func(string) ([]internal.LVData, string, bytes.Buffer, error) {
		return []internal.LVData{
			{LVName: "pool", VGName: "vg", LVAttr: "twi-aotz--", LVSize: resource.MustParse("1Gi")},
			{LVName: "lv", VGName: "vg", PoolName: "pool", LVAttr: "Vwi-a-tz--", LVSize: resource.MustParse(allocated)},
			{LVName: "lv", VGName: "other-vg", PoolName: "pool", LVAttr: "Vwi-a-tz--", LVSize: resource.MustParse("1Gi")},
		}, "lvs", bytes.Buffer{}, nil
	}
}

func TestCheckSpaceRefusalIsErrNotEnoughSpace(t *testing.T) {
	err := CheckSpace(logger.NewNop(), listing("800Mi"), nil, testLVG(), "pool", "new", "", resource.MustParse("400Mi"))
	require.ErrorIs(t, err, ErrNotEnoughSpace)
	assert.Equal(t,
		"not enough space: thin pool pool of VG vg has 800Mi allocated out of 1Gi allowed by allocationLimit 100% (pool size 1Gi), 224Mi left, 400Mi requested",
		err.Error())

	assert.NoError(t, CheckSpace(logger.NewNop(), listing("600Mi"), nil, testLVG(), "pool", "new", "", resource.MustParse("400Mi")))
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
			err := CheckSpace(logger.NewNop(), partial, nil, lvg, "pool", name, "", resource.MustParse("200Mi"))
			require.ErrorContains(t, err, "partial")
			assert.NotErrorIs(t, err, ErrNotEnoughSpace)
		})
	}
	for _, reason := range []string{internal.ReasonScanFailed, internal.ReasonNodeNotDescribed} {
		lvg.Status.Conditions = []metav1.Condition{{Type: internal.TypeVGReady, Status: metav1.ConditionFalse, Reason: reason}}
		err := CheckSpace(logger.NewNop(), listing("100Mi"), nil, lvg, "pool", "lv", "", resource.MustParse("200Mi"))
		require.ErrorContains(t, err, reason)
	}
}

type potentials map[string]int64

func (p potentials) PotentialDataBytes(vgName, poolName string) (int64, bool) {
	v, ok := p[vgName+"/"+poolName]
	return v, ok
}

func TestCheckSpaceUsesThePotentialSizeOfAnOnDemandPool(t *testing.T) {
	locks := &Locks{}
	assert.Error(t, CheckSpace(logger.NewNop(), listing("800Mi"), locks, testLVG(), "pool", "new", "", resource.MustParse("400Mi")),
		"no source registered: the current size")

	locks.SetPotentialSource(potentials{"vg/pool": 2 << 30})
	assert.NoError(t, CheckSpace(logger.NewNop(), listing("800Mi"), locks, testLVG(), "pool", "new", "", resource.MustParse("400Mi")))
	err := CheckSpace(logger.NewNop(), listing("800Mi"), locks, testLVG(), "pool", "new", "", resource.MustParse("1300Mi"))
	require.ErrorIs(t, err, ErrNotEnoughSpace, "the potential size is a limit too")

	locks.SetPotentialSource(potentials{"vg/pool": 512 << 20})
	assert.NoError(t, CheckSpace(logger.NewNop(), listing("600Mi"), locks, testLVG(), "pool", "new", "", resource.MustParse("400Mi")),
		"a potential below the current size does not shrink the limit")

	var none *Locks
	_, ok := none.PotentialDataBytes("vg", "pool")
	assert.False(t, ok)
}

func TestCheckSpaceFailuresOtherThanSpaceAreNotErrNotEnoughSpace(t *testing.T) {
	failing := listerFunc(func(string) ([]internal.LVData, string, bytes.Buffer, error) {
		return nil, "lvs", bytes.Buffer{}, errors.New("exit status 5")
	})
	err := CheckSpace(logger.NewNop(), failing, nil, testLVG(), "pool", "new", "", resource.MustParse("400Mi"))
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrNotEnoughSpace)

	unlisted := listerFunc(func(string) ([]internal.LVData, string, bytes.Buffer, error) {
		t.Fatal("lvs ran for a pool the LVMVolumeGroup does not have")
		return nil, "", bytes.Buffer{}, nil
	})
	err = CheckSpace(logger.NewNop(), unlisted, nil, testLVG(), "missing", "new", "", resource.MustParse("400Mi"))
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
