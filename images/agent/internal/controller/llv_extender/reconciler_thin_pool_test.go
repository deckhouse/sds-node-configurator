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

package llv_extender

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const (
	poolVG    = "pool-vg"
	poolName  = "pool"
	poolLVG   = "pool-lvg"
	otherPool = "other-pool"
)

type fakePool struct {
	mu      sync.Mutex
	lvs     map[string]internal.LVData
	listErr error
	extends int
}

func (p *fakePool) put(name, pool string, size int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	attr := "Vwi-a-tz--"
	if pool == "" {
		attr = "-wi-a-----"
	}
	p.lvs[name] = internal.LVData{LVName: name, VGName: poolVG, PoolName: pool, LVAttr: attr, LVSize: *resource.NewQuantity(size, resource.BinarySI), LvTags: utils.LLVTag(name)}
}

func (p *fakePool) get(name string) internal.LVData {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.lvs[name]
}

func (p *fakePool) size(name string) int64 {
	lv := p.get(name)
	return lv.LVSize.Value()
}

func (p *fakePool) allocated(pool string) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()

	var sum int64
	for _, lv := range p.lvs {
		if lv.PoolName == pool {
			sum += lv.LVSize.Value()
		}
	}
	return sum
}

func (p *fakePool) extendCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.extends
}

type thinPoolEnv struct {
	r     *Reconciler
	cl    client.Client
	locks *thinpoolalloc.Locks
	pool  *fakePool
	lvg   *v1alpha1.LVMVolumeGroup
}

func newThinPoolEnv(t *testing.T) *thinPoolEnv {
	t.Helper()

	ctrl := gomock.NewController(t)
	mockCmds := mock_utils.NewMockCommands(ctrl)
	locks := &thinpoolalloc.Locks{}
	cl := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{}, &v1alpha1.LVMVolumeGroup{})
	r := NewReconciler(cl, cl, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), mockCmds, nil, ReconcilerConfig{NodeName: testNodeName, ThinPools: locks, PoolFigures: noFigures}).(*Reconciler)

	pool := &fakePool{lvs: map[string]internal.LVData{}}
	pool.lvs[poolName] = internal.LVData{LVName: poolName, VGName: poolVG, LVAttr: "twi-aotz--", LVSize: resource.MustParse("1Gi")}
	pool.lvs[otherPool] = internal.LVData{LVName: otherPool, VGName: poolVG, LVAttr: "twi-aotz--", LVSize: resource.MustParse("10Gi")}

	mockCmds.EXPECT().GetVGLogicalVolumes(gomock.Any(), poolVG).DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		if pool.listErr != nil {
			return nil, "lvs", bytes.Buffer{}, pool.listErr
		}
		lvs := make([]internal.LVData, 0, len(pool.lvs))
		for _, lv := range pool.lvs {
			lvs = append(lvs, lv)
		}
		return lvs, "lvs", bytes.Buffer{}, nil
	}).AnyTimes()
	mockCmds.EXPECT().ExtendLV(gomock.Any(), poolVG, gomock.Any()).DoAndReturn(func(size int64, _, lvName string) (string, error) {
		pool.mu.Lock()
		defer pool.mu.Unlock()
		lv := pool.lvs[lvName]
		lv.LVSize = *resource.NewQuantity(size, resource.BinarySI)
		pool.lvs[lvName] = lv
		pool.extends++
		return "lvextend", nil
	}).AnyTimes()
	mockCmds.EXPECT().GetLV(gomock.Any(), poolVG, gomock.Any()).DoAndReturn(func(_ context.Context, _, lvName string) (internal.LVData, string, bytes.Buffer, error) {
		return pool.get(lvName), "lvs", bytes.Buffer{}, nil
	}).AnyTimes()

	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: poolLVG},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: poolVG,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: testNodeName},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{
			Phase:      internal.PhaseReady,
			ExtentSize: resource.MustParse("4Mi"),
			VGSize:     resource.MustParse("100Gi"),
			VGFree:     resource.MustParse("50Gi"),
			ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{
				{Name: poolName, Ready: true, ActualSize: resource.MustParse("1Gi"), AllocationLimit: "100%", AllocatedSize: resource.MustParse("400Mi"), AvailableSpace: resource.MustParse("624Mi")},
				{Name: otherPool, Ready: true, ActualSize: resource.MustParse("10Gi"), AllocationLimit: "100%", AvailableSpace: resource.MustParse("10Gi")},
			},
		},
	}
	require.NoError(t, cl.Create(context.Background(), lvg))

	return &thinPoolEnv{r: r, cl: cl, locks: locks, pool: pool, lvg: lvg}
}

func (e *thinPoolEnv) addLLV(t *testing.T, name, lvType, pool, size string, lvSize int64) {
	t.Helper()

	e.addLLVWithStatus(t, name, lvType, pool, size, lvSize, true)
}

// addLLVWithStatus adds the volume as addLLV does; without withStatus the
// LVMLogicalVolume has no status, as one a user creates over an LV that
// already exists has until the agent writes it.
func (e *thinPoolEnv) addLLVWithStatus(t *testing.T, name, lvType, pool, size string, lvSize int64, withStatus bool) {
	t.Helper()

	ctx := context.Background()
	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.LVMLogicalVolumeSpec{
			LVMVolumeGroupName:    poolLVG,
			ActualLVNameOnTheNode: name,
			Type:                  lvType,
			Size:                  size,
		},
	}
	if pool != "" {
		llv.Spec.Thin = &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: pool}
	}
	require.NoError(t, e.cl.Create(ctx, llv))
	if withStatus {
		llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, ActualSize: *resource.NewQuantity(lvSize, resource.BinarySI)}
		require.NoError(t, e.cl.Status().Update(ctx, llv))
	}

	e.pool.put(name, pool, lvSize)
	cached := make([]internal.LVData, 0)
	e.pool.mu.Lock()
	for _, lv := range e.pool.lvs {
		cached = append(cached, lv)
	}
	e.pool.mu.Unlock()
	e.r.sdsCache.StoreLVs(cached, bytes.Buffer{})
}

func (e *thinPoolEnv) llv(t *testing.T, name string) *v1alpha1.LVMLogicalVolume {
	t.Helper()

	llv := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, e.cl.Get(context.Background(), client.ObjectKey{Name: name}, llv))
	return llv
}

func TestLLVExtenderWaitsForThePoolLockAndCountsWhatItsHolderAllocated(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	env.pool.put("held-lv", poolName, bytesOf("300Mi"))

	unlock, err := env.locks.Lock(ctx, poolVG, poolName)
	require.NoError(t, err)

	done := make(chan bool, 1)
	go func() {
		done <- env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy())
	}()

	require.Eventually(t, func() bool {
		return env.locks.Refs(poolVG, poolName) == 2
	}, 5*time.Second, time.Millisecond, "the extension did not wait for the operation holding the thin pool")
	assert.Zero(t, env.pool.extendCount())

	env.pool.put("new-lv", poolName, bytesOf("400Mi"))
	unlock()

	select {
	case shouldRetry := <-done:
		assert.True(t, shouldRetry)
	case <-time.After(10 * time.Second):
		t.Fatal("the extension did not finish after the thin pool was released")
	}

	assert.Zero(t, env.pool.extendCount())
	assert.LessOrEqual(t, env.pool.allocated(poolName), bytesOf("1Gi"))
	llv := env.llv(t, "grow-lv")
	assert.Equal(t, v1alpha1.PhaseFailed, llv.Status.Phase)
	assert.Contains(t, llv.Status.Reason, "not enough space: thin pool pool of VG pool-vg has 800Mi allocated out of 1Gi")
	assert.Zero(t, env.locks.Len())
}

func TestLLVExtenderSkipsEarlierRestoreInAnotherPool(t *testing.T) {
	env := newThinPoolEnv(t)
	env.addLLV(t, "restored", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	llv := env.llv(t, "restored")
	llv.Spec.Source = &v1alpha1.LVMLogicalVolumeSource{Kind: "LVMLogicalVolumeSnapshot", Name: "old-snapshot"}
	require.NoError(t, env.cl.Update(t.Context(), llv))
	env.pool.put("restored", otherPool, bytesOf("100Mi"))
	env.r.sdsCache.StoreLVs([]internal.LVData{env.pool.get("restored")}, bytes.Buffer{})

	require.False(t, env.r.ReconcileLVMLogicalVolumeExtension(t.Context(), env.lvg.DeepCopy()))
	require.Zero(t, env.pool.extendCount())
	require.Equal(t, v1alpha1.PhaseCreated, env.llv(t, "restored").Status.Phase)
}

func TestLLVExtenderExtendsAThinVolumeThatFitsByLVs(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	env.pool.put("held-lv", poolName, bytesOf("300Mi"))

	assert.False(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))

	assert.Equal(t, 1, env.pool.extendCount())
	assert.Equal(t, bytesOf("512Mi"), env.pool.size("grow-lv"))
	llv := env.llv(t, "grow-lv")
	assert.Equal(t, v1alpha1.PhaseCreated, llv.Status.Phase)
	assert.Equal(t, bytesOf("512Mi"), llv.Status.ActualSize.Value())
	assert.Zero(t, env.locks.Len())
}

func TestLLVExtenderRetriesWhenLVsFails(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	env.pool.listErr = errors.New("lvs: exit status 5")

	assert.True(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))

	assert.Zero(t, env.pool.extendCount())
	llv := env.llv(t, "grow-lv")
	assert.Equal(t, v1alpha1.PhaseCreated, llv.Status.Phase)
	assert.Empty(t, llv.Status.Reason)
	assert.Zero(t, env.locks.Len())
}

func TestLLVExtenderDoesNotWaitForTheLockOfAnotherThinPool(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "thick-lv", internal.Thick, "", "10%", bytesOf("1Gi"))
	env.addLLV(t, "other-lv", internal.Thin, otherPool, "50%", bytesOf("1Gi"))

	unlock, err := env.locks.Lock(ctx, poolVG, poolName)
	require.NoError(t, err)
	defer unlock()

	done := make(chan bool, 1)
	go func() {
		done <- env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy())
	}()

	select {
	case shouldRetry := <-done:
		assert.False(t, shouldRetry)
	case <-time.After(10 * time.Second):
		t.Fatal("an extension outside the locked thin pool waited for its lock")
	}

	assert.Equal(t, 2, env.pool.extendCount())
	assert.Equal(t, bytesOf("10Gi"), env.pool.size("thick-lv"))
	assert.Equal(t, bytesOf("5Gi"), env.pool.size("other-lv"))
}

// setPoolReady sets the readiness of the pool poolName in the status of the
// group, as the publication of the group does: a pool the agent cannot use is
// published not ready, with the issue as its message.
func (e *thinPoolEnv) setPoolReady(ready bool, message string) {
	for i := range e.lvg.Status.ThinPools {
		if e.lvg.Status.ThinPools[i].Name == poolName {
			e.lvg.Status.ThinPools[i].Ready = ready
			e.lvg.Status.ThinPools[i].Message = message
		}
	}
}

// notReadyMessage is the issue of the pool the tests publish as not ready, and
// notReadyReason the reason the volume is to wait with: the words of the
// readiness check the main reconciler waits on, spelled out.
const (
	notReadyMessage = "metadata usage of the pool is 97%"
	notReadyReason  = "thin pool pool is not ready: metadata usage of the pool is 97%; waiting"
)

// A percent volume on a pool the agent published not ready is not extended:
// lvextend is not run, the lock of the pool is not taken, the volume keeps
// its phase - it exists, only its growth waits - and says why, and the pass
// asks for a retry. The main reconciler waits the same way in its extension.
func TestLLVExtenderExtensionWaitsForANotReadyThinPool(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	env.pool.put("held-lv", poolName, bytesOf("300Mi"))
	env.setPoolReady(false, notReadyMessage)

	// Another operation holds the lock of the pool: a pass that asks for it
	// waits for it, thinpoolalloc.LockWait, as a second holder, which the
	// count of the holders of the lock shows while the pass runs.
	unlock, err := env.locks.Lock(ctx, poolVG, poolName)
	require.NoError(t, err)
	done := make(chan bool, 1)
	go func() {
		done <- env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy())
	}()
	var shouldRetry bool
	holders, deadline := 1, time.After(10*time.Second)
	for running := true; running; {
		select {
		case shouldRetry = <-done:
			running = false
		case <-deadline:
			unlock()
			<-done
			t.Fatal("the pass did not finish")
		case <-time.After(time.Millisecond):
			holders = max(holders, env.locks.Refs(poolVG, poolName))
		}
	}
	assert.Equal(t, 1, holders, "the pass asked for the lock of a not ready pool")
	unlock()

	assert.True(t, shouldRetry, "the pass asks for a retry while the pool is not ready")
	assert.Zero(t, env.pool.extendCount(), "lvextend is not run on a not ready pool")
	assert.Equal(t, bytesOf("100Mi"), env.pool.size("grow-lv"))
	got := env.llv(t, "grow-lv")
	assert.Equal(t, v1alpha1.PhaseCreated, got.Status.Phase, "the volume keeps its phase")
	assert.Equal(t, notReadyReason, got.Status.Reason)
	assert.Zero(t, env.locks.Len())
}

// The same volume grows on the first pass after its pool is ready again, as it
// grows on a pool that was always ready, and the reason it waited with goes.
func TestLLVExtenderExtendsOnceTheThinPoolIsReadyAgain(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	env.pool.put("held-lv", poolName, bytesOf("300Mi"))
	env.setPoolReady(false, notReadyMessage)

	require.True(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))
	require.Zero(t, env.pool.extendCount(), "lvextend is not run on a not ready pool")
	require.Equal(t, notReadyReason, env.llv(t, "grow-lv").Status.Reason)

	env.setPoolReady(true, "")
	assert.False(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))

	assert.Equal(t, 1, env.pool.extendCount())
	assert.Equal(t, bytesOf("512Mi"), env.pool.size("grow-lv"))
	got := env.llv(t, "grow-lv")
	assert.Equal(t, v1alpha1.PhaseCreated, got.Status.Phase)
	assert.Empty(t, got.Status.Reason)
	assert.Equal(t, bytesOf("512Mi"), got.Status.ActualSize.Value())
	assert.Zero(t, env.locks.Len())
}

// A volume that waited for its pool and then no longer needs to grow - the
// allocation limit of the pool was lowered, so its percent of the pool is now
// below its size - has nothing to wait for: the next pass drops the reason it
// waited with, whether the pool is ready again or not, as the main reconciler
// does for a volume that is the size it asks for.
func TestLLVExtenderDropsTheWaitOfAVolumeThatNoLongerNeedsToGrow(t *testing.T) {
	for _, tc := range []struct {
		name      string
		readyThen bool
	}{
		{"pool ready again", true},
		{"pool still not ready", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newThinPoolEnv(t)
			env.addLLV(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"))
			env.setPoolReady(false, notReadyMessage)
			require.True(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))
			require.Equal(t, notReadyReason, env.llv(t, "grow-lv").Status.Reason)

			for i := range env.lvg.Status.ThinPools {
				if env.lvg.Status.ThinPools[i].Name == poolName {
					env.lvg.Status.ThinPools[i].AllocationLimit = "10%"
				}
			}
			if tc.readyThen {
				env.setPoolReady(true, "")
			}

			assert.False(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))

			assert.Zero(t, env.pool.extendCount())
			got := env.llv(t, "grow-lv")
			assert.Equal(t, v1alpha1.PhaseCreated, got.Status.Phase)
			assert.Empty(t, got.Status.Reason, "the volume no longer waits for anything")
			assert.Equal(t, bytesOf("100Mi"), got.Status.ActualSize.Value())
		})
	}
}

// A volume that is already the size it asks for has nothing to wait for: a
// not ready pool writes no reason on it and asks for no retry, as in the main
// reconciler, where the check stands after the size is compared.
func TestLLVExtenderNotReadyPoolDoesNotHoldBackAVolumeThatIsBigEnough(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "big-lv", internal.Thin, poolName, "50%", bytesOf("600Mi"))
	env.setPoolReady(false, notReadyMessage)

	assert.False(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))

	assert.Zero(t, env.pool.extendCount())
	got := env.llv(t, "big-lv")
	assert.Equal(t, v1alpha1.PhaseCreated, got.Status.Phase)
	assert.Empty(t, got.Status.Reason)
}

// A pool that is not ready holds back the volumes on it and no other: the
// percent volume of another pool of the same group grows in the same pass.
// What happens to the volume of the not ready pool is the case above.
func TestLLVExtenderNotReadyPoolDoesNotHoldBackAVolumeOfAnotherPool(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLV(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"))
	env.addLLV(t, "other-lv", internal.Thin, otherPool, "50%", bytesOf("1Gi"))
	env.setPoolReady(false, notReadyMessage)

	env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy())

	assert.Equal(t, bytesOf("5Gi"), env.pool.size("other-lv"))
	other := env.llv(t, "other-lv")
	assert.Equal(t, v1alpha1.PhaseCreated, other.Status.Phase)
	assert.Empty(t, other.Status.Reason)
	assert.Equal(t, bytesOf("5Gi"), other.Status.ActualSize.Value())
}

// A volume without a status yet - a user created the LVMLogicalVolume over an
// LV that exists - waits for a not ready pool too, and gets the phase the main
// reconciler gives it in the same case, Pending, with the reason.
func TestLLVExtenderVolumeWithoutStatusWaitsForANotReadyThinPool(t *testing.T) {
	ctx := context.Background()
	env := newThinPoolEnv(t)
	env.addLLVWithStatus(t, "grow-lv", internal.Thin, poolName, "50%", bytesOf("100Mi"), false)
	env.setPoolReady(false, notReadyMessage)
	require.Nil(t, env.llv(t, "grow-lv").Status)

	assert.True(t, env.r.ReconcileLVMLogicalVolumeExtension(ctx, env.lvg.DeepCopy()))

	assert.Zero(t, env.pool.extendCount())
	got := env.llv(t, "grow-lv")
	require.NotNil(t, got.Status)
	assert.Equal(t, v1alpha1.PhasePending, got.Status.Phase)
	assert.Equal(t, notReadyReason, got.Status.Reason)
	assert.Zero(t, env.locks.Len())
}

func bytesOf(size string) int64 {
	q := resource.MustParse(size)
	return q.Value()
}

// The reconciler is not built without the thin pool locks the agent shares,
// whatever else it is given: here it has the measurements of the pools, and
// with the locks it builds.
func TestNewReconcilerRequiresTheSharedThinPoolLocks(t *testing.T) {
	figures := func() thinpoolusage.Pass { return thinpoolusage.Pass{} }
	assert.Panics(t, func() {
		NewReconciler(test_utils.NewFakeClient(), nil, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), nil, nil, ReconcilerConfig{PoolFigures: figures})
	})
	assert.NotPanics(t, func() {
		NewReconciler(test_utils.NewFakeClient(), nil, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), nil, nil, ReconcilerConfig{PoolFigures: figures, ThinPools: &thinpoolalloc.Locks{}})
	})
}

// Nor is it built without the measurements of the pools, which it judges the
// space of a thin pool on: a reconciler without them would fail only on the
// first thin volume, not when the agent starts. Here it has the locks, and
// with the measurements it builds.
func TestNewReconcilerRequiresThePoolMeasurements(t *testing.T) {
	assert.Panics(t, func() {
		NewReconciler(test_utils.NewFakeClient(), nil, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), nil, nil, ReconcilerConfig{ThinPools: &thinpoolalloc.Locks{}})
	})
	assert.NotPanics(t, func() {
		NewReconciler(test_utils.NewFakeClient(), nil, logger.NewNop(), monitoring.GetMetrics(""), cache.New(), nil, nil, ReconcilerConfig{ThinPools: &thinpoolalloc.Locks{}, PoolFigures: func() thinpoolusage.Pass { return thinpoolusage.Pass{} }})
	})
}
