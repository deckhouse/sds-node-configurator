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
	"fmt"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

var ErrNotEnoughSpace = errors.New("not enough space")

type LVLister interface {
	GetVGLVs(vgName string) ([]internal.LVData, string, bytes.Buffer, error)
}

// PotentialSource tells the size the data of a thin pool can reach by growing
// an OnDemand file device (ondemand.Grower); ok is false for any other pool.
type PotentialSource interface {
	PotentialDataBytes(vgName, poolName string) (int64, bool)
}

type key struct {
	vgName, poolName string
}

type entry struct {
	held chan struct{}
	refs int
}

type Locks struct {
	mu    sync.Mutex
	locks map[key]*entry

	// potentials is the PotentialSource the agent's Grower registers.
	potentials atomic.Pointer[PotentialSource]
}

// SetPotentialSource registers where the potential sizes of OnDemand thin pools
// come from. Everything that shares these locks shares the source.
func (l *Locks) SetPotentialSource(src PotentialSource) {
	l.potentials.Store(&src)
}

// PotentialDataBytes implements PotentialSource for whoever holds the locks; a
// nil Locks or no source registered reports no pool.
func (l *Locks) PotentialDataBytes(vgName, poolName string) (int64, bool) {
	if l == nil {
		return 0, false
	}
	src := l.potentials.Load()
	if src == nil || *src == nil {
		return 0, false
	}
	return (*src).PotentialDataBytes(vgName, poolName)
}

// Lock waits for the thin pool. The one who had it may have left an LVM command running,
// so ErrLVMChangePending is returned then: the size of the pool is not known yet.
func (l *Locks) Lock(ctx context.Context, vgName, poolName string) (func(), error) {
	k := key{vgName: vgName, poolName: poolName}

	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[key]*entry)
	}
	e, ok := l.locks[k]
	if !ok {
		e = &entry{held: make(chan struct{}, 1)}
		l.locks[k] = e
	}
	e.refs++
	l.mu.Unlock()

	select {
	case e.held <- struct{}{}:
	case <-ctx.Done():
		l.forget(k, e)
		return nil, fmt.Errorf("unable to lock thin pool %s in VG %s: %w", poolName, vgName, ctx.Err())
	}

	var once sync.Once
	unlock := func() {
		once.Do(func() {
			<-e.held
			l.forget(k, e)
		})
	}
	if err := utils.LVMChangePending(vgName); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

func (l *Locks) forget(k key, e *entry) {
	l.mu.Lock()
	defer l.mu.Unlock()

	e.refs--
	if e.refs == 0 {
		delete(l.locks, k)
	}
}

func (l *Locks) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return len(l.locks)
}

func (l *Locks) Refs(vgName, poolName string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	e, ok := l.locks[key{vgName: vgName, poolName: poolName}]
	if !ok {
		return 0
	}
	return e.refs
}

// For a thin pool that grows with an OnDemand file device the limit is computed
// from the larger of its current size and the size it can reach (potentials,
// which may be nil).
func CheckSpace(log logger.Logger, lister LVLister, potentials PotentialSource, lvg *v1alpha1.LVMVolumeGroup, poolName, lvName, sourceLVName string, size resource.Quantity) error {
	var pool *v1alpha1.LVMVolumeGroupThinPoolStatus
	for i := range lvg.Status.ThinPools {
		if lvg.Status.ThinPools[i].Name == poolName {
			pool = &lvg.Status.ThinPools[i]
			break
		}
	}
	if pool == nil {
		return fmt.Errorf("thin pool %s is not found in the status of the LVMVolumeGroup %s", poolName, lvg.Name)
	}

	vgName := lvg.Spec.ActualVGNameOnTheNode
	for _, condition := range lvg.Status.Conditions {
		if condition.Type == internal.TypeVGReady && condition.Status == metav1.ConditionFalse &&
			(condition.Reason == internal.ReasonScanFailed || condition.Reason == internal.ReasonNodeNotDescribed) {
			return fmt.Errorf("cannot allocate space in thin pool %s: VG %s is not ready (%s)", poolName, vgName, condition.Reason)
		}
	}
	lvs, cmd, _, err := lister.GetVGLVs(vgName)
	log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
	if err != nil {
		return fmt.Errorf("unable to count the space allocated in thin pool %s of VG %s: %w", poolName, vgName, err)
	}

	poolSize := pool.ActualSize
	var allocated, current, sourceSize int64
	for _, lv := range lvs {
		if lv.VGName != vgName {
			continue
		}
		// The phase can lag behind a device loss. A healthy pool in a
		// partial VG can serve I/O but must not accept new allocations.
		if utils.IsVGPartial(lv.VGAttr) {
			return fmt.Errorf("cannot allocate space in thin pool %s: VG %s is partial", poolName, vgName)
		}
		if lv.LVName == poolName && utils.IsLVThinPool(lv.LVAttr) {
			poolSize = lv.LVSize
		}
		if sourceLVName != "" && lv.LVName == sourceLVName {
			sourceSize = lv.LVSize.Value()
		}
		if lv.PoolName == poolName {
			allocated += lv.LVSize.Value()
			if lv.LVName == lvName {
				current = lv.LVSize.Value()
			}
		}
	}

	if potentials != nil {
		if potential, ok := potentials.PotentialDataBytes(vgName, poolName); ok && potential > poolSize.Value() {
			poolSize = *resource.NewQuantity(potential, resource.BinarySI)
		}
	}

	limit, err := utils.GetThinPoolSpaceWithAllocationLimit(poolSize, pool.AllocationLimit)
	if err != nil {
		return fmt.Errorf("unable to apply allocationLimit %q of thin pool %s: %w", pool.AllocationLimit, poolName, err)
	}

	needed := max(size.Value(), sourceSize) - current
	left := limit.Value() - allocated
	if needed > 0 && left < needed {
		return fmt.Errorf(
			"%w: thin pool %s of VG %s has %s allocated out of %s allowed by allocationLimit %s (pool size %s), %s left, %s requested",
			ErrNotEnoughSpace,
			poolName,
			vgName,
			resource.NewQuantity(allocated, resource.BinarySI).String(),
			limit.String(),
			pool.AllocationLimit,
			poolSize.String(),
			resource.NewQuantity(max(left, 0), resource.BinarySI).String(),
			resource.NewQuantity(needed, resource.BinarySI).String(),
		)
	}

	return nil
}
