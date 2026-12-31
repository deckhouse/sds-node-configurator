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

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoollock"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// LockWait, ErrBusy and Locks live in thinpoollock; see its package comment.
const LockWait = thinpoollock.LockWait

var (
	ErrBusy           = thinpoollock.ErrBusy
	ErrNotEnoughSpace = errors.New("not enough space")
)

// Locks is thinpoollock.Locks: one set is shared by every reconciler that runs
// LVM commands on a thin pool.
type Locks = thinpoollock.Locks

type LVLister interface {
	GetVGLogicalVolumes(ctx context.Context, vgName string) ([]internal.LVData, string, bytes.Buffer, error)
}

type Charge func(lv internal.LVData) int64

// UnlockAfter is thinpoollock.UnlockAfter.
func UnlockAfter(commandDone func(string) <-chan struct{}, key string, unlock func()) {
	thinpoollock.UnlockAfter(commandDone, key, unlock)
}

func MeasuredCharge(pass thinpoolusage.Pass) Charge {
	return func(lv internal.LVData) int64 {
		if charge, err := utils.ThinVolumeCharge(pass, lv); err == nil {
			return int64(charge)
		}
		return lv.LVSize.Value()
	}
}

func CheckSpace(ctx context.Context, log logger.Logger, lister LVLister, lvg *v1alpha1.LVMVolumeGroup, poolName, lvName, sourceLVName string, size resource.Quantity, charge Charge, potentials thinpoollock.PotentialSource) error {
	_, err := CheckSpaceAndList(ctx, log, lister, lvg, poolName, lvName, sourceLVName, size, charge, potentials)
	return err
}

// CheckSpaceAndList is CheckSpace that also returns the logical volumes of the
// Volume Group it counted the space on, as lvs listed them, whenever lvs
// answered. A caller that holds the lock of the pool checks the volumes it is
// about to act on against this listing: it is the latest one LVM gave under the
// lock, while the cache of the scanner may lag behind it.
func CheckSpaceAndList(ctx context.Context, log logger.Logger, lister LVLister, lvg *v1alpha1.LVMVolumeGroup, poolName, lvName, sourceLVName string, size resource.Quantity, charge Charge, potentials thinpoollock.PotentialSource) ([]internal.LVData, error) {
	if charge == nil {
		charge = func(lv internal.LVData) int64 { return lv.LVSize.Value() }
	}

	var pool *v1alpha1.LVMVolumeGroupThinPoolStatus
	for i := range lvg.Status.ThinPools {
		if lvg.Status.ThinPools[i].Name == poolName {
			pool = &lvg.Status.ThinPools[i]
			break
		}
	}
	if pool == nil {
		return nil, fmt.Errorf("thin pool %s is not found in the status of the LVMVolumeGroup %s", poolName, lvg.Name)
	}

	vgName := lvg.Spec.ActualVGNameOnTheNode
	for _, condition := range lvg.Status.Conditions {
		if condition.Type == internal.TypeVGReady && condition.Status == metav1.ConditionFalse &&
			(condition.Reason == internal.ReasonScanFailed || condition.Reason == internal.ReasonNodeNotDescribed) {
			return nil, fmt.Errorf("cannot allocate space in thin pool %s: VG %s is not ready (%s)", poolName, vgName, condition.Reason)
		}
	}
	lvs, cmd, _, err := lister.GetVGLogicalVolumes(ctx, vgName)
	log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
	if err != nil {
		return nil, fmt.Errorf("unable to count the space allocated in thin pool %s of VG %s: %w", poolName, vgName, err)
	}

	poolSize := pool.ActualSize
	var vgUUID string
	var allocated, current, sourceSize int64
	for _, lv := range lvs {
		if lv.VGName != vgName {
			continue
		}
		// The phase can lag behind a device loss. A healthy pool in a
		// partial VG can serve I/O but must not accept new allocations.
		if utils.IsVGPartial(lv.VGAttr) {
			return lvs, fmt.Errorf("cannot allocate space in thin pool %s: VG %s is partial", poolName, vgName)
		}
		if lv.LVName == poolName && utils.IsLVThinPool(lv.LVAttr) {
			poolSize = lv.LVSize
			vgUUID = lv.VGUuid
		}
		if sourceLVName != "" && lv.LVName == sourceLVName {
			sourceSize = lv.LVSize.Value()
		}
		if lv.PoolName == poolName {
			c := charge(lv)
			allocated += c
			if lv.LVName == lvName {
				current = c
			}
		}
	}

	if potentials != nil && vgUUID != "" && vgUUID == lvg.Status.VGUuid {
		if potential, ok := potentials.PotentialDataBytes(vgName, poolName, vgUUID); ok && potential > poolSize.Value() {
			poolSize = *resource.NewQuantity(potential, resource.BinarySI)
		}
	}

	limit, err := utils.GetThinPoolSpaceWithAllocationLimit(poolSize, pool.AllocationLimit)
	if err != nil {
		return lvs, fmt.Errorf("unable to apply allocationLimit %q of thin pool %s: %w", pool.AllocationLimit, poolName, err)
	}

	needed := max(size.Value(), sourceSize) - current
	left := limit.Value() - allocated
	if needed > 0 && left < needed {
		return lvs, fmt.Errorf(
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

	return lvs, nil
}
