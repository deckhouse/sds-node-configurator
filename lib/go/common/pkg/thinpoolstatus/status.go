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

// Package thinpoolstatus reads the figures of a thin pool from the status of
// its LVMVolumeGroup. The metadata verdict of a row is the one the agent
// published in it (Verdict); no reader judges it again from the figures of
// the row, which keep the occupancy rounded up to its cell and none of the
// figures of the group the verdict is judged on: its extent, its spare and the
// largest metadata of its pools.
package thinpoolstatus

import (
	"fmt"
	"math/big"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// Bytes reads a byte size, rounding fractional bytes upward and rejecting
// values outside the unsigned byte representation, rather than narrowing a
// Quantity silently.
func Bytes(q resource.Quantity) (uint64, error) {
	if value, ok := q.AsInt64(); ok {
		if value < 0 {
			return 0, fmt.Errorf("negative byte size %s", q.String())
		}
		return uint64(value), nil
	}
	quantity := q.DeepCopy()
	value, ok := new(big.Rat).SetString(quantity.AsDec().String())
	if !ok || value.Sign() < 0 {
		return 0, fmt.Errorf("invalid byte size %s", q.String())
	}
	whole, remainder := new(big.Int), new(big.Int)
	whole.QuoRem(value.Num(), value.Denom(), remainder)
	if remainder.Sign() > 0 {
		whole.Add(whole, big.NewInt(1))
	}
	if !whole.IsUint64() {
		return 0, fmt.Errorf("byte size %s exceeds the unsigned byte representation", q.String())
	}
	return whole.Uint64(), nil
}

// MetadataFigures reads the figures of the metadata of a pool from its row of
// status.thinPools: the size of the pool is actualSize, the charge of its
// volumes allocatedSize, the occupancy metadataUsedSize, nil when the row
// keeps none, and the failure of an extension metadataExtensionFailedAt. The
// row keeps none of the free space, the extent and the spare of the group, nor
// the largest metadata of its pools, and not the verdict as a figure
// (Verdict): the figures of the group are left zero. A row without chunkSize
// or metadataSize, or with a figure that does not read, is an error.
func MetadataFigures(row v1alpha1.LVMVolumeGroupThinPoolStatus) (thinpool.MetadataFigures, error) {
	actual, err := Bytes(row.ActualSize)
	if err != nil {
		return thinpool.MetadataFigures{}, fmt.Errorf("actual size of pool %s: %w", row.Name, err)
	}
	if row.ChunkSize == nil || row.MetadataSize == nil {
		return thinpool.MetadataFigures{}, fmt.Errorf("pool %s has no measurement", row.Name)
	}
	chunk, err := Bytes(*row.ChunkSize)
	if err != nil || chunk == 0 {
		return thinpool.MetadataFigures{}, fmt.Errorf("pool %s has no chunk size", row.Name)
	}
	metadata, err := Bytes(*row.MetadataSize)
	if err != nil {
		return thinpool.MetadataFigures{}, fmt.Errorf("metadata size of pool %s: %w", row.Name, err)
	}
	var used *uint64
	if row.MetadataUsedSize != nil {
		value, err := Bytes(*row.MetadataUsedSize)
		if err != nil {
			return thinpool.MetadataFigures{}, fmt.Errorf("metadata occupancy of pool %s: %w", row.Name, err)
		}
		used = &value
	}
	ratio, err := thinpool.AllocationRatio(row.AllocationLimit)
	if err != nil {
		return thinpool.MetadataFigures{}, fmt.Errorf("pool %s: %w", row.Name, err)
	}
	allocated, ok := new(big.Int).SetString(row.AllocatedSize.AsDec().String(), 10)
	if !ok {
		return thinpool.MetadataFigures{}, fmt.Errorf("invalid allocation for pool %s", row.Name)
	}
	return thinpool.MetadataFigures{PoolSize: actual, Chunk: chunk, Allocated: allocated, Limit: ratio, MetadataSize: metadata,
		MetadataUsed: used, ExtensionFailed: row.MetadataExtensionFailedAt != nil}, nil
}

// Verdict is the metadata verdict the agent published in the row of a pool
// (metadataVerdict): Normal or CriticalNotExtendable, and Unknown for Unknown
// or an empty field. The agent judges a pool on the exact figures of a
// measurement, the extent, the spare and the largest metadata of its group
// among them, and keeps a CriticalNotExtendable while no measurement judges
// the pool again: a pool it cannot measure, and one it measured from 80%
// occupied on a listing of the group that predates a command. The row keeps
// the occupancy rounded up to its cell and none of the figures of the group,
// so nothing is judged from it.
func Verdict(row v1alpha1.LVMVolumeGroupThinPoolStatus) thinpool.MetadataVerdict {
	switch row.MetadataVerdict {
	case v1alpha1.ThinPoolMetadataVerdictNormal:
		return thinpool.MetadataVerdictNormal
	case v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable:
		return thinpool.MetadataVerdictCriticalNotExtendable
	default:
		return thinpool.MetadataVerdictUnknown
	}
}
