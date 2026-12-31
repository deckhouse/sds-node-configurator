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

// Package thinpool contains byte-based capacity calculations shared by agents and admission.
package thinpool

import (
	"fmt"
	"math/big"
	"strings"
)

const (
	MinMetadata uint64 = 2 << 20
	MaxMetadata uint64 = 16192 << 20
	MinCell     uint64 = 64 << 20
	// MinMetadataCell is the least cell the occupancy of the metadata of a
	// pool is published in (MetadataCellUpperBound).
	MinMetadataCell uint64 = 128 << 10
)

// AllocationRatio parses a percentage exactly, without a floating point conversion.
func AllocationRatio(limit string) (*big.Rat, error) {
	value, ok := strings.CutSuffix(limit, "%")
	r, valid := new(big.Rat).SetString(value)
	if !ok || !valid || r.Sign() <= 0 {
		return nil, fmt.Errorf("invalid allocation limit %q", limit)
	}
	return r.Quo(r, big.NewRat(100, 1)), nil
}

// AddressableSize uses the LVM metadata limit and 64 bytes per mapped chunk.
func AddressableSize(chunk uint64) *big.Int {
	return new(big.Int).Mul(new(big.Int).SetUint64(MaxMetadata/64), new(big.Int).SetUint64(chunk))
}

func ceil(r *big.Rat) *big.Int {
	q, rem := new(big.Int), new(big.Int)
	q.QuoRem(r.Num(), r.Denom(), rem)
	if rem.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	return q
}

// RequiredMetadata is the metadata a thin pool needs for its allocation limit:
// (64 * limit + 32) bytes per data chunk, rounded up to a whole byte. 64 bytes
// per chunk the pool may promise is LVM's own estimate for a mapped chunk. The
// 32 bytes are a reserve, not the size of any one structure: they stand for
// what does not grow with the promised size — reference counts of chunks shared
// by snapshots (the kernel keeps counts above two in a separate tree) and the
// space maps — and for the part of the metadata the kernel holds back and
// reports as occupied, a tenth of the metadata themselves, at most 16 MiB,
// which grows with the metadata up to that cap. Measured with LVM 2.03.16 on Linux 6.1
// (chunks of 64-512 KiB, up to eight snapshots overwritten at random) the
// metadata grew by at most 22.4 bytes per mapped chunk and 29.9 bytes per data
// chunk; the reserve is a margin for layouts nobody measured, so do not tune it
// to those figures. The result is an unbounded integer: it preserves a deficit
// beyond the LVM limit and cannot overflow machine integers.
func RequiredMetadata(pool, chunk uint64, limit *big.Rat) *big.Int {
	if chunk == 0 {
		return new(big.Int)
	}
	coefficient := new(big.Rat).Add(new(big.Rat).Mul(big.NewRat(64, 1), limit), big.NewRat(32, 1))
	coefficient.Mul(coefficient, new(big.Rat).SetInt(new(big.Int).SetUint64(pool)))
	coefficient.Quo(coefficient, new(big.Rat).SetInt(new(big.Int).SetUint64(chunk)))
	return ceil(coefficient)
}

func ClampMetadata(required *big.Int) uint64 {
	if required.Cmp(new(big.Int).SetUint64(MaxMetadata)) > 0 {
		return MaxMetadata
	}
	if required.Cmp(new(big.Int).SetUint64(MinMetadata)) < 0 {
		return MinMetadata
	}
	return required.Uint64()
}

func EffectiveRatio(limit *big.Rat, allocated *big.Int, actual uint64) *big.Rat {
	result := new(big.Rat).Set(limit)
	if actual > 0 {
		used := new(big.Rat).SetFrac(new(big.Int).Set(allocated), new(big.Int).SetUint64(actual))
		if used.Cmp(result) > 0 {
			result = used
		}
	}
	return result
}

// The occupancy of the metadata of a pool is judged against two thresholds.
// From MetadataStepPercent a step extends the metadata (Budget.Due), whether
// or not the budget is covered; below it no step is due, not even for
// metadata below the budget, unless a snapshot asks for one. From
// MetadataCriticalPercent metadata that cannot be extended are
// CriticalNotExtendable (JudgeMetadata).
const (
	MetadataStepPercent     = 50
	MetadataCriticalPercent = 80
)

// Budget is the metadata budget of a thin pool. Required is what its
// allocations require at its allocation limit, unbounded, and Recommended the
// same within the LVM bounds: the budget. Target is the size a step extends
// the metadata to, twice their size and at least the budget, never past
// MaxMetadata, and Delta how far that is from their size. Below is metadata
// below the budget and Due an occupancy of at least MetadataStepPercent. The
// budget does not say whether the Volume Group has room for a step: that takes
// its free space, its extent, its spare and the largest metadata of its pools
// (StepRoom), and the verdict, which also takes MetadataCriticalPercent, is
// JudgeMetadata's.
type Budget struct {
	Required                   *big.Int
	Recommended, Target, Delta uint64
	Below, Due                 bool
}

// Settled is metadata that need nothing: not below the budget and less than
// MetadataStepPercent occupied. Only for such metadata a measurement retires
// a failed extension (metadataExtensionFailedAt): while they are below the
// budget, only an extension that succeeds does.
func (b Budget) Settled() bool { return !b.Below && !b.Due }

func MetadataBudget(pool, chunk uint64, allocated *big.Int, limit *big.Rat, metadata, used uint64) Budget {
	raw := RequiredMetadata(pool, chunk, EffectiveRatio(limit, allocated, pool))
	r := ClampMetadata(raw)
	target := StepTarget(metadata, r)
	delta := uint64(0)
	if target > metadata {
		delta = target - metadata
	}
	return Budget{Required: raw, Recommended: r, Target: target, Delta: delta,
		Below: metadata < r, Due: OccupiedAtLeast(used, metadata, MetadataStepPercent)}
}

// StepTarget is the size a step extends metadata of size to, with recommended
// the budget: twice the size and at least the budget, never past MaxMetadata.
func StepTarget(size, recommended uint64) uint64 {
	if size >= MaxMetadata/2 {
		return MaxMetadata
	}
	return max(2*size, recommended)
}

// OccupiedAtLeast tells whether used is at least percent of size, exactly.
func OccupiedAtLeast(used, size uint64, percent int64) bool {
	return new(big.Int).Mul(new(big.Int).SetUint64(used), big.NewInt(100)).Cmp(new(big.Int).Mul(new(big.Int).SetUint64(size), big.NewInt(percent))) >= 0
}

// AtLimit tells metadata that cannot grow by an extent without passing
// MaxMetadata: at the limit, or less than an extent below it.
func AtLimit(metadata, extent uint64) bool {
	return metadata >= MaxMetadata || MaxMetadata-metadata < extent
}

// SpareGrowth is how much the spare (pmspare) of a Volume Group grows by when
// the metadata of one of its thin pools are extended: LVM grows the spare to
// the largest metadata of the pools of the group after the step, largest
// rounded up to whole extents, or creates it at that size when the group has
// none (spare 0), whatever the pool the step is of; it never shrinks it. With
// no room for that growth LVM still takes the step and leaves the spare as it
// was.
func SpareGrowth(spare, largest, extent uint64) uint64 {
	if extent > 0 && largest%extent != 0 {
		largest += extent - largest%extent
	}
	if largest > spare {
		return largest - spare
	}
	return 0
}

// StepRoom is the free space of the Volume Group a step of the metadata of a
// pool from current to target takes: the metadata grow to target rounded up to
// whole extents, and the spare grows to cover the largest metadata of the
// group after the step (SpareGrowth), the larger of largest, the largest
// metadata of the pools of the group before it, and the metadata of the pool
// after it, the lag the spare already has included. The sizes are those of the
// volumes as LVM lists them.
func StepRoom(target, current, spare, largest, extent uint64) uint64 {
	size := target
	if extent > 0 && size%extent != 0 {
		size += extent - size%extent
	}
	room := uint64(0)
	if size > current {
		room = size - current
	}
	return room + SpareGrowth(spare, max(largest, size), extent)
}

// CellUpperBound rounds the occupancy used of a size declared up to its cell:
// 0.1% of declared, at least MinCell, and never past declared. It is the
// occupancy published for a thin volume, a snapshot source and the data of a
// thin pool. It distinguishes a measured zero from absence at the caller.
func CellUpperBound(used, declared uint64) uint64 {
	return cellUpperBound(used, declared, MinCell)
}

// MetadataCellUpperBound is CellUpperBound for the occupancy of the metadata
// of a thin pool, whose cell is at least MinMetadataCell: the cell of the data
// would be most or all of the metadata of an ordinary pool.
func MetadataCellUpperBound(used, declared uint64) uint64 {
	return cellUpperBound(used, declared, MinMetadataCell)
}

// cellUpperBound divides before it multiplies and caps at declared, so it does
// not overflow even at the uint64 limits.
func cellUpperBound(used, declared, minCell uint64) uint64 {
	if used == 0 || declared == 0 {
		return 0
	}
	cell := declared / 1000
	if declared%1000 != 0 {
		cell++
	}
	if cell < minCell {
		cell = minCell
	}
	cells := used / cell
	if used%cell != 0 {
		cells++
	}
	if cells > declared/cell {
		return declared
	}
	result := cells * cell
	if result > declared {
		return declared
	}
	return result
}

// MetadataForObject is the metadata charge for the occupied chunks of a source.
func MetadataForObject(occupied, chunk uint64) *big.Int {
	if chunk == 0 {
		return new(big.Int)
	}
	chunks := ceil(new(big.Rat).SetFrac(new(big.Int).SetUint64(occupied), new(big.Int).SetUint64(chunk)))
	return chunks.Mul(chunks, big.NewInt(64))
}

// MetadataFigures are the figures of the metadata of a thin pool: the size of
// the pool, its chunk, what its volumes charge to it (Allocated) and its
// allocation limit, which its budget is judged on; and what its verdict is
// judged on. The occupancy of the metadata is MetadataUsed of MetadataSize, both
// by one measurement of the kernel; a nil MetadataUsed is an occupancy nobody
// measured, not an empty one. What a step costs is judged on one listing of the
// Volume Group by LVM: the size of the metadata volume (MetadataVolume), the
// size of the spare of the group (Spare), its free space and its extent. The
// two may come from different moments: a step can complete between the
// measurement and the listing, and the occupancy measured before it is still
// the occupancy, while the next step starts from the metadata volume it left.
// LargestMetadata is the largest metadata volume of the thin pools of the
// group in the same listing, which the spare grows to cover after a step of
// any of them (SpareGrowth). RoomUnknown is a listing known to predate a
// command that changed it, the read after the command not done yet: whether a
// step fits is not known then. ExtensionFailed is a command extending the
// metadata that failed with no extension succeeding since.
type MetadataFigures struct {
	PoolSize, Chunk uint64
	Allocated       *big.Int
	Limit           *big.Rat
	MetadataSize    uint64
	MetadataUsed    *uint64
	MetadataVolume  uint64
	VGFree          uint64
	Extent, Spare   uint64
	LargestMetadata uint64
	RoomUnknown     bool
	ExtensionFailed bool
}

// MetadataVerdict is the verdict on the metadata of a thin pool.
type MetadataVerdict int

const (
	// MetadataVerdictUnknown is no verdict: the figures do not tell it.
	MetadataVerdictUnknown MetadataVerdict = iota
	// MetadataVerdictNormal is metadata less than MetadataCriticalPercent
	// occupied, or ones that can still be extended by an extent.
	MetadataVerdictNormal
	// MetadataVerdictCriticalNotExtendable is metadata at least
	// MetadataCriticalPercent occupied that cannot be extended by even one
	// extent: the step does not fit the free space of the Volume Group, the
	// metadata are at the LVM limit, or a command extending them failed.
	MetadataVerdictCriticalNotExtendable
)

// JudgeMetadata is the metadata verdict of a pool with the figures f. It is
// CriticalNotExtendable when the metadata are at least MetadataCriticalPercent
// occupied and cannot grow by one extent: an extension failed, less than an
// extent is left to the LVM limit (AtLimit), or an extent and the growth the
// spare needs to cover the largest metadata of the group after it (StepRoom)
// do not fit the free space of the Volume Group; the step is counted from the
// metadata volume of the listing, not from the size the measurement saw.
// Normal otherwise. It
// does not depend on the budget of the pool, the target of its step or the
// steps of the other pools of the group. Without the occupancy, the metadata
// size or the extent there is no verdict: Unknown. Nor is there one for
// metadata at least MetadataCriticalPercent occupied, neither failed nor at
// the limit, whose step cannot be costed: the metadata volume is not known,
// or the listing predates a command (RoomUnknown).
func JudgeMetadata(f MetadataFigures) MetadataVerdict {
	if f.MetadataUsed == nil || f.MetadataSize == 0 || f.Extent == 0 {
		return MetadataVerdictUnknown
	}
	if !OccupiedAtLeast(*f.MetadataUsed, f.MetadataSize, MetadataCriticalPercent) {
		return MetadataVerdictNormal
	}
	switch {
	case f.ExtensionFailed || f.MetadataVolume > 0 && AtLimit(f.MetadataVolume, f.Extent):
		return MetadataVerdictCriticalNotExtendable
	case f.MetadataVolume == 0 || f.RoomUnknown:
		return MetadataVerdictUnknown
	case !ExtentStepFits(f.MetadataVolume, f.Spare, f.LargestMetadata, f.Extent, f.VGFree):
		return MetadataVerdictCriticalNotExtendable
	}
	return MetadataVerdictNormal
}

// ExtentStepFits tells whether the metadata can grow by one extent: the
// extent is left below the LVM limit and the room of the step (StepRoom), the
// spare grown to cover largest, the largest metadata of the group, fits the
// free space of the Volume Group.
func ExtentStepFits(metadata, spare, largest, extent, free uint64) bool {
	return !AtLimit(metadata, extent) && StepRoom(metadata+extent, metadata, spare, largest, extent) <= free
}
