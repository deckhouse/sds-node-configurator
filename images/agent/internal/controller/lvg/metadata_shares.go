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
	"math/big"
	"slices"
	"strings"

	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// metadataShareInput is a pool that takes part in the division of the free
// space of its Volume Group among the metadata steps of one pass: used and
// size are the occupancy and the size of its metadata by the exact figures of
// the measurement, need the metadata the snapshots waiting on it ask for, and
// target the size its step extends the metadata to (thinpool.Budget.Target,
// with a need at least size plus need), never past thinpool.MaxMetadata.
//
// size is the size of the metadata volume LVM records, which a step changes,
// and the occupancy the division orders and levels the pools by is a share of
// it, not of the metadata the kernel addresses: the two differ by the part of
// the volume past its last whole block of 4 KiB, less than a block, so the
// order differs from that of the kernel's shares only between pools whose
// occupancies are equal to that precision, and the name may then not be what
// breaks the tie. They differ by more only for metadata at
// thinpool.MaxMetadata or above, and such a pool takes no step.

type metadataShareInput struct {
	pool                     string
	used, size, need, target uint64
}

// load is the occupancy the division levels the pool by: what is occupied
// together with what the snapshots ask for.
func (p metadataShareInput) load() uint64 { return p.used + p.need }

// limit is how far the metadata of the pool may grow on this pass: up to its
// target.
func (p metadataShareInput) limit() uint64 {
	if p.target <= p.size {
		return 0
	}
	return p.target - p.size
}

// metadataShareGroup is what the division knows of the Volume Group: its free
// space and extent, the size of its spare (pmspare) and the largest metadata of
// any of its pools, which the spare has to cover after the steps.
type metadataShareGroup struct {
	free, extent, spare, largest uint64
}

// metadataShares is the division of one pass: the bytes each pool's metadata
// grow by, in whole extents; room, the free space the shares were levelled
// in once the growth of the spare was taken; and spare, the growth of the
// spare the steps need, none without a step.
type metadataShares struct {
	steps       map[string]uint64
	room, spare uint64
}

// divideMetadataRoom divides the free space of a Volume Group among the
// metadata steps of the pools taking part, once per group and pass. It is a
// pure function of the figures: no cache, no API.
//
// The pools above the level take steps that bring their occupancy, the need of
// the snapshots included, down to the same level p = ΣU / (F + ΣM), counted
// over the pools above it: they are taken by occupancy, highest first, the
// name breaking a tie, while the occupancy of the next one is above p. A pool
// reaching its target gets the step to it, and p is counted again for the
// others, without it and without what it got. Each step is rounded down to
// whole extents. No step takes metadata past the LVM limit: a pool less than
// an extent below it gets nothing. F is the free space less the growth of the
// spare, which has to cover the largest metadata of the group after the
// steps, subtracted once for the group; the growth depends on the steps and
// the steps on F, so F is the largest whole number of extents for which the
// steps and that growth fit the free space.
//
// What the rounding and the growth of the spare leave free goes only to the
// pools whose step is zero, one extent each, in the same order: a pool gets
// its extent when the extent and the growth of the spare it brings fit what
// the steps before it left, and when they do not, the next pool is tried, as
// its extent may leave the spare covering it. A division without a step
// grows no spare.
func divideMetadataRoom(group metadataShareGroup, pools []metadataShareInput) metadataShares {
	order := slices.Clone(pools)
	slices.SortFunc(order, compareMetadataLoad)
	if group.extent == 0 || len(order) == 0 {
		return metadataShares{steps: map[string]uint64{}}
	}
	best := metadataStepsAt(group, order, 0)
	low, high := uint64(1), group.free/group.extent
	for low <= high {
		mid := low + (high-low)/2
		candidate := metadataStepsAt(group, order, mid*group.extent)
		if candidate.room+candidate.spare <= group.free {
			best = candidate
			low = mid + 1
		} else {
			high = mid - 1
		}
	}
	best.addSingleExtents(group, order)
	return best
}

// addSingleExtents gives the pools of order whose step is zero one extent
// each, while the extent and the growth of the spare it brings fit what the
// steps leave of the free space (divideMetadataRoom).
func (s *metadataShares) addSingleExtents(group metadataShareGroup, order []metadataShareInput) {
	spent, largest := uint64(0), group.largest
	for _, p := range order {
		spent += s.steps[p.pool]
		largest = max(largest, p.size+s.steps[p.pool])
	}
	for _, p := range order {
		if s.steps[p.pool] != 0 || thinpool.AtLimit(p.size, group.extent) {
			continue
		}
		next := max(largest, p.size+group.extent)
		if spent+group.extent+spareGrowth(group, next) > group.free {
			continue
		}
		s.steps[p.pool] = group.extent
		spent += group.extent
		largest = next
	}
	s.spare = 0
	if spent > 0 {
		s.spare = spareGrowth(group, largest)
	}
}

// spareGrowth is what the spare of the group grows by to cover the largest
// metadata of the group after the steps, largest, in whole extents: the rule
// the verdict and whether the metadata can grow cost a step by as well
// (thinpool.SpareGrowth).
func spareGrowth(group metadataShareGroup, largest uint64) uint64 {
	return thinpool.SpareGrowth(group.spare, largest, group.extent)
}

// compareMetadataLoad orders pools by occupancy, the need of the snapshots
// included, highest first, and by name where two are equal.
func compareMetadataLoad(a, b metadataShareInput) int {
	// a.load/a.size against b.load/b.size, without a division.
	left := new(big.Int).Mul(new(big.Int).SetUint64(a.load()), new(big.Int).SetUint64(b.size))
	right := new(big.Int).Mul(new(big.Int).SetUint64(b.load()), new(big.Int).SetUint64(a.size))
	if c := right.Cmp(left); c != 0 {
		return c
	}
	return strings.Compare(a.pool, b.pool)
}

// metadataStepsAt divides room among the pools of order, sorted by
// compareMetadataLoad, rounds the shares down to whole extents and counts the
// growth of the spare the steps need, none without a step.
func metadataStepsAt(group metadataShareGroup, order []metadataShareInput, room uint64) metadataShares {
	shares := levelMetadataShares(order, room)
	steps := make(map[string]uint64, len(order))
	spent, largest := uint64(0), group.largest
	for _, p := range order {
		step := shares[p.pool] - shares[p.pool]%group.extent
		if thinpool.AtLimit(p.size, group.extent) {
			step = 0
		}
		steps[p.pool] = step
		spent += step
		largest = max(largest, p.size+step)
	}
	spare := uint64(0)
	if spent > 0 {
		spare = spareGrowth(group, largest)
	}
	return metadataShares{steps: steps, room: room, spare: spare}
}

// levelMetadataShares is the share of each pool of order before rounding: the
// levelling of the pools above the level, each capped at its limit, the level
// counted again without the pools that reached theirs.
func levelMetadataShares(order []metadataShareInput, room uint64) map[string]uint64 {
	shares := make(map[string]uint64, len(order))
	capped := map[string]bool{}
	left := room
	for {
		var above []metadataShareInput
		load, scale := new(big.Int), new(big.Int).SetUint64(left)
		for _, p := range order {
			if capped[p.pool] {
				continue
			}
			// The next pool joins while its occupancy is above the level:
			// p.load / p.size > load / scale.
			if len(above) > 0 && new(big.Int).Mul(new(big.Int).SetUint64(p.load()), scale).Cmp(new(big.Int).Mul(load, new(big.Int).SetUint64(p.size))) <= 0 {
				break
			}
			above = append(above, p)
			load.Add(load, new(big.Int).SetUint64(p.load()))
			scale.Add(scale, new(big.Int).SetUint64(p.size))
		}
		if load.Sign() == 0 {
			return shares
		}
		reached := false
		next := map[string]uint64{}
		for _, p := range above {
			// The size that brings the occupancy of the pool to the level:
			// load·scale/ΣU, rounded down; the share is what it adds.
			level := new(big.Int).Quo(new(big.Int).Mul(new(big.Int).SetUint64(p.load()), scale), load)
			share := uint64(0)
			if level.Cmp(new(big.Int).SetUint64(p.size)) > 0 {
				share = new(big.Int).Sub(level, new(big.Int).SetUint64(p.size)).Uint64()
			}
			if share > p.limit() {
				capped[p.pool] = true
				shares[p.pool] = p.limit()
				left -= min(left, p.limit())
				reached = true
				continue
			}
			next[p.pool] = share
		}
		if !reached {
			for pool, share := range next {
				shares[pool] = share
			}
			return shares
		}
	}
}
