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

// Package ondemand grows the backing files of OnDemand file devices as their
// thin pools fill, and works out how far each pool can still grow.
//
// This file holds the arithmetic, free of I/O.
package ondemand

import (
	"fmt"
	"math/bits"
	"sort"
)

const (
	mib = int64(1) << 20
	gib = int64(1) << 30

	// LVM's defaults for sizing a thin pool: start from a 64KiB chunk and
	// double it until the metadata the pool needs fits in 128MiB; metadata is
	// never below 2MiB and never above 15.81GiB.
	minChunkBytes       = 64 << 10
	maxChunkBytes       = 1 << 30
	optimalMetadataSize = 128 * mib
	minMetadataBytes    = 2 * mib
	maxMetadataBytes    = 16192 * mib
	// thinMetadataPerChunk is LVM's estimate of metadata per data chunk.
	thinMetadataPerChunk = 64

	// metadataHeadroom multiplies LVM's estimate: snapshots and fragmentation
	// use more metadata than a pool of plain volumes, and an OnDemand pool has
	// no dmeventd to extend it when it fills.
	metadataHeadroom = 2

	// minDataBytes is the data a freshly created pool gets at least.
	minDataBytes = gib
	// pvOverheadBytes covers the Physical Volume's own metadata at the head of
	// the file and the rounding to extents.
	pvOverheadBytes = 8 * mib
)

// PoolGeometry is the chunk size and metadata size a thin pool should be
// created with so that it can grow to limitBytes of data without its metadata
// running out: LVM's own sizing for a pool of that size, with headroom. LVM
// would size both for the small file the pool starts on, and a chunk size cannot
// be changed afterwards.
func PoolGeometry(limitBytes int64) (chunkBytes, metadataBytes int64) {
	chunk := int64(minChunkBytes)
	for chunk < maxChunkBytes && limitBytes/chunk*thinMetadataPerChunk > optimalMetadataSize {
		chunk *= 2
	}
	meta := max(minMetadataBytes, limitBytes/chunk*thinMetadataPerChunk) * metadataHeadroom
	meta = min(roundUpMiB(meta), maxMetadataBytes)
	return chunk, meta
}

// MinimalFileBytes is the smallest backing file a pool with metadataBytes of
// metadata can be created on: the metadata, LVM's spare copy of the same size,
// a little data and the Physical Volume's own overhead.
func MinimalFileBytes(metadataBytes int64) int64 {
	return 2*metadataBytes + minDataBytes + pvOverheadBytes
}

// InitialFileBytes is the size an OnDemand backing file is created with:
// initialBytes, but no less than the minimal file and no more than limitBytes.
// It fails when even the minimal file does not fit under limitBytes.
func InitialFileBytes(limitBytes, initialBytes, metadataBytes int64) (int64, error) {
	minimal := MinimalFileBytes(metadataBytes)
	if minimal > limitBytes {
		return 0, fmt.Errorf("sizeLimit of %d bytes is too small for OnDemand: the thin pool needs at least %d bytes (%d bytes of metadata, twice, and %d of data)",
			limitBytes, minimal, metadataBytes, minDataBytes)
	}
	return min(limitBytes, roundUpMiB(max(initialBytes, minimal))), nil
}

// Pool is what the budget needs to know about one OnDemand thin pool.
type Pool struct {
	// Key identifies the pool ("vg/pool").
	Key string
	// Filesystem identifies the filesystem its OnDemand backing file is on.
	Filesystem string

	// DataBytes is the current size of the pool's data.
	DataBytes int64
	// AllocatedBytes is the total size of the thin volumes and snapshots in it,
	// including any being created.
	AllocatedBytes int64
	// AllocationLimitPercent is the pool's allocationLimit (150 for 150%).
	AllocationLimitPercent int64

	// FileBytes is the current length of the OnDemand backing file.
	FileBytes int64
	// LimitBytes is its sizeLimit in bytes.
	LimitBytes int64
	// ServiceBytes is what the pool's metadata and spare metadata still need to
	// grow by, in whole extents (see Grower).
	ServiceBytes int64
}

// Filesystem is the free space of one filesystem holding OnDemand backing
// files.
type Filesystem struct {
	AvailableBytes int64
	// ReserveBytes must stay free (fileDevicesMinFreeSpacePercent).
	ReserveBytes int64
}

// Budget is what one pool may still take from its filesystem.
type Budget struct {
	// Obligation is the data the pool still needs for the volumes it has
	// already handed out to fit within its allocationLimit.
	Obligation int64
	// Service is the growth its metadata and spare metadata still need.
	Service int64
	// Share is its part of the free space left after every pool's obligation
	// and service.
	Share int64
	// Growth is how much its backing file may grow now: Obligation + Service +
	// Share as far as the filesystem has room above its reserve, and never past
	// LimitBytes.
	Growth int64
	// PotentialDataBytes is the size the pool's data can reach: what it has, what
	// is already promised and its share. availableSpace is computed from it.
	PotentialDataBytes int64
}

// Plan divides the free space of each filesystem between the OnDemand pools on
// it. What their volumes are already promised comes first, together with the
// metadata growth they need; only what is left is shared, in proportion to how
// much each pool still lacks to reach its sizeLimit. So growing one pool never
// takes space already promised to the volumes of another.
//
// The reserve is never spent, promises or not: the files of one filesystem grow
// by no more than it has above the reserve. When that is less than the
// promises, metadata comes first (it has no queue to fall back on), then the
// volumes' data, each in proportion; what is promised stays in the potential
// size all the same, because the volumes exist.
func Plan(pools []Pool, filesystems map[string]Filesystem) map[string]Budget {
	out := make(map[string]Budget, len(pools))

	byFS := make(map[string][]int)
	for i, p := range pools {
		byFS[p.Filesystem] = append(byFS[p.Filesystem], i)
	}
	fsNames := make([]string, 0, len(byFS))
	for name := range byFS {
		fsNames = append(fsNames, name)
	}
	sort.Strings(fsNames)

	for _, name := range fsNames {
		idx := byFS[name]
		fs := filesystems[name]
		avail := max(0, fs.AvailableBytes-fs.ReserveBytes)

		obligation := make([]int64, len(idx))
		service := make([]int64, len(idx))
		need := make([]int64, len(idx))
		var totalService, totalObligation, totalNeed int64
		for j, i := range idx {
			p := pools[i]
			limitPct := max(p.AllocationLimitPercent, 100)
			// The data the allocated volumes need at this allocationLimit.
			required := ceilMulDiv(p.AllocatedBytes, 100, limitPct)
			room := max(0, p.LimitBytes-p.FileBytes)
			service[j] = min(max(0, p.ServiceBytes), room)
			obligation[j] = min(max(0, required-p.DataBytes), room-service[j])
			need[j] = max(0, room-obligation[j]-service[j])
			totalService += service[j]
			totalObligation += obligation[j]
			totalNeed += need[j]
		}

		serviceGrant := grant(service, totalService, avail)
		avail -= sum(serviceGrant)
		obligationGrant := grant(obligation, totalObligation, avail)
		avail -= sum(obligationGrant)

		for j, i := range idx {
			p := pools[i]
			var share int64
			if totalNeed > 0 {
				share = min(need[j], mulDiv(avail, need[j], totalNeed))
			}
			out[p.Key] = Budget{
				Obligation:         obligation[j],
				Service:            service[j],
				Share:              share,
				Growth:             serviceGrant[j] + obligationGrant[j] + share,
				PotentialDataBytes: p.DataBytes + obligation[j] + share,
			}
		}
	}
	return out
}

// grant gives each want[j] in full when avail covers total, and in proportion
// otherwise.
func grant(want []int64, total, avail int64) []int64 {
	out := make([]int64, len(want))
	for j, w := range want {
		if total <= avail {
			out[j] = w
		} else {
			out[j] = mulDiv(avail, w, total)
		}
	}
	return out
}

func sum(v []int64) int64 {
	var s int64
	for _, x := range v {
		s += x
	}
	return s
}

// Step is how much a backing file grows in one go: stepPercent of its length,
// at least stepMinBytes, at most growth, in whole mebibytes.
func Step(fileBytes, stepPercent, stepMinBytes, growth int64) int64 {
	step := max(stepMinBytes, mulDiv(fileBytes, stepPercent, 100))
	step = min(step, growth)
	return step / mib * mib
}

func roundUpMiB(v int64) int64 {
	return roundUp(v, mib)
}

func roundUp(v, unit int64) int64 {
	return (v + unit - 1) / unit * unit
}

// mulDiv is a*b/c for non-negative a, b and positive c, exact in 128 bits; the
// result must fit in int64, which holds wherever it is used (b <= c).
func mulDiv(a, b, c int64) int64 {
	if c <= 0 || a <= 0 || b <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	q, _ := bits.Div64(hi, lo, uint64(c))
	return int64(q) //nolint:gosec // fits: the callers keep a*b/c within int64
}

// ceilMulDiv is a*b/c rounded up.
func ceilMulDiv(a, b, c int64) int64 {
	if c <= 0 || a <= 0 || b <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	q, r := bits.Div64(hi, lo, uint64(c))
	if r != 0 {
		q++
	}
	return int64(q) //nolint:gosec // fits: c >= b
}
