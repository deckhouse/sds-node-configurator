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

package thinpool

import (
	"math/big"
	"testing"
)

// The budget says what the metadata need, not whether the Volume Group has
// room for it. Below 50% occupancy no step is due, not even for metadata below
// the budget; from 50% one is due, the budget covered or not. The threshold
// is exact: 50% of 128 MiB is 67108864 bytes. That of the verdict, 80%, is
// JudgeMetadata's (TestJudgeMetadata).
func TestMetadataBudgetThresholds(t *testing.T) {
	const (
		mi = uint64(1) << 20
		ti = uint64(1) << 40
	)
	// 1 TiB at a 512 KiB chunk and 150% requires 256 MiB of metadata; with
	// 128 MiB the target is 256 MiB. At 64 GiB the pool requires 16 MiB, so
	// 128 MiB cover it and the target is twice the metadata.
	for _, tc := range []struct {
		name             string
		pool, used       uint64
		below, due, done bool
		target           uint64
	}{
		{name: "below_the_budget_barely_used", pool: ti, used: 1, below: true, target: 256 * mi},
		{name: "below_the_budget_just_below_half", pool: ti, used: 64*mi - 1, below: true, target: 256 * mi},
		{name: "below_the_budget_at_half", pool: ti, used: 64 * mi, below: true, due: true, target: 256 * mi},
		{name: "covered_just_below_half", pool: 64 << 30, used: 64*mi - 1, done: true, target: 256 * mi},
		{name: "covered_at_half", pool: 64 << 30, used: 64 * mi, due: true, target: 256 * mi},
		{name: "covered_at_80", pool: 64 << 30, used: 107374183, due: true, target: 256 * mi},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := MetadataBudget(tc.pool, 512<<10, new(big.Int), big.NewRat(3, 2), 128*mi, tc.used)
			if b.Below != tc.below || b.Due != tc.due || b.Settled() != tc.done {
				t.Fatalf("Below=%v Due=%v Settled=%v, want %v %v %v", b.Below, b.Due, b.Settled(), tc.below, tc.due, tc.done)
			}
			if b.Target != tc.target || b.Delta != tc.target-128*mi {
				t.Fatalf("Target=%d Delta=%d, want %d and %d", b.Target, b.Delta, tc.target, tc.target-128*mi)
			}
		})
	}
}

// The room a step takes is the growth of the metadata and of the spare that
// must cover the largest metadata of the group after it, both in whole
// extents, the lag the spare already has included: a step can cost more than
// two extents. The spare grows to the largest metadata of the group whatever
// pool the step is of, so a step of a small pool next to a larger one takes
// the whole lag of the spare behind the larger one; the step of the pool with
// the largest metadata takes the spare to its own size. Less than an extent
// below the LVM limit the metadata cannot grow.
func TestStepRoomAndLimit(t *testing.T) {
	const mi = uint64(1) << 20
	const e = 4 * mi
	for _, tc := range []struct {
		name                                  string
		target, current, spare, largest, want uint64
	}{
		{"spare_covers_the_step", 132 * mi, 128 * mi, 256 * mi, 128 * mi, e},
		{"spare_grows_with_the_step", 132 * mi, 128 * mi, 128 * mi, 128 * mi, 2 * e},
		{"spare_lags_behind", 132 * mi, 128 * mi, 88 * mi, 128 * mi, e + 44*mi},
		{"no_spare", 132 * mi, 128 * mi, 0, 128 * mi, e + 132*mi},
		{"target_rounded_up", 130 * mi, 128 * mi, 256 * mi, 128 * mi, e},
		{"already_at_target_spare_lags", 128 * mi, 128 * mi, 120 * mi, 128 * mi, 8 * mi},
		{"spare_lags_behind_a_larger_pool", 132 * mi, 128 * mi, 128 * mi, 1024 * mi, e + 896*mi},
		{"no_spare_next_to_a_larger_pool", 132 * mi, 128 * mi, 0, 1024 * mi, e + 1024*mi},
		{"spare_covers_a_larger_pool", 132 * mi, 128 * mi, 1024 * mi, 1024 * mi, e},
		{"step_past_the_largest", 132 * mi, 128 * mi, 128 * mi, 130 * mi, 2 * e},
		{"largest_rounded_up", 132 * mi, 128 * mi, 1024 * mi, 1022 * mi, e},
		{"largest_rounded_up_past_the_spare", 132 * mi, 128 * mi, 1020 * mi, 1022 * mi, 2 * e},
	} {
		if got := StepRoom(tc.target, tc.current, tc.spare, tc.largest, e); got != tc.want {
			t.Errorf("%s: StepRoom = %d, want %d", tc.name, got, tc.want)
		}
	}
	for _, tc := range []struct {
		name                         string
		spare, largest, extent, want uint64
	}{
		{"covered", 1024 * mi, 1024 * mi, e, 0},
		{"behind", 512 * mi, 1024 * mi, e, 512 * mi},
		{"none", 0, 1024 * mi, e, 1024 * mi},
		{"larger_never_shrinks", 2048 * mi, 1024 * mi, e, 0},
		{"rounded_up", 512 * mi, 1022 * mi, e, 512 * mi},
	} {
		if got := SpareGrowth(tc.spare, tc.largest, tc.extent); got != tc.want {
			t.Errorf("%s: SpareGrowth = %d, want %d", tc.name, got, tc.want)
		}
	}
	for _, tc := range []struct {
		metadata uint64
		want     bool
	}{{MaxMetadata, true}, {MaxMetadata - e + 1, true}, {MaxMetadata - e, false}, {MaxMetadata + 1, true}} {
		if got := AtLimit(tc.metadata, e); got != tc.want {
			t.Errorf("AtLimit(%d) = %v, want %v", tc.metadata, got, tc.want)
		}
	}
}

// The verdict is CriticalNotExtendable for metadata at least 80% occupied that
// cannot grow by one extent — the extent and the growth of the spare do not fit
// the free space, less than an extent is left to the LVM limit, or an
// extension failed — and Normal otherwise; with a figure missing there is none.
// It reads neither the budget nor the target of the step: a pool far below
// its budget with room for one extent is Normal.
//
// The pair spare_covers_one_extent and spare_lags_two_extents_free tells
// apart two simplifications of the cost of the step: "always two extents"
// gives the first Critical, "one extent, or two when the spare has to grow"
// gives the second Normal. They differ in the spare and in the free space:
// one free space cannot tell both, as the first needs less than two extents
// free and the second at least two.
//
// The occupancy is that of the measurement, the cost of the step that of the
// listing of the Volume Group: step_taken_after_the_measurement is a
// measurement of 120 of 128 MiB taken before a step brought the metadata
// volume and the spare to 132 MiB and left 4 MiB free. The next step costs an
// extent of each, 8 MiB, so the metadata are CriticalNotExtendable; the cost
// counted from the 128 MiB the measurement saw is one extent and fits.
func TestJudgeMetadata(t *testing.T) {
	const (
		mi = uint64(1) << 20
		ti = uint64(1) << 40
		e  = 4 * mi
	)
	u := func(v uint64) *uint64 { return &v }
	// 1 TiB at a 512 KiB chunk and 150% requires 256 MiB of metadata; the
	// pool has 128 MiB, 90% occupied, and the spare covers it with room for
	// an extent. 80% of 128 MiB is 107374182.4 bytes.
	base := MetadataFigures{PoolSize: ti, Chunk: 512 << 10, Allocated: new(big.Int), Limit: big.NewRat(3, 2), MetadataSize: 128 * mi, MetadataUsed: u(128 * mi * 9 / 10),
		MetadataVolume: 128 * mi, VGFree: e, Extent: e, Spare: 256 * mi}
	for _, tc := range []struct {
		name   string
		change func(*MetadataFigures)
		want   MetadataVerdict
	}{
		{"spare_covers_one_extent", func(*MetadataFigures) {}, MetadataVerdictNormal},
		{"spare_covers_no_extent_free", func(f *MetadataFigures) { f.VGFree = e - 1 }, MetadataVerdictCriticalNotExtendable},
		{"spare_grows_by_the_extent", func(f *MetadataFigures) { f.Spare, f.VGFree = 128*mi, 2*e }, MetadataVerdictNormal},
		{"spare_grows_by_the_extent_one_short", func(f *MetadataFigures) { f.Spare, f.VGFree = 128*mi, 2*e-1 }, MetadataVerdictCriticalNotExtendable},
		{"spare_lags_two_extents_free", func(f *MetadataFigures) { f.Spare, f.VGFree = 88*mi, 2*e }, MetadataVerdictCriticalNotExtendable},
		{"spare_lags_room_for_the_lag", func(f *MetadataFigures) { f.Spare, f.VGFree = 88*mi, e+44*mi }, MetadataVerdictNormal},
		// Another pool of the group has 1 GiB of metadata, and the spare grows
		// to it with the step of this one.
		{"spare_behind_a_larger_pool_room_for_the_lag", func(f *MetadataFigures) { f.LargestMetadata, f.VGFree = 1024*mi, e+768*mi }, MetadataVerdictNormal},
		{"spare_behind_a_larger_pool_one_short", func(f *MetadataFigures) { f.LargestMetadata, f.VGFree = 1024*mi, e+768*mi-1 }, MetadataVerdictCriticalNotExtendable},
		{"spare_covers_a_larger_pool", func(f *MetadataFigures) { f.LargestMetadata, f.Spare = 1024*mi, 1024*mi }, MetadataVerdictNormal},
		{"occupied_at_the_lvm_limit", func(f *MetadataFigures) {
			f.MetadataSize, f.MetadataVolume, f.MetadataUsed, f.Spare, f.VGFree = MaxMetadata, MaxMetadata, u(MaxMetadata), MaxMetadata, 1<<40
		}, MetadataVerdictCriticalNotExtendable},
		{"occupied_less_than_an_extent_below_the_limit", func(f *MetadataFigures) {
			f.MetadataSize, f.MetadataVolume, f.MetadataUsed, f.Spare, f.VGFree = MaxMetadata-e+mi, MaxMetadata-e+mi, u(MaxMetadata-e), MaxMetadata, 1<<40
		}, MetadataVerdictCriticalNotExtendable},
		{"step_taken_after_the_measurement", func(f *MetadataFigures) {
			f.MetadataUsed, f.MetadataVolume, f.Spare, f.VGFree = u(120*mi), 132*mi, 132*mi, e
		}, MetadataVerdictCriticalNotExtendable},
		{"step_taken_after_the_measurement_room_for_the_next", func(f *MetadataFigures) {
			f.MetadataUsed, f.MetadataVolume, f.Spare, f.VGFree = u(120*mi), 132*mi, 132*mi, 2*e
		}, MetadataVerdictNormal},
		{"volume_at_the_limit_after_the_measurement", func(f *MetadataFigures) {
			f.MetadataVolume, f.Spare, f.VGFree = MaxMetadata, MaxMetadata, 1<<40
		}, MetadataVerdictCriticalNotExtendable},
		// 4096 of 5120 blocks of 4 KiB, exactly 80%, as device-mapper counts
		// them, and no extent free.
		{"exactly_at_the_threshold_without_room", func(f *MetadataFigures) {
			f.MetadataSize, f.MetadataVolume, f.MetadataUsed, f.Spare, f.VGFree = 20*mi, 20*mi, u(16*mi), 20*mi, 0
		}, MetadataVerdictCriticalNotExtendable},
		{"room_unknown", func(f *MetadataFigures) { f.RoomUnknown, f.VGFree = true, 0 }, MetadataVerdictUnknown},
		{"room_unknown_failed", func(f *MetadataFigures) { f.RoomUnknown, f.ExtensionFailed = true, true }, MetadataVerdictCriticalNotExtendable},
		{"room_unknown_at_the_limit", func(f *MetadataFigures) {
			f.RoomUnknown, f.MetadataVolume, f.Spare, f.VGFree = true, MaxMetadata, MaxMetadata, 1<<40
		}, MetadataVerdictCriticalNotExtendable},
		{"room_unknown_below_the_threshold", func(f *MetadataFigures) { f.RoomUnknown, f.MetadataUsed = true, u(107374182) }, MetadataVerdictNormal},
		{"no_metadata_volume", func(f *MetadataFigures) { f.MetadataVolume = 0 }, MetadataVerdictUnknown},
		{"no_metadata_volume_failed", func(f *MetadataFigures) { f.MetadataVolume, f.ExtensionFailed = 0, true }, MetadataVerdictCriticalNotExtendable},
		{"no_metadata_volume_below_the_threshold", func(f *MetadataFigures) { f.MetadataVolume, f.MetadataUsed = 0, u(107374182) }, MetadataVerdictNormal},
		{"occupied_with_room_failed", func(f *MetadataFigures) { f.ExtensionFailed = true }, MetadataVerdictCriticalNotExtendable},
		{"at_the_threshold_failed", func(f *MetadataFigures) { f.MetadataUsed, f.ExtensionFailed = u(107374183), true }, MetadataVerdictCriticalNotExtendable},
		{"below_the_threshold_failed", func(f *MetadataFigures) { f.MetadataUsed, f.ExtensionFailed = u(107374182), true }, MetadataVerdictNormal},
		{"below_the_threshold_without_room", func(f *MetadataFigures) { f.MetadataUsed, f.VGFree = u(107374182), 0 }, MetadataVerdictNormal},
		{"half_occupied_without_room", func(f *MetadataFigures) { f.MetadataUsed, f.VGFree = u(64*mi), 0 }, MetadataVerdictNormal},
		{"measured_empty_without_room", func(f *MetadataFigures) { f.MetadataUsed, f.VGFree = u(0), 0 }, MetadataVerdictNormal},
		{"far_below_the_budget_one_extent_free", func(f *MetadataFigures) { f.PoolSize = 16 * ti }, MetadataVerdictNormal},
		{"no_occupancy", func(f *MetadataFigures) { f.MetadataUsed, f.VGFree, f.ExtensionFailed = nil, 0, true }, MetadataVerdictUnknown},
		{"no_metadata_size", func(f *MetadataFigures) { f.MetadataSize, f.VGFree = 0, 0 }, MetadataVerdictUnknown},
		{"no_extent", func(f *MetadataFigures) { f.Extent, f.VGFree = 0, 0 }, MetadataVerdictUnknown},
		{"no_chunk_judged_alike", func(f *MetadataFigures) { f.Chunk, f.Allocated, f.Limit, f.VGFree = 0, nil, nil, 0 }, MetadataVerdictCriticalNotExtendable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := base
			tc.change(&f)
			if got := JudgeMetadata(f); got != tc.want {
				t.Fatalf("JudgeMetadata = %v, want %v", got, tc.want)
			}
		})
	}
}

// The occupancy of the metadata of a pool is published in cells of 0.1% of the
// metadata, at least 128 KiB, rounded up and capped at the size: the cell of
// the data (CellUpperBound, at least 64 MiB) would be most or all of the
// metadata of an ordinary pool.
func TestMetadataCellUpperBound(t *testing.T) {
	const (
		ki = uint64(1) << 10
		mi = uint64(1) << 20
	)
	// 128 MiB of metadata: the cell is 0.1% of them rounded up, 134218 bytes.
	const large, cell = 128 * mi, uint64(134218)
	// 16 MiB of metadata: 0.1% is 16778 bytes, so the cell is the 128 KiB floor.
	const small = 16 * mi
	for _, tc := range []struct{ used, declared, want uint64 }{
		{0, large, 0},
		{1, large, cell},
		{cell, large, cell},
		{cell + 1, large, 2 * cell},
		{999 * cell, large, 999 * cell},
		{999*cell + 1, large, large},
		{large, large, large},
		{1, small, 128 * ki},
		{128 * ki, small, 128 * ki},
		{128*ki + 1, small, 256 * ki},
		{small - 1, small, small},
		{1, 0, 0},
	} {
		if got := MetadataCellUpperBound(tc.used, tc.declared); got != tc.want {
			t.Errorf("used %d of %d: %d, want %d", tc.used, tc.declared, got, tc.want)
		}
	}
}

// A thin volume whose size is not a multiple of the chunk of its pool has its
// last chunk mapped whole, past the end of the volume: written in full, it
// takes more of the pool than its size, and the kernel counts all of it. Its
// published occupancy is still its size; the rest is the pool's.
func TestCellUpperBoundPastTheEnd(t *testing.T) {
	const (
		ki = uint64(1) << 10
		mi = uint64(1) << 20
		gi = uint64(1) << 30
	)
	// mapped is the size of every chunk of a volume of size declared.
	mapped := func(declared, chunk uint64) uint64 {
		return (declared + chunk - 1) / chunk * chunk
	}
	for _, tc := range []struct {
		name            string
		declared, chunk uint64
	}{
		// A 4 MiB volume in a pool with 768 KiB chunks: 6 chunks, 4.5 MiB.
		{"below the cell floor", 4 * mi, 768 * ki},
		// 100 GiB and 4 KiB: the cell is 0.1% of it, 61440 bytes of the
		// last 64 KiB chunk lie past the end.
		{"cell of 0.1%", 100*gi + 4*ki, 64 * ki},
		// With 1 GiB chunks almost all of the last chunk lies past the end,
		// about ten cells of the volume.
		{"tail of many cells", 100*gi + 4*ki, gi},
	} {
		t.Run(tc.name, func(t *testing.T) {
			used := mapped(tc.declared, tc.chunk)
			if used <= tc.declared {
				t.Fatalf("the case does not map past the end: %d of %d", used, tc.declared)
			}
			if got := CellUpperBound(used, tc.declared); got != tc.declared {
				t.Errorf("used %d of %d: %d, want %d", used, tc.declared, got, tc.declared)
			}
		})
	}
}
