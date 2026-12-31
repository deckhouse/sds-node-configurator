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
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

const shareExtent = uint64(4 << 20)

// shareBlock is the block of the metadata of a thin pool the kernel counts
// their occupancy in, and LVM prints the percentage of.
const shareBlock = uint64(4 << 10)

// blocksOf rounds bytes up to whole blocks of device-mapper.
func blocksOf(bytes uint64) uint64 { return (bytes + shareBlock - 1) / shareBlock * shareBlock }

// sharePools are n pools of 16 to 112 MiB of metadata, 50% to 99% occupied
// in whole blocks of device-mapper, as a measurement reads them, so each is
// at least half occupied and takes part without a snapshot; their target is
// twice their metadata, and every fifth one has a budget above that which is
// not a whole number of extents. Every seventh one is barely occupied and
// takes part for the snapshots that ask it for metadata.
func sharePools(n int) []metadataShareInput {
	pools := make([]metadataShareInput, 0, n)
	for i := range n {
		size := uint64(16+(i*7%25)*4) << 20
		p := metadataShareInput{pool: fmt.Sprintf("pool-%03d", i), size: size, used: blocksOf(size * uint64(50+i*13%50) / 100), target: 2 * size}
		if i%5 == 4 {
			p.target = 2*size + 3*shareExtent + shareExtent/2
		}
		if i%7 == 6 {
			p.used, p.need = blocksOf(size/10), size/2
			p.target = max(p.target, p.size+p.need)
		}
		pools = append(pools, p)
	}
	return pools
}

// shareGroup is a group whose free space covers about 40% of what the pools
// ask for, and whose spare covers the largest metadata now.
func shareGroup(pools []metadataShareInput) metadataShareGroup {
	group := metadataShareGroup{extent: shareExtent}
	wanted := uint64(0)
	for _, p := range pools {
		wanted += p.limit()
		group.largest = max(group.largest, p.size)
	}
	group.spare = group.largest
	group.free = (wanted*2/5 + 64<<20) / shareExtent * shareExtent
	return group
}

// referenceLevel is the level p of the pools above it, by its definition,
// written apart from divideMetadataRoom: in floating point, the pools taken by
// occupancy while the next one is above the level, the pools that reach their
// target taken out with what they get, until none does. It returns the level
// and the pools that reached their target.
func referenceLevel(pools []metadataShareInput, room uint64) (float64, map[string]bool) {
	capped := map[string]bool{}
	for {
		var rest []metadataShareInput
		left := float64(room)
		for _, p := range pools {
			if capped[p.pool] {
				left -= float64(p.limit())
			} else {
				rest = append(rest, p)
			}
		}
		slices.SortFunc(rest, func(a, b metadataShareInput) int {
			ra, rb := float64(a.load())/float64(a.size), float64(b.load())/float64(b.size)
			switch {
			case ra > rb:
				return -1
			case ra < rb:
				return 1
			}
			if a.pool < b.pool {
				return -1
			}
			return 1
		})
		sum, scale := 0.0, left
		level := math.Inf(1)
		var above []metadataShareInput
		for _, p := range rest {
			if len(above) > 0 && float64(p.load())/float64(p.size) <= sum/scale {
				break
			}
			above = append(above, p)
			sum += float64(p.load())
			scale += float64(p.size)
			level = sum / scale
		}
		reached := false
		for _, p := range above {
			if float64(p.load())/level-float64(p.size) > float64(p.limit()) {
				capped[p.pool] = true
				reached = true
			}
		}
		if !reached {
			return level, capped
		}
	}
}

// checkShares checks a division against its definition and returns the
// lines of its table.
func checkShares(t *testing.T, group metadataShareGroup, pools []metadataShareInput, got metadataShares) []string {
	t.Helper()
	e := group.extent
	// Whole extents, rounded down, and the steps with the growth of the spare
	// within the free space.
	spent, largest := uint64(0), group.largest
	for _, p := range pools {
		step := got.steps[p.pool]
		require.Zero(t, step%e, "%s: the step %d is not a whole number of extents", p.pool, step)
		spent += step
		largest = max(largest, p.size+step)
		require.LessOrEqual(t, p.size+step, thinpool.MaxMetadata, "%s: past the LVM limit", p.pool)
	}
	// The growth of the spare is that of the largest metadata after the
	// steps, once for the group, and none without a step.
	growth := spareGrowthAfter(group, largest)
	if spent == 0 {
		growth = 0
	}
	require.Equal(t, growth, got.spare, "the growth of the spare")
	require.LessOrEqual(t, spent+growth, group.free, "the steps and the spare past the free space")
	// The levelled shares, the cap at the target and the single extents, on
	// the level counted by its definition at the room the division found.
	level, capped := referenceLevel(pools, got.room)
	order := slices.Clone(pools)
	slices.SortFunc(order, compareMetadataLoad)
	singles := 0
	var candidates []metadataShareInput
	for _, p := range order {
		step := got.steps[p.pool]
		share := 0.0
		if capped[p.pool] {
			share = float64(p.limit())
		} else if x := float64(p.load())/level - float64(p.size); x > 0 {
			share = x
		}
		rounded := uint64(share) / e * e
		if thinpool.AtLimit(p.size, e) {
			require.Zero(t, step, "%s: less than an extent below the LVM limit", p.pool)
			continue
		}
		if rounded >= e {
			// The levelled share, or the step to the target, rounded down;
			// the float level may put a share right at a boundary, so one
			// extent either way.
			require.InDelta(t, float64(rounded), float64(step), float64(e), "%s: share %.0f, level %.6f", p.pool, share, level)
			continue
		}
		require.Contains(t, []uint64{0, e}, step, "%s", p.pool)
		candidates = append(candidates, p)
	}
	// A share rounded to zero gets one extent, in the order of occupancy,
	// when the extent and the growth of the spare it brings fit what the
	// steps before it left of the free space; when they do not, the next pool
	// is tried. The steps before the first of them are the levelled ones.
	before, top := uint64(0), group.largest
	for _, p := range order {
		if !slices.ContainsFunc(candidates, func(c metadataShareInput) bool { return c.pool == p.pool }) {
			before += got.steps[p.pool]
			top = max(top, p.size+got.steps[p.pool])
		}
	}
	for _, p := range candidates {
		cost := func(steps, largest uint64) uint64 {
			if steps == 0 {
				return 0
			}
			return steps + spareGrowthAfter(group, largest)
		}
		fits := cost(before+e, max(top, p.size+e)) <= group.free
		if fits {
			require.Equal(t, e, got.steps[p.pool], "%s went without an extent although it and the growth of the spare fit", p.pool)
			before, top = before+e, max(top, p.size+e)
			singles++
		} else {
			require.Zero(t, got.steps[p.pool], "%s got an extent that, with the growth of the spare, does not fit", p.pool)
		}
	}
	lines := []string{fmt.Sprintf("group: free %d, extent %d, spare %d, largest %d -> room %d, spare growth %d, left free %d, level %.4f, single extents %d",
		group.free, e, group.spare, group.largest, got.room, got.spare, group.free-spent-got.spare, level, singles)}
	for _, p := range order {
		step := got.steps[p.pool]
		lines = append(lines, fmt.Sprintf("| %s | %d | %d | %.2f%% | %d | %d | %d | %.2f%% |", p.pool, p.size, p.used, 100*float64(p.used)/float64(p.size), p.need, p.target, step,
			100*float64(p.load())/float64(p.size+step)))
	}
	return lines
}

// The division on 1, 2, 3, 4, 5, 10, 20, 30, 40, 50 and 100 pools: each is
// checked against its definition — the level, whole extents rounded down, the
// single extents, the growth of the spare taken once — against the same pools
// in another order, and printed as a table, input to result.
func TestMetadataSharesTable(t *testing.T) {
	for _, n := range []int{1, 2, 3, 4, 5, 10, 20, 30, 40, 50, 100} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			pools := sharePools(n)
			group := shareGroup(pools)
			got := divideMetadataRoom(group, pools)
			lines := checkShares(t, group, pools, got)
			reversed := slices.Clone(pools)
			slices.Reverse(reversed)
			rotated := append(slices.Clone(pools[n/2:]), pools[:n/2]...)
			for _, other := range [][]metadataShareInput{reversed, rotated} {
				require.Equal(t, got, divideMetadataRoom(group, other), "the order of the input changed the division")
			}
			t.Logf("pools %d; %s", n, lines[0])
			t.Log("| pool | metadata | used | occupancy | snapshot need | target | step | occupancy after |")
			for _, line := range lines[1:] {
				t.Log(line)
			}
		})
	}
}

// Pools of equal occupancy are told apart by name, ascending, and the last
// extent goes to the first of them, whatever the order of the input.
func TestMetadataSharesTieGoesToTheFirstName(t *testing.T) {
	e := shareExtent
	pools := []metadataShareInput{
		{pool: "c", size: 64 << 20, used: 48 << 20, target: 128 << 20},
		{pool: "a", size: 64 << 20, used: 48 << 20, target: 128 << 20},
		{pool: "b", size: 64 << 20, used: 48 << 20, target: 128 << 20},
	}
	// Two extents for three pools, the spare covering every step.
	group := metadataShareGroup{free: 2 * e, extent: e, spare: 1 << 30, largest: 64 << 20}
	for _, order := range [][]metadataShareInput{pools, {pools[1], pools[2], pools[0]}, {pools[2], pools[0], pools[1]}} {
		got := divideMetadataRoom(group, order)
		require.Equal(t, map[string]uint64{"a": e, "b": e, "c": 0}, got.steps)
		checkShares(t, group, order, got)
	}
}

// A pool that reaches its target gets the step to it, rounded down to whole
// extents although its target is not a whole number of extents away, and the
// level of the others is counted again without it: what it does not take goes
// to them.
func TestMetadataSharesCapAtTheTarget(t *testing.T) {
	e := shareExtent
	small := metadataShareInput{pool: "small", size: 16 << 20, used: 15 << 20, target: 16<<20 + 2*e + e/2}
	large := metadataShareInput{pool: "large", size: 256 << 20, used: 160 << 20, target: 512 << 20}
	group := metadataShareGroup{free: 64 * e, extent: e, spare: 1 << 30, largest: 256 << 20}
	got := divideMetadataRoom(group, []metadataShareInput{small, large})
	checkShares(t, group, []metadataShareInput{small, large}, got)
	// small reaches its target: 2.5 extents, of which its step takes 2.
	// large takes the rest of the 64 extents, 61.5, rounded down to 61; the
	// half extent small leaves stays free, as does that of large.
	require.Equal(t, 2*e, got.steps["small"], "the step to the target, rounded down")
	require.Equal(t, 61*e, got.steps["large"], "the rest of the room goes to the other pool")
}

// No step takes metadata past the LVM limit: a pool less than an extent below
// it gets nothing, neither by its share nor as a single extent.
func TestMetadataSharesStopBelowTheLVMLimit(t *testing.T) {
	e := shareExtent
	near := metadataShareInput{pool: "near", size: thinpool.MaxMetadata - e/2, used: thinpool.MaxMetadata - e, target: thinpool.MaxMetadata}
	other := metadataShareInput{pool: "other", size: 64 << 20, used: 40 << 20, target: 128 << 20}
	group := metadataShareGroup{free: 1 << 30, extent: e, spare: thinpool.MaxMetadata, largest: near.size}
	got := divideMetadataRoom(group, []metadataShareInput{near, other})
	checkShares(t, group, []metadataShareInput{near, other}, got)
	require.Zero(t, got.steps["near"])
	require.Equal(t, uint64(64<<20), got.steps["other"])
}

// The growth of the spare is taken once for the group, by the largest metadata
// after the steps: taken for each pool, three pools would leave two growths of
// the spare unused; not taken, the steps and the spare would not fit.
func TestMetadataSharesTakeTheSpareOnce(t *testing.T) {
	e := shareExtent
	var pools []metadataShareInput
	for _, name := range []string{"a", "b", "c"} {
		pools = append(pools, metadataShareInput{pool: name, size: 64 << 20, used: 60 << 20, target: 1 << 30})
	}
	group := metadataShareGroup{free: 200 * e, extent: e, spare: 64 << 20, largest: 64 << 20}
	got := divideMetadataRoom(group, pools)
	checkShares(t, group, pools, got)
	spent := uint64(0)
	for _, step := range got.steps {
		spent += step
	}
	require.Positive(t, got.spare, "the steps must grow the spare for the case to tell anything")
	require.Less(t, group.free-spent-got.spare, 3*e, "free space left unused past the rounding of three steps")
}

// spareGrowthAfter is the growth the spare of the group needs to cover the
// largest metadata of the group, largest, in whole extents.
func spareGrowthAfter(group metadataShareGroup, largest uint64) uint64 {
	if largest%group.extent != 0 {
		largest += group.extent - largest%group.extent
	}
	if largest > group.spare {
		return largest - group.spare
	}
	return 0
}

// A single extent goes, in the order of occupancy, to the first pool whose
// extent fits with the growth of the spare it brings, and not to none when
// the first does not: here the extent of the fuller pool would take the spare
// past 128 MiB, an extent more than the 4 MiB free, while that of the other
// pool leaves the spare covering it.
func TestMetadataSharesGiveTheSingleExtentToAPoolItFits(t *testing.T) {
	e := shareExtent
	fuller := metadataShareInput{pool: "fuller", size: 128 << 20, used: 120 << 20, target: 256 << 20}
	other := metadataShareInput{pool: "other", size: 64 << 20, used: 56 << 20, target: 128 << 20}
	group := metadataShareGroup{free: e, extent: e, spare: 128 << 20, largest: 128 << 20}
	for _, order := range [][]metadataShareInput{{fuller, other}, {other, fuller}} {
		got := divideMetadataRoom(group, order)
		require.Equal(t, map[string]uint64{"fuller": 0, "other": e}, got.steps)
		require.Zero(t, got.spare)
		checkShares(t, group, order, got)
	}
}

// A division that gives no step grows no spare, whatever lag the spare has
// behind the largest metadata of the group: here 4 MiB are free, and covering
// the 16 MiB of metadata would take 12 MiB of spare before any step.
func TestMetadataSharesWithoutAStepGrowNoSpare(t *testing.T) {
	e := shareExtent
	pools := []metadataShareInput{{pool: "a", size: 16 << 20, used: 12 << 20, target: 32 << 20}}
	group := metadataShareGroup{free: e, extent: e, spare: 4 << 20, largest: 16 << 20}
	got := divideMetadataRoom(group, pools)
	require.Equal(t, map[string]uint64{"a": 0}, got.steps)
	require.Zero(t, got.spare, "no step, no growth of the spare")
	checkShares(t, group, pools, got)
}
