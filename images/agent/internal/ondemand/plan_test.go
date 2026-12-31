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

package ondemand

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The same sizing LVM picks for a pool of that size (measured on a test
// cluster with LVM 2.03.11–2.03.42), with the metadata doubled.
func TestPoolGeometry(t *testing.T) {
	for _, tc := range []struct {
		limit, chunk, meta int64
	}{
		{4 * gib, 64 << 10, 2 * 4 * mib},
		{100 * gib, 64 << 10, 2 * 100 * mib},
		{1 << 40, 512 << 10, 2 * 128 * mib},
		{4 << 40, 2 << 20, 2 * 128 * mib},
		{512 * mib, 64 << 10, 2 * minMetadataBytes},
	} {
		chunk, meta := PoolGeometry(tc.limit)
		assert.Equal(t, tc.chunk, chunk, "chunk for %d", tc.limit)
		assert.Equal(t, tc.meta, meta, "metadata for %d", tc.limit)
	}
}

func TestInitialFileBytes(t *testing.T) {
	_, meta := PoolGeometry(1 << 40)

	got, err := InitialFileBytes(1<<40, 4*gib, meta)
	require.NoError(t, err)
	assert.Equal(t, 4*gib, got, "initialSize when it holds the minimal pool")

	got, err = InitialFileBytes(1<<40, gib, meta)
	require.NoError(t, err)
	assert.Equal(t, MinimalFileBytes(meta), got, "no smaller than the minimal pool")

	got, err = InitialFileBytes(3*gib, 4*gib, 8*mib)
	require.NoError(t, err)
	assert.Equal(t, 3*gib, got, "no larger than sizeLimit")

	_, err = InitialFileBytes(gib, gib, meta)
	assert.Error(t, err, "a sizeLimit that cannot hold even the minimal pool")
}

func TestSnapshotCannotCreateOnDemandSpace(t *testing.T) {
	p := Pool{Key: "a", Filesystem: "fs", DataBytes: 4 * gib, FileBytes: 4 * gib, LimitBytes: 20 * gib, AllocationLimitPercent: 100}
	for _, free := range []int64{0, gib, 3*gib - mib, 12 * gib} {
		fs := map[string]Filesystem{"fs": {AvailableBytes: free + gib, ReserveBytes: gib}}
		for _, other := range []int64{0, 3 * gib, 20 * gib} {
			q := p
			q.Key, q.AllocatedBytes = "b", other
			for _, limit := range []int64{100, 150, 200} {
				p.AllocationLimitPercent = limit
				var before int64
				for _, charge := range []int64{0, mib, gib, 5 * gib} {
					p.AllocatedBytes = 5*gib + charge
					b := Plan([]Pool{p, q}, fs)[p.Key]
					require.LessOrEqual(t, b.PotentialDataBytes, p.DataBytes+b.Growth)
					left := b.PotentialDataBytes*limit/100 - p.AllocatedBytes
					if charge == 0 {
						before = left
					}
					require.LessOrEqual(t, left, before)
				}
			}
		}
	}
}

func TestPlan(t *testing.T) {
	t.Run("promised data comes first, the rest is shared by need", func(t *testing.T) {
		// Pool a has 14Gi of volumes on 4Gi of data at 100%: it is owed 10Gi.
		// The filesystem has 30Gi above the reserve: 10Gi go to a, the other
		// 20Gi are shared between a (needs 86Gi more) and b (needs 6Gi more).
		pools := []Pool{
			{Key: "a", Filesystem: "fs1", DataBytes: 4 * gib, AllocatedBytes: 14 * gib, AllocationLimitPercent: 100, FileBytes: 4 * gib, LimitBytes: 100 * gib},
			{Key: "b", Filesystem: "fs1", DataBytes: 4 * gib, AllocatedBytes: 0, AllocationLimitPercent: 150, FileBytes: 4 * gib, LimitBytes: 10 * gib},
		}
		got := Plan(pools, map[string]Filesystem{"fs1": {AvailableBytes: 40 * gib, ReserveBytes: 10 * gib}})

		a, b := got["a"], got["b"]
		assert.Equal(t, 10*gib, a.Obligation)
		assert.Zero(t, b.Obligation)
		assert.InDelta(t, 20*gib, a.Share+b.Share, 2, "the rest is shared (up to rounding)")
		assert.LessOrEqual(t, b.Share, 6*gib)
		assert.Equal(t, a.Obligation+a.Share, a.Growth)
		assert.Equal(t, 4*gib+a.Obligation+a.Share, a.PotentialDataBytes)
		assert.LessOrEqual(t, a.Growth+b.Growth, 30*gib, "never more than the filesystem has above the reserve")
	})

	t.Run("not enough even for the promises", func(t *testing.T) {
		pools := []Pool{{Key: "a", Filesystem: "fs1", DataBytes: 4 * gib, AllocatedBytes: 20 * gib, AllocationLimitPercent: 100, FileBytes: 4 * gib, LimitBytes: 100 * gib}}
		got := Plan(pools, map[string]Filesystem{"fs1": {AvailableBytes: 12 * gib, ReserveBytes: 10 * gib}})
		assert.Zero(t, got["a"].Share)
		assert.Equal(t, 16*gib, got["a"].Obligation, "the obligation survives the shortage")
		assert.Equal(t, 6*gib, got["a"].PotentialDataBytes)
		assert.Equal(t, 2*gib, got["a"].Growth, "but the file grows by no more than there is above the reserve")
	})

	t.Run("short of the promises: metadata first, then data, in proportion", func(t *testing.T) {
		pools := []Pool{
			{Key: "a", Filesystem: "fs1", DataBytes: 4 * gib, AllocatedBytes: 8 * gib, AllocationLimitPercent: 100, FileBytes: 4 * gib, LimitBytes: 100 * gib, ServiceBytes: gib},
			{Key: "b", Filesystem: "fs1", DataBytes: 4 * gib, AllocatedBytes: 12 * gib, AllocationLimitPercent: 100, FileBytes: 4 * gib, LimitBytes: 100 * gib},
		}
		got := Plan(pools, map[string]Filesystem{"fs1": {AvailableBytes: 7 * gib}})
		assert.Equal(t, gib+2*gib, got["a"].Growth, "a: its metadata, then a third of the 6Gi left (owed 4Gi of 12Gi)")
		assert.Equal(t, 4*gib, got["b"].Growth)
		assert.LessOrEqual(t, got["a"].Growth+got["b"].Growth, 7*gib)
	})

	t.Run("metadata growth is set aside, and the limit caps everything", func(t *testing.T) {
		pools := []Pool{{Key: "a", Filesystem: "fs1", DataBytes: 4 * gib, AllocationLimitPercent: 150,
			FileBytes: 9 * gib, LimitBytes: 10 * gib, ServiceBytes: 128 * mib}}
		got := Plan(pools, map[string]Filesystem{"fs1": {AvailableBytes: 100 * gib}})
		assert.Equal(t, 128*mib, got["a"].Service)
		assert.Equal(t, gib, got["a"].Growth, "never past sizeLimit")
		assert.Equal(t, 4*gib+got["a"].Share, got["a"].PotentialDataBytes)
	})

	t.Run("filesystems are budgeted separately", func(t *testing.T) {
		pools := []Pool{
			{Key: "a", Filesystem: "fs1", DataBytes: gib, AllocationLimitPercent: 150, FileBytes: gib, LimitBytes: 50 * gib},
			{Key: "b", Filesystem: "fs2", DataBytes: gib, AllocationLimitPercent: 150, FileBytes: gib, LimitBytes: 50 * gib},
		}
		got := Plan(pools, map[string]Filesystem{"fs1": {AvailableBytes: 5 * gib}, "fs2": {AvailableBytes: 30 * gib}})
		assert.Equal(t, 5*gib, got["a"].Growth)
		assert.Equal(t, 30*gib, got["b"].Growth)
	})

	t.Run("no overflow on huge filesystems", func(t *testing.T) {
		pools := []Pool{
			{Key: "a", Filesystem: "fs1", AllocationLimitPercent: 150, LimitBytes: math.MaxInt64 / 2},
			{Key: "b", Filesystem: "fs1", AllocationLimitPercent: 150, LimitBytes: math.MaxInt64 / 2},
		}
		got := Plan(pools, map[string]Filesystem{"fs1": {AvailableBytes: math.MaxInt64 / 2}})
		assert.Positive(t, got["a"].Share)
		assert.LessOrEqual(t, got["a"].Share+got["b"].Share, int64(math.MaxInt64/2))
	})
}

func TestStep(t *testing.T) {
	assert.Equal(t, 2*gib, Step(4*gib, 25, 2*gib, 100*gib), "the minimum step")
	assert.Equal(t, 10*gib, Step(40*gib, 25, 2*gib, 100*gib), "a quarter of the file")
	assert.Equal(t, gib, Step(40*gib, 25, 2*gib, gib), "no more than the budget allows")
	assert.Zero(t, Step(4*gib, 25, 2*gib, 0))
}
