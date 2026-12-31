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

package thinpoolusage

import (
	"bufio"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

const (
	kib = uint64(1) << 10
	mib = uint64(1) << 20
)

func quantity(n uint64) resource.Quantity { return *resource.NewQuantity(int64(n), resource.BinarySI) }

// readInterrupted reads a block of lvs -a from testdata/lvs-interrupted: the
// Volume Group probeh1 on a loop device, with the thin pool pool of 64 MiB in
// chunks of 64 KiB, its metadata of 4 MiB, and thin volumes of 48 MiB, listed
// by LVM 2.03.16 before or after an LVM command on it was killed on its resume
// of a device-mapper device. The block is the output of lvs as it was printed:
// the columns LV, Attr, Data%, Meta% and Suspended. The sizes, which the block
// does not show, are those of the Volume Group as it was created.
func readInterrupted(t *testing.T, name string) []internal.LVData {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "lvs-interrupted", name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lvs []internal.LVData
	var data, meta, suspended int
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "LVS_EXIT"):
			return lvs
		case strings.Contains(line, "LV ") && strings.Contains(line, "Attr"):
			data, meta, suspended = strings.Index(line, "Data%"), strings.Index(line, "Meta%"), strings.Index(line, "Suspended")
			continue
		case data == 0 || len(line) < suspended:
			continue
		}
		fields := strings.Fields(line)
		lv := internal.LVData{VGName: "probeh1", LVName: fields[0], LVAttr: fields[1],
			DataPercent: strings.TrimSpace(line[data:meta]), MetadataPercent: strings.TrimSpace(line[meta:suspended])}
		switch strings.Trim(fields[0], "[]") {
		case "pool":
			lv.LVSize, lv.ChunkSize, lv.MetadataLv = quantity(64*mib), quantity(64*kib), "[pool_tmeta]"
		case "pool_tdata":
			lv.LVSize = quantity(64 * mib)
		case "pool_tmeta", "lvol0_pmspare":
			lv.LVSize = quantity(4 * mib)
		default:
			lv.LVSize, lv.PoolName = quantity(48*mib), "pool"
		}
		lvs = append(lvs, lv)
	}
	t.Fatalf("%s: no end of the lvs block", name)
	return nil
}

func classifyOne(t *testing.T, lvs []internal.LVData) Pool {
	t.Helper()
	pools := Classify(lvs, map[string]struct{}{"probeh1": {}}, nil)
	if len(pools) != 1 {
		t.Fatalf("%d pools, want the pool alone", len(pools))
	}
	return pools[PoolKey{VG: "probeh1", Pool: "pool"}]
}

func setAttr(lvs []internal.LVData, name, attr string) []internal.LVData {
	out := make([]internal.LVData, len(lvs))
	copy(out, lvs)
	for i := range out {
		if strings.Trim(out[i].LVName, "[]") == name {
			out[i].LVAttr = attr
		}
	}
	return out
}

// partialWithoutFigures marks the pool partial with no device of its own and
// no figures, and gives every thin volume of it the attributes volumeAttr
// and no figures.
func partialWithoutFigures(lvs []internal.LVData, volumeAttr string) []internal.LVData {
	lvs = setAttr(lvs, "pool", "twi---tzp-")
	for i := range lvs {
		if lvs[i].LVName == "pool" || lvs[i].PoolName != "" {
			lvs[i].DataPercent, lvs[i].MetadataPercent = "", ""
		}
		if lvs[i].PoolName != "" {
			lvs[i].LVAttr = volumeAttr
		}
	}
	return lvs
}

// A thin pool is measured, or left unmeasured, by what lvs -a reports of it,
// its hidden volumes and its thin volumes, on the blocks LVM listed around an
// interrupted command:
//
//   - before the command, the pool has no device of its own (state -) and
//     prints its figures, its thin volumes are active: measured, and so are its
//     active volumes;
//   - after a command killed on the resume of the pool under its volumes, and
//     after a refresh of a thin volume killed on its resume (the same output):
//     a thin volume suspended while the pool has no device of its own leaves
//     the pool unmeasured;
//   - a thin volume suspended with the pool active: the pool is measured, the
//     volume is not, and stays in the pass;
//   - a thin volume in an unknown state, without figures: the pool is
//     measured, the volume is not;
//   - the pool suspended, or its metadata volume suspended: unmeasured.
//
// The last three inputs are not from LVM: a pool active over a suspended data
// volume, and one over a suspended metadata volume, whose thin volumes are
// active, which only the rule on the hidden volumes catches, each on its own
// volume; and a pool with neither a device of its own nor figures, which is
// inactive.
func TestPoolUnmeasuredByWhatLVSReports(t *testing.T) {
	type want struct {
		measured, active bool
		volumes          map[string]bool // measured or not, by thin volume; others absent from the check
	}
	interrupted := func(name string) func(t *testing.T) []internal.LVData {
		return func(t *testing.T) []internal.LVData { return readInterrupted(t, name) }
	}
	for _, tc := range []struct {
		name  string
		input func(t *testing.T) []internal.LVData
		want  want
	}{
		{"before the interrupted command", interrupted("B-pool-tpool-before.txt"), want{true, true, map[string]bool{"thin": true, "s1": true, "s2": false}}},
		{"pool resume interrupted under its volumes", interrupted("B-pool-tpool-after.txt"), want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"thin volume refresh interrupted", interrupted("H-thin-after.txt"), want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"thin volume suspended, pool active", interrupted("C-thin-after.txt"), want{true, true, map[string]bool{"thin": false, "s1": true, "snapx": false}}},
		{"thin volume in an unknown state", interrupted("F-thin-after.txt"), want{true, true, map[string]bool{"thin": false, "s1": true}}},
		{"pool suspended", interrupted("A-pool_tmeta-after.txt"), want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"metadata volume suspended", interrupted("B-pool_tmeta-after.txt"), want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"data volume suspended under an active pool", func(t *testing.T) []internal.LVData {
			// As C, with the thin volume active and the data volume of the
			// pool suspended alone.
			return setAttr(setAttr(readInterrupted(t, "C-thin-after.txt"), "thin", "Vwi-a-tz--"), "pool_tdata", "Twi-so----")
		}, want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"metadata volume suspended under an active pool", func(t *testing.T) []internal.LVData {
			// As C, with the thin volume active and the metadata volume of
			// the pool suspended alone.
			return setAttr(setAttr(readInterrupted(t, "C-thin-after.txt"), "thin", "Vwi-a-tz--"), "pool_tmeta", "ewi-so----")
		}, want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"pool without a device and without figures", func(t *testing.T) []internal.LVData {
			lvs := readInterrupted(t, "B-pool-tpool-before.txt")
			for i := range lvs {
				lvs[i].DataPercent, lvs[i].MetadataPercent = "", ""
				if lvs[i].PoolName != "" {
					lvs[i].LVAttr = "Vwi---tz--"
				}
			}
			return lvs
		}, want{false, false, map[string]bool{"thin": false}}},
		{"pool partial, its figures printed", func(t *testing.T) []internal.LVData {
			// As C, with a physical volume of the pool missing: LVM marks
			// the pool partial (health p) over whatever the kernel reports,
			// and may still print the figures of the pool.
			return setAttr(readInterrupted(t, "C-thin-after.txt"), "pool", "twi-aotzp-")
		}, want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"pool partial, without a device of its own and without figures, under its active volumes", func(t *testing.T) []internal.LVData {
			// As before the interrupted command, with a physical volume of
			// the pool missing and the kernel failing the pool under its
			// thin volumes: LVM prints p over the failure and no figures,
			// and the pool still has a device under its active volumes.
			return partialWithoutFigures(readInterrupted(t, "B-pool-tpool-before.txt"), "Vwi-a-tzp-")
		}, want{false, true, map[string]bool{"thin": false, "s1": false}}},
		{"pool partial, without a device and without figures, its volumes inactive", func(t *testing.T) []internal.LVData {
			return partialWithoutFigures(readInterrupted(t, "B-pool-tpool-before.txt"), "Vwi---tzp-")
		}, want{false, false, map[string]bool{"thin": false}}},
		{"pool partial, without a device and without figures, its volumes devices without a table", func(t *testing.T) []internal.LVData {
			// LVM prints d for a device that exists with neither a live
			// nor an inactive table: no table holds a device of the pool
			// under it.
			return partialWithoutFigures(readInterrupted(t, "B-pool-tpool-before.txt"), "Vwi-d-tzp-")
		}, want{false, false, map[string]bool{"thin": false}}},
		{"pool partial, without a device and without figures, under an open origin of a deferred merge", func(t *testing.T) []internal.LVData {
			// A merge of a thin snapshot into an open origin waits for its
			// next activation: LVM prints the origin O and the snapshot S,
			// and the open origin keeps a device of the pool under it while
			// the other volumes hold none.
			lvs := partialWithoutFigures(readInterrupted(t, "B-pool-tpool-before.txt"), "Vwi-d-tzp-")
			return setAttr(setAttr(lvs, "thin", "Owi-aotzp-"), "s1", "Swi---tzpk")
		}, want{false, true, map[string]bool{"s2": false}}},
		{"origin of a deferred merge suspended while the pool has no device of its own", func(t *testing.T) []internal.LVData {
			// As before the interrupted command, with the thin volume the
			// open origin of a deferred merge, suspended.
			return setAttr(readInterrupted(t, "B-pool-tpool-before.txt"), "thin", "Owi-sotz--")
		}, want{false, true, map[string]bool{"s1": false}}},
		{"pool partial, without a device and without figures, under an open snapshot merging into an inactive origin", func(t *testing.T) []internal.LVData {
			// LVM defers the merge also when it cannot deactivate the open
			// snapshot itself: the snapshot S then keeps a device of the
			// pool under it while the origin O and the other volumes hold
			// none.
			lvs := partialWithoutFigures(readInterrupted(t, "B-pool-tpool-before.txt"), "Vwi-d-tzp-")
			return setAttr(setAttr(lvs, "thin", "Owi---tzp-"), "s1", "Swi-aotzpk")
		}, want{false, true, map[string]bool{"s2": false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lvs := tc.input(t)
			pool := classifyOne(t, lvs)
			// The pass carries the thin volumes of type V of the pool, and
			// none of another type.
			var carried []string
			for _, lv := range lvs {
				if lv.PoolName == "pool" && strings.HasPrefix(lv.LVAttr, "V") {
					carried = append(carried, lv.LVName)
				}
			}
			if got := slices.Sorted(maps.Keys(pool.Volumes)); !slices.Equal(got, slices.Sorted(slices.Values(carried))) {
				t.Fatalf("the pass carries the thin volumes %v, want those of type V, %v", got, carried)
			}
			if pool.Active != tc.want.active {
				t.Fatalf("active %v, want %v: %+v", pool.Active, tc.want.active, pool)
			}
			if measured := pool.Error == "" && pool.Status.DataTotalBytes != 0; measured != tc.want.measured {
				t.Fatalf("measured %v (error %q), want %v", measured, pool.Error, tc.want.measured)
			}
			if !tc.want.measured && tc.want.active && pool.Error == "" {
				t.Fatal("an unmeasured active pool carries no reason")
			}
			if !tc.want.measured && pool.Status.DataUsedBytes != 0 {
				t.Fatalf("an unmeasured pool carries figures: %+v", pool.Status)
			}
			for name, measured := range tc.want.volumes {
				v, ok := pool.Volumes[name]
				if !ok {
					t.Fatalf("thin volume %s is not in the pass", name)
				}
				if got := v.UsedBytes != nil; got != measured {
					t.Fatalf("thin volume %s measured %v, want %v", name, got, measured)
				}
			}
		})
	}
}

// The thin volumes of a pool are those of its own Volume Group, told from
// another group of the same name by vg_uuid, as when the disks of a second
// group named alike are attached to the node: the thin volumes of one group do
// not hold a device of the pool of the other. Of the two pools of one name the
// pass keeps one, whichever comes last; either is judged on the thin volumes of
// its own group. One group has a pool with figures, an open origin of a
// deferred merge and the snapshot merging into it, measured; the other a
// partial pool with neither a device of its own nor figures and its volumes
// inactive, inactive.
func TestVolumesOfAnotherVolumeGroupOfTheSameName(t *testing.T) {
	withUUID := func(lvs []internal.LVData, uuid string) []internal.LVData {
		for i := range lvs {
			lvs[i].VGUuid = uuid
		}
		return lvs
	}
	for _, tc := range []struct {
		name             string
		first, second    func(t *testing.T) []internal.LVData
		measured, active map[string]bool // by vg_uuid
	}{
		{"thin volumes", func(t *testing.T) []internal.LVData {
			return setAttr(setAttr(readInterrupted(t, "B-pool-tpool-before.txt"), "thin", "Owi-aotz--"), "s1", "Swi---tz-k")
		}, func(t *testing.T) []internal.LVData {
			return partialWithoutFigures(readInterrupted(t, "B-pool-tpool-before.txt"), "Vwi---tzp-")
		}, map[string]bool{"a": true, "b": false}, map[string]bool{"a": true, "b": false}},
	} {
		// The pass keeps the pool listed last: the orders put either pool
		// last, also with the hidden volumes of the other group listed after
		// its own.
		hidden := func(lv internal.LVData) bool { return strings.HasPrefix(lv.LVName, "[") }
		orders := map[string]func(a, b []internal.LVData) []internal.LVData{
			"a then b": func(a, b []internal.LVData) []internal.LVData { return append(slices.Clone(a), b...) },
			"b then a": func(a, b []internal.LVData) []internal.LVData { return append(slices.Clone(b), a...) },
			"b, a, the hidden volumes of b": func(a, b []internal.LVData) []internal.LVData {
				lvs := slices.DeleteFunc(slices.Clone(b), hidden)
				lvs = append(lvs, a...)
				return append(lvs, slices.DeleteFunc(slices.Clone(b), func(lv internal.LVData) bool { return !hidden(lv) })...)
			},
			"a, b, the hidden volumes of a": func(a, b []internal.LVData) []internal.LVData {
				lvs := slices.DeleteFunc(slices.Clone(a), hidden)
				lvs = append(lvs, b...)
				return append(lvs, slices.DeleteFunc(slices.Clone(a), func(lv internal.LVData) bool { return !hidden(lv) })...)
			},
		}
		for _, order := range slices.Sorted(maps.Keys(orders)) {
			t.Run(tc.name+", "+order, func(t *testing.T) {
				lvs := orders[order](withUUID(tc.first(t), "a"), withUUID(tc.second(t), "b"))
				pools := Classify(lvs, map[string]struct{}{"probeh1": {}}, nil)
				pool, ok := pools[PoolKey{VG: "probeh1", Pool: "pool"}]
				if !ok || len(pools) != 1 {
					t.Fatalf("%d pools, want the pool of one of the groups", len(pools))
				}
				uuid := pool.LV.VGUuid
				measured := pool.Error == "" && pool.Status.DataTotalBytes != 0
				t.Logf("kept the pool of group %s: active %v, measured %v, reason %q", uuid, pool.Active, measured, pool.Error)
				if measured != tc.measured[uuid] || pool.Active != tc.active[uuid] {
					t.Fatalf("pool of group %s: active %v measured %v (reason %q), want active %v measured %v", uuid, pool.Active, measured, pool.Error, tc.active[uuid], tc.measured[uuid])
				}
				if !measured && tc.active[uuid] == false && pool.Error != "" {
					t.Fatalf("an inactive pool of group %s carries a reason: %q", uuid, pool.Error)
				}
				for name, v := range pool.Volumes {
					if v.LV.VGUuid != uuid {
						t.Fatalf("the pass carries the volume %s of group %s with the pool of group %s", name, v.LV.VGUuid, uuid)
					}
				}
			})
		}
	}
}

// The figures of a measured pool and its volumes are the upper bounds of the
// whole units their percentages print from: 34.18 % of 1024 chunks of 64 KiB
// is 350 chunks, 11.43 % of 1024 blocks of metadata 117 blocks, 29.95 % of a
// volume of 768 chunks 230 chunks.
func TestMeasuredPoolFigures(t *testing.T) {
	pool := classifyOne(t, readInterrupted(t, "C-thin-after.txt"))
	want := PoolStatus{
		DataBlockBytes: 64 * kib, DataTotalBytes: 64 * mib, DataUsedBytes: 350 * 64 * kib, DataPercent: 3418,
		MetadataLVBytes: 4 * mib, MetadataTotalBytes: 4 * mib, MetadataUsedBytes: 117 * 4 * kib, MetadataPercent: 1143,
		MetadataFreeLowBytes: (1024 - 117) * 4 * kib, MetadataFreeHighBytes: (1024 - 117) * 4 * kib, Mode: ModeWrite,
	}
	if pool.Status != want {
		t.Fatalf("status %+v, want %+v", pool.Status, want)
	}
	s1 := pool.Volumes["s1"]
	if s1.UsedBytes == nil || *s1.UsedBytes != 200*64*kib || s1.UsedLowBytes != 200*64*kib || s1.Percent != 2604 {
		t.Fatalf("volume s1: %+v", s1)
	}
}

// Above 9803 units a percentage leaves several of them possible, and the
// occupancy of the data of the pool is the upper bound of those: for every
// count of 65536 chunks the testdata holds, a pool of 4 GiB in chunks of
// 64 KiB printing what libdevmapper prints of it is published at no less
// than that count, as the lower bound of the percentage would not be.
func TestPoolDataTakesTheUpperBoundOfItsPercentage(t *testing.T) {
	units, _ := readPercents(t)
	const n = 65536
	base := readInterrupted(t, "C-thin-after.txt")
	checked := 0
	for _, r := range units {
		if r.n != n {
			continue
		}
		lvs := slices.Clone(base)
		for i := range lvs {
			switch strings.Trim(lvs[i].LVName, "[]") {
			case "pool", "pool_tdata":
				lvs[i].LVSize = quantity(n * 64 * kib)
			}
			if lvs[i].LVName == "pool" {
				lvs[i].DataPercent = r.printed.String()
			}
		}
		st := classifyOne(t, lvs).Status
		if st.DataUsedBytes < r.k*64*kib || st.DataUsedBytes > st.DataTotalBytes {
			t.Fatalf("data of %d of %d chunks printing %s published at %d chunks", r.k, n, r.printed, st.DataUsedBytes/(64*kib))
		}
		checked++
	}
	if checked < 1000 {
		t.Fatalf("%d counts of %d chunks in the testdata", checked, n)
	}
	t.Logf("checked %d counts of %d chunks", checked, n)
}

// percentRow is a line of testdata/libdevmapper-percent.txt: k units of n
// print as printed. For a thin volume, chunk is the chunk and size the size
// of the volume, in sectors, and n is its size rounded up to whole chunks.
type percentRow struct {
	n, k, size, chunk uint64
	printed           Percent
}

func readPercents(t *testing.T) (units, sectors []percentRow) {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "libdevmapper-percent.txt"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		nums := make([]uint64, 0, len(fields))
		for _, field := range fields[1:] {
			n, err := strconv.ParseUint(field, 10, 64)
			if err != nil && fields[0] != "lib" {
				t.Fatalf("line %q: %v", scanner.Text(), err)
			}
			nums = append(nums, n)
		}
		switch fields[0] {
		case "units":
			units = append(units, percentRow{n: nums[0], k: nums[1], printed: Percent(nums[2])})
		case "sectors":
			size, chunk := nums[0], nums[1]
			sectors = append(sectors, percentRow{n: (size + chunk - 1) / chunk, k: nums[2], size: size, chunk: chunk, printed: Percent(nums[3])})
		}
	}
	if len(units) == 0 || len(sectors) == 0 {
		t.Fatal("no percentages in the testdata")
	}
	return units, sectors
}

// For every k of n that libdevmapper prints, the units the printed value is
// read as hold k, for the units of a pool (chunks of data, blocks of
// metadata) and for a thin volume, whose percentage LVM takes in sectors of
// its size rounded up to whole chunks. A volume of 8 MiB in chunks of 768 KiB
// is one of them: 11 chunks, not 10. Its usedSize is then published no lower
// than it is, no higher than its size, on the cells of the status or at its
// size.
func TestUnitsHoldEveryPrintedValue(t *testing.T) {
	units, sectors := readPercents(t)
	checked := 0
	for _, r := range append(units, sectors...) {
		lo, hi := Units(r.printed, r.n)
		if lo > r.k || r.k > hi {
			t.Fatalf("%d of %d prints as %s, read as %d to %d", r.k, r.n, r.printed, lo, hi)
		}
		checked++
		if r.chunk == 0 {
			continue
		}
		chunk, size := r.chunk*512, r.size*512
		v := measureVolume(Volume{LV: internal.LVData{LVAttr: "Vwi-a-tz--", LVSize: quantity(size), DataPercent: r.printed.String()}}, chunk)
		if v.UsedBytes == nil || *v.UsedBytes < r.k*chunk || v.UsedLowBytes > r.k*chunk {
			t.Fatalf("a volume of %d bytes in chunks of %d mapping %d chunks prints %s, read as %+v", size, chunk, r.k, r.printed, v)
		}
		published := thinpool.CellUpperBound(*v.UsedBytes, size)
		if occupied := min(r.k*chunk, size); published < occupied || published > size {
			t.Fatalf("a volume of %d bytes mapping %d bytes is published at %d", size, r.k*chunk, published)
		}
		if cell := max((size+999)/1000, thinpool.MinCell); published%cell != 0 && published != size {
			t.Fatalf("a volume of %d bytes mapping %d bytes is published at %d, off the cells of %d bytes", size, r.k*chunk, published, cell)
		}
	}
	t.Logf("checked %d printed values", checked)
}

// A percentage no number of the units of a pool prints as leaves the pool
// unmeasured, with the reason in its error: the pool reports figures that do
// not come from the size LVM reports for it. A thin volume printing such a
// percentage of its chunks is not measured, while its pool is. The testdata
// holds what libdevmapper prints for every k of 1024 units. A value it prints
// is read as some units (TestUnitsHoldEveryPrintedValue), and a value at least
// 0.02 from every value it prints is more than 0.01 from every exact
// percentage of 1024 units, which a print moves by less than 0.01: it is read
// as none. So are
// 0.01 and 99.99, which LVM prints only for a k whose exact percentage would
// round to 0.00 or 100.00, when none of 1024 units prints them. The value
// the pool and the volume print here is the first of those, taken from the
// testdata rather than from the reading under test.
func TestPercentageNoUnitsPrintLeavesThePoolUnmeasured(t *testing.T) {
	units, _ := readPercents(t)
	printed := map[Percent]bool{}
	rows := 0
	for _, r := range units {
		if r.n == 1024 {
			printed[r.printed] = true
			rows++
		}
	}
	if rows != 1025 {
		t.Fatalf("the testdata holds %d values of 1024 units, not one for every k from 0 to 1024", rows)
	}
	gap, far := Percent(0), 0
	for p := Percent(0); p <= PercentFull; p++ {
		if printed[p] || printed[p-1] || printed[p+1] {
			continue
		}
		far++
		if lo, hi := Units(p, 1024); lo <= hi {
			t.Fatalf("%s, at least 0.02 from what 1024 units print, is read as %d to %d units", p, lo, hi)
		}
		if gap == 0 {
			gap = p
		}
	}
	if gap == 0 {
		t.Fatal("no percentage is 0.02 from what 1024 units print")
	}
	for _, p := range []Percent{1, PercentFull - 1} {
		if lo, hi := Units(p, 1024); !printed[p] && lo <= hi {
			t.Fatalf("%s, which none of 1024 units prints, is read as %d to %d units", p, lo, hi)
		}
	}
	t.Logf("%d percentages at least 0.02 from what 1024 units print are read as no units; the pool and the volume print %s", far, gap)
	for _, field := range []string{"data", "metadata"} {
		t.Run(field, func(t *testing.T) {
			lvs := readInterrupted(t, "C-thin-after.txt")
			for i := range lvs {
				if lvs[i].LVName == "pool" && field == "data" {
					lvs[i].DataPercent = gap.String()
				}
				if lvs[i].LVName == "pool" && field == "metadata" {
					lvs[i].MetadataPercent = gap.String()
				}
			}
			pool := classifyOne(t, lvs)
			if !pool.Active || !strings.Contains(pool.Error, "does not come from") || pool.Status.DataUsedBytes != 0 {
				t.Fatalf("pool printing %s of 1024 units: active %v, error %q, status %+v", gap, pool.Active, pool.Error, pool.Status)
			}
		})
	}
	t.Run("thin volume", func(t *testing.T) {
		// The thin volume thin of 1024 chunks of 64 KiB.
		lvs := readInterrupted(t, "B-pool-tpool-before.txt")
		for i := range lvs {
			if lvs[i].LVName == "thin" {
				lvs[i].LVSize = quantity(1024 * 64 * kib)
				lvs[i].DataPercent = gap.String()
			}
		}
		pool := classifyOne(t, lvs)
		if pool.Error != "" || pool.Status.DataTotalBytes == 0 {
			t.Fatalf("the pool of a volume printing %s of 1024 chunks is not measured: error %q", gap, pool.Error)
		}
		if v, ok := pool.Volumes["thin"]; !ok || v.UsedBytes != nil || v.UsedLowBytes != 0 {
			t.Fatalf("a volume printing %s of 1024 chunks is measured: %+v", gap, v)
		}
		if v := pool.Volumes["s1"]; v.UsedBytes == nil {
			t.Fatal("the other volume of the pool is not measured: the case tells nothing")
		}
	})
}

// The metadata the kernel addresses is the metadata volume in whole blocks of
// 4 KiB, no more than the kernel takes: a volume of 4 MiB and 2 KiB, which a
// Volume Group with extents of 2 KiB gives, has 1024 blocks, and a volume of
// 20 GiB the 4161600 blocks the kernel takes at most; the percentage is read
// in them. The volume itself, which commands change, keeps its size.
func TestMetadataInWholeBlocks(t *testing.T) {
	units, _ := readPercents(t)
	for _, tc := range []struct {
		name         string
		volume       uint64
		blocks, used uint64
	}{
		{"4 MiB and 2 KiB", 4*mib + 2*kib, 1024, 117},
		{"20 GiB", 20 << 30, 4161600, 4161600 / 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var row *percentRow
			for _, r := range units {
				if r.n == tc.blocks && r.k >= tc.used && row == nil {
					row = &r
				}
			}
			if row == nil {
				t.Fatalf("no percentage of %d blocks in the testdata", tc.blocks)
			}
			lvs := readInterrupted(t, "C-thin-after.txt")
			for i := range lvs {
				switch strings.Trim(lvs[i].LVName, "[]") {
				case "pool_tmeta":
					lvs[i].LVSize = quantity(tc.volume)
				case "pool":
					lvs[i].MetadataPercent = row.printed.String()
				}
			}
			pool := classifyOne(t, lvs)
			st := pool.Status
			if pool.Error != "" || st.MetadataTotalBytes != tc.blocks*4*kib || st.MetadataUsedBytes < row.k*4*kib || st.MetadataLVBytes != tc.volume {
				t.Fatalf("metadata of %d bytes, %d of %d blocks used, printing %s: error %q, status %+v", tc.volume, row.k, tc.blocks, row.printed, pool.Error, st)
			}
			// Above what is used, the occupancy is at most 0.02 % of the
			// capacity, below one block of 1024, and up to 0.42 % above the
			// size LVM crops metadata to, where the kernel addresses one of
			// two capacities.
			limit := st.MetadataTotalBytes * 2 / 10000
			if tc.volume > 16192*mib {
				limit = st.MetadataTotalBytes * 42 / 10000
			}
			if excess := st.MetadataUsedBytes - row.k*4*kib; excess > limit {
				t.Fatalf("metadata of %d bytes, %d of %d blocks used, printing %s: occupancy %d bytes, %d above what is used, more than %d", tc.volume, row.k, tc.blocks, row.printed, st.MetadataUsedBytes, excess, limit)
			}
		})
	}
}

// Metadata of 20 GiB that LVM cropped to 16192 MiB, 4145152 blocks, nearly
// full: what libdevmapper prints for 4137472 of them (the pairs of the
// testdata) is read on both capacities the kernel may address, and the
// occupancy published is above what is used by no more than 0.42 % of the
// capacity published, 4161600 blocks.
func TestCroppedMetadataOccupancyStaysWithinTheMargin(t *testing.T) {
	const used, cropped = 4137472, 4145152
	data, err := os.ReadFile(filepath.Join("..", "test_utils", "testdata", "libdevmapper-pairs.txt"))
	if err != nil {
		t.Fatal(err)
	}
	printed := ""
	for _, line := range strings.Split(string(data), "\n") {
		if p, ok := strings.CutPrefix(line, fmt.Sprintf("%d/%d -> ", used, cropped)); ok {
			printed = p
		}
	}
	if printed == "" {
		t.Fatalf("no percentage of %d of %d blocks in the testdata", used, cropped)
	}
	lvs := readInterrupted(t, "C-thin-after.txt")
	for i := range lvs {
		switch strings.Trim(lvs[i].LVName, "[]") {
		case "pool_tmeta":
			lvs[i].LVSize = quantity(20 << 30)
		case "pool":
			lvs[i].MetadataPercent = printed
		}
	}
	st := classifyOne(t, lvs).Status
	limit := st.MetadataTotalBytes * 42 / 10000
	if excess := st.MetadataUsedBytes - used*4*kib; st.MetadataUsedBytes < used*4*kib || excess > limit {
		t.Fatalf("%d of %d blocks printing %s: occupancy %d bytes, %d above what is used, more than %d", used, cropped, printed, st.MetadataUsedBytes, excess, limit)
	}
}

// The mode of a measured pool comes from the health LVM reports of it: out of
// data space for D, the metadata read-only for M, writable otherwise. The two
// are told apart, so a pool whose data filled up is not taken for one whose
// metadata did. The modes are the strings the readers of the pass compare
// with, the series of the write-stop causes among them, not the constants
// the classifier sets them from.
func TestPoolModeByItsHealth(t *testing.T) {
	for _, tc := range []struct {
		attr, mode string
	}{
		{"twi-aotzD-", "out_of_data_space"},
		{"twi-aotzM-", "ro"},
		{"twi-aotz--", "rw"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			pool := classifyOne(t, setAttr(readInterrupted(t, "C-thin-after.txt"), "pool", tc.attr))
			if !pool.Active || pool.Error != "" || pool.Status.Mode != tc.mode {
				t.Fatalf("pool %s: active %t, error %q, mode %q, want mode %q", tc.attr, pool.Active, pool.Error, pool.Status.Mode, tc.mode)
			}
		})
	}
}

// A pool the kernel failed (health F) is measured in mode fail, with no
// figures; its volumes are not measured, it is not counted as unmeasured, and
// the other pools are not affected.
func TestFailedPoolIsMeasuredInModeFail(t *testing.T) {
	lvs := readInterrupted(t, "C-thin-after.txt")
	other := []internal.LVData{
		{VGName: "probeh1", LVName: "other", LVAttr: "twi-aotz--", LVSize: quantity(64 * mib), ChunkSize: quantity(64 * kib), DataPercent: "0.00", MetadataPercent: "0.98"},
		{VGName: "probeh1", LVName: "[other_tmeta]", LVAttr: "ewi-ao----", LVSize: quantity(4 * mib)},
		{VGName: "probeh1", LVName: "otherthin", PoolName: "other", LVAttr: "Vwi-a-tz--", LVSize: quantity(48 * mib), DataPercent: "0.00"},
	}
	lvs = append(setAttr(lvs, "pool", "twi-aotzF-"), other...)
	unmeasured := -1
	p := &LVSProvider{Snapshot: func() Snapshot { return Snapshot{LVs: lvs, Managed: map[string]struct{}{"probeh1": {}}} }, Unmeasured: func(n int) { unmeasured = n }}
	reading := p.ReadPools(context.Background(), 1)
	pool := reading.Pools[PoolKey{VG: "probeh1", Pool: "pool"}]
	if !pool.Active || pool.Error != "" || !pool.Status.Failed() || pool.Status.DataTotalBytes != 0 {
		t.Fatalf("failed pool: %+v", pool)
	}
	for name, v := range pool.Volumes {
		if v.UsedBytes != nil {
			t.Fatalf("volume %s of a failed pool was measured", name)
		}
	}
	if unmeasured != 0 {
		t.Fatalf("failed pool counted as unmeasured: %d", unmeasured)
	}
	if healthy := reading.Pools[PoolKey{VG: "probeh1", Pool: "other"}]; healthy.Error != "" || healthy.Status.Failed() || healthy.Volumes["otherthin"].UsedBytes == nil {
		t.Fatalf("other pool affected: %+v", healthy)
	}
}

// A pool the kernel failed is in mode fail whether or not LVM prints figures
// for it: for Fail and Error the kernel reports none, and LVM prints none, and
// a pool with no device of its own (state -) is failed, not inactive.
func TestFailedPoolWithoutFiguresIsNotInactive(t *testing.T) {
	lvs := setAttr(readInterrupted(t, "C-thin-after.txt"), "pool", "twi---tzF-")
	for i := range lvs {
		if lvs[i].LVName == "pool" {
			lvs[i].DataPercent, lvs[i].MetadataPercent = "", ""
		}
	}
	pool := classifyOne(t, lvs)
	if !pool.Active || pool.Error != "" || pool.Status.Mode != "fail" {
		t.Fatalf("failed pool without figures: active %t, error %q, mode %q", pool.Active, pool.Error, pool.Status.Mode)
	}
}

// A pass holds the thin pools of the managed Volume Groups alone, one pool for
// one name in its group: a pool of the same name in a Volume Group the agent
// does not manage is not in it, nor is a thin volume of that group, though it
// names a pool of the same name. The pools an unmeasured pass counts are those
// of the managed groups.
func TestPassHoldsTheManagedPoolsAlone(t *testing.T) {
	lvs := readInterrupted(t, "B-pool-tpool-after.txt")
	for _, lv := range readInterrupted(t, "C-thin-after.txt") {
		lv.VGName = "foreign"
		lvs = append(lvs, lv)
	}
	lvs = append(lvs, internal.LVData{VGName: "foreign", LVName: "stray", PoolName: "pool", LVAttr: "Vwi-a-tz--", LVSize: quantity(48 * mib), DataPercent: "1.00"})
	unmeasured := -1
	p := &LVSProvider{Snapshot: func() Snapshot { return Snapshot{LVs: lvs, Managed: map[string]struct{}{"probeh1": {}}} }, Unmeasured: func(n int) { unmeasured = n }}
	reading := p.ReadPools(context.Background(), 1)
	if len(reading.Pools) != 1 {
		t.Fatalf("wrong managed pool set: %v", reading.Pools)
	}
	pool, ok := reading.Pools[PoolKey{VG: "probeh1", Pool: "pool"}]
	if !ok {
		t.Fatal("the managed pool is not in the pass")
	}
	if _, ok := pool.Volumes["stray"]; ok {
		t.Fatal("a thin volume of a foreign group is a volume of the managed pool")
	}
	if unmeasured != 1 {
		t.Fatalf("unmeasured pools %d, want the managed one", unmeasured)
	}
}

// A pass reads the snapshot of the last scan, and its Started is when the lvs
// of that scan started; the provider reads nothing else.
func TestPassReadsTheSnapshot(t *testing.T) {
	scan := time.Unix(1000, 0)
	reads := 0
	p := &LVSProvider{
		Snapshot: func() Snapshot {
			return Snapshot{LVs: readInterrupted(t, "C-thin-after.txt"), Managed: map[string]struct{}{"probeh1": {}}, Started: scan}
		},
		ReadGroup: func(context.Context, string) ([]internal.LVData, error) { reads++; return nil, nil },
	}
	reading := p.ReadPools(context.Background(), 1)
	if !reading.Started.Equal(scan) || len(reading.Pools) != 1 || reads != 0 {
		t.Fatalf("pass started %s with %d pools after %d reads of a group, want the scan, %s, one pool and none", reading.Started, len(reading.Pools), reads, scan)
	}
}

// The measurement of a pool for snapshot admission reads lvs of its Volume
// Group, not the snapshot, and returns the pool alone; it neither publishes
// nor moves the passes, and its Started is when its read began, by the clock
// of the sampler, which moves during the read.
func TestMeasurementOfAPoolReadsItsGroup(t *testing.T) {
	x := newFixture(t)
	snapshots, groups := 0, []string{}
	before := x.clock.Now()
	x.s.Provider = &LVSProvider{
		Snapshot: func() Snapshot {
			snapshots++
			return Snapshot{LVs: readInterrupted(t, "C-thin-after.txt"), Managed: map[string]struct{}{"probeh1": {}}, Started: before}
		},
		ReadGroup: func(_ context.Context, vg string) ([]internal.LVData, error) {
			groups = append(groups, vg)
			x.clock.Step(time.Second)
			lvs := readInterrupted(t, "C-thin-after.txt")
			return append(lvs, internal.LVData{VGName: "probeh1", LVName: "second", LVAttr: "twi-aotz--"}), nil
		},
	}
	publications := 0
	x.s.Publishers = []Publisher{publisherFunc(func(context.Context, Pass) error { publications++; return nil })}
	if err := measure(t, x); err != nil {
		t.Fatal(err)
	}
	completed, latest := x.s.Store.Completed(), x.s.Store.Latest()
	start := x.clock.Now()
	pass, err := x.s.MeasurePool(context.Background(), PoolKey{VG: "probeh1", Pool: "pool"})
	if err != nil {
		t.Fatal(err)
	}
	selected, ok := pass.Pools[PoolKey{VG: "probeh1", Pool: "pool"}]
	if len(pass.Pools) != 1 || !ok || selected.Error != "" || selected.Status.DataTotalBytes == 0 || fmt.Sprint(groups) != "[probeh1]" || snapshots != 1 {
		t.Fatalf("measurement of a pool: %d pools, the pool selected among them %t, groups read %v, snapshots read %d", len(pass.Pools), ok, groups, snapshots)
	}
	if !pass.Started.Equal(start) || !pass.Ended.After(start) {
		t.Fatalf("measurement of a pool started %s, ended %s; its read began at %s", pass.Started, pass.Ended, start)
	}
	if publications != 1 || x.s.Store.Completed().ID != completed.ID || x.s.Store.Latest().ID != latest.ID {
		t.Fatal("the measurement of a pool published or moved the passes")
	}
}
