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

package test_utils

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// libdevmapperPairs is what a program linked against libdevmapper printed for
// the occupancy of the thin pools of the test fixtures, "used/total -> percent",
// with dm_make_percent and dm_percent_to_round_float(…, 2), the pair LVM
// prints Data% and Meta% with.
//
//go:embed testdata/libdevmapper-pairs.txt
var libdevmapperPairs string

var (
	pairsOnce sync.Once
	pairs     map[[2]uint64]string
)

// LibdevmapperPercent returns the percentage LVM prints for used of total, as
// libdevmapper printed it (testdata/libdevmapper-pairs.txt). A pair the file
// does not hold fails t: the fixtures take their percentages from libdevmapper,
// not from arithmetic of their own.
func LibdevmapperPercent(t testing.TB, used, total uint64) string {
	t.Helper()
	pairsOnce.Do(func() {
		pairs = map[[2]uint64]string{}
		for _, line := range strings.Split(libdevmapperPairs, "\n") {
			ratio, printed, ok := strings.Cut(line, " -> ")
			if !ok {
				continue
			}
			n, d, _ := strings.Cut(ratio, "/")
			nn, err1 := strconv.ParseUint(n, 10, 64)
			dd, err2 := strconv.ParseUint(d, 10, 64)
			if err1 == nil && err2 == nil {
				pairs[[2]uint64{nn, dd}] = printed
			}
		}
	})
	printed, ok := pairs[[2]uint64{used, total}]
	if !ok {
		t.Fatalf("testdata/libdevmapper-pairs.txt holds no percentage of %d/%d", used, total)
	}
	return printed
}

// LVSPoolFigures returns what lvs prints of a thin pool whose kernel status is
// the thin-pool status line given, "<transaction> <used>/<total> <used>/<total>
// <held root> <mode> …" with the metadata before the data, or "Fail": the data
// and metadata percentages and the health character of lv_attr. The data
// percentage is that of the blocks the line counts, whatever the size of the
// pool in the rows it is applied to.
func LVSPoolFigures(t testing.TB, line string) (data, metadata string, health byte) {
	t.Helper()
	data, metadata, health, _ = poolFigures(t, line)
	return data, metadata, health
}

// poolFigures is LVSPoolFigures, and the blocks of metadata the line counts,
// zero for "Fail".
func poolFigures(t testing.TB, line string) (data, metadata string, health byte, metadataBlocks uint64) {
	t.Helper()
	fields := strings.Fields(line)
	if len(fields) == 1 && fields[0] == "Fail" {
		return "", "", 'F', 0
	}
	if len(fields) < 5 {
		t.Fatalf("thin-pool status %q", line)
	}
	ratio := func(field string) (uint64, uint64) {
		n, d, ok := strings.Cut(field, "/")
		nn, err1 := strconv.ParseUint(n, 10, 64)
		dd, err2 := strconv.ParseUint(d, 10, 64)
		if !ok || err1 != nil || err2 != nil {
			t.Fatalf("thin-pool status %q: %q", line, field)
		}
		return nn, dd
	}
	mu, mt := ratio(fields[1])
	du, dt := ratio(fields[2])
	switch fields[4] {
	case "ro":
		health = 'M'
	case "out_of_data_space":
		health = 'D'
	default:
		health = '-'
	}
	return LibdevmapperPercent(t, du, dt), LibdevmapperPercent(t, mu, mt), health, mt
}

// Readable, as the line of WithPoolFigures, figures every pool with one block
// of its metadata used and none of its data, in the blocks its rows give it:
// its metadata volume in blocks of 4 KiB, its size in chunks.
const Readable = "readable"

// readableStatus is the kernel status line of Readable for the pool lv of lvs.
// A pool the rows give no metadata volume or no chunk gets the line of a pool
// with 1 GiB of metadata and 16384 blocks of data.
func readableStatus(lvs []internal.LVData, lv internal.LVData) string {
	metadata := lv.LVName + "_tmeta"
	if lv.MetadataLv != "" {
		metadata = strings.Trim(lv.MetadataLv, "[]")
	}
	for _, row := range lvs {
		if row.VGName == lv.VGName && strings.Trim(row.LVName, "[]") == metadata && lv.ChunkSize.Value() > 0 {
			return fmt.Sprintf("5 1/%d 0/%d - rw discard_passdown queue_if_no_space - 1", row.LVSize.Value()/4096, lv.LVSize.Value()/lv.ChunkSize.Value())
		}
	}
	return "5 1/262144 0/16384 - rw discard_passdown queue_if_no_space - 1"
}

// WithPoolFigures returns lvs with the thin pools figured as lvs prints them:
// a pool named in lines by the kernel status line given there, any other by
// line, Readable for the figures of a readable pool of its own size, empty to
// leave it as it is (LVSPoolFigures). The metadata volume of a pool figured
// takes the size of the metadata the line counts, as LVM reports the volume
// the kernel addresses.
func WithPoolFigures(t testing.TB, lvs []internal.LVData, line string, lines map[string]string) []internal.LVData {
	t.Helper()
	out := make([]internal.LVData, len(lvs))
	copy(out, lvs)
	for i := range out {
		lv := &out[i]
		if !strings.HasPrefix(lv.LVAttr, "t") {
			continue
		}
		status, named := lines[lv.LVName]
		if !named {
			status = line
		}
		if status == Readable {
			status = readableStatus(lvs, *lv)
		}
		if status == "" {
			continue
		}
		data, metadata, health, blocks := poolFigures(t, status)
		lv.DataPercent, lv.MetadataPercent = data, metadata
		if lv.ChunkSize.Value() <= 0 {
			lv.ChunkSize = *resource.NewQuantity(128<<10, resource.BinarySI)
		}
		if blocks > 0 {
			name := lv.LVName + "_tmeta"
			if lv.MetadataLv != "" {
				name = strings.Trim(lv.MetadataLv, "[]")
			}
			size := *resource.NewQuantity(int64(blocks*4096), resource.BinarySI)
			found := false
			for j := range out {
				if out[j].VGName == lv.VGName && strings.Trim(out[j].LVName, "[]") == name {
					out[j].LVSize, found = size, true
				}
			}
			if !found {
				out = append(out, internal.LVData{VGName: lv.VGName, VGUuid: lv.VGUuid, LVName: "[" + name + "]", LVAttr: "ewi-ao----", LVSize: size})
				lv = &out[i]
			}
		}
		attr := []byte(fmt.Sprintf("%-10s", lv.LVAttr))
		attr[8] = health
		lv.LVAttr = string(attr)
	}
	return out
}

// LVSMeasurement is a thinpoolusage.Provider over lvs rows, measured as the
// agent measures them (thinpoolusage.Classify) in every Volume Group the rows
// hold, with the pools named in Unreadable left unmeasured for the reason
// given there.
type LVSMeasurement struct {
	LVs        func() []internal.LVData
	Unreadable map[string]string
	// Now is when a read starts; nil is time.Now.
	Now func() time.Time
}

var _ thinpoolusage.Provider = LVSMeasurement{}

func (m LVSMeasurement) measure(selected *thinpoolusage.PoolKey) map[thinpoolusage.PoolKey]thinpoolusage.Pool {
	lvs := m.LVs()
	managed := map[string]struct{}{}
	for _, lv := range lvs {
		managed[lv.VGName] = struct{}{}
	}
	pools := thinpoolusage.Classify(lvs, managed, selected)
	for key, pool := range pools {
		reason, ok := m.Unreadable[key.Pool]
		if !ok {
			continue
		}
		pool.Active, pool.Error, pool.Status = true, reason, thinpoolusage.PoolStatus{}
		for name, v := range pool.Volumes {
			v.UsedBytes, v.UsedLowBytes, v.Percent = nil, 0, 0
			pool.Volumes[name] = v
		}
		pools[key] = pool
	}
	return pools
}

func (m LVSMeasurement) now() time.Time {
	if m.Now == nil {
		return time.Now()
	}
	return m.Now()
}

func (m LVSMeasurement) ReadPools(context.Context, uint64) thinpoolusage.Reading {
	started := m.now()
	return thinpoolusage.Reading{Pools: m.measure(nil), Started: started}
}

func (m LVSMeasurement) ReadPool(_ context.Context, _ uint64, key thinpoolusage.PoolKey) (map[thinpoolusage.PoolKey]thinpoolusage.Pool, error) {
	return m.measure(&key), nil
}

// InactivePools is a thinpoolusage.Provider that finds every thin pool of lvs
// inactive, as LVM reports a pool none of whose devices is active: nothing is
// measured.
func InactivePools(lvs func() []internal.LVData) LVSMeasurement {
	return LVSMeasurement{LVs: func() []internal.LVData {
		rows := lvs()
		for i := range rows {
			rows[i].DataPercent, rows[i].MetadataPercent = "", ""
			if attr := []byte(rows[i].LVAttr); len(attr) > 4 {
				attr[4] = '-'
				rows[i].LVAttr = string(attr)
			}
		}
		return rows
	}}
}
