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

package monitoring

import (
	"context"
	"regexp"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// series returns the values of the node's series of the named families, keyed
// by family and the label values that are not "node".
func series(t *testing.T, node string, names ...string) map[string]float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	want := map[string]bool{}
	for _, name := range names {
		want["sds_node_configurator_"+name] = true
	}
	out := map[string]float64{}
	for _, family := range families {
		if !want[family.GetName()] {
			continue
		}
		for _, sample := range family.Metric {
			labels := map[string]string{}
			for _, label := range sample.Label {
				labels[label.GetName()] = label.GetValue()
			}
			key := family.GetName()[len("sds_node_configurator_"):]
			for _, name := range []string{"volume_group", "thin_pool", "logical_volume", "cause"} {
				if value, ok := labels[name]; ok {
					key += "/" + value
				}
			}
			if labels["node"] == node {
				out[key] = sample.GetGauge().GetValue()
			}
		}
	}
	return out
}

var occupancy = []string{"lvm_thin_pool_used_bytes", "lvm_thin_pool_used_percent", "lvm_thin_pool_metadata_used_percent", "lvm_logical_volume_used_bytes", "lvm_logical_volume_used_percent"}

// printedPercent holds the percentages libdevmapper prints, as LVM prints
// Data% and Meta%, for the occupancy of the fixtures: used of total.
var printedPercent = map[[2]uint64]thinpoolusage.Percent{
	{100, 1000}: 1000, {200, 1000}: 2000, {500, 1000}: 5000, {900, 1000}: 9000,
	{10, 100}: 1000, {20, 100}: 2000, {60, 100}: 6000, {90, 100}: 9000,
	{100, 400}: 2500, {300, 400}: 7500, {390, 400}: 9750,
}

func measuredPass(dataUsed, metadataUsed, volumeUsed uint64) thinpoolusage.Pass {
	return thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{{VG: "vg", Pool: "tp"}: {
		Active: true,
		Status: thinpoolusage.PoolStatus{DataUsedBytes: dataUsed, DataTotalBytes: 1000, MetadataUsedBytes: metadataUsed, MetadataTotalBytes: 100, Mode: "rw",
			DataPercent: printedPercent[[2]uint64{dataUsed, 1000}], MetadataPercent: printedPercent[[2]uint64{metadataUsed, 100}]},
		Volumes: map[string]thinpoolusage.Volume{
			"lv":       {LV: internal.LVData{LVUuid: "original-thin", LVSize: resource.MustParse("400")}, UsedBytes: &volumeUsed, Percent: printedPercent[[2]uint64{volumeUsed, 400}]},
			"inactive": {LV: internal.LVData{LVSize: resource.MustParse("400")}},
		},
	}}}
}

// The five occupancy series follow the measurement pass alone: the series a
// scan publishes of the logical volumes (UpdateLVMMetrics) do not overwrite
// them, whatever percentages that scan read.
func TestOccupancyFollowsThePassWithoutScans(t *testing.T) {
	m := GetMetrics(t.Name())
	vgs := []internal.VGData{{VGName: "vg", VGSize: resource.MustParse("10Ki"), VGFree: resource.MustParse("1Ki")}}
	lvs := []internal.LVData{
		{VGName: "vg", LVName: "tp", LVAttr: "twi-aotz--", LVSize: resource.MustParse("1000"), DataPercent: "10.00", MetadataPercent: "10.00"},
		{VGName: "vg", LVName: "lv", LVUuid: "original-thin", PoolName: "tp", LVAttr: "Vwi-aotz--", LVSize: resource.MustParse("400"), DataPercent: "25.00"},
		{VGName: "vg", LVName: "thick", LVAttr: "-wi-ao----", LVSize: resource.MustParse("200")},
	}
	require.Empty(t, m.UpdateLVMMetrics(vgs, lvs, map[string]struct{}{"vg": {}}))
	m.UpdateThinPoolPass(measuredPass(100, 10, 100), nil)
	first := map[string]float64{
		"lvm_thin_pool_used_bytes/vg/tp": 100, "lvm_thin_pool_used_percent/vg/tp": 10, "lvm_thin_pool_metadata_used_percent/vg/tp": 10,
		"lvm_logical_volume_used_bytes/vg/lv": 100, "lvm_logical_volume_used_percent/vg/lv": 25,
		"lvm_logical_volume_used_bytes/vg/thick": 200, "lvm_logical_volume_used_percent/vg/thick": 100,
	}
	require.Equal(t, first, series(t, t.Name(), occupancy...))

	m.UpdateThinPoolPass(measuredPass(500, 60, 300), nil)
	require.Equal(t, map[string]float64{
		"lvm_thin_pool_used_bytes/vg/tp": 500, "lvm_thin_pool_used_percent/vg/tp": 50, "lvm_thin_pool_metadata_used_percent/vg/tp": 60,
		"lvm_logical_volume_used_bytes/vg/lv": 300, "lvm_logical_volume_used_percent/vg/lv": 75,
		"lvm_logical_volume_used_bytes/vg/thick": 200, "lvm_logical_volume_used_percent/vg/thick": 100,
	}, series(t, t.Name(), occupancy...), "every occupancy series changes with a new pass alone")

	require.Empty(t, m.UpdateLVMMetrics(vgs, lvs, map[string]struct{}{"vg": {}}))
	require.Equal(t, float64(500), series(t, t.Name(), occupancy...)["lvm_thin_pool_used_bytes/vg/tp"], "a scan does not overwrite the pass")
	require.Equal(t, float64(300), series(t, t.Name(), occupancy...)["lvm_logical_volume_used_bytes/vg/lv"], "a scan does not overwrite the pass")
}

func TestThinPoolPassPreservesSeriesOfReplacementThickLV(t *testing.T) {
	node := t.Name()
	m := GetMetrics(node)
	managed := map[string]struct{}{"vg": {}}
	key := thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}
	pass := measuredPass(100, 10, 100)
	thin := internal.LVData{
		VGName: "vg", LVName: "lv", LVUuid: "original-thin", PoolName: "tp",
		LVAttr: "Vwi-aotz--", LVSize: resource.MustParse("400"), DataPercent: "25.00",
	}
	volume := pass.Pools[key].Volumes["lv"]
	volume.LV = thin
	pass.Pools[key].Volumes["lv"] = volume
	require.Empty(t, m.UpdateLVMMetrics(nil, []internal.LVData{thin}, managed))
	m.UpdateThinPoolPass(pass, nil)

	thick := internal.LVData{
		VGName: "vg", LVName: "lv", LVUuid: "replacement-thick",
		LVAttr: "-wi-ao----", LVSize: resource.MustParse("200"),
	}
	require.Empty(t, m.UpdateLVMMetrics(nil, []internal.LVData{thick}, managed))
	want := map[string]float64{
		"lvm_logical_volume_used_bytes/vg/lv": 200, "lvm_logical_volume_used_percent/vg/lv": 100,
	}
	for _, test := range []struct {
		name string
		pass thinpoolusage.Pass
	}{
		{"older thin pass", pass},
		{"thin volume gone", thinpoolusage.Pass{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			m.UpdateThinPoolPass(test.pass, nil)
			require.Equal(t, want, series(t, node, "lvm_logical_volume_used_bytes", "lvm_logical_volume_used_percent"))
		})
	}
	require.Empty(t, m.UpdateLVMMetrics(nil, nil, managed))
	require.Empty(t, series(t, node, "lvm_logical_volume_used_bytes", "lvm_logical_volume_used_percent"), "removing the thick LV retires its own series")
}

// A thin volume whose size is not a multiple of the chunk of its pool has its
// last chunk mapped whole, past the end of the volume, and the kernel counts
// all of it. The bytes of the volume stop at its size: the part past the end
// is in the series of the pool. Its percentage is the one LVM prints, of its
// size rounded up to whole chunks: 2 of the 11 chunks of a volume of 8 MiB is
// 18.18 %, as libdevmapper prints it.
func TestVolumeOccupancyStopsAtItsSize(t *testing.T) {
	m := GetMetrics(t.Name())
	const ki, mi = uint64(1) << 10, uint64(1) << 20
	// A 4 MiB volume in a pool with 768 KiB chunks, written in full: 6
	// chunks, 4.5 MiB mapped. An 8 MiB one with 2 of its chunks mapped: its
	// own size, not that of the other volume, divides its occupancy.
	size, partSize, full, part := 4*mi, 8*mi, 6*768*ki, 2*768*ki
	require.Greater(t, full, size, "the fixture must map the volume past its end")
	m.UpdateThinPoolPass(thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{{VG: "vg", Pool: "tp"}: {
		Active: true,
		Status: thinpoolusage.PoolStatus{DataUsedBytes: full + part, DataTotalBytes: 64 * mi, MetadataUsedBytes: 10, MetadataTotalBytes: 100, Mode: "rw", DataPercent: 941, MetadataPercent: 1000},
		Volumes: map[string]thinpoolusage.Volume{
			"full": {LV: internal.LVData{LVSize: *resource.NewQuantity(int64(size), resource.BinarySI)}, UsedBytes: &full, Percent: 10000},
			"part": {LV: internal.LVData{LVSize: *resource.NewQuantity(int64(partSize), resource.BinarySI)}, UsedBytes: &part, Percent: 1818},
		},
	}}}, nil)
	require.Equal(t, map[string]float64{
		"lvm_logical_volume_used_bytes/vg/full": float64(size), "lvm_logical_volume_used_percent/vg/full": 100,
		"lvm_logical_volume_used_bytes/vg/part": float64(part), "lvm_logical_volume_used_percent/vg/part": 18.18,
	}, series(t, t.Name(), "lvm_logical_volume_used_bytes", "lvm_logical_volume_used_percent"))
	require.Equal(t, float64(full+part), series(t, t.Name(), "lvm_thin_pool_used_bytes")["lvm_thin_pool_used_bytes/vg/tp"], "the pool counts what it mapped")
}

// A pool the pass cannot measure — one it could not read, an inactive one, a
// failed one, one without totals — keeps the occupancy it was last measured
// at, and so do its volumes LVM still lists in it: a pool near full that turns
// unreadable is still near full, and the alerts on its occupancy must not go
// out over it. A volume LVM no longer lists loses its series, and a pool that
// is gone from LVM loses them all. A pool never measured has none.
func TestOccupancyHeldWhileThePoolCannotBeMeasured(t *testing.T) {
	m := GetMetrics(t.Name())
	key := thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}
	unmeasured := func(set func(*thinpoolusage.Pool)) func(*thinpoolusage.Pool) {
		return func(p *thinpoolusage.Pool) {
			// Figures of a pass that did not measure the pool are not
			// published: they differ from the held ones to tell them apart.
			*p = measuredPass(900, 90, 390).Pools[key]
			set(p)
		}
	}
	first := map[string]float64{
		"lvm_thin_pool_used_bytes/vg/tp": 100, "lvm_thin_pool_used_percent/vg/tp": 10, "lvm_thin_pool_metadata_used_percent/vg/tp": 10,
		"lvm_logical_volume_used_bytes/vg/lv": 100, "lvm_logical_volume_used_percent/vg/lv": 25,
	}
	pool := map[string]float64{
		"lvm_thin_pool_used_bytes/vg/tp": 100, "lvm_thin_pool_used_percent/vg/tp": 10, "lvm_thin_pool_metadata_used_percent/vg/tp": 10,
	}
	later := map[string]float64{
		"lvm_thin_pool_used_bytes/vg/tp": 500, "lvm_thin_pool_used_percent/vg/tp": 50, "lvm_thin_pool_metadata_used_percent/vg/tp": 60,
		"lvm_logical_volume_used_bytes/vg/lv": 300, "lvm_logical_volume_used_percent/vg/lv": 75,
	}
	for _, tc := range []struct {
		name string
		pass thinpoolusage.Pass
		set  func(*thinpoolusage.Pool)
		want map[string]float64
	}{
		{"never measured, unreadable", measuredPass(100, 10, 100), func(p *thinpoolusage.Pool) { p.Error = "timeout" }, map[string]float64{}},
		{"never measured, inactive", measuredPass(100, 10, 100), func(p *thinpoolusage.Pool) { p.Active = false }, map[string]float64{}},
		{"rw", measuredPass(100, 10, 100), nil, first},
		{"unreadable", measuredPass(100, 10, 100), unmeasured(func(p *thinpoolusage.Pool) { p.Error = "timeout" }), first},
		{"fail", measuredPass(100, 10, 100), unmeasured(func(p *thinpoolusage.Pool) { p.Status = thinpoolusage.PoolStatus{Mode: thinpoolusage.ModeFail} }), first},
		{"inactive", measuredPass(100, 10, 100), unmeasured(func(p *thinpoolusage.Pool) { p.Active = false }), first},
		{"without totals", measuredPass(100, 10, 100), unmeasured(func(p *thinpoolusage.Pool) { p.Status.DataTotalBytes = 0 }), first},
		{"unreadable, its volume gone from LVM", measuredPass(100, 10, 100), unmeasured(func(p *thinpoolusage.Pool) {
			p.Error = "timeout"
			delete(p.Volumes, "lv")
		}), pool},
		{"unreadable again, the volume back in LVM", measuredPass(100, 10, 100), unmeasured(func(p *thinpoolusage.Pool) { p.Error = "timeout" }), pool},
		{"rw again", measuredPass(500, 60, 300), nil, later},
		{"gone from LVM", thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{}}, nil, map[string]float64{}},
		{"back in LVM, unreadable", measuredPass(500, 60, 300), func(p *thinpoolusage.Pool) { p.Error = "timeout" }, map[string]float64{}},
	} {
		pass := tc.pass
		if tc.set != nil {
			p := pass.Pools[key]
			tc.set(&p)
			pass.Pools[key] = p
		}
		m.UpdateThinPoolPass(pass, nil)
		require.Equal(t, tc.want, series(t, t.Name(), occupancy...), tc.name)
	}
}

// The figures a pool is held at live in the agent's process. After a restart, a
// pool the agent cannot measure takes the occupancy series of the pool from the
// occupancy its LVMVolumeGroup status keeps, so a pool near full that the agent
// cannot read when it comes back is still near full in the series, of the sizes
// the status gives; its volumes have no series. The first measurement replaces
// the recorded figures, a measured pool never takes them, a pool the status
// records nothing for has no series, and a pool gone from the pass loses them.
// The status is read only for a pass with a pool that cannot be measured and
// has no series.
func TestOccupancyAfterRestartFromTheStatus(t *testing.T) {
	m := GetMetrics(t.Name()) // a new process: no series, nothing held
	tp, never := thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}, thinpoolusage.PoolKey{VG: "vg", Pool: "never"}
	recorded := map[thinpoolusage.PoolKey]PoolOccupancy{tp: {UsedBytes: 700, SizeBytes: 1000, MetadataUsedBytes: 96, MetadataSizeBytes: 100}}
	reads := 0
	publisher := PassPublisher{Metrics: m, Recorded: func(context.Context) map[thinpoolusage.PoolKey]PoolOccupancy {
		reads++
		return recorded
	}}
	// The figures of a pass that did not measure a pool differ from both the
	// recorded and the measured ones to tell them apart.
	pass := func(pools map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool)) thinpoolusage.Pass {
		out := thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{}}
		for key, set := range pools {
			p := measuredPass(900, 90, 390).Pools[thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}]
			if set != nil {
				set(&p)
			}
			out.Pools[key] = p
		}
		return out
	}
	unreadable := func(p *thinpoolusage.Pool) { p.Error = "timeout" }
	measured := func(p *thinpoolusage.Pool) {
		*p = measuredPass(100, 10, 100).Pools[thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}]
	}
	fromStatus := map[string]float64{"lvm_thin_pool_used_bytes/vg/tp": 700, "lvm_thin_pool_used_percent/vg/tp": 70, "lvm_thin_pool_metadata_used_percent/vg/tp": 96}
	fromMeasurement := map[string]float64{
		"lvm_thin_pool_used_bytes/vg/tp": 100, "lvm_thin_pool_used_percent/vg/tp": 10, "lvm_thin_pool_metadata_used_percent/vg/tp": 10,
		"lvm_logical_volume_used_bytes/vg/lv": 100, "lvm_logical_volume_used_percent/vg/lv": 25,
	}
	for _, tc := range []struct {
		name     string
		pass     thinpoolusage.Pass
		recorded map[thinpoolusage.PoolKey]PoolOccupancy
		want     map[string]float64
		reads    int
	}{
		{"unreadable after a restart", pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: unreadable, never: unreadable}), recorded, fromStatus, 1},
		{"inactive, the status changed", pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: func(p *thinpoolusage.Pool) { p.Active = false }}),
			map[thinpoolusage.PoolKey]PoolOccupancy{tp: {UsedBytes: 1, SizeBytes: 1000, MetadataUsedBytes: 1, MetadataSizeBytes: 100}}, fromStatus, 1},
		{"measured", pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: measured}), recorded, fromMeasurement, 1},
		{"unreadable again", pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: unreadable}), recorded, fromMeasurement, 1},
		{"gone from the pass", thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{}}, recorded, map[string]float64{}, 1},
		{"back, unreadable, recorded no more", pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: unreadable}), map[thinpoolusage.PoolKey]PoolOccupancy{}, map[string]float64{}, 2},
		{"failed, recorded", pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: func(p *thinpoolusage.Pool) { p.Status = thinpoolusage.PoolStatus{Mode: thinpoolusage.ModeFail} }}), recorded, fromStatus, 3},
	} {
		recorded = tc.recorded
		require.NoError(t, publisher.Publish(context.Background(), tc.pass))
		require.Equal(t, tc.want, series(t, t.Name(), occupancy...), tc.name)
		require.Equal(t, tc.reads, reads, "reads of the status: %s", tc.name)
	}

	// A pool measured on the first pass after a restart takes the measurement,
	// and the status is not read.
	m, reads = GetMetrics(t.Name()+"/measured"), 0
	publisher.Metrics = m
	recorded = map[thinpoolusage.PoolKey]PoolOccupancy{tp: {UsedBytes: 700, SizeBytes: 1000, MetadataUsedBytes: 96, MetadataSizeBytes: 100}}
	require.NoError(t, publisher.Publish(context.Background(), pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: measured})))
	require.Equal(t, fromMeasurement, series(t, t.Name()+"/measured", occupancy...))
	require.Zero(t, reads)

	// Read or not, the recorded figures of a measured pool are not taken.
	m.UpdateThinPoolPass(pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: func(p *thinpoolusage.Pool) { *p = measuredPass(200, 20, 100).Pools[tp] }}), recorded)
	require.Equal(t, float64(20), series(t, t.Name()+"/measured", occupancy...)["lvm_thin_pool_metadata_used_percent/vg/tp"])
	// Nor those of a pool held at its last measurement.
	m.UpdateThinPoolPass(pass(map[thinpoolusage.PoolKey]func(*thinpoolusage.Pool){tp: unreadable}), recorded)
	require.Equal(t, float64(20), series(t, t.Name()+"/measured", occupancy...)["lvm_thin_pool_metadata_used_percent/vg/tp"])
}

// A pool LVM reports as needing a check — state c or C of its lv_attr —
// publishes the cause needs_check from the rows lvs prints: the pass does not
// measure it, and the cause is still there for the alert that asks for the
// repair. A suspended pool is not measured either, but it needs no check and
// publishes no cause.
func TestPoolNeedingACheckPublishesItsCauseFromLVS(t *testing.T) {
	m := GetMetrics(t.Name())
	for _, tc := range []struct {
		state byte
		want  map[string]float64
	}{
		{'c', map[string]float64{"thin_pool_write_stopped/vg/tp/out_of_metadata_space": 0, "thin_pool_write_stopped/vg/tp/needs_check": 1, "thin_pool_write_stopped/vg/tp/fail": 0}},
		{'C', map[string]float64{"thin_pool_write_stopped/vg/tp/out_of_metadata_space": 0, "thin_pool_write_stopped/vg/tp/needs_check": 1, "thin_pool_write_stopped/vg/tp/fail": 0}},
		{'s', map[string]float64{}},
	} {
		attr := []byte("twi-aotz--")
		attr[4] = tc.state
		lvs := []internal.LVData{
			{VGName: "vg", LVName: "tp", LVAttr: string(attr), LVSize: resource.MustParse("1000"), MetadataLv: "[tp_tmeta]"},
			{VGName: "vg", LVName: "[tp_tdata]", LVAttr: "Twi-ao----", LVSize: resource.MustParse("1000")},
			{VGName: "vg", LVName: "[tp_tmeta]", LVAttr: "ewi-ao----", LVSize: resource.MustParse("100")},
		}
		pass := thinpoolusage.Pass{Pools: thinpoolusage.Classify(lvs, map[string]struct{}{"vg": {}}, nil)}
		require.NotEmpty(t, pass.Pools[thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}].Error, "a pool in state %c was measured", tc.state)
		m.UpdateThinPoolPass(pass, nil)
		require.Equal(t, tc.want, series(t, t.Name(), "thin_pool_write_stopped"), "state %c", tc.state)
	}
}

// The write-stop causes are published for every pool the pass read; a pool it
// could not read, an inactive one and one that is gone have none. Its
// occupancy is held but for a pool that is gone.
func TestWriteStoppedCausesAndRetiredSeries(t *testing.T) {
	m := GetMetrics(t.Name())
	key := thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}
	stopped := func(oom, check, fail float64) map[string]float64 {
		return map[string]float64{"thin_pool_write_stopped/vg/tp/out_of_metadata_space": oom, "thin_pool_write_stopped/vg/tp/needs_check": check, "thin_pool_write_stopped/vg/tp/fail": fail}
	}
	for _, tc := range []struct {
		name  string
		set   func(*thinpoolusage.Pool)
		want  map[string]float64
		empty bool // no occupancy series
	}{
		{"rw", func(*thinpoolusage.Pool) {}, stopped(0, 0, 0), false},
		{"out_of_data_space", func(p *thinpoolusage.Pool) { p.Status.Mode = "out_of_data_space" }, stopped(0, 0, 0), false},
		{"out_of_metadata_space", func(p *thinpoolusage.Pool) { p.Status.Mode = "ro" }, stopped(1, 0, 0), false},
		{"needs_check", func(p *thinpoolusage.Pool) { p.Status.Mode = "ro"; p.Status.NeedsCheck = true }, stopped(0, 1, 0), false},
		// LVM reports a pool that needs a check (state c or C) without
		// figures the pass takes: the pool is not measured, and the cause is
		// still published.
		{"needs_check, not measured", func(p *thinpoolusage.Pool) {
			p.Error = "the pool needs a check"
			p.Status = thinpoolusage.PoolStatus{NeedsCheck: true}
		}, stopped(0, 1, 0), false},
		// The occupancy of a pool the pass cannot measure is held at its
		// last measurement: TestOccupancyHeldWhileThePoolCannotBeMeasured.
		{"fail", func(p *thinpoolusage.Pool) { p.Status = thinpoolusage.PoolStatus{Mode: thinpoolusage.ModeFail} }, stopped(0, 0, 1), false},
		{"unreadable", func(p *thinpoolusage.Pool) { p.Error = "timeout" }, map[string]float64{}, false},
		{"inactive", func(p *thinpoolusage.Pool) { p.Active = false }, map[string]float64{}, false},
		{"rw again", func(*thinpoolusage.Pool) {}, stopped(0, 0, 0), false},
		{"gone", nil, map[string]float64{}, true},
	} {
		pass := measuredPass(100, 10, 100)
		if tc.set == nil {
			delete(pass.Pools, key)
		} else {
			pool := pass.Pools[key]
			tc.set(&pool)
			pass.Pools[key] = pool
		}
		m.UpdateThinPoolPass(pass, nil)
		require.Equal(t, tc.want, series(t, t.Name(), "thin_pool_write_stopped"), tc.name)
		if tc.empty {
			require.Empty(t, series(t, t.Name(), occupancy...), tc.name)
		} else {
			require.Len(t, series(t, t.Name(), occupancy...), 5, tc.name)
		}
	}
}

// The help of thin_pool_write_stopped says what out_of_metadata_space is set
// by, the read-only mode of the pool without needs_check, and which writes the
// kernel fails in that mode: writes that need a new chunk or go to a chunk
// shared with a snapshot fail, and reads and writes to a chunk the volume alone
// maps pass. The kernel puts a pool in that mode when its metadata are full,
// but a pool whose table sets read_only reports it with the metadata not full,
// so the help does not equate the cause with full metadata. It does not say
// that the kernel stops the writes of the pool, or that all, every or any
// write fails, which says
// the opposite of the reads and writes that pass, nor, in one clause, that no,
// neither, none or nothing of the writes or chunks accepts, passes or succeeds:
// "no write passes", "neither mapped nor unmapped chunks accept writes". The
// negative checks guard against a later edit that forgets those writes, not
// against every wording: "writes to a mapped chunk fail too" is not caught by
// them.
func TestWriteStoppedHelpNamesTheWritesThatFail(t *testing.T) {
	desc := writeStoppedHelp()
	require.Contains(t, desc, "out_of_metadata_space (read-only mode without needs_check: writes that need a new chunk or go to a chunk shared with a snapshot fail, and reads and writes to a chunk the volume alone maps pass; the kernel puts a pool in this mode when its metadata is full, but the mode does not prove it: a pool whose device-mapper table sets read_only reports it with the metadata not full)")
	require.NotRegexp(t, `(?i)\bstops? (the )?writes\b`, desc)
	require.NotRegexp(t, `(?i)\b(all|every|any) (the )?writes?\b`, desc)
	negation := regexp.MustCompile(`(?i)\b(no|neither|none|nothing)\b`)
	write := regexp.MustCompile(`(?i)\b(writes?|chunks?)\b`)
	passes := regexp.MustCompile(`(?i)\b(accepts?|pass(es)?|succeeds?)\b`)
	for _, clause := range regexp.MustCompile(`[.;:()]`).Split(desc, -1) {
		require.False(t, negation.MatchString(clause) && write.MatchString(clause) && passes.MatchString(clause),
			"the help denies that writes pass: %q", clause)
	}
}

// The help of thin_pool_write_stopped names the pools that have the series as
// UpdateThinPoolPass publishes them: a measured pool, and a failed pool and one
// that needs a check, which the pass does not measure
// (TestWriteStoppedCausesAndRetiredSeries).
func TestWriteStoppedHelpNamesThePoolsWithTheSeries(t *testing.T) {
	require.Contains(t, writeStoppedHelp(), "Published for a measured pool, and for a pool LVM reports failed or as needing a check, which the pass does not measure.")
}

func writeStoppedHelp() string {
	descs := make(chan *prometheus.Desc, 1)
	thinPoolWriteStopped.Describe(descs)
	return (<-descs).String()
}

// A pool taken from its status after a restart keeps the thresholds of the
// alerts that the percentage LVM printed of it crossed while the status gives
// the size LVM printed it of and keeps the occupancy of that measurement, as
// each case here does. The status keeps the occupancy in bytes, whose
// share of the size can fall just below the printed percentage, which LVM
// rounds to two decimals, so the share is rounded up to hundredths. 7744
// metadata blocks of 8152 print as 95.00, and 7232 of 8036 as 90.00, though
// their shares are 94.995 % and 89.995 %. Metadata above the size LVM crops
// them to, 16192 MiB, are taken against that size, the smaller of the two the
// kernel may address: 3937894 blocks of the cropped 4145152 print as 95.00, of
// the 4161600 the status gives as the size 94.62 %.
func TestRestartKeepsThePercentagesPrintedBeforeIt(t *testing.T) {
	const block = 4096
	for _, tc := range []struct {
		name           string
		used, size     uint64
		data, metadata float64
	}{
		{"95.00", 7744 * block, 8152 * block, 95, 95},
		{"90.00", 7232 * block, 8036 * block, 90, 90},
		{"cropped metadata", 3937894 * block, 4161600 * block, 94.63, 95},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := GetMetrics(t.Name())
			key := thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}
			recorded := map[thinpoolusage.PoolKey]PoolOccupancy{key: {UsedBytes: tc.used, SizeBytes: tc.size, MetadataUsedBytes: tc.used, MetadataSizeBytes: tc.size}}
			m.UpdateThinPoolPass(thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{key: {Active: true, Error: "timeout"}}}, recorded)
			got := series(t, t.Name(), occupancy...)
			require.Equal(t, tc.data, got["lvm_thin_pool_used_percent/vg/tp"], "data")
			require.Equal(t, tc.metadata, got["lvm_thin_pool_metadata_used_percent/vg/tp"], "metadata")
		})
	}
}

// A measured pool publishes the percentages LVM printed, not the share of its
// occupancy in its size: of 9984 units, LVM prints 21.88 for 2184, whose
// share is 21.875 %.
func TestMeasuredPoolPublishesThePrintedPercentages(t *testing.T) {
	m := GetMetrics(t.Name())
	const units, used, chunk, block = 9984, 2184, 64 << 10, 4 << 10
	key := thinpoolusage.PoolKey{VG: "vg", Pool: "tp"}
	m.UpdateThinPoolPass(thinpoolusage.Pass{Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{key: {Active: true, Status: thinpoolusage.PoolStatus{
		DataBlockBytes: chunk, DataTotalBytes: units * chunk, DataUsedBytes: used * chunk, DataPercent: 2188,
		MetadataLVBytes: units * block, MetadataTotalBytes: units * block, MetadataUsedBytes: used * block, MetadataPercent: 2188, Mode: "rw",
	}}}}, nil)
	got := series(t, t.Name(), occupancy...)
	require.Equal(t, 21.88, got["lvm_thin_pool_used_percent/vg/tp"], "data")
	require.Equal(t, 21.88, got["lvm_thin_pool_metadata_used_percent/vg/tp"], "metadata")
}
