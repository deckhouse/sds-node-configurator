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

package scanner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type countingReader struct {
	client.Reader
	lists, gets int
	fail        bool
	onRead      func(context.Context)
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.gets++
	if err := r.beforeRead(ctx); err != nil {
		return err
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r *countingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	r.lists++
	if err := r.beforeRead(ctx); err != nil {
		return err
	}
	return r.Reader.List(ctx, list, opts...)
}

func (r *countingReader) beforeRead(ctx context.Context) error {
	if r.onRead != nil {
		r.onRead(ctx)
		r.onRead = nil
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if r.fail {
		return errors.New("API unavailable")
	}
	return nil
}

func reporterFixture(t *testing.T) (*VolumeReporter, *countingReader, *events.FakeRecorder, []internal.VGData, []internal.LVData) {
	t.Helper()
	api := test_utils.NewFakeClient()
	g := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"}}
	g.Spec.Local.NodeName, g.Spec.ActualVGNameOnTheNode, g.Status.VGUuid = t.Name(), "data", "uuid"
	require.NoError(t, api.Create(t.Context(), g))
	reader := &countingReader{Reader: api}
	rec := events.NewFakeRecorder(5)
	r := NewVolumeReporter(test_utils.NewFakeClient(), reader, rec, monitoring.GetMetrics(t.Name()), t.Name(), utils.ClusterTag("ours"))
	vgs := []internal.VGData{{VGName: "data", VGUUID: "uuid", VGAttr: "wz--n-", VGTags: strings.Join(utils.NewEnabledTags(internal.LVMVolumeGroupTag, g.Name), ",")}}
	lvs := []internal.LVData{{VGName: "data", VGUuid: "uuid", LVName: "lv", LVUuid: "id", LVAttr: "-wi-a-----", LvTags: utils.LLVTag("owner")}}
	return r, reader, rec, vgs, lvs
}

func (r *VolumeReporter) observe(ctx context.Context, vgs []internal.VGData, lvs []internal.LVData) error {
	return r.observeScan(ctx, r.newScan(vgs, lvs))
}

func TestPersistentFindingReads(t *testing.T) {
	r, reader, rec, vgs, lvs := reporterFixture(t)
	c := clocktesting.NewFakeClock(time.Now())
	r.clock = c
	for range 10 {
		require.NoError(t, r.observe(t.Context(), vgs, lvs))
		c.Step(time.Minute)
	}
	require.Len(t, rec.Events, 1)
	require.Zero(t, reader.lists)
	require.Equal(t, 4, reader.gets)
	c.Step(time.Minute)
	require.NoError(t, reader.Reader.(client.Client).Create(t.Context(), &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "owner"}}))
	require.NoError(t, r.observe(t.Context(), vgs, lvs))
	require.Equal(t, 5, reader.gets)
	require.Empty(t, r.previous)
}

func TestOwnerReturnsDuringChange(t *testing.T) {
	r, reader, rec, vgs, lvs := reporterFixture(t)
	for range 2 {
		require.NoError(t, r.observe(t.Context(), vgs, lvs))
	}
	require.Len(t, rec.Events, 1)
	finish, confirm := utils.AbandonLVMChangeForTest("lvextend", "data")
	defer func() { finish(); confirm() }()
	require.NoError(t, r.cached.(client.Client).Create(t.Context(), &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "owner"}}))
	reader.fail = true
	require.NoError(t, r.observe(t.Context(), vgs, lvs))
	require.Empty(t, r.previous)
}

func TestReportWhileScansOutpaceAPI(t *testing.T) {
	r, reader, rec, vgs, lvs := reporterFixture(t)
	for range 10 {
		reader.onRead = func(context.Context) {
			finish, confirm := utils.AbandonLVMChangeForTest("lvcreate", "other-vg")
			finish()
			confirm()
			r.submit(r.newScan(vgs, lvs))
		}
		require.NoError(t, r.observe(t.Context(), vgs, lvs))
	}
	require.Len(t, rec.Events, 1)
	require.Equal(t, 4, reader.gets)
}

func TestOwnerReturnsDuringUnreliableScan(t *testing.T) {
	r, reader, rec, vgs, lvs := reporterFixture(t)
	stillMissing := lvs[0]
	stillMissing.LVName, stillMissing.LVUuid, stillMissing.LvTags = "kept", "kept-id", utils.LLVTag("kept")
	lvs = append(lvs, stillMissing)
	for range 2 {
		require.NoError(t, r.observe(t.Context(), vgs, lvs))
	}
	require.Len(t, rec.Events, 1)
	gets := reader.gets
	require.NoError(t, r.cached.(client.Client).Create(t.Context(), &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "owner"}}))
	other := lvs[0]
	other.LVName, other.LVUuid, other.LvTags = "other", "other-id", utils.LLVTag("other")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		r.run(ctx, logger.NewNop(), time.Minute)
	}()
	for range 2 {
		scan := r.newScan(vgs, []internal.LVData{other})
		scan.diagnostics = []bytes.Buffer{*bytes.NewBufferString("WARNING: incomplete scan\n")}
		r.submit(scan)
		require.Eventually(t, func() bool { return len(r.scans) == 0 }, time.Second, time.Millisecond)
	}
	cancel()
	<-stopped
	require.Len(t, r.previous, 1)
	for id, obs := range r.previous {
		require.Equal(t, "kept", id.name)
		require.True(t, obs.reported)
	}
	require.Len(t, rec.Events, 1)
	require.Equal(t, gets, reader.gets)
	require.Zero(t, reader.lists)
}

func TestReportRequiresTwoCurrentScans(t *testing.T) {
	r, reader, rec, vgs, lvs := reporterFixture(t)
	ctx := t.Context()
	scan := r.newScan(vgs, lvs)
	for range 2 {
		require.NoError(t, r.observeScan(ctx, scan))
	}
	require.Empty(t, rec.Events)
	reader.onRead = func(context.Context) {
		finish, confirm := utils.AbandonLVMChangeForTest("lvremove", "data")
		finish()
		confirm()
		r.submit(r.newScan(vgs, lvs))
	}
	require.NoError(t, r.observe(ctx, vgs, lvs))
	require.Empty(t, rec.Events, "a newer scan cleared the busy keys while the API read was pending")
	finish, confirm := utils.AbandonLVMChangeForTest("lvextend", "data")
	scan = r.newScan(vgs, lvs)
	finish()
	confirm()
	require.NoError(t, r.observeScan(ctx, scan))
	require.Empty(t, r.previous)
	require.Empty(t, rec.Events)
	require.NoError(t, r.observe(ctx, vgs, lvs))
	reader.onRead = func(context.Context) {
		finish, confirm := utils.AbandonLVMChangeForTest("lvcreate", "data")
		t.Cleanup(func() { finish(); confirm() })
	}
	require.NoError(t, r.observe(ctx, vgs, lvs))
	require.Empty(t, rec.Events)
}

func TestVolumeScanDiagnostics(t *testing.T) {
	scan := volumeScan{
		vgs:  []internal.VGData{{VGName: "a"}, {VGName: "ab"}, {VGName: "b"}, {VGName: "data"}},
		pvs:  []internal.PVData{{PVName: "/dev/sda", VGName: "b"}},
		busy: map[string]bool{},
		diagnostics: []bytes.Buffer{
			*bytes.NewBufferString("WARNING: VG ab is missing PV xyz.\n"),
			*bytes.NewBufferString("WARNING: PV /dev/sda has an old header.\n"),
			*bytes.NewBufferString("WARNING: Thin pool data/pool needs a check.\n"),
		},
	}
	require.True(t, scan.checkDiagnostics())
	require.Equal(t, map[string]bool{"ab": true, "b": true, "data": true}, scan.busy)
	scan.busy = map[string]bool{}
	scan.pvs = []internal.PVData{{PVName: "/dev/sdi", PVUuid: "dup", VGName: "ab"}, {PVName: "[unknown]", PVUuid: "lost", VGName: "b"}}
	scan.diagnostics = nil
	scan.reportLog = []string{
		"WARNING: Not using device /dev/mapper/e2edup for PV dup.",
		"WARNING: PV dup prefers device /dev/sdi because device is used by LV.",
		"WARNING: Couldn't find device with uuid lost.",
		"WARNING: VG b is missing PV lost (last written to /dev/sdh).",
		"WARNING: incomplete scan",
		"WARNING: PV /dev/sda in VG a is using an old PV header, modify the VG to update.",
		"WARNING: PV guest prefers device /dev/sda because device was seen first.",
	}
	require.True(t, scan.checkDiagnostics())
	require.Equal(t, map[string]bool{"ab": true, "b": true}, scan.busy)
	scan.diagnostics = []bytes.Buffer{*bytes.NewBufferString("WARNING: incomplete scan\n")}
	require.False(t, scan.checkDiagnostics())
}

func TestStaleVolumeScanWarning(t *testing.T) {
	r, reader, _, vgs, lvs := reporterFixture(t)
	c := clocktesting.NewFakeClock(time.Now())
	r.clock = c
	reader.fail = true
	read := make(chan struct{})
	reader.onRead = func(context.Context) { close(read) }
	var output bytes.Buffer
	log, err := logger.NewLoggerToWriter(&output, logger.WarningLevel)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		r.run(ctx, log, time.Minute)
	}()
	require.Eventually(t, c.HasWaiters, time.Second, time.Millisecond)
	c.Step(55 * time.Minute)
	r.submit(r.newScan(vgs, lvs))
	select {
	case <-read:
	case <-time.After(time.Second):
		t.Fatal("no API read")
	}
	c.Step(6 * time.Minute)
	require.False(t, c.HasWaiters(), "a failed check must not postpone the warning")
	for range 3 {
		c.Step(time.Hour)
		scan := r.newScan(nil, nil)
		scan.diagnostics = []bytes.Buffer{*bytes.NewBufferString("unidentified issue")}
		r.submit(scan)
		require.Eventually(t, func() bool { return len(r.scans) == 0 }, time.Second, time.Millisecond)
	}
	cancel()
	<-stopped
	require.Equal(t, 1, strings.Count(output.String(), "no completed check"))
}

func TestReportAfterScan(t *testing.T) {
	for _, mode := range []string{"foreign warning", "slow API", "hung API"} {
		t.Run(mode, func(t *testing.T) {
			r, reader, rec, vgs, lvs := reporterFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			log := logger.NewNop()
			cfg := config.Config{CmdDeadlineDuration: time.Minute, RescanInterval: 30 * time.Millisecond}
			path := t.TempDir() + "/mountinfo"
			require.NoError(t, os.WriteFile(path, []byte(hostMountInfo), 0o600))
			var stderr bytes.Buffer
			started, release := make(chan struct{}), make(chan struct{})
			if mode != "foreign warning" {
				reader.onRead = func(readCtx context.Context) {
					close(started)
					select {
					case <-release:
					case <-readCtx.Done():
					}
				}
			} else {
				stderr.WriteString("WARNING: VG name guest is used by VGs abc and def.\nFix duplicate VG names with vgrename uuid, a device filter, or system IDs.\n")
			}
			cmd := mock_utils.NewMockCommands(gomock.NewController(t))
			cmd.EXPECT().ListLoopDevices(gomock.Any()).Return("", nil, nil).AnyTimes()
			cmd.EXPECT().GetAllLVs(gomock.Any()).Return(lvs, "", stderr, nil).AnyTimes()
			cmd.EXPECT().GetAllVGs(gomock.Any()).Return(vgs, "", bytes.Buffer{}, nil).AnyTimes()
			cmd.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "", bytes.Buffer{}, nil).AnyTimes()
			cmd.EXPECT().GetBlockDevices(gomock.Any()).Return(nil, "", bytes.Buffer{}, nil).AnyTimes()
			s := &scanner{commands: cmd, hostMountInfo: path, volumes: r}
			c := cache.New()
			run := startListenWith(t, s, cfg, func(int32) error { return s.fillTheCache(ctx, log, c, cfg, r.metrics) })
			defer run.stop(t)
			defer cancel()
			if mode != "foreign warning" {
				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Fatal("no API read")
				}
				require.Eventually(t, func() bool { return run.passes.Load() >= 10 }, 3*time.Second, 5*time.Millisecond, "discovery blocked behind reporting API")
				require.Empty(t, rec.Events)
				if mode == "hung API" {
					return
				}
				close(release)
			}
			require.Eventually(t, func() bool { return len(rec.Events) > 0 }, 3*time.Second, 5*time.Millisecond)
		})
	}
}

func TestUnreferencedVolumes(t *testing.T) {
	ctx := t.Context()
	api, cached := test_utils.NewFakeClient(), test_utils.NewFakeClient()
	reader := &countingReader{Reader: api}
	rec := events.NewFakeRecorder(20)
	node := t.Name()
	vg := internal.VGData{VGName: "vg", VGUUID: "uuid", VGAttr: "wz--n-", VGTags: strings.Join(utils.NewEnabledTags(internal.LVMVolumeGroupTag, "group"), ",")}
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group", UID: "original"}}
	group.Spec.Local.NodeName = node
	group.Spec.ActualVGNameOnTheNode = vg.VGName
	group.Status.VGUuid = vg.VGUUID
	require.NoError(t, api.Create(ctx, group))
	makeReporter := func() *VolumeReporter {
		return NewVolumeReporter(cached, reader, rec, monitoring.GetMetrics(node), node, utils.ClusterTag("ours"))
	}
	r := makeReporter()
	lv := func(name, tags string) internal.LVData {
		return internal.LVData{VGName: "vg", VGUuid: "uuid", LVName: name, LVUuid: name + "-uuid", LvTags: tags,
			LVAttr: "Vwi-a-tz--", PoolName: "pool", LVSize: resource.MustParse("2Gi")}
	}
	thin := lv("thin", utils.LLVTag("missing"))
	thick := lv("thick", utils.LLVTag("missing-thick"))
	thick.LVAttr, thick.PoolName = "-wi-a-----", ""
	snap := lv("snapshot", strings.Join(utils.NewEnabledTags(v1alpha1.LLVSNameTag, "missing-snapshot"), ","))
	pool := lv("pool", utils.LLVTag("bogus"))
	pool.LVAttr = "twi-aotz--"
	deleting := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "deleting", Finalizers: []string{"test.io/keep"}}}
	require.NoError(t, api.Create(ctx, deleting))
	require.NoError(t, api.Delete(ctx, deleting))
	require.NoError(t, api.Create(ctx, &v1alpha1.LVMLogicalVolumeSnapshot{ObjectMeta: metav1.ObjectMeta{Name: "live"}}))
	require.NoError(t, cached.Create(ctx, &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "cached"}}))
	ignored := []internal.LVData{
		pool, lv("manual", ""), lv("unknown", internal.LVMTags[0]), lv("bad", utils.LLVTag("a")+","+utils.LLVTag("b")),
		lv("removed", utils.LLVTag("deleting")), lv("new", utils.LLVTag("cached")),
		lv("live-snap", strings.Join(utils.NewEnabledTags(v1alpha1.LLVSNameTag, "live"), ",")),
		lv("no-agent-tag", v1alpha1.LLVSNameTag+"=lost"),
	}
	all := append([]internal.LVData{thin, thick, snap}, ignored...)
	pass := func(volumes []internal.LVData) {
		t.Helper()
		require.NoError(t, r.observe(ctx, []internal.VGData{vg}, volumes))
	}
	type totals map[string]monitoring.VolumeTotals
	check := func(want totals) {
		t.Helper()
		fs, err := metrics.Registry.Gather()
		require.NoError(t, err)
		got := totals{}
		const prefix = "sds_node_configurator_lvm_unreferenced_"
		for _, f := range fs {
			if !strings.HasPrefix(f.GetName(), prefix) {
				continue
			}
			for _, m := range f.Metric {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				if labels["node"] == node {
					require.Len(t, labels, 3)
					require.Equal(t, "vg", labels["volume_group"])
					poolName := labels["thin_pool"]
					total := got[poolName]
					switch f.GetName() {
					case prefix + "logical_volumes":
						total.Count = m.GetGauge().GetValue()
					case prefix + "logical_volume_size_bytes":
						total.Bytes = m.GetGauge().GetValue()
					default:
						t.Fatalf("unexpected metric %s", f.GetName())
					}
					got[poolName] = total
				}
			}
		}
		require.Equal(t, want, got)
	}
	empty := totals{}
	want := totals{"pool": {Count: 2, Bytes: 4 << 30}, "": {Count: 1, Bytes: 2 << 30}}
	pass(all)
	check(empty)
	r = makeReporter()
	pass(all)
	check(empty)
	require.Empty(t, rec.Events)
	pass(all)
	check(want)
	require.Len(t, rec.Events, 1)
	event := <-rec.Events
	for _, s := range []string{"Warning UnreferencedLogicalVolumes", "thin", "thick", "snapshot"} {
		require.Contains(t, event, s)
	}
	pass(all)
	require.Empty(t, rec.Events)
	partial := vg
	partial.VGAttr = "wz-pn-"
	require.NoError(t, r.observe(ctx, []internal.VGData{partial}, nil))
	check(want)
	reader.fail = true
	require.Error(t, r.observe(ctx, []internal.VGData{vg}, ignored))
	check(want)
	reader.fail = false
	pass(all)
	require.Empty(t, rec.Events)
	pass([]internal.LVData{thick})
	check(totals{"": {Count: 1, Bytes: 2 << 30}})
	require.NoError(t, r.observe(ctx, nil, nil))
	check(empty)

	pass([]internal.LVData{thin})
	finish, confirm := utils.AbandonLVMChangeForTest("lvcreate", "vg")
	defer func() { finish(); confirm() }()
	pass([]internal.LVData{thin})
	finish()
	pass([]internal.LVData{thin})
	check(empty)
	confirm()
	pass([]internal.LVData{thin})
	check(empty)
	require.NoError(t, api.Create(ctx, &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "missing"}}))
	pass([]internal.LVData{thin})
	check(empty)
	require.Empty(t, rec.Events)

	replaced := thick
	replaced.LVUuid = "new-uuid"
	pass([]internal.LVData{thick})
	pass([]internal.LVData{replaced})
	check(empty)
	require.Empty(t, rec.Events)

	reader.lists, reader.gets = 0, 0
	pass([]internal.LVData{lv("new", utils.LLVTag("cached"))})
	require.Zero(t, reader.lists)
	require.Zero(t, reader.gets)

	var many []internal.LVData
	for i := range 200 {
		name := fmt.Sprintf("volume-%03d", i)
		many = append(many, lv(name, utils.LLVTag(name)))
	}
	reader.lists, reader.gets = 0, 0
	pass(many)
	pass(many)
	require.Equal(t, 2, reader.lists)
	require.Equal(t, 2, reader.gets)
	require.Len(t, rec.Events, 1)
	require.LessOrEqual(t, len(<-rec.Events), 1024+len("Warning UnreferencedLogicalVolumes "))
	check(totals{"pool": {Count: 200, Bytes: 400 << 30}})
	pass(ignored)
	pass(ignored)
	check(empty)
	require.Empty(t, rec.Events)
}

func TestUnreferencedVolumesRequireOwnGroup(t *testing.T) {
	ctx := t.Context()
	api := test_utils.NewFakeClient()
	g := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}}
	g.Spec.Local.NodeName = "local"
	g.Spec.ActualVGNameOnTheNode = "data"
	g.Status.VGUuid = "vg-uuid"
	require.NoError(t, api.Create(ctx, g))
	vg := internal.VGData{VGName: "data", VGUUID: "vg-uuid", VGAttr: "wz--n-", VGTags: strings.Join(utils.NewEnabledTags(internal.LVMVolumeGroupTag, g.Name), ",")}
	foreign := vg
	foreign.VGTags += "," + utils.ClusterTag("another")
	other := vg
	other.VGUUID = "replacement"
	for _, tc := range []struct {
		name, node string
		vgs        []internal.VGData
	}{
		{"another node", "other", []internal.VGData{vg}},
		{"foreign cluster", "local", []internal.VGData{foreign}},
		{"changed UUID", "local", []internal.VGData{other}},
		{"ambiguous name", "local", []internal.VGData{vg, other}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := events.NewFakeRecorder(5)
			r := NewVolumeReporter(api, api, rec, monitoring.GetMetrics(tc.node), tc.node, utils.ClusterTag("ours"))
			lvs := []internal.LVData{{VGName: "data", VGUuid: tc.vgs[0].VGUUID, LVName: "lv", LVUuid: "id", LVAttr: "-wi-a-----", LvTags: utils.LLVTag("owner")}}
			for range 2 {
				require.NoError(t, r.observe(t.Context(), tc.vgs, lvs))
			}
			require.Empty(t, r.previous)
			require.Empty(t, rec.Events)
		})
	}
}
