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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/health"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

// foreignPoolTag is a tag the agent neither sets nor reads. The fixture pool
// carries it, and the tests that check a pass leaves the tags of the pool as
// they were look for it.
const foreignPoolTag = "example.com/profile"

func TestThinPoolMath(t *testing.T) {
	const ti = uint64(1) << 40
	ratio := func(s string) *big.Rat {
		r, e := thinpool.AllocationRatio(s)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	t.Run("addressable table", func(t *testing.T) {
		for _, tc := range []struct{ chunk, want uint64 }{{128 << 10, 253 * ti / 8}, {256 << 10, 253 * ti / 4}, {512 << 10, 253 * ti / 2}, {1 << 20, 253 * ti}} {
			if got := thinpool.AddressableSize(tc.chunk); got.Cmp(new(big.Int).SetUint64(tc.want)) != 0 {
				t.Errorf("chunk %d: %s want %d", tc.chunk, got, tc.want)
			}
		}
		if thinpool.AddressableSize(math.MaxUint64).BitLen() <= 64 {
			t.Fatal("addressability overflowed")
		}
	})
	t.Run("metadata and effective limit", func(t *testing.T) {
		if n := thinpool.RequiredMetadata(ti, 128<<10, ratio("300%")); n.Uint64() != 1792<<20 {
			t.Errorf("high-limit metadata %s", n)
		}
		if n := thinpool.RequiredMetadata(ti, 128<<10, ratio("100%")); n.Uint64() != 768<<20 {
			t.Errorf("mapping overhead %s", n)
		}
		if n := thinpool.RequiredMetadata(1, 128<<10, ratio("100%")); n.Uint64() != 1 {
			t.Errorf("fractional-byte ceiling %s", n)
		}
		if n := thinpool.ClampMetadata(big.NewInt(1)); n != 2<<20 {
			t.Errorf("minimum metadata %d", n)
		}
		if n := thinpool.ClampMetadata(new(big.Int).SetUint64(math.MaxUint64)); n != 16192<<20 {
			t.Errorf("maximum metadata %d", n)
		}
		b := thinpool.MetadataBudget(ti, 128<<10, new(big.Int).SetUint64(3*ti), ratio("150%"), 768<<20, 1)
		if b.Required.Uint64() != 1792<<20 || b.Target != 1792<<20 {
			t.Errorf("oversubscribed budget %+v", b)
		}
		b = thinpool.MetadataBudget(ti, 128<<10, new(big.Int).SetUint64(ti), ratio("150%"), 768<<20, 1)
		if b.Target != 1536<<20 || b.Delta != 768<<20 {
			t.Errorf("the step doubles the metadata to 1536 MiB, not to the 768 MiB budget: %+v", b)
		}
		b = thinpool.MetadataBudget(64*ti, 128<<10, new(big.Int).SetUint64(64*ti), ratio("150%"), thinpool.MaxMetadata, 1)
		if b.Delta != 0 || b.Below || b.Recommended != thinpool.MaxMetadata || b.Target != thinpool.MaxMetadata || b.Required.Cmp(new(big.Int).SetUint64(thinpool.MaxMetadata)) <= 0 {
			t.Errorf("LVM cap %+v", b)
		}
		for _, tc := range []struct {
			used          uint64
			due, occupied bool
		}{{499, false, false}, {500, true, false}, {799, true, false}, {800, true, true}} {
			b = thinpool.MetadataBudget(1, 128<<10, new(big.Int).SetUint64(1), ratio("150%"), 1000, tc.used)
			if occupied := thinpool.OccupiedAtLeast(tc.used, 1000, thinpool.MetadataCriticalPercent); b.Due != tc.due || occupied != tc.occupied {
				t.Errorf("occupancy %d: %+v, at least %d%%: %v", tc.used, b, thinpool.MetadataCriticalPercent, occupied)
			}
		}
	})
	t.Run("cell boundary", func(t *testing.T) {
		for _, tc := range []struct{ used, declared, want uint64 }{
			{0, 1 << 30, 0}, {1, 1 << 30, 64 << 20}, {(64 << 20) + 1, 1 << 30, 128 << 20},
			{100 << 20, 100 << 20, 100 << 20}, {1, 1, 1}, {math.MaxUint64, math.MaxUint64, math.MaxUint64},
			{100000001, 100000000001, 100000001}, {100000002, 100000000001, 200000002},
		} {
			if got := thinpool.CellUpperBound(tc.used, tc.declared); got != tc.want {
				t.Errorf("used %d declared %d: %d want %d", tc.used, tc.declared, got, tc.want)
			}
		}
	})
	t.Run("extension triggers and metadata charge", func(t *testing.T) {
		// Below 50% no step is wanted, the budget covered or not; from 50%
		// one is, the budget covered or not; a snapshot asks for one at any
		// occupancy.
		for _, tc := range []struct {
			metadata, used  uint64
			requested, want bool
		}{{1 << 20, 1, false, false}, {1 << 20, 1, true, true}, {100 << 20, 1, false, false}, {100 << 20, 50 << 20, false, true}, {1 << 20, 1 << 19, false, true}} {
			b := thinpool.MetadataBudget(1, 128<<10, new(big.Int).SetUint64(1), ratio("150%"), tc.metadata, tc.used)
			if metadataStepWanted(b, tc.requested) != tc.want {
				t.Errorf("step wanted for metadata=%d used=%d requested=%t: %+v", tc.metadata, tc.used, tc.requested, b)
			}
		}
		for _, tc := range []struct{ used, want uint64 }{{0, 0}, {1, 64}, {(128 << 10) + 1, 128}} {
			if got := thinpool.MetadataForObject(tc.used, 128<<10); got.Uint64() != tc.want {
				t.Errorf("metadata charge %s want %d", got, tc.want)
			}
		}
		if raw := thinpool.RequiredMetadata(math.MaxUint64, 1, ratio("300%")); raw.BitLen() <= 64 {
			t.Fatalf("raw metadata overflowed: %s", raw)
		}
	})

	t.Log("checked 4 addressability points, metadata budgets and 8 cell boundaries; no LVM calls")
}

type publicationInterleavingClient struct {
	client.Client
	gets, writes int
	beforeGet    func(int)
	beforeWrite  func(int) error
}

func (c *publicationInterleavingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, options ...client.GetOption) error {
	c.gets++
	if c.beforeGet != nil {
		c.beforeGet(c.gets)
	}
	return c.Client.Get(ctx, key, obj, options...)
}

func (c *publicationInterleavingClient) Status() client.SubResourceWriter {
	return &publicationInterleavingStatus{SubResourceWriter: c.Client.Status(), owner: c}
}

type publicationInterleavingStatus struct {
	client.SubResourceWriter
	owner *publicationInterleavingClient
}

func (w *publicationInterleavingStatus) Update(ctx context.Context, obj client.Object, options ...client.SubResourceUpdateOption) error {
	w.owner.writes++
	if w.owner.beforeWrite != nil {
		if err := w.owner.beforeWrite(w.owner.writes); err != nil {
			return err
		}
	}
	return w.SubResourceWriter.Update(ctx, obj, options...)
}

func TestDiscoveryPreservesChangedGroupIdentity(t *testing.T) {
	for _, change := range []string{"foreign replacement", "same-node replacement", "changed VG", "changed node"} {
		for _, stage := range []string{"before status", "status conflict", "before condition", "condition conflict"} {
			t.Run(change+"/"+stage, func(t *testing.T) {
				ctx := context.Background()
				d := setupDiscoverer(&DiscovererConfig{NodeName: "node"})
				base := d.cl
				cl := &publicationInterleavingClient{Client: base}
				setDiscovererClient(d, cl)
				old := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "recreated", UID: "old"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"}}}
				if err := base.Create(ctx, old); err != nil {
					t.Fatal(err)
				}
				var wanted v1alpha1.LVMVolumeGroupStatus
				changeIdentity := func() {
					current := &v1alpha1.LVMVolumeGroup{}
					if err := base.Get(ctx, client.ObjectKeyFromObject(old), current); err != nil {
						t.Fatal(err)
					}
					if err := base.Delete(ctx, current); err != nil {
						t.Fatal(err)
					}
					replacement := old.DeepCopy()
					replacement.ResourceVersion = ""
					switch change {
					case "foreign replacement":
						replacement.UID = "new"
						replacement.Spec.Local.NodeName = "other"
						replacement.Spec.ActualVGNameOnTheNode = "different"
					case "same-node replacement":
						replacement.UID = "new"
					case "changed VG":
						replacement.Spec.ActualVGNameOnTheNode = "different"
					case "changed node":
						replacement.Spec.Local.NodeName = "other"
					}
					replacement.Status = v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("7Ti"), Conditions: []metav1.Condition{{Type: internal.TypeVGReady, Status: metav1.ConditionFalse, Reason: "Preserved", Message: "replacement status"}}}
					wanted = *replacement.Status.DeepCopy()
					if err := base.Create(ctx, replacement); err != nil {
						t.Fatal(err)
					}
				}
				wantWrites := 0
				switch stage {
				case "before status":
					changeIdentity()
				case "before condition":
					wantWrites = 1
					cl.beforeGet = func(n int) {
						if n == 2 {
							changeIdentity()
						}
					}
				case "status conflict", "condition conflict":
					wantWrites = 1
					if stage == "condition conflict" {
						wantWrites = 2
					}
					cl.beforeWrite = func(n int) error {
						if n == wantWrites {
							changeIdentity()
							return apierrors.NewConflict(schema.GroupResource{Resource: "lvmvolumegroups"}, old.Name, errors.New("replaced"))
						}
						return nil
					}
				}
				candidate := internal.LVMVolumeGroupCandidate{ActualVGNameOnTheNode: "one", VGSize: resource.MustParse("1Ti"), Nodes: map[string][]internal.LVMVGDevice{"node": {}}}
				if err := d.UpdateLVMVolumeGroupByCandidate(ctx, old, candidate); err != nil {
					t.Fatal(err)
				}
				fresh := &v1alpha1.LVMVolumeGroup{}
				if err := base.Get(ctx, client.ObjectKeyFromObject(old), fresh); err != nil {
					t.Fatal(err)
				}
				if !equality.Semantic.DeepEqual(fresh.Status, wanted) || cl.writes != wantWrites {
					t.Fatalf("changed identity received stale publication: writes=%d want=%d status=%+v", cl.writes, wantWrites, fresh.Status)
				}
			})
		}
	}
}

func TestFiguresPublisherPreservesAmbiguousVGStatus(t *testing.T) {
	for _, reversed := range []bool{false, true} {
		t.Run(map[bool]string{false: "original first", true: "original last"}[reversed], func(t *testing.T) {
			p, cl, pass, _ := newPublication(t)
			ctx := context.Background()
			if err := publishAll(ctx, p, pass); err != nil {
				t.Fatal(err)
			}
			oldGroup, oldVolume := &v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{}
			if err := cl.Get(ctx, client.ObjectKey{Name: "group"}, oldGroup); err != nil {
				t.Fatal(err)
			}
			if err := cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, oldVolume); err != nil {
				t.Fatal(err)
			}
			_, vg, _ := publicationFixture(t)
			duplicate := vg
			duplicate.VGUUID = "different"
			vgs := []internal.VGData{vg, duplicate}
			if reversed {
				vgs[0], vgs[1] = vgs[1], vgs[0]
			}
			p.Source.Cache.StoreVGs(vgs, bytes.Buffer{})
			pool := pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}]
			pool.Status.MetadataUsedBytes++
			volume := pool.Volumes["snapshot"]
			used := uint64(256 << 20)
			volume.UsedBytes = &used
			pool.Volumes["snapshot"] = volume
			pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}] = pool
			before := cl.writes
			if err := publishAll(ctx, p, pass); err != nil {
				t.Fatal(err)
			}
			group, gotVolume := &v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{}
			if err := cl.Get(ctx, client.ObjectKey{Name: "group"}, group); err != nil {
				t.Fatal(err)
			}
			if err := cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, gotVolume); err != nil {
				t.Fatal(err)
			}
			if cl.writes != before || !equality.Semantic.DeepEqual(group.Status, oldGroup.Status) || !equality.Semantic.DeepEqual(gotVolume.Status, oldVolume.Status) {
				t.Fatalf("ambiguous VG changed status: writes=%d group=%+v volume=%+v", cl.writes-before, group.Status, gotVolume.Status)
			}
			// Repeated observations of the same UUID are unambiguous, as in discovery.
			p.Source.Cache.StoreVGs([]internal.VGData{vg, vg}, bytes.Buffer{})
			if err := publishAll(ctx, p, pass); err != nil {
				t.Fatal(err)
			}
			if cl.writes != before+2 {
				t.Fatalf("unambiguous VG did not publish both changed statuses: writes=%d", cl.writes-before)
			}
		})
	}
}

func TestPoolStatusDiffUsesExactQuantities(t *testing.T) {
	for _, field := range []string{"UsedSize", "ActualSize", "AllocatedSize", "AvailableSpace", "MetadataSize", "MetadataUsedSize", "ChunkSize", "MaxAddressableSize"} {
		t.Run(field, func(t *testing.T) {
			a, b := v1alpha1.LVMVolumeGroupThinPoolStatus{}, v1alpha1.LVMVolumeGroupThinPoolStatus{}
			set := func(s *v1alpha1.LVMVolumeGroupThinPoolStatus, q resource.Quantity) {
				switch field {
				case "UsedSize":
					s.UsedSize = q
				case "ActualSize":
					s.ActualSize = q
				case "AllocatedSize":
					s.AllocatedSize = q
				case "AvailableSpace":
					s.AvailableSpace = q
				case "MetadataSize":
					s.MetadataSize = &q
				case "MetadataUsedSize":
					s.MetadataUsedSize = &q
				case "ChunkSize":
					s.ChunkSize = &q
				case "MaxAddressableSize":
					s.MaxAddressableSize = &q
				}
			}
			set(&a, resource.MustParse("1"))
			set(&b, resource.MustParse("18446744073709551617"))
			if !hasStatusPoolDiff([]v1alpha1.LVMVolumeGroupThinPoolStatus{a}, []v1alpha1.LVMVolumeGroupThinPoolStatus{b}) {
				t.Fatal("exact Quantity change is invisible to status diff")
			}
			set(&b, resource.MustParse("1000m"))
			if hasStatusPoolDiff([]v1alpha1.LVMVolumeGroupThinPoolStatus{a}, []v1alpha1.LVMVolumeGroupThinPoolStatus{b}) {
				t.Fatal("equivalent Quantity representation caused a status diff")
			}
		})
	}
}

func TestFiguresPublisherPublishesLargeAllocationChange(t *testing.T) {
	p, cl, _, lvs := newPublication(t)
	ctx := context.Background()
	lvs[0].ChunkSize = resource.Quantity{}
	lvs[0].MetadataLv = ""
	lvs[2].LVAttr, lvs[3].LVAttr = "Vwi-a-tz--", "Vwi-a-tz--"
	lvs[2].LVSize, lvs[3].LVSize = resource.MustParse("4Mi"), resource.MustParse("4Mi")
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	if err := p.Publish(ctx, thinpoolusage.Pass{}); err != nil {
		t.Fatal(err)
	}
	before := cl.writes
	lvs[2].LVSize, lvs[3].LVSize = resource.MustParse("9223372036858970112"), resource.MustParse("9223372036858970112")
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	if err := p.Publish(ctx, thinpoolusage.Pass{}); err != nil {
		t.Fatal(err)
	}
	group := &v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: "group"}, group); err != nil {
		t.Fatal(err)
	}
	want := resource.MustParse("18446744073717940224")
	status := group.Status.ThinPools[0]
	if status.AllocatedSize.Cmp(want) != 0 || cl.writes != before+1 || status.MetadataSize != nil || status.ChunkSize != nil || status.Message != "" || status.MetadataVerdict != "Unknown" {
		t.Fatalf("large allocation change: writes=%d stored=%s want=%s status=%+v", cl.writes-before, status.AllocatedSize.AsDec(), want.AsDec(), status)
	}
}

func TestPoolAllocationIsScopedToVG(t *testing.T) {
	lvs := []internal.LVData{
		{VGName: "one", VGUuid: "1", LVName: "pool", LVAttr: "t", LVSize: resource.MustParse("1Gi")},
		{VGName: "two", VGUuid: "2", LVName: "pool", LVAttr: "t", LVSize: resource.MustParse("1Gi")},
		{VGName: "one", VGUuid: "1", LVName: "a", PoolName: "pool", LVSize: resource.MustParse("100Mi")},
		{VGName: "two", VGUuid: "2", LVName: "b", PoolName: "pool", LVSize: resource.MustParse("200Mi")},
	}

	for _, tc := range []struct {
		vg, uuid string
		want     int64
	}{{"one", "1", 100 << 20}, {"two", "2", 200 << 20}} {
		vg := internal.VGData{VGName: tc.vg, VGUUID: tc.uuid}
		inputs := poolInputs(sortThinPoolsByVG(getThinPools(lvs), []internal.VGData{vg}), sortLVByThinPool(lvs), vg, nil)
		got, err := thinPoolStatuses(v1alpha1.LVMVolumeGroup{}, inputs)
		if err != nil || len(got) != 1 || got[0].AllocatedSize.Value() != tc.want {
			t.Fatalf("VG %s allocation: %+v err=%v", tc.vg, got, err)
		}
	}
}

func publicationFixture(t *testing.T) ([]internal.LVData, internal.VGData, thinpoolusage.Pass) {
	t.Helper()
	var report internal.LVReport
	const fixture = `{"report":[{"lv":[
 {"vg_name":"one","vg_uuid":"1","lv_name":"pool","lv_attr":"twi-a-tz--","lv_size":"1099511627776","chunk_size":"524288","metadata_lv":"[pool_tmeta]","lv_tags":"` + foreignPoolTag + `=Capacity","data_percent":"12.5"},
 {"vg_name":"one","vg_uuid":"1","lv_name":"[pool_tmeta]","lv_attr":"ewi-a-----","lv_size":"134217728"},
 {"vg_name":"one","vg_uuid":"1","lv_name":"snapshot","lv_uuid":"snap-uuid","pool_lv":"pool","lv_attr":"Vri-a-tz--","lv_size":"1073741824"},
 {"vg_name":"one","vg_uuid":"1","lv_name":"writable","lv_uuid":"writable-uuid","pool_lv":"pool","lv_attr":"Vwi-a-tz--","lv_size":"1073741824"}
 ]}]}`
	if err := json.Unmarshal([]byte(fixture), &report); err != nil {
		t.Fatal(err)
	}
	lvs := report.Report[0].LV
	vg := internal.VGData{VGName: "one", VGUUID: "1", VGFree: resource.MustParse("10Gi")}
	used := uint64((64 << 20) + 1)
	pass := thinpoolusage.Pass{ID: 1, Pools: map[thinpoolusage.PoolKey]thinpoolusage.Pool{{VG: "one", Pool: "pool"}: {LV: lvs[0], Active: true,
		Status:  thinpoolusage.PoolStatus{DataUsedBytes: 17, MetadataTotalBytes: 256 << 20, MetadataLVBytes: 256 << 20, MetadataUsedBytes: 32 << 20},
		Volumes: map[string]thinpoolusage.Volume{"snapshot": {LV: lvs[2], UsedBytes: &used}, "writable": {LV: lvs[3], UsedBytes: &used}}}}}
	return lvs, vg, pass
}
func poolStatus(t *testing.T, lvs []internal.LVData, vg internal.VGData, pass thinpoolusage.Pass, issues map[string]map[string]string, group v1alpha1.LVMVolumeGroup) []v1alpha1.LVMVolumeGroupThinPoolStatus {
	t.Helper()
	inputs := poolInputs(sortThinPoolsByVG(getThinPools(lvs), []internal.VGData{vg}), sortLVByThinPool(lvs), vg, issues, lvs)
	status, err := thinPoolStatuses(group, inputs, poolStatusOptions{Pass: pass, Log: logger.NewNop(), Shortages: map[thinpoolusage.PoolKey]string{{VG: "one", Pool: "pool"}: "data growth postponed"}})
	if err != nil {
		t.Fatal(err)
	}
	return status
}
func TestPoolStatusPublication(t *testing.T) {
	lvs, vg, pass := publicationFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	t.Run("measured protected charge and actual chunk", func(t *testing.T) {
		status := poolStatus(t, lvs, vg, pass, nil, v1alpha1.LVMVolumeGroup{})[0]
		if status.AllocatedSize.Value() != (128<<20)+(1<<30) || status.UsedSize.Value() != 17 || status.MetadataUsedSize.Value() != 32<<20 || status.MetadataSize.Value() != 256<<20 {
			t.Fatalf("measured status %+v", status)
		}
		if status.ActualSize.Value() != 1<<40 || status.AvailableSpace.Value() != 3*(1<<39)-((128<<20)+(1<<30)) || status.AllocationLimit != "150%" {
			t.Fatalf("scan capacity and budget fields %+v", status)
		}
		if status.ChunkSize.Value() != 512<<10 || status.MaxAddressableSize.Value() != 1265*(1<<40)/10 {
			t.Fatalf("actual chunk status %+v", status)
		}
	})
	for _, branch := range []string{"writable", "inactive", "unreadable", "unmeasured", "empty", "recreated", "missing UUID"} {
		t.Run("protected charge "+branch, func(t *testing.T) {
			lvs, vg, p := publicationFixture(t)
			pool := p.Pools[key]
			v := pool.Volumes["snapshot"]
			expected := int64(2 << 30)
			switch branch {
			case "writable":
				lvs[2].LVAttr = "Vwi-a-tz--"
			case "inactive":
				lvs[2].LVAttr = "Vri---tz--"
			case "unreadable":
				pool.Error = "read timed out"
			case "unmeasured":
				v.UsedBytes = nil
			case "recreated":
				lvs[2].LVUuid = "replacement"
			case "missing UUID":
				v.LV.LVUuid = ""
			case "empty":
				zero := uint64(0)
				v.UsedBytes = &zero
				expected = 1 << 30
			}
			pool.Volumes["snapshot"] = v
			p.Pools[key] = pool
			status := poolStatus(t, lvs, vg, p, nil, v1alpha1.LVMVolumeGroup{})[0]
			if status.AllocatedSize.Value() != expected {
				t.Fatalf("allocation %d want %d", status.AllocatedSize.Value(), expected)
			}
			require.Equal(t, 3*int64(1<<39)-expected, status.AvailableSpace.Value())
		})
	}
	t.Run("unknown clears only measurements and appends causes", func(t *testing.T) {
		p := pass
		pool := p.Pools[key]
		pool.Error = "device timeout"
		p.Pools[key] = pool
		status := poolStatus(t, lvs, vg, p, map[string]map[string]string{"one1": {"pool": "lvs failure"}}, v1alpha1.LVMVolumeGroup{})[0]
		if status.Ready || status.MetadataVerdict != "Unknown" || status.MetadataUsedSize != nil || status.MetadataSize == nil || status.MetadataSize.Value() != 128<<20 {
			t.Fatalf("unknown status %+v", status)
		}
		for _, text := range []string{"lvs failure", "device timeout", "data growth postponed"} {
			if !strings.Contains(status.Message, text) {
				t.Fatalf("missing %q in %q", text, status.Message)
			}
		}
	})
	// The chunk is the one LVM reports.
	t.Run("inactive pool publishes the chunk LVM reports", func(t *testing.T) {
		lvs, vg, p := publicationFixture(t)
		lvs[0].ChunkSize = resource.MustParse("1Mi")
		pool := p.Pools[key]
		pool.Active = false
		p.Pools[key] = pool
		g := v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool"}}}}
		status := poolStatus(t, lvs, vg, p, nil, g)[0]
		if status.ChunkSize.Value() != 1<<20 || status.MaxAddressableSize.Value() != 253*(1<<40) || status.MetadataVerdict != "Unknown" || status.MetadataUsedSize != nil {
			t.Fatalf("inactive adopted pool %+v", status)
		}
	})
	// The remedy of a deficit follows its cause. Below the LVM limit, Volume
	// Group space covers it. Beyond the limit a lower allocationLimit covers it
	// only while the requirement at the lowest limit, 100%, with what the pool
	// already allocates, is within the limit: in "allocations" the volumes
	// allocate twice the pool, in "empty pool" a pool that allocates nothing,
	// with an explicit limit of 100%, alone needs more metadata than LVM
	// allows, and then the remedy is to take load off the pool, in the words
	// of the LVMSizeLimit alert and the FAQ. No remedy promises a larger chunk.
	t.Run("deficit causes do not change verdict", func(t *testing.T) {
		const offload = "even at an allocationLimit of 100%"
		const offloadAction = "move volumes to other thin pools, delete volumes the pool no longer needs, and place new volumes in pools whose metadata covers them"
		for _, tc := range []struct {
			name, size, limit, writable, chunk string
			empty                              bool
			used                               uint64
			want                               string
			remedies                           []string
			not                                string
		}{
			// Half occupied, so a step is due, and no room for it.
			{name: "space", used: 64 << 20, want: "insufficient free space", remedies: []string{"add a device"}, not: "reduce allocationLimit"},
			// Less than half occupied: no step is due, room or not, and no
			// device is advised.
			{name: "below half", used: 1, want: "less than 50% occupied", not: "add a device"},
			{name: "limit", size: "70Ti", limit: "150%", want: "LVM metadata size limit", remedies: []string{"reduce allocationLimit"}, not: offload},
			{name: "allocations", size: "16Ti", limit: "100%", writable: "32Ti", chunk: "128Ki", want: "LVM metadata size limit", remedies: []string{offload, offloadAction}, not: "reduce allocationLimit"},
			{name: "empty pool", size: "12Ti", limit: "100%", chunk: "64Ki", empty: true, want: "LVM metadata size limit", remedies: []string{offload, offloadAction}, not: "reduce allocationLimit"},
		} {
			lvs, vg, p := publicationFixture(t)
			vg.VGFree = resource.MustParse("0")
			pool := p.Pools[key]
			pool.Status.MetadataUsedBytes = max(tc.used, 1)
			pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
			if tc.empty {
				lvs = lvs[:2]
				pool.Volumes = nil
				pool.Status.DataUsedBytes = 0
			}
			group := v1alpha1.LVMVolumeGroup{}
			if tc.size != "" {
				lvs[0].LVSize = resource.MustParse(tc.size)
				pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = thinpool.MaxMetadata, thinpool.MaxMetadata
			}
			if tc.chunk != "" {
				lvs[0].ChunkSize = resource.MustParse(tc.chunk)
			}
			if tc.writable != "" {
				lvs[3].LVSize = resource.MustParse(tc.writable)
			}
			if tc.limit != "" {
				group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: tc.size, AllocationLimit: tc.limit}}
			}
			p.Pools[key] = pool
			status := poolStatus(t, lvs, vg, p, nil, group)[0]
			if status.MetadataVerdict != "Normal" || !strings.Contains(status.Message, "Metadata deficit: current ") || !strings.Contains(status.Message, "required ") || !strings.Contains(status.Message, tc.want) || strings.Contains(status.Message, tc.not) || strings.Contains(status.Message, "larger chunk") {
				t.Fatalf("deficit %s: %+v", tc.name, status)
			}
			for _, remedy := range tc.remedies {
				if !strings.Contains(status.Message, remedy) {
					t.Fatalf("deficit %s: no %q in %q", tc.name, remedy, status.Message)
				}
			}
			if tc.empty && (status.AllocatedSize.Sign() != 0 || status.AllocationLimit != "100%") {
				t.Fatalf("deficit %s: not an empty pool at 100%%: allocated %s, limit %s", tc.name, status.AllocatedSize.String(), status.AllocationLimit)
			}
		}
	})
	t.Run("verdict occupancy and room conjunction", func(t *testing.T) {
		for _, tc := range []struct {
			used, free uint64
			want       string
		}{{799, 0, "Normal"}, {800, 0, "CriticalNotExtendable"}, {800, 1 << 40, "Normal"}} {
			lvs, vg, p := publicationFixture(t)
			pool := p.Pools[key]
			pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 1000, 1000
			pool.Status.MetadataUsedBytes = tc.used
			p.Pools[key] = pool
			vg.VGFree = *byteQuantity(tc.free)
			if status := poolStatus(t, lvs, vg, p, nil, v1alpha1.LVMVolumeGroup{})[0]; status.MetadataVerdict != tc.want {
				t.Fatalf("occupancy %d room %d: %s", tc.used, tc.free, status.MetadataVerdict)
			}
		}
	})
	t.Log("checked measured/unmeasured allocation branches, unknown fallback, actual chunks in status and each deficit remedy")
}

type countingClient struct {
	failVolumes     bool
	conflictVolumes bool
	client.Client
	writes, reads  int
	fail           error
	conflict       bool
	beforeConflict func()
}

func (c *countingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.reads++
	return c.Client.Get(ctx, key, obj, opts...)
}
func (c *countingClient) Status() client.SubResourceWriter {
	return &countingStatus{SubResourceWriter: c.Client.Status(), owner: c}
}

type countingStatus struct {
	client.SubResourceWriter
	owner *countingClient
}

func (w *countingStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	c := w.owner
	c.writes++
	_, isVolume := obj.(*v1alpha1.LVMLogicalVolume)
	if c.fail != nil && (!c.failVolumes || isVolume) {
		return c.fail
	}
	if c.conflict && (!c.conflictVolumes || isVolume) {
		c.conflict = false
		if c.beforeConflict != nil {
			c.beforeConflict()
		}
		return apierrors.NewConflict(schema.GroupResource{Resource: "status"}, obj.GetName(), errors.New("changed"))
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}
func newPublication(t *testing.T) (*FiguresPublisher, *countingClient, thinpoolusage.Pass, []internal.LVData) {
	t.Helper()
	return newPublicationOn(t, test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{}))
}

// newPublicationOn is newPublication over the given client.
func newPublicationOn(t *testing.T, backend client.Client) (*FiguresPublisher, *countingClient, thinpoolusage.Pass, []internal.LVData) {
	t.Helper()
	lvs, vg, pass := publicationFixture(t)
	cl := &countingClient{Client: backend}
	c := cache.New()
	c.StoreLVs(lvs, bytes.Buffer{})
	c.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	source := NewPoolStatusSource(c, &thinpoolusage.Store{})
	g := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"}}, Status: v1alpha1.LVMVolumeGroupStatus{VGUuid: "1", VGSize: resource.MustParse("9Ti"), VGFree: resource.MustParse("8Ti"), Conditions: []metav1.Condition{{Type: "AgentReady", Status: metav1.ConditionTrue, Reason: "Kept", Message: "unchanged"}}}}
	for _, obj := range []client.Object{g, &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "snapshot"}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "group", ActualLVNameOnTheNode: "snapshot", Type: "Thin"}, Status: &v1alpha1.LVMLogicalVolumeStatus{Phase: "Created", UsedSize: resource.NewQuantity(3, resource.BinarySI)}}} {
		if err := cl.Create(context.Background(), obj); err != nil {
			t.Fatal(err)
		}
	}
	return &FiguresPublisher{Client: cl, Source: source, Node: "node", Log: logger.NewNop()}, cl, pass, lvs
}

// publishAll publishes a pass as the agent does, with both publishers of the
// node's objects: the pool figures, then the occupied sizes of the volumes,
// written at once rather than by VolumeUsageWriter.Start.
func publishAll(ctx context.Context, p *FiguresPublisher, pass thinpoolusage.Pass) error {
	w := NewVolumeUsageWriter(p.Client, p.Source.Cache, p.Node, p.Log)
	err := p.Publish(ctx, pass)
	if wErr := w.Publish(ctx, pass); wErr != nil {
		return errors.Join(err, wErr)
	}
	return errors.Join(err, w.writePending(ctx))
}
func TestFiguresPublisherWritesAndIsolation(t *testing.T) {
	p, cl, pass, lvs := newPublication(t)
	ctx := context.Background()
	foreign := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "foreign"}, Spec: v1alpha1.LVMVolumeGroupSpec{Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "other"}}}
	foreignVolume := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "foreign-volume"}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "foreign", Type: "Thin"}, Status: &v1alpha1.LVMLogicalVolumeStatus{UsedSize: resource.NewQuantity(99, resource.BinarySI)}}
	for _, obj := range []client.Object{foreign, foreignVolume} {
		if err := cl.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	if err := publishAll(ctx, p, pass); err != nil {
		t.Fatal(err)
	}
	if cl.writes != 2 {
		t.Fatalf("first writes %d want 2", cl.writes)
	}
	if err := publishAll(ctx, p, pass); err != nil {
		t.Fatal(err)
	}
	if cl.writes != 2 {
		t.Fatalf("unchanged pass writes %d", cl.writes)
	}
	g := &v1alpha1.LVMVolumeGroup{}
	_ = cl.Get(ctx, client.ObjectKey{Name: "group"}, g)
	if g.Status.VGSize.Value() != 9*(1<<40) || g.Status.VGFree.Value() != 8*(1<<40) || len(g.Status.Conditions) != 1 || g.Status.Conditions[0].Reason != "Kept" {
		t.Fatalf("unrelated group fields changed: %+v", g.Status)
	}
	v := &v1alpha1.LVMLogicalVolume{}
	_ = cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, v)
	if v.Status.UsedSize.Value() != 128<<20 || v.Status.Phase != "Created" {
		t.Fatalf("volume status %+v", v.Status)
	}
	_ = cl.Get(ctx, client.ObjectKey{Name: "foreign-volume"}, v)
	if v.Status.UsedSize.Value() != 99 {
		t.Fatal("foreign volume changed")
	}
	// Reordering two pools must not produce a write.
	second := lvs[0]
	second.LVName = "aaa"
	second.MetadataLv = ""
	lvs = append(lvs, second)
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	if err := publishAll(ctx, p, pass); err != nil {
		t.Fatal(err)
	}
	before := cl.writes
	for i, j := 0, len(lvs)-1; i < j; i, j = i+1, j-1 {
		lvs[i], lvs[j] = lvs[j], lvs[i]
	}
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	if err := publishAll(ctx, p, pass); err != nil {
		t.Fatal(err)
	}
	if cl.writes != before {
		t.Fatalf("reordering wrote %d times", cl.writes-before)
	}
	// One cell more of the metadata: a change within the cell writes
	// nothing (TestPoolOccupancyIsPublishedInCells).
	pool := pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}]
	pool.Status.MetadataUsedBytes += metadataCell
	pass.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}] = pool
	if err := publishAll(ctx, p, pass); err != nil {
		t.Fatal(err)
	}
	if cl.writes != before+1 {
		t.Fatalf("metadata change writes %d want 1", cl.writes-before)
	}
	t.Logf("first pass 2 writes, unchanged 0, reordering 0, metadata-only change 1; fresh reads %d", cl.reads)
}
func TestFiguresPublisherVolumeBranches(t *testing.T) {
	for _, branch := range []string{"zero", "round-up", "cap", "past-end", "past-end-large-chunk", "inactive", "pool-inactive", "unreadable", "unmeasured", "thick", "missing", "recreated", "missing UUID"} {
		t.Run(branch, func(t *testing.T) {
			p, cl, pass, lvs := newPublication(t)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			pool := pass.Pools[key]
			volume := pool.Volumes["snapshot"]
			var want *resource.Quantity
			switch branch {
			case "zero":
				zero := uint64(0)
				volume.UsedBytes = &zero
				want = byteQuantity(0)
			case "round-up":
				want = byteQuantity(128 << 20)
			case "cap":
				lvs[2].LVSize = resource.MustParse("100Mi")
				used := uint64(100 << 20)
				volume.UsedBytes = &used
				want = byteQuantity(100 << 20)
			case "past-end":
				// 4 MiB and 4 KiB is not a multiple of the 512 KiB chunk of
				// the pool: written in full, the volume has 9 chunks
				// mapped, 4.5 MiB, the last one partly past its end. It
				// occupies its size.
				lvs[2].LVSize = resource.MustParse("4198400")
				used := uint64(9 * 512 << 10)
				// Below the size the cell would round it up to the size
				// as well, and the branch would go unchecked.
				if size := uint64(lvs[2].LVSize.Value()); used <= size {
					t.Fatalf("the fixture must map the volume past its end: %d mapped of %d", used, size)
				}
				volume.UsedBytes = &used
				want = byteQuantity(4198400)
			case "past-end-large-chunk":
				// The cell of 64 MiB rounds the 4 MiB left after dropping
				// the last chunk up to the size above as well, so that
				// case cannot tell the cap from dropping the chunk that
				// lies past the end. With 8 MiB chunks a volume of 260 MiB
				// written in full has 33 chunks mapped, 264 MiB; less its
				// last chunk it is 256 MiB, a whole number of cells below
				// the size, which must not be what is published. The check
				// takes the chunk from the LVM fixture, as a drop of the
				// last chunk would.
				lvs[0].ChunkSize = resource.MustParse("8Mi")
				chunk := uint64(lvs[0].ChunkSize.Value())
				pool.LV = lvs[0]
				pool.Status.DataBlockBytes = chunk
				lvs[2].LVSize = resource.MustParse("260Mi")
				used := 33 * chunk
				size := uint64(lvs[2].LVSize.Value())
				if used <= size || used-chunk >= size || (used-chunk)%thinpool.MinCell != 0 || size/1000 >= thinpool.MinCell {
					t.Fatalf("the fixture must map the volume past its end and leave a whole number of cells below its size without the last chunk: %d mapped of %d", used, size)
				}
				volume.UsedBytes = &used
				want = byteQuantity(260 << 20)
			case "inactive":
				lvs[2].LVAttr = "Vri---tz--"
			case "pool-inactive":
				pool.Active = false
			case "unreadable":
				pool.Error = "timeout"
			case "unmeasured":
				volume.UsedBytes = nil
			case "thick":
				v := &v1alpha1.LVMLogicalVolume{}
				_ = cl.Get(context.Background(), client.ObjectKey{Name: "snapshot"}, v)
				v.Spec.Type = "Thick"
				if err := cl.Update(context.Background(), v); err != nil {
					t.Fatal(err)
				}
			case "missing":
				lvs = lvs[:2]
			case "recreated":
				lvs[2].LVUuid = "replacement"
			case "missing UUID":
				volume.LV.LVUuid = ""
			}
			pool.Volumes["snapshot"] = volume
			pass.Pools[key] = pool
			p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
			if err := publishAll(context.Background(), p, pass); err != nil {
				t.Fatal(err)
			}
			got := &v1alpha1.LVMLogicalVolume{}
			_ = cl.Get(context.Background(), client.ObjectKey{Name: "snapshot"}, got)
			if !equalQuantity(got.Status.UsedSize, want) {
				t.Fatalf("usedSize %v want %v", got.Status.UsedSize, want)
			}
		})
	}
}

func TestQueuedVolumeUsageRejectsRecreatedLV(t *testing.T) {
	p, cl, pass, lvs := newPublication(t)
	w := NewVolumeUsageWriter(cl, p.Source.Cache, p.Node, p.Log)
	require.NoError(t, w.Publish(t.Context(), pass))

	lvs[2].LVUuid = "replacement"
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	require.NoError(t, w.writePending(t.Context()))
	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, cl.Get(t.Context(), client.ObjectKey{Name: "snapshot"}, got))
	require.Nil(t, got.Status.UsedSize)
}

func TestGrowthMetadataChargeRequiresLVIdentity(t *testing.T) {
	lvs, _, pass := publicationFixture(t)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	limit := big.NewRat(1, 1)
	const target, chunk = 8 << 30, 128 << 10
	lvs[2].LVSize = resource.MustParse("8Gi")
	lvs[3].LVSize = resource.MustParse("8Gi")
	full := thinpool.ClampMetadata(thinpool.RequiredMetadata(target, chunk, big.NewRat(2, 1)))
	for _, measuredUUID := range []string{"snap-uuid", "replaced", ""} {
		t.Run("measured UUID="+measuredUUID, func(t *testing.T) {
			volume := pass.Pools[key].Volumes["snapshot"]
			volume.LV.LVUuid = measuredUUID
			pass.Pools[key].Volumes["snapshot"] = volume
			got, err := growthMetadataRequired(key.VG, key.Pool, target, chunk, limit, lvs, pass)
			require.NoError(t, err)
			if measuredUUID == lvs[2].LVUuid {
				require.Less(t, got, full)
			} else {
				require.Equal(t, full, got)
			}
		})
	}
}

func TestFiguresPublisherRetriesAndNotFound(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	cl.conflict = true
	cl.beforeConflict = func() {
		fresh := &v1alpha1.LVMVolumeGroup{}
		_ = cl.Client.Get(context.Background(), client.ObjectKey{Name: "group"}, fresh)
		fresh.Status.VGSize = resource.MustParse("7Ti")
		if err := cl.Client.Status().Update(context.Background(), fresh); err != nil {
			t.Fatal(err)
		}
	}
	if err := publishAll(context.Background(), p, pass); err != nil {
		t.Fatal(err)
	}
	g := &v1alpha1.LVMVolumeGroup{}
	_ = cl.Get(context.Background(), client.ObjectKey{Name: "group"}, g)
	if cl.writes != 3 || g.Status.VGSize.Value() != 7*(1<<40) {
		t.Fatalf("retry writes %d / unrelated state %+v", cl.writes, g.Status)
	}
	for _, failure := range []error{apierrors.NewNotFound(schema.GroupResource{Resource: "objects"}, "gone"), errors.New("write failed")} {
		p, cl, pass, _ = newPublication(t)
		cl.fail = failure
		err := publishAll(context.Background(), p, pass)
		if apierrors.IsNotFound(failure) {
			if err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(err, failure) {
			t.Fatalf("lost write error %v", err)
		}
	}
}

// A failed write of pool figures keeps the pass from completing; a failed
// write of the occupied sizes of volumes does not, since VolumeUsageWriter only
// takes the pass and writes outside it.
func TestFiguresPublisherErrorPreventsPassCompletion(t *testing.T) {
	p, cl, _, _ := newPublication(t)
	store := &thinpoolusage.Store{}
	w := NewVolumeUsageWriter(p.Client, p.Source.Cache, p.Node, p.Log)
	sampler := &thinpoolusage.Sampler{Provider: test_utils.InactivePools(p.Source.Cache.ExistingLVs), Store: store, Clock: clock.RealClock{}, Publishers: []thinpoolusage.Publisher{p, w}}
	cl.fail = errors.New("cannot write status")
	if err := sampler.Measure(context.Background()); err == nil || store.Completed().ID != 0 || store.Latest().ID != 1 {
		t.Fatalf("failed pool publication completed pass: %v / %+v", err, store.Completed())
	}
	cl.failVolumes = true
	if err := sampler.Measure(context.Background()); err != nil || store.Completed().ID != 2 {
		t.Fatalf("failed volume writes held the pass: %v / %+v", err, store.Completed())
	}
	if err := w.writePending(context.Background()); !errors.Is(err, cl.fail) {
		t.Fatalf("volume write error lost: %v", err)
	}
	cl.fail = nil
	if err := sampler.Measure(context.Background()); err != nil || store.Completed().ID != 3 {
		t.Fatalf("successful publisher failed completion: %v", err)
	}
}
func TestDiscoveryPoolPublicationRetries(t *testing.T) {
	d := setupDiscoverer(nil)
	cl := &countingClient{Client: d.cl, conflict: true}
	setDiscovererClient(d, cl)
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "discovery"}, Status: v1alpha1.LVMVolumeGroupStatus{Conditions: []metav1.Condition{{Type: "AgentReady", Status: metav1.ConditionTrue, Reason: "Preserved"}}}}
	group.Spec.Local.NodeName = d.cfg.NodeName
	if err := cl.Create(context.Background(), group); err != nil {
		t.Fatal(err)
	}
	candidate := internal.LVMVolumeGroupCandidate{VGSize: resource.MustParse("1Ti")}
	if err := d.UpdateLVMVolumeGroupByCandidate(context.Background(), group, candidate); err != nil {
		t.Fatalf("discovery must retry status conflicts: %v", err)
	}
	latest := &v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(context.Background(), client.ObjectKey{Name: group.Name}, latest); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, c := range latest.Status.Conditions {
		if c.Type == "AgentReady" && c.Reason == "Preserved" {
			found = true
		}
	}
	if !found {
		t.Fatal("AgentReady was overwritten")
	}
}

func TestPoolStatusOrderingAndNewFieldDiff(t *testing.T) {
	inputs := []internal.ThinPoolInput{{LV: internal.LVData{LVName: "z"}}, {LV: internal.LVData{LVName: "a"}}}
	got, err := thinPoolStatuses(v1alpha1.LVMVolumeGroup{}, inputs)
	if err != nil || len(got) != 2 || got[0].Name != "a" || got[1].Name != "z" {
		t.Fatalf("unstable order: %+v %v", got, err)
	}
	base := v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "pool"}
	changes := []func(*v1alpha1.LVMVolumeGroupThinPoolStatus){
		func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.MetadataSize = byteQuantity(0) },
		func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.MetadataUsedSize = byteQuantity(0) },
		func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.ChunkSize = byteQuantity(128 << 10) },
		func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.MaxAddressableSize = byteQuantity(1 << 40) },
		func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.MetadataVerdict = "Unknown" },
		func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.AllocationLimit = "200%" },
	}
	for i, change := range changes {
		other := base
		change(&other)
		if !hasStatusPoolDiff([]v1alpha1.LVMVolumeGroupThinPoolStatus{base}, []v1alpha1.LVMVolumeGroupThinPoolStatus{other}) {
			t.Errorf("field change %d was ignored", i)
		}
	}
	if hasStatusPoolDiff([]v1alpha1.LVMVolumeGroupThinPoolStatus{base}, []v1alpha1.LVMVolumeGroupThinPoolStatus{base}) {
		t.Fatal("identical fields differ")
	}
	t.Logf("checked stable order and %d new-field differences including absent versus measured zero", len(changes))
}

// An unreadable pass leaves no measurement of a volume, and the verdict of the
// pool Unknown; the pool keeps the metadata occupancy published before.
func TestUnreadablePublicationClearsMeasurements(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	ctx := context.Background()
	if err := publishAll(ctx, p, pass); err != nil {
		t.Fatal(err)
	}
	measured := &v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: "group"}, measured); err != nil {
		t.Fatal(err)
	}
	occupancy := measured.Status.ThinPools[0].MetadataUsedSize
	if occupancy == nil {
		t.Fatal("the measured pass must publish the occupancy for the test to tell anything")
	}
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Error = "unreadable"
	pass.Pools[key] = pool
	if err := publishAll(ctx, p, pass); err != nil {
		t.Fatal(err)
	}
	group := &v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: "group"}, group); err != nil {
		t.Fatal(err)
	}
	status := group.Status.ThinPools[0]
	if status.Ready || status.MetadataVerdict != "Unknown" || status.MetadataUsedSize == nil || status.MetadataUsedSize.Value() != occupancy.Value() || status.MetadataSize == nil || status.MetadataSize.Value() != 128<<20 || group.Status.Conditions[0].Type != "AgentReady" || group.Status.Conditions[0].Reason != "Kept" {
		t.Fatalf("unreadable group %+v", group.Status)
	}
	volume := &v1alpha1.LVMLogicalVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, volume); err != nil {
		t.Fatal(err)
	}
	if volume.Status.UsedSize != nil {
		t.Fatal("unreadable volume retained a measurement")
	}
}

// A pool the kernel has failed is published as not ready and says it needs a
// repair; it has no current figures and no verdict.
func TestFailedPoolPublication(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	ctx := context.Background()
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Status = thinpoolusage.PoolStatus{Mode: thinpoolusage.ModeFail}
	for name, v := range pool.Volumes {
		v.UsedBytes = nil
		pool.Volumes[name] = v
	}
	pass.Pools[key] = pool
	if err := p.Publish(ctx, pass); err != nil {
		t.Fatal(err)
	}
	group := &v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: "group"}, group); err != nil {
		t.Fatal(err)
	}
	status := group.Status.ThinPools[0]
	require.Contains(t, status.Message, "the device being one-pool-tpool, or one-pool when none")
	require.Contains(t, status.Message, "/var/lib/deckhouse/sds/bin/thin_repair")
	require.NotContains(t, status.Message, "from thin-provisioning-tools on the node")
	if status.Ready || status.MetadataVerdict != "Unknown" || status.MetadataUsedSize != nil || !strings.Contains(status.Message, "lvconvert --repair") {
		t.Fatalf("failed pool published as %+v", status)
	}
}

// The name device-mapper gives a logical volume doubles every hyphen of its
// Volume Group and of its own name, which a hyphen joins: dmsetup splitname
// reads node--vg-slow--pool-tpool as node-vg, slow-pool and tpool.
func TestDeviceMapperName(t *testing.T) {
	require.Equal(t, "node--vg-slow--pool", dmName("node-vg", "slow-pool"))
	require.Equal(t, "one-pool", dmName("one", "pool"))
}

func TestMissingMeasurements(t *testing.T) {
	lvs, vg, _ := publicationFixture(t)
	status := poolStatus(t, lvs, vg, thinpoolusage.Pass{}, nil, v1alpha1.LVMVolumeGroup{})[0]
	if status.MetadataVerdict != "Unknown" || status.MetadataUsedSize != nil || status.MetadataSize.Value() != 128<<20 || status.UsedSize.Value() != 0 || status.AllocatedSize.Value() != 2*(1<<30) {
		t.Fatalf("unmeasured topology without a published usedSize %+v", status)
	}
}
func TestFiguresPublisherVolumeConflictPreservesStatus(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	cl.conflict = true
	cl.conflictVolumes = true
	cl.beforeConflict = func() {
		v := &v1alpha1.LVMLogicalVolume{}
		if err := cl.Client.Get(context.Background(), client.ObjectKey{Name: "snapshot"}, v); err != nil {
			t.Fatal(err)
		}
		v.Status.Phase = "Resizing"
		if err := cl.Client.Status().Update(context.Background(), v); err != nil {
			t.Fatal(err)
		}
	}
	if err := publishAll(context.Background(), p, pass); err != nil {
		t.Fatal(err)
	}
	got := &v1alpha1.LVMLogicalVolume{}
	if err := cl.Get(context.Background(), client.ObjectKey{Name: "snapshot"}, got); err != nil {
		t.Fatal(err)
	}
	if cl.writes != 3 || got.Status.Phase != "Resizing" || got.Status.UsedSize.Value() != 128<<20 {
		t.Fatalf("volume conflict lost status: writes=%d %+v", cl.writes, got.Status)
	}
}
func TestDataShortageMessageSource(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	groupRequest := dataShortageFixture(t, cl)
	setCachedDataShortage(p.Source, groupRequest, groupRequest.Spec.ThinPools[0], "data extension lacks free extents")
	if err := p.Publish(context.Background(), pass); err != nil {
		t.Fatal(err)
	}
	group := &v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(context.Background(), client.ObjectKey{Name: "group"}, group); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(group.Status.ThinPools[0].Message, "data extension lacks free extents") {
		t.Fatal("data shortage was not published")
	}
	setCachedDataShortage(p.Source, groupRequest, groupRequest.Spec.ThinPools[0], "")
	if err := p.Publish(context.Background(), pass); err != nil {
		t.Fatal(err)
	}
	if err := cl.Get(context.Background(), client.ObjectKey{Name: "group"}, group); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(group.Status.ThinPools[0].Message, "data extension") {
		t.Fatal("cleared shortage retained")
	}
}

func TestPoolBudgetPreservesLargeAllocation(t *testing.T) {
	lvs, vg, pass := publicationFixture(t)
	declared := resource.MustParse("18446744073709551615")
	lvs[2].LVAttr = "Vwi-a-tz--"
	lvs[3].LVAttr = "Vwi-a-tz--"
	lvs[2].LVSize = declared
	lvs[3].LVSize = declared
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = thinpool.MaxMetadata, thinpool.MaxMetadata
	pool.Status.MetadataUsedBytes = 1
	pass.Pools[key] = pool
	got := poolStatus(t, lvs, vg, pass, nil, v1alpha1.LVMVolumeGroup{})[0]
	total, _ := new(big.Int).SetString("36893488147419103230", 10)
	numerator := new(big.Int).Add(new(big.Int).Mul(total, big.NewInt(64)), new(big.Int).Mul(big.NewInt(1<<40), big.NewInt(32)))
	required, rem := new(big.Int), new(big.Int)
	required.QuoRem(numerator, big.NewInt(512<<10), rem)
	if rem.Sign() > 0 {
		required.Add(required, big.NewInt(1))
	}
	if got.AllocatedSize.Cmp(*bigQuantity(total)) != 0 || !strings.Contains(got.Message, "required "+required.String()+" bytes") {
		t.Fatalf("large allocation was narrowed: allocated=%s required=%s message=%s", got.AllocatedSize.AsDec(), required, got.Message)
	}
}

func TestPublicationByteConversion(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  uint64
		bad   bool
	}{{"0", 0, false}, {"0.1", 1, false}, {"18446744073709551615", ^uint64(0), false}, {"18446744073709551616", 0, true}, {"-1", 0, true}} {
		got, err := quantityBytes(resource.MustParse(tc.input))
		if (err != nil) != tc.bad || !tc.bad && got != tc.want {
			t.Errorf("bytes %s: %d %v", tc.input, got, err)
		}
	}
}

func TestLVSActualChunkFixtures(t *testing.T) {
	var report internal.LVReport
	fixture := `{"report":[{"lv":[{"vg_name":"one","vg_uuid":"1","lv_name":"early","lv_attr":"twi---tz--","lv_size":"1099511627776","chunk_size":"524288"},{"vg_name":"one","vg_uuid":"1","lv_name":"late","lv_attr":"twi---tz--","lv_size":"1099511627776","chunk_size":"1048576"}]}]}`
	if err := json.Unmarshal([]byte(fixture), &report); err != nil {
		t.Fatal(err)
	}
	lvs := report.Report[0].LV
	vg := internal.VGData{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("1Ti")}
	group := v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "early"}, {Name: "late"}}}}
	status := poolStatus(t, lvs, vg, thinpoolusage.Pass{}, nil, group)
	for i, expected := range []int64{512 << 10, 1 << 20} {
		if status[i].ChunkSize.Value() != expected || status[i].MaxAddressableSize.Cmp(*bigQuantity(thinpool.AddressableSize(uint64(expected)))) != 0 || status[i].MetadataVerdict != "Unknown" {
			t.Fatalf("inactive pool fixture %+v", status[i])
		}
	}
}

type staleGroupListClient struct {
	client.Client
	old v1alpha1.LVMVolumeGroup
}

func (c *staleGroupListClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if groups, ok := list.(*v1alpha1.LVMVolumeGroupList); ok {
		groups.Items = []v1alpha1.LVMVolumeGroup{c.old}
		return nil
	}
	return c.Client.List(ctx, list, options...)
}

// The FiguresPublisher writes the status of a group it reads again in the
// update, and leaves it alone when that read names another node. The
// VolumeUsageWriter is not held to this: it reads through the same informer
// cache as the list, so a second read would not see further, and the lag it
// leaves is accepted (see VolumeUsageWriter.ownGroups).
func TestFiguresPublisherRechecksGroupOwnership(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	ctx := context.Background()
	old := v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: "group"}, &old); err != nil {
		t.Fatal(err)
	}
	if err := cl.Delete(ctx, &old); err != nil {
		t.Fatal(err)
	}
	replacement := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "other"}}}
	if err := cl.Create(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	p.Client = &staleGroupListClient{Client: cl, old: old}
	if err := p.Publish(ctx, pass); err != nil {
		t.Fatal(err)
	}
	if cl.writes != 0 {
		t.Fatalf("stale group list authorized a foreign-node status write: writes=%d", cl.writes)
	}
}

func TestUnmeasuredMetadataDeficitKeepsAllCauses(t *testing.T) {
	p, cl, pass, lvs := newPublication(t)
	_, vg, _ := publicationFixture(t)
	vg.VGFree = resource.MustParse("0")
	lvs[1].LVSize = resource.MustParse("128Mi")
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	p.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	p.Source.setIssues(map[string]map[string]string{"one1": {"pool": "lvs diagnostic"}}, []internal.VGData{vg})
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	groupRequest := dataShortageFixture(t, cl)
	setCachedDataShortage(p.Source, groupRequest, groupRequest.Spec.ThinPools[0], "data growth postponed")
	pool := pass.Pools[key]
	pool.Error = "device unreadable"
	pass.Pools[key] = pool
	if err := p.Publish(context.Background(), pass); err != nil {
		t.Fatal(err)
	}
	group := &v1alpha1.LVMVolumeGroup{}
	if err := cl.Get(context.Background(), client.ObjectKey{Name: "group"}, group); err != nil {
		t.Fatal(err)
	}
	status := group.Status.ThinPools[0]
	if status.Ready || status.MetadataVerdict != "Unknown" || status.MetadataUsedSize != nil || status.MetadataSize == nil || status.MetadataSize.Value() != 128<<20 {
		t.Fatalf("unmeasured status %+v", status)
	}
	for _, cause := range []string{"lvs diagnostic", "device unreadable", "Metadata deficit: current 134217728 bytes", "required 268435456 bytes", "add a device", "data growth postponed"} {
		if !strings.Contains(status.Message, cause) {
			t.Errorf("missing %q in %q", cause, status.Message)
		}
	}
}

func dataShortageFixture(t *testing.T, cl client.Client) *v1alpha1.LVMVolumeGroup {
	t.Helper()
	group := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(context.Background(), client.ObjectKey{Name: "group"}, group))
	group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "2Ti", AllocationLimit: "150%"}}
	require.NoError(t, cl.Update(context.Background(), group))
	return group
}

// PoolStatus is the shared read of admission, the metadata extension handler
// and the metadata step of pool growth, and each of them may hold a copy of the
// LVMVolumeGroup older than the one the reconciler acted on. Reading must not
// retire the data-shortage record the reconciler wrote for the newer
// generation: without it, the status of the pool loses the shortfall the
// reconciler reported until a later growth step records it again.
func TestPoolStatusReadersKeepDataShortagesOfANewerGeneration(t *testing.T) {
	for _, reader := range []string{"admission", "metadata_extension_handler", "metadata_growth_step"} {
		t.Run(reader, func(t *testing.T) {
			publisher, cl, pass, _ := newPublication(t)
			stale := dataShortageFixture(t, cl)
			newer := stale.DeepCopy()
			newer.Generation++
			source := publisher.Source
			setCachedDataShortage(source, newer, newer.Spec.ThinPools[0], "data growth below requested size")
			key := thinpoolusage.PoolKey{VG: newer.Spec.ActualVGNameOnTheNode, Pool: "pool"}
			recorded := func() int {
				source.mu.RLock()
				defer source.mu.RUnlock()
				return len(source.shortages[key])
			}
			require.Equal(t, 1, recorded(), "the fixture records a shortage for the newer generation")
			switch reader {
			case "admission":
				_, err := source.PoolStatus(*stale, pass, "pool", logger.NewNop())
				require.NoError(t, err)
			case "metadata_extension_handler":
				e := NewMetadataExtender(cl, source, nil, "node", logger.NewNop(), nil, noMeasurement, time.Minute)
				require.NoError(t, e.Publish(context.Background(), pass))
			case "metadata_growth_step":
				_, _ = source.metadataMutationStatus(*stale, pass, key, logger.NewNop())
			}
			require.Equal(t, 1, recorded(), "a reader holding an older copy must not retire the record")
		})
	}
}

// failingGroupStatus fails every status write of the LVMVolumeGroup named
// group and of the LVMLogicalVolume named volume.
type failingGroupStatus struct {
	client.Client
	group, volume string
	err           error
}

func (c *failingGroupStatus) Status() client.SubResourceWriter {
	return &failingGroupWriter{SubResourceWriter: c.Client.Status(), owner: c}
}

type failingGroupWriter struct {
	client.SubResourceWriter
	owner *failingGroupStatus
}

func (w *failingGroupWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	switch obj.(type) {
	case *v1alpha1.LVMVolumeGroup:
		if obj.GetName() == w.owner.group {
			return w.owner.err
		}
	case *v1alpha1.LVMLogicalVolume:
		if obj.GetName() == w.owner.volume {
			return w.owner.err
		}
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

// fixedPass hands its publisher the fixture pass instead of the one sampled,
// so the sampler's own ordering of publishers is what the test observes.
type fixedPass struct {
	thinpoolusage.Publisher
	pass thinpoolusage.Pass
}

func (f fixedPass) Publish(ctx context.Context, _ thinpoolusage.Pass) error {
	return f.Publisher.Publish(ctx, f.pass)
}

// A group whose status cannot be written fails the pass, but neither the other
// groups of the node, nor the publishers after it — metrics, metadata growth,
// the occupied sizes of volumes — lose their part of it.
func TestFailedGroupDoesNotStopOtherPublications(t *testing.T) {
	p, cl, pass, lvs := newPublication(t)
	vg := *p.Source.Cache.FindVG("one")
	vg.VGTags = internal.LVMTags[0]
	p.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	ctx := context.Background()
	// Listed before "group", so a publisher that stops at the first failed
	// group never reaches it.
	broken := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "broken"}, Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"}}}
	require.NoError(t, cl.Create(ctx, broken))
	var listed v1alpha1.LVMVolumeGroupList
	require.NoError(t, cl.List(ctx, &listed))
	require.Equal(t, "broken", listed.Items[0].Name, "the failing group must come first for this test to see a stop")
	writeErr := errors.New("status write refused")
	p.Client = &failingGroupStatus{Client: cl, group: "broken", err: writeErr}

	// The pool is in spec.thinPools and 75% occupied: the pass queues its
	// metadata step.
	healthy := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, healthy))
	healthy.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "1Ti", AllocationLimit: "150%"}}
	require.NoError(t, cl.Update(ctx, healthy))
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Status.MetadataTotalBytes, pool.Status.MetadataLVBytes = 128<<20, 128<<20
	pool.Status.MetadataUsedBytes = 96 << 20
	pass.Pools[key] = pool
	pass.Started = time.Now()
	extender := NewMetadataExtender(p.Client, p.Source, nil, "node", logger.NewNop(), nil, noMeasurement, time.Minute)
	volumes := NewVolumeUsageWriter(p.Client, p.Source.Cache, p.Node, logger.NewNop())
	metrics := 0
	store := &thinpoolusage.Store{}
	sampler := &thinpoolusage.Sampler{Provider: test_utils.InactivePools(p.Source.Cache.ExistingLVs), Store: store, Clock: clock.RealClock{}, Publishers: []thinpoolusage.Publisher{
		fixedPass{p, pass},
		monitoringStandIn(func() { metrics++ }),
		fixedPass{extender, pass},
		fixedPass{volumes, pass},
	}}

	err := sampler.Measure(ctx)
	require.ErrorIs(t, err, writeErr)
	require.ErrorContains(t, err, "broken")
	require.Zero(t, store.Completed().ID, "a pass with a failed group is not complete")

	group := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
	require.Len(t, group.Status.ThinPools, 1, "the healthy group lost its figures to the failed one")
	require.Equal(t, 1, metrics, "metrics lost the pass")
	extender.mu.Lock()
	queued := len(extender.queue)
	extender.mu.Unlock()
	require.Equal(t, 1, queued, "metadata growth lost the pass")
	require.NoError(t, volumes.writePending(ctx))
	volume := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, volume))
	require.Equal(t, int64(128<<20), volume.Status.UsedSize.Value(), "the volume lost its occupied size")
	require.Equal(t, foreignPoolTag+"=Capacity", lvs[0].LvTags)
}

// One volume whose status cannot be written does not keep the others of the
// node from theirs, and its error is returned.
func TestFailedVolumeDoesNotStopOtherVolumes(t *testing.T) {
	p, cl, pass, lvs := newPublication(t)
	ctx := context.Background()
	second := lvs[2]
	second.LVName = "second"
	second.LVDmPath = "/dev/mapper/one-second"
	lvs = append(lvs, second)
	p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	pool := pass.Pools[key]
	pool.Volumes["second"] = thinpoolusage.Volume{LV: second, UsedBytes: pool.Volumes["snapshot"].UsedBytes}
	pass.Pools[key] = pool
	// "a-first", the volume on "second", is listed before "snapshot" and fails.
	require.NoError(t, cl.Create(ctx, &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "a-first"}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "group", ActualLVNameOnTheNode: "second", Type: "Thin"}, Status: &v1alpha1.LVMLogicalVolumeStatus{Phase: "Created"}}))
	writeErr := errors.New("status write refused")
	w := NewVolumeUsageWriter(&failingGroupStatus{Client: cl, volume: "a-first", err: writeErr}, p.Source.Cache, p.Node, logger.NewNop())
	require.NoError(t, w.Publish(ctx, pass))
	err := w.writePending(ctx)
	require.ErrorIs(t, err, writeErr)
	require.ErrorContains(t, err, "a-first")
	got := &v1alpha1.LVMLogicalVolume{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, got))
	require.Equal(t, int64(128<<20), got.Status.UsedSize.Value(), "the volume lost its occupied size to a failed one")
}

type monitoringStandIn func()

func (f monitoringStandIn) Publish(context.Context, thinpoolusage.Pass) error { f(); return nil }

// A pool without a measurement — inactive, or one whose state could not be
// read — has an unknown metadata occupancy, not none: it keeps the
// metadataUsedSize it was last published with, as it keeps its usedSize, so
// that what was known of the occupancy is not lost while the pool cannot be
// read. The unknown shows in its metadataVerdict, which keeps a
// CriticalNotExtendable published for it and is Unknown otherwise. A pool
// with none published yet has none; a measured pool has the measured one.
func TestUnmeasuredPoolKeepsItsPublishedMetadataUsedSize(t *testing.T) {
	published := resource.MustParse("900Mi")
	previous := v1alpha1.LVMVolumeGroup{Status: v1alpha1.LVMVolumeGroupStatus{ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", MetadataUsedSize: &published}}}}
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	for _, tc := range []struct {
		name    string
		group   v1alpha1.LVMVolumeGroup
		pass    func(thinpoolusage.Pass) thinpoolusage.Pass
		want    *resource.Quantity
		verdict string
	}{
		{"unmeasured", previous, func(thinpoolusage.Pass) thinpoolusage.Pass { return thinpoolusage.Pass{} }, &published, v1alpha1.ThinPoolMetadataVerdictUnknown},
		{"unreadable", previous, func(p thinpoolusage.Pass) thinpoolusage.Pass {
			pool := p.Pools[key]
			pool.Error = "unreadable"
			p.Pools[key] = pool
			return p
		}, &published, v1alpha1.ThinPoolMetadataVerdictUnknown},
		{"inactive", previous, func(p thinpoolusage.Pass) thinpoolusage.Pass {
			pool := p.Pools[key]
			pool.Active = false
			p.Pools[key] = pool
			return p
		}, &published, v1alpha1.ThinPoolMetadataVerdictUnknown},
		{"new_pool", v1alpha1.LVMVolumeGroup{}, func(thinpoolusage.Pass) thinpoolusage.Pass { return thinpoolusage.Pass{} }, nil, v1alpha1.ThinPoolMetadataVerdictUnknown},
		{"measured", previous, func(p thinpoolusage.Pass) thinpoolusage.Pass { return p }, nil, v1alpha1.ThinPoolMetadataVerdictNormal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lvs, vg, pass := publicationFixture(t)
			measured := pass.Pools[key].Status.MetadataUsedBytes
			status := poolStatus(t, lvs, vg, tc.pass(pass), nil, tc.group)[0]
			require.Equal(t, tc.verdict, status.MetadataVerdict, "the occupancy kept is not a measurement")
			if tc.name == "measured" {
				require.NotNil(t, status.MetadataUsedSize)
				require.NotEqual(t, published.Value(), status.MetadataUsedSize.Value(), "the fixture must measure another figure for the test to tell anything")
				require.Equal(t, int64(measured), status.MetadataUsedSize.Value())
				return
			}
			if tc.want == nil {
				require.Nil(t, status.MetadataUsedSize)
				return
			}
			require.NotNil(t, status.MetadataUsedSize, "the published occupancy is kept")
			require.Equal(t, tc.want.Value(), status.MetadataUsedSize.Value())
		})
	}
}

// A pool without a measurement — an inactive one, one LVM reports suspended or
// needing a check, one whose figures cannot be read — has an unknown data
// occupancy, not an empty pool: it keeps the usedSize it was last published
// with, whatever data percentage lvs reports for it, and the unknown shows in
// its message and metadataVerdict. With a measurement the figure is the
// current one; a pool with no usedSize published yet starts at 0.
func TestUnmeasuredPoolKeepsItsPublishedUsedSize(t *testing.T) {
	previous := v1alpha1.LVMVolumeGroup{Status: v1alpha1.LVMVolumeGroupStatus{ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", UsedSize: resource.MustParse("5Gi")}}}}
	for _, tc := range []struct {
		name        string
		group       v1alpha1.LVMVolumeGroup
		dataPercent string
		pass        func(thinpoolusage.Pass) thinpoolusage.Pass
		want        resource.Quantity
	}{
		{"unmeasured_without_data_percent", previous, "", func(thinpoolusage.Pass) thinpoolusage.Pass { return thinpoolusage.Pass{} }, resource.MustParse("5Gi")},
		{"unreadable_without_data_percent", previous, "", func(p thinpoolusage.Pass) thinpoolusage.Pass {
			pool := p.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}]
			pool.Error = "unreadable"
			p.Pools[thinpoolusage.PoolKey{VG: "one", Pool: "pool"}] = pool
			return p
		}, resource.MustParse("5Gi")},
		{"new_pool_without_data_percent", v1alpha1.LVMVolumeGroup{}, "", func(thinpoolusage.Pass) thinpoolusage.Pass { return thinpoolusage.Pass{} }, resource.MustParse("0")},
		{"unmeasured_with_an_unreadable_data_percent", previous, "12,5", func(thinpoolusage.Pass) thinpoolusage.Pass { return thinpoolusage.Pass{} }, resource.MustParse("5Gi")},
		{"unmeasured_with_data_percent", previous, "12.5", func(thinpoolusage.Pass) thinpoolusage.Pass { return thinpoolusage.Pass{} }, resource.MustParse("5Gi")},
		{"measured", previous, "", func(p thinpoolusage.Pass) thinpoolusage.Pass { return p }, *resource.NewQuantity(17, resource.BinarySI)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lvs, vg, pass := publicationFixture(t)
			lvs[0].DataPercent = tc.dataPercent
			status := poolStatus(t, lvs, vg, tc.pass(pass), nil, tc.group)[0]
			require.Equal(t, tc.want.Value(), status.UsedSize.Value())
		})
	}
}

type failingList struct{ client.Reader }

func (failingList) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("cache is gone")
}

// The occupancy the statuses record is read for the node's own groups, for
// pools whose metadata occupancy the status keeps (a pool never measured has
// none), in bytes, keyed by the Volume Group on the node. A Volume Group name
// two groups of the node claim is left out, and a failed list returns none. A
// group of another node under the same Volume Group name, as when every node
// names its Volume Group alike, neither counts as a second claim nor brings
// its pools in.
func TestRecordedOccupancyReadsTheStatusOfTheNodeGroups(t *testing.T) {
	q := func(s string) *resource.Quantity { v := resource.MustParse(s); return &v }
	group := func(name, node, vg string, pools ...v1alpha1.LVMVolumeGroupThinPoolStatus) *v1alpha1.LVMVolumeGroup {
		g := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: name}}
		g.Spec.Local.NodeName, g.Spec.ActualVGNameOnTheNode = node, vg
		g.Status.ThinPools = pools
		return g
	}
	full := func(name string) v1alpha1.LVMVolumeGroupThinPoolStatus {
		return v1alpha1.LVMVolumeGroupThinPoolStatus{Name: name, UsedSize: *q("700Mi"), ActualSize: *q("1000Mi"),
			MetadataUsedSize: q("96Mi"), MetadataSize: q("100Mi"), MetadataVerdict: v1alpha1.ThinPoolMetadataVerdictUnknown}
	}
	neverMeasured := full("never")
	neverMeasured.MetadataUsedSize = nil
	noMetadataSize := full("no-metadata-size")
	noMetadataSize.MetadataSize = nil
	cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
	for _, g := range []*v1alpha1.LVMVolumeGroup{
		group("own", "node", "vg", full("tp"), neverMeasured, noMetadataSize),
		group("other-node", "other", "vg", full("tp-other")),
		group("dup-1", "node", "vg-dup", full("tp")),
		group("dup-2", "node", "vg-dup", full("tp2")),
	} {
		require.NoError(t, cl.Create(context.Background(), g))
	}
	got := RecordedOccupancy{Client: cl, Node: "node", Log: logger.NewNop()}.Read(context.Background())
	require.Equal(t, map[thinpoolusage.PoolKey]monitoring.PoolOccupancy{
		{VG: "vg", Pool: "tp"}: {UsedBytes: 700 << 20, SizeBytes: 1000 << 20, MetadataUsedBytes: 96 << 20, MetadataSizeBytes: 100 << 20},
	}, got)

	require.Nil(t, RecordedOccupancy{Client: failingList{cl}, Node: "node", Log: logger.NewNop()}.Read(context.Background()))
}

// cappedPoolReconciler holds one 90% pool already at the addressable maximum of
// its 128 KiB chunk, so the group is larger than the pool can ever address.
func cappedPoolReconciler(t *testing.T) (*Reconciler, *v1alpha1.LVMVolumeGroup, resource.Quantity) {
	t.Helper()
	r := setupReconciler()
	commands := commandsWithPoolTagging(t)
	r.commands = commands
	maximum := *bigQuantity(thinpool.AddressableSize(128 << 10))
	group := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "group"}, Spec: v1alpha1.LVMVolumeGroupSpec{Type: internal.Local, ActualVGNameOnTheNode: "one", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: r.cfg.NodeName}, ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "90%", AllocationLimit: "150%"}}}, Status: v1alpha1.LVMVolumeGroupStatus{VGSize: resource.MustParse("40Ti"), ExtentSize: resource.MustParse("4Mi"), ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", Ready: true}}}}
	pool := internal.LVData{VGName: "one", VGUuid: "1", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: maximum, ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"}
	meta := internal.LVData{VGName: "one", LVName: "[pool_tmeta]", LVSize: resource.MustParse("16Gi")}
	vg := internal.VGData{VGName: "one", VGUUID: "1", VGSize: group.Status.VGSize, VGFree: resource.MustParse("8Ti")}
	r.sdsCache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{vg}, "vgs", bytes.Buffer{}, nil)
	r.sdsCache.StoreLVs([]internal.LVData{pool, meta}, bytes.Buffer{})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").Return([]internal.LVData{pool, meta}, "lvs", bytes.Buffer{}, nil).AnyTimes()
	return r, group, maximum
}

// A pool at its addressable maximum waits for a human, so the reconcile backs
// off instead of polling every scan interval, and the condition it writes still
// names a file-device problem found in the same round: one reason, file devices
// first, and every part in the message.
func TestAddressLimitReportsFileDevicesAndBacksOff(t *testing.T) {
	ctx := context.Background()
	r, group, maximum := cappedPoolReconciler(t)
	group.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: r.cfg.NodeName, FileDevices: []v1alpha1.LVMVolumeGroupFileDevice{{Name: "removed-from-spec"}}}}
	require.NoError(t, r.cl.Create(ctx, group))
	var intervals []time.Duration
	for i := 0; i < 3; i++ {
		requeue, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
		require.NoError(t, err)
		intervals = append(intervals, requeue)
		require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	}
	condition := appliedCondition(t, group)
	logOnFailure(t, "intervals=%v condition=%s/%s %q", intervals, condition.Status, condition.Reason, condition.Message)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, internal.ReasonFileDeviceDrift, condition.Reason, "file devices name the reason")
	require.Contains(t, condition.Message, "removed-from-spec")
	require.Contains(t, condition.Message, capacityMessage("pool", maximum))
	base := r.requeueInterval()
	require.Equal(t, []time.Duration{base, 2 * base, 4 * base}, intervals, "a pool at its maximum retries on the no-progress schedule")
}

// The same report for an entry the node could not bring up: its reason wins,
// and both problems are in the message. The pool's own message names its limit
// too, written by the figures publisher, the one writer of the rows: the
// report leaves the row as it is.
func TestAddressLimitWithUnappliedFileDevice(t *testing.T) {
	ctx := context.Background()
	r, group, maximum := cappedPoolReconciler(t)
	require.NoError(t, r.cl.Create(ctx, group))
	unapplied := "file device data-1 could not be brought up: not enough space in /var/lib/data. "
	requeue, reported, err := r.reportUnappliedConfiguration(ctx, group, nil, unapplied, fileDeviceConditionReason("", unapplied, ""), "", true)
	require.NoError(t, err)
	require.True(t, reported)
	require.Equal(t, r.requeueInterval(), requeue)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	condition := appliedCondition(t, group)
	require.Equal(t, internal.ReasonFileDeviceNotApplied, condition.Reason)
	require.Contains(t, condition.Message, "data-1 could not be brought up")
	require.Contains(t, condition.Message, capacityMessage("pool", maximum))
	require.Empty(t, group.Status.ThinPools[0].Message, "the report wrote the row of the pool")
	publishRows(t, r)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	require.Contains(t, group.Status.ThinPools[0].Message, capacityMessage("pool", maximum))

	requeue, reported, err = r.reportUnappliedConfiguration(ctx, group, nil, "", "", "", false)
	require.NoError(t, err)
	require.True(t, reported, "the pool at its maximum is reported alone")
	require.Equal(t, 2*r.requeueInterval(), requeue)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	require.Equal(t, internal.ReasonThinPoolAddressLimit, appliedCondition(t, group).Reason)
}

// A percentage pool that grows to its addressable maximum in a pass whose
// Volume Group has grown, by pvresize or vgextend, is reported at its limit in
// the condition of that same pass. The reconcile sizes the pools by the group
// LVM reports after its commands; status.vgSize and the cache still hold the
// group from before them, by which the pool is not capped yet. The row of the
// pool is the figures publisher's: it names the limit once the scan that
// follows the commands has put the grown group into the cache.
func TestAddressLimitReportedByTheGroupThatGrewInThePass(t *testing.T) {
	ctx := context.Background()
	r, group, maximum := cappedPoolReconciler(t)
	commands := commandsWithPoolTagging(t)
	r.commands = commands
	before := internal.VGData{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("30Ti"), VGFree: resource.MustParse("3Ti")}
	after := internal.VGData{VGName: "one", VGUUID: "1", VGSize: resource.MustParse("40Ti"), VGFree: resource.MustParse("13Ti")}
	group.Status.VGSize = before.VGSize
	lvs := []internal.LVData{
		{VGName: "one", VGUuid: "1", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("27Ti"), ChunkSize: resource.MustParse("128Ki"), MetadataLv: "[pool_tmeta]"},
		{VGName: "one", LVName: "[pool_tmeta]", LVSize: resource.MustParse("16Gi")},
		{VGName: "one", LVName: "[lvol0_pmspare]", LVSize: resource.MustParse("16Gi")},
	}
	r.sdsCache.StoreVGs([]internal.VGData{before}, bytes.Buffer{})
	r.sdsCache.StoreLVs(lvs, bytes.Buffer{})
	enableReadableMetadata(t, r)
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return([]internal.VGData{after}, "vgs", bytes.Buffer{}, nil)
	commands.EXPECT().GrowThinPool(gomock.Any(), "one", "pool", gomock.Any(), false).Times(1).DoAndReturn(func(_ context.Context, _, _ string, target int64, _ bool) (string, error) {
		require.Equal(t, maximum.Value(), target, "the pool grows to its maximum, not to 90% of the group")
		lvs[0].LVSize = *resource.NewQuantity(target, resource.BinarySI)
		return "lvextend", nil
	})
	commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "one").AnyTimes().DoAndReturn(func(context.Context, string) ([]internal.LVData, string, bytes.Buffer, error) {
		return append([]internal.LVData(nil), lvs...), "lvs", bytes.Buffer{}, nil
	})
	require.NoError(t, r.cl.Create(ctx, group))
	_, err := r.reconcileLVGUpdateFunc(ctx, group, nil)
	require.NoError(t, err)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	condition := appliedCondition(t, group)
	logOnFailure(t, "condition=%s/%s %q pool message=%q", condition.Status, condition.Reason, condition.Message, group.Status.ThinPools[0].Message)
	require.Equal(t, internal.ReasonThinPoolAddressLimit, condition.Reason)
	require.Contains(t, condition.Message, capacityMessage("pool", maximum))
	require.Empty(t, group.Status.ThinPools[0].Message, "the reconcile wrote the row of the pool")

	r.sdsCache.StoreVGs([]internal.VGData{after}, bytes.Buffer{})
	r.sdsCache.StoreLVs(append([]internal.LVData(nil), lvs...), bytes.Buffer{})
	publishRows(t, r)
	require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(group), group))
	require.Contains(t, group.Status.ThinPools[0].Message, capacityMessage("pool", maximum))
}

func TestThinPoolGrowthPreservesExistingCommandTelemetry(t *testing.T) {
	for _, form := range []string{"absolute", "percentage", "full", "capped", "no_command"} {
		for _, outcome := range []string{"success", "completed_error", "unknown"} {
			t.Run(form+"/"+outcome, func(t *testing.T) {
				failed := outcome != "success"
				vgTotal := uint64(4 << 40)
				if form == "capped" {
					vgTotal = 40 << 40
				}
				r, commands, group, _, _ := creationBudgetFixture(t, vgTotal, vgTotal-(1<<40), 0)
				r.metrics = monitoring.GetMetrics(t.Name())
				size := "2Ti"
				if form == "percentage" || form == "no_command" {
					size = "50%"
				}
				if form == "full" {
					size = "100%"
				}
				if form == "capped" {
					size = "40Ti"
				}
				group.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: size, AllocationLimit: "150%"}}
				require.NoError(t, r.cl.Create(context.Background(), group))
				actual := internal.LVData{VGName: "vg", LVName: "pool", LVAttr: "twi-a-tz--", LVSize: resource.MustParse("1Ti"), ChunkSize: resource.MustParse("128Ki")}
				target := resource.MustParse("2Ti")
				if form == "full" {
					target = resource.MustParse("4Ti")
				}
				if form == "capped" {
					target = *bigQuantity(thinpool.AddressableSize(128 << 10))
				}
				actual.MetadataLv = "[pool_tmeta]"
				lvs := []internal.LVData{actual, {VGName: "vg", LVName: "[pool_tmeta]", LVSize: resource.MustParse("16Gi")}}
				r.sdsCache.StoreVGs([]internal.VGData{{VGName: "vg", VGSize: group.Status.VGSize}}, bytes.Buffer{})
				r.sdsCache.StoreVGLogicalVolumes("vg", lvs)
				// A pool grows only once it is measured readable and ready.
				enableReadableMetadata(t, r)
				var commandErr error
				if failed {
					commandErr = fmt.Errorf("completed growth failed")
					if outcome == "unknown" {
						commandErr = context.DeadlineExceeded
					}
				}
				if form == "percentage" || form == "no_command" {
					free := resource.MustParse("2Ti")
					if form == "no_command" {
						free = resource.MustParse("0")
					}
					commands.EXPECT().GetAllVGs(gomock.Any()).Return([]internal.VGData{{VGName: "vg", VGSize: resource.MustParse("4Ti"), VGFree: free}}, "vgs", bytes.Buffer{}, nil)
				}
				if form != "no_command" {
					commands.EXPECT().GrowThinPool(gomock.Any(), "vg", "pool", target.Value(), form == "full").Return("grow", commandErr)
					if outcome != "unknown" {
						commands.EXPECT().GetVGLogicalVolumes(gomock.Any(), "vg").Return(lvs, "read", bytes.Buffer{}, nil)
					}
				}
				before := testutil.ToFloat64(r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvextend"))
				errorsBefore := testutil.ToFloat64(r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvextend"))
				duration := r.metrics.UtilsCommandsDuration(ReconcilerName, "lvextend").(prometheus.Metric)
				beforeDuration := &dto.Metric{}
				require.NoError(t, duration.Write(beforeDuration))
				err := extendThinPoolFromCache(context.Background(), r, group, group.Spec.ThinPools[0], actual, target)
				if failed && form != "no_command" {
					require.ErrorIs(t, err, commandErr)
				} else {
					require.NoError(t, err)
				}
				step := float64(1)
				if form == "no_command" {
					step = 0
				}
				afterDuration := &dto.Metric{}
				require.NoError(t, duration.Write(afterDuration))
				require.Equal(t, beforeDuration.GetSummary().GetSampleCount()+uint64(step), afterDuration.GetSummary().GetSampleCount(), "the existing command duration sample must be recorded exactly once per data command")
				require.Equal(t, before+step, testutil.ToFloat64(r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvextend")), "thin pool data growth must remain present in the existing lvextend command counter")
				wantErrors := errorsBefore
				if failed && form != "no_command" {
					wantErrors++
				}
				require.Equal(t, wantErrors, testutil.ToFloat64(r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvextend")))
			})
		}
	}
}

// The creation of a group plans its thin pools by the Volume Group LVM
// created, as the update does, and not by the sum of its devices, which is
// larger by the metadata of the PVs: the one pool of the spec whose size lies
// between the two is created on the whole group, and percentages are taken of
// the group LVM reports. A pool whose data do not fit, or that LVM finds no
// room for, leaves the configuration applied and is named in the message of
// the condition, as the update names it; a pool whose data fit and whose
// metadata budget does not is created, its metadata short of the budget.
func TestNewGroupPlansPoolsByTheCreatedGroupAndNamesWhatDoesNotFit(t *testing.T) {
	const devices, group = uint64(10) << 30, uint64(10232) << 20
	for _, tc := range []struct {
		name  string
		specs []v1alpha1.LVMVolumeGroupThinPoolSpec
		// refused is the pool LVM finds no room for.
		refused string
		whole   bool
		created []string
		message string
	}{
		{name: "alone_between_group_and_devices", specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "10236Mi", AllocationLimit: "150%"}}, whole: true},
		{name: "control_alone_within_group", specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "8Gi", AllocationLimit: "150%"}}, created: []string{"big"}},
		// Below the group, so not a pool of the whole group: its data and
		// what lvcreate takes besides them fit, the metadata its allocation
		// limit requires and their spare do not. The pool is created, with
		// the metadata LVM gave it.
		{name: "alone_without_room_for_its_metadata", specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "10212Mi", AllocationLimit: "150%"}}, created: []string{"big"}},
		// Its data fit, and the metadata lvcreate gives it with their spare
		// do not: LVM refuses it, and it is named as not created.
		{name: "alone_without_room_for_the_metadata_lvcreate_gives_it", specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "big", Size: "10224Mi", AllocationLimit: "150%"}}, message: "thin pool big is not created yet: LVM found no room for it"},
		{name: "second_half_does_not_fit", specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "50%", AllocationLimit: "150%"}, {Name: "b", Size: "50%", AllocationLimit: "150%"}}, created: []string{"a"}, message: "thin pool b is not created yet: it needs "},
		{name: "refused_by_lvm", specs: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "1Gi", AllocationLimit: "150%"}, {Name: "b", Size: "1Gi", AllocationLimit: "150%"}}, refused: "b", created: []string{"a"}, message: "thin pool b is not created yet: LVM found no room for it"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, commands, lvg, vg, _ := creationBudgetFixture(t, group, group, 0)
			lvg.Spec.ThinPools = tc.specs
			blockDevices := map[string]v1alpha1.BlockDevice{"device": {Status: v1alpha1.BlockDeviceStatus{Size: *byteQuantity(devices), Path: "/dev/example", Consumable: true}}}
			ctx := context.Background()
			require.NoError(t, r.cl.Create(ctx, lvg))
			failure1773 := r.validateLVGForCreateFunc(ctx, lvg, blockDevices)
			valid, reason := failure1773.message == "", failure1773.message
			require.True(t, valid, reason)

			l := newLVMState(t, vg, group, nil)
			l.refused, l.refusal = tc.refused, fmt.Errorf("thin pool creation: %w:   Insufficient free space", utils.ErrInsufficientSpace)
			commands.EXPECT().GetAllPVs(gomock.Any()).Return([]internal.PVData{{PVName: "/dev/example"}}, "pvs", bytes.Buffer{}, nil)
			commands.EXPECT().CreateVGLocal("vg", "many", []string{"/dev/example"}).Return("vgcreate", nil)
			commands.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/example"}).Return("udev", nil)
			commands.EXPECT().GetVG("vg").Return(vg, "vgs", bytes.Buffer{}, nil)
			l.expect(commands)

			retry, err := r.reconcileLVGCreateFunc(ctx, lvg, blockDevices)
			require.NoError(t, err)
			require.Equal(t, tc.message != "", retry > 0, "unplaced pools need a timer because discovery and free-space events can be filtered")
			if tc.whole {
				require.Equal(t, []string{"create:big", "metadata:big", "data:big"}, l.ran, "the one pool of the spec takes the whole group")
				require.Zero(t, l.free)
			} else {
				require.Empty(t, l.grows, "a pool of a size of its own does not take the whole group")
				for _, name := range tc.created {
					require.True(t, l.created[name], name)
				}
				require.Len(t, l.created, len(tc.created))
			}
			require.NoError(t, r.cl.Get(ctx, client.ObjectKeyFromObject(lvg), lvg))
			condition := appliedCondition(t, lvg)
			require.Equal(t, metav1.ConditionTrue, condition.Status, condition.Message)
			require.Equal(t, internal.ReasonApplied, condition.Reason)
			if tc.message == "" {
				require.NotContains(t, condition.Message, "is not created yet")
				return
			}
			require.Contains(t, condition.Message, tc.message)
		})
	}
}

// blockedVolumeStatus holds every status write of an LVMLogicalVolume until
// release is closed: an API server too slow for the volumes of the node. It
// tells a volume by the GroupVersionKind of the object, as the client does, so
// a typed object, an unstructured one and any other object of that kind are
// held alike. It holds the writes of both ways to the status, Status() and
// SubResource("status"), by Update, Patch and Apply. The context of a write
// does not let it through, however short: a write gives up on the stalled API
// server only when the test ends and cancels the context the API server was
// built with.
type blockedVolumeStatus struct {
	client.Client
	// ended is the context of the test: the API server answers nothing until
	// release is closed or the test ends.
	ended   context.Context
	release chan struct{}
	// entered is closed when the first volume status write reaches the API
	// server.
	entered chan struct{}
	enter   sync.Once
	// written counts the volume status writes the API server accepted. It is
	// a plain field: the test reads it only after synctest.Wait, when every
	// other goroutine of the bubble is blocked.
	written int
}

func newBlockedVolumeStatus(ended context.Context, cl client.Client) *blockedVolumeStatus {
	return &blockedVolumeStatus{Client: cl, ended: ended, release: make(chan struct{}), entered: make(chan struct{})}
}

func (c *blockedVolumeStatus) Status() client.SubResourceWriter {
	return &blockedVolumeWriter{SubResourceWriter: c.Client.Status(), owner: c}
}

func (c *blockedVolumeStatus) SubResource(subResource string) client.SubResourceClient {
	inner := c.Client.SubResource(subResource)
	if subResource != "status" {
		return inner
	}
	return struct {
		client.SubResourceReader
		client.SubResourceWriter
	}{inner, &blockedVolumeWriter{SubResourceWriter: inner, owner: c}}
}

// isVolume tells whether obj is an LVMLogicalVolume by its GroupVersionKind.
func (c *blockedVolumeStatus) isVolume(obj runtime.Object) bool {
	gvk, err := c.GroupVersionKindFor(obj)
	return err == nil && gvk == v1alpha1.SchemeGroupVersion.WithKind("LVMLogicalVolume")
}

// hold makes a volume status write once release is closed, and fails it if
// the test ends first.
func (c *blockedVolumeStatus) hold(write func() error) error {
	c.enter.Do(func() { close(c.entered) })
	select {
	case <-c.release:
	case <-c.ended.Done():
		return c.ended.Err()
	}
	if err := write(); err != nil {
		return err
	}
	c.written++
	return nil
}

type blockedVolumeWriter struct {
	client.SubResourceWriter
	owner *blockedVolumeStatus
}

func (w *blockedVolumeWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	write := func() error { return w.SubResourceWriter.Update(ctx, obj, opts...) }
	if w.owner.isVolume(obj) {
		return w.owner.hold(write)
	}
	return write()
}

func (w *blockedVolumeWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	write := func() error { return w.SubResourceWriter.Patch(ctx, obj, patch, opts...) }
	if w.owner.isVolume(obj) {
		return w.owner.hold(write)
	}
	return write()
}

// Apply tells the kind of the configuration the way the fake client reads it:
// from its JSON, as an unstructured object.
func (w *blockedVolumeWriter) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	write := func() error { return w.SubResourceWriter.Apply(ctx, obj, opts...) }
	data, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{}
	if err := json.Unmarshal(data, u); err != nil {
		return err
	}
	if w.owner.isVolume(u) {
		return w.owner.hold(write)
	}
	return write()
}

// A thousand volume writes behind a stalled API server neither hold the pass
// open nor keep the agent from being ready; they are still written once the
// API server answers. The test runs in a synctest bubble and checks the order
// of events, not how fast the machine is. The end of the pass and the first
// volume write on the stalled API server are awaited by their own signals,
// not by synctest.Wait alone: Wait returns once every other goroutine of the
// bubble is durably blocked, and a goroutine waiting on a timer is, so Wait can
// return before that timer fires. The client has a scheme of its own, so the
// worker never reads the scheme other tests register types in, and every
// goroutine of the test ends before the test does, even when a check fails.
func TestVolumeUsageWritesDoNotHoldReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const volumes = 1000
		scheme := runtime.NewScheme()
		require.NoError(t, v1alpha1.AddToScheme(scheme))
		cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.LVMVolumeGroup{}, &v1alpha1.LVMLogicalVolume{}).Build()
		p, _, _, _ := newPublicationOn(t, cl)
		for i := 0; i < volumes; i++ {
			v := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("volume-%d", i)}, Spec: v1alpha1.LVMLogicalVolumeSpec{LVMVolumeGroupName: "group", ActualLVNameOnTheNode: fmt.Sprintf("volume-%d", i), Type: "Thin"}, Status: &v1alpha1.LVMLogicalVolumeStatus{Phase: "Created", UsedSize: resource.NewQuantity(3, resource.BinarySI)}}
			if err := cl.Create(t.Context(), v); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		slow := newBlockedVolumeStatus(ctx, cl)
		p.Client = slow
		w := NewVolumeUsageWriter(slow, p.Source.Cache, p.Node, logger.NewNop())
		var workers sync.WaitGroup
		// Cancelling ctx stops the worker and fails the writes still held by
		// the stalled API server, so no goroutine of the test is left waiting
		// on it.
		defer func() {
			cancel()
			workers.Wait()
		}()
		workers.Go(func() { _ = w.Start(ctx) })

		discovered := time.Now()
		store := &thinpoolusage.Store{}
		// No pool is measured, so every volume loses its occupied size: one status
		// write per volume.
		sampler := &thinpoolusage.Sampler{Provider: test_utils.InactivePools(p.Source.Cache.ExistingLVs), Store: store, Clock: clock.RealClock{}, Publishers: []thinpoolusage.Publisher{p, w}}
		measured := make(chan error, 1)
		workers.Go(func() { measured <- sampler.Measure(ctx) })
		// The bubble's clock moves only while every goroutine in it is
		// blocked, and then straight to the next timer: a timer of the pass or
		// of the worker due within this hour of virtual time fires before the
		// hour ends, and the hour ends only when nothing but the stalled API
		// server and timers further out can move the test on.
		select {
		case err := <-measured:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Hour):
			t.Fatalf("the pass waited for %d volume writes behind a stalled API server", volumes)
		}
		select {
		case <-slow.entered:
		case <-time.After(time.Hour):
			t.Fatal("no volume status write reached the stalled API server")
		}
		synctest.Wait()
		readiness := &health.Readiness{Clock: clock.RealClock{}, FirstDiscovery: func() time.Time { return discovered.Add(-time.Second) }, CompletedFigures: store.Completed, OutstandingScans: func() map[string]time.Time { return nil }, CommandDeadline: time.Minute, Log: func(string) {}}
		if err := readiness.Check(nil); err != nil {
			t.Fatalf("not ready while volume writes are stalled: %v", err)
		}
		if n := slow.written; n != 0 {
			t.Fatalf("%d volume writes passed a stalled API server", n)
		}
		close(slow.release)
		// Nothing checked from here on depends on the clock, so an hour of
		// virtual time lets every timer of the worker fire before the writes
		// are counted.
		synctest.Sleep(time.Hour)
		require.Equal(t, volumes+1, slow.written, "volume status writes accepted after the API server answered")
		var got v1alpha1.LVMLogicalVolumeList
		require.NoError(t, cl.List(ctx, &got))
		require.Len(t, got.Items, volumes+1)
		for _, volume := range got.Items {
			require.NotNil(t, volume.Status, volume.Name)
			require.Nil(t, volume.Status.UsedSize, "unmeasured volume %s kept its occupied size", volume.Name)
		}
		t.Logf("%d volume writes stalled behind the API server; the pass completed and the agent was ready", volumes+1)
	})
}
