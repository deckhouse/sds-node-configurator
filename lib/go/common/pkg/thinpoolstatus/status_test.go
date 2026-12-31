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

package thinpoolstatus_test

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpoolstatus"
)

// Verdict is the verdict the row publishes, whatever its figures tell: a
// reader that judged a row again, or judged one without a published verdict,
// would give a pool the verdict of its rounded figures. Judged with the extent
// of a group — the row keeps none — the figures of every case below tell the
// opposite of what the row publishes, or tell a verdict for a row that
// publishes none.
func TestVerdictIsThePublishedOne(t *testing.T) {
	chunk, metadata := resource.MustParse("512Ki"), resource.MustParse("128Mi")
	full, empty := resource.MustParse("128Mi"), resource.MustParse("0")
	row := func(verdict string, used resource.Quantity, failed bool) v1alpha1.LVMVolumeGroupThinPoolStatus {
		r := v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "pool", ActualSize: resource.MustParse("1Ti"), AllocationLimit: "150%",
			ChunkSize: &chunk, MetadataSize: &metadata, MetadataUsedSize: &used, MetadataVerdict: verdict}
		if failed {
			r.MetadataExtensionFailedAt = &metav1.Time{}
		}
		return r
	}
	for _, tc := range []struct {
		name string
		row  v1alpha1.LVMVolumeGroupThinPoolStatus
		want thinpool.MetadataVerdict
	}{
		{"normal_on_full_failed_metadata", row(v1alpha1.ThinPoolMetadataVerdictNormal, full, true), thinpool.MetadataVerdictNormal},
		{"critical_on_empty_metadata", row(v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, empty, false), thinpool.MetadataVerdictCriticalNotExtendable},
		{"unknown_on_full_failed_metadata", row(v1alpha1.ThinPoolMetadataVerdictUnknown, full, true), thinpool.MetadataVerdictUnknown},
		{"empty_on_full_failed_metadata", row("", full, true), thinpool.MetadataVerdictUnknown},
	} {
		if got := thinpoolstatus.Verdict(tc.row); got != tc.want {
			t.Errorf("%s: verdict %d, want %d", tc.name, got, tc.want)
		}
	}
}

// MetadataFigures reads every figure from its own field of the row: a reader
// that took the failure, the occupancy or the allocations from anywhere else
// would judge another pool than the row describes.
func TestMetadataFiguresReadsTheRow(t *testing.T) {
	chunk, metadata, used := resource.MustParse("512Ki"), resource.MustParse("128Mi"), resource.MustParse("100Mi")
	row := v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "pool", ActualSize: resource.MustParse("1Ti"), AllocatedSize: resource.MustParse("3Ti"),
		AllocationLimit: "150%", ChunkSize: &chunk, MetadataSize: &metadata, MetadataUsedSize: &used,
		MetadataExtensionFailedAt: &metav1.Time{}}
	f, err := thinpoolstatus.MetadataFigures(row)
	if err != nil {
		t.Fatal(err)
	}
	if f.PoolSize != 1<<40 || f.Chunk != 512<<10 || f.Allocated.Int64() != 3<<40 || f.Limit.FloatString(2) != "1.50" ||
		f.MetadataSize != 128<<20 || f.MetadataUsed == nil || *f.MetadataUsed != 100<<20 || f.VGFree != 0 || !f.ExtensionFailed {
		t.Fatalf("figures %+v", f)
	}
	row.MetadataUsedSize, row.MetadataExtensionFailedAt = nil, nil
	if f, err = thinpoolstatus.MetadataFigures(row); err != nil || f.MetadataUsed != nil || f.ExtensionFailed {
		t.Fatalf("a row without the occupancy and the failure: figures %+v, error %v", f, err)
	}
	for name, change := range map[string]func(*v1alpha1.LVMVolumeGroupThinPoolStatus){
		"no_chunk":             func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.ChunkSize = nil },
		"zero_chunk":           func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { zero := resource.MustParse("0"); p.ChunkSize = &zero },
		"no_metadata_size":     func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.MetadataSize = nil },
		"negative_occupancy":   func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { n := resource.MustParse("-1"); p.MetadataUsedSize = &n },
		"invalid_limit":        func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.AllocationLimit = "150" },
		"fractional_allocated": func(p *v1alpha1.LVMVolumeGroupThinPoolStatus) { p.AllocatedSize = resource.MustParse("1.5") },
	} {
		broken := row
		change(&broken)
		if _, err := thinpoolstatus.MetadataFigures(broken); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestBytes(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want uint64
		ok   bool
	}{
		{"1Ki", 1024, true},
		{"0", 0, true},
		{"1.5", 2, true},
		{"100m", 1, true},
		{"-1", 0, false},
	} {
		got, err := thinpoolstatus.Bytes(resource.MustParse(tc.in))
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("%s: %d, %v", tc.in, got, err)
		}
	}
}
