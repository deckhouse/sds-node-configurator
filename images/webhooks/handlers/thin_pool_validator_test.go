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

package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/slok/kubewebhook/v2/pkg/model"
	kwhvalidating "github.com/slok/kubewebhook/v2/pkg/webhook/validating"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

func poolEntry(name string) v1alpha1.LVMVolumeGroupThinPoolSpec {
	return v1alpha1.LVMVolumeGroupThinPoolSpec{Name: name, AllocationLimit: "150%", Size: "1Ti"}
}

func validatePoolPair(t *testing.T, kind string, operation model.AdmissionReviewOp, old, current []v1alpha1.LVMVolumeGroupThinPoolSpec) *kwhvalidating.ValidatorResult {
	t.Helper()
	var oldObject, currentObject metav1.Object
	var validate kwhvalidating.ValidatorFunc
	if kind == "lvg" {
		oldObject = &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: old}}
		currentObject = &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: current}}
		validate = LVGThinPoolsValidate
	} else {
		oldObject = &v1alpha1.LVMVolumeGroupSet{Spec: v1alpha1.LVMVolumeGroupSetSpec{LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{ThinPools: old}}}
		currentObject = &v1alpha1.LVMVolumeGroupSet{Spec: v1alpha1.LVMVolumeGroupSetSpec{LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{ThinPools: current}}}
		validate = LVGSetValidate
	}
	var oldRaw []byte
	var err error
	if operation == model.OperationUpdate {
		oldRaw, err = json.Marshal(oldObject)
		if err != nil {
			t.Fatal(err)
		}
	}
	before, err := json.Marshal(currentObject)
	if err != nil {
		t.Fatal(err)
	}
	result, err := validate(context.Background(), &model.AdmissionReview{Operation: operation, OldObjectRaw: oldRaw}, currentObject)
	if err != nil {
		t.Fatalf("validation error: %v", err)
	}
	after, err := json.Marshal(currentObject)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("validator mutated the new object")
	}
	return result
}

func pools(names ...string) []v1alpha1.LVMVolumeGroupThinPoolSpec {
	entries := make([]v1alpha1.LVMVolumeGroupThinPoolSpec, 0, len(names))
	for _, name := range names {
		entries = append(entries, poolEntry(name))
	}
	return entries
}

func TestThinPoolEntryRules(t *testing.T) {
	tests := []struct {
		name         string
		old, current []v1alpha1.LVMVolumeGroupThinPoolSpec
		valid        bool
	}{
		{name: "new", current: pools("new"), valid: true},
		{name: "new_duplicate", current: pools("new", "new")},
		{name: "new_duplicate_of_existing_name", old: pools("a"), current: pools("a", "a")},
		{name: "old_duplicates", old: pools("a", "a"), current: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "2Ti", AllocationLimit: "200%"}, poolEntry("a")}, valid: true},
		{name: "old_duplicates_grow", old: pools("a", "a"), current: pools("a", "a", "a")},
		{name: "old_duplicates_shrink", old: pools("a", "a", "a"), current: pools("a", "a"), valid: true},
		{name: "reorder", old: pools("a", "b"), current: pools("b", "a"), valid: true},
		{name: "old_duplicate_reorder", old: pools("a", "b", "a"), current: pools("a", "a", "b"), valid: true},
		{name: "renamed_entry_is_new", old: pools("a"), current: pools("b"), valid: true},
		{name: "all_removed", old: pools("a"), valid: true},
	}
	for _, kind := range []string{"lvg", "lvgset"} {
		t.Run(kind, func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					result := validatePoolPair(t, kind, model.OperationUpdate, tt.old, tt.current)
					if result.Valid != tt.valid {
						t.Fatalf("Valid = %v, want %v; %s", result.Valid, tt.valid, result.Message)
					}
					if !tt.valid && result.Message != fmt.Sprintf("thin pool name %q is duplicated", tt.current[0].Name) {
						t.Fatalf("message = %q", result.Message)
					}
					if len(result.Warnings) != 0 {
						t.Fatalf("warnings = %v, want none", result.Warnings)
					}
				})
			}
		})
	}
}

func TestThinPoolCreateWithoutOldObject(t *testing.T) {
	for _, kind := range []string{"lvg", "lvgset"} {
		t.Run(kind, func(t *testing.T) {
			for _, tt := range []struct {
				name             string
				duplicate, valid bool
			}{
				{name: "single", valid: true},
				{name: "duplicate", duplicate: true},
			} {
				t.Run(tt.name, func(t *testing.T) {
					entries := pools("a")
					if tt.duplicate {
						entries = append(entries, entries[0])
					}
					got := validatePoolPair(t, kind, model.OperationCreate, nil, entries)
					if got.Valid != tt.valid || len(got.Warnings) != 0 {
						t.Fatalf("unexpected result: %+v", got)
					}
				})
			}
		})
	}
}

// A pool the old status lists may have one or several old entries under its
// name; the new spec keeps any number of them up to the old count.
func TestCreatedPoolWithDuplicateOldNames(t *testing.T) {
	for _, tt := range []struct {
		name          string
		previous, now []v1alpha1.LVMVolumeGroupThinPoolSpec
		valid         bool
	}{
		{name: "new_entry_for_created_pool", now: pools("pool"), valid: true},
		{name: "old_duplicates_to_one", previous: pools("pool", "pool"), now: pools("pool"), valid: true},
		{name: "old_duplicates_kept", previous: pools("pool", "pool"), now: pools("pool", "pool"), valid: true},
		{name: "old_duplicates_grow", previous: pools("pool", "pool"), now: pools("pool", "pool", "pool")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: tt.previous}, Status: v1alpha1.LVMVolumeGroupStatus{ThinPools: []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool"}}}}
			obj := old.DeepCopy()
			obj.Spec.ThinPools = tt.now
			raw, err := json.Marshal(old)
			if err != nil {
				t.Fatal(err)
			}
			got, err := LVGThinPoolsValidate(context.Background(), &model.AdmissionReview{Operation: model.OperationUpdate, OldObjectRaw: raw}, obj)
			if err != nil {
				t.Fatal(err)
			}
			if got.Valid != tt.valid {
				t.Fatalf("result=%+v, want valid %v", got, tt.valid)
			}
			if !tt.valid && got.Message != `thin pool name "pool" is duplicated` {
				t.Fatalf("unexpected rejection: %+v", got)
			}
			if len(got.Warnings) != 0 {
				t.Fatalf("warnings=%v want none", got.Warnings)
			}
		})
	}
}

// profileFixture is an LVMVolumeGroup as an earlier build of this module wrote
// it, and profileFixtureSHA256 pins its content: the fixture stands for
// historical data, and an edit that drops the removed field or makes the object
// one that build would not have accepted must not pass unnoticed. Whoever
// changes the fixture on purpose checks it against the CRDs of that build and
// updates the sum.
const (
	profileFixture       = "testdata/lvg-with-profile.json"
	profileFixtureSHA256 = "bfe14553ed725e70a1de0501150da2cd32898f5b90c389e6efb29a84e4181150"
)

// An object written by an earlier build of this module may still carry the
// removed creation profile of its thin pools in storage, and the API server
// hands it to the webhook as the old object. The fixture is such an
// LVMVolumeGroup: pool "a" is in its status, both entries carry a profile. The
// set case builds a set, with the fields that build required, whose template
// has the spec of the fixture. Editing such an object is neither refused nor
// warned about, while a new duplicate name is refused as before.
func TestOldObjectWithRemovedProfileField(t *testing.T) {
	fixture, err := os.ReadFile(profileFixture)
	if err != nil {
		t.Fatal(err)
	}
	if sum := fmt.Sprintf("%x", sha256.Sum256(fixture)); sum != profileFixtureSHA256 {
		t.Fatalf("%s has the SHA-256 %s, want %s: the historical fixture changed", profileFixture, sum, profileFixtureSHA256)
	}
	var lvg map[string]interface{}
	if err := json.Unmarshal(fixture, &lvg); err != nil {
		t.Fatal(err)
	}
	spec := lvg["spec"].(map[string]interface{})
	set, err := json.Marshal(map[string]interface{}{
		"apiVersion": "storage.deckhouse.io/v1alpha1", "kind": "LVMVolumeGroupSet", "metadata": map[string]string{"name": "set"},
		"spec": map[string]interface{}{
			"strategy":     "PerNode",
			"nodeSelector": spec["blockDeviceSelector"],
			"lvmVolumeGroupTemplate": map[string]interface{}{
				"type":                  spec["type"],
				"actualVGNameOnTheNode": spec["actualVGNameOnTheNode"],
				"blockDeviceSelector":   spec["blockDeviceSelector"],
				"thinPools":             spec["thinPools"],
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The set stands for the same historical data only while its template
	// carries the thin pool rows of the fixture, profiles included.
	var stored struct {
		Spec struct {
			Template struct {
				ThinPools []interface{} `json:"thinPools"`
			} `json:"lvmVolumeGroupTemplate"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(set, &stored); err != nil {
		t.Fatal(err)
	}
	if rows, _ := spec["thinPools"].([]interface{}); len(rows) != 2 || !reflect.DeepEqual(stored.Spec.Template.ThinPools, rows) {
		t.Fatalf("the old set carries the thin pools %v, want the rows of the fixture %v", stored.Spec.Template.ThinPools, spec["thinPools"])
	}
	for _, tt := range []struct {
		name    string
		current []v1alpha1.LVMVolumeGroupThinPoolSpec
		refusal string
	}{
		{name: "edited", current: []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "a", Size: "2Ti", AllocationLimit: "150%"}, poolEntry("b")}},
		{name: "entry_removed", current: pools("a")},
		{name: "duplicate_added", current: pools("a", "b", "b"), refusal: `thin pool name "b" is duplicated`},
	} {
		for _, kind := range []string{"lvg", "lvgset"} {
			t.Run(kind+"/"+tt.name, func(t *testing.T) {
				var got *kwhvalidating.ValidatorResult
				var err error
				if kind == "lvg" {
					obj := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: tt.current}}
					got, err = LVGThinPoolsValidate(context.Background(), &model.AdmissionReview{Operation: model.OperationUpdate, OldObjectRaw: fixture}, obj)
				} else {
					obj := &v1alpha1.LVMVolumeGroupSet{Spec: v1alpha1.LVMVolumeGroupSetSpec{LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{ThinPools: tt.current}}}
					got, err = LVGSetValidate(context.Background(), &model.AdmissionReview{Operation: model.OperationUpdate, OldObjectRaw: set}, obj)
				}
				if err != nil {
					t.Fatal(err)
				}
				if got.Valid != (tt.refusal == "") || got.Message != tt.refusal {
					t.Fatalf("result=%+v, want refusal %q", got, tt.refusal)
				}
				if len(got.Warnings) != 0 {
					t.Fatalf("warnings=%v want none", got.Warnings)
				}
			})
		}
	}
}

func limitFixture() (*v1alpha1.LVMVolumeGroup, *v1alpha1.LVMVolumeGroup) {
	old := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{poolEntry("pool")}}}
	old.Spec.ThinPools[0].AllocationLimit = "100%"
	// At 150%, each chunk requires 128 bytes: this is exactly the LVM cap.
	old.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", AllocationLimit: "100%", ActualSize: *resource.NewQuantity(int64((16192<<20)*1024), resource.BinarySI), ChunkSize: resource.NewQuantity(128<<10, resource.BinarySI)}}
	current := old.DeepCopy()
	current.Spec.ThinPools[0].AllocationLimit = "150%"
	return old, current
}

func TestLVGAllocationLimitWarnings(t *testing.T) {
	tests := []struct {
		name     string
		change   func(*v1alpha1.LVMVolumeGroup, *v1alpha1.LVMVolumeGroup)
		warnings int
	}{
		{name: "above_cap", change: func(old, _ *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools[0].ActualSize.Add(resource.MustParse("128Ki"))
		}, warnings: 1},
		{name: "at_cap", change: func(_, _ *v1alpha1.LVMVolumeGroup) {}},
		{name: "below_cap", change: func(old, _ *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools[0].ActualSize.Sub(resource.MustParse("128Ki"))
		}},
		{name: "limit_changes_formula", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools[0].ActualSize = *resource.NewQuantity(int64((16192<<20)*768), resource.BinarySI)
			current.Spec.ThinPools[0].AllocationLimit = "250%"
		}, warnings: 1},
		{name: "removed_and_readded_status_fallback", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Spec.ThinPools = nil
			current.Spec.ThinPools[0].AllocationLimit = "200%"
		}, warnings: 1},
		{name: "readded_unchanged_status_limit", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Spec.ThinPools = nil
			old.Status.ThinPools[0].AllocationLimit = "200%"
			current.Spec.ThinPools[0].AllocationLimit = "200%"
		}},
		{name: "old_spec_takes_precedence", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools[0].AllocationLimit = "300%"
			current.Spec.ThinPools[0].AllocationLimit = "200%"
		}, warnings: 1},
		{name: "old_spec_prevents_false_increase", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Spec.ThinPools[0].AllocationLimit = "300%"
			current.Spec.ThinPools[0].AllocationLimit = "200%"
		}},
		{name: "new_pool_absent_from_status", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools = nil
			current.Spec.ThinPools[0].AllocationLimit = "9999%"
		}},
		{name: "old_spec_and_status_matched_by_name", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Spec.ThinPools = append([]v1alpha1.LVMVolumeGroupThinPoolSpec{poolEntry("other")}, old.Spec.ThinPools...)
			old.Status.ThinPools = append([]v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "other", ActualSize: resource.MustParse("1Ti"), AllocationLimit: "9999%"}}, old.Status.ThinPools...)
			current.Spec.ThinPools[0].AllocationLimit = "200%"
		}, warnings: 1},
		{name: "missing_chunk", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools[0].ChunkSize = nil
			current.Spec.ThinPools[0].AllocationLimit = "9999%"
		}},
		{name: "missing_actual_size", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools[0].ActualSize = resource.Quantity{}
			current.Spec.ThinPools[0].AllocationLimit = "9999%"
		}},
		{name: "decrease_above_cap", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Spec.ThinPools[0].AllocationLimit = "300%"
			current.Spec.ThinPools[0].AllocationLimit = "200%"
		}},
		{name: "unchanged_above_cap", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Spec.ThinPools[0].AllocationLimit = "200%"
			current.Spec.ThinPools[0].AllocationLimit = "200%"
		}},
		{name: "spec_size_growth", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Status.ThinPools[0].ActualSize = resource.MustParse("1Ti")
			old.Spec.ThinPools[0].AllocationLimit = "150%"
			current.Spec.ThinPools[0].Size = "100Pi"
		}},
		{name: "new_pool_absent_from_spec_and_status", change: func(old, current *v1alpha1.LVMVolumeGroup) {
			old.Spec.ThinPools = nil
			old.Status.ThinPools = nil
			current.Spec.ThinPools[0].AllocationLimit = "9999%"
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			old, current := limitFixture()
			tt.change(old, current)
			raw, err := json.Marshal(old)
			if err != nil {
				t.Fatal(err)
			}
			before, err := json.Marshal(current)
			if err != nil {
				t.Fatal(err)
			}
			got, err := LVGThinPoolsValidate(context.Background(), &model.AdmissionReview{Operation: model.OperationUpdate, OldObjectRaw: raw}, current)
			if err != nil {
				t.Fatal(err)
			}
			if !got.Valid {
				t.Fatalf("limit change denied: %+v", got)
			}
			if len(got.Warnings) != tt.warnings {
				t.Fatalf("warnings = %v; want %d", got.Warnings, tt.warnings)
			}
			// The one advice is to lower the limit: the chunk of a new pool is
			// chosen by LVM, so a new pool with a larger chunk is not advised.
			want := fmt.Sprintf("thin pool %q: allocationLimit %s exceeds what its fixed chunk size and the LVM metadata limit can cover; use a lower allocationLimit", "pool", current.Spec.ThinPools[0].AllocationLimit)
			for _, warning := range got.Warnings {
				if warning != want || strings.Contains(warning, "new pool") || strings.Contains(warning, "larger chunk") {
					t.Fatalf("warning = %q, want %q", warning, want)
				}
			}
			after, err := json.Marshal(current)
			if err != nil {
				t.Fatal(err)
			}
			if string(before) != string(after) {
				t.Fatal("validator mutated current object")
			}
		})
	}
}

// A spec written before duplicate names were refused may name a pool twice.
// The agent takes the allocation limit of the last entry, so the webhook
// compares that limit before and after the change, once per name: an edit of
// another field of such a pool, or of the limit of an earlier entry, raises
// nothing the agent applies, and a raised limit gets one warning however many
// entries carry it.
func TestLVGAllocationLimitWarningsDuplicateNames(t *testing.T) {
	entries := func(sizes []string, limits ...string) []v1alpha1.LVMVolumeGroupThinPoolSpec {
		var result []v1alpha1.LVMVolumeGroupThinPoolSpec
		for i, limit := range limits {
			result = append(result, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: "pool", Size: sizes[i], AllocationLimit: limit})
		}
		return result
	}
	sizes := []string{"1Ti", "1Ti"}
	edited := []string{"2Ti", "1Ti"}
	for _, tt := range []struct {
		name     string
		old, cur []v1alpha1.LVMVolumeGroupThinPoolSpec
		warning  string
	}{
		{name: "size_edited", old: entries(sizes, "9999%", "100%"), cur: entries(edited, "9999%", "100%")},
		{name: "earlier_entry_raised", old: entries(sizes, "100%", "100%"), cur: entries(sizes, "9999%", "100%")},
		{name: "both_raised", old: entries(sizes, "100%", "100%"), cur: entries(sizes, "9999%", "9999%"), warning: "9999%"},
		{name: "last_entry_raised", old: entries(sizes, "9999%", "100%"), cur: entries(sizes, "9999%", "9999%"), warning: "9999%"},
		// The entries differ in their limits after the change: the warning
		// names the limit the agent applies, that of the last entry.
		{name: "only_last_entry_raised", old: entries(sizes, "100%", "100%"), cur: entries(sizes, "100%", "9999%"), warning: "9999%"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: tt.old}}
			// At 100% this pool requires 768 MiB of metadata, at 9999% more than LVM allows.
			old.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "pool", AllocationLimit: "100%", ActualSize: resource.MustParse("512Gi"), ChunkSize: resource.NewQuantity(64<<10, resource.BinarySI)}}
			raw, err := json.Marshal(old)
			if err != nil {
				t.Fatal(err)
			}
			current := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{ThinPools: tt.cur}}
			got, err := LVGThinPoolsValidate(context.Background(), &model.AdmissionReview{Operation: model.OperationUpdate, OldObjectRaw: raw}, current)
			if err != nil {
				t.Fatal(err)
			}
			if !got.Valid {
				t.Fatalf("change denied: %+v", got)
			}
			var want []string
			if tt.warning != "" {
				want = []string{fmt.Sprintf("thin pool %q: allocationLimit %s exceeds what its fixed chunk size and the LVM metadata limit can cover; use a lower allocationLimit", "pool", tt.warning)}
			}
			if !slices.Equal(got.Warnings, want) {
				t.Fatalf("warnings = %q; want %q", got.Warnings, want)
			}
		})
	}
}

func TestLVGSetHasNoAllocationLimitWarnings(t *testing.T) {
	old := pools("pool")
	current := []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "100Pi", AllocationLimit: "9999%"}, poolEntry("new")}
	got := validatePoolPair(t, "lvgset", model.OperationUpdate, old, current)
	if !got.Valid || len(got.Warnings) != 0 {
		t.Fatalf("unexpected set result: %+v", got)
	}
}

func TestThinPoolInvalidOldObject(t *testing.T) {
	for _, validate := range []struct {
		name     string
		function kwhvalidating.ValidatorFunc
		object   metav1.Object
	}{
		{"lvg", LVGThinPoolsValidate, &v1alpha1.LVMVolumeGroup{}}, {"lvgset", LVGSetValidate, &v1alpha1.LVMVolumeGroupSet{}},
	} {
		t.Run(validate.name, func(t *testing.T) {
			if _, err := validate.function(context.Background(), &model.AdmissionReview{Operation: model.OperationUpdate, OldObjectRaw: []byte("invalid")}, validate.object); err == nil {
				t.Fatal("invalid old object must return a decoding error")
			}
			if _, err := validate.function(context.Background(), &model.AdmissionReview{Operation: model.OperationCreate, OldObjectRaw: []byte("invalid")}, validate.object); err != nil {
				t.Fatalf("CREATE read old object: %v", err)
			}
		})
	}
}

// These values pin the shared raw calculation to the LVM limit, including the
// distinction between an unbounded requirement and a clamped extension target.
func TestSharedThinPoolMetadataFormula(t *testing.T) {
	const lvmLimit = 16192 << 20
	if thinpool.MaxMetadata != lvmLimit {
		t.Fatalf("metadata cap = %d, want %d", thinpool.MaxMetadata, lvmLimit)
	}
	for _, tt := range []struct {
		limit string
		want  int64
	}{
		{"100%", 12 << 30}, {"150%", 16 << 30}, {"250%", 24 << 30},
	} {
		t.Run(tt.limit, func(t *testing.T) {
			ratio, err := thinpool.AllocationRatio(tt.limit)
			if err != nil {
				t.Fatal(err)
			}
			raw := thinpool.RequiredMetadata(16<<40, 128<<10, ratio)
			if raw.Cmp(big.NewInt(tt.want)) != 0 {
				t.Fatalf("raw metadata = %s, want %d", raw, tt.want)
			}
			if tt.want > lvmLimit && thinpool.ClampMetadata(raw) != lvmLimit {
				t.Fatal("clamped target differs from LVM cap")
			}
		})
	}
}
