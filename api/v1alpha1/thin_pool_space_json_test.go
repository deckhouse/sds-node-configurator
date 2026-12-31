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

package v1alpha1_test

import (
	"encoding/json"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

// The thin pool metadata fields and the occupied size of a thin volume are optional on
// the wire, and a missing key means "not known" while "0" is a measured value. A writer
// that leaves a field unset must therefore send no key at all, and a writer that read
// "0" must send "0" back. The checks of the sizes set them only through JSON or leave
// them at the zero value, never naming their Go type, so a size that stops being a
// pointer fails an assertion here rather than the build.

func encodeToMap(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encoding %T: %v", v, err)
	}
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decoding %s back into a map: %v", raw, err)
	}
	return out
}

func decodeInto(t *testing.T, doc string, into any) {
	t.Helper()
	if err := json.Unmarshal([]byte(doc), into); err != nil {
		t.Fatalf("decoding %s into %T: %v", doc, into, err)
	}
}

func TestThinPoolStatusLeavesUnsetMetadataFieldsOut(t *testing.T) {
	pool := v1alpha1.LVMVolumeGroupThinPoolStatus{
		Name:            "thin-data",
		ActualSize:      resource.MustParse("1Ti"),
		UsedSize:        resource.MustParse("10Gi"),
		AllocationLimit: "150%",
	}

	got := encodeToMap(t, pool)

	for _, key := range []string{"metadataSize", "metadataUsedSize", "metadataVerdict"} {
		if v, ok := got[key]; ok {
			t.Errorf("an unset %s is encoded as %q, want no key: a missing key is what tells a reader that the figure is not known", key, v)
		}
	}
}

func TestThinPoolStatusKeepsZeroMetadataSizes(t *testing.T) {
	var pool v1alpha1.LVMVolumeGroupThinPoolStatus
	decodeInto(t, `{"name":"thin-data","actualSize":"1Ti","usedSize":"10Gi","metadataSize":"0","metadataUsedSize":"0"}`, &pool)

	got := encodeToMap(t, pool)

	for _, key := range []string{"metadataSize", "metadataUsedSize"} {
		if got[key] != "0" {
			t.Errorf("%s read as \"0\" is encoded as %#v, want \"0\": a measured zero must not turn into \"not known\"", key, got[key])
		}
	}
}

func TestThinPoolStatusKeepsAbsentMetadataFieldsAbsent(t *testing.T) {
	var pool v1alpha1.LVMVolumeGroupThinPoolStatus
	decodeInto(t, `{"name":"thin-data","actualSize":"1Ti","usedSize":"10Gi"}`, &pool)

	got := encodeToMap(t, pool)

	for _, key := range []string{"metadataSize", "metadataUsedSize", "metadataVerdict"} {
		if v, ok := got[key]; ok {
			t.Errorf("a status read without %s is encoded with it as %#v, want no key", key, v)
		}
	}
}

func TestThinPoolStatusEncodesTheMetadataVerdict(t *testing.T) {
	for _, verdict := range []string{
		v1alpha1.ThinPoolMetadataVerdictUnknown,
		v1alpha1.ThinPoolMetadataVerdictNormal,
		v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable,
	} {
		pool := v1alpha1.LVMVolumeGroupThinPoolStatus{Name: "thin-data", MetadataVerdict: verdict}

		got := encodeToMap(t, pool)

		if got["metadataVerdict"] != verdict {
			t.Errorf("metadataVerdict %q is encoded as %#v", verdict, got["metadataVerdict"])
		}
	}
}

func TestLogicalVolumeStatusLeavesUnsetUsedSizeOut(t *testing.T) {
	status := v1alpha1.LVMLogicalVolumeStatus{
		Phase:      v1alpha1.PhaseCreated,
		ActualSize: resource.MustParse("100Gi"),
	}

	got := encodeToMap(t, status)

	if v, ok := got["usedSize"]; ok {
		t.Errorf("an unset usedSize is encoded as %#v, want no key: a missing key is what tells a reader that the size is not known", v)
	}
}

func TestLogicalVolumeStatusKeepsZeroUsedSize(t *testing.T) {
	var status v1alpha1.LVMLogicalVolumeStatus
	decodeInto(t, `{"phase":"Created","actualSize":"100Gi","usedSize":"0"}`, &status)

	got := encodeToMap(t, status)

	if got["usedSize"] != "0" {
		t.Errorf("usedSize read as \"0\" is encoded as %#v, want \"0\": a volume measured empty must not turn into \"not known\"", got["usedSize"])
	}
}

func TestLogicalVolumeStatusKeepsAbsentUsedSizeAbsent(t *testing.T) {
	var status v1alpha1.LVMLogicalVolumeStatus
	decodeInto(t, `{"phase":"Created","actualSize":"100Gi"}`, &status)

	got := encodeToMap(t, status)

	if v, ok := got["usedSize"]; ok {
		t.Errorf("a status read without usedSize is encoded with it as %#v, want no key", v)
	}
}
