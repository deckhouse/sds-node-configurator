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

package crdtests

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const immutableDirectory = "A fileDevices entry's 'directory' is immutable."

func fileDeviceLVG(name string, entry map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.deckhouse.io/v1alpha1",
		"kind":       "LVMVolumeGroup",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"type":                  "Local",
			"local":                 map[string]any{"nodeName": "node-a"},
			"actualVGNameOnTheNode": "vg-" + name,
			"fileDevices":           []any{entry},
		},
	}}
}

func setDirectory(t *testing.T, obj *unstructured.Unstructured, dir string) {
	t.Helper()
	entries, _, _ := unstructured.NestedSlice(obj.Object, "spec", "fileDevices")
	entry := entries[0].(map[string]any)
	if dir == "" {
		delete(entry, "directory")
	} else {
		entry["directory"] = dir
	}
	if err := unstructured.SetNestedSlice(obj.Object, entries, "spec", "fileDevices"); err != nil {
		t.Fatal(err)
	}
}

// `directory` may be omitted; once an entry has one, it cannot be changed or
// dropped. An entry stored without one (the webhook that fills it in was
// bypassed) may still get one, or it would be stuck for good.
func TestEnvtestFileDeviceDirectory(t *testing.T) {
	ctx := context.Background()

	lvg := fileDeviceLVG("envtest-fd-dir", map[string]any{"name": "d1", "size": "4Gi"})
	if err := k8sClient.Create(ctx, lvg); err != nil {
		t.Fatalf("an entry without a directory must be accepted: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), lvg) })

	setDirectory(t, lvg, "/var/lib/deckhouse/sds/file-devices")
	if err := k8sClient.Update(ctx, lvg); err != nil {
		t.Fatalf("an entry stored without a directory must accept one: %v", err)
	}

	setDirectory(t, lvg, "/mnt/data")
	if err := k8sClient.Update(ctx, lvg); err == nil || !strings.Contains(err.Error(), immutableDirectory) {
		t.Fatalf("changing a stored directory must be rejected with %q, got %v", immutableDirectory, err)
	}

	setDirectory(t, lvg, "")
	if err := k8sClient.Update(ctx, lvg); err == nil || !strings.Contains(err.Error(), immutableDirectory) {
		t.Fatalf("dropping a stored directory must be rejected with %q, got %v", immutableDirectory, err)
	}
}

// The rules that were there before keep working for entries that name a
// directory from the start.
func TestEnvtestFileDeviceDirectoryGivenAtCreation(t *testing.T) {
	ctx := context.Background()

	lvg := fileDeviceLVG("envtest-fd-dir-given", map[string]any{
		"name": "d1", "size": "4Gi", "directory": "/var/lib/deckhouse/sds/file-devices",
	})
	if err := k8sClient.Create(ctx, lvg); err != nil {
		t.Fatalf("create: %v", err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), lvg) })

	setDirectory(t, lvg, "/var/lib/deckhouse/sds/file-devices/sub")
	if err := k8sClient.Update(ctx, lvg); err == nil || !strings.Contains(err.Error(), immutableDirectory) {
		t.Fatalf("changing the directory must be rejected with %q, got %v", immutableDirectory, err)
	}
}
