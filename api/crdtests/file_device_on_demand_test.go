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
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	onDemandNeedsSizeLimit = "'allocation: OnDemand' needs 'sizeLimit'"
	onDemandShape          = "at most one 'OnDemand' file device, and then exactly one thin pool, sized 100%"
)

func onDemandLVG(name string, entries []any, thinPools []any) *unstructured.Unstructured {
	spec := map[string]any{
		"type":                  "Local",
		"local":                 map[string]any{"nodeName": "node-a"},
		"actualVGNameOnTheNode": "vg-" + name,
		"fileDevices":           entries,
	}
	if thinPools != nil {
		spec["thinPools"] = thinPools
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.deckhouse.io/v1alpha1",
		"kind":       "LVMVolumeGroup",
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
}

func onDemandEntry(name string, fields map[string]any) map[string]any {
	e := map[string]any{"name": name, "directory": "/var/lib/deckhouse/sds/file-devices", "allocation": "OnDemand", "sizeLimit": "100Gi"}
	for k, v := range fields {
		if v == nil {
			delete(e, k)
		} else {
			e[k] = v
		}
	}
	return e
}

func TestEnvtestFileDeviceOnDemand(t *testing.T) {
	ctx := context.Background()
	pool100 := []any{map[string]any{"name": "tp", "size": "100%"}}

	for _, tc := range []struct {
		name      string
		entries   []any
		thinPools []any
		reject    string
	}{
		{"one OnDemand entry, one pool at 100%", []any{onDemandEntry("d1", nil)}, pool100, ""},
		{"OnDemand with a share", []any{onDemandEntry("d1", map[string]any{"sizeLimit": "40%"})}, pool100, ""},
		{"OnDemand next to a preallocated entry", []any{
			onDemandEntry("d1", nil),
			map[string]any{"name": "d2", "directory": "/var/lib/deckhouse/sds/file-devices", "sizeLimit": "4Gi"},
		}, pool100, ""},
		{"OnDemand with the deprecated size", []any{onDemandEntry("d1", map[string]any{"sizeLimit": nil, "size": "4Gi"})}, pool100, onDemandNeedsSizeLimit},
		{"two OnDemand entries", []any{onDemandEntry("d1", nil), onDemandEntry("d2", nil)}, pool100, onDemandShape},
		{"OnDemand without a thin pool", []any{onDemandEntry("d1", nil)}, nil, onDemandShape},
		{"OnDemand with a pool below 100%", []any{onDemandEntry("d1", nil)}, []any{map[string]any{"name": "tp", "size": "50%"}}, onDemandShape},
		{"OnDemand with two pools", []any{onDemandEntry("d1", nil)}, []any{
			map[string]any{"name": "tp", "size": "50%"}, map[string]any{"name": "tp2", "size": "50%"},
		}, onDemandShape},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lvg := onDemandLVG("envtest-od-"+itoa(len(tc.name)), tc.entries, tc.thinPools)
			err := k8sClient.Create(ctx, lvg)
			if tc.reject != "" {
				expectRejected(t, err, tc.reject)
				return
			}
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			_ = k8sClient.Delete(context.Background(), lvg)
		})
	}
}

func itoa(n int) string {
	const digits = "0123456789"
	if n < 10 {
		return digits[n : n+1]
	}
	return itoa(n/10) + digits[n%10:n%10+1]
}
