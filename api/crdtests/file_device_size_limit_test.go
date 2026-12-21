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
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	exactlyOneSize   = "exactly one of 'sizeLimit' or the deprecated 'size'"
	sizeLimitMinimum = "'sizeLimit' must be at least 1Gi"
	sizeLimitGrows   = "'sizeLimit' can only be increased"
	sizeGrows        = "'size' can only be increased"
	notBelowSize     = "must not be smaller than the 'size' it replaces"
	noBackToSize     = "cannot go back to the deprecated 'size'"
)

func sizeEntry(fields map[string]any) map[string]any {
	e := map[string]any{"name": "d1", "directory": "/var/lib/deckhouse/sds/file-devices"}
	for k, v := range fields {
		e[k] = v
	}
	return e
}

func setEntry(t *testing.T, obj *unstructured.Unstructured, fields map[string]any, drop ...string) {
	t.Helper()
	entries, _, _ := unstructured.NestedSlice(obj.Object, "spec", "fileDevices")
	e := entries[0].(map[string]any)
	for _, k := range drop {
		delete(e, k)
	}
	for k, v := range fields {
		e[k] = v
	}
	if err := unstructured.SetNestedSlice(obj.Object, entries, "spec", "fileDevices"); err != nil {
		t.Fatal(err)
	}
}

func expectRejected(t *testing.T, err error, message string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), message) {
		t.Fatalf("expected a rejection with %q, got %v", message, err)
	}
}

func TestEnvtestFileDeviceSizeLimitOnCreate(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		fields map[string]any
		reject string
	}{
		{"absolute", map[string]any{"sizeLimit": "4Gi"}, ""},
		{"share", map[string]any{"sizeLimit": "40%"}, ""},
		{"deprecated size", map[string]any{"size": "4Gi"}, ""},
		{"both", map[string]any{"size": "4Gi", "sizeLimit": "4Gi"}, exactlyOneSize},
		{"neither", map[string]any{}, exactlyOneSize},
		{"absolute below the minimum", map[string]any{"sizeLimit": "512Mi"}, sizeLimitMinimum},
		{"share above 90%", map[string]any{"sizeLimit": "95%"}, "sizeLimit"},
		{"decimal unit", map[string]any{"sizeLimit": "4G"}, "sizeLimit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lvg := fileDeviceLVG("envtest-sl-"+strings.ReplaceAll(strings.ToLower(tc.name), " ", "-"), sizeEntry(tc.fields))
			err := k8sClient.Create(ctx, lvg)
			if tc.reject != "" {
				expectRejected(t, err, tc.reject)
				return
			}
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), lvg) })

			entries, _, _ := unstructured.NestedSlice(lvg.Object, "spec", "fileDevices")
			if got := entries[0].(map[string]any)["allocation"]; got != "Preallocated" {
				t.Fatalf("allocation defaulted to %v, want Preallocated", got)
			}
		})
	}
}

func TestEnvtestFileDeviceSizeLimitTransitions(t *testing.T) {
	ctx := context.Background()
	create := func(t *testing.T, name string, fields map[string]any) *unstructured.Unstructured {
		t.Helper()
		lvg := fileDeviceLVG(name, sizeEntry(fields))
		if err := k8sClient.Create(ctx, lvg); err != nil {
			t.Fatalf("create: %v", err)
		}
		t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), lvg) })
		return lvg
	}
	update := func(t *testing.T, lvg *unstructured.Unstructured, fields map[string]any, drop ...string) error {
		t.Helper()
		fresh := lvg.DeepCopy()
		setEntry(t, fresh, fields, drop...)
		return k8sClient.Update(ctx, fresh)
	}

	t.Run("absolute: grows, does not shrink", func(t *testing.T) {
		lvg := create(t, "envtest-sl-abs", map[string]any{"sizeLimit": "4Gi"})
		expectRejected(t, update(t, lvg, map[string]any{"sizeLimit": "2Gi"}), sizeLimitGrows)
		if err := update(t, lvg, map[string]any{"sizeLimit": "4096Mi"}); err != nil {
			t.Fatalf("the same value in another unit must be accepted: %v", err)
		}
	})

	t.Run("share: grows, does not shrink", func(t *testing.T) {
		lvg := create(t, "envtest-sl-pct", map[string]any{"sizeLimit": "40%"})
		expectRejected(t, update(t, lvg, map[string]any{"sizeLimit": "30%"}), sizeLimitGrows)
		if err := update(t, lvg, map[string]any{"sizeLimit": "50%"}); err != nil {
			t.Fatalf("grow: %v", err)
		}
	})

	t.Run("between absolute and share: left to the agent", func(t *testing.T) {
		lvg := create(t, "envtest-sl-form", map[string]any{"sizeLimit": "400Gi"})
		if err := update(t, lvg, map[string]any{"sizeLimit": "10%"}); err != nil {
			t.Fatalf("absolute to share: %v", err)
		}
	})

	t.Run("size to sizeLimit: not below, no way back", func(t *testing.T) {
		lvg := create(t, "envtest-sl-migrate", map[string]any{"size": "4Gi"})
		expectRejected(t, update(t, lvg, map[string]any{"size": "2Gi"}), sizeGrows)
		expectRejected(t, update(t, lvg, map[string]any{"sizeLimit": "2Gi"}, "size"), notBelowSize)
		if err := update(t, lvg, map[string]any{"sizeLimit": "4Gi"}, "size"); err != nil {
			t.Fatalf("size to an equal sizeLimit: %v", err)
		}
		if err := k8sClient.Get(ctx, clientKey(lvg), lvg); err != nil {
			t.Fatal(err)
		}
		expectRejected(t, update(t, lvg, map[string]any{"size": "8Gi"}, "sizeLimit"), noBackToSize)
	})

	t.Run("size to a share", func(t *testing.T) {
		lvg := create(t, "envtest-sl-migrate-pct", map[string]any{"size": "4Gi"})
		if err := update(t, lvg, map[string]any{"sizeLimit": "20%"}, "size"); err != nil {
			t.Fatalf("size to a share: %v", err)
		}
	})
}

func clientKey(obj *unstructured.Unstructured) client.ObjectKey {
	return client.ObjectKey{Name: obj.GetName()}
}
