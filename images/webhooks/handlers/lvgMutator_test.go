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
	"encoding/json"
	"testing"

	"github.com/slok/kubewebhook/v2/pkg/model"
	kwhmutating "github.com/slok/kubewebhook/v2/pkg/webhook/mutating"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/deckhouse/sds-common-lib/logger"
)

const (
	moduleDir = "/var/lib/deckhouse/sds/file-devices"
	diskDir   = "/mnt/data/file-devices"
)

// entry is a fileDevices entry as a request carries it; dir "" leaves the field
// out, dir "-" sends it as an empty string.
func entry(name, dir string) map[string]any {
	e := map[string]any{"name": name, "size": "4Gi"}
	switch dir {
	case "":
	case "-":
		e["directory"] = ""
	default:
		e["directory"] = dir
	}
	return e
}

// lvgObject is an LVMVolumeGroup as JSON: only what a manifest would carry —
// in particular no thinPools, which a typed round trip would turn into null.
func lvgObject(entries []map[string]any, live map[string]string) map[string]any {
	fds := make([]any, 0, len(entries))
	for _, e := range entries {
		fds = append(fds, e)
	}
	obj := map[string]any{
		"apiVersion": "storage.deckhouse.io/v1alpha1",
		"kind":       "LVMVolumeGroup",
		"metadata":   map[string]any{"name": "lvg-a"},
		"spec": map[string]any{
			"type":                  "Local",
			"local":                 map[string]any{"nodeName": "node-a"},
			"actualVGNameOnTheNode": "vg-a",
			"fileDevices":           fds,
		},
	}
	if len(live) > 0 {
		var files []any
		for name, dir := range live {
			files = append(files, map[string]any{"name": name, "filePath": dir + "/sds-lvg-a." + name + ".img"})
		}
		obj["status"] = map[string]any{"nodes": []any{map[string]any{"name": "node-a", "fileDevices": files}}}
	}
	return obj
}

func mutate(t *testing.T, defaultDir string, op model.AdmissionReviewOp, old, obj map[string]any) (*unstructured.Unstructured, bool) {
	t.Helper()
	ar := &model.AdmissionReview{Operation: op}
	if old != nil {
		raw, err := json.Marshal(old)
		if err != nil {
			t.Fatal(err)
		}
		ar.OldObjectRaw = raw
	}
	u := &unstructured.Unstructured{Object: obj}
	res, err := LVGDefaultFileDeviceDirectory(defaultDir, logger.NewNop())(context.Background(), ar, u)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return u, res.MutatedObject != nil
}

func directoriesOf(t *testing.T, u *unstructured.Unstructured) map[string]string {
	t.Helper()
	entries, _, err := unstructured.NestedSlice(u.Object, "spec", "fileDevices")
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]string)
	for _, e := range entries {
		m := e.(map[string]any)
		dir, _ := m["directory"].(string)
		out[m["name"].(string)] = dir
	}
	return out
}

func TestLVGDefaultFileDeviceDirectory(t *testing.T) {
	cases := []struct {
		name       string
		defaultDir string
		op         model.AdmissionReviewOp
		old        map[string]any
		obj        map[string]any
		mutated    bool
		want       map[string]string
	}{
		{
			name:       "create: an entry without a directory gets fileDevicesDirectory",
			defaultDir: moduleDir,
			op:         model.OperationCreate,
			obj:        lvgObject([]map[string]any{entry("d1", ""), entry("d2", diskDir)}, nil),
			mutated:    true,
			want:       map[string]string{"d1": moduleDir, "d2": diskDir},
		},
		{
			name:       "create: an empty directory is treated as omitted",
			defaultDir: moduleDir,
			op:         model.OperationCreate,
			obj:        lvgObject([]map[string]any{entry("d1", "-")}, nil),
			mutated:    true,
			want:       map[string]string{"d1": moduleDir},
		},
		{
			// The module setting has changed since d1 was created: d1 keeps the
			// directory its backing file is in, d2 is new and gets today's setting.
			name:       "update: a stored entry keeps its directory, a new one gets the setting",
			defaultDir: diskDir,
			op:         model.OperationUpdate,
			old:        lvgObject([]map[string]any{entry("d1", moduleDir)}, nil),
			obj:        lvgObject([]map[string]any{entry("d1", ""), entry("d2", "")}, nil),
			mutated:    true,
			want:       map[string]string{"d1": moduleDir, "d2": diskDir},
		},
		{
			name:       "update: an entry stored without a directory gets the setting",
			defaultDir: moduleDir,
			op:         model.OperationUpdate,
			old:        lvgObject([]map[string]any{entry("d1", "")}, nil),
			obj:        lvgObject([]map[string]any{entry("d1", "")}, nil),
			mutated:    true,
			want:       map[string]string{"d1": moduleDir},
		},
		{
			// d1 was removed from the spec while its Physical Volume stayed, and is
			// added back after the setting moved: it must point at its file, not
			// at a directory where the agent would create a second one.
			name:       "update: an entry back with a live Physical Volume gets the directory of its file",
			defaultDir: diskDir,
			op:         model.OperationUpdate,
			old:        lvgObject(nil, map[string]string{"d1": moduleDir}),
			obj:        lvgObject([]map[string]any{entry("d1", "")}, map[string]string{"d1": moduleDir}),
			mutated:    true,
			want:       map[string]string{"d1": moduleDir},
		},
		{
			name:       "update: the status of the request alone is enough",
			defaultDir: diskDir,
			op:         model.OperationUpdate,
			obj:        lvgObject([]map[string]any{entry("d1", "")}, map[string]string{"d1": moduleDir}),
			mutated:    true,
			want:       map[string]string{"d1": moduleDir},
		},
		{
			name:       "every entry has a directory: nothing to change",
			defaultDir: moduleDir,
			op:         model.OperationCreate,
			obj:        lvgObject([]map[string]any{entry("d1", diskDir)}, nil),
			want:       map[string]string{"d1": diskDir},
		},
		{
			name: "no setting to fill in: left for the agent to report",
			op:   model.OperationCreate,
			obj:  lvgObject([]map[string]any{entry("d1", "")}, nil),
			want: map[string]string{"d1": ""},
		},
		{
			name:       "no file devices",
			defaultDir: moduleDir,
			op:         model.OperationCreate,
			obj:        lvgObject(nil, nil),
			want:       map[string]string{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, mutated := mutate(t, tc.defaultDir, tc.op, tc.old, tc.obj)
			if mutated != tc.mutated {
				t.Fatalf("mutated = %v, want %v", mutated, tc.mutated)
			}
			got := directoriesOf(t, u)
			if len(got) != len(tc.want) {
				t.Fatalf("directories = %v, want %v", got, tc.want)
			}
			for name, dir := range tc.want {
				if got[name] != dir {
					t.Errorf("entry %s: directory %q, want %q", name, got[name], dir)
				}
			}
		})
	}
}

func TestLVGDefaultFileDeviceDirectory_UndecodableOldObject(t *testing.T) {
	ar := &model.AdmissionReview{Operation: model.OperationUpdate, OldObjectRaw: []byte("{")}
	u := &unstructured.Unstructured{Object: lvgObject([]map[string]any{entry("d1", "")}, nil)}
	if _, err := LVGDefaultFileDeviceDirectory(moduleDir, logger.NewNop())(context.Background(), ar, u); err == nil {
		t.Fatal("expected an error: guessing the directory of a stored entry could point it at an empty directory")
	}
}

// Through the webhook the route serves, from the raw request to the JSON patch:
// the patch sets the directories and nothing else. A typed object here turned
// every field the manifest left out into its zero value — `thinPools: null` —
// and the API server rejected the patched object.
func TestLVGMutatingWebhook_PatchesOnlyTheDirectories(t *testing.T) {
	h, err := kwhmutating.NewWebhook(kwhmutating.WebhookConfig{
		ID:      LVGMutatorID,
		Obj:     &unstructured.Unstructured{},
		Mutator: LVGDefaultFileDeviceDirectory(moduleDir, logger.NewNop()),
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(lvgObject([]map[string]any{entry("d1", ""), entry("d2", "-"), entry("d3", diskDir)}, nil))
	if err != nil {
		t.Fatal(err)
	}

	resp, err := h.Review(context.Background(), model.AdmissionReview{
		ID: "1", Operation: model.OperationCreate, NewObjectRaw: raw,
	})
	if err != nil {
		t.Fatal(err)
	}
	mresp, ok := resp.(*model.MutatingAdmissionResponse)
	if !ok {
		t.Fatalf("response %T", resp)
	}
	var ops []struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}
	if err := json.Unmarshal(mresp.JSONPatchPatch, &ops); err != nil {
		t.Fatalf("patch %s: %v", mresp.JSONPatchPatch, err)
	}
	want := map[string]string{
		"/spec/fileDevices/0/directory": moduleDir,
		"/spec/fileDevices/1/directory": moduleDir,
	}
	if len(ops) != len(want) {
		t.Fatalf("patch %s, want only the two directories", mresp.JSONPatchPatch)
	}
	for _, op := range ops {
		if want[op.Path] != op.Value {
			t.Errorf("unexpected patch operation %s %s %v", op.Op, op.Path, op.Value)
		}
	}
}
