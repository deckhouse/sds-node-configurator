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
	"fmt"
	"path/filepath"

	"github.com/slok/kubewebhook/v2/pkg/model"
	kwhmutating "github.com/slok/kubewebhook/v2/pkg/webhook/mutating"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/deckhouse/sds-common-lib/logger"
	cn "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

// LVGDefaultFileDeviceDirectory fills in spec.fileDevices[].directory where it
// is omitted or empty.
//
// An entry that already had a directory gets it back: on UPDATE, a request
// without the field — the LVMVolumeGroupSet controller applying a template that
// does not name a directory, a manifest that never had one — keeps the value
// stored in the resource. Any other entry, new in this request, gets
// defaultDirectory, the module setting fileDevicesDirectory as it is now.
//
// The value is stored, not resolved later: an entry has to keep pointing at the
// directory its backing file is in. Resolved from the module setting on every
// reconcile, an entry would follow a later change of the setting to a directory
// with no file in it, and the agent would create a second backing file there and
// add a second Physical Volume to the Volume Group.
//
// One more case needs the stored state: an entry that was removed from the spec
// while its Physical Volume stayed in the Volume Group (FileDeviceDrift) and is
// now added back. Its backing file is still where it was, as status.nodes[]
// records. Given the current setting instead, the entry would point at another
// directory, and the agent would create a second backing file there and a second
// Physical Volume. So it gets the directory its file is in. Should the agent no
// longer accept that directory, the entry is reported as invalid and nothing is
// created — which is safe, where a second Physical Volume is not.
//
// The object is handled as unstructured and only the directory of the entries
// that lack one is set. kubewebhook builds the JSON patch by comparing the
// request with the mutated object; a typed object would come back with every
// field the request left out serialized as its zero value — `thinPools: null`
// among them, which the API server then rejects.
//
// The webhook configuration only sends requests that have an entry without a
// directory (matchConditions), so the module's own writes to LVMVolumeGroups
// — labels, finalizers, imports — do not depend on the webhook being up.
func LVGDefaultFileDeviceDirectory(defaultDirectory string, log logger.Logger) kwhmutating.MutatorFunc {
	return func(_ context.Context, ar *model.AdmissionReview, obj metav1.Object) (*kwhmutating.MutatorResult, error) {
		u, ok := obj.(*unstructured.Unstructured)
		if !ok {
			return &kwhmutating.MutatorResult{}, nil
		}
		entries, found, err := unstructured.NestedSlice(u.Object, "spec", "fileDevices")
		if err != nil || !found || len(entries) == 0 {
			return &kwhmutating.MutatorResult{}, nil
		}
		name := u.GetName()

		stored := make(map[string]string)
		live := make(map[string]string) // entries with a Physical Volume on a node: name -> directory of its file
		addLive := func(nodes []cn.LVMVolumeGroupNode) {
			for _, n := range nodes {
				for _, fd := range n.FileDevices {
					if _, ok := live[fd.Name]; !ok && fd.Name != "" && fd.FilePath != "" {
						live[fd.Name] = filepath.Dir(fd.FilePath)
					}
				}
			}
		}
		if ar.Operation == model.OperationUpdate && len(ar.OldObjectRaw) > 0 {
			var old cn.LVMVolumeGroup
			if err := json.Unmarshal(ar.OldObjectRaw, &old); err != nil {
				return nil, fmt.Errorf("decoding the stored LVMVolumeGroup %s: %w", name, err)
			}
			for _, fd := range old.Spec.FileDevices {
				if fd.Directory != "" {
					stored[fd.Name] = fd.Directory
				}
			}
			addLive(old.Status.Nodes)
		}
		// The status a request carries is the stored one: the main resource
		// cannot change it.
		var current struct {
			Status cn.LVMVolumeGroupStatus `json:"status"`
		}
		if raw, err := json.Marshal(u.Object); err == nil {
			_ = json.Unmarshal(raw, &current)
			addLive(current.Status.Nodes)
		}

		changed := false
		for i, e := range entries {
			entry, ok := e.(map[string]any)
			if !ok {
				continue
			}
			if dir, _ := entry["directory"].(string); dir != "" {
				continue
			}
			entryName, _ := entry["name"].(string)

			var dir string
			switch {
			case stored[entryName] != "":
				dir = stored[entryName]
			case live[entryName] != "":
				dir = live[entryName]
				if dir != defaultDirectory {
					log.Info("set the directory of a fileDevices entry to the one its backing file is still in, not to fileDevicesDirectory",
						"lvg", name, "entry", entryName, "directory", dir, "fileDevicesDirectory", defaultDirectory)
				}
			case defaultDirectory != "":
				dir = defaultDirectory
				log.Info("set the directory of a fileDevices entry to fileDevicesDirectory",
					"lvg", name, "entry", entryName, "directory", dir)
			default:
				// Nothing to set it to: the agent reports the entry as invalid
				// rather than guess.
				continue
			}
			entry["directory"] = dir
			entries[i] = entry
			changed = true
		}

		if !changed {
			return &kwhmutating.MutatorResult{}, nil
		}
		if err := unstructured.SetNestedSlice(u.Object, entries, "spec", "fileDevices"); err != nil {
			return nil, fmt.Errorf("setting the fileDevices of the LVMVolumeGroup %s: %w", name, err)
		}
		return &kwhmutating.MutatorResult{MutatedObject: u}, nil
	}
}
