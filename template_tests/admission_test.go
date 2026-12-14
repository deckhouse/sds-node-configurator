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

package templatetests

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	"helm.sh/helm/v3/pkg/releaseutil"
	"sigs.k8s.io/yaml"

	"github.com/deckhouse/sds-common-lib/crdtest"
)

const (
	llvsManifest  = "templates/llvs-admission.yaml"
	editionDenial = "LVMLogicalVolumeSnapshot is not available in this Deckhouse edition."
	nameDenial    = "spec.actualSnapshotNameOnTheNode is empty, so the snapshot would be named after the LVMLogicalVolumeSnapshot, and LVM "
	lengthDenial  = nameDenial + "does not accept names longer than 127 characters; set spec.actualSnapshotNameOnTheNode"
)

func prefixDenial(prefix string) string {
	return nameDenial + "reserves names that start with " + prefix + "; set spec.actualSnapshotNameOnTheNode or choose another name"
}

func TestLLVSAdmission(t *testing.T) {
	for _, tt := range []struct {
		edition, valuesSchema, probeDenial string
	}{
		{"CE", "../openapi/values_ce.yaml", editionDenial},
		{"EE", "../openapi/values.yaml", prefixDenial("snapshot")},
	} {
		t.Run(tt.edition, func(t *testing.T) {
			policy, binding := renderLLVSAdmission(t, tt.valuesSchema)
			env, err := crdtest.Start(crdtest.Options{
				CRDPaths:          []string{"../crds/storage.deckhouse.io_lvmlogicalvolumesnapshots.yaml"},
				KubernetesVersion: "1.30.x",
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := env.Stop(); err != nil {
					t.Error(err)
				}
			})
			client, err := dynamic.NewForConfig(env.Config)
			if err != nil {
				t.Fatal(err)
			}
			snapshots := client.Resource(schema.GroupVersionResource{
				Group: "storage.deckhouse.io", Version: "v1alpha1", Resource: "lvmlogicalvolumesnapshots",
			})
			ctx := t.Context()
			// A legacy object predates the name rule. Its finalizer must still be removable in EE.
			legacy := newLLVS("pvmove-legacy", nil)
			legacy.SetFinalizers([]string{"storage.deckhouse.io/test"})
			legacy, err = snapshots.Create(ctx, legacy, metav1.CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}

			admin, err := kubernetes.NewForConfig(env.Config)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, policy, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := admin.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, binding, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			dryRun := metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}
			err = wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 20*time.Second, true, func(ctx context.Context) (bool, error) {
				_, err := snapshots.Create(ctx, newLLVS("snapshot-readiness-check", nil), dryRun)
				if err == nil {
					return false, nil
				}
				expectDenial(t, err, tt.probeDenial)
				return true, nil
			})
			if err != nil {
				t.Fatalf("waiting for policy binding: %v", err)
			}

			if tt.edition == "CE" {
				actualName := "snap-on-node"
				_, err := snapshots.Create(ctx, newLLVS("snap-1", &actualName), dryRun)
				expectDenial(t, err, editionDenial)
				legacy.SetFinalizers(nil)
				_, err = snapshots.Update(ctx, legacy, metav1.UpdateOptions{})
				expectDenial(t, err, editionDenial)
				expectDenial(t, snapshots.Delete(ctx, legacy.GetName(), metav1.DeleteOptions{}), editionDenial)
				return
			}

			testLLVSCreateNames(t, snapshots, dryRun)
			legacy.SetFinalizers(nil)
			if _, err := snapshots.Update(ctx, legacy, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("UPDATE removing a legacy object's finalizer: %v", err)
			}
			if err := snapshots.Delete(ctx, legacy.GetName(), metav1.DeleteOptions{}); err != nil {
				t.Fatalf("DELETE of a legacy object: %v", err)
			}
		})
	}
}

func testLLVSCreateNames(t *testing.T, snapshots dynamic.ResourceInterface, options metav1.CreateOptions) {
	t.Helper()
	actualName, empty := "snap-on-node", ""
	for _, tt := range []struct {
		name, objectName string
		actualName       *string
		wantDenial       string
	}{
		{name: "plain name", objectName: "snap-1"},
		{name: "snapshot inside the name", objectName: "my-snapshot"},
		{name: "snapshot prefix", objectName: "snapshot-1", wantDenial: prefixDenial("snapshot")},
		{name: "pvmove prefix", objectName: "pvmove-1", wantDenial: prefixDenial("pvmove")},
		{name: "snapshot prefix with an actual name", objectName: "snapshot-1", actualName: &actualName},
		{name: "pvmove prefix with an actual name", objectName: "pvmove-1", actualName: &actualName},
		{name: "127 characters", objectName: strings.Repeat("s", 127)},
		{name: "128 characters", objectName: strings.Repeat("s", 128), wantDenial: lengthDenial},
		{name: "128 characters with an actual name", objectName: strings.Repeat("s", 128), actualName: &actualName},
		{name: "explicit empty actual name", objectName: "snapshot-1", actualName: &empty, wantDenial: prefixDenial("snapshot")},
		{name: "length takes precedence over prefix", objectName: "snapshot" + strings.Repeat("s", 120), wantDenial: lengthDenial},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := snapshots.Create(t.Context(), newLLVS(tt.objectName, tt.actualName), options)
			if tt.wantDenial != "" {
				expectDenial(t, err, tt.wantDenial)
			} else if err != nil {
				t.Fatalf("CREATE denied: %v", err)
			}
		})
	}
}

func newLLVS(name string, actualName *string) *unstructured.Unstructured {
	spec := map[string]any{"lvmLogicalVolumeName": "source"}
	if actualName != nil {
		spec["actualSnapshotNameOnTheNode"] = *actualName
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "storage.deckhouse.io/v1alpha1",
		"kind":       "LVMLogicalVolumeSnapshot",
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
}

func expectDenial(t *testing.T, err error, message string) {
	t.Helper()
	if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), message) {
		t.Fatalf("expected admission denial %q, got %v", message, err)
	}
}

func renderLLVSAdmission(t *testing.T, valuesSchema string) (*admissionv1.ValidatingAdmissionPolicy, *admissionv1.ValidatingAdmissionPolicyBinding) {
	t.Helper()
	raw, err := os.ReadFile(valuesSchema)
	if err != nil {
		t.Fatal(err)
	}
	// Deckhouse passes the defaults from the edition-specific OpenAPI schema to Helm.
	var schemaDefaults struct {
		Properties struct {
			Internal struct {
				Properties struct {
					SnapshotsEnabled struct {
						Default *bool `json:"default"`
					} `json:"snapshotsEnabled"`
				} `json:"properties"`
			} `json:"internal"`
		} `json:"properties"`
	}
	if err := yaml.Unmarshal(raw, &schemaDefaults); err != nil {
		t.Fatal(err)
	}
	enabled := schemaDefaults.Properties.Internal.Properties.SnapshotsEnabled.Default
	if enabled == nil {
		t.Fatalf("%s does not set the snapshot feature default", valuesSchema)
	}

	c, err := loader.LoadDir("..")
	if err != nil {
		t.Fatal(err)
	}
	c.Templates = slices.DeleteFunc(c.Templates, func(file *chart.File) bool {
		return file.Name != llvsManifest && !strings.HasPrefix(file.Name, "templates/_")
	})
	values := map[string]any{"sdsNodeConfigurator": map[string]any{"internal": map[string]any{"snapshotsEnabled": *enabled}}}
	renderValues, err := chartutil.ToRenderValues(c, values, chartutil.ReleaseOptions{
		Name: c.Name(), Namespace: "d8-sds-node-configurator", IsInstall: true,
	}, chartutil.DefaultCapabilities)
	if err != nil {
		t.Fatal(err)
	}
	rendered, err := engine.Render(c, renderValues)
	if err != nil {
		t.Fatal(err)
	}
	var policy admissionv1.ValidatingAdmissionPolicy
	var binding admissionv1.ValidatingAdmissionPolicyBinding
	for _, manifest := range releaseutil.SplitManifests(rendered[c.Name()+"/"+llvsManifest]) {
		var metadata metav1.TypeMeta
		if err := yaml.Unmarshal([]byte(manifest), &metadata); err != nil {
			t.Fatal(err)
		}
		switch metadata.Kind {
		case "ValidatingAdmissionPolicy":
			if policy.Name != "" {
				t.Fatal("more than one snapshot policy")
			}
			if err := yaml.Unmarshal([]byte(manifest), &policy); err != nil {
				t.Fatal(err)
			}
		case "ValidatingAdmissionPolicyBinding":
			if binding.Name != "" {
				t.Fatal("more than one snapshot policy binding")
			}
			if err := yaml.Unmarshal([]byte(manifest), &binding); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected manifest kind %q", metadata.Kind)
		}
	}
	if policy.Name == "" || binding.Name == "" {
		t.Fatalf("rendered snapshot policy name = %q, binding name = %q", policy.Name, binding.Name)
	}
	return &policy, &binding
}
