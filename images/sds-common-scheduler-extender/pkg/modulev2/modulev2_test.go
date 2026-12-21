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

package modulev2

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	d8commonapi "github.com/deckhouse/sds-common-lib/api/v1alpha1"
)

func TestReadNewControlPlane(t *testing.T) {
	module := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "deckhouse.io/v1beta1", "kind": "Module",
		"metadata": map[string]interface{}{"name": "sds-replicated-volume"},
		"spec":     map[string]interface{}{"settings": map[string]interface{}{"newControlPlane": true}},
	}}
	moduleConfig := &d8commonapi.ModuleConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "sds-replicated-volume"},
		Spec: d8commonapi.ModuleConfigSpec{
			Settings: d8commonapi.SettingsValues{"newControlPlane": true},
		},
	}
	scheme := runtime.NewScheme()
	if err := d8commonapi.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		v2   bool
	}{
		{"module v2", true},
		{"module v1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(module, moduleConfig).Build()
			got, err := ReadNewControlPlane(context.Background(), cl, tc.v2, "sds-replicated-volume")
			if err != nil || !got {
				t.Fatalf("ReadNewControlPlane() = %v, %v; want true, nil", got, err)
			}
		})
	}

	moduleConfig.Spec.Settings["newControlPlane"] = "true"
	cl := clientfake.NewClientBuilder().WithScheme(scheme).WithObjects(moduleConfig).Build()
	got, err := ReadNewControlPlane(context.Background(), cl, false, "sds-replicated-volume")
	if err != nil || got {
		t.Fatalf("legacy non-bool setting = %v, %v; want false, nil", got, err)
	}
}
