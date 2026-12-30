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
	"reflect"
	"slices"
	"strings"
	"testing"

	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

func TestAgentNodeSelector(t *testing.T) {
	const manifest = "templates/agent/daemonset.yaml"
	c, err := loader.LoadDir("..")
	if err != nil {
		t.Fatal(err)
	}
	c.Templates = slices.DeleteFunc(c.Templates, func(file *chart.File) bool {
		return file.Name != manifest && !strings.HasPrefix(file.Name, "templates/_")
	})
	match := func(key, value string) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{Key: key, Operator: corev1.NodeSelectorOpIn, Values: []string{value}}
	}
	consumers := []corev1.NodeSelectorTerm{
		{MatchExpressions: []corev1.NodeSelectorRequirement{match("storage.deckhouse.io/sds-replicated-volume-node", "")}},
		{MatchExpressions: []corev1.NodeSelectorRequirement{match("storage.deckhouse.io/sds-local-volume-node", "")}},
		{MatchExpressions: []corev1.NodeSelectorRequirement{match("storage.deckhouse.io/sds-elastic-node", "")}},
	}
	for _, tt := range []struct {
		name     string
		selector map[string]any
		extra    []corev1.NodeSelectorRequirement
		disabled bool
	}{
		{name: "unset"},
		{name: "empty", selector: map[string]any{}},
		{name: "one label", selector: map[string]any{"kubernetes.io/os": "linux"},
			extra: []corev1.NodeSelectorRequirement{match("kubernetes.io/os", "linux")}},
		{name: "all labels in one term", selector: map[string]any{"zone": "01", "storage.example.com/nvme": "true"},
			extra: []corev1.NodeSelectorRequirement{match("storage.example.com/nvme", "true"), match("zone", "01")}},
		{name: "empty value", selector: map[string]any{"01": ""},
			extra: []corev1.NodeSelectorRequirement{match("01", "")}},
		{name: "disabled", selector: map[string]any{"storage": ""}, disabled: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			settings := map[string]any{"fileDevicesOnDemand": map[string]any{}, "disableDs": tt.disabled}
			if tt.selector != nil {
				settings["dataNodes"] = map[string]any{"nodeSelector": tt.selector}
			}
			values := map[string]any{
				"sdsNodeConfigurator": settings,
				"global": map[string]any{
					"discovery": map[string]any{"apiVersions": []any{}},
					"modules":   map[string]any{"placement": map[string]any{}},
					"modulesImages": map[string]any{
						"registry": map[string]any{"base": "registry.example.com"},
						"digests": map[string]any{"sdsNodeConfigurator": map[string]any{
							"agent": "sha256:abc", "sdsUtilsInstaller": "sha256:def",
						}},
					},
				},
			}
			input, err := chartutil.ToRenderValues(c, values, chartutil.ReleaseOptions{Name: c.Name()}, chartutil.DefaultCapabilities)
			if err != nil {
				t.Fatal(err)
			}
			rendered, err := engine.Render(c, input)
			if err != nil {
				t.Fatal(err)
			}
			raw := rendered[c.Name()+"/"+manifest]
			if tt.disabled {
				if strings.TrimSpace(raw) != "" {
					t.Fatalf("disableDs rendered %s", raw)
				}
				return
			}
			var ds appsv1.DaemonSet
			if err := yaml.UnmarshalStrict([]byte(raw), &ds); err != nil {
				t.Fatal(err)
			}
			pod := ds.Spec.Template.Spec
			if ds.Kind != "DaemonSet" || len(pod.NodeSelector) != 0 || pod.Affinity == nil || pod.Affinity.NodeAffinity == nil {
				t.Fatalf("unexpected agent placement: selector=%v affinity=%v", pod.NodeSelector, pod.Affinity)
			}
			want := &corev1.NodeSelector{NodeSelectorTerms: slices.Clone(consumers)}
			if tt.extra != nil {
				want.NodeSelectorTerms = append(want.NodeSelectorTerms, corev1.NodeSelectorTerm{MatchExpressions: tt.extra})
			}
			if got := pod.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution; !reflect.DeepEqual(got, want) {
				t.Fatalf("required node affinity = %v, want %v", got, want)
			}
		})
	}
}
