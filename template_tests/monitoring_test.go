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
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"helm.sh/helm/v3/pkg/chart"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	"sigs.k8s.io/yaml"
)

func TestThinPoolDashboardDelivery(t *testing.T) {
	const manifest = "templates/monitoring.yaml"
	const name = "d8-sds-node-configurator-storage-thin-pool-capacity"
	c, err := loader.LoadDir("..")
	if err != nil {
		t.Fatal(err)
	}
	c.Templates = slices.DeleteFunc(c.Templates, func(file *chart.File) bool {
		return file.Name != manifest
	})
	for _, tt := range []struct {
		name    string
		modules []string
		kinds   []string
	}{
		{name: "rules only", modules: []string{"operator-prometheus-crd"}},
		{name: "prometheus", modules: []string{"operator-prometheus-crd", "prometheus"}, kinds: []string{"GrafanaDashboardDefinition"}},
		{name: "observability", modules: []string{"operator-prometheus-crd", "prometheus", "observability"}, kinds: []string{"GrafanaDashboardDefinition", "ClusterObservabilityDashboard"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			values := map[string]any{"global": map[string]any{
				"enabledModules": tt.modules,
				"discovery":      map[string]any{"apiVersions": []string{}},
			}}
			input, err := chartutil.ToRenderValues(c, values, chartutil.ReleaseOptions{Name: c.Name()}, chartutil.DefaultCapabilities)
			if err != nil {
				t.Fatal(err)
			}
			rendered, err := engine.Render(c, input)
			if err != nil {
				t.Fatal(err)
			}
			var kinds []string
			for _, doc := range strings.Split(rendered[c.Name()+"/"+manifest], "\n---\n") {
				var dashboard struct {
					Kind     string
					Metadata struct {
						Name        string
						Labels      map[string]string
						Annotations map[string]string
					}
					Spec struct {
						Folder     string
						Definition string
					}
				}
				if err := yaml.Unmarshal([]byte(doc), &dashboard); err != nil {
					t.Fatal(err)
				}
				if dashboard.Metadata.Name != name {
					continue
				}
				kinds = append(kinds, dashboard.Kind)
				var definition struct {
					UID    string
					Panels []json.RawMessage
				}
				if err := json.Unmarshal([]byte(dashboard.Spec.Definition), &definition); err != nil {
					t.Fatal(err)
				}
				if definition.UID != "sds-node-configurator-thin-pools" || len(definition.Panels) == 0 {
					t.Fatalf("unexpected dashboard definition: UID=%q, panels=%d", definition.UID, len(definition.Panels))
				}
				switch dashboard.Kind {
				case "GrafanaDashboardDefinition":
					_, skipConversion := dashboard.Metadata.Labels["observability.deckhouse.io/skip-dashboard-conversion"]
					if dashboard.Spec.Folder != "Storage" || !skipConversion {
						t.Fatalf("unexpected Grafana folder or conversion label: %q, %v", dashboard.Spec.Folder, skipConversion)
					}
				case "ClusterObservabilityDashboard":
					if dashboard.Metadata.Annotations["metadata.deckhouse.io/category"] != "Storage" ||
						dashboard.Metadata.Labels["observability.deckhouse.io/dashboard-origin"] != "module" {
						t.Fatalf("unexpected Observability labels or category: %v, %v", dashboard.Metadata.Labels, dashboard.Metadata.Annotations)
					}
				}
			}
			if !slices.Equal(kinds, tt.kinds) {
				t.Fatalf("rendered dashboard kinds %v, want %v", kinds, tt.kinds)
			}
		})
	}
}
