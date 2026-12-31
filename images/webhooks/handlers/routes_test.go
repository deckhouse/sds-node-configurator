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
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/deckhouse/sds-common-lib/logger"
)

// newRoutesMux serves the routes of Handlers the way the controller's webhook
// server does: one handler per path. cl is the client Handlers hands to the
// validators that read the cluster.
func newRoutesMux(t *testing.T, cl client.Reader) *http.ServeMux {
	t.Helper()
	hs, err := Handlers(logger.NewNop(), cl, "")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	for path, h := range hs {
		mux.Handle(path, h)
	}
	return mux
}

func TestThinPoolAdmissionRoutes(t *testing.T) {
	mux := newRoutesMux(t, fake.NewClientBuilder().Build())
	for _, route := range []struct{ path, kind, resource string }{
		{"/lvg-thin-pools-validate", "LVMVolumeGroup", "lvmvolumegroups"},
		{"/lvgset-validate", "LVMVolumeGroupSet", "lvmvolumegroupsets"},
	} {
		t.Run(route.kind, func(t *testing.T) {
			for _, tt := range []struct {
				name, operation, pools, oldPools, oldStatus string
				allowed                                     bool
				// limitWarning is the allocationLimit warning the LVMVolumeGroup
				// route has to answer with; the set has none.
				limitWarning string
			}{
				{name: "create", operation: "CREATE", pools: `[{"name":"a","size":"1Ti","allocationLimit":"9999%"}]`, allowed: true},
				{name: "create_duplicate", operation: "CREATE", pools: `[{"name":"a"},{"name":"a"}]`},
				{name: "update", operation: "UPDATE", oldPools: `[{"name":"a","size":"1Ti"}]`, pools: `[{"name":"a","size":"2Ti"}]`, allowed: true},
				{name: "update_duplicate", operation: "UPDATE", oldPools: `[{"name":"a"}]`, pools: `[{"name":"a"},{"name":"a"}]`},
				{
					name: "update_limit_beyond_metadata", operation: "UPDATE",
					oldPools:     `[{"name":"a","size":"16192Gi","allocationLimit":"100%"}]`,
					oldStatus:    `{"thinPools":[{"name":"a","actualSize":"16192Gi","allocationLimit":"100%","chunkSize":"128Ki"}]}`,
					pools:        `[{"name":"a","size":"16192Gi","allocationLimit":"200%"}]`,
					allowed:      true,
					limitWarning: `thin pool "a": allocationLimit 200% exceeds what its fixed chunk size and the LVM metadata limit can cover; use a lower allocationLimit`,
				},
			} {
				t.Run(tt.name, func(t *testing.T) {
					object := func(pools, status string) json.RawMessage {
						spec := `{"thinPools":` + pools + `}`
						if route.kind == "LVMVolumeGroupSet" {
							spec = `{"lvmVolumeGroupTemplate":` + spec + `}`
							status = ""
						}
						if status != "" {
							status = `,"status":` + status
						}
						return json.RawMessage(`{"apiVersion":"storage.deckhouse.io/v1alpha1","kind":"` + route.kind + `","metadata":{"name":"test"},"spec":` + spec + status + `}`)
					}
					request := map[string]interface{}{
						"uid": "request-id", "operation": tt.operation,
						"kind":     map[string]string{"group": "storage.deckhouse.io", "version": "v1alpha1", "kind": route.kind},
						"resource": map[string]string{"group": "storage.deckhouse.io", "version": "v1alpha1", "resource": route.resource},
						"object":   object(tt.pools, ""),
					}
					if tt.oldPools != "" {
						request["oldObject"] = object(tt.oldPools, tt.oldStatus)
					}
					raw, err := json.Marshal(map[string]interface{}{"apiVersion": "admission.k8s.io/v1", "kind": "AdmissionReview", "request": request})
					if err != nil {
						t.Fatal(err)
					}
					response := httptest.NewRecorder()
					req := httptest.NewRequest(http.MethodPost, route.path, bytes.NewReader(raw))
					req.Header.Set("Content-Type", "application/json")
					mux.ServeHTTP(response, req)
					if response.Code != http.StatusOK {
						t.Fatalf("HTTP %d: %s", response.Code, response.Body.String())
					}
					var review struct {
						Response struct {
							UID      string
							Allowed  bool
							Warnings []string
							Status   *struct{ Message string }
						}
					}
					if err := json.Unmarshal(response.Body.Bytes(), &review); err != nil {
						t.Fatal(err)
					}
					var warnings []string
					if route.kind == "LVMVolumeGroup" && tt.limitWarning != "" {
						warnings = []string{tt.limitWarning}
					}
					if review.Response.UID != "request-id" || review.Response.Allowed != tt.allowed || !slices.Equal(review.Response.Warnings, warnings) {
						t.Fatalf("unexpected admission response: %s", response.Body.String())
					}
					if !tt.allowed && (review.Response.Status == nil || review.Response.Status.Message != `thin pool name "a" is duplicated`) {
						t.Fatalf("unexpected refusal: %s", response.Body.String())
					}
					if strings.Contains(response.Body.String(), "decode") || strings.Contains(response.Body.String(), "unmarshal") {
						t.Fatalf("old object decoding error: %s", response.Body.String())
					}
				})
			}
		})
	}
}

// /lvg-validate has to reach the unique-VG validator with the client Handlers
// was given: the client holds an LVMVolumeGroup for the Volume Group vg-data of
// worker-1, and creating another one for the same Volume Group must be refused
// with that validator's message. That refusal does not come when /lvg-validate
// is served by another handler or the validator reads another client.
func TestExistingWebhookRoutes(t *testing.T) {
	mux := newRoutesMux(t, newLVGFakeClient(t, nil, testLVG("vg-data-worker-1", "worker-1", "vg-data")))
	for _, route := range []struct {
		path, kind, resource, spec string
		wantRefusal                string
	}{
		{
			path: "/lvg-validate", kind: "LVMVolumeGroup", resource: "lvmvolumegroups",
			spec:        `,"spec":{"actualVGNameOnTheNode":"vg-data","local":{"nodeName":"worker-1"}}`,
			wantRefusal: "already described by the LVMVolumeGroup vg-data-worker-1",
		},
		{path: "/llvs-validate", kind: "LVMLogicalVolumeSnapshot", resource: "lvmlogicalvolumesnapshots"},
	} {
		t.Run(route.path, func(t *testing.T) {
			raw := `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{"uid":"compatibility","operation":"CREATE","kind":{"group":"storage.deckhouse.io","version":"v1alpha1","kind":"` + route.kind + `"},"resource":{"group":"storage.deckhouse.io","version":"v1alpha1","resource":"` + route.resource + `"},"object":{"apiVersion":"storage.deckhouse.io/v1alpha1","kind":"` + route.kind + `","metadata":{"name":"test"}` + route.spec + `}}}`
			response := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, route.path, strings.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			mux.ServeHTTP(response, req)
			if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"uid":"compatibility"`) {
				t.Fatalf("route: %d %s", response.Code, response.Body.String())
			}
			if route.wantRefusal == "" {
				return
			}
			var review struct {
				Response struct {
					Allowed bool
					Status  *struct{ Message string }
				}
			}
			if err := json.Unmarshal(response.Body.Bytes(), &review); err != nil {
				t.Fatal(err)
			}
			if review.Response.Allowed || review.Response.Status == nil || !strings.Contains(review.Response.Status.Message, route.wantRefusal) {
				t.Fatalf("unique VG validator did not refuse the second LVMVolumeGroup: %s", response.Body.String())
			}
		})
	}
}
