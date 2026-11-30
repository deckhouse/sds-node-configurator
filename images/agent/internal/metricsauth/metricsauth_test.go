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

package metricsauth

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-logr/logr"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

var target = Target{Namespace: "d8-sds-node-configurator", DaemonSet: "sds-node-configurator"}

type fixture struct {
	cs      *fake.Clientset
	allowed bool
	sars    []authorizationv1.SubjectAccessReviewSpec
}

func newFixture(allowed bool) *fixture {
	f := &fixture{cs: fake.NewClientset(), allowed: allowed}
	f.cs.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		tr.Status = authenticationv1.TokenReviewStatus{
			Authenticated: tr.Spec.Token == "good",
			User:          authenticationv1.UserInfo{Username: "system:serviceaccount:d8-monitoring:prometheus"},
		}
		return true, tr, nil
	})
	f.cs.PrependReactor("create", "subjectaccessreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		sar := action.(k8stesting.CreateAction).GetObject().(*authorizationv1.SubjectAccessReview)
		f.sars = append(f.sars, sar.Spec)
		sar.Status.Allowed = f.allowed
		return true, sar, nil
	})
	return f
}

func serve(t *testing.T, f *fixture, header string) int {
	t.Helper()
	h, err := NewFilter(f.cs, target)(logr.Discard(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	if header != "" {
		req.Header.Set("Authorization", header)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

func TestRejectsRequestWithoutToken(t *testing.T) {
	if code := serve(t, newFixture(true), ""); code != http.StatusUnauthorized {
		t.Fatalf("code = %d, want 401", code)
	}
}

func TestRejectsUnauthenticatedToken(t *testing.T) {
	if code := serve(t, newFixture(true), "Bearer bad"); code != http.StatusUnauthorized {
		t.Fatalf("code = %d, want 401", code)
	}
}

func TestRejectsCallerWithoutAccess(t *testing.T) {
	if code := serve(t, newFixture(false), "Bearer good"); code != http.StatusForbidden {
		t.Fatalf("code = %d, want 403", code)
	}
}

func TestAllowsCallerWithAccessToTheDaemonSetMetrics(t *testing.T) {
	f := newFixture(true)
	if code := serve(t, f, "Bearer good"); code != http.StatusOK {
		t.Fatalf("code = %d, want 200", code)
	}
	if len(f.sars) != 1 {
		t.Fatalf("subject access reviews = %d, want 1", len(f.sars))
	}
	want := authorizationv1.ResourceAttributes{
		Namespace:   "d8-sds-node-configurator",
		Verb:        "get",
		Group:       "apps",
		Version:     "v1",
		Resource:    "daemonsets",
		Subresource: "prometheus-metrics",
		Name:        "sds-node-configurator",
	}
	if got := f.sars[0].ResourceAttributes; got == nil || *got != want {
		t.Fatalf("resource attributes = %+v, want %+v", got, want)
	}
}

func TestApplyLeavesPlainServingWithoutTarget(t *testing.T) {
	opts := Apply(metricsserver.Options{BindAddress: "127.0.0.1:8080"}, Target{Namespace: "d8-sds-node-configurator"})
	if opts.SecureServing || opts.FilterProvider != nil {
		t.Fatalf("options = %+v, want plain serving", opts)
	}
}

func TestApplyServesTLSBehindTheFilter(t *testing.T) {
	opts := Apply(metricsserver.Options{BindAddress: ":4202"}, target)
	if !opts.SecureServing || opts.FilterProvider == nil || opts.BindAddress != ":4202" {
		t.Fatalf("options = %+v, want TLS with a filter on :4202", opts)
	}
}

func TestTargetFromEnv(t *testing.T) {
	t.Setenv(NamespaceEnvName, "d8-sds-node-configurator")
	t.Setenv(DaemonSetEnvName, "sds-node-configurator")
	if got := TargetFromEnv(); got != target {
		t.Fatalf("target = %+v, want %+v", got, target)
	}
}
