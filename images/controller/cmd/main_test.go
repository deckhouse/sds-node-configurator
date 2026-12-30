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

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admission/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/webhooks/handlers"
)

type webhookManager struct {
	manager.Manager
	cached client.Client
	config *rest.Config
}

func (m webhookManager) GetClient() client.Client   { return m.cached }
func (m webhookManager) GetConfig() *rest.Config    { return m.config }
func (m webhookManager) GetScheme() *runtime.Scheme { return m.cached.Scheme() }

func TestLVGWebhookRejectsDuplicateBeforeCacheCatchesUp(t *testing.T) {
	const spec = `{"local":{"nodeName":"worker"},"actualVGNameOnTheNode":"data"}`
	const path = "/apis/storage.deckhouse.io/v1alpha1"
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api", "/apis":
			_, _ = io.WriteString(w, `{}`)
		case path:
			_, _ = io.WriteString(w, `{"groupVersion":"storage.deckhouse.io/v1alpha1","resources":[{"name":"lvmvolumegroups","kind":"LVMVolumeGroup"}]}`)
		case path + "/lvmvolumegroups":
			_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"first"},"spec":`+spec+`}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer api.Close()
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	mgr := webhookManager{cached: fake.NewClientBuilder().WithScheme(scheme).Build(), config: &rest.Config{Host: api.URL}}
	cl, err := newWebhookClient(mgr)
	require.NoError(t, err)
	routes, err := handlers.Handlers(logger.NewNop(), cl, "")
	require.NoError(t, err)

	body := `{"apiVersion":"admission.k8s.io/v1","kind":"AdmissionReview","request":{
		"uid":"create-second","operation":"CREATE","object":{"apiVersion":"storage.deckhouse.io/v1alpha1",
		"kind":"LVMVolumeGroup","metadata":{"name":"second"},"spec":` + spec + `}}}`
	req := httptest.NewRequest(http.MethodPost, "/lvg-validate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes[req.URL.Path].ServeHTTP(rec, req)
	var review admissionv1.AdmissionReview
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &review))
	require.NotNil(t, review.Response)
	require.False(t, review.Response.Allowed)
	require.NotNil(t, review.Response.Result)
	require.Contains(t, review.Response.Result.Message, "already described by the LVMVolumeGroup first")
}
