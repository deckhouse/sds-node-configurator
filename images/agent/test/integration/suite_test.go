//go:build integration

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

package integration

import (
	"os"
	"path/filepath"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

var (
	testEnv *envtest.Environment
	// k8sClient talks to the API server directly: there is no cache between a
	// write and the read that checks it.
	k8sClient client.Client
)

func TestIntegration(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Integration Suite")
}

var _ = BeforeSuite(func() {
	// Without the variable envtest looks for the binaries in a fixed directory and
	// fails with a message about a missing etcd, which does not say what to do.
	// Fail here with the name of the variable instead, and never skip: a skipped
	// suite looks green.
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		Fail(`KUBEBUILDER_ASSETS is not set; point it at the envtest binaries, ` +
			`from the repository root: KUBEBUILDER_ASSETS="$(bash hack/envtest-assets.sh)"; ` +
			`see "Integration tests against an API server" in DEVELOPMENT.md`)
	}

	// Every CRD of the module: envtest does not descend into subdirectories, and
	// BlockDeviceFilter lives in crds/filter.
	crds := filepath.Join("..", "..", "..", "..", "crds")
	crdDirs := []string{crds, filepath.Join(crds, "filter")}
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     crdDirs,
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := testEnv.Start()
	Expect(err).NotTo(HaveOccurred())

	// envtest silently skips a file that is not a CRD -- it has to, crds/ holds the
	// doc-ru-*.yaml translations too -- so a manifest it does not recognise would
	// go missing without an error. Count what it installed against the generated
	// manifests on disk.
	var manifests []string
	for _, dir := range crdDirs {
		found, err := filepath.Glob(filepath.Join(dir, "storage.deckhouse.io_*.yaml"))
		Expect(err).NotTo(HaveOccurred())
		manifests = append(manifests, found...)
	}
	Expect(manifests).NotTo(BeEmpty())
	Expect(testEnv.CRDs).To(HaveLen(len(manifests)),
		"envtest installed %d CRDs, the manifests are %v", len(testEnv.CRDs), manifests)

	scheme := runtime.NewScheme()
	Expect(v1alpha1.AddToScheme(scheme)).To(Succeed())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if testEnv != nil {
		Expect(testEnv.Stop()).To(Succeed())
	}
})
