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

// Package integration holds the tests that need a real API server: what only the
// API server enforces or applies, such as the CRD schema of the module, its
// validation rules and its defaults. The tests start one with envtest, install
// every CRD of the module from crds/ and crds/filter/ and talk to it without a
// cache.
//
// The test files build only with the tag `integration`, and the suite fails
// rather than skips when KUBEBUILDER_ASSETS does not point at the envtest
// binaries. From the repository root:
//
//	KUBEBUILDER_ASSETS="$(bash hack/envtest-assets.sh)"
//	export KUBEBUILDER_ASSETS
//	(cd images/agent && go test -tags integration -count=1 ./test/integration/...)
//
// This file carries no build tag on purpose: without it, `go test` run in this
// directory with any other tag finds no Go files at all and fails, while with it
// the package simply has no tests.
package integration
