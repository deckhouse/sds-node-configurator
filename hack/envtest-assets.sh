#!/bin/bash

# Copyright 2026 Flant JSC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Prints the absolute path of the directory with the envtest binaries
# (kube-apiserver, etcd, kubectl) that the integration tests take from
# KUBEBUILDER_ASSETS:
#
#   KUBEBUILDER_ASSETS="$(bash hack/envtest-assets.sh)"
#   export KUBEBUILDER_ASSETS
#
# Only the directory goes to stdout; everything else goes to stderr, and any
# failure exits non-zero. Keep the assignment and the export as two commands:
# in `export VAR="$(...)"` the status is that of export, so a failure here would
# be lost and show up later as a suite failing on an empty variable.
#
# This script is the only place that sets the versions:
# - Kubernetes 1.31.0, so that a CRD rule an older API server would reject fails
#   here rather than in a cluster. module.yaml states no Kubernetes version of its
#   own, and sds-replicated-volume, which reads this API, requires 1.31 or newer.
# - setup-envtest v0.24.1, the tool that downloads the binaries. It is installed
#   into a temporary directory, so nothing is left in GOBIN.
#
# The binaries are kept in the default directory of setup-envtest, or in
# ENVTEST_BIN_DIR when it is set (a relative one counts from the directory the
# script runs in), and are downloaded only on the first run.

set -euo pipefail

kubernetes_version=1.31.0
setup_envtest_version=v0.24.1

tools_dir=$(mktemp -d)
trap 'rm -rf "${tools_dir}"' EXIT

GOBIN="${tools_dir}" go install \
    "sigs.k8s.io/controller-runtime/tools/setup-envtest@${setup_envtest_version}" >&2

bin_dir_args=()
if [ -n "${ENVTEST_BIN_DIR:-}" ]; then
    bin_dir_args=(--bin-dir "${ENVTEST_BIN_DIR}")
fi

assets_dir=$("${tools_dir}/setup-envtest" use "${kubernetes_version}" \
    ${bin_dir_args[@]+"${bin_dir_args[@]}"} -p path)

if [ ! -x "${assets_dir}/kube-apiserver" ]; then
    echo "error: setup-envtest printed '${assets_dir}', which holds no kube-apiserver" >&2
    exit 1
fi

# setup-envtest prints the path as relative as ENVTEST_BIN_DIR was given, and the
# tests resolve KUBEBUILDER_ASSETS against their own package directory, not the
# one this script ran in. Print it absolute.
assets_dir=$(cd "${assets_dir}" && pwd -P)

echo "${assets_dir}"
