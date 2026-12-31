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

# Checks the alerting rules of monitoring/prometheus-rules with promtool and runs
# the rule unit tests of testing/prometheus-rules.
#
# The rule files hold a bare list of groups, which helm_lib_prometheus_rules
# wraps into a PrometheusRule; promtool wants a top-level "groups:" key, so each
# file is wrapped the same way into a temporary directory first, with the scrape
# interval placeholders replaced by the default the library uses (30s). A test
# file names its rule files as rules/<base name>.
#
# Usage: hack/test-prometheus-rules.sh [path to promtool]
# The promtool of Prometheus 2.55.1, the version Deckhouse pins, is the one the
# tests are written for.

set -euo pipefail

promtool=${1:-promtool}
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/rules"

for rules in "$root"/monitoring/prometheus-rules/*.yaml; do
  {
    echo "groups:"
    sed -e 's/__SCRAPE_INTERVAL_X_4__/120s/g' -e 's/__SCRAPE_INTERVAL_X_3__/90s/g' \
      -e 's/__SCRAPE_INTERVAL_X_2__/60s/g' -e 's/__SCRAPE_INTERVAL__/30s/g' -e 's/^/  /' "$rules"
  } > "$work/rules/$(basename "$rules")"
done
cp "$root"/testing/prometheus-rules/*_test.yaml "$work/"

status=0
"$promtool" check rules "$work"/rules/*.yaml || status=1
(cd "$work" && "$promtool" test rules ./*_test.yaml) || status=1
exit $status
