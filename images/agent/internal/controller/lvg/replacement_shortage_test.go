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

package lvg

import (
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

func TestReviewReplacementRetiresOlderUIDShortage(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	old := dataShortageFixture(t, cl)
	old.Generation = 100
	p.Source.SetDataShortage(old, old.Spec.ThinPools[0], *p.Source.Cache.FindVG("one"), resource.MustParse("2Ti"), "old object shortage")
	replacement := old.DeepCopy()
	replacement.UID = "replacement"
	replacement.Generation = 1
	replacement.Spec.ThinPools[0].Size = "1Ti"
	lvs, _ := p.Source.Cache.PoolSnapshot()
	p.Source.clearObsoleteDataShortages(replacement, lvs)
	// A subsequent reconcile retiring its own request does not match the old spec.
	p.Source.SetDataShortage(replacement, replacement.Spec.ThinPools[0], *p.Source.Cache.FindVG("one"), resource.MustParse("1Ti"), "")
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	require.Empty(t, p.Source.options(pass, p.Log).DataShortages[key], "a reconciler must retire a replaced object's record; generations from different UIDs cannot be compared")
}
