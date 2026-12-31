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
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

func TestPoolTablePublication(t *testing.T) {
	// A pool LVM reports suspended is not measured; one none of whose
	// devices is active is inactive.
	for _, shape := range []string{"suspended", "inactive"} {
		t.Run(shape, func(t *testing.T) {
			p, cl, pass, lvs := newPublication(t)
			ctx := context.Background()
			require.NoError(t, publishAll(ctx, p, pass))
			group := &v1alpha1.LVMVolumeGroup{}
			require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
			require.True(t, group.Status.ThinPools[0].Ready)
			occupancy := group.Status.ThinPools[0].MetadataUsedSize
			require.NotNil(t, occupancy, "start with a published measurement")
			volume := &v1alpha1.LVMLogicalVolume{}
			require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, volume))
			require.NotNil(t, volume.Status.UsedSize, "start with a measured volume")

			lvs[0].LVAttr = "twi-sotz--"
			if shape == "inactive" {
				lvs[0].LVAttr, lvs[0].DataPercent, lvs[0].MetadataPercent = "twi---tz--", "", ""
			}
			p.Source.Cache.StoreLVs(lvs, bytes.Buffer{})
			p.Source.Cache.StoreManagedVGs(slices.Values([]string{"one"}))
			sampler := &thinpoolusage.Sampler{Provider: test_utils.LVSMeasurement{LVs: p.Source.Cache.ExistingLVs}, Store: p.Source.Figures, Clock: clock.RealClock{}}
			require.NoError(t, sampler.Measure(ctx))
			require.Len(t, p.Source.Figures.Latest().Pools, 1, "the test must sample the pool")
			require.NoError(t, publishAll(ctx, p, p.Source.Figures.Latest()))

			require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "group"}, group))
			status := group.Status.ThinPools[0]
			if shape == "inactive" {
				require.True(t, status.Ready, "inactivity alone is not a measurement failure")
				require.NotContains(t, status.Message, "Pool measurement unavailable")
			} else {
				require.False(t, status.Ready, "a suspended pool is not measured")
				require.Contains(t, status.Message, "Pool measurement unavailable")
				require.Contains(t, status.Message, "suspended")
			}
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, status.MetadataVerdict)
			require.NotNil(t, status.MetadataUsedSize)
			require.Zero(t, occupancy.Cmp(*status.MetadataUsedSize), "keep the previous occupancy, not a measured zero")
			require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "snapshot"}, volume))
			require.Nil(t, volume.Status.UsedSize, "the unmeasured or inactive pool has no current volume measurement")
		})
	}
}
