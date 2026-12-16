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

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
)

// laggingLVGCache stands for the informer cache of a manager client one event
// behind the server: reads of the LVMVolumeGroup return it as it was when the
// snapshot was taken, writes go to the server.
type laggingLVGCache struct {
	client.Client
	stale *v1alpha1.LVMVolumeGroup
}

func (c laggingLVGCache) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	*obj.(*v1alpha1.LVMVolumeGroup) = *c.stale.DeepCopy()
	return nil
}

// The agent has just reported a failure the cache has not seen yet. A verdict
// drawn from the cache still finds every stage True, sees nothing to change and
// writes nothing: the group stays Ready over a failed configuration until some
// other event happens to come.
func TestTheReadyVerdictIsDrawnFromTheServerNotFromALaggingCache(t *testing.T) {
	ctx := context.Background()

	prepare := func(t *testing.T) (client.Client, laggingLVGCache, *v1alpha1.LVMVolumeGroup) {
		t.Helper()
		writes := 0
		lvg := lvgWith()
		api := newVerdictTestClient(t, &writes, lvg)
		_, err := updateLVGReadyConditionAndPhase(ctx, api, api, nil, lvg)
		require.NoError(t, err)
		require.Equal(t, v1alpha1.PhaseReady, lvg.Status.Phase)

		cache := laggingLVGCache{Client: api, stale: lvg.DeepCopy()}
		require.NoError(t, updateLVGConditionIfNeeded(ctx, api, api, logger.NewNop(), lvg,
			metav1.ConditionFalse, internal.TypeVGConfigurationApplied, "VGCreationFailed", "vgcreate failed"))
		return api, cache, lvg
	}

	phaseOnServer := func(t *testing.T, api client.Client) string {
		t.Helper()
		got := &v1alpha1.LVMVolumeGroup{}
		require.NoError(t, api.Get(ctx, client.ObjectKey{Name: "test-lvg"}, got))
		return got.Status.Phase
	}

	t.Run("the fixture loses the verdict when it is read from the cache", func(t *testing.T) {
		api, cache, lvg := prepare(t)
		_, err := updateLVGReadyConditionAndPhase(ctx, cache, cache, nil, lvg)
		require.NoError(t, err)
		assert.Equal(t, v1alpha1.PhaseReady, phaseOnServer(t, api))
	})

	t.Run("the verdict read from the server reaches it", func(t *testing.T) {
		api, cache, lvg := prepare(t)
		verdict, err := updateLVGReadyConditionAndPhase(ctx, cache, api, nil, lvg)
		require.NoError(t, err)
		assert.Equal(t, v1alpha1.PhaseNotReady, verdict.phase)
		assert.Equal(t, v1alpha1.PhaseNotReady, phaseOnServer(t, api))
	})
}
