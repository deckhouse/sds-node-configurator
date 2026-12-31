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

package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/logger"
	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
)

// notReadyThinPoolLVG is a ready volume group whose thin pool tp0 the agent could not read: its
// figures are the last ones written, and they still show room.
func notReadyThinPoolLVG(name string) *snc.LVMVolumeGroup {
	lvg := readyLVGWithThinPool(name, tenGiB, hundredGiB)
	lvg.Status.ThinPools[0].Ready = false
	lvg.Status.ThinPools[0].Message = "unable to read the pool's kernel state"
	return lvg
}

func TestGetAvailableSpaceRefusesNotReadyThinPool(t *testing.T) {
	cl := newFakeClient(notReadyThinPoolLVG("lvg-a"))
	_, err := getAvailableSpace(context.Background(), cl, newTestCache(), cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"})
	require.EqualError(t, err, "thin pool tp0 in LVMVolumeGroup lvg-a is not ready: unable to read the pool's kernel state")

	// The thick space of the same volume group does not depend on the thin pool.
	_, err = getAvailableSpace(context.Background(), cl, newTestCache(), cache.StoragePoolKey{LVGName: "lvg-a"})
	require.NoError(t, err)
}

func TestFilterAndScoreSkipsNotReadyThinPool(t *testing.T) {
	c := newTestCache()
	s := newTestScheduler(newFakeClient(notReadyThinPoolLVG("lvg-a"), readyLVGWithThinPool("lvg-b", tenGiB, hundredGiB)), c)
	body := `{"reservationID":"rv-1","reservationTTL":"60s","size":1073741824,"lvgs":[{"name":"lvg-a","thinPoolName":"tp0"},{"name":"lvg-b","thinPoolName":"tp0"}]}`
	w := httptest.NewRecorder()
	s.filterAndScore(w, httptest.NewRequest(http.MethodPost, "/v1/lvg/filter-and-score", bytes.NewReader([]byte(body))))
	require.Equal(t, http.StatusOK, w.Code)
	var resp FilterAndScoreResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Len(t, resp.LVGS, 1)
	require.Equal(t, "lvg-b", resp.LVGS[0].Name)
	require.Zero(t, c.GetReservedSpaceExcept(cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}))
}

func TestPodClaimsNameNotReadyThinPool(t *testing.T) {
	log, _ := logger.NewLogger("0")
	cl := newFakeClient(notReadyThinPoolLVG("lvg-a"))
	ok, reason := checkPodClaims(context.Background(), log, cl, newTestCache(),
		[]poolClaim{{pvc: "pvc-1", key: cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}, size: oneGiB}}, nil)
	require.False(t, ok)
	require.Contains(t, reason, "thin pool tp0 in LVMVolumeGroup lvg-a is not ready: unable to read the pool's kernel state")
}
