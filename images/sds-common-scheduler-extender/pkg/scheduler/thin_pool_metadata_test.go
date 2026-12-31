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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

func lvgWithMetadataVerdict(name, node, verdict string) *snc.LVMVolumeGroup {
	lvg := thinLVG(name, node, true, 50*oneGiB)
	lvg.Spec.Local.NodeName = node
	lvg.Status.ThinPools[0].MetadataVerdict = verdict
	return lvg
}

func TestThinPoolMetadata_LocalFilterAndPrioritize(t *testing.T) {
	for _, tc := range []struct {
		name        string
		verdict     string
		schedulable bool
	}{
		{"normal", snc.ThinPoolMetadataVerdictNormal, true},
		{"unknown", snc.ThinPoolMetadataVerdictUnknown, true},
		{"older agent", "", true},
		{"critical", snc.ThinPoolMetadataVerdictCriticalNotExtendable, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			critical := snc.ThinPoolMetadataVerdictCriticalNotExtendable
			lvg := lvgWithMetadataVerdict("lvg-a", "node-a", tc.verdict)
			// A warning with high usage is not a verdict that the metadata cannot grow.
			if tc.verdict != "" {
				lvg.Status.ThinPools[0].Message = "metadata usage is 90%"
				used, size := resource.MustParse("90Mi"), resource.MustParse("100Mi")
				lvg.Status.ThinPools[0].MetadataUsedSize, lvg.Status.ThinPools[0].MetadataSize = &used, &size
			}
			s, pod, result := filterThinPod(t, lvg, lvgWithMetadataVerdict("lvg-b", "node-b", critical),
				testPendingPVC("pvc", "default", "thin-sc"))
			require.NotNil(t, result.NodeNames)
			assert.Contains(t, result.FailedNodes["node-b"], "thin pool tp0 in LVMVolumeGroup lvg-b on node node-b")
			assert.Contains(t, result.FailedNodes["node-b"], critical)
			assert.Contains(t, result.FailedNodes["node-b"], "free metadata space")
			assert.Zero(t, s.cache.GetReservedSpace(cache.StoragePoolKey{LVGName: "lvg-b", ThinPoolName: "tp0"}))

			pool := cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}
			wantScore := getNodeScore(0, 1)
			if tc.schedulable {
				assert.Equal(t, []string{"node-a"}, *result.NodeNames)
				assert.Equal(t, oneGiB, s.cache.GetReservedSpace(pool))
				wantScore = getNodeScore(49, 1)
			} else {
				assert.Empty(t, *result.NodeNames)
				assert.Contains(t, result.FailedNodes["node-a"], critical)
				assert.Empty(t, s.cache.GetAllReservations())
			}
			// Prioritize can see a verdict published after an earlier filter request.
			nodeNames := []string{"node-a"}
			scores := callPrioritize(t, s, ExtenderArgs{Pod: pod, NodeNames: &nodeNames, DryRun: true})
			assert.Equal(t, HostPriorityList{{Host: "node-a", Score: wantScore}}, scores)
		})
	}
}

func TestThinPoolMetadata_ExistingLocalVolume(t *testing.T) {
	critical := snc.ThinPoolMetadataVerdictCriticalNotExtendable
	s, pod, result := filterThinPod(t,
		lvgWithMetadataVerdict("lvg-a", "node-a", critical),
		lvgWithMetadataVerdict("lvg-b", "node-b", critical),
		testPendingPVC("pvc", "default", "thin-sc"), availablePV("pv", nil))

	require.Equal(t, []string{"node-a"}, *result.NodeNames)
	assert.Contains(t, result.FailedNodes["node-b"], critical)
	assert.Empty(t, s.cache.GetAllReservations())
	assert.Equal(t, HostPriorityList{{Host: "node-a", Score: getNodeScore(50, 1)}},
		callPrioritize(t, s, ExtenderArgs{Pod: pod, NodeNames: result.NodeNames}))
}

func TestThinPoolMetadata_ExpandingLocalVolume(t *testing.T) {
	critical := snc.ThinPoolMetadataVerdictCriticalNotExtendable
	pvc := testBoundPVC("pvc", "default", "thin-sc", "pv")
	pvc.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("2Gi")
	pv := testPV("pv", "pv")
	pv.Spec.CSI.Driver = consts.SdsLocalVolumeProvisioner
	lvg := lvgWithMetadataVerdict("lvg-a", "node-a", critical)
	s, pod, result := filterThinPod(t, lvg, pvc, pv)

	require.Equal(t, []string{"node-a"}, *result.NodeNames)
	assert.Equal(t, HostPriorityList{{Host: "node-a", Score: getNodeScore(49, 1)}},
		callPrioritize(t, s, ExtenderArgs{Pod: pod, NodeNames: result.NodeNames}))

	_, _, mixed := filterThinPodWithPVCs(t, []string{"pvc", "pvc-new"}, lvg, pvc, pv,
		testPendingPVC("pvc-new", "default", "thin-sc"))
	assert.Empty(t, *mixed.NodeNames)
	assert.Contains(t, mixed.FailedNodes["node-a"], critical)
}

func TestThinPoolMetadata_ReplicatedPod(t *testing.T) {
	for _, access := range []srv.ReplicatedStorageClassVolumeAccess{srv.VolumeAccessLocal, srv.VolumeAccessEventuallyLocal} {
		t.Run(string(access), func(t *testing.T) {
			critical := snc.ThinPoolMetadataVerdictCriticalNotExtendable
			rsp := testRSP("repl-pool", srv.ReplicatedStoragePoolTypeLVMThin, "lvg-a")
			rsp.Spec.LVMVolumeGroups[0].ThinPoolName = "tp0"
			cl := newFakeClient(testSC("repl-sc", consts.SdsReplicatedVolumeProvisioner),
				testRSC("repl-sc", access, rsp.Name), rsp, testNewControlPlaneMC(),
				testNode("node-a", true), lvgWithMetadataVerdict("lvg-a", "node-a", critical),
				testPendingPVC("new-pvc", "default", "repl-sc"),
				testBoundPVC("bound-pvc", "default", "repl-sc", "pv"), testPV("pv", "pv"),
				testRV("pv", []srv.DatameshMember{diskfulMember("node-a")}))
			s := newTestScheduler(cl, newTestCache())
			s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
			nodes := []string{"node-a"}

			pending := ExtenderArgs{Pod: podWithPVCs("", "new-pvc"), NodeNames: &nodes}
			result := callFilter(t, s, pending)
			assert.Empty(t, *result.NodeNames)
			assert.Contains(t, result.FailedNodes["node-a"], critical)
			assert.Equal(t, HostPriorityList{{Host: "node-a", Score: getNodeScore(0, 1)}}, callPrioritize(t, s, pending))

			bound := ExtenderArgs{Pod: podWithPVCs("", "bound-pvc"), NodeNames: &nodes}
			result = callFilter(t, s, bound)
			assert.Equal(t, nodes, *result.NodeNames)
			assert.Equal(t, HostPriorityList{{Host: "node-a", Score: 10}}, callPrioritize(t, s, bound))
		})
	}
}

func TestThinPoolMetadata_ReplicaFilterAndScoreAndActiveReservation(t *testing.T) {
	lvg := lvgWithMetadataVerdict("lvg-a", "node-a", snc.ThinPoolMetadataVerdictNormal)
	cl := newFakeClient(lvg, lvgWithMetadataVerdict("lvg-b", "node-b", snc.ThinPoolMetadataVerdictUnknown))
	c := newTestCache()
	s := newTestScheduler(cl, c)
	filterAndScore := func(body string) []ScoredLVMVolumeGroup {
		t.Helper()
		w := httptest.NewRecorder()
		s.filterAndScore(w, httptest.NewRequest(http.MethodPost, "/v1/lvg/filter-and-score", strings.NewReader(body)))
		require.Equal(t, http.StatusOK, w.Code)
		var resp FilterAndScoreResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		return resp.LVGS
	}
	poolA := cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}
	poolB := cache.StoragePoolKey{LVGName: "lvg-b", ThinPoolName: "tp0"}
	const both = `{"reservationID":"rv-1","reservationTTL":"30s","size":1073741824,"lvgs":[{"name":"lvg-a","thinPoolName":"tp0"},{"name":"lvg-b","thinPoolName":"tp0"}]}`
	const onlyA = `{"reservationID":"rv-2","reservationTTL":"30s","size":1073741824,"lvgs":[{"name":"lvg-a","thinPoolName":"tp0"}]}`
	require.Len(t, filterAndScore(both), 2)

	lvg.Status.ThinPools[0].MetadataVerdict = snc.ThinPoolMetadataVerdictCriticalNotExtendable
	require.NoError(t, cl.Update(context.Background(), lvg))
	// A replica already assigned to node-a, but still looking for a pool there.
	assert.Empty(t, filterAndScore(onlyA))
	assert.False(t, c.HasReservation("rv-2"))

	w := httptest.NewRecorder()
	const narrow = `{"reservationID":"rv-1","reservationTTL":"60s","lvg":{"name":"lvg-a","thinPoolName":"tp0"}}`
	s.narrowReservation(w, httptest.NewRequest(http.MethodPost, "/v1/lvg/narrow-reservation", strings.NewReader(narrow)))
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, oneGiB, c.GetReservedSpace(poolA))
	assert.Zero(t, c.GetReservedSpace(poolB))

	pools := filterAndScore(strings.Replace(both, "rv-1", "rv-3", 1))
	require.Len(t, pools, 1)
	assert.Equal(t, "lvg-b", pools[0].Name)
}
