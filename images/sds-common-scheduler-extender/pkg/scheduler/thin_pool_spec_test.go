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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
)

// thinLVG has the thin pool tp0 on the node; inSpec tells whether the spec lists it.
func thinLVG(name, nodeName string, inSpec bool, available int64) *snc.LVMVolumeGroup {
	lvg := readyLVGOnNodeWithThinPoolSpace(name, nodeName, hundredGiB-available, available)
	if !inSpec {
		lvg.Spec.ThinPools = []snc.LVMVolumeGroupThinPoolSpec{{Name: "another"}}
	}
	return lvg
}

func filterThinPod(t *testing.T, objects ...client.Object) (*scheduler, *corev1.Pod, ExtenderFilterResult) {
	t.Helper()
	return filterThinPodWithPVCs(t, []string{"pvc"}, objects...)
}

func filterThinPodWithPVCs(t *testing.T, pvcs []string, objects ...client.Object) (*scheduler, *corev1.Pod, ExtenderFilterResult) {
	t.Helper()
	sc := testLocalThinSC("thin-sc", "lvg-a", "tp0")
	sc.Parameters[consts.LVMVolumeGroupsParamKey] += "- name: lvg-b\n  thin:\n    poolName: tp0\n"
	for _, name := range []string{"node-a", "node-b"} {
		node := testNode(name, false)
		node.Labels["topology.sds-local-volume-csi/node"] = name
		objects = append(objects, node)
	}
	s := newTestScheduler(newFakeClient(append(objects, sc)...), newTestCache())
	s.targetProvisioners = []string{consts.SdsLocalVolumeProvisioner}
	pod := podWithPVCs("", pvcs...)
	nodeNames := []string{"node-a", "node-b"}
	return s, pod, callFilter(t, s, ExtenderArgs{Pod: pod, NodeNames: &nodeNames})
}

func TestFilter_NewVolumeAvoidsAThinPoolOutsideTheSpec(t *testing.T) {
	s, _, got := filterThinPod(t,
		thinLVG("lvg-a", "node-a", false, 90*oneGiB),
		thinLVG("lvg-b", "node-b", true, 50*oneGiB),
		testPendingPVC("pvc", "default", "thin-sc"))

	assert.Equal(t, []string{"node-b"}, *got.NodeNames)
	assert.Contains(t, got.FailedNodes["node-a"], "outside spec.thinPools of their LVMVolumeGroup: lvg-a/tp0")
	assert.Zero(t, s.cache.GetReservedSpace(cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}))
	assert.Equal(t, oneGiB, s.cache.GetReservedSpace(cache.StoragePoolKey{LVGName: "lvg-b", ThinPoolName: "tp0"}))
}

func TestFilter_NoNodeWithTheThinPoolInTheSpec(t *testing.T) {
	_, _, got := filterThinPod(t,
		thinLVG("lvg-a", "node-a", false, 90*oneGiB),
		thinLVG("lvg-b", "node-b", false, 90*oneGiB),
		testPendingPVC("pvc", "default", "thin-sc"))

	assert.Empty(t, *got.NodeNames)
	for node, pool := range map[string]string{"node-a": "lvg-a/tp0", "node-b": "lvg-b/tp0"} {
		assert.Contains(t, got.FailedNodes[node], pool)
		assert.Contains(t, got.FailedNodes[node], "spec.thinPools")
	}
}

// The volume is in the pool already, an expansion included.
func TestFilter_BoundVolumeStaysInAThinPoolOutsideTheSpec(t *testing.T) {
	for name, size := range map[string]string{"mounted": "1Gi", "expanded": "2Gi"} {
		t.Run(name, func(t *testing.T) {
			pvc := testBoundPVC("pvc", "default", "thin-sc", "pv")
			pvc.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse(size)
			pv := testPV("pv", "pv")
			pv.Spec.CSI.Driver = consts.SdsLocalVolumeProvisioner

			_, _, got := filterThinPod(t,
				thinLVG("lvg-a", "node-a", false, 90*oneGiB),
				thinLVG("lvg-b", "node-b", true, 50*oneGiB),
				pvc, pv)
			assert.Contains(t, *got.NodeNames, "node-a", "failed nodes: %v", got.FailedNodes)
		})
	}
}

// Both groups are on one node. The driver takes the one whose pool is in the spec, so
// that is the one to count the space in, to reserve and to score.
func TestFilterAndPrioritize_AnotherLVGOfTheNodeIsUsed(t *testing.T) {
	s, pod, got := filterThinPod(t,
		thinLVG("lvg-a", "node-a", false, 90*oneGiB),
		thinLVG("lvg-b", "node-a", true, 21*oneGiB),
		testPendingPVC("pvc", "default", "thin-sc"))
	require.Equal(t, []string{"node-a"}, *got.NodeNames)

	scores := callPrioritize(t, s, ExtenderArgs{Pod: pod, NodeNames: got.NodeNames})
	require.Len(t, scores, 1)
	assert.Equal(t, getNodeScore(20, 1), scores[0].Score)
	assert.Zero(t, s.cache.GetReservedSpace(cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}))
	assert.Equal(t, oneGiB, s.cache.GetReservedSpace(cache.StoragePoolKey{LVGName: "lvg-b", ThinPoolName: "tp0"}))
}
