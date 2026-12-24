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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-helpers/storage/volume"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
)

// availablePV is a volume of node-a that no claim uses.
func availablePV(name string, change func(*corev1.PersistentVolume)) *corev1.PersistentVolume {
	pv := testPV(name, name)
	pv.Spec.CSI.Driver = consts.SdsLocalVolumeProvisioner
	pv.Spec.StorageClassName = "thin-sc"
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	pv.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
		MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "topology.sds-local-volume-csi/node", Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a"}}},
	}}}}
	pv.Status.Phase = corev1.VolumeAvailable
	if change != nil {
		change(pv)
	}
	return pv
}

// kube-scheduler binds a PVC to an existing PV after the filter only, so refusing the
// node would leave the Pod Pending for good. The pools are full and outside the spec:
// nothing but an existing volume can be used in them.
func TestFilter_ExistingVolumeInAFullThinPoolOutsideTheSpec(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pvcs         []string
		selectedNode string
		pvs          []client.Object
		want         []string
	}{
		{name: "available", pvs: []client.Object{availablePV("pv", nil)}, want: []string{"node-a"}},
		{name: "of another claim", pvs: []client.Object{availablePV("pv", func(pv *corev1.PersistentVolume) {
			pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "default", Name: "other"}
		})}},
		{name: "reserved for the claim", pvs: []client.Object{availablePV("pv", func(pv *corev1.PersistentVolume) {
			pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "default", Name: "pvc"}
		})}, want: []string{"node-a"}},
		{name: "bound to the claim, which does not know yet", pvs: []client.Object{availablePV("pv", func(pv *corev1.PersistentVolume) {
			pv.Spec.ClaimRef = &corev1.ObjectReference{Namespace: "default", Name: "pvc"}
			pv.Status.Phase = corev1.VolumeBound
		})}, want: []string{"node-a"}},
		{name: "released", pvs: []client.Object{availablePV("pv", func(pv *corev1.PersistentVolume) { pv.Status.Phase = corev1.VolumeReleased })}},
		{name: "of another class", pvs: []client.Object{availablePV("pv", func(pv *corev1.PersistentVolume) { pv.Spec.StorageClassName = "other" })}},
		{name: "too small", pvs: []client.Object{availablePV("pv", func(pv *corev1.PersistentVolume) {
			pv.Spec.Capacity[corev1.ResourceStorage] = resource.MustParse("512Mi")
		})}},
		{name: "the PVC is being provisioned", selectedNode: "node-a", pvs: []client.Object{availablePV("pv", nil)}},
		{name: "one volume for two PVCs", pvcs: []string{"pvc", "pvc-2"}, pvs: []client.Object{availablePV("pv", nil)}},
		{name: "two volumes for two PVCs", pvcs: []string{"pvc", "pvc-2"}, pvs: []client.Object{availablePV("pv", nil), availablePV("pv-2", nil)}, want: []string{"node-a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.pvcs == nil {
				tc.pvcs = []string{"pvc"}
			}
			objects := append([]client.Object{
				thinLVG("lvg-a", "node-a", false, 0),
				thinLVG("lvg-b", "node-b", false, 0),
			}, tc.pvs...)
			for _, name := range tc.pvcs {
				pvc := testPendingPVC(name, "default", "thin-sc")
				if tc.selectedNode != "" {
					pvc.Annotations = map[string]string{volume.AnnSelectedNode: tc.selectedNode}
				}
				objects = append(objects, pvc)
			}

			s, _, got := filterThinPodWithPVCs(t, tc.pvcs, objects...)
			assert.ElementsMatch(t, tc.want, *got.NodeNames, "failed nodes: %v", got.FailedNodes)
			assert.Empty(t, s.cache.GetAllReservations())
		})
	}
}

// On node-a the volume exists, on node-b it has to be created: only node-b is reserved
// and pays for it in the score.
func TestFilterAndPrioritize_ExistingVolumeTakesNoSpace(t *testing.T) {
	s, pod, got := filterThinPod(t,
		thinLVG("lvg-a", "node-a", true, 20*oneGiB),
		thinLVG("lvg-b", "node-b", true, 20*oneGiB),
		pendingPVCWithSize("pvc", "default", "thin-sc", 10*oneGiB),
		availablePV("pv", func(pv *corev1.PersistentVolume) {
			pv.Spec.Capacity[corev1.ResourceStorage] = resource.MustParse("10Gi")
		}))
	require.ElementsMatch(t, []string{"node-a", "node-b"}, *got.NodeNames, "failed nodes: %v", got.FailedNodes)

	poolA := cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}
	poolB := cache.StoragePoolKey{LVGName: "lvg-b", ThinPoolName: "tp0"}
	assert.Zero(t, s.cache.GetReservedSpace(poolA))
	assert.Equal(t, 10*oneGiB, s.cache.GetReservedSpace(poolB))

	scores := map[string]int{}
	for _, score := range callPrioritize(t, s, ExtenderArgs{Pod: pod, NodeNames: got.NodeNames}) {
		scores[score.Host] = score.Score
	}
	assert.Equal(t, map[string]int{"node-a": getNodeScore(20, 1), "node-b": getNodeScore(10, 1)}, scores)
	assert.Equal(t, 10*oneGiB, s.cache.GetReservedSpace(poolB))

	// Only the node of the volume is left: nothing is to be reserved any more.
	onlyA := []string{"node-a"}
	callPrioritize(t, s, ExtenderArgs{Pod: pod, NodeNames: &onlyA})
	assert.Empty(t, s.cache.GetAllReservations())
}

// The extender's cache can lag behind kube-scheduler.
func TestFilter_ANodeNotInTheCacheDoesNotFailTheOthers(t *testing.T) {
	sc := testLocalThinSC("thin-sc", "lvg-a", "tp0")
	node := testNode("node-a", false)
	node.Labels["topology.sds-local-volume-csi/node"] = "node-a"
	s := newTestScheduler(newFakeClient(sc, node, thinLVG("lvg-a", "node-a", false, 0),
		testPendingPVC("pvc", "default", "thin-sc"), availablePV("pv", nil)), newTestCache())
	s.targetProvisioners = []string{consts.SdsLocalVolumeProvisioner}
	nodeNames := []string{"node-new", "node-a"}

	got := callFilter(t, s, ExtenderArgs{Pod: podWithPVCs("", "pvc"), NodeNames: &nodeNames})
	assert.Equal(t, []string{"node-a"}, *got.NodeNames, "failed nodes: %v", got.FailedNodes)
}

// Both volumes exist, but only the order of the Pod's volumes gives each PVC one: were
// "a" the first, it would take the smallest volume, the only one that fits "z".
func TestFilter_PVCsOfOneSizeGoInTheOrderOfThePod(t *testing.T) {
	labeled := func(name, kind, size string) client.Object {
		return availablePV(name, func(pv *corev1.PersistentVolume) {
			pv.Labels = map[string]string{"kind": kind}
			pv.Spec.Capacity[corev1.ResourceStorage] = resource.MustParse(size)
		})
	}
	z := testPendingPVC("z", "default", "thin-sc")
	z.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{"kind": "foo"}}

	_, _, got := filterThinPodWithPVCs(t, []string{"z", "a"},
		thinLVG("lvg-a", "node-a", false, 0),
		z, testPendingPVC("a", "default", "thin-sc"),
		labeled("pv-1", "foo", "1Gi"), labeled("pv-2", "bar", "2Gi"))
	assert.Equal(t, []string{"node-a"}, *got.NodeNames, "failed nodes: %v", got.FailedNodes)
}

// kube-scheduler does not know of a PVC named in the annotation only, so the volume goes
// to the mounted one, however small the other is.
func TestFilter_MountedPVCGetsTheVolumeBeforeAnAnnotatedOne(t *testing.T) {
	sc := testLocalThinSC("thin-sc", "lvg-a", "tp0")
	node := testNode("node-a", false)
	node.Labels["topology.sds-local-volume-csi/node"] = "node-a"
	s := newTestScheduler(newFakeClient(sc, node, thinLVG("lvg-a", "node-a", true, oneGiB),
		pendingPVCWithSize("mounted", "default", "thin-sc", 10*oneGiB),
		pendingPVCWithSize("hint", "default", "thin-sc", oneGiB),
		availablePV("pv", func(pv *corev1.PersistentVolume) {
			pv.Spec.Capacity[corev1.ResourceStorage] = resource.MustParse("10Gi")
		})), newTestCache())
	s.targetProvisioners = []string{consts.SdsLocalVolumeProvisioner}
	nodeNames := []string{"node-a"}

	got := callFilter(t, s, ExtenderArgs{Pod: podWithPVCs("hint", "mounted"), NodeNames: &nodeNames})
	assert.Equal(t, nodeNames, *got.NodeNames, "failed nodes: %v", got.FailedNodes)
	assert.Equal(t, oneGiB, s.cache.GetReservedSpace(cache.StoragePoolKey{LVGName: "lvg-a", ThinPoolName: "tp0"}))
}
