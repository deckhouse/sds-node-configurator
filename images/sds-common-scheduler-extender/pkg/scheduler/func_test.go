/*
Copyright 2025 Flant JSC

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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/deckhouse/sds-common-lib/logger"
	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

func TestShouldProcessPod(t *testing.T) {
	log := logger.NewNop()
	ctx := context.Background()

	tt := []struct {
		name                  string
		pod                   *corev1.Pod
		objects               []runtime.Object
		targetProvisioner     string
		expectedShouldProcess bool
		expectedError         bool
	}{
		{
			name: "Provisioner in PVC annotations",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod1",
					Namespace: "default",
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{
							Name: "volume1",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: "pvc1",
								},
							},
						},
					},
				},
			},
			objects: []runtime.Object{
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pvc1",
						Namespace: "default",
						Annotations: map[string]string{
							"volume.beta.kubernetes.io/storage-provisioner": "my-provisioner",
						},
					},
				},
			},
			targetProvisioner:     "my-provisioner",
			expectedShouldProcess: true,
		},
		{
			name: "Provisioner in StorageClass",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod2",
					Namespace: "default",
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{
							Name: "volume2",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: "pvc2",
								},
							},
						},
					},
				},
			},
			objects: []runtime.Object{
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pvc2",
						Namespace: "default",
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						StorageClassName: stringPtr("sc2"),
					},
				},
				&storagev1.StorageClass{
					ObjectMeta: metav1.ObjectMeta{
						Name: "sc2",
					},
					Provisioner: "my-provisioner",
				},
			},
			targetProvisioner:     "my-provisioner",
			expectedShouldProcess: true,
		},
		{
			name: "Provisioner in PV",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod3",
					Namespace: "default",
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{
							Name: "volume3",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: "pvc3",
								},
							},
						},
					},
				},
			},
			objects: []runtime.Object{
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pvc3",
						Namespace: "default",
					},
					Spec: corev1.PersistentVolumeClaimSpec{
						VolumeName: "pv3",
					},
				},
				&corev1.PersistentVolume{
					ObjectMeta: metav1.ObjectMeta{
						Name: "pv3",
					},
					Spec: corev1.PersistentVolumeSpec{
						PersistentVolumeSource: corev1.PersistentVolumeSource{
							CSI: &corev1.CSIPersistentVolumeSource{
								Driver: "my-provisioner",
							},
						},
					},
				},
			},
			targetProvisioner:     "my-provisioner",
			expectedShouldProcess: true,
		},
		{
			name: "No matching Provisioner",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod4",
					Namespace: "default",
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{
							Name: "volume4",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: "pvc4",
								},
							},
						},
					},
				},
			},
			objects: []runtime.Object{
				&corev1.PersistentVolumeClaim{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "pvc4",
						Namespace: "default",
					},
				},
			},
			targetProvisioner:     "my-provisioner",
			expectedShouldProcess: false,
		},
		{
			name: "Error getting PVC",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod5",
					Namespace: "default",
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{
							Name: "volume5",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: "nonexistent-pvc",
								},
							},
						},
					},
				},
			},
			objects:               []runtime.Object{},
			targetProvisioner:     "my-provisioner",
			expectedShouldProcess: false,
			expectedError:         true,
		},
	}

	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			s := scheme.Scheme
			_ = corev1.AddToScheme(s)
			_ = storagev1.AddToScheme(s)

			cl := fake.NewFakeClient(tc.objects...)
			targetProvisioners := []string{tc.targetProvisioner}
			managedPVCs, _, err := getManagedPVCsFromPod(ctx, cl, log, tc.pod, targetProvisioners, false)
			if (err != nil) != tc.expectedError {
				t.Fatalf("Unexpected error: %v", err)
			}

			shouldProcess := len(managedPVCs) > 0
			if shouldProcess != tc.expectedShouldProcess {
				t.Errorf("Expected shouldProcess to be %v, but got %v", tc.expectedShouldProcess, shouldProcess)
			}
		})
	}
}

func TestTwoPVCsSameStorageClass_Filter(t *testing.T) {
	scName := "shared-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: provisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`,
		},
	}
	pvc1 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc1", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}
	pvc2 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc2", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}

	hundredGiB := int64(100 * 1024 * 1024 * 1024)
	cl := newFakeClient(sc, pvc1, pvc2, readyLVG("lvg1", hundredGiB, hundredGiB))
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc1"},
					}},
					{Name: "v2", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc2"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}

	body, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/filter", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.filter(w, req)

	if w.Code == http.StatusInternalServerError {
		t.Fatalf("filter returned 500 for two PVCs sharing the same StorageClass; body: %s", w.Body.String())
	}
}

func TestTwoPVCsSameStorageClass_Prioritize(t *testing.T) {
	scName := "shared-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: provisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`,
		},
	}
	pvc1 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc1", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}
	pvc2 := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc2", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}

	hundredGiB := int64(100 * 1024 * 1024 * 1024)
	cl := newFakeClient(sc, pvc1, pvc2, readyLVG("lvg1", hundredGiB, hundredGiB))
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc1"},
					}},
					{Name: "v2", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc2"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}

	body, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/prioritize", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.prioritize(w, req)

	if w.Code == http.StatusInternalServerError {
		t.Fatalf("prioritize returned 500 for two PVCs sharing the same StorageClass; body: %s", w.Body.String())
	}
}

// TestFilter_MissingSC_PassesAllNodes asserts the regression fix: when the only
// managed PVC references a StorageClass that does not exist in the cluster
// (typical for statically provisioned PVs, including hostPath-backed PVs and
// PVs that survived their StorageClass being deleted), the extender must NOT
// fail-all-nodes. Instead, it must drop the PVC from its scheduling decision
// and return the input node list unchanged so that the upstream kube-scheduler
// (which does not require the SC object for bound PVCs either) can schedule
// the pod normally.
//
// See: https://kubernetes.io/docs/concepts/storage/persistent-volumes/#class
// "A PV of a particular class can only be bound to PVCs requesting that class."
// (storageClassName is a matching label, not a hard reference to a SC object).
func TestFilter_MissingSC_PassesAllNodes(t *testing.T) {
	scName := "non-existent-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc1",
			Namespace: "default",
			Annotations: map[string]string{
				"volume.beta.kubernetes.io/storage-provisioner": provisioner,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
		},
	}

	cl := newFakeClient(pvc)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1", "node2"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc1"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}

	body, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/filter", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.filter(w, req)

	assert.Equal(t, http.StatusOK, w.Code, "filter must return 200")

	var result ExtenderFilterResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.NotNil(t, result.NodeNames, "node list must be present in the response")
	assert.ElementsMatch(t, nodeNames, *result.NodeNames, "all input nodes must be returned unchanged")
	assert.Empty(t, result.FailedNodes, "no nodes must be reported as failed")
}

// TestPrioritize_MissingSC_PassesAllNodes mirrors TestFilter_MissingSC_PassesAllNodes
// for the prioritize endpoint: a missing StorageClass must not cause the
// extender to fail the request; instead, it should return all input nodes with
// a neutral score so kube-scheduler can pick one.
func TestPrioritize_MissingSC_PassesAllNodes(t *testing.T) {
	scName := "non-existent-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc1",
			Namespace: "default",
			Annotations: map[string]string{
				"volume.beta.kubernetes.io/storage-provisioner": provisioner,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
		},
	}

	cl := newFakeClient(pvc)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1", "node2"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc1"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}

	body, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/prioritize", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.prioritize(w, req)

	assert.Equal(t, http.StatusOK, w.Code, "prioritize must return 200")

	var scores []HostPriority
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &scores))
	gotNodes := make([]string, 0, len(scores))
	for _, hp := range scores {
		gotNodes = append(gotNodes, hp.Host)
		assert.Equal(t, 0, hp.Score, "score for node %s must be 0 when there are no managed PVCs to score", hp.Host)
	}
	assert.ElementsMatch(t, nodeNames, gotNodes, "all input nodes must be scored")
}

// TestFilter_BoundStaticPV_NoSC verifies the realistic regression scenario:
// the pod uses a managed PVC that is already bound to a statically provisioned
// PV (via PVC annotation -> PV.Spec.CSI.Driver discovery); the storageClassName
// references a StorageClass object that no longer exists in the cluster
// (deleted, never created, or used as a static-binding marker).
//
// Expected: the extender returns the input nodes unchanged and lets upstream
// kube-scheduler pick one based on the PV's nodeAffinity.
func TestFilter_BoundStaticPV_NoSC(t *testing.T) {
	scName := "manual"
	provisioner := consts.SdsLocalVolumeProvisioner
	pvName := "pv-static-1"

	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:       provisioner,
					VolumeHandle: "vh-1",
				},
			},
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("1Gi"),
			},
			StorageClassName: scName,
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc1", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			VolumeName:       pvName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}

	cl := newFakeClient(pv, pvc)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1", "node2"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc1"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}
	body, err := json.Marshal(args)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/filter", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.filter(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var result ExtenderFilterResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.NotNil(t, result.NodeNames)
	assert.ElementsMatch(t, nodeNames, *result.NodeNames, "all input nodes must be returned for a statically bound PVC with no SC")
	assert.Empty(t, result.FailedNodes)
}

// TestFilter_MixedManagedPVCs_OneMissingSC verifies that a missing SC for one
// managed PVC must NOT prevent processing of other managed PVCs in the same
// pod. The pod has two managed PVCs: pvc-bad (SC missing) is dropped, and
// pvc-good (SC present, with a usable LVG) is processed normally.
func TestFilter_MixedManagedPVCs_OneMissingSC(t *testing.T) {
	scGood := "sc-good"
	scBad := "sc-missing"
	provisioner := consts.SdsLocalVolumeProvisioner

	scGoodObj := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scGood},
		Provisioner: provisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: "- name: lvg1\n",
		},
	}
	pvcGood := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-good", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scGood,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	pvcBad := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc-bad",
			Namespace: "default",
			Annotations: map[string]string{
				"volume.beta.kubernetes.io/storage-provisioner": provisioner,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scBad,
		},
	}
	hundredGiB := int64(100 * 1024 * 1024 * 1024)
	lvg := readyLVGOnNode("lvg1", "node1", hundredGiB, hundredGiB)

	cl := newFakeClient(scGoodObj, pvcGood, pvcBad, lvg)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1", "node2"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-good"},
					}},
					{Name: "v2", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-bad"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}
	body, err := json.Marshal(args)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/filter", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.filter(w, req)

	assert.Equal(t, http.StatusOK, w.Code, "filter must return 200")
	var result ExtenderFilterResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.NotNil(t, result.NodeNames)
	// node1 hosts a usable LVG matching pvc-good's SC; node2 has no LVG and
	// must be filtered out by the local-PVC checks. The missing-SC PVC must
	// not cause node1 to be rejected.
	assert.Contains(t, *result.NodeNames, "node1", "node1 with a matching LVG must remain")
	assert.NotContains(t, *result.NodeNames, "node2", "node2 without any LVG must be filtered out by the local PVC")
	// node2's failure reason must be the missing LVG, not the missing SC of the
	// sibling PVC — otherwise dropPVCsWithMissingSC would have leaked into the
	// per-node failure reasons.
	if reason, ok := result.FailedNodes["node2"]; ok {
		assert.NotContains(t, reason, "sc-missing", "node2 reason must not mention the dropped PVC's StorageClass")
		assert.NotContains(t, reason, "pvc-bad", "node2 reason must not mention the dropped PVC")
	}
}

// TestPrioritize_MixedManagedPVCs_OneMissingSC mirrors the filter-side test for
// the prioritize endpoint: a PVC referencing a missing StorageClass must be
// dropped from the scoring decision, but sibling PVCs whose StorageClass exists
// must still produce sensible per-node scores.
func TestPrioritize_MixedManagedPVCs_OneMissingSC(t *testing.T) {
	scGood := "sc-good"
	scBad := "sc-missing"
	provisioner := consts.SdsLocalVolumeProvisioner

	scGoodObj := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scGood},
		Provisioner: provisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: "- name: lvg1\n",
		},
	}
	pvcGood := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-good", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scGood,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	pvcBad := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pvc-bad",
			Namespace: "default",
			Annotations: map[string]string{
				"volume.beta.kubernetes.io/storage-provisioner": provisioner,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scBad,
		},
	}
	hundredGiB := int64(100 * 1024 * 1024 * 1024)
	lvg := readyLVGOnNode("lvg1", "node1", hundredGiB, hundredGiB)

	cl := newFakeClient(scGoodObj, pvcGood, pvcBad, lvg)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1", "node2"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-good"},
					}},
					{Name: "v2", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-bad"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}
	body, err := json.Marshal(args)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/prioritize", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.prioritize(w, req)

	assert.Equal(t, http.StatusOK, w.Code, "prioritize must return 200")

	var scores []HostPriority
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &scores))
	gotNodes := make([]string, 0, len(scores))
	for _, hp := range scores {
		gotNodes = append(gotNodes, hp.Host)
	}
	// Both nodes must be scored: prioritize never removes nodes (filter does),
	// it only attaches priorities. The presence of pvc-bad with a missing SC
	// must not abort the request.
	assert.ElementsMatch(t, nodeNames, gotNodes, "prioritize must return a score for every input node")
}

// TestDropPVCsWithMissingSC exercises the helper directly with the four cases
// it has to handle: (a) PVC with nil StorageClassName; (b) PVC with empty
// StorageClassName; (c) PVC referencing a non-existent SC; (d) PVC whose SC
// exists. Only (d) must remain in the input map. The pointer identity of the
// dropped entries must match the inputs (the helper returns the original PVC
// objects, not copies, so callers can inspect their phase, namespace, etc.).
func TestDropPVCsWithMissingSC(t *testing.T) {
	scExisting := "sc-existing"
	scMissing := "sc-missing"
	emptySC := ""

	pvcNilSC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-nil-sc", Namespace: "ns1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: nil},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	pvcEmptySC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-empty-sc", Namespace: "ns1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &emptySC},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pvcMissingSC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-missing-sc", Namespace: "ns1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &scMissing},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	pvcGood := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-good", Namespace: "ns1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &scExisting},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}

	managed := map[string]*corev1.PersistentVolumeClaim{
		"pvc-nil-sc":     pvcNilSC,
		"pvc-empty-sc":   pvcEmptySC,
		"pvc-missing-sc": pvcMissingSC,
		"pvc-good":       pvcGood,
	}
	scs := map[string]*storagev1.StorageClass{
		scExisting: {ObjectMeta: metav1.ObjectMeta{Name: scExisting}},
	}

	dropped := dropPVCsWithMissingSC(managed, scs)

	require.Len(t, managed, 1, "only the PVC with an existing SC must remain in the input map")
	assert.Same(t, pvcGood, managed["pvc-good"], "pvc-good must remain (by pointer identity)")

	require.Len(t, dropped, 3, "exactly three PVCs must be dropped")
	droppedNames := make([]string, 0, len(dropped))
	for _, p := range dropped {
		droppedNames = append(droppedNames, p.Name)
	}
	assert.ElementsMatch(t,
		[]string{"pvc-nil-sc", "pvc-empty-sc", "pvc-missing-sc"},
		droppedNames,
		"dropped set must contain nil-SC, empty-SC and missing-SC PVCs",
	)

	// The helper must hand back the original PVC objects (not copies) so the
	// caller can read namespace/phase for richer diagnostics.
	for _, p := range dropped {
		assert.Equal(t, "ns1", p.Namespace, "namespace must be preserved on dropped PVCs")
	}

	allKeys, pendingKeys := formatDroppedPVCsForLog(dropped)
	assert.ElementsMatch(t,
		[]string{"ns1/pvc-nil-sc", "ns1/pvc-empty-sc", "ns1/pvc-missing-sc"},
		allKeys,
		"formatDroppedPVCsForLog must produce namespace/name keys for every dropped PVC",
	)
	assert.ElementsMatch(t,
		[]string{"ns1/pvc-nil-sc", "ns1/pvc-missing-sc"},
		pendingKeys,
		"only Pending PVCs (here: nil-SC and missing-SC) must appear in the pending-keys subset",
	)
}

// TestDropPVCsWithMissingSC_NoOp asserts that when every managed PVC already
// has an existing StorageClass the helper is a no-op: nothing is removed and
// the returned slice is empty.
func TestDropPVCsWithMissingSC_NoOp(t *testing.T) {
	scA := "sc-a"
	scB := "sc-b"

	pvcA := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-a", Namespace: "ns1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &scA},
	}
	pvcB := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-b", Namespace: "ns1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &scB},
	}

	managed := map[string]*corev1.PersistentVolumeClaim{
		"pvc-a": pvcA,
		"pvc-b": pvcB,
	}
	scs := map[string]*storagev1.StorageClass{
		scA: {ObjectMeta: metav1.ObjectMeta{Name: scA}},
		scB: {ObjectMeta: metav1.ObjectMeta{Name: scB}},
	}

	dropped := dropPVCsWithMissingSC(managed, scs)
	assert.Empty(t, dropped, "no PVCs must be dropped when every SC exists")
	assert.Len(t, managed, 2, "input map must be unchanged")
}

func TestFilter_FailedExtractSize_RejectsAllNodes(t *testing.T) {
	scName := "bad-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: provisioner,
		Parameters:  map[string]string{},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc1", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}

	cl := newFakeClient(sc, pvc)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc1"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}

	body, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/filter", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.filter(w, req)

	assert.Equal(t, http.StatusOK, w.Code, "filter must return 200 so the scheduler does not ignore the response")

	var result ExtenderFilterResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	assert.Empty(t, *result.NodeNames, "filtered node list must be empty")
	assert.NotEmpty(t, result.FailedNodes, "FailedNodes must contain a reason")
}

// TestExtractRequestedSize_PhaseLag locks in the regression fix for the
// race described in the scheduler-extender bug report: when a Pod and its PVC
// are created together, kube-scheduler may consult the extender before
// kube-controller-manager has updated PVC.Status.Phase. extractRequestedSize
// MUST decide "bound vs pending" via PVC.Spec.VolumeName so that an empty
// Status.Phase does not silently drop the PVC from the request map (which
// previously made filter/prioritize return all nodes for a local PVC and
// caused the CSI provisioner to fail with "error during SelectLVG").
func TestExtractRequestedSize_PhaseLag(t *testing.T) {
	scName := "local-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: provisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`,
		},
	}
	scs := map[string]*storagev1.StorageClass{scName: sc}

	requestQty := resource.MustParse("100Mi")
	pvCapacity := resource.MustParse("100Mi")
	pvName := "pv-bound-1"

	pvFreshlyCreatedNoPhase := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-empty-phase", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: requestQty},
			},
		},
	}
	pvcExplicitlyPending := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-pending", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: requestQty},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimPending},
	}
	pvcBound := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-bound", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			VolumeName:       pvName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: requestQty},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: pvCapacity},
			StorageClassName: scName,
		},
	}

	cl := newFakeClient(pv)
	log, _ := logger.NewLogger("0")

	t.Run("empty phase is treated as pending (regression)", func(t *testing.T) {
		pvcs := map[string]*corev1.PersistentVolumeClaim{
			pvFreshlyCreatedNoPhase.Name: pvFreshlyCreatedNoPhase,
		}
		got, _, err := extractRequestedSize(context.Background(), cl, log, pvcs, scs, nil)
		require.NoError(t, err)
		require.Contains(t, got, pvFreshlyCreatedNoPhase.Name, "PVC with empty Status.Phase must NOT be dropped")
		assert.Equal(t, requestQty.Value(), got[pvFreshlyCreatedNoPhase.Name].RequestedSize)
		assert.Equal(t, consts.Thick, got[pvFreshlyCreatedNoPhase.Name].DeviceType)
	})

	t.Run("explicit pending phase still requests full size", func(t *testing.T) {
		pvcs := map[string]*corev1.PersistentVolumeClaim{
			pvcExplicitlyPending.Name: pvcExplicitlyPending,
		}
		got, _, err := extractRequestedSize(context.Background(), cl, log, pvcs, scs, nil)
		require.NoError(t, err)
		require.Contains(t, got, pvcExplicitlyPending.Name)
		assert.Equal(t, requestQty.Value(), got[pvcExplicitlyPending.Name].RequestedSize)
	})

	t.Run("bound PVC reports resize delta", func(t *testing.T) {
		pvcs := map[string]*corev1.PersistentVolumeClaim{pvcBound.Name: pvcBound}
		got, _, err := extractRequestedSize(context.Background(), cl, log, pvcs, scs, nil)
		require.NoError(t, err)
		require.Contains(t, got, pvcBound.Name)
		assert.Equal(t, requestQty.Value()-pvCapacity.Value(), got[pvcBound.Name].RequestedSize,
			"bound PVC must report only the resize delta (requested - pv.capacity)")
	})

	t.Run("bound PVC with phase still empty also reports resize delta", func(t *testing.T) {
		pvcBoundNoPhase := pvcBound.DeepCopy()
		pvcBoundNoPhase.Name = "pvc-bound-no-phase"
		pvcBoundNoPhase.Status = corev1.PersistentVolumeClaimStatus{}
		pvcs := map[string]*corev1.PersistentVolumeClaim{pvcBoundNoPhase.Name: pvcBoundNoPhase}
		got, _, err := extractRequestedSize(context.Background(), cl, log, pvcs, scs, nil)
		require.NoError(t, err)
		require.Contains(t, got, pvcBoundNoPhase.Name,
			"a PVC with Spec.VolumeName set but empty Status.Phase must be treated as bound, not dropped")
		assert.Equal(t, requestQty.Value()-pvCapacity.Value(), got[pvcBoundNoPhase.Name].RequestedSize)
	})

	// LVM rounds an LV up to the extent boundary, so a PV backing a decimal-unit
	// request is larger than the request. The delta must clamp at 0: a negative
	// size is summed into Cache.GetReservedSpace and getAvailableSpace subtracts
	// it, which would inflate the pool's free space for every other Pod.
	t.Run("bound PVC whose PV is larger than the request reserves nothing", func(t *testing.T) {
		bigPVName := "pv-rounded-up"
		bigPV := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: bigPVName},
			Spec: corev1.PersistentVolumeSpec{
				Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("11Gi")},
				StorageClassName: scName,
			},
		}
		pvcOverProvisioned := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-rounded-up", Namespace: "default"},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: &scName,
				VolumeName:       bigPVName,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
				},
			},
		}

		clWithBigPV := newFakeClient(bigPV)
		pvcs := map[string]*corev1.PersistentVolumeClaim{pvcOverProvisioned.Name: pvcOverProvisioned}
		got, _, err := extractRequestedSize(context.Background(), clWithBigPV, log, pvcs, scs, nil)
		require.NoError(t, err)
		require.Contains(t, got, pvcOverProvisioned.Name)
		assert.Equal(t, int64(0), got[pvcOverProvisioned.Name].RequestedSize,
			"pv.capacity > requests.storage must clamp to 0, never go negative")
	})

	// A PVC known only from the extra-pvcs annotation must never fail the whole
	// request: an unresolvable one is left out of the requests and reported in
	// dropped, so the caller can take it out of managedPVCs and the downstream
	// node filter stops considering it.
	t.Run("unresolvable annotation-only PVC is dropped instead of failing", func(t *testing.T) {
		brokenSCName := "local-sc-no-lvm-type"
		brokenSC := &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: brokenSCName},
			Provisioner: provisioner,
			Parameters:  map[string]string{consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`},
		}
		pvcHint := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-hint-broken-sc", Namespace: "default"},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: &brokenSCName,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: requestQty},
				},
			},
		}

		pvcs := map[string]*corev1.PersistentVolumeClaim{
			pvcHint.Name:              pvcHint,
			pvcExplicitlyPending.Name: pvcExplicitlyPending,
		}
		allSCs := map[string]*storagev1.StorageClass{scName: sc, brokenSCName: brokenSC}

		got, dropped, err := extractRequestedSize(context.Background(), cl, log, pvcs, allSCs,
			map[string]bool{pvcHint.Name: true})
		require.NoError(t, err, "an annotation-only PVC must not fail the request")
		assert.NotContains(t, got, pvcHint.Name)
		assert.Equal(t, []string{pvcHint.Name}, dropped,
			"the dropped PVC must be reported so the caller removes it from managedPVCs")
		assert.Contains(t, pvcs, pvcHint.Name,
			"extractRequestedSize must not mutate the caller's map behind its back")
		assert.Contains(t, got, pvcExplicitlyPending.Name, "the other PVCs must still be processed")
	})

	// The same failure on a spec-sourced PVC keeps failing the whole request.
	t.Run("unresolvable spec PVC still fails the request", func(t *testing.T) {
		brokenSCName := "local-sc-no-lvm-type-2"
		brokenSC := &storagev1.StorageClass{
			ObjectMeta:  metav1.ObjectMeta{Name: brokenSCName},
			Provisioner: provisioner,
			Parameters:  map[string]string{consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`},
		}
		pvcSpec := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-spec-broken-sc", Namespace: "default"},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: &brokenSCName,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: requestQty},
				},
			},
		}

		pvcs := map[string]*corev1.PersistentVolumeClaim{pvcSpec.Name: pvcSpec}
		_, _, err := extractRequestedSize(context.Background(), cl, log, pvcs,
			map[string]*storagev1.StorageClass{brokenSCName: brokenSC}, nil)
		require.Error(t, err)
	})
}

// TestExtractRequestedSize_HintOnlyDowngrade walks every failure point of
// requestForPVC from both sides. A PVC known only from the extra-pvcs annotation
// must be reported in dropped and never fail the request; the identical failure
// on a spec-sourced PVC must still fail it, because the Pod cannot run without
// that mount.
//
// The replicated cases matter most: the e2e stand installs only sds-local-volume
// (see e2e/tests/cluster_config.yml), so the RSC/RSP path has no e2e coverage at
// all and this table is its only regression net.
func TestExtractRequestedSize_HintOnlyDowngrade(t *testing.T) {
	log, _ := logger.NewLogger("0")
	ctx := context.Background()

	const (
		replicatedSCName = "repl-sc"
		localSCName      = "local-sc"
		poolName         = "repl-pool"
		missingPVName    = "pv-already-deleted"
	)

	replicatedSC := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: replicatedSCName},
		Provisioner: consts.SdsReplicatedVolumeProvisioner,
	}
	localSCWithoutLVMType := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: localSCName},
		Provisioner: consts.SdsLocalVolumeProvisioner,
		Parameters:  map[string]string{consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`},
	}
	localSC := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: localSCName},
		Provisioner: consts.SdsLocalVolumeProvisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`,
		},
	}

	// pvcFor builds a PVC named after the case so the two subtests of one case
	// cannot collide in the fake client.
	pvcFor := func(name, scName, volumeName string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: &scName,
				VolumeName:       volumeName,
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
				},
			},
		}
	}

	tt := []struct {
		name    string
		sc      *storagev1.StorageClass
		pvc     *corev1.PersistentVolumeClaim
		objects []client.Object
	}{
		{
			name: "RSC for the replicated SC does not exist",
			sc:   replicatedSC,
			pvc:  pvcFor("pvc-no-rsc", replicatedSCName, ""),
			// no RSC object on purpose
		},
		{
			name:    "RSP referenced by the RSC does not exist",
			sc:      replicatedSC,
			pvc:     pvcFor("pvc-no-rsp", replicatedSCName, ""),
			objects: []client.Object{testRSC(replicatedSCName, srv.VolumeAccessLocal, poolName)},
		},
		{
			name: "local SC carries no lvm-type parameter",
			sc:   localSCWithoutLVMType,
			pvc:  pvcFor("pvc-no-lvm-type", localSCName, ""),
		},
		{
			name: "PV vanished from under a bound PVC",
			sc:   localSC,
			pvc:  pvcFor("pvc-dangling-pv", localSCName, missingPVName),
			// no PV object on purpose
		},
	}

	for _, tc := range tt {
		scs := map[string]*storagev1.StorageClass{tc.sc.Name: tc.sc}

		t.Run(tc.name+"/annotation-only PVC is dropped", func(t *testing.T) {
			cl := newFakeClient(tc.objects...)
			pvcs := map[string]*corev1.PersistentVolumeClaim{tc.pvc.Name: tc.pvc}

			got, dropped, err := extractRequestedSize(ctx, cl, log, pvcs, scs,
				map[string]bool{tc.pvc.Name: true})

			require.NoError(t, err, "a hint PVC must never fail the whole scheduling request")
			assert.Equal(t, []string{tc.pvc.Name}, dropped)
			assert.NotContains(t, got, tc.pvc.Name, "a dropped PVC must not reserve space")
		})

		t.Run(tc.name+"/spec-sourced PVC still fails", func(t *testing.T) {
			cl := newFakeClient(tc.objects...)
			pvcs := map[string]*corev1.PersistentVolumeClaim{tc.pvc.Name: tc.pvc}

			_, dropped, err := extractRequestedSize(ctx, cl, log, pvcs, scs, nil)

			require.Error(t, err, "a PVC the Pod actually mounts must keep failing the request")
			assert.Empty(t, dropped)
		})
	}
}

// TestFilter_LocalPVC_EmptyPhase_NoMatchingLVG is the end-to-end regression for
// the original bug: a Pod with a freshly-created local PVC (Status.Phase empty)
// is consulted on a set of nodes where none has a matching LVMVolumeGroup for
// the StorageClass. The filter MUST NOT pass through "all nodes" -- it must
// return an empty NodeNames list with per-node reasons populated in FailedNodes
// so that the Pod stays Pending instead of being scheduled onto a node where
// the CSI provisioner cannot create the volume.
func TestFilter_LocalPVC_EmptyPhase_NoMatchingLVG(t *testing.T) {
	scName := "local-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: provisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: `[{"name":"lvg-not-on-any-node"}]`,
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-empty-phase", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Mi")},
			},
		},
	}

	cl := newFakeClient(sc, pvc)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node1", "node2", "node3"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-empty-phase"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}
	body, err := json.Marshal(args)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/filter", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.filter(w, req)

	assert.Equal(t, http.StatusOK, w.Code, "filter must return 200 so kube-scheduler honors the response")

	var result ExtenderFilterResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.NotNil(t, result.NodeNames)
	assert.Empty(t, *result.NodeNames, "no node has a matching LVG -- filter MUST NOT return any node")
	assert.Len(t, result.FailedNodes, len(nodeNames), "every input node must be reported with a reason")
}

// TestFilter_LocalPVC_EmptyPhase_KeepsMatchingNode verifies that the same
// empty-phase PVC, when paired with a node that DOES have a matching LVG, is
// allowed through. This locks in the invariant that the response is exactly
// "subset of nodes with a matching LVG" -- neither all nodes nor an empty
// list.
func TestFilter_LocalPVC_EmptyPhase_KeepsMatchingNode(t *testing.T) {
	scName := "local-sc"
	provisioner := consts.SdsLocalVolumeProvisioner

	sc := &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: scName},
		Provisioner: provisioner,
		Parameters: map[string]string{
			consts.LvmTypeParamKey:         consts.Thick,
			consts.LVMVolumeGroupsParamKey: `[{"name":"lvg1"}]`,
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-empty-phase", Namespace: "default"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &scName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Mi")},
			},
		},
	}
	hundredGiB := int64(100 * 1024 * 1024 * 1024)
	lvg := readyLVGOnNode("lvg1", "node-with-lvg", hundredGiB, hundredGiB)

	cl := newFakeClient(sc, pvc, lvg)
	c := newTestCache()
	s := newTestScheduler(cl, c)
	s.targetProvisioners = []string{provisioner}

	nodeNames := []string{"node-with-lvg", "node-without-lvg"}
	args := ExtenderArgs{
		Pod: &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "v1", VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-empty-phase"},
					}},
				},
			},
		},
		NodeNames: &nodeNames,
	}
	body, err := json.Marshal(args)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/filter", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.filter(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var result ExtenderFilterResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.NotNil(t, result.NodeNames)
	assert.Equal(t, []string{"node-with-lvg"}, *result.NodeNames,
		"only the node with a matching LVG must pass; all-nodes pass-through would re-introduce the SelectLVG bug")
	if assert.Len(t, result.FailedNodes, 1) {
		_, hasFailed := result.FailedNodes["node-without-lvg"]
		assert.True(t, hasFailed, "node-without-lvg must be in FailedNodes with a reason")
	}
}

func stringPtr(s string) *string {
	return &s
}

// TestFilter_BoundPVCWithoutGrowthIgnoresPoolSpace pins that a Pod mounting a
// volume that already exists is not rejected by a pool that is overcommitted on
// paper: the bound PVC needs nothing new from it. A volume provisioned outside
// the scheduler (a restore into a temporary claim) can push the sum of the thin
// volumes over the pool before its consumer is scheduled.
func TestFilter_BoundPVCWithoutGrowthIgnoresPoolSpace(t *testing.T) {
	const scName = "local-thin"
	const pvName = "pv-restored"

	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: pvName},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{Driver: consts.SdsLocalVolumeProvisioner, VolumeHandle: pvName},
			},
			Capacity:         corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			StorageClassName: scName,
		},
	}
	bound := pendingPVCWithSize("pvc-restored", "default", scName, oneGiB)
	bound.Spec.VolumeName = pvName
	bound.Status.Phase = corev1.ClaimBound
	pending := pendingPVCWithSize("pvc-new", "default", scName, oneGiB)

	podWith := func(claim string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-" + claim, Namespace: "default"},
			Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim},
			}}}},
		}
	}

	// A 2Gi pool holding three 1Gi thin volumes, the restored one among them: 1Gi below zero.
	cl := newFakeClient(
		testLocalThinSC(scName, "lvg1", "tp0"), pv, bound, pending,
		readyLVGOnNodeWithThinPoolSpace("lvg1", "node-a", 2*oneGiB, 0),
		thinLLV("llv-source-1", "tp0", "1Gi", ""),
		thinLLV("llv-source-2", "tp0", "1Gi", ""),
		thinLLV(pvName, "tp0", "1Gi", ""),
	)
	s := newTestScheduler(cl, newTestCache())
	s.targetProvisioners = []string{consts.SdsLocalVolumeProvisioner}
	nodeNames := []string{"node-a"}

	result := callFilter(t, s, ExtenderArgs{Pod: podWith("pvc-restored"), NodeNames: &nodeNames})
	require.NotNil(t, result.NodeNames)
	assert.Equal(t, []string{"node-a"}, *result.NodeNames, "a bound PVC that does not grow must not need free space")
	assert.Empty(t, result.FailedNodes)

	result = callFilter(t, s, ExtenderArgs{Pod: podWith("pvc-new"), NodeNames: &nodeNames})
	assert.Contains(t, result.FailedNodes["node-a"], "pool lvg1/tp0: free -1Gi, the Pod's PVCs in it request 1Gi",
		"a PVC that still needs its volume must keep being checked against the free space")
}

func readyLVGOnNodeWithThinPoolSpace(name, node string, allocated, available int64) *snc.LVMVolumeGroup {
	group := readyLVGOnNodeWithThinPool(name, node)
	group.Status.ThinPools[0].AllocatedSize = *resource.NewQuantity(allocated, resource.BinarySI)
	group.Status.ThinPools[0].AvailableSpace = *resource.NewQuantity(available, resource.BinarySI)
	return group
}
