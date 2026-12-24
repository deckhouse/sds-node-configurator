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
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-helpers/storage/volume"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// findExistingVolumes fills in ExistingOn of the requests of the Pod's local PVCs.
//
// An unbound PVC does not have to need a new volume. With WaitForFirstConsumer
// kube-scheduler binds it to a matching PersistentVolume, such as a Retain one released
// for reuse, but only after the node has passed the filter. Such a PVC takes no space on
// the node, and the rules for new volumes do not apply to it there.
//
// The choice repeats findMatchingVolumes of the VolumeBinding plugin: the PVCs go from
// the smallest one, those of one size in the order of the Pod's volumes, a
// PersistentVolume is given to one PVC only, and a PVC with a selected node is left out,
// because its volume is being provisioned. The PVCs known only from the
// PodExtraPVCsAnnotation annotation are unknown to the plugin and get what is left.
func findExistingVolumes(ctx context.Context, cl client.Client, pod *corev1.Pod, nodeNames []string, localPVCs map[string]*corev1.PersistentVolumeClaim, pvcRequests map[string]PVCRequest) error {
	var claims []*corev1.PersistentVolumeClaim
	byClass := make(map[string][]*corev1.PersistentVolume)
	names, fromSpec := podPVCNames(pod)
	for _, name := range names {
		pvc, ok := localPVCs[name]
		if !ok {
			continue
		}
		if _, provisioned := pvc.Annotations[volume.AnnSelectedNode]; provisioned || pvc.Spec.VolumeName != "" {
			continue
		}
		claims = append(claims, pvc)
		byClass[volume.GetPersistentVolumeClaimClass(pvc)] = nil
	}
	if len(claims) == 0 {
		return nil
	}
	slices.SortStableFunc(claims, func(a, b *corev1.PersistentVolumeClaim) int {
		if fromSpec[a.Name] != fromSpec[b.Name] {
			if fromSpec[a.Name] {
				return -1
			}
			return 1
		}
		return a.Spec.Resources.Requests.Storage().Cmp(*b.Spec.Resources.Requests.Storage())
	})

	var pvs corev1.PersistentVolumeList
	// The volumes are only read, and there can be thousands of them.
	if err := cl.List(ctx, &pvs, client.UnsafeDisableDeepCopy); err != nil {
		return fmt.Errorf("unable to list PersistentVolumes: %w", err)
	}
	found := false
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		class := volume.GetPersistentVolumeClass(pv)
		if _, wanted := byClass[class]; !wanted {
			continue
		}
		// Nearly all volumes belong to other claims and match nothing.
		if pv.Spec.ClaimRef != nil && !slices.ContainsFunc(claims, func(pvc *corev1.PersistentVolumeClaim) bool { return volume.IsVolumeBoundToClaim(pv, pvc) }) {
			continue
		}
		byClass[class] = append(byClass[class], pv)
		found = true
	}
	if !found {
		return nil
	}

	for _, nodeName := range nodeNames {
		if err := ctx.Err(); err != nil {
			return err
		}
		meta, err := getNodes(ctx, cl, []string{nodeName})
		if apierrors.IsNotFound(err) {
			// The cache may lag behind kube-scheduler: one such node is no reason to
			// fail the others.
			continue
		}
		if err != nil {
			return err
		}
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: meta[nodeName].GetLabels()}}
		chosen := make(map[string]*corev1.PersistentVolume)
		for _, pvc := range claims {
			pv, err := volume.FindMatchingVolume(pvc, byClass[volume.GetPersistentVolumeClaimClass(pvc)], node, chosen, true, true)
			if err != nil {
				return fmt.Errorf("unable to look for a PersistentVolume for the PVC %s/%s: %w", pvc.Namespace, pvc.Name, err)
			}
			if pv == nil {
				continue
			}
			chosen[pv.Name] = pv
			req, ok := pvcRequests[pvc.Name]
			if !ok {
				continue
			}
			if req.ExistingOn == nil {
				req.ExistingOn = make(map[string]bool)
			}
			req.ExistingOn[nodeName] = true
			pvcRequests[pvc.Name] = req
		}
	}
	return nil
}
