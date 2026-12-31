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
	"sort"
	"strings"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

type derivedDataLocation struct {
	node string
	pool cache.StoragePoolKey
}

// dataSourceOf returns the data source of the PVC and the namespace it lies in: the namespace
// dataSourceRef names, or the PVC's own.
func dataSourceOf(pvc *corev1.PersistentVolumeClaim) (*corev1.TypedLocalObjectReference, string) {
	sourceRef := pvc.Spec.DataSource
	namespace := pvc.Namespace
	if sourceRef == nil && pvc.Spec.DataSourceRef != nil {
		ref := pvc.Spec.DataSourceRef
		sourceRef = &corev1.TypedLocalObjectReference{APIGroup: ref.APIGroup, Kind: ref.Kind, Name: ref.Name}
		if ref.Namespace != nil {
			namespace = *ref.Namespace
		}
	}
	return sourceRef, namespace
}

// dataSourceInAnotherNamespace returns the data source of the PVC as "<Kind> <namespace>/<name>",
// built only from what the PVC names, when it lies in another namespace than the PVC.
func dataSourceInAnotherNamespace(pvc *corev1.PersistentVolumeClaim) (string, bool) {
	sourceRef, namespace := dataSourceOf(pvc)
	if sourceRef == nil || namespace == pvc.Namespace {
		return "", false
	}
	return fmt.Sprintf("%s %s/%s", sourceRef.Kind, namespace, sourceRef.Name), true
}

// getDerivedDataLocations reads optional kinds only for a source the caller needs.
// A source belonging to another driver is left to the ordinary placement rules.
// A source in another namespace is read in the namespace its reference names; whether the
// PVC may use it is checked by the provisioner, not here. The scheduling reasons for such a
// source do not describe its objects (whether they exist, their state and names, the nodes and
// pools holding the data): the PVC owner reads them in the Pod's events and may have no access to
// that namespace. The details go to the extender log.
func getDerivedDataLocations(ctx context.Context, cl client.Client, replicas *volumeReplicaReader, pvc *corev1.PersistentVolumeClaim) ([]derivedDataLocation, bool, error) {
	sourceRef, namespace := dataSourceOf(pvc)
	if sourceRef == nil {
		return nil, false, nil
	}
	group := ""
	if sourceRef.APIGroup != nil {
		group = *sourceRef.APIGroup
	}
	restore := sourceRef.Kind == "VolumeSnapshot" && group == snapshotv1.GroupName
	clone := sourceRef.Kind == "PersistentVolumeClaim" && group == ""
	if !restore && !clone {
		return nil, false, nil
	}
	if restore {
		return getRestoreDataLocations(ctx, cl, namespace, sourceRef.Name)
	}
	return getCloneDataLocations(ctx, cl, replicas, namespace, sourceRef.Name)
}

func getRestoreDataLocations(ctx context.Context, cl client.Client, namespace, name string) ([]derivedDataLocation, bool, error) {
	snapshot := &snapshotv1.VolumeSnapshot{}
	if err := cl.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, snapshot); err != nil {
		return nil, true, fmt.Errorf("unable to get VolumeSnapshot %s/%s: %w", namespace, name, err)
	}
	if snapshot.Status == nil || snapshot.Status.BoundVolumeSnapshotContentName == nil || *snapshot.Status.BoundVolumeSnapshotContentName == "" {
		return nil, true, fmt.Errorf("VolumeSnapshot %s/%s has no bound content", namespace, name)
	}
	content := &snapshotv1.VolumeSnapshotContent{}
	if err := cl.Get(ctx, client.ObjectKey{Name: *snapshot.Status.BoundVolumeSnapshotContentName}, content); err != nil {
		return nil, true, fmt.Errorf("unable to get VolumeSnapshotContent %s: %w", *snapshot.Status.BoundVolumeSnapshotContentName, err)
	}
	if content.Spec.Driver != consts.SdsReplicatedVolumeProvisioner {
		return nil, false, nil
	}
	ref := content.Spec.VolumeSnapshotRef
	if ref.Name != snapshot.Name || ref.Namespace != snapshot.Namespace || ref.UID != snapshot.UID {
		return nil, true, fmt.Errorf("VolumeSnapshotContent %s is not bound to VolumeSnapshot %s/%s", content.Name, namespace, name)
	}
	if content.Status == nil || content.Status.SnapshotHandle == nil || *content.Status.SnapshotHandle == "" {
		return nil, true, fmt.Errorf("VolumeSnapshotContent %s has no snapshot handle", content.Name)
	}
	// ReplicatedVolumeSnapshot is optional and is not in the released SRV Go API.
	replicatedSnapshot := &unstructured.Unstructured{}
	replicatedSnapshot.SetGroupVersionKind(srv.SchemeGroupVersion.WithKind("ReplicatedVolumeSnapshot"))
	if err := cl.Get(ctx, client.ObjectKey{Name: *content.Status.SnapshotHandle}, replicatedSnapshot); err != nil {
		return nil, true, fmt.Errorf("unable to get ReplicatedVolumeSnapshot %s: %w", *content.Status.SnapshotHandle, err)
	}
	var locations []derivedDataLocation
	entries, _, err := unstructured.NestedSlice(replicatedSnapshot.Object, "status", "replicaSnapshots")
	if err != nil {
		return nil, true, fmt.Errorf("read replica snapshots of %s: %w", replicatedSnapshot.GetName(), err)
	}
	for _, item := range entries {
		entry, _ := item.(map[string]any)
		node, _ := entry["nodeName"].(string)
		group, _ := entry["lvmVolumeGroupName"].(string)
		poolName, _ := entry["lvmVolumeGroupThinPoolName"].(string)
		if entry["state"] != "Ready" || node == "" || group == "" || poolName == "" {
			continue
		}
		locations = append(locations, derivedDataLocation{
			node: node,
			pool: cache.StoragePoolKey{LVGName: group, ThinPoolName: poolName},
		})
	}
	return locations, true, nil
}

func getCloneDataLocations(ctx context.Context, cl client.Client, replicas *volumeReplicaReader, namespace, name string) ([]derivedDataLocation, bool, error) {
	source := &corev1.PersistentVolumeClaim{}
	if err := cl.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, source); err != nil {
		return nil, true, fmt.Errorf("unable to get source PVC %s/%s: %w", namespace, name, err)
	}
	if source.Spec.VolumeName == "" {
		return nil, true, fmt.Errorf("source PVC %s/%s is not bound", namespace, name)
	}
	pv := &corev1.PersistentVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: source.Spec.VolumeName}, pv); err != nil {
		return nil, true, fmt.Errorf("unable to get source PV %s: %w", source.Spec.VolumeName, err)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != consts.SdsReplicatedVolumeProvisioner {
		return nil, false, nil
	}
	volume := &srv.ReplicatedVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: source.Spec.VolumeName}, volume); err != nil {
		return nil, true, fmt.Errorf("unable to get source ReplicatedVolume %s: %w", source.Spec.VolumeName, err)
	}
	sourceReplicas, err := replicas.listVolumeReplicas(ctx, cl, volume.Name)
	if err != nil {
		return nil, true, fmt.Errorf("unable to list the replicas of source volume %s: %w", volume.Name, err)
	}
	var locations []derivedDataLocation
	for _, replica := range sourceReplicas {
		backing := replica.Status.BackingVolume
		if replica.DeletionTimestamp != nil || replica.Spec.Type != srv.ReplicaTypeDiskful || backing == nil || backing.State != srv.DiskStateUpToDate || replica.Spec.NodeName == "" || backing.LVMVolumeGroupName == "" {
			continue
		}
		locations = append(locations, derivedDataLocation{
			node: replica.Spec.NodeName,
			pool: cache.StoragePoolKey{LVGName: backing.LVMVolumeGroupName, ThinPoolName: backing.LVMVolumeGroupThinPoolName},
		})
	}
	return locations, true, nil
}

func rspAllowsDataLocation(rsp *srv.ReplicatedStoragePool, location derivedDataLocation) bool {
	for _, node := range rsp.Status.EligibleNodes {
		if node.NodeName != location.node {
			continue
		}
		for _, lvg := range node.LVMVolumeGroups {
			if lvg.Name == location.pool.LVGName && lvg.ThinPoolName == location.pool.ThinPoolName {
				return true
			}
		}
	}
	return false
}

// derivedDataPools returns the pools of the node that hold the source data and that the RSP
// allows, sorted, or the reason the node holds none. It does not check space: the PVC claims one
// of them, and checkPodClaims checks it together with the Pod's other PVCs, the same as an
// ordinary PVC.
func derivedDataPools(node string, rsp *srv.ReplicatedStoragePool, locations []derivedDataLocation) ([]cache.StoragePoolKey, string) {
	var pools []cache.StoragePoolKey
	var reasons []string
	for _, location := range locations {
		if location.node != node {
			continue
		}
		if !rspAllowsDataLocation(rsp, location) {
			reasons = append(reasons, fmt.Sprintf("node %s holds source data in pool %s, which is not allowed by RSP %s", node, location.pool.String(), rsp.Name))
			continue
		}
		if !slices.Contains(pools, location.pool) {
			pools = append(pools, location.pool)
		}
	}
	if len(pools) > 0 {
		slices.SortFunc(pools, func(a, b cache.StoragePoolKey) int { return strings.Compare(a.String(), b.String()) })
		return pools, ""
	}
	if len(reasons) == 0 {
		return nil, fmt.Sprintf("node %s does not hold ready source data", node)
	}
	sort.Strings(reasons)
	return nil, strings.Join(reasons, "; ")
}
