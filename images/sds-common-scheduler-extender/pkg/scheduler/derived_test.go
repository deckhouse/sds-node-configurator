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
	"reflect"
	"sort"
	"strings"
	"testing"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"

	d8commonapi "github.com/deckhouse/sds-common-lib/api/v1alpha1"
	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

func init() {
	_ = snapshotv1.AddToScheme(scheme.Scheme)
}

func derivedClaim(source string) *corev1.PersistentVolumeClaim {
	pvc := pendingPVCWithSize("claim", "default", "class", tenGiB)
	if source == "restore" {
		group := snapshotv1.GroupName
		pvc.Spec.DataSource = &corev1.TypedLocalObjectReference{
			APIGroup: &group, Kind: "VolumeSnapshot", Name: "source-snapshot",
		}
	} else {
		pvc.Spec.DataSource = &corev1.TypedLocalObjectReference{Kind: "PersistentVolumeClaim", Name: "source-claim"}
	}
	return pvc
}

func derivedRSP(nodes ...string) *srv.ReplicatedStoragePool {
	rsp := testRSP("pool", srv.ReplicatedStoragePoolTypeLVMThin)
	for _, node := range nodes {
		lvg := "lvg-" + node
		rsp.Spec.LVMVolumeGroups = append(rsp.Spec.LVMVolumeGroups,
			srv.ReplicatedStoragePoolLVMVolumeGroups{Name: lvg, ThinPoolName: "tp0"})
		rsp.Status.EligibleNodes = append(rsp.Status.EligibleNodes, srv.ReplicatedStoragePoolEligibleNode{
			NodeName: node, NodeReady: true, AgentReady: true,
			LVMVolumeGroups: []srv.ReplicatedStoragePoolEligibleNodeLVMVolumeGroup{{Name: lvg, ThinPoolName: "tp0", Ready: true}},
		})
	}
	return rsp
}

func derivedBaseObjects(source string, rsp *srv.ReplicatedStoragePool, nodes ...string) []client.Object {
	objects := []client.Object{
		derivedClaim(source), testSC("class", consts.SdsReplicatedVolumeProvisioner),
		testRSC("class", srv.VolumeAccessLocal, "pool"), rsp,
		&d8commonapi.ModuleConfig{
			ObjectMeta: metav1.ObjectMeta{Name: "sds-replicated-volume"},
			Spec:       d8commonapi.ModuleConfigSpec{Settings: d8commonapi.SettingsValues{"newControlPlane": true}},
		},
	}
	for _, node := range nodes {
		objects = append(objects,
			testNode(node, true), readyLVGOnNodeWithThinPool("lvg-"+node, node))
	}
	return objects
}

func readySnapshotEntry(node, pool string) map[string]any {
	return map[string]any{"name": "snapshot-" + node, "nodeName": node, "lvmVolumeGroupName": "lvg-" + node, "lvmVolumeGroupThinPoolName": pool, "state": "Ready"}
}

func testReplicatedSnapshot(handle string, entries []map[string]any) *unstructured.Unstructured {
	rows := make([]any, len(entries))
	for i, entry := range entries {
		rows[i] = entry
	}
	obj := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"replicaSnapshots": rows}}}
	obj.SetGroupVersionKind(srv.SchemeGroupVersion.WithKind("ReplicatedVolumeSnapshot"))
	obj.SetName(handle)
	return obj
}

func snapshotStatus(obj client.Object) map[string]any {
	return obj.(*unstructured.Unstructured).Object["status"].(map[string]any)
}

func restoreSourceObjects(entries ...map[string]any) []client.Object {
	return restoreSourceObjectsIn("default", "", entries...)
}

// restoreSourceObjectsIn builds a VolumeSnapshot named source-snapshot in namespace with its
// content and replicated snapshot. The cluster-scoped objects are named with suffix, so that
// same-named snapshots of two namespaces can live in one client.
func restoreSourceObjectsIn(namespace, suffix string, entries ...map[string]any) []client.Object {
	content, handle := "content"+suffix, "snapshot-handle"+suffix
	uid := types.UID("snapshot-uid" + suffix)
	return []client.Object{
		&snapshotv1.VolumeSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "source-snapshot", Namespace: namespace, UID: uid},
			Status:     &snapshotv1.VolumeSnapshotStatus{BoundVolumeSnapshotContentName: &content},
		},
		&snapshotv1.VolumeSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: content},
			Spec: snapshotv1.VolumeSnapshotContentSpec{
				Driver:            consts.SdsReplicatedVolumeProvisioner,
				VolumeSnapshotRef: corev1.ObjectReference{Name: "source-snapshot", Namespace: namespace, UID: uid},
			},
			Status: &snapshotv1.VolumeSnapshotContentStatus{SnapshotHandle: &handle},
		},
		testReplicatedSnapshot(handle, entries),
	}
}

func sourceReplica(name, node string, replicaType srv.ReplicaType, state srv.DiskState, pool string) *srv.ReplicatedVolumeReplica {
	return sourceReplicaOf("source-volume", name, node, replicaType, state, pool)
}

func sourceReplicaOf(volume, name, node string, replicaType srv.ReplicaType, state srv.DiskState, pool string) *srv.ReplicatedVolumeReplica {
	return &srv.ReplicatedVolumeReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       srv.ReplicatedVolumeReplicaSpec{ReplicatedVolumeName: volume, NodeName: node, Type: replicaType},
		Status: srv.ReplicatedVolumeReplicaStatus{
			BackingVolume: &srv.ReplicatedVolumeReplicaStatusBackingVolume{
				State: state, LVMVolumeGroupName: "lvg-" + node, LVMVolumeGroupThinPoolName: pool,
			},
		},
	}
}

func cloneSourceObjects(replicas ...*srv.ReplicatedVolumeReplica) []client.Object {
	return cloneSourceObjectsIn("default", "", replicas...)
}

// cloneSourceObjectsIn builds a bound PVC named source-claim in namespace with its PV and
// ReplicatedVolume, named source-volume with suffix; the replicas must name that volume.
func cloneSourceObjectsIn(namespace, suffix string, replicas ...*srv.ReplicatedVolumeReplica) []client.Object {
	volume := "source-volume" + suffix
	objects := []client.Object{
		testBoundPVC("source-claim", namespace, "source-class", volume),
		testPV(volume, "a-handle-different-from-the-pv-name"),
		testRV(volume, nil),
	}
	for _, replica := range replicas {
		objects = append(objects, replica)
	}
	return objects
}

func filterDerived(t *testing.T, cl client.Client, nodes ...string) ExtenderFilterResult {
	t.Helper()
	s := newTestScheduler(cl, newTestCache())
	s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
	return callFilter(t, s, ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes})
}

func TestFilterDerivedRestoreLocations(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*srv.ReplicatedStoragePool, []client.Object)
		want   []string
	}{
		{name: "only a ready entry", want: []string{"a"}},
		// With no entry in Ready at all the source is not resolved yet:
		// TestDerivedNoReadySourceDataByVolumeAccess.
		{name: "lost entry is not data", change: func(_ *srv.ReplicatedStoragePool, sources []client.Object) {
			lost := readySnapshotEntry("b", "tp0")
			lost["state"] = "Lost"
			snapshot := snapshotStatus(sources[2])
			snapshot["replicaSnapshots"] = append(snapshot["replicaSnapshots"].([]any), lost)
		}, want: []string{"a"}},
		{name: "node with data is outside eligible nodes", change: func(rsp *srv.ReplicatedStoragePool, _ []client.Object) {
			rsp.Status.EligibleNodes = rsp.Status.EligibleNodes[1:]
		}, want: []string{}},
		{name: "data is in another thin pool of the node", change: func(_ *srv.ReplicatedStoragePool, sources []client.Object) {
			snapshotStatus(sources[2])["replicaSnapshots"].([]any)[0].(map[string]any)["lvmVolumeGroupThinPoolName"] = "tp1"
		}, want: []string{}},
		{name: "data is in another volume group of the node", change: func(_ *srv.ReplicatedStoragePool, sources []client.Object) {
			snapshotStatus(sources[2])["replicaSnapshots"].([]any)[0].(map[string]any)["lvmVolumeGroupName"] = "other-lvg"
		}, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rsp := derivedRSP("a", "b")
			sources := restoreSourceObjects(readySnapshotEntry("a", "tp0"))
			if tc.change != nil {
				tc.change(rsp, sources)
			}
			objects := append(derivedBaseObjects("restore", rsp, "a", "b"), sources...)
			if tc.name == "data is in another thin pool of the node" {
				for _, object := range objects {
					if lvg, ok := object.(*snc.LVMVolumeGroup); ok && lvg.Name == "lvg-a" {
						lvg.Status.ThinPools = append(lvg.Status.ThinPools, snc.LVMVolumeGroupThinPoolStatus{
							Name: "tp1", Ready: true, AvailableSpace: resource.MustParse("100Gi"),
						})
					}
				}
			}
			if tc.name == "data is in another volume group of the node" {
				objects = append(objects, readyLVGOnNodeWithThinPool("other-lvg", "a"))
			}
			result := filterDerived(t, newFakeClient(objects...), "a", "b")
			require.NotNil(t, result.NodeNames)
			require.ElementsMatch(t, tc.want, *result.NodeNames)
			require.Len(t, result.FailedNodes, 2-len(tc.want))
			require.Contains(t, result.FailedNodes["b"], "does not hold")
		})
	}
}

func TestFilterDerivedCloneLocations(t *testing.T) {
	nodes := []string{"a", "tie", "outdated", "shadow", "other-volume", "outside", "wrong-pool", "empty", "deleting"}
	rsp := derivedRSP(nodes...)
	rsp.Status.EligibleNodes = append(rsp.Status.EligibleNodes[:5], rsp.Status.EligibleNodes[6:]...)
	other := sourceReplica("other-0", "other-volume", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0")
	other.Spec.ReplicatedVolumeName = "other-volume"
	deleting := sourceReplica("source-deleting", "deleting", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0")
	deletingAt := metav1.Now()
	deleting.DeletionTimestamp = &deletingAt
	deleting.Finalizers = []string{"example.com/replica-protection"}
	replicas := []*srv.ReplicatedVolumeReplica{
		sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"),
		sourceReplica("source-1", "tie", srv.ReplicaTypeTieBreaker, srv.DiskStateUpToDate, "tp0"),
		sourceReplica("source-2", "outdated", srv.ReplicaTypeDiskful, srv.DiskStateOutdated, "tp0"),
		sourceReplica("source-3", "shadow", srv.ReplicaTypeShadowDiskful, srv.DiskStateUpToDate, "tp0"),
		other,
		sourceReplica("source-4", "outside", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"),
		sourceReplica("source-5", "wrong-pool", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp1"),
		deleting,
	}
	objects := append(derivedBaseObjects("clone", rsp, nodes...), cloneSourceObjects(replicas...)...)
	for _, object := range objects {
		if lvg, ok := object.(*snc.LVMVolumeGroup); ok && lvg.Name == "lvg-wrong-pool" {
			lvg.Status.ThinPools = append(lvg.Status.ThinPools, snc.LVMVolumeGroupThinPoolStatus{
				Name: "tp1", Ready: true, AvailableSpace: resource.MustParse("100Gi"),
			})
		}
	}
	result := filterDerived(t, newFakeClient(objects...), nodes...)
	require.NotNil(t, result.NodeNames)
	require.Equal(t, []string{"a"}, *result.NodeNames)
	require.Len(t, result.FailedNodes, len(nodes)-1)
	for _, node := range []string{"tie", "outdated", "shadow", "other-volume", "empty", "deleting"} {
		require.Contains(t, result.FailedNodes[node], "does not hold", node)
	}
	for _, node := range []string{"outside", "wrong-pool"} {
		require.Contains(t, result.FailedNodes[node], "not allowed", node)
	}
}

func TestFilterDerivedChecksThePoolHoldingData(t *testing.T) {
	for _, available := range []int64{oneGiB, hundredGiB} {
		t.Run(fmt.Sprintf("available=%d", available), func(t *testing.T) {
			rsp := derivedRSP("a")
			rsp.Spec.LVMVolumeGroups = append(rsp.Spec.LVMVolumeGroups,
				srv.ReplicatedStoragePoolLVMVolumeGroups{Name: "lvg-a", ThinPoolName: "tp1"})
			rsp.Status.EligibleNodes[0].LVMVolumeGroups = append(rsp.Status.EligibleNodes[0].LVMVolumeGroups,
				srv.ReplicatedStoragePoolEligibleNodeLVMVolumeGroup{Name: "lvg-a", ThinPoolName: "tp1", Ready: true})
			objects := derivedBaseObjects("restore", rsp, "a")
			lvg := objects[len(objects)-1].(*snc.LVMVolumeGroup)
			lvg.Status.ThinPools = append(lvg.Status.ThinPools, snc.LVMVolumeGroupThinPoolStatus{
				Name: "tp1", Ready: true, AllocatedSize: resource.MustParse("10Gi"), AvailableSpace: *resource.NewQuantity(available, resource.BinarySI),
			})
			objects = append(objects, restoreSourceObjects(readySnapshotEntry("a", "tp1"))...)
			result := filterDerived(t, newFakeClient(objects...), "a")
			require.NotNil(t, result.NodeNames)
			// tp0 has room for the claim in both cases, so the answer depends on tp1 alone.
			if available >= tenGiB {
				require.Equal(t, []string{"a"}, *result.NodeNames)
			} else {
				require.Empty(t, *result.NodeNames)
				require.Contains(t, result.FailedNodes["a"], "[space] pool lvg-a/tp1: free 1Gi, the Pod's PVCs in it request 10Gi (claim 10Gi)")
			}
		})
	}
}

func TestFilterDerivedNoSpaceExplainsEachNode(t *testing.T) {
	for _, source := range []string{"restore", "clone"} {
		t.Run(source, func(t *testing.T) {
			objects := derivedBaseObjects(source, derivedRSP("a", "b", "empty"), "a", "b", "empty")
			for _, object := range objects {
				if lvg, ok := object.(*snc.LVMVolumeGroup); ok && lvg.Name != "lvg-empty" {
					available := oneGiB
					if lvg.Name == "lvg-b" {
						available *= 2
					}
					lvg.Status.ThinPools[0].AvailableSpace = *resource.NewQuantity(available, resource.BinarySI)
				}
			}
			if source == "restore" {
				objects = append(objects, restoreSourceObjects(readySnapshotEntry("a", "tp0"), readySnapshotEntry("b", "tp0"))...)
			} else {
				objects = append(objects, cloneSourceObjects(
					sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"),
					sourceReplica("source-1", "b", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"),
				)...)
			}
			result := filterDerived(t, newFakeClient(objects...), "a", "b", "empty")
			require.NotNil(t, result.NodeNames)
			require.Empty(t, *result.NodeNames)
			require.Len(t, result.FailedNodes, 3)
			for _, node := range []string{"a", "b"} {
				require.Contains(t, result.FailedNodes[node], fmt.Sprintf("[space] pool lvg-%s/tp0: free %s, the Pod's PVCs in it request 10Gi (claim 10Gi)", node, map[string]string{"a": "1Gi", "b": "2Gi"}[node]), node)
			}
			require.Contains(t, result.FailedNodes["empty"], "does not hold")
			require.NotEqual(t, result.FailedNodes["a"], result.FailedNodes["b"])
		})
	}
}

// Two restores of one snapshot in one Pod ask for space in the pool holding the data, and the
// pool must hold both, the same as for ordinary PVCs of a Pod. With 15 GiB available each 10 GiB
// claim fits alone and the Pod does not; with 25 GiB it does. A dry run answers the same.
func TestFilterDerivedClaimsCountWithThePodsOtherClaims(t *testing.T) {
	for _, tc := range []struct {
		available int64
		passes    bool
	}{{15 * oneGiB, false}, {25 * oneGiB, true}} {
		for _, dryRun := range []bool{true, false} {
			objects := derivedBaseObjects("restore", derivedRSP("a"), "a")
			objects[len(objects)-1].(*snc.LVMVolumeGroup).Status.ThinPools[0].AvailableSpace = *resource.NewQuantity(tc.available, resource.BinarySI)
			second := derivedClaim("restore")
			second.Name = "claim-2"
			objects = append(objects, second)
			objects = append(objects, restoreSourceObjects(readySnapshotEntry("a", "tp0"))...)

			s := newTestScheduler(newFakeClient(objects...), newTestCache())
			s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
			nodes := []string{"a"}
			result := callFilter(t, s, ExtenderArgs{Pod: podWithPVCs("", "claim", "claim-2"), NodeNames: &nodes, DryRun: dryRun})
			require.NotNil(t, result.NodeNames)
			if tc.passes {
				require.Equal(t, nodes, *result.NodeNames, "available %d, dry run %v", tc.available, dryRun)
				continue
			}
			require.Empty(t, *result.NodeNames, "available %d, dry run %v", tc.available, dryRun)
			require.Contains(t, result.FailedNodes["a"],
				"[space] pool lvg-a/tp0: free 15Gi, the Pod's PVCs in it request 20Gi (claim 10Gi, claim-2 10Gi)",
				"dry run %v", dryRun)
		}
	}
}

type unavailableDerivedKindClient struct {
	client.Client
	kind string
}

func (c *unavailableDerivedKindClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if reflect.TypeOf(obj).Elem().Name() == c.kind || (c.kind != "" && obj.GetObjectKind().GroupVersionKind().Kind == c.kind) {
		return fmt.Errorf("no such kind: %s", c.kind)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}
func (c *unavailableDerivedKindClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if reflect.TypeOf(list).Elem().Name() == c.kind {
		return fmt.Errorf("no such kind: %s", c.kind)
	}
	return c.Client.List(ctx, list, opts...)
}

func TestFilterDerivedKindErrorsReachEveryNode(t *testing.T) {
	for _, kind := range []string{"VolumeSnapshot", "VolumeSnapshotContent", "ReplicatedVolumeSnapshot", "ReplicatedVolumeReplicaList"} {
		t.Run(kind, func(t *testing.T) {
			source := "restore"
			sources := restoreSourceObjects(readySnapshotEntry("a", "tp0"))
			if kind == "ReplicatedVolumeReplicaList" {
				source = "clone"
				sources = cloneSourceObjects(sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))
			}
			objects := append(derivedBaseObjects(source, derivedRSP("a", "b"), "a", "b"), sources...)
			cl := &unavailableDerivedKindClient{Client: newFakeClient(objects...), kind: kind}
			s := newTestScheduler(cl, newTestCache())
			s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
			nodes := []string{"a", "b"}
			args := ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes}
			result := callFilter(t, s, args)
			require.NotNil(t, result.NodeNames)
			require.Empty(t, *result.NodeNames)
			require.Len(t, result.FailedNodes, len(nodes))
			for _, node := range nodes {
				require.Contains(t, result.FailedNodes[node], "no such kind: "+kind, node)
			}
			// Once the optional kind can be read, the same scheduler must use it.
			cl.kind = ""
			result = callFilter(t, s, args)
			require.Equal(t, []string{"a"}, *result.NodeNames)
		})
	}
}

func TestFilterDerivedIgnoresForeignDrivers(t *testing.T) {
	for _, source := range []string{"restore", "clone"} {
		t.Run(source, func(t *testing.T) {
			var sources []client.Object
			if source == "restore" {
				sources = restoreSourceObjects(readySnapshotEntry("a", "tp0"))
				sources[1].(*snapshotv1.VolumeSnapshotContent).Spec.Driver = "foreign.csi.example.com"
			} else {
				sources = cloneSourceObjects(sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))
				sources[1].(*corev1.PersistentVolume).Spec.CSI.Driver = "foreign.csi.example.com"
			}
			objects := append(derivedBaseObjects(source, derivedRSP("a", "b"), "a", "b"), sources...)
			result := filterDerived(t, newFakeClient(objects...), "a", "b")
			require.NotNil(t, result.NodeNames)
			require.ElementsMatch(t, []string{"a", "b"}, *result.NodeNames)
			require.Empty(t, result.FailedNodes)
		})
	}
}

func TestFilterDerivedDataSourceRef(t *testing.T) {
	for _, source := range []string{"restore", "clone"} {
		t.Run(source, func(t *testing.T) {
			objects := derivedBaseObjects(source, derivedRSP("a", "b"), "a", "b")
			pvc := objects[0].(*corev1.PersistentVolumeClaim)
			pvc.Spec.DataSourceRef = &corev1.TypedObjectReference{
				APIGroup: pvc.Spec.DataSource.APIGroup, Kind: pvc.Spec.DataSource.Kind, Name: pvc.Spec.DataSource.Name,
			}
			pvc.Spec.DataSource = nil
			if source == "restore" {
				objects = append(objects, restoreSourceObjects(readySnapshotEntry("a", "tp0"))...)
			} else {
				objects = append(objects, cloneSourceObjects(sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))...)
			}
			result := filterDerived(t, newFakeClient(objects...), "a", "b")
			require.NotNil(t, result.NodeNames)
			require.Equal(t, []string{"a"}, *result.NodeNames)
		})
	}
}

// pointDataSourceRefTo moves the data source of the PVC from dataSource to dataSourceRef in
// namespace.
func pointDataSourceRefTo(pvc *corev1.PersistentVolumeClaim, namespace string) {
	pvc.Spec.DataSourceRef = &corev1.TypedObjectReference{
		APIGroup: pvc.Spec.DataSource.APIGroup, Kind: pvc.Spec.DataSource.Kind, Name: pvc.Spec.DataSource.Name,
		Namespace: &namespace,
	}
	pvc.Spec.DataSource = nil
}

// The answer for a PVC whose data source lies in another namespace: whatever state the source is
// in, the reason names only what the PVC itself names.
func unresolvedSourceInAnotherNamespace(source string) string {
	kind, name := "VolumeSnapshot", "source-snapshot"
	if source == "clone" {
		kind, name = "PersistentVolumeClaim", "source-claim"
	}
	return "[replicated] PVC claim: source data of PVC default/claim is not resolved yet: the data source " +
		kind + " elsewhere/" + name + " in another namespace is not resolved; see the scheduler extender log"
}

// A data source in another namespace is read in the namespace the reference names, and the PVC
// gets the same node requirement as with a source in its own namespace. Same-named sources live
// in both namespaces with their data on different nodes, so a source read in the PVC namespace
// gives the other node, and a PVC placed as an ordinary one gets both. Whether the PVC may use a
// source of another namespace is not the extender's to check.
func TestDerivedSourceInAnotherNamespace(t *testing.T) {
	const elsewhere = "elsewhere"
	for _, source := range []string{"restore", "clone"} {
		t.Run(source, func(t *testing.T) {
			objects := derivedBaseObjects(source, derivedRSP("a", "b"), "a", "b")
			pointDataSourceRefTo(objects[0].(*corev1.PersistentVolumeClaim), elsewhere)
			if source == "restore" {
				objects = append(objects, restoreSourceObjectsIn("default", "-default", readySnapshotEntry("b", "tp0"))...)
				objects = append(objects, restoreSourceObjectsIn(elsewhere, "-elsewhere", readySnapshotEntry("a", "tp0"))...)
			} else {
				objects = append(objects, cloneSourceObjectsIn("default", "-default",
					sourceReplicaOf("source-volume-default", "default-0", "b", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))...)
				objects = append(objects, cloneSourceObjectsIn(elsewhere, "-elsewhere",
					sourceReplicaOf("source-volume-elsewhere", "elsewhere-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))...)
			}
			s := newTestScheduler(newFakeClient(objects...), newTestCache())
			s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
			nodes := []string{"a", "b"}
			args := ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes}
			result := callFilter(t, s, args)
			require.NotNil(t, result.NodeNames)
			require.Equal(t, []string{"a"}, *result.NodeNames, "the node of the source in namespace %s", elsewhere)
			require.Len(t, result.FailedNodes, 1)
			// The node lacking the data is not named, nor are the nodes and pools that hold it:
			// the reason reaches the PVC owner, who may have no access to that namespace.
			require.Equal(t, "[replicated] PVC claim: the node does not hold the data of the source in another namespace",
				result.FailedNodes["b"])
			for _, detail := range []string{"node b", "node a", "lvg-", "tp0", "RSP"} {
				require.NotContains(t, result.FailedNodes["b"], detail)
			}
			priorities := callPrioritize(t, s, args)
			scores := map[string]int{}
			for _, priority := range priorities {
				scores[priority.Host] = priority.Score
			}
			require.Len(t, scores, 2)
			require.Greater(t, scores["a"], scores["b"], "the node holding the data of the source in namespace %s is preferred", elsewhere)
		})
	}
}

// A data source the reference names in another namespace, missing there while a same-named one
// lives in the PVC namespace, is a source that cannot be read: every node waits, the same as for
// a missing source in the PVC's own namespace (TestDerivedUnresolvedSourceWaits), but the reason
// does not carry the read error. The same-named source of the PVC namespace is not taken in its
// place.
func TestDerivedSourceMissingInAnotherNamespace(t *testing.T) {
	const elsewhere = "elsewhere"
	for _, source := range []string{"restore", "clone"} {
		t.Run(source, func(t *testing.T) {
			objects := derivedBaseObjects(source, derivedRSP("a", "b"), "a", "b")
			pointDataSourceRefTo(objects[0].(*corev1.PersistentVolumeClaim), elsewhere)
			var missing client.Object
			var name string
			if source == "restore" {
				objects = append(objects, restoreSourceObjects(readySnapshotEntry("a", "tp0"))...)
				missing, name = &snapshotv1.VolumeSnapshot{}, "source-snapshot"
			} else {
				objects = append(objects, cloneSourceObjects(sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))...)
				missing, name = &corev1.PersistentVolumeClaim{}, "source-claim"
			}
			cl := newFakeClient(objects...)
			readErr := cl.Get(context.Background(), client.ObjectKey{Namespace: elsewhere, Name: name}, missing)
			require.Error(t, readErr)
			result := filterDerived(t, cl, "a", "b")
			require.NotNil(t, result.NodeNames)
			require.Empty(t, *result.NodeNames, "every node waits")
			require.Len(t, result.FailedNodes, 2)
			for _, node := range []string{"a", "b"} {
				require.Equal(t, unresolvedSourceInAnotherNamespace(source), result.FailedNodes[node], node)
				require.NotContains(t, result.FailedNodes[node], readErr.Error(), node)
			}
		})
	}
}

// For a data source in another namespace, a source that exists but is not ready — a snapshot with
// no bound content or no ready replica snapshot, a source PVC that is not bound or has no
// up-to-date replica — gets an answer identical to a source that does not exist at all: the PVC
// owner, who reads the reasons, learns nothing of the objects of that namespace from them.
func TestDerivedSourceStateInAnotherNamespaceIsNotDisclosed(t *testing.T) {
	const elsewhere = "elsewhere"
	for _, tc := range []struct {
		name, source string
		objects      func() []client.Object
	}{
		{name: "snapshot has no bound content", source: "restore", objects: func() []client.Object {
			sources := restoreSourceObjectsIn(elsewhere, "-elsewhere", readySnapshotEntry("a", "tp0"))
			sources[0].(*snapshotv1.VolumeSnapshot).Status = nil
			return sources
		}},
		{name: "snapshot has no ready data", source: "restore", objects: func() []client.Object {
			return restoreSourceObjectsIn(elsewhere, "-elsewhere")
		}},
		{name: "source PVC is not bound", source: "clone", objects: func() []client.Object {
			sources := cloneSourceObjectsIn(elsewhere, "-elsewhere",
				sourceReplicaOf("source-volume-elsewhere", "elsewhere-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))
			sources[0].(*corev1.PersistentVolumeClaim).Spec.VolumeName = ""
			return sources
		}},
		{name: "source PVC has no ready data", source: "clone", objects: func() []client.Object {
			return cloneSourceObjectsIn(elsewhere, "-elsewhere")
		}},
	} {
		t.Run(tc.source+"/"+tc.name, func(t *testing.T) {
			filter := func(sources []client.Object) ExtenderFilterResult {
				objects := derivedBaseObjects(tc.source, derivedRSP("a", "b"), "a", "b")
				pointDataSourceRefTo(objects[0].(*corev1.PersistentVolumeClaim), elsewhere)
				return filterDerived(t, newFakeClient(append(objects, sources...)...), "a", "b")
			}
			missing := filter(nil)
			require.Equal(t, unresolvedSourceInAnotherNamespace(tc.source), missing.FailedNodes["a"], "the answer for a missing source")
			require.Equal(t, missing, filter(tc.objects()))
		})
	}
}

func TestFilterDerivedIncompleteSource(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func([]client.Object)
		reason string
	}{
		{name: "snapshot has no status", change: func(sources []client.Object) {
			sources[0].(*snapshotv1.VolumeSnapshot).Status = nil
		}, reason: "has no bound content"},
		{name: "content has no handle", change: func(sources []client.Object) {
			sources[1].(*snapshotv1.VolumeSnapshotContent).Status = nil
		}, reason: "has no snapshot handle"},
		{name: "content belongs to another snapshot", change: func(sources []client.Object) {
			sources[1].(*snapshotv1.VolumeSnapshotContent).Spec.VolumeSnapshotRef.UID = "other-uid"
		}, reason: "is not bound to VolumeSnapshot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sources := restoreSourceObjects(readySnapshotEntry("a", "tp0"))
			tc.change(sources)
			objects := append(derivedBaseObjects("restore", derivedRSP("a", "b"), "a", "b"), sources...)
			result := filterDerived(t, newFakeClient(objects...), "a", "b")
			require.NotNil(t, result.NodeNames)
			require.Empty(t, *result.NodeNames)
			for _, node := range []string{"a", "b"} {
				require.Contains(t, result.FailedNodes[node], tc.reason, node)
			}
		})
	}
}

// A source that cannot be resolved yet holds the Pod back on every node unless
// the volume may be placed anywhere: under Any the PVC is placed as an
// ordinary one. Prioritize agrees: no node is preferred for the source.
func TestDerivedUnresolvedSourceByVolumeAccess(t *testing.T) {
	for _, access := range []srv.ReplicatedStorageClassVolumeAccess{srv.VolumeAccessLocal, srv.VolumeAccessPreferablyLocal, srv.VolumeAccessEventuallyLocal, srv.VolumeAccessAny} {
		t.Run(string(access), func(t *testing.T) {
			sources := restoreSourceObjects(readySnapshotEntry("a", "tp0"))
			sources[0].(*snapshotv1.VolumeSnapshot).Status = nil
			objects := append(derivedBaseObjects("restore", derivedRSP("a", "b"), "a", "b"), sources...)
			objects[2].(*srv.ReplicatedStorageClass).Spec.VolumeAccess = access
			pvc := objects[0].(*corev1.PersistentVolumeClaim)
			s := newTestScheduler(newFakeClient(objects...), newTestCache())
			s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
			nodes := []string{"a", "b"}
			args := ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes}
			result := callFilter(t, s, args)
			require.NotNil(t, result.NodeNames)
			priorities := callPrioritize(t, s, args)
			require.Len(t, priorities, 2)
			require.Equal(t, priorities[0].Score, priorities[1].Score, "the unresolved source prefers no node")
			if access == srv.VolumeAccessAny {
				require.ElementsMatch(t, nodes, *result.NodeNames, "placed as an ordinary PVC")
				require.Empty(t, result.FailedNodes)
				return
			}
			require.Empty(t, *result.NodeNames)
			for _, node := range nodes {
				require.Contains(t, result.FailedNodes[node], "source data of PVC "+pvc.Namespace+"/"+pvc.Name+" is not resolved yet: ", node)
				require.Contains(t, result.FailedNodes[node], "has no bound content", node)
			}
		})
	}
}

// The cases left out of testdata/ordinary_answers.json: a new PVC with a data source under a
// volumeAccess other than Any, whose source cannot be read. Every node is refused, and the reason
// carries the error of reading the source, so it differs with what the cache can read.
func TestDerivedUnresolvedSourceWaits(t *testing.T) {
	var cases []ordinaryAnswerCase
	for _, tc := range claimAnswerCases() {
		if waitsForSource(tc) {
			cases = append(cases, tc)
		}
	}
	// Local, EventuallyLocal, PreferablyLocal and an empty volumeAccess, each with a snapshot and
	// a clone source.
	require.Len(t, cases, 8)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, missingKinds := range []bool{false, true} {
				t.Run(fmt.Sprintf("missing-kinds=%t", missingKinds), func(t *testing.T) {
					cl := newFakeClient(ordinaryAnswerObjects(tc)...)
					if missingKinds {
						cl = &unavailableSnapshotKindsClient{Client: cl}
					}
					// The error of reading the source with this very cache, as the reason must
					// carry it.
					var source client.Object
					var name, what string
					switch tc.source {
					case "snapshot":
						source, name, what = &snapshotv1.VolumeSnapshot{}, "source-snapshot", "VolumeSnapshot default/source-snapshot"
					case "clone":
						source, name, what = &corev1.PersistentVolumeClaim{}, "source-claim", "source PVC default/source-claim"
					}
					readErr := cl.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, source)
					require.Error(t, readErr)

					s := newTestScheduler(cl, newTestCache())
					s.targetProvisioners = []string{consts.SdsLocalVolumeProvisioner, consts.SdsReplicatedVolumeProvisioner}
					nodes := []string{"node-a", "node-b"}
					result := callFilter(t, s, ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes})
					require.NotNil(t, result.NodeNames)
					require.Empty(t, *result.NodeNames, "every node is refused")
					require.Len(t, result.FailedNodes, len(nodes))
					const reason = "[replicated] PVC claim: source data of PVC default/claim is not resolved yet: "
					for _, node := range nodes {
						message := result.FailedNodes[node]
						require.True(t, strings.HasPrefix(message, reason), "node %s: %q", node, message)
						tail := strings.TrimPrefix(message, reason)
						require.Equal(t, "unable to get "+what+": "+readErr.Error(), tail, "node %s", node)
					}
				})
			}
		})
	}
}

// A source that is read but holds no data yet: a snapshot with no replica snapshot in Ready, or a
// source volume with no Diskful replica in UpToDate. Under a volumeAccess other than Any the Pod
// waits on every node, as for a source that cannot be read: placing it now could put it on a node
// the data never comes to. Under Any it is placed as an ordinary PVC.
func TestDerivedNoReadySourceDataByVolumeAccess(t *testing.T) {
	sources := map[string]func() []client.Object{
		"restore": func() []client.Object {
			entry := readySnapshotEntry("a", "tp0")
			entry["state"] = "Lost"
			return restoreSourceObjects(entry)
		},
		"clone": func() []client.Object {
			return cloneSourceObjects(sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateOutdated, "tp0"))
		},
	}
	for _, source := range []string{"restore", "clone"} {
		for _, access := range []srv.ReplicatedStorageClassVolumeAccess{srv.VolumeAccessLocal, srv.VolumeAccessPreferablyLocal, srv.VolumeAccessEventuallyLocal, srv.VolumeAccessAny} {
			t.Run(source+"/"+string(access), func(t *testing.T) {
				objects := append(derivedBaseObjects(source, derivedRSP("a", "b"), "a", "b"), sources[source]()...)
				objects[2].(*srv.ReplicatedStorageClass).Spec.VolumeAccess = access
				nodes := []string{"a", "b"}
				result := filterDerived(t, newFakeClient(objects...), nodes...)
				require.NotNil(t, result.NodeNames)
				if access == srv.VolumeAccessAny {
					require.ElementsMatch(t, nodes, *result.NodeNames, "placed as an ordinary PVC")
					require.Empty(t, result.FailedNodes)
					return
				}
				require.Empty(t, *result.NodeNames, "every node is refused")
				require.Len(t, result.FailedNodes, len(nodes))
				for _, node := range nodes {
					require.Equal(t, "[replicated] PVC claim: source data of PVC default/claim is not resolved yet: no ready source data", result.FailedNodes[node], node)
				}
			})
		}
	}
}

// Under Local, a node holding the source data only in a pool the RSP does not allow is refused
// like a node holding none: for a source in another namespace the reason names neither the node,
// the pool nor the RSP.
func TestDerivedSourceInAnotherNamespaceDisallowedPool(t *testing.T) {
	objects := derivedBaseObjects("restore", derivedRSP("a", "b"), "a", "b")
	pointDataSourceRefTo(objects[0].(*corev1.PersistentVolumeClaim), "elsewhere")
	objects = append(objects, restoreSourceObjectsIn("elsewhere", "-elsewhere",
		readySnapshotEntry("a", "tp0"), readySnapshotEntry("b", "tp1"))...)
	result := filterDerived(t, newFakeClient(objects...), "a", "b")
	require.NotNil(t, result.NodeNames)
	require.Equal(t, []string{"a"}, *result.NodeNames)
	require.Equal(t, "[replicated] PVC claim: the node does not hold the data of the source in another namespace",
		result.FailedNodes["b"])
	for _, detail := range []string{"RSP", "tp1", "lvg-b", "not allowed"} {
		require.NotContains(t, result.FailedNodes["b"], detail)
	}
}

// filterDerivedSpace filters nodes a and b for the PVC restored from a snapshot in namespace whose
// data is on dataNode, under access; with ordinary, the Pod also has the PVC aaa of the same class,
// which sorts before it, has no data source and so may take the pool holding the data. In mode "no
// space" every pool has free space left; in mode "pool not ready" the thin pool holding the data
// is not ready; in mode "LVG not ready" the LVMVolumeGroup of node a is not ready, whichever node
// holds the data, and every other pool has free space left.
func filterDerivedSpace(t *testing.T, namespace string, access srv.ReplicatedStorageClassVolumeAccess, mode, dataNode string, free int64, ordinary bool) ExtenderFilterResult {
	t.Helper()
	objects := derivedBaseObjects("restore", derivedRSP("a", "b"), "a", "b")
	objects[2].(*srv.ReplicatedStorageClass).Spec.VolumeAccess = access
	for _, object := range objects {
		lvg, ok := object.(*snc.LVMVolumeGroup)
		if !ok {
			continue
		}
		switch mode {
		case "no space":
			lvg.Status.ThinPools[0].AvailableSpace = *resource.NewQuantity(free, resource.BinarySI)
		case "pool not ready":
			if lvg.Name == "lvg-"+dataNode {
				lvg.Status.ThinPools[0].Ready = false
				lvg.Status.ThinPools[0].Message = "agent-message"
			}
		case "LVG not ready":
			if lvg.Name == "lvg-a" {
				lvg.Status.Phase = snc.PhaseNotReady
			} else {
				lvg.Status.ThinPools[0].AvailableSpace = *resource.NewQuantity(free, resource.BinarySI)
			}
		}
	}
	if namespace == "default" {
		objects = append(objects, restoreSourceObjects(readySnapshotEntry(dataNode, "tp0"))...)
	} else {
		pointDataSourceRefTo(objects[0].(*corev1.PersistentVolumeClaim), namespace)
		objects = append(objects, restoreSourceObjectsIn(namespace, "-"+namespace, readySnapshotEntry(dataNode, "tp0"))...)
	}
	claims := []string{"claim"}
	if ordinary {
		objects = append(objects, pendingPVCWithSize("aaa", "default", "class", tenGiB))
		claims = []string{"aaa", "claim"}
	}
	s := newTestScheduler(newFakeClient(objects...), newTestCache())
	s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
	nodes := []string{"a", "b"}
	return callFilter(t, s, ExtenderArgs{Pod: podWithPVCs("", claims...), NodeNames: &nodes})
}

// reasonsAndPlaced sums up an answer the way the scheduler shows it to the PVC owner: it groups
// the reasons by text, so they are the multiset of reasons, sorted, with the number of nodes that
// passed.
func reasonsAndPlaced(t *testing.T, result ExtenderFilterResult) ([]string, int) {
	t.Helper()
	require.NotNil(t, result.NodeNames)
	reasons := make([]string, 0, len(result.FailedNodes))
	for _, reason := range result.FailedNodes {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons)
	return reasons, len(*result.NodeNames)
}

// For a data source in another namespace the reasons on space name neither the pool holding the
// data, its free space nor why its space cannot be read: which node holds the data and how full
// its pool is cannot be told from the answer. The answers for data on a and on b are compared as
// the multiset of reasons. The pool is left unnamed for every PVC of the Pod in it: an ordinary
// PVC that sorts first and shares the pool holding the data does not bring its name back, and the
// reason of the node holding the data is checked word for word, since when no pool has space the
// multisets under EventuallyLocal are equal even with that pool named on both nodes. Under Local
// the reasons of the ordinary PVC may name the pool of a node without the data and so tell that
// node apart, which the reasons of the PVC with the source cannot hide; there with an ordinary PVC
// only the reasons of the node holding the data are compared. The same PVC with its source in its
// own namespace keeps the detailed reasons.
func TestDerivedSourceInAnotherNamespaceSpaceIsNotDisclosed(t *testing.T) {
	for _, ordinary := range []bool{false, true} {
		request := "10Gi (claim 10Gi)"
		if ordinary {
			request = "20Gi (aaa 10Gi, claim 10Gi)"
		}
		noSpaceReason := "[space] pool of a PVC whose data source is in another namespace: not enough free space, the Pod's PVCs in it request " + request
		const notReadyReason = "[space] error checking space in a pool of a PVC whose data source is in another namespace"
		for _, access := range []srv.ReplicatedStorageClassVolumeAccess{srv.VolumeAccessLocal, srv.VolumeAccessEventuallyLocal} {
			for _, mode := range []string{"no space", "pool not ready"} {
				name := string(access) + "/" + mode
				if ordinary {
					name += "/with an ordinary PVC first"
				}
				t.Run(name, func(t *testing.T) {
					onA := filterDerivedSpace(t, "elsewhere", access, mode, "a", oneGiB, ordinary)
					onB := filterDerivedSpace(t, "elsewhere", access, mode, "b", oneGiB, ordinary)
					compareMultisets := !ordinary || access == srv.VolumeAccessEventuallyLocal
					if compareMultisets {
						reasonsA, placedA := reasonsAndPlaced(t, onA)
						reasonsB, placedB := reasonsAndPlaced(t, onB)
						require.Equal(t, reasonsA, reasonsB, "data on a and on b")
						require.Equal(t, placedA, placedB, "data on a and on b")
					}

					want := noSpaceReason
					if mode == "pool not ready" {
						want = notReadyReason
					} else if compareMultisets {
						require.Equal(t, onA, filterDerivedSpace(t, "elsewhere", access, mode, "a", 2*oneGiB, ordinary), "1Gi and 2Gi free")
					}
					require.Equal(t, want, onA.FailedNodes["a"], "the node holding the data")
					require.Equal(t, want, onB.FailedNodes["b"], "the node holding the data")
					for _, detail := range []string{"lvg-", "tp0", "free 1Gi", "not ready", "agent-message"} {
						require.NotContains(t, onA.FailedNodes["a"], detail)
					}

					own := filterDerivedSpace(t, "default", access, mode, "a", oneGiB, ordinary)
					if mode == "no space" {
						require.Equal(t, "[space] pool lvg-a/tp0: free 1Gi, the Pod's PVCs in it request "+request, own.FailedNodes["a"])
					} else {
						require.Contains(t, own.FailedNodes["a"], "[space] error checking space for LVG lvg-a: ")
						require.Contains(t, own.FailedNodes["a"], "agent-message")
					}
				})
			}
		}
	}
}

// A node holding the source data whose LVMVolumeGroup is not ready has no candidate pool, the same
// as any other node with no ready pool of the RSP. For a data source in another namespace the
// reason of such a node names neither the node, the RSP nor the volume group: under Local the
// node holding the data is not named, and under EventuallyLocal the answers for data on a and on
// b are the same. The same PVC with its source in its own namespace gets the reason of any PVC.
func TestDerivedSourceInAnotherNamespaceLVGNotReady(t *testing.T) {
	const reason = "[replicated] PVC claim: the node has no ready pool for a PVC whose data source is in another namespace"
	for _, access := range []srv.ReplicatedStorageClassVolumeAccess{srv.VolumeAccessLocal, srv.VolumeAccessEventuallyLocal} {
		t.Run(string(access), func(t *testing.T) {
			onA := filterDerivedSpace(t, "elsewhere", access, "LVG not ready", "a", oneGiB, false)
			require.Equal(t, reason, onA.FailedNodes["a"], "the node holding the data")
			for _, detail := range []string{"on node", "RSP", "lvg-", "NotReady", "phase"} {
				require.NotContains(t, onA.FailedNodes["a"], detail)
			}
			if access == srv.VolumeAccessEventuallyLocal {
				onB := filterDerivedSpace(t, "elsewhere", access, "LVG not ready", "b", oneGiB, false)
				require.Equal(t, reason, onB.FailedNodes["a"], "a node without the data")
				reasonsA, placedA := reasonsAndPlaced(t, onA)
				reasonsB, placedB := reasonsAndPlaced(t, onB)
				require.Equal(t, reasonsA, reasonsB, "data on a and on b")
				require.Equal(t, placedA, placedB, "data on a and on b")
			}

			own := filterDerivedSpace(t, "default", access, "LVG not ready", "a", oneGiB, false)
			require.Equal(t, "[replicated] PVC claim: no LVG from RSP pool found on node a", own.FailedNodes["a"])
		})
	}
}
