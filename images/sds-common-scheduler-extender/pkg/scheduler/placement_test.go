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
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

// twoPoolObjects is node-a with two thick volume groups of one RSP, lvg-a first, and the Pod's new
// EventuallyLocal PVCs, which claim space on the node the Pod runs on.
func twoPoolObjects(rspLVGs []string, freeA, freeB int64, pvcs map[string]int64) []client.Object {
	objects := []client.Object{
		testSC("class", consts.SdsReplicatedVolumeProvisioner),
		testRSC("class", srv.VolumeAccessEventuallyLocal, "pool"),
		testRSP("pool", srv.ReplicatedStoragePoolTypeLVM, rspLVGs...),
		readyLVGOnNode("lvg-a", "node-a", hundredGiB, freeA),
		readyLVGOnNode("lvg-b", "node-a", hundredGiB, freeB),
		testNode("node-a", true),
		testNewControlPlaneMC(),
	}
	for name, size := range pvcs {
		objects = append(objects, pendingPVCWithSize(name, "default", "class", size))
	}
	return objects
}

func pvcNames(pvcs map[string]int64) []string {
	names := make([]string, 0, len(pvcs))
	for name := range pvcs {
		names = append(names, name)
	}
	return names
}

func nodeAScore(t *testing.T, pvcs []string, objects ...client.Object) int {
	t.Helper()
	s := newTestScheduler(newFakeClient(objects...), newTestCache())
	s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
	nodes := []string{"node-a"}
	scores := callPrioritize(t, s, ExtenderArgs{Pod: podWithPVCs("", pvcs...), NodeNames: &nodes})
	require.Len(t, scores, 1)
	return scores[0].Score
}

// A new ordinary PVC may take any pool of the RSP on the node, not only the first one: the node
// passes when only the second volume group has room, and prioritize scores it by that pool.
func TestReplicatedPVCTakesAnyPoolOfTheRSPOnTheNode(t *testing.T) {
	pvcs := map[string]int64{"claim": tenGiB}
	objects := twoPoolObjects([]string{"lvg-a", "lvg-b"}, oneGiB, 50*oneGiB, pvcs)

	require.Empty(t, filterNodeA(t, pvcNames(pvcs), false, objects...))

	byB := nodeAScore(t, pvcNames(pvcs), twoPoolObjects([]string{"lvg-b"}, oneGiB, 50*oneGiB, pvcs)...)
	byA := nodeAScore(t, pvcNames(pvcs), twoPoolObjects([]string{"lvg-a"}, oneGiB, 50*oneGiB, pvcs)...)
	require.NotEqual(t, byA, byB, "the pools must score differently for the test to tell them apart")
	require.Equal(t, byB, nodeAScore(t, pvcNames(pvcs), objects...))
}

// Two PVCs of the Pod on a node with two pools are placed greedily, each in the pool with the most
// space left after the PVCs before it: 6Gi to lvg-a (10Gi free), then 6Gi to lvg-b (8Gi free
// against 4Gi left in lvg-a). Both in one pool would not fit. Prioritize scores the same pools.
func TestReplicatedPVCsOfThePodArePlacedGreedily(t *testing.T) {
	pvcs := map[string]int64{"pvc-1": 6 * oneGiB, "pvc-2": 6 * oneGiB}
	objects := twoPoolObjects([]string{"lvg-a", "lvg-b"}, tenGiB, 8*oneGiB, pvcs)
	require.Empty(t, filterNodeA(t, pvcNames(pvcs), false, objects...))

	ctx := context.Background()
	log, _ := logger.NewLogger("0")
	cl := newFakeClient(objects...)
	replicated := map[string]*corev1.PersistentVolumeClaim{}
	requests := map[string]PVCRequest{}
	for name, size := range pvcs {
		pvc := &corev1.PersistentVolumeClaim{}
		require.NoError(t, cl.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, pvc))
		replicated[name] = pvc
		requests[name] = PVCRequest{DeviceType: consts.Thick, RequestedSize: size}
	}
	scs := map[string]*storagev1.StorageClass{"class": testSC("class", consts.SdsReplicatedVolumeProvisioner)}
	want := []poolClaim{
		{pvc: "pvc-1", key: cache.StoragePoolKey{LVGName: "lvg-a"}, size: 6 * oneGiB},
		{pvc: "pvc-2", key: cache.StoragePoolKey{LVGName: "lvg-b"}, size: 6 * oneGiB},
	}
	ok, reason, claims := filterReplicatedOnNode(ctx, log, cl, "node-a", testNode("node-a", true), replicated, scs, requests)
	require.True(t, ok, reason)
	require.Equal(t, want, claims)

	placements := resolveReplicatedPlacements(ctx, log, cl, testReplicaReader(), replicated, scs, requests)
	scored, unplaced, _, _ := scoreReplicatedPlacements(ctx, log, cl, newTestCache(), "node-a", placements, nil, nil)
	require.Zero(t, unplaced)
	require.ElementsMatch(t, want, scored)
}

// derivedAt returns the objects of a restore or a clone with data on node a, an RSP pool on node b
// too, and the given volumeAccess.
func derivedAt(source string, access srv.ReplicatedStorageClassVolumeAccess) []client.Object {
	objects := derivedBaseObjects(source, derivedRSP("a", "b"), "a", "b")
	objects[2].(*srv.ReplicatedStorageClass).Spec.VolumeAccess = access
	if source == "restore" {
		return append(objects, restoreSourceObjects(readySnapshotEntry("a", "tp0"))...)
	}
	return append(objects, cloneSourceObjects(sourceReplica("source-0", "a", srv.ReplicaTypeDiskful, srv.DiskStateUpToDate, "tp0"))...)
}

// Under PreferablyLocal a restore or a clone may run anywhere, and the node holding the source
// data gets the locality bonus a bound volume's replica node gets. Under Local the node without
// the data is rejected.
func TestDerivedPVCLocalityAtAnyVolumeAccess(t *testing.T) {
	for _, source := range []string{"restore", "clone"} {
		t.Run(source, func(t *testing.T) {
			objects := derivedAt(source, srv.VolumeAccessPreferablyLocal)
			result := filterDerived(t, newFakeClient(objects...), "a", "b")
			require.NotNil(t, result.NodeNames)
			require.ElementsMatch(t, []string{"a", "b"}, *result.NodeNames, "%v", result.FailedNodes)

			s := newTestScheduler(newFakeClient(objects...), newTestCache())
			s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}
			nodes := []string{"a", "b"}
			got := map[string]int{}
			for _, hp := range callPrioritize(t, s, ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes}) {
				got[hp.Host] = hp.Score
			}
			require.Equal(t, 10, got["a"], "the node holding the source data gets the locality bonus")
			require.Less(t, got["b"], 10)

			result = filterDerived(t, newFakeClient(derivedAt(source, srv.VolumeAccessLocal)...), "a", "b")
			require.Equal(t, []string{"a"}, *result.NodeNames)
			require.Contains(t, result.FailedNodes["b"], "node b does not hold ready source data")
		})
	}
}

// countingGetClient counts the reads of one kind.
type countingGetClient struct {
	client.Client
	kind  string
	calls atomic.Int32
}

func (c *countingGetClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if reflect.TypeOf(obj).Elem().Name() == c.kind {
		c.calls.Add(1)
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// The source data of a derived PVC does not depend on the node: filter and prioritize read it once
// per request, however many nodes they check.
func TestDerivedSourceIsReadOncePerRequest(t *testing.T) {
	nodes := []string{"a", "b", "c"}
	objects := append(derivedBaseObjects("restore", derivedRSP(nodes...), nodes...), restoreSourceObjects(readySnapshotEntry("a", "tp0"))...)
	cl := &countingGetClient{Client: newFakeClient(objects...), kind: "VolumeSnapshot"}
	s := newTestScheduler(cl, newTestCache())
	s.targetProvisioners = []string{consts.SdsReplicatedVolumeProvisioner}

	result := callFilter(t, s, ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes})
	require.Equal(t, []string{"a"}, *result.NodeNames)
	require.EqualValues(t, 1, cl.calls.Load(), "filter")

	callPrioritize(t, s, ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes})
	require.EqualValues(t, 2, cl.calls.Load(), "prioritize")
}
