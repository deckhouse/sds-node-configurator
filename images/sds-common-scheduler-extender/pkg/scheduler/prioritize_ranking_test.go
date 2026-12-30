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

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

func TestPrioritize_EligibleNodesWithDifferentPools(t *testing.T) {
	nodes := []string{"n0", "n1", "n2", "n3"}
	objects := []client.Object{
		testNewControlPlaneMC(),
		localSCWithLVGs("local", "l-n0", "l-n1", "l-n2", "l-n3"),
		pendingPVCWithSize("local", "default", "local", tenGiB),
		testSC("fast", consts.SdsReplicatedVolumeProvisioner),
		testSC("slow", consts.SdsReplicatedVolumeProvisioner),
		testRSC("fast", srv.VolumeAccessPreferablyLocal, "pool-a"),
		testRSC("slow", srv.VolumeAccessPreferablyLocal, "pool-bc"),
		testRSP("pool-a", srv.ReplicatedStoragePoolTypeLVM, "a-n0", "a-n1", "a-n2", "a-n3"),
		testRSP("pool-bc", srv.ReplicatedStoragePoolTypeLVM, "bc-n0", "bc-n1", "bc-n2", "bc-n3"),
		testBoundPVC("a", "default", "fast", "pv-a"), testPV("pv-a", "pv-a"),
		testBoundPVC("b", "default", "slow", "pv-b"), testPV("pv-b", "pv-b"),
		testBoundPVC("c", "default", "slow", "pv-c"), testPV("pv-c", "pv-c"),
		testRV("pv-a", []srv.DatameshMember{diskfulMember("n1"), diskfulMember("n3")}),
		testRV("pv-b", []srv.DatameshMember{diskfulMember("n2"), diskfulMember("n3")}),
		testRV("pv-c", []srv.DatameshMember{diskfulMember("n2"), diskfulMember("n3")}),
	}
	for i, node := range nodes {
		localFree := []int64{100, 70, 15, 20}[i]
		aFree := []int64{90, 90, 5, 5}[i]
		objects = append(objects, testNode(node, true),
			readyLVGOnNode("l-"+node, node, hundredGiB, localFree*oneGiB),
			readyLVGOnNode("a-"+node, node, hundredGiB, aFree*oneGiB),
			readyLVGOnNode("bc-"+node, node, hundredGiB, 5*oneGiB))
	}

	for _, tc := range []struct {
		name string
		pvcs []string
		want HostPriorityList
	}{
		// After the local request the pools have 90, 60, 5 and 10 percent left.
		{"local", []string{"local"}, HostPriorityList{
			{Host: "n0", Score: 6}, {Host: "n1", Score: 6}, {Host: "n2", Score: 2}, {Host: "n3", Score: 3},
		}},
		// n0 averages (90+5+5)/3 = 33 -> 5. n1 excludes A: 5 -> 2, raised to 3 by its replica.
		// n2 and n3 win on replicas alone: 10*2/3 and 10*3/3.
		{"replicated", []string{"a", "b", "c"}, HostPriorityList{
			{Host: "n0", Score: 5}, {Host: "n1", Score: 3}, {Host: "n2", Score: 6}, {Host: "n3", Score: 10},
		}},
		// n0 averages 190/4 = 47 -> 6. n1 averages (60+5+5)/3 = 23 -> 5.
		// Counting A as zero on n1 would give 70/4 = 17 -> 4.
		{"mixed", []string{"local", "a", "b", "c"}, HostPriorityList{
			{Host: "n0", Score: 6}, {Host: "n1", Score: 5}, {Host: "n2", Score: 6}, {Host: "n3", Score: 10},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScheduler(newFakeClient(objects...), newTestCache())
			s.targetProvisioners = []string{consts.SdsLocalVolumeProvisioner, consts.SdsReplicatedVolumeProvisioner}
			pod := podWithPVCs("", tc.pvcs...)
			filtered := callFilter(t, s, ExtenderArgs{Pod: pod, NodeNames: &nodes})
			require.NotNil(t, filtered.NodeNames)
			require.ElementsMatch(t, nodes, *filtered.NodeNames, "failed nodes: %v", filtered.FailedNodes)
			got := callPrioritize(t, s, ExtenderArgs{Pod: pod, NodeNames: filtered.NodeNames})
			require.ElementsMatch(t, tc.want, got)
		})
	}
}
