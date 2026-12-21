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

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

func discardConflicts(_ []string, err error) error { return err }

func classLabels(uid string) map[string]string {
	return map[string]string{v1alpha1.LocalStorageClassUIDLabel: uid}
}

// lvgOfClass is an LVMVolumeGroup on node-0 marked as the storage of the class
// uid ("" for none).
func lvgOfClass(name, vg, uid string) v1alpha1.LVMVolumeGroup {
	lvg := lvgOnNode(name, "node-0", vg, v1alpha1.PhaseReady)
	if uid != "" {
		lvg.Labels = classLabels(uid)
	}
	return lvg
}

func TestMatchConfiguredLVGWithExistingOneKeepsToItsClass(t *testing.T) {
	configured := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Labels: classLabels("uid-new")},
		Spec:       v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "lsc-3fa9c0d27e", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-0"}},
	}

	own := lvgOfClass("own", "lsc-3fa9c0d27e", "uid-new")
	assert.Equal(t, "own", matchConfiguredLVGWithExistingOne(configured, lvgsByName(own)).Name)

	foreign := lvgOfClass("old", "lsc-3fa9c0d27e", "uid-old")
	assert.Nil(t, matchConfiguredLVGWithExistingOne(configured, lvgsByName(foreign)), "a group of another class is not taken over")
	assert.Equal(t, "old", findLVGOfAnotherClass(configured, lvgsByName(foreign)).Name)

	unmarked := lvgOfClass("plain", "lsc-3fa9c0d27e", "")
	assert.Equal(t, "plain", matchConfiguredLVGWithExistingOne(configured, lvgsByName(unmarked)).Name, "an unmarked group is matched as before")

	// A set that is not a class's does not take over a class's group either.
	userSet := &v1alpha1.LVMVolumeGroup{Spec: configured.Spec}
	assert.Nil(t, matchConfiguredLVGWithExistingOne(userSet, lvgsByName(own)))
}

// A class deleted and created again under the same name has another UID; a
// group of the old one left on a node under the same Volume Group name must
// not become the new set's, and nothing is created next to it.
func TestReconcileLVMVolumeGroupSetReportsAGroupOfAnotherClass(t *testing.T) {
	ctx := context.Background()
	cl := newFakeClientWithLVGSetStatus()

	for _, name := range []string{"node-0", "node-1"} {
		require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"set": "set-a"}}}))
	}
	lvgSet := blockLVGSet("set-a", "vg")
	lvgSet.Spec.LVGTemplate.Metadata.Labels = classLabels("uid-new")
	require.NoError(t, cl.Create(ctx, lvgSet))
	old := lvgOfClass("old-0", "vg", "uid-old")
	require.NoError(t, cl.Create(ctx, &old))

	_, err := reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), lvgSet)
	require.NoError(t, err)

	stored := &v1alpha1.LVMVolumeGroupSet{}
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(lvgSet), stored))
	assert.Equal(t, phaseNotCreated, stored.Status.Phase)
	assert.Contains(t, stored.Status.Reason, "old-0 on the node node-0")
	assert.Equal(t, []v1alpha1.LVMVolumeGroupSetStatusLVG{{LVMVolumeGroupName: "set-a-0", NodeName: "node-1"}}, stored.Status.CreatedLVGs,
		"the other class's group is not listed; the free node gets one")
	assert.Equal(t, 2, stored.Status.DesiredLVMVolumeGroupsCount)

	var all v1alpha1.LVMVolumeGroupList
	require.NoError(t, cl.List(ctx, &all))
	assert.Len(t, all.Items, 2, "nothing is created next to the other class's group")
	kept := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "old-0"}, kept))
	assert.Equal(t, "uid-old", kept.Labels[v1alpha1.LocalStorageClassUIDLabel], "and it is left as it was")

	// Once the old group is gone, the set takes the node.
	require.NoError(t, cl.Delete(ctx, kept))
	_, err = reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), stored)
	require.NoError(t, err)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(lvgSet), stored))
	assert.Equal(t, phaseCreated, stored.Status.Phase)
	assert.Len(t, stored.Status.CreatedLVGs, 2)
}

// A group the set listed that is then marked as another class's drops out of
// the set's status; relabelled back, it is the set's again.
func TestSetLVMVolumeGroupSetLVGsFollowsTheClassLabel(t *testing.T) {
	lvgSet := blockLVGSet("set-a", "vg")
	lvgSet.Spec.LVGTemplate.Metadata.Labels = classLabels("uid-new")
	lvgSet.Status.CreatedLVGs = []v1alpha1.LVMVolumeGroupSetStatusLVG{{LVMVolumeGroupName: "set-a-0", NodeName: "node-0"}}
	nodes := nodesByName("node-0")

	foreign := lvgOfClass("set-a-0", "vg", "uid-old")
	setLVMVolumeGroupSetLVGs(lvgSet, lvgsByName(foreign), nodes, nodeNames(nodes))
	assert.Empty(t, lvgSet.Status.CreatedLVGs)

	own := lvgOfClass("set-a-0", "vg", "uid-new")
	setLVMVolumeGroupSetLVGs(lvgSet, lvgsByName(own), nodes, nodeNames(nodes))
	assert.Equal(t, []v1alpha1.LVMVolumeGroupSetStatusLVG{{LVMVolumeGroupName: "set-a-0", NodeName: "node-0"}}, lvgSet.Status.CreatedLVGs)
}
