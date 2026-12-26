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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

func TestLLVDeletionHeldSource(t *testing.T) {
	const foreign = "storage.deckhouse.io/sds-local-volume-csi"
	since := time.Unix(1_700_000_000, 0)
	elected := make(chan struct{})
	close(elected)

	llv := func(readyReason string, finalizers ...string) *v1alpha1.LVMLogicalVolume {
		v := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "llv", DeletionTimestamp: &metav1.Time{Time: since}, Finalizers: finalizers}}
		v.Spec.LVMVolumeGroupName = "vg-a"
		if readyReason != "" {
			v.Status = &v1alpha1.LVMLogicalVolumeStatus{Conditions: []metav1.Condition{{Type: conditions.TypeReady, Status: metav1.ConditionFalse, Reason: readyReason}}}
		}
		return v
	}
	lvg := func(nodeReason string) *v1alpha1.LVMVolumeGroup {
		g := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "vg-a"}}
		g.Spec.Local.NodeName = "node-1"
		if nodeReason != "" {
			g.Status.Conditions = []metav1.Condition{{Type: internal.TypeNodeReady, Status: metav1.ConditionFalse, Reason: nodeReason}}
		}
		return g
	}
	alive := llv(conditions.ReasonReconcileFailed, internal.AgentFinalizer)
	alive.DeletionTimestamp = nil
	recorded := llv(conditions.ReasonDeleting, internal.AgentFinalizer)
	recorded.Status.NodeName = "node-2"

	erasing := func(node string) *v1alpha1.LVMLogicalVolume {
		v := llv("Cleaning", internal.AgentFinalizer)
		v.Name, v.Status.NodeName = "erasing", node
		return v
	}

	released := llv(conditions.ReasonDeleting, internal.AgentFinalizer)
	released.Status.Conditions[0].Message = v1alpha1.WaitingForFinalizersMessage + " " + foreign + " to be removed"

	held := func(reason, node string) []monitoring.LLVDeletionHeld {
		return []monitoring.LLVDeletionHeld{{Name: "llv", LVG: "vg-a", Node: node, Reason: reason, Since: 1_700_000_000}}
	}

	for _, tc := range []struct {
		name    string
		objects []client.Object
		want    []monitoring.LLVDeletionHeld
	}{
		{"the Volume Group is not found", []client.Object{lvg(""), llv(conditions.ReasonDeleting, internal.AgentFinalizer)}, held("Unconfirmed", "node-1")},
		{"a finalizer of another controller", []client.Object{lvg(""), llv(conditions.ReasonDeleting, internal.AgentFinalizer, foreign)}, held("ForeignFinalizers", "node-1")},
		{"the removal failed", []client.Object{lvg(""), llv(conditions.ReasonReconcileFailed, internal.AgentFinalizer)}, held("Failed", "node-1")},
		{"the agent is silent", []client.Object{lvg(""), llv("", internal.AgentFinalizer)}, held("NotReported", "node-1")},
		{"the volume was created on another node", []client.Object{lvg(""), recorded}, held("Unconfirmed", "node-2")},
		{"no LVMVolumeGroup", []client.Object{recorded}, held("Unconfirmed", "node-2")},
		{"no LVMVolumeGroup and no node", []client.Object{llv(conditions.ReasonDeleting, internal.AgentFinalizer)}, held("Unconfirmed", "")},
		{"the data is being erased", []client.Object{lvg(""), llv("Cleaning", internal.AgentFinalizer)}, nil},
		{"waits until the agent erases another volume", []client.Object{lvg(""), llv(conditions.ReasonReconciled, internal.AgentFinalizer), erasing("node-1")}, nil},
		{"released by its consumer, waits until the agent erases another volume", []client.Object{lvg(""), released, erasing("node-1")}, nil},
		{"released by its consumer, the agent does nothing", []client.Object{lvg(""), released}, held("NotReported", "node-1")},
		{"the agent of another node erases a volume", []client.Object{lvg(""), llv(conditions.ReasonReconciled, internal.AgentFinalizer), erasing("node-2")}, held("NotReported", "node-1")},
		{"held while the agent erases another volume", []client.Object{lvg(""), llv(conditions.ReasonDeleting, internal.AgentFinalizer), erasing("node-1")}, held("Unconfirmed", "node-1")},
		{"the node is not in the cluster", []client.Object{lvg("MissingNode"), llv(conditions.ReasonDeleting, internal.AgentFinalizer)}, nil},
		{"the volume is not being deleted", []client.Object{lvg(""), alive}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := fake.NewClientBuilder().WithScheme(lvgReadinessScheme(t)).WithObjects(tc.objects...).Build()
			assert.Equal(t, tc.want, llvDeletionHeldSource(cl, elected, logger.NewNop())())
			assert.Empty(t, llvDeletionHeldSource(cl, make(chan struct{}), logger.NewNop())(), "before the election")
		})
	}
}
