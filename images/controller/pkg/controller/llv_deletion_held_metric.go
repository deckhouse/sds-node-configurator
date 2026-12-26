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
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

const (
	// The agent waits for the finalizers of other controllers.
	deletionHeldForeignFinalizers = "ForeignFinalizers"
	// The agent has nothing to confirm that the Logical Volume is gone.
	deletionHeldUnconfirmed = "Unconfirmed"
	// The agent failed to remove the Logical Volume.
	deletionHeldFailed = "Failed"
	// The agent has said nothing about the deletion.
	deletionHeldNotReported = "NotReported"

	// reasonCleaning mirrors ReasonCleaning of the agent.
	reasonCleaning = "Cleaning"

	// reasonMissingNode is set on NodeReady by the SdsInfraWatcher.
	reasonMissingNode = "MissingNode"
)

func RunLLVDeletionHeldMetric(mgr manager.Manager, log logger.Logger) error {
	return monitoring.RegisterLLVDeletionHeld(ctrlmetrics.Registry, llvDeletionHeldSource(mgr.GetClient(), mgr.Elected(), log.Named("llv-deletion-held-metric")))
}

func llvDeletionHeldSource(cl client.Reader, elected <-chan struct{}, log logger.Logger) func() []monitoring.LLVDeletionHeld {
	return func() []monitoring.LLVDeletionHeld {
		select {
		case <-elected:
		default:
			return nil
		}

		ctx, cancel := context.WithTimeout(context.Background(), lvgReadyListTimeout)
		defer cancel()

		llvs := &v1alpha1.LVMLogicalVolumeList{}
		if err := cl.List(ctx, llvs, client.UnsafeDisableDeepCopy); err != nil {
			log.Error("unable to list the LVMLogicalVolumes", logger.Err(err))
			return nil
		}
		lvgList := &v1alpha1.LVMVolumeGroupList{}
		if err := cl.List(ctx, lvgList, client.UnsafeDisableDeepCopy); err != nil {
			log.Error("unable to list the LVMVolumeGroups", logger.Err(err))
			return nil
		}
		lvgs := make(map[string]*v1alpha1.LVMVolumeGroup, len(lvgList.Items))
		for i := range lvgList.Items {
			lvgs[lvgList.Items[i].Name] = &lvgList.Items[i]
		}

		// An agent erases a few volumes at a time, and the others wait for it.
		erasingNodes := make(map[string]struct{})
		for i := range llvs.Items {
			if llv := &llvs.Items[i]; llv.DeletionTimestamp != nil && deletionHeldReason(llv) == "" {
				erasingNodes[volumeNode(llv, volumeLVG(llv, lvgs))] = struct{}{}
			}
		}

		var result []monitoring.LLVDeletionHeld
		for i := range llvs.Items {
			llv := &llvs.Items[i]
			if llv.DeletionTimestamp == nil {
				continue
			}
			reason := deletionHeldReason(llv)
			if reason == "" {
				continue
			}
			lvg := volumeLVG(llv, lvgs)
			if _, erasing := erasingNodes[volumeNode(llv, lvg)]; erasing && reason == deletionHeldNotReported {
				continue
			}
			// D8SdsNodeConfiguratorResourcesOfMissingNodeStuck is about these.
			if lvg != nil && nodeIsMissing(lvg) {
				continue
			}
			result = append(result, monitoring.LLVDeletionHeld{
				Name:   llv.Name,
				LVG:    llv.Spec.LVMVolumeGroupName,
				Node:   volumeNode(llv, lvg),
				Reason: reason,
				Since:  float64(llv.DeletionTimestamp.Unix()),
			})
		}
		return result
	}
}

// deletionHeldReason returns why llv, which is being deleted, is still there, or
// "" when its data is being erased: that takes hours on a large volume.
func deletionHeldReason(llv *v1alpha1.LVMLogicalVolume) string {
	for _, finalizer := range llv.Finalizers {
		if finalizer != internal.AgentFinalizer {
			return deletionHeldForeignFinalizers
		}
	}
	if llv.Status == nil {
		return deletionHeldNotReported
	}
	ready := conditions.Get(llv.Status.Conditions, conditions.TypeReady)
	if ready == nil {
		return deletionHeldNotReported
	}
	switch ready.Reason {
	case reasonCleaning:
		return ""
	case conditions.ReasonDeleting:
		if strings.HasPrefix(ready.Message, v1alpha1.WaitingForFinalizersMessage) {
			// They are gone, and the agent has not got to the volume since.
			return deletionHeldNotReported
		}
		return deletionHeldUnconfirmed
	case conditions.ReasonReconcileFailed:
		return deletionHeldFailed
	default:
		return deletionHeldNotReported
	}
}

func nodeIsMissing(lvg *v1alpha1.LVMVolumeGroup) bool {
	ready := conditions.Get(lvg.Status.Conditions, internal.TypeNodeReady)
	return ready != nil && ready.Reason == reasonMissingNode
}

// volumeNode prefers the node the volume was created on: the LVMVolumeGroup may
// be another one that took over the name.
func volumeNode(llv *v1alpha1.LVMLogicalVolume, lvg *v1alpha1.LVMVolumeGroup) string {
	if llv.Status != nil && llv.Status.NodeName != "" {
		return llv.Status.NodeName
	}
	if lvg != nil {
		return lvg.Spec.Local.NodeName
	}
	return ""
}
