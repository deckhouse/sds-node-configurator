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

package repository

import (
	"context"
	"fmt"
	"reflect"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
)

type LVGClient struct {
	cl client.Client
	// apiReader is what a status write reads the object from before it
	// mutates it. See updateStatus.
	apiReader                       client.Reader
	log                             logger.Logger
	currentNodeName, controllerName string
	metrics                         *monitoring.Metrics
	recorder                        conditions.EventRecorder
}

func NewLVGClient(
	cl client.Client,
	apiReader client.Reader,
	log logger.Logger,
	metrics *monitoring.Metrics,
	currentNodeName string,
	controllerName string,
	recorder conditions.EventRecorder,
) *LVGClient {
	return &LVGClient{
		cl:              cl,
		apiReader:       apiReader,
		log:             log,
		metrics:         metrics,
		currentNodeName: currentNodeName,
		controllerName:  controllerName,
		recorder:        recorder,
	}
}

func (lvgCl *LVGClient) GetLVMVolumeGroup(ctx context.Context, name string) (*v1alpha1.LVMVolumeGroup, error) {
	obj := &v1alpha1.LVMVolumeGroup{}
	start := time.Now()
	err := lvgCl.cl.Get(ctx, client.ObjectKey{
		Name: name,
	}, obj)
	lvgCl.metrics.APIMethodsDuration(lvgCl.controllerName, "get").Observe(lvgCl.metrics.GetEstimatedTimeInSeconds(start))
	lvgCl.metrics.APIMethodsExecutionCount(lvgCl.controllerName, "get").Inc()
	if err != nil {
		lvgCl.metrics.APIMethodsErrors(lvgCl.controllerName, "get").Inc()
		return nil, err
	}
	return obj, nil
}

// UpdateLVGConditionIfNeeded sets a condition on the LVMVolumeGroup, skipping the
// write when nothing changed and retrying on conflict.
// On success, lvg.Status and lvg.ResourceVersion are replaced with server-side values.
// Callers must not hold unsaved in-memory Status modifications before calling this method.
//
// A write that moves one of internal.LVGEventConditionTypes records an Event on
// the group through the client's recorder, which may be nil.
func (lvgCl *LVGClient) UpdateLVGConditionIfNeeded(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	status v1.ConditionStatus,
	conType, reason, message string,
) error {
	lvgCl.log.Debug(fmt.Sprintf("set the condition type %s status %s reason %s message %s on the LVMVolumeGroup %s", conType, status, reason, message, lvg.Name))

	// Callers pass raw error text, including the output of failed LVM commands,
	// while the schema caps the message at 32768. Over the cap the API server
	// rejects the whole status write, so the group would keep reporting its
	// previous verdict and the agent would fail on the write rather than on the
	// command that actually went wrong. conditions.Set does not truncate: it is
	// a thin wrapper over meta.SetStatusCondition.
	message = conditions.TruncateMessage(message)

	// The state UpdateStatus read and wrote, kept so the server-side values can be
	// mirrored onto the caller's object below.
	var written *v1alpha1.LVMVolumeGroup

	// VGConfigurationApplied is the verdict on a spec, so it carries the
	// generation of the spec the caller acted on rather than the one read back:
	// the spec can change while the agent applies the previous one, and stamping
	// the verdict with the newer generation would report it applied. The other
	// conditions describe the node as it is now and keep the generation read
	// back.
	observed := lvg.Generation

	err := updateStatus(ctx, lvgCl.apiReader, lvgCl.cl, lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
		written = fresh
		// A scan already in flight must not erase the evidence that the
		// VG had no management tag when deletion started.
		if conType == internal.TypeVGReady && fresh.DeletionTimestamp != nil {
			if current := conditions.Get(fresh.Status.Conditions, conType); current != nil && current.Reason == internal.ReasonRemovingUntaggedVG {
				return
			}
		}
		gen := fresh.Generation
		// A caller holding an object that never came from the API server has no
		// generation to report; the one read back is then the only one there is.
		if conType == internal.TypeVGConfigurationApplied && observed != 0 {
			gen = observed
			// A verdict on an older spec arriving late — the discoverer writes this
			// condition too and is not serialized with the reconciler — must not
			// replace the verdict on a newer one.
			if current := conditions.Get(fresh.Status.Conditions, conType); current != nil && current.ObservedGeneration > gen {
				return
			}
		}
		conditions.Set(&fresh.Status.Conditions, v1.Condition{
			Type:               conType,
			Status:             status,
			ObservedGeneration: gen,
			Reason:             reason,
			Message:            message,
		})
	}, conditions.WithEvents(lvgCl.recorder, internal.LVGConditions, internal.LVGEventConditionTypes...))
	if err != nil {
		return err
	}

	lvg.Status = written.Status
	lvg.ResourceVersion = written.ResourceVersion
	return nil
}

// UpdatePartialVGStatus changes pool health and VGReady together, without
// publishing capacity or dropping devices based on an incomplete scan.
func (lvgCl *LVGClient) UpdatePartialVGStatus(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, candidate internal.LVMVolumeGroupCandidate, reason, message string) error {
	pools := make(map[string]internal.ThinPoolInput, len(candidate.StatusThinPools))
	for _, pool := range candidate.StatusThinPools {
		pools[pool.LV.LVName] = pool
	}
	return updateStatus(ctx, lvgCl.apiReader, lvgCl.cl, lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
		if fresh.UID != lvg.UID || fresh.Spec.ActualVGNameOnTheNode != candidate.ActualVGNameOnTheNode ||
			fresh.Spec.Local.NodeName != lvg.Spec.Local.NodeName {
			return
		}
		conditions.Set(&fresh.Status.Conditions, v1.Condition{
			Type: internal.TypeVGReady, Status: v1.ConditionFalse, Reason: reason,
			Message: conditions.TruncateMessage(message), ObservedGeneration: fresh.Generation,
		})
		for i := range fresh.Status.ThinPools {
			tp := &fresh.Status.ThinPools[i]
			pool, ok := pools[tp.Name]
			if !ok || candidate.VGUUID == "" || candidate.VGUUID != fresh.Status.VGUuid {
				tp.Ready, tp.Message = false, "Cannot verify the thin pool in this partial Volume Group."
				continue
			}
			tp.Ready, tp.Message = pool.Ready, pool.Message
		}
	}, conditions.WithEvents(lvgCl.recorder, internal.LVGConditions, internal.LVGEventConditionTypes...))
}

// UpdateReleasingPVsIfNeeded replaces status.releasingPhysicalVolumes with what
// change makes of the list the API server has.
func (lvgCl *LVGClient) UpdateReleasingPVsIfNeeded(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	change func([]v1alpha1.LVMVolumeGroupReleasingPhysicalVolume) []v1alpha1.LVMVolumeGroupReleasingPhysicalVolume,
) error {
	var written *v1alpha1.LVMVolumeGroup
	if err := updateStatus(ctx, lvgCl.apiReader, lvgCl.cl, lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
		written = fresh
		if fresh.UID != lvg.UID {
			return
		}
		fresh.Status.ReleasingPhysicalVolumes = change(fresh.Status.ReleasingPhysicalVolumes)
	}); err != nil {
		return err
	}
	if written.UID != lvg.UID {
		return fmt.Errorf("the LVMVolumeGroup %s was replaced during the release", lvg.Name)
	}
	lvg.Status = written.Status
	lvg.ResourceVersion = written.ResourceVersion
	return nil
}

func (lvgCl *LVGClient) DeleteLVMVolumeGroup(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
) error {
	log := lvgCl.log

	log.Debug(fmt.Sprintf("node \"%s\" does not belong to VG \"%s\". It will be removed from LVM resource, name \"%s\"'", lvgCl.currentNodeName, lvg.Spec.ActualVGNameOnTheNode, lvg.Name))
	for i, node := range lvg.Status.Nodes {
		if node.Name == lvgCl.currentNodeName {
			// delete node
			lvg.Status.Nodes = append(lvg.Status.Nodes[:i], lvg.Status.Nodes[i+1:]...)
			log.Info(fmt.Sprintf("deleted node \"%s\" from LVMVolumeGroup \"%s\"", node.Name, lvg.Name))
		}
	}

	// If current LVMVolumeGroup has no nodes left, delete it.
	if len(lvg.Status.Nodes) == 0 {
		start := time.Now()
		// Removing the last finalizer already deletes a resource being deleted, and
		// its name may belong to a new one by now.
		err := client.IgnoreNotFound(lvgCl.cl.Delete(ctx, lvg, client.Preconditions{UID: &lvg.UID}))
		lvgCl.metrics.APIMethodsDuration(lvgCl.controllerName, "delete").Observe(lvgCl.metrics.GetEstimatedTimeInSeconds(start))
		lvgCl.metrics.APIMethodsExecutionCount(lvgCl.controllerName, "delete").Inc()
		if err != nil {
			lvgCl.metrics.APIMethodsErrors(lvgCl.controllerName, "delete").Inc()
			return err
		}
		log.Info(fmt.Sprintf("the LVMVolumeGroup %s deleted", lvg.Name))
	}

	return nil
}

// UpdateLVGStatusIfCurrent keeps a measurement tied to the object, node and VG
// it observed. Conflict retries must not write to a replacement object.
func (lvgCl *LVGClient) UpdateLVGStatusIfCurrent(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, mutate func(*v1alpha1.LVMVolumeGroup)) (bool, error) {
	var written *v1alpha1.LVMVolumeGroup
	err := updateStatus(ctx, lvgCl.apiReader, lvgCl.cl, lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
		written = nil
		if !SameLVGIdentity(lvg, fresh, lvgCl.currentNodeName) {
			return
		}
		mutate(fresh)
		written = fresh
	}, conditions.WithEvents(lvgCl.recorder, internal.LVGConditions, internal.LVGEventConditionTypes...))
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil || written == nil {
		return false, err
	}
	lvg.Status = written.Status
	lvg.ResourceVersion = written.ResourceVersion
	return true, nil
}

// UpdateLVGConditionIfCurrent writes a condition for an observed object. A
// configuration verdict additionally requires the spec that produced it.
func (lvgCl *LVGClient) UpdateLVGConditionIfCurrent(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, status v1.ConditionStatus, conType, reason, message string) error {
	_, err := lvgCl.UpdateLVGStatusIfCurrent(ctx, lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
		if conType == internal.TypeVGConfigurationApplied && (fresh.Generation != lvg.Generation || !fresh.DeletionTimestamp.IsZero() || !reflect.DeepEqual(fresh.Spec, lvg.Spec)) {
			return
		}
		conditions.Set(&fresh.Status.Conditions, v1.Condition{Type: conType, Status: status, ObservedGeneration: fresh.Generation, Reason: reason, Message: conditions.TruncateMessage(message)})
	})
	return err
}

// SameLVGIdentity ties an observation to its object, node and physical VG.
func SameLVGIdentity(expected, fresh *v1alpha1.LVMVolumeGroup, node string) bool {
	return fresh.UID == expected.UID &&
		fresh.Spec.Local.NodeName == node &&
		fresh.Spec.Local.NodeName == expected.Spec.Local.NodeName &&
		fresh.Spec.ActualVGNameOnTheNode == expected.Spec.ActualVGNameOnTheNode
}
