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
	"fmt"
	"strings"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
)

const (
	UnplacedVolumesCtrlName = "unplaced-volumes-reporter"

	unplacedVolumesInterval = 15 * time.Second
)

// RunUnplacedVolumesReporter starts the reports on the LVMLogicalVolumes and the
// LVMLogicalVolumeSnapshots whose node nobody can tell: the status names none, and
// the LVMVolumeGroup or the source volume that would lead to it does not exist.
//
// The agents leave such a resource alone, since each of them would write the same
// status, and take it up on the event of what it waits for. This is a periodic
// pass rather than a watch because the CRD of the snapshots is not in every
// edition, and a watch on it would stop the manager.
func RunUnplacedVolumesReporter(mgr manager.Manager, log logger.Logger) error {
	return mgr.Add(&unplacedVolumes{
		cl:       mgr.GetClient(),
		reader:   mgr.GetAPIReader(),
		recorder: newEventRecorder(mgr, UnplacedVolumesCtrlName),
		log:      log.Named(UnplacedVolumesCtrlName),
	})
}

type unplacedVolumes struct {
	cl       client.Client
	reader   client.Reader
	recorder conditions.EventRecorder
	log      logger.Logger
}

// NeedLeaderElection keeps the reports to one controller replica.
func (r *unplacedVolumes) NeedLeaderElection() bool { return true }

func (r *unplacedVolumes) Start(ctx context.Context) error {
	ticker := time.NewTicker(unplacedVolumesInterval)
	defer ticker.Stop()
	for {
		if err := r.pass(ctx); err != nil {
			r.log.Error("unable to check the volumes without a node", logger.Err(err))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (r *unplacedVolumes) pass(ctx context.Context) error {
	lvgList := &v1alpha1.LVMVolumeGroupList{}
	if err := r.cl.List(ctx, lvgList, client.UnsafeDisableDeepCopy); err != nil {
		return fmt.Errorf("listing the LVMVolumeGroups: %w", err)
	}
	lvgs := make(map[string]struct{}, len(lvgList.Items))
	for i := range lvgList.Items {
		lvgs[lvgList.Items[i].Name] = struct{}{}
	}

	llvList := &v1alpha1.LVMLogicalVolumeList{}
	if err := r.cl.List(ctx, llvList, client.UnsafeDisableDeepCopy); err != nil {
		return fmt.Errorf("listing the LVMLogicalVolumes: %w", err)
	}
	lvgOfLLV := make(map[string]string, len(llvList.Items))
	for i := range llvList.Items {
		llv := &llvList.Items[i]
		lvgOfLLV[llv.Name] = llv.Spec.LVMVolumeGroupName
		if _, ok := lvgs[llv.Spec.LVMVolumeGroupName]; ok || !llvUnplaced(llv) {
			continue
		}
		if err := r.reportLLV(ctx, llv); err != nil {
			r.log.Error(fmt.Sprintf("unable to report the missing LVMVolumeGroup of the LVMLogicalVolume %s", llv.Name), logger.Err(err))
		}
	}

	snapshots := &v1alpha1.LVMLogicalVolumeSnapshotList{}
	if err := r.cl.List(ctx, snapshots, client.UnsafeDisableDeepCopy); err != nil {
		if meta.IsNoMatchError(err) {
			return nil
		}
		return fmt.Errorf("listing the LVMLogicalVolumeSnapshots: %w", err)
	}
	for i := range snapshots.Items {
		llvs := &snapshots.Items[i]
		if !llvsUnplaced(llvs) {
			continue
		}
		var missing client.Object = &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: llvs.Spec.LVMLogicalVolumeName}}
		what := fmt.Sprintf("the source LVMLogicalVolume %s does not exist", llvs.Spec.LVMLogicalVolumeName)
		if lvgName, ok := lvgOfLLV[llvs.Spec.LVMLogicalVolumeName]; ok {
			if _, ok := lvgs[lvgName]; ok {
				continue
			}
			missing = &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: lvgName}}
			what = fmt.Sprintf("the LVMVolumeGroup %s of the source LVMLogicalVolume %s does not exist", lvgName, llvs.Spec.LVMLogicalVolumeName)
		}
		if err := r.reportLLVS(ctx, llvs, missing, what); err != nil {
			r.log.Error(fmt.Sprintf("unable to report on the LVMLogicalVolumeSnapshot %s that %s", llvs.Name, what), logger.Err(err))
		}
	}
	return nil
}

// llvUnplaced and llvsUnplaced say whether a resource has no recorded node and
// something to be told about it. One being deleted without the finalizer of the
// agent does not wait for the module.
func llvUnplaced(llv *v1alpha1.LVMLogicalVolume) bool {
	return (llv.Status == nil || llv.Status.NodeName == "") && !leavesWithoutAgent(llv)
}

func llvsUnplaced(llvs *v1alpha1.LVMLogicalVolumeSnapshot) bool {
	if leavesWithoutAgent(llvs) {
		return false
	}
	if llvs.Status == nil {
		return true
	}
	return llvs.Status.NodeName == "" &&
		(llvs.DeletionTimestamp != nil || llvs.Status.Phase == "" || llvs.Status.Phase == v1alpha1.PhasePending)
}

func leavesWithoutAgent(obj client.Object) bool {
	return obj.GetDeletionTimestamp() != nil && !controllerutil.ContainsFinalizer(obj, internal.AgentFinalizer)
}

func (r *unplacedVolumes) reportLLV(ctx context.Context, llv *v1alpha1.LVMLogicalVolume) error {
	return report(ctx, r, llv, &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: llv.Spec.LVMVolumeGroupName}}, func(fresh *v1alpha1.LVMLogicalVolume) {
		if !llvUnplaced(fresh) {
			return
		}
		if fresh.Status == nil {
			fresh.Status = &v1alpha1.LVMLogicalVolumeStatus{}
		}
		if fresh.DeletionTimestamp != nil {
			if fresh.Status.Phase == "" {
				fresh.Status.Phase = v1alpha1.PhasePending
			}
			setNotReady(&fresh.Status.Conditions, fresh.Generation, conditions.ReasonDeleting, heldMessage(fresh, fmt.Sprintf(
				"the LVMVolumeGroup %s does not exist, and the status does not say on which node LV %s was, so nothing can confirm that it is gone. Create the LVMVolumeGroup for its Volume Group again to finish the deletion",
				fresh.Spec.LVMVolumeGroupName, fresh.Spec.ActualLVNameOnTheNode)))
			return
		}
		fresh.Status.Phase = v1alpha1.PhaseFailed
		fresh.Status.Reason = fmt.Sprintf("LVMVolumeGroup %s not found", fresh.Spec.LVMVolumeGroupName)
		fresh.Status.ObservedGeneration = fresh.Generation
		setNotReady(&fresh.Status.Conditions, fresh.Generation, conditions.ReasonReconcileFailed, fresh.Status.Reason)
	}, func(llv *v1alpha1.LVMLogicalVolume) []metav1.Condition {
		if llv.Status == nil {
			return nil
		}
		return llv.Status.Conditions
	})
}

func (r *unplacedVolumes) reportLLVS(ctx context.Context, llvs *v1alpha1.LVMLogicalVolumeSnapshot, missing client.Object, what string) error {
	return report(ctx, r, llvs, missing, func(fresh *v1alpha1.LVMLogicalVolumeSnapshot) {
		if !llvsUnplaced(fresh) {
			return
		}
		if fresh.Status == nil {
			fresh.Status = &v1alpha1.LVMLogicalVolumeSnapshotStatus{}
		}
		if fresh.Status.Phase == "" {
			fresh.Status.Phase = v1alpha1.PhasePending
		}
		if fresh.DeletionTimestamp != nil {
			setNotReady(&fresh.Status.Conditions, fresh.Generation, conditions.ReasonDeleting, heldMessage(fresh, fmt.Sprintf(
				"%s, and the status does not say on which node LV %s of the snapshot is. The LV (tag %s=%s) may still be on a disk, so the resource is kept. Restore access to the original source and its Volume Group. See https://deckhouse.io/modules/sds-node-configurator/faq.html#verify-snapshot-ownership",
				what, fresh.ActualSnapshotNameOnTheNode(), v1alpha1.LLVSNameTag, fresh.Name)))
			return
		}
		fresh.Status.Reason = fmt.Sprintf("Waiting for the source volume: %s", what)
		fresh.Status.ObservedGeneration = fresh.Generation
		setNotReady(&fresh.Status.Conditions, fresh.Generation, conditions.ReasonPending, fresh.Status.Reason)
	}, func(llvs *v1alpha1.LVMLogicalVolumeSnapshot) []metav1.Condition {
		if llvs.Status == nil {
			return nil
		}
		return llvs.Status.Conditions
	})
}

func setNotReady(conds *[]metav1.Condition, generation int64, reason, message string) {
	conditions.Set(conds, metav1.Condition{
		Type:               conditions.TypeReady,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            conditions.TruncateMessage(message),
		ObservedGeneration: generation,
	})
}

// heldMessage names the finalizers of others first: until they are gone the agent
// would not touch the volume of a known node either.
func heldMessage(obj client.Object, message string) string {
	var foreign []string
	for _, f := range obj.GetFinalizers() {
		if f != internal.AgentFinalizer {
			foreign = append(foreign, f)
		}
	}
	if len(foreign) == 0 {
		return message
	}
	return fmt.Sprintf("waiting for the finalizers %s to be removed by their owners; besides, %s", strings.Join(foreign, ", "), message)
}

// report applies mutate to the status of obj, unless the cached copy has it
// already. The cache can be behind, so the API server is asked first whether
// missing really does not exist.
func report[T client.Object](ctx context.Context, r *unplacedVolumes, obj T, missing client.Object, mutate func(T), conds func(T) []metav1.Condition) error {
	want, ok := obj.DeepCopyObject().(T)
	if !ok {
		return fmt.Errorf("unable to copy %T", obj)
	}
	mutate(want)
	if apiequality.Semantic.DeepEqual(want, obj) {
		return nil
	}

	err := r.reader.Get(ctx, client.ObjectKeyFromObject(missing), missing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	return client.IgnoreNotFound(updateStatus(ctx, r.reader, r.cl, obj, mutate, conditions.WithEvents(r.recorder, conds)))
}
