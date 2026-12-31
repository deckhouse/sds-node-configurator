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

package handlers

import (
	"context"
	"fmt"

	"github.com/slok/kubewebhook/v2/pkg/model"
	kwhvalidating "github.com/slok/kubewebhook/v2/pkg/webhook/validating"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	cn "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

const (
	llvSourceKindLLV  = "LVMLogicalVolume"
	llvSourceKindLLVS = "LVMLogicalVolumeSnapshot"
)

// LLVValidate rejects a thin volume in a thin pool outside spec.thinPools of its
// LVMVolumeGroup, and a clone or restore that names a different thin pool than
// its source: LVM creates the volume in the pool of the source.
//
// The fields are immutable, so only CREATE is checked, and the volumes that are
// already in such a pool can still be changed and deleted. An object that cannot
// be read lets the request through: a volume may be created together with its
// source or its group.
func LLVValidate(cl client.Reader, log logger.Logger) func(context.Context, *model.AdmissionReview, metav1.Object) (*kwhvalidating.ValidatorResult, error) {
	return func(ctx context.Context, ar *model.AdmissionReview, obj metav1.Object) (*kwhvalidating.ValidatorResult, error) {
		llv, ok := obj.(*cn.LVMLogicalVolume)
		if !ok || ar.Operation != model.OperationCreate || llv.Spec.Thin == nil {
			return &kwhvalidating.ValidatorResult{Valid: true}, nil
		}

		problem := cloneProblem(ctx, cl, log, llv)
		if problem == "" {
			problem = restoreProblem(ctx, cl, log, llv)
		}
		if problem == "" {
			problem = thinPoolProblem(ctx, cl, log, llv.Spec.LVMVolumeGroupName, llv.Spec.Thin.PoolName)
		}
		return &kwhvalidating.ValidatorResult{Valid: problem == "", Message: problem}, nil
	}
}

func cloneProblem(ctx context.Context, cl client.Reader, log logger.Logger, llv *cn.LVMLogicalVolume) string {
	if llv.Spec.Source == nil || llv.Spec.Source.Kind != llvSourceKindLLV {
		return ""
	}

	source := &cn.LVMLogicalVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: llv.Spec.Source.Name}, source); err != nil {
		log.Warn("unable to read the source LVMLogicalVolume, the clone is not compared with it", "llv", llv.Name, "sourceLLV", llv.Spec.Source.Name, "error", err.Error())
		return ""
	}
	if source.Spec.Thin == nil {
		return fmt.Sprintf("the source LVMLogicalVolume %s is not thin and cannot be cloned", source.Name)
	}
	if source.Spec.Thin.PoolName != llv.Spec.Thin.PoolName {
		return fmt.Sprintf("spec.thin.poolName is %s, but the source LVMLogicalVolume %s is in the thin pool %s: LVM creates a clone in the thin pool of its source",
			llv.Spec.Thin.PoolName, source.Name, source.Spec.Thin.PoolName)
	}
	return ""
}

// restoreProblem compares the requested pool with the snapshot's pool when it
// can be determined. If the pool is unknown, the agent checks the volume in LVM.
func restoreProblem(ctx context.Context, cl client.Reader, log logger.Logger, llv *cn.LVMLogicalVolume) string {
	if llv.Spec.Source == nil || llv.Spec.Source.Kind != llvSourceKindLLVS {
		return ""
	}

	snapshot := &cn.LVMLogicalVolumeSnapshot{}
	if err := cl.Get(ctx, client.ObjectKey{Name: llv.Spec.Source.Name}, snapshot); err != nil {
		log.Warn("unable to read the source LVMLogicalVolumeSnapshot, its thin pool is not checked", "llv", llv.Name, "sourceLLVS", llv.Spec.Source.Name, "error", err.Error())
		return ""
	}
	var pool string
	lvgName := llv.Spec.LVMVolumeGroupName
	if snapshot.Status != nil && snapshot.Status.ActualThinPoolNameOnTheNode != "" {
		// The agent restores only within the Volume Group of the snapshot.
		pool = snapshot.Status.ActualThinPoolNameOnTheNode
	} else {
		origin := snapshotOrigin(ctx, cl, log, snapshot)
		if origin == nil {
			return ""
		}
		pool, lvgName = origin.Spec.Thin.PoolName, origin.Spec.LVMVolumeGroupName
	}
	requested := llv.Spec.Thin.PoolName
	if pool == "" || (pool == requested && lvgName == llv.Spec.LVMVolumeGroupName) {
		return ""
	}

	outside := thinPoolProblem(ctx, cl, log, lvgName, pool)
	if pool == requested {
		if outside == "" {
			return ""
		}
		return fmt.Sprintf("the source LVMLogicalVolumeSnapshot %s: %s", snapshot.Name, outside)
	}
	problem := fmt.Sprintf("spec.thin.poolName is %s, but the source LVMLogicalVolumeSnapshot %s is in thin pool %s; set spec.thin.poolName to %s",
		requested, snapshot.Name, pool, pool)
	if outside != "" {
		problem += "; " + outside
	}
	return problem
}

func snapshotOrigin(ctx context.Context, cl client.Reader, log logger.Logger, snapshot *cn.LVMLogicalVolumeSnapshot) *cn.LVMLogicalVolume {
	origin := &cn.LVMLogicalVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: snapshot.Spec.LVMLogicalVolumeName}, origin); err != nil {
		if !apierrors.IsNotFound(err) {
			log.Warn("unable to read the LVMLogicalVolume, its thin pool is not checked", "llv", snapshot.Spec.LVMLogicalVolumeName, "error", err.Error())
		}
		return nil
	}
	// Older restores could use a different physical pool than the spec names.
	if origin.Spec.Thin == nil || (origin.Spec.Source != nil && origin.Spec.Source.Kind == llvSourceKindLLVS) {
		return nil
	}
	if status := snapshot.Status; status != nil {
		if status.SourceRef != nil && (status.SourceRef.Kind != llvSourceKindLLV || status.SourceRef.Name != origin.Name || status.SourceRef.UID != origin.UID) {
			return nil
		}
		if status.ActualLVNameOnTheNode != "" && status.ActualLVNameOnTheNode != origin.Spec.ActualLVNameOnTheNode {
			return nil
		}
		if status.NodeName != "" || status.ActualVGNameOnTheNode != "" {
			location := origin.Status
			if location == nil || (status.NodeName != "" && status.NodeName != location.NodeName) ||
				(status.ActualVGNameOnTheNode != "" && status.ActualVGNameOnTheNode != location.ActualVGNameOnTheNode) {
				return nil
			}
		}
	}
	return origin
}
