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
// LVMVolumeGroup, and a clone of an LVMLogicalVolume that names another thin pool
// than its source: LVM creates the clone in the pool of the source.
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
			problem = thinPoolProblem(ctx, cl, log, llv.Spec.LVMVolumeGroupName, llv.Spec.Thin.PoolName)
		}
		if problem == "" {
			problem = restoreProblem(ctx, cl, log, llv)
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

// restoreProblem checks the pool of the snapshot: LVM restores a volume there,
// whatever spec.thin.poolName says. A different pool in the spec is let through:
// sds-local-volume puts the pool of the class there, and such volumes are restored.
//
// Until the agent records the pool, it is the one of the volume the snapshot was
// taken from. When that volume is deleted as well, the pool is unknown and the
// request is let through: the node may be away for long, and refusing would break
// restores from the pools that are in the spec. The alert reports the volume.
func restoreProblem(ctx context.Context, cl client.Reader, log logger.Logger, llv *cn.LVMLogicalVolume) string {
	if llv.Spec.Source == nil || llv.Spec.Source.Kind != llvSourceKindLLVS {
		return ""
	}

	snapshot := &cn.LVMLogicalVolumeSnapshot{}
	if err := cl.Get(ctx, client.ObjectKey{Name: llv.Spec.Source.Name}, snapshot); err != nil {
		log.Warn("unable to read the source LVMLogicalVolumeSnapshot, its thin pool is not checked", "llv", llv.Name, "sourceLLVS", llv.Spec.Source.Name, "error", err.Error())
		return ""
	}
	var problem string
	if snapshot.Status != nil && snapshot.Status.ActualThinPoolNameOnTheNode != "" {
		// The agent restores only within the Volume Group of the snapshot.
		problem = thinPoolProblem(ctx, cl, log, llv.Spec.LVMVolumeGroupName, snapshot.Status.ActualThinPoolNameOnTheNode)
	} else {
		problem = volumeThinPoolProblem(ctx, cl, log, snapshot.Spec.LVMLogicalVolumeName)
	}
	if problem != "" {
		return fmt.Sprintf("the source LVMLogicalVolumeSnapshot %s: %s", snapshot.Name, problem)
	}
	return ""
}
