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

const llvSourceKindLLV = "LVMLogicalVolume"

// LLVValidate rejects a clone of an LVMLogicalVolume that names another thin pool
// than its source: LVM creates the clone in the pool of the source.
//
// Both fields are immutable, so only CREATE is checked. A source that cannot be
// read lets the request through: the agent makes the same check before it runs
// lvcreate, and a clone may be created together with its source.
func LLVValidate(cl client.Reader, log logger.Logger) func(context.Context, *model.AdmissionReview, metav1.Object) (*kwhvalidating.ValidatorResult, error) {
	return func(ctx context.Context, ar *model.AdmissionReview, obj metav1.Object) (*kwhvalidating.ValidatorResult, error) {
		valid := &kwhvalidating.ValidatorResult{Valid: true}

		llv, ok := obj.(*cn.LVMLogicalVolume)
		if !ok || ar.Operation != model.OperationCreate {
			return valid, nil
		}
		if llv.Spec.Thin == nil || llv.Spec.Source == nil || llv.Spec.Source.Kind != llvSourceKindLLV {
			return valid, nil
		}

		source := &cn.LVMLogicalVolume{}
		if err := cl.Get(ctx, client.ObjectKey{Name: llv.Spec.Source.Name}, source); err != nil {
			log.Warn("unable to read the source LVMLogicalVolume, allowing the request", "llv", llv.Name, "sourceLLV", llv.Spec.Source.Name, "error", err.Error())
			return valid, nil
		}

		if source.Spec.Thin == nil {
			return &kwhvalidating.ValidatorResult{
				Message: fmt.Sprintf("the source LVMLogicalVolume %s is not thin and cannot be cloned", source.Name),
			}, nil
		}
		if source.Spec.Thin.PoolName != llv.Spec.Thin.PoolName {
			return &kwhvalidating.ValidatorResult{
				Message: fmt.Sprintf("spec.thin.poolName is %s, but the source LVMLogicalVolume %s is in the thin pool %s: LVM creates a clone in the thin pool of its source",
					llv.Spec.Thin.PoolName, source.Name, source.Spec.Thin.PoolName),
			}, nil
		}

		return valid, nil
	}
}
