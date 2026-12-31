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
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/slok/kubewebhook/v2/pkg/model"
	kwhvalidating "github.com/slok/kubewebhook/v2/pkg/webhook/validating"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
)

func LVGThinPoolsValidate(_ context.Context, review *model.AdmissionReview, obj metav1.Object) (*kwhvalidating.ValidatorResult, error) {
	current, ok := obj.(*v1alpha1.LVMVolumeGroup)
	if !ok {
		return nil, fmt.Errorf("expected LVMVolumeGroup, got %T", obj)
	}
	var old v1alpha1.LVMVolumeGroup
	if review.Operation == model.OperationUpdate {
		if err := json.Unmarshal(review.OldObjectRaw, &old); err != nil {
			return nil, fmt.Errorf("decode old LVMVolumeGroup: %w", err)
		}
	}
	result := validateThinPoolEntries(old.Spec.ThinPools, current.Spec.ThinPools)
	if result.Valid && review.Operation == model.OperationUpdate {
		result.Warnings = append(result.Warnings, allocationLimitWarnings(&old, current)...)
	}
	return result, nil
}

func LVGSetValidate(_ context.Context, review *model.AdmissionReview, obj metav1.Object) (*kwhvalidating.ValidatorResult, error) {
	current, ok := obj.(*v1alpha1.LVMVolumeGroupSet)
	if !ok {
		return nil, fmt.Errorf("expected LVMVolumeGroupSet, got %T", obj)
	}
	var old v1alpha1.LVMVolumeGroupSet
	if review.Operation == model.OperationUpdate {
		if err := json.Unmarshal(review.OldObjectRaw, &old); err != nil {
			return nil, fmt.Errorf("decode old LVMVolumeGroupSet: %w", err)
		}
	}
	return validateThinPoolEntries(old.Spec.LVGTemplate.ThinPools, current.Spec.LVGTemplate.ThinPools), nil
}

// Old duplicate names remain editable, including reordered entries, but their
// number cannot grow.
func validateThinPoolEntries(old, current []v1alpha1.LVMVolumeGroupThinPoolSpec) *kwhvalidating.ValidatorResult {
	oldCount := make(map[string]int, len(old))
	for _, entry := range old {
		oldCount[entry.Name]++
	}
	seen := make(map[string]int, len(current))
	for _, entry := range current {
		seen[entry.Name]++
		if seen[entry.Name] > max(1, oldCount[entry.Name]) {
			return &kwhvalidating.ValidatorResult{Message: fmt.Sprintf("thin pool name %q is duplicated", entry.Name)}
		}
	}
	return &kwhvalidating.ValidatorResult{Valid: true}
}

// allocationLimitWarnings warns about a pool whose allocation limit the change
// raises beyond what the metadata of the pool can cover. A spec written before
// duplicate names were refused may name a pool twice; the agent applies the
// limit of its last entry, so that is the limit compared before and after the
// change, once per name.
func allocationLimitWarnings(old, current *v1alpha1.LVMVolumeGroup) []string {
	oldLimits := lastAllocationLimits(old.Spec.ThinPools)
	oldStatus := make(map[string]v1alpha1.LVMVolumeGroupThinPoolStatus, len(old.Status.ThinPools))
	for _, pool := range old.Status.ThinPools {
		oldStatus[pool.Name] = pool
	}
	limits := lastAllocationLimits(current.Spec.ThinPools)
	var warnings []string
	for _, entry := range current.Spec.ThinPools {
		limit, pending := limits[entry.Name]
		if !pending {
			continue
		}
		delete(limits, entry.Name)
		status, exists := oldStatus[entry.Name]
		if !exists || status.ChunkSize == nil || status.ChunkSize.Sign() <= 0 || status.ActualSize.Sign() <= 0 {
			continue
		}
		oldLimit := status.AllocationLimit
		if previous, found := oldLimits[entry.Name]; found {
			oldLimit = previous
		}
		previousRatio, err := thinpool.AllocationRatio(oldLimit)
		if err != nil {
			continue
		}
		ratio, err := thinpool.AllocationRatio(limit)
		if err != nil || ratio.Cmp(previousRatio) <= 0 {
			continue
		}
		required := thinpool.RequiredMetadata(uint64(status.ActualSize.Value()), uint64(status.ChunkSize.Value()), ratio)
		if required.Cmp(new(big.Int).SetUint64(thinpool.MaxMetadata)) > 0 {
			warnings = append(warnings, fmt.Sprintf("thin pool %q: allocationLimit %s exceeds what its fixed chunk size and the LVM metadata limit can cover; use a lower allocationLimit", entry.Name, limit))
		}
	}
	return warnings
}

// lastAllocationLimits are the allocation limits of the entries by pool name,
// the last entry of a name setting it, as the agent applies them.
func lastAllocationLimits(entries []v1alpha1.LVMVolumeGroupThinPoolSpec) map[string]string {
	limits := make(map[string]string, len(entries))
	for _, entry := range entries {
		limits[entry.Name] = entry.AllocationLimit
	}
	return limits
}
