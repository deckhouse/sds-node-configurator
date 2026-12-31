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

package llv

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
)

func (r *Reconciler) lockThinPool(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, lvg *v1alpha1.LVMVolumeGroup) (func(), error) {
	if llv.Spec.Type != internal.Thin || llv.Spec.Thin == nil {
		return func() {}, nil
	}

	return r.thinPools.Lock(ctx, lvg.Spec.ActualVGNameOnTheNode, llv.Spec.Thin.PoolName)
}

func (r *Reconciler) waitForThinPool(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, phase string) error {
	reason := fmt.Sprintf("thin pool %s has an operation in progress; waiting", llv.Spec.Thin.PoolName)
	r.log.Warn(fmt.Sprintf("the LVMLogicalVolume %s waits: %s. Retry in %s", llv.Name, reason, r.cfg.LLVRequeueInterval))
	return r.llvCl.UpdatePhaseIfNeeded(ctx, llv, phase, reason)
}

// unlockAfterThinCreate keeps the allocation check exclusive while a detached
// lvcreate may still allocate. The request returns at its deadline, but another
// volume of the pool must not spend the same budget before that process exits.
func (r *Reconciler) unlockAfterThinCreate(llv *v1alpha1.LVMLogicalVolume, lvg *v1alpha1.LVMVolumeGroup, unlock func()) {
	if llv.Spec.Type != internal.Thin {
		unlock()
		return
	}
	thinpoolalloc.UnlockAfter(r.commandDone, "lvcreate:"+lvg.Spec.ActualVGNameOnTheNode+"/"+llv.Spec.ActualLVNameOnTheNode, unlock)
}

// checkThinPoolSpace checks that the pool has room for size and returns the
// volumes of the group lvs listed for it (thinpoolalloc.CheckSpaceAndList).
func (r *Reconciler) checkThinPoolSpace(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, poolName, lvName, sourceLVName string, size resource.Quantity) ([]internal.LVData, error) {
	pass := r.cfg.PoolFigures()
	return thinpoolalloc.CheckSpaceAndList(ctx, r.log, r.commands, lvg, poolName, lvName, sourceLVName, size, thinpoolalloc.MeasuredCharge(pass), r.thinPools)
}

// listedVolume returns the volume vgName/lvName of lvs, nil when lvs does not
// list it.
func listedVolume(lvs []internal.LVData, vgName, lvName string) *internal.LVData {
	for i := range lvs {
		if lvs[i].VGName == vgName && lvs[i].LVName == lvName {
			return &lvs[i]
		}
	}
	return nil
}
