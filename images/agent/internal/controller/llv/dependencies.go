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
	"slices"

	"k8s.io/apimachinery/pkg/types"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// DependencySources implements controller.DependencyWatcher.
func (r *Reconciler) DependencySources(cache ctrlcache.Cache) []source.Source {
	return []source.Source{source.Kind(cache, &v1alpha1.LVMVolumeGroup{},
		handler.TypedEnqueueRequestsFromMapFunc(r.volumesOfLVG),
		predicate.TypedFuncs[*v1alpha1.LVMVolumeGroup]{
			// The volumes there at the start are reconciled then anyway, once every
			// cache is filled.
			CreateFunc: func(e event.TypedCreateEvent[*v1alpha1.LVMVolumeGroup]) bool {
				return !e.IsInInitialList && utils.LVGBelongsToNode(e.Object, r.cfg.NodeName)
			},
			UpdateFunc: func(e event.TypedUpdateEvent[*v1alpha1.LVMVolumeGroup]) bool {
				// A group created again under its name can come as an update.
				appeared := e.ObjectOld.UID != e.ObjectNew.UID || !utils.LVGBelongsToNode(e.ObjectOld, r.cfg.NodeName)
				return (appeared || hasNewThinPool(e.ObjectOld, e.ObjectNew)) && utils.LVGBelongsToNode(e.ObjectNew, r.cfg.NodeName)
			},
			DeleteFunc: func(event.TypedDeleteEvent[*v1alpha1.LVMVolumeGroup]) bool { return false },
		},
	)}
}

// hasNewThinPool tells whether a thin pool has appeared in the status. A scan
// between vgcreate and the creation of the pool describes the group without it,
// and a volume validated then is failed and not retried.
func hasNewThinPool(before, after *v1alpha1.LVMVolumeGroup) bool {
	return slices.ContainsFunc(after.Status.ThinPools, func(pool v1alpha1.LVMVolumeGroupThinPoolStatus) bool {
		return !slices.ContainsFunc(before.Status.ThinPools, func(known v1alpha1.LVMVolumeGroupThinPoolStatus) bool {
			return known.Name == pool.Name
		})
	})
}

func (r *Reconciler) volumesOfLVG(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) []reconcile.Request {
	llvs := &v1alpha1.LVMLogicalVolumeList{}
	if err := r.cl.List(ctx, llvs, client.UnsafeDisableDeepCopy); err != nil {
		r.log.Error(fmt.Sprintf("unable to list the LVMLogicalVolumes waiting for the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		return nil
	}

	var requests []reconcile.Request
	for i := range llvs.Items {
		if llvs.Items[i].Spec.LVMVolumeGroupName == lvg.Name {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: llvs.Items[i].Name}})
		}
	}
	return requests
}
