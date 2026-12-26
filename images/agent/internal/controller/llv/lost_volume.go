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
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func lostVolumeReason(vgName, lvName string) string {
	return fmt.Sprintf("The data of the volume is lost: LV %[2]s was created, but it is no longer in VG %[1]s. It is not created again, since the new one would be empty. If the data is not needed or is in a backup, delete the volume and create a new one; the FAQ describes the other ways", vgName, lvName)
}

// holdLostVolume reports whether llv must not go on to be served because its Logical
// Volume, once created, is not there. It fails llv only when LVM has answered for the
// whole Volume Group llv was created in. In any other case, a disconnected disk or an
// unreadable LVM, the phase is left as it is and the check is repeated.
func (r *Reconciler) holdLostVolume(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	vgName, lvName := lvg.Spec.ActualVGNameOnTheNode, llv.Spec.ActualLVNameOnTheNode
	if !lvIsMissing(r.sdsCache, llv, vgName) {
		return false, nil
	}
	if isReportedLost(llv, vgName) {
		return true, nil
	}

	reason := lostVolumeReason(vgName, lvName)
	vgUUID := llv.Status.VGUuid
	if vgUUID == "" {
		// Lost before the agent began to record it.
		vgUUID = lvg.Status.VGUuid
	}

	undecided := func(why string) (bool, error) {
		r.log.Debug(fmt.Sprintf("the LV %s of the LVMLogicalVolume %s is not found, and it is not known yet whether it is lost: %s", lvName, llv.Name, why))
		return true, nil
	}
	cached, _ := r.sdsCache.GetVGs()
	if why := vgCannotTell(vgName, vgUUID, cached); why != "" {
		return undecided(why)
	}
	vgFound, data, err := r.readLVFromNode(ctx, vgName, vgUUID, lvName)
	if err != nil {
		return undecided(err.Error())
	}
	if !vgFound {
		return undecided(fmt.Sprintf("LVM did not find VG %s", vgName))
	}
	if data != nil {
		return undecided("LVM has it, and the cache does not yet")
	}
	// Read after the Logical Volumes: a disk that went away before that shows here.
	vgs, err := r.readVGs(ctx)
	if err != nil {
		return undecided(err.Error())
	}
	if why := vgCannotTell(vgName, vgUUID, vgs); why != "" {
		return undecided(why)
	}

	r.log.Warn(fmt.Sprintf("the LVMLogicalVolume %s has lost its volume: %s", llv.Name, reason))
	return true, r.llvCl.UpdatePhaseIfNeeded(ctx, llv, v1alpha1.PhaseFailed, reason)
}

func isReportedLost(llv *v1alpha1.LVMLogicalVolume, vgName string) bool {
	return llv.Status.Phase == v1alpha1.PhaseFailed && llv.Status.Reason == lostVolumeReason(vgName, llv.Spec.ActualLVNameOnTheNode)
}

// lvIsMissing reports whether the cache does not have the Logical Volume of an llv
// that has been Created.
func lvIsMissing(sdsCache *cache.Cache, llv *v1alpha1.LVMLogicalVolume, vgName string) bool {
	if llv.DeletionTimestamp != nil || !utils.WasLLVCreated(llv) {
		return false
	}
	lv := sdsCache.FindLV(vgName, llv.Spec.ActualLVNameOnTheNode)
	return lv == nil || !lv.Exist
}

// vgCannotTell returns why the absence of a volume from the Volume Group vgName with
// vgUUID in vgs does not mean that the volume is lost, or an empty string if it does.
func vgCannotTell(vgName, vgUUID string, vgs []internal.VGData) string {
	var found []internal.VGData
	for _, vg := range vgs {
		if vg.VGName == vgName {
			found = append(found, vg)
		}
	}
	switch {
	case len(found) == 0:
		return fmt.Sprintf("VG %s is not found, its disk may be disconnected", vgName)
	case len(found) > 1:
		return fmt.Sprintf("there are %d VGs named %s", len(found), vgName)
	case vgUUID == "" || found[0].VGUUID != vgUUID:
		return fmt.Sprintf("VG %s has the UUID %s, and the volume was in the one with %q", vgName, found[0].VGUUID, vgUUID)
	// The fourth attribute is "p" while a Physical Volume is missing.
	case len(found[0].VGAttr) < 4 || found[0].VGAttr[3] == 'p':
		return fmt.Sprintf("VG %s misses a Physical Volume (attributes %q)", vgName, found[0].VGAttr)
	}
	return ""
}

// LostVolumeFinder starts a reconciliation of the volumes that are missing from the
// cache. Nothing in an LVMLogicalVolume itself changes when its volume is lost.
type LostVolumeFinder struct {
	cl       client.Client
	log      logger.Logger
	sdsCache *cache.Cache
	nodeName string
	queue    atomic.Pointer[workqueue.TypedRateLimitingInterface[reconcile.Request]]

	// missing are the volumes already logged.
	mu      sync.Mutex
	missing map[string]struct{}
}

func NewLostVolumeFinder(cl client.Client, log logger.Logger, sdsCache *cache.Cache, nodeName string) *LostVolumeFinder {
	return &LostVolumeFinder{cl: cl, log: log, sdsCache: sdsCache, nodeName: nodeName}
}

// Source gives the finder the queue of the reconciler.
func (f *LostVolumeFinder) Source() source.TypedSource[reconcile.Request] {
	return source.TypedFunc[reconcile.Request](func(_ context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
		f.queue.Store(&q)
		return nil
	})
}

// Discover is to be run after the cache has been filled. A failure is only logged:
// the next pass looks again.
func (f *LostVolumeFinder) Discover(ctx context.Context) (controller.Result, error) {
	q := f.queue.Load()
	if q == nil {
		return controller.Result{}, nil
	}
	llvs := &v1alpha1.LVMLogicalVolumeList{}
	if err := f.cl.List(ctx, llvs); err != nil {
		f.log.Error("unable to look for lost volumes", logger.Err(err))
		return controller.Result{}, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	missing := make(map[string]struct{})
	for i := range llvs.Items {
		llv := &llvs.Items[i]
		if llv.Status == nil || llv.Status.NodeName != f.nodeName {
			continue
		}
		if vgName := llv.Status.ActualVGNameOnTheNode; vgName != "" && lvIsMissing(f.sdsCache, llv, vgName) && !isReportedLost(llv, vgName) {
			if _, logged := f.missing[llv.Name]; !logged {
				f.log.Warn(fmt.Sprintf("LV %s of the LVMLogicalVolume %s is not found in VG %s", llv.Spec.ActualLVNameOnTheNode, llv.Name, vgName))
			}
			missing[llv.Name] = struct{}{}
			(*q).Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: llv.Name}})
		}
	}
	f.missing = missing
	return controller.Result{}, nil
}
