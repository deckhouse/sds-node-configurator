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

package controller

import (
	"context"
	"fmt"
	"reflect"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/config"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
)

const SdsLVGConditionsWatcherCtrlName = "sds-conditions-watcher-controller"

// acceptableReasons are the False reasons that describe a Volume Group which is
// still serving its volumes, so they must not drag the aggregate Ready condition —
// and with it the phase, and with it the scheduler's willingness to place new
// volumes — down with them.
//
// They are matched against every condition's reason, whichever type wrote it: most
// come from VGConfigurationApplied, ReasonBlockDeviceNotFound from VGReady.
//
// The file-device reasons and ReasonThinPoolAddressLimit belong here for the
// same reason ReasonValidationFailed does — in every one of them the Volume Group
// is intact and serving, and what is left to do is either an operator decision or
// a retry:
//
//   - ReasonFileDeviceDrift — an entry backing a live Physical Volume was
//     removed from the spec. Only an operator can decide what happens to that
//     PV; taking the Volume Group out of service while they decide would turn a
//     report into an outage.
//
//   - ReasonFileDeviceNotApplied — an entry could not be brought up on the node
//     (no free space, losetup refused, a grow that did not go through). That is
//     capacity which has not arrived, not storage which has broken.
//
//   - ReasonAliasResolutionFailed — the agent cannot canonicalize alias-form PV
//     names and so cannot yet decide whether a loop device is already in the VG.
//     Worth alerting on, since new file devices will not join until it clears,
//     but the existing ones are untouched.
//
//   - ReasonFileDeviceGrowFailed — raising an entry's size did not go through.
//     The growth sequence fails towards the smaller size at every step, so the
//     Volume Group is still the size it was and still serving every volume.
//
//   - ReasonThinPoolAddressLimit — the size requested for a thin pool, absolute
//     or a share of the Volume Group, is larger than its chunk can address. The
//     agent grows the pool only up to that maximum on purpose: LVM itself does
//     not check the limit, and without the stop the data would grow past what the
//     metadata can map. Every pool keeps serving its volumes; growing further
//     takes a new pool with a larger chunk — a capacity decision for the
//     operator, not storage that has broken.
//
//   - ReasonFileDeviceGrowthLimitReached, ReasonFileDeviceGrowthBlocked — the
//     thin pool of an OnDemand file device needs room its backing file cannot
//     get. The pool serves on at the size it has; a write that overtakes it is
//     queued by dm-thin, not failed.
//
//   - ReasonThinPoolHasVolumes — a thin pool was removed from the spec while it
//     still holds thin volumes. The pool and its volumes stay until those are
//     deleted; the rest of the Volume Group is untouched.
//
//   - ReasonThinPoolCreationFailed, ReasonThinPoolReconcileFailed — a thin pool
//     could not be created, extended, tagged or removed. Each thin pool is a
//     separate pool to the scheduler, which finds a failed one absent from
//     status.thinPools or at its old size and places nothing there it cannot
//     hold; the other thin pools and the thick space keep taking volumes.
//
//   - ReasonCacheStale — the agent's LVM cache has not caught up with a Volume
//     Group that is on the node. Nothing is wrong with the Volume Group; that is
//     precisely why the agent refuses to act on it.
//
//   - ReasonBlockDeviceNotFound — some of the Volume Group's Physical Volumes have
//     no BlockDevice resource, so status.nodes lists fewer devices than the node
//     has. The status carrying it was written in that same pass, so the capacity
//     figures are current and the Volume Group keeps serving; a PV deliberately
//     below the minimum size or filtered out must not end its service.
//
// ReasonVGCheckFailed is deliberately NOT here. It means the agent cannot read
// the node's Volume Groups at all, and an LVMVolumeGroup whose backing storage
// the agent has lost sight of is exactly what the scheduler should stop placing
// volumes on. The agent's NodeNotDescribed — no Physical Volume of the Volume Group
// could be named, so status.nodes was left as an earlier pass wrote it — is absent
// for the same reason, and like VGCheckFailed has no constant on this side.
var (
	acceptableReasons = []string{
		internal.ReasonUpdating,
		internal.ReasonValidationFailed,
		internal.ReasonFileDeviceDrift,
		internal.ReasonFileDeviceNotApplied,
		internal.ReasonThinPoolAddressLimit,
		internal.ReasonAliasResolutionFailed,
		internal.ReasonFileDeviceGrowFailed,
		internal.ReasonFileDeviceGrowthLimitReached,
		internal.ReasonFileDeviceGrowthBlocked,
		internal.ReasonCacheStale,
		internal.ReasonBlockDeviceNotFound,
		internal.ReasonThinPoolHasVolumes,
		internal.ReasonThinPoolCreationFailed,
		internal.ReasonThinPoolReconcileFailed,
	}
)

func RunLVGConditionsWatcher(
	mgr manager.Manager,
	cfg config.Options,
	log logger.Logger,
) error {
	log = log.Named(SdsLVGConditionsWatcherCtrlName)
	cl := mgr.GetClient()
	apiReader := mgr.GetAPIReader()
	recorder := newEventRecorder(mgr, SdsLVGConditionsWatcherCtrlName)

	c, err := controller.New(SdsLVGConditionsWatcherCtrlName, mgr, controller.Options{
		Reconciler: reconcile.Func(func(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
			log := log.Named("reconcile")

			log.Info(fmt.Sprintf("reconciler got a request %s", request.String()))

			lvg := &v1alpha1.LVMVolumeGroup{}
			err := cl.Get(ctx, request.NamespacedName, lvg)
			if err != nil {
				log.Error(fmt.Sprintf("unable to get the LVMVolumeGroup %s", request.Name), logger.Err(err))
				return reconcile.Result{}, err
			}

			if lvg.Name == "" {
				log.Info(fmt.Sprintf("seems like the LVMVolumeGroup for the request %s was deleted. Reconcile will stop.", request.Name))
				return reconcile.Result{}, nil
			}

			shouldRequeue, err := reconcileLVGConditions(ctx, cl, apiReader, recorder, log, lvg)
			if err != nil {
				log.Error(fmt.Sprintf("unable to reconcile the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
			}

			if shouldRequeue {
				log.Warn(fmt.Sprintf("the LVMVolumeGroup %s request will be requeued in %s", lvg.Name, cfg.ScanInterval.String()))
				return reconcile.Result{
					RequeueAfter: cfg.ScanInterval,
				}, nil
			}

			log.Info(fmt.Sprintf("reconciler successfully reconciled the LVMVolumeGroup %s", lvg.Name))
			return reconcile.Result{}, nil
		}),
	})

	if err != nil {
		log.Error("unable to create a controller", logger.Err(err))
		return err
	}

	err = c.Watch(source.Kind(mgr.GetCache(), &v1alpha1.LVMVolumeGroup{}, handler.TypedFuncs[*v1alpha1.LVMVolumeGroup, reconcile.Request]{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[*v1alpha1.LVMVolumeGroup], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			log := log.Named("create")

			log.Info(fmt.Sprintf("got a create event for the LVMVolumeGroup %s", e.Object.GetName()))

			request := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: e.Object.GetNamespace(), Name: e.Object.GetName()}}
			q.Add(request)

			log.Info(fmt.Sprintf("CreateFunc added a request for the LVMVolumeGroup %s to the Reconcilers queue", e.Object.GetName()))
		},
		UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[*v1alpha1.LVMVolumeGroup], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			log := log.Named("update")

			log.Info(fmt.Sprintf("got a update event for the LVMVolumeGroup %s", e.ObjectNew.GetName()))
			if reflect.DeepEqual(e.ObjectOld.Status.Conditions, e.ObjectNew.Status.Conditions) {
				log.Info(fmt.Sprintf("no condition changes for the LVMVolumeGroup %s. No need to reconcile", e.ObjectNew.Name))
				return
			}

			request := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: e.ObjectNew.GetNamespace(), Name: e.ObjectNew.GetName()}}
			q.Add(request)
		},
	}))
	if err != nil {
		log.Error("unable to watch the events", logger.Err(err))
		return err
	}

	return nil
}

func reconcileLVGConditions(ctx context.Context, cl client.Client, apiReader client.Reader, recorder conditions.EventRecorder, log logger.Logger, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	log.Debug(fmt.Sprintf("starts the reconciliation for the LVMVolumeGroup %s", lvg.Name))

	if lvg.Status.Conditions == nil {
		log.Info(fmt.Sprintf("the LVMVolumeGroup %s has no conditions, retry later", lvg.Name))
		return true, nil
	}

	verdict, err := updateLVGReadyConditionAndPhase(ctx, cl, apiReader, recorder, lvg)
	if err != nil {
		log.Error(fmt.Sprintf("unable to update the condition %s and the phase of the LVMVolumeGroup %s", internal.TypeReady, lvg.Name), logger.Err(err))
		return true, err
	}

	log.Info(fmt.Sprintf("reconciled the LVMVolumeGroup %s to phase %s, condition %s=%s (%s)",
		lvg.Name, verdict.phase, internal.TypeReady, verdict.ready.Status, verdict.ready.Reason))
	log.Debug(fmt.Sprintf("the LVMVolumeGroup %s condition %s message: %s",
		lvg.Name, internal.TypeReady, verdict.ready.Message))

	return false, nil
}
