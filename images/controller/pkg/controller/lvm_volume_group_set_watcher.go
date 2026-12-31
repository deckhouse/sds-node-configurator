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
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/config"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

const (
	LVMVolumeGroupSetCtrlName = "lvm-volume-group-set-watcher-controller"

	phaseCreated    = "Created"
	phaseNotCreated = "NotCreated"

	reasonWorkInProgress = "WorkInProgress"
	strategyPerNode      = "PerNode"
)

func RunLVMVolumeGroupSetWatcher(
	mgr manager.Manager,
	log logger.Logger,
	cfg config.Options,
	metrics monitoring.Metrics,
) error {
	log = log.Named(LVMVolumeGroupSetCtrlName)
	cl := mgr.GetClient()
	apiReader := mgr.GetAPIReader()
	recorder := newEventRecorder(mgr, LVMVolumeGroupSetCtrlName)
	retries := workqueue.NewTypedItemExponentialFailureRateLimiter[string](cfg.ScanInterval, 5*time.Minute)

	c, err := controller.New(LVMVolumeGroupSetCtrlName, mgr, controller.Options{
		Reconciler: reconcile.Func(func(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
			log := log.Named("reconcile")

			log.Info(fmt.Sprintf("tries to reconcile the request of the LVMVolumeGroupSet %s", request.Name))
			lvgSet := &v1alpha1.LVMVolumeGroupSet{}
			err := cl.Get(ctx, request.NamespacedName, lvgSet)
			if err != nil {
				if errors.IsNotFound(err) {
					retries.Forget(request.Name)
					log.Warn(fmt.Sprintf("seems like the LVMVolumeGroupSet %s has been deleted. Stop the reconcile", lvgSet.Name))
					return reconcile.Result{}, nil
				}

				log.Error(fmt.Sprintf("unable to get the LVMVolumeGroupSet %s", request.Name), logger.Err(err))
				return reconcile.Result{}, err
			}

			previous := lvgSet.Status.Reason
			if lvgSet.Status.ObservedGeneration != lvgSet.Generation {
				retries.Forget(request.Name)
			}
			shouldRequeue, err := reconcileLVMVolumeGroupSet(ctx, cl, apiReader, recorder, log, metrics, lvgSet)
			if err != nil {
				log.Error(fmt.Sprintf("unable to reconcile the LVMVolumeGroupSet %s", lvgSet.Name), logger.Err(err))
				return reconcile.Result{}, err
			}

			if after := lvgSetRetryAfter(retries, lvgSet, previous, shouldRequeue, cfg.ScanInterval); after > 0 {
				log.Warn(fmt.Sprintf("the LVMVolumeGroupSet %s request should be requeued in %s", lvgSet.Name, after))
				return reconcile.Result{RequeueAfter: after}, nil
			}

			log.Info(fmt.Sprintf("successfully reconciled the request of the LVMVolumeGroupSet %s", request.Name))
			return reconcile.Result{}, nil
		}),
	})
	if err != nil {
		log.Error("unable to create the controller", logger.Err(err))
		return err
	}

	return watchLVGSetResources(c, mgr.GetCache(), cl, log)
}

func lvgSetRetryAfter(retries workqueue.TypedRateLimiter[string], set *v1alpha1.LVMVolumeGroupSet, previous string, retry bool, interval time.Duration) time.Duration {
	if !retry || previous != set.Status.Reason {
		retries.Forget(set.Name)
	}
	if !retry {
		return 0
	}
	if set.Spec.Strategy == strategyPerBlockDevice {
		return retries.When(set.Name)
	}
	return interval
}

func watchLVGSetResources(c interface{ Watch(source.Source) error }, informerCache cache.Cache, cl client.Client, log logger.Logger) error {
	err := c.Watch(source.Kind(informerCache, &v1alpha1.LVMVolumeGroupSet{}, handler.TypedFuncs[*v1alpha1.LVMVolumeGroupSet, reconcile.Request]{
		CreateFunc: func(_ context.Context, e event.TypedCreateEvent[*v1alpha1.LVMVolumeGroupSet], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			log := log.Named("create")

			log.Info(fmt.Sprintf("CreateFunc got a create event for the LVMVolumeGroupSet, name: %s", e.Object.GetName()))
			request := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: e.Object.GetNamespace(), Name: e.Object.GetName()}}
			q.Add(request)
			log.Info(fmt.Sprintf("CreateFunc added a request for the LVMVolumeGroupSet %s to the Reconcilers queue", e.Object.GetName()))
		},
		UpdateFunc: func(ctx context.Context, e event.TypedUpdateEvent[*v1alpha1.LVMVolumeGroupSet], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			log := log.Named("update")

			log.Info(fmt.Sprintf("UpdateFunc got a update event for the LVMVolumeGroupSet %s", e.ObjectNew.GetName()))
			if !shouldLVGSetWatcherReconcileUpdateEvent(e.ObjectOld, e.ObjectNew) {
				log.Info(fmt.Sprintf("update event for the LVMVolumeGroupSet %s should not be reconciled as not target changed were made", e.ObjectNew.Name))
				return
			}

			request := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: e.ObjectNew.GetNamespace(), Name: e.ObjectNew.GetName()}}
			q.Add(request)
			if e.ObjectNew.Spec.Strategy == strategyPerNode {
				addRequests(q, setsWaitingForPerNode(ctx, cl, log, e.ObjectNew.Name))
			}
			log.Info(fmt.Sprintf("UpdateFunc added a request for the LVMVolumeGroupSet %s to the Reconcilers queue", e.ObjectNew.Name))
		},
		DeleteFunc: func(ctx context.Context, e event.TypedDeleteEvent[*v1alpha1.LVMVolumeGroupSet], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if e.Object.Spec.Strategy == strategyPerNode {
				addRequests(q, setsWaitingForPerNode(ctx, cl, log, e.Object.Name))
			}
		},
	}))
	if err != nil {
		log.Error("the controller is unable to watch the LVMVolumeGroupSet resources", logger.Err(err))
		return err
	}

	err = c.Watch(source.Kind(informerCache, &v1alpha1.LVMVolumeGroup{},
		handler.TypedEnqueueRequestsFromMapFunc(func(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) []reconcile.Request {
			return lvgSetRequestsForLVG(ctx, cl, log, lvg)
		}),
		predicate.TypedFuncs[*v1alpha1.LVMVolumeGroup]{
			UpdateFunc: func(e event.TypedUpdateEvent[*v1alpha1.LVMVolumeGroup]) bool {
				return shouldLVGSetWatcherReconcileLVGUpdateEvent(e.ObjectOld, e.ObjectNew)
			},
		},
	))
	if err != nil {
		log.Error("the controller is unable to watch the LVMVolumeGroup resources", logger.Err(err))
		return err
	}

	if err := watchLVGSetBlockDevices(c, informerCache, cl, log); err != nil {
		return err
	}

	err = c.Watch(source.Kind(informerCache, &v1.Node{}, handler.TypedFuncs[*v1.Node, reconcile.Request]{
		CreateFunc: func(ctx context.Context, e event.TypedCreateEvent[*v1.Node], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			addRequests(q, lvgSetRequestsForNodeLabels(ctx, cl, log, e.Object.Labels))
		},
		UpdateFunc: func(ctx context.Context, e event.TypedUpdateEvent[*v1.Node], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if maps.Equal(e.ObjectOld.Labels, e.ObjectNew.Labels) {
				return
			}
			addRequests(q, lvgSetRequestsForNodeLabels(ctx, cl, log, e.ObjectOld.Labels, e.ObjectNew.Labels))
		},
		DeleteFunc: func(ctx context.Context, e event.TypedDeleteEvent[*v1.Node], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			addRequests(q, lvgSetRequestsForNodeLabels(ctx, cl, log, e.Object.Labels))
		},
	}))
	if err != nil {
		log.Error("the controller is unable to watch the Node resources", logger.Err(err))
		return err
	}

	return nil
}

func addRequests(q workqueue.TypedRateLimitingInterface[reconcile.Request], requests []reconcile.Request) {
	for _, request := range requests {
		q.Add(request)
	}
}

// lvgSetRequestsForNodeLabels returns the sets whose nodeSelector matches any of
// the given label sets of a node. A set otherwise learns about a node only when
// the set or one of its LVMVolumeGroups changes, so a node that joined the
// cluster, or got the label, after the set was created waited for that.
func lvgSetRequestsForNodeLabels(ctx context.Context, cl client.Client, log logger.Logger, nodeLabels ...map[string]string) []reconcile.Request {
	lvgSets := &v1alpha1.LVMVolumeGroupSetList{}
	if err := cl.List(ctx, lvgSets); err != nil {
		log.Error("unable to list the LVMVolumeGroupSets for a node event", logger.Err(err))
		return nil
	}

	var requests []reconcile.Request
	for _, lvgSet := range lvgSets.Items {
		selector, err := metav1.LabelSelectorAsSelector(lvgSet.Spec.NodeSelector)
		if err != nil {
			log.Error(fmt.Sprintf("unable to parse the nodeSelector of the LVMVolumeGroupSet %s", lvgSet.Name), logger.Err(err))
			continue
		}
		for _, set := range nodeLabels {
			// GetNodes reads an empty selector as every node; so does this.
			if selector == labels.Nothing() || selector.Matches(labels.Set(set)) {
				requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: lvgSet.Name}})
				break
			}
		}
	}

	return requests
}

func shouldLVGSetWatcherReconcileUpdateEvent(oldLVG, newLVG *v1alpha1.LVMVolumeGroupSet) bool {
	return !reflect.DeepEqual(oldLVG.Spec, newLVG.Spec) ||
		(oldLVG.DeletionTimestamp == nil) != (newLVG.DeletionTimestamp == nil)
}

// setLVGSetFinalizer puts internal.LVGSetFinalizer on lvgSet (on) or takes it
// off. The write is a patch with an optimistic lock: it replaces the whole list
// of finalizers, and one somebody else added meanwhile must not be lost.
func setLVGSetFinalizer(ctx context.Context, cl client.Client, lvgSet *v1alpha1.LVMVolumeGroupSet, on bool) error {
	if slices.Contains(lvgSet.Finalizers, internal.LVGSetFinalizer) == on {
		return nil
	}
	patched := lvgSet.DeepCopy()
	if on {
		patched.Finalizers = append(patched.Finalizers, internal.LVGSetFinalizer)
	} else {
		patched.Finalizers = slices.DeleteFunc(patched.Finalizers, func(f string) bool { return f == internal.LVGSetFinalizer })
	}
	if err := cl.Patch(ctx, patched, client.MergeFromWithOptions(lvgSet, client.MergeFromWithOptimisticLock{})); err != nil {
		if !on && errors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("update the finalizer of the LVMVolumeGroupSet %s: %w", lvgSet.Name, err)
	}
	lvgSet.Finalizers = patched.Finalizers
	lvgSet.ResourceVersion = patched.ResourceVersion
	return nil
}

// Only desired configuration and readiness phase changes need another pass.
func shouldLVGSetWatcherReconcileLVGUpdateEvent(oldLVG, newLVG *v1alpha1.LVMVolumeGroup) bool {
	oldUID, oldMarked := oldLVG.Labels[v1alpha1.LocalStorageClassUIDLabel]
	newUID, newMarked := newLVG.Labels[v1alpha1.LocalStorageClassUIDLabel]
	// The class label decides which set a group belongs to (ownedByAnotherClass),
	// and labels do not move the generation.
	return oldLVG.Generation != newLVG.Generation || oldLVG.Status.Phase != newLVG.Status.Phase ||
		oldLVG.Annotations[lvgSetUIDAnnotation] != newLVG.Annotations[lvgSetUIDAnnotation] ||
		oldLVG.Labels[lvgSetBlockDeviceLabel] != newLVG.Labels[lvgSetBlockDeviceLabel] ||
		oldMarked != newMarked || oldUID != newUID
}

// lvgSetRequestsForLVG returns the sets whose template names the Volume Group of
// lvg. The name is immutable on both, so it finds the set of a group the set
// created as well as of one that is gone.
func lvgSetRequestsForLVG(ctx context.Context, cl client.Client, log logger.Logger, lvg *v1alpha1.LVMVolumeGroup) []reconcile.Request {
	lvgSets := &v1alpha1.LVMVolumeGroupSetList{}
	if err := cl.List(ctx, lvgSets); err != nil {
		log.Error(fmt.Sprintf("unable to list the LVMVolumeGroupSets for the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		return nil
	}

	var requests []reconcile.Request
	for _, lvgSet := range lvgSets.Items {
		if (lvgSet.Spec.Strategy == strategyPerBlockDevice && affectsBlockDeviceSet(&lvgSet, lvg)) ||
			(lvgSet.Spec.Strategy != strategyPerBlockDevice && lvgSet.Spec.LVGTemplate.ActualVGNameOnTheNode == lvg.Spec.ActualVGNameOnTheNode) {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: lvgSet.Name}})
		}
	}

	return requests
}

func reconcileLVMVolumeGroupSet(ctx context.Context, cl client.Client, lvgReader client.Reader, recorder conditions.EventRecorder, log logger.Logger, metrics monitoring.Metrics, lvgSet *v1alpha1.LVMVolumeGroupSet) (bool, error) {
	log.Debug(fmt.Sprintf("starts the reconciliation of the LVMVolumeGroupSet %s", lvgSet.Name))

	// A set being deleted creates and changes nothing any more; its finalizer
	// comes off, and with it the set. The passes of one set run one at a time,
	// so a pass that started before the deletion has finished by now.
	if lvgSet.DeletionTimestamp != nil {
		log.Info(fmt.Sprintf("the LVMVolumeGroupSet %s is being deleted; its LVMVolumeGroups are left as they are", lvgSet.Name))
		return false, setLVGSetFinalizer(ctx, cl, lvgSet, false)
	}
	if err := setLVGSetFinalizer(ctx, cl, lvgSet, true); err != nil {
		return false, err
	}
	generationChanged := lvgSet.Status.ObservedGeneration != lvgSet.Generation
	if lvgSet.Spec.Strategy == strategyPerBlockDevice {
		if lvgSet.Status.Phase == "" || generationChanged {
			if err := updateLVMVolumeGroupSetPhaseIfNeeded(ctx, cl, lvgReader, recorder, log, lvgSet, v1alpha1.PhasePending, reasonWorkInProgress); err != nil {
				return false, err
			}
		}
		return reconcileLVGSetPerBlockDevice(ctx, cl, lvgReader, recorder, log, metrics, lvgSet)
	}

	log.Debug(fmt.Sprintf("tries to get nodes by the LVMVolumeGroupSet %s nodeSelector", lvgSet.Name))
	nodes, err := GetNodes(ctx, cl, metrics, lvgSet.Spec.NodeSelector)
	if err != nil {
		return false, err
	}
	log.Debug(fmt.Sprintf("successfully got nodes by the LVMVolumeGroupSet %s nodeSelector", lvgSet.Name))
	log.Trace(fmt.Sprintf("nodes: %+v", nodes))

	currentLVGs, err := getLVMVolumeGroupsForSet(ctx, cl, lvgReader, metrics, lvgSet, nodes)
	if err != nil {
		return false, err
	}
	// Pending stands for a spec the controller has not acted on yet. Passes
	// triggered by children must not take the set out of Created and back.
	if lvgSet.Status.Phase == "" || generationChanged {
		err := updateLVMVolumeGroupSetPhaseIfNeeded(ctx, cl, lvgReader, recorder, log, lvgSet, v1alpha1.PhasePending, reasonWorkInProgress)
		if err != nil {
			return false, err
		}
	}

	log.Debug(fmt.Sprintf("starts to validate the LVMVolumeGroupSet %s nodes", lvgSet.Name))
	valid, reason := validateLVMVolumeGroupSetNodes(nodes)
	if !valid {
		log.Warn(fmt.Sprintf("the LVMVolumeGroupSet %s nodes are invalid: %s", lvgSet.Name, reason))
		// No child is created here, so a stale list can only delay a status update.
		// The groups the set already has stay where they are and are still
		// counted; only the desired count drops to the nodes that match.
		err = updateLVMVolumeGroupSetLVGsIfNeeded(ctx, cl, lvgReader, log, lvgSet, currentLVGs, nodes)
		if err != nil {
			return false, err
		}

		err = updateLVMVolumeGroupSetPhaseIfNeeded(ctx, cl, lvgReader, recorder, log, lvgSet, phaseNotCreated, reason)
		if err != nil {
			return false, err
		}

		return true, nil
	}
	log.Debug(fmt.Sprintf("the LVMVolumeGroupSet %s nodes are valid", lvgSet.Name))

	log.Debug(fmt.Sprintf("tries to provide LVMVolumeGroups by the LVMVolumeGroupSet %s", lvgSet.Name))
	conflicts, err := provideLVMVolumeGroupsBySet(ctx, cl, lvgReader, log, lvgSet, nodes, currentLVGs)
	if err != nil {
		log.Error(fmt.Sprintf("unable to provide LVMVolumeGroups by LVMVolumeGroupSet %s", lvgSet.Name), logger.Err(err))
		updErr := updateLVMVolumeGroupSetPhaseIfNeeded(ctx, cl, lvgReader, recorder, log, lvgSet, phaseNotCreated, err.Error())
		if updErr != nil {
			return false, updErr
		}
		return false, err
	}
	log.Debug(fmt.Sprintf("successfully provided LVMVolumeGroups by the LVMVolumeGroupSet %s", lvgSet.Name))

	if len(conflicts) > 0 {
		reason := "LVMVolumeGroups already managed by another LocalStorageClass or a PerBlockDevice set are not taken over: " + strings.Join(conflicts, "; ")
		log.Warn(fmt.Sprintf("the LVMVolumeGroupSet %s: %s", lvgSet.Name, reason))
		return false, updateLVMVolumeGroupSetPhaseIfNeeded(ctx, cl, lvgReader, recorder, log, lvgSet, phaseNotCreated, reason)
	}

	err = updateLVMVolumeGroupSetPhaseIfNeeded(ctx, cl, lvgReader, recorder, log, lvgSet, phaseCreated, "")
	if err != nil {
		return false, err
	}

	return false, nil
}

// provideLVMVolumeGroupsBySet brings the set's LVMVolumeGroups in line with it
// and returns the groups the set must not take over.
func provideLVMVolumeGroupsBySet(ctx context.Context, cl client.Client, lvgReader client.Reader, log logger.Logger, lvgSet *v1alpha1.LVMVolumeGroupSet, nodes map[string]v1.Node, currentLVGs map[string]v1alpha1.LVMVolumeGroup) ([]string, error) {
	//nolint:gocritic
	switch lvgSet.Spec.Strategy {
	case strategyPerNode:
		log.Debug(fmt.Sprintf("the LVMVolumeGroupSet %s has strategy %s, tries to provide the LVMVolumeGroups", lvgSet.Name, strategyPerNode))
		conflicts, err := provideLVMVolumeGroupsPerNode(ctx, cl, lvgReader, log, lvgSet, nodes, currentLVGs)
		if err != nil {
			log.Error(fmt.Sprintf("unable to provide LVMVolumeGroups by the LVMVolumeGroupSet %s with strategy %s", lvgSet.Name, strategyPerNode), logger.Err(err))
			return nil, err
		}
		log.Debug(fmt.Sprintf("successfully provided LVMVolumeGroups by the LVMVolumeGroupSet %s with strategy %s", lvgSet.Name, strategyPerNode))
		return conflicts, nil
	default:
		return nil, fmt.Errorf("LVMVolumeGroupSet %s strategy %s is not implemented", lvgSet.Name, lvgSet.Spec.Strategy)
	}
}

// getLVMVolumeGroupsForSet builds the child snapshot a pass provisions from and
// counts in the status. A generation is not observed until this read succeeds.
func getLVMVolumeGroupsForSet(ctx context.Context, cl client.Client, lvgReader client.Reader, metrics monitoring.Metrics, lvgSet *v1alpha1.LVMVolumeGroupSet, nodes map[string]v1.Node) (map[string]v1alpha1.LVMVolumeGroup, error) {
	currentLVGs, err := GetLVMVolumeGroups(ctx, cl, metrics)
	if err != nil {
		return nil, err
	}
	// Confirm a cache miss only before creating a child. A lagging cache may
	// omit a child on this node while a smaller name has become free; creating
	// under that name would duplicate the node's VG. Creation cannot use a
	// conditional write to the missing object. On a LIST error nothing is created.
	// One authoritative list supplies both missing children and occupied names
	// for all selected nodes in this pass.
	for nodeName := range nodes {
		if matchConfiguredLVGWithExistingOne(configureLVGBySet(lvgSet, nodes[nodeName]), currentLVGs) == nil {
			currentLVGs, err = GetLVMVolumeGroups(ctx, lvgReader, metrics)
			if err != nil {
				return nil, err
			}
			break
		}
	}

	return currentLVGs, nil
}

// provideLVMVolumeGroupsPerNode brings every child to the template, creates the
// missing ones and records them in the status. currentLVGs is updated in place
// with what the pass wrote, so the caller sees the children it counted.
func provideLVMVolumeGroupsPerNode(ctx context.Context, cl client.Client, lvgReader client.Reader, log logger.Logger, lvgSet *v1alpha1.LVMVolumeGroupSet, nodes map[string]v1.Node, currentLVGs map[string]v1alpha1.LVMVolumeGroup) ([]string, error) {
	var conflicts []string
	for _, nodeName := range slices.Sorted(maps.Keys(nodes)) {
		configuredLVG := configureLVGBySet(lvgSet, nodes[nodeName])
		log.Trace(fmt.Sprintf("configurated LVMVolumeGroup: %+v", configuredLVG))

		currentLVG := matchConfiguredLVGWithExistingOne(configuredLVG, currentLVGs)
		if currentLVG != nil {
			log.Debug(fmt.Sprintf("tries to update the LVMVolumeGroup %s", currentLVG.Name))
			updated, err := updateLVMVolumeGroupByConfiguredFromSet(ctx, cl, currentLVG, configuredLVG)
			if err != nil {
				log.Error(fmt.Sprintf("unable to update the LVMVolumeGroup %s", currentLVG.Name), logger.Err(err))
				return nil, err
			}
			currentLVGs[currentLVG.Name] = *currentLVG
			if updated {
				log.Info(fmt.Sprintf("LVMVolumeGroup %s has been successfully updated", currentLVG.Name))
			}
			continue
		}
		if foreign := findForeignLVG(configuredLVG, currentLVGs); foreign != nil {
			owner := fmt.Sprintf("local-storage-class-uid %q", foreign.Labels[v1alpha1.LocalStorageClassUIDLabel])
			if uid := foreign.Annotations[lvgSetUIDAnnotation]; uid != "" {
				owner = fmt.Sprintf("PerBlockDevice set UID %q, BlockDevice %s", uid, foreign.Labels[lvgSetBlockDeviceLabel])
			}
			conflicts = append(conflicts, fmt.Sprintf("%s on the node %s (%s)", foreign.Name, nodeName, owner))
			continue
		}

		configuredLVG.Name = configureLVGNameFromSet(lvgSet, currentLVGs)
		log.Debug(fmt.Sprintf("tries to create the LVMVolumeGroup %s", configuredLVG.Name))
		err := createLVMVolumeGroup(ctx, cl, configuredLVG)
		if err != nil {
			log.Error(fmt.Sprintf("unable to create the LVMVolumeGroup %s", configuredLVG.Name), logger.Err(err))
			return nil, err
		}
		currentLVGs[configuredLVG.Name] = *configuredLVG
		log.Info(fmt.Sprintf("the LVMVolumeGroup %s has been created", configuredLVG.Name))
	}

	log.Debug(fmt.Sprintf("tries to update the LVMVolumeGroupSet %s status by its LVMVolumeGroups", lvgSet.Name))
	err := updateLVMVolumeGroupSetLVGsIfNeeded(ctx, cl, lvgReader, log, lvgSet, currentLVGs, nodes)
	if err != nil {
		log.Error(fmt.Sprintf("unable to update the LVMVolumeGroupSet %s status", lvgSet.Name), logger.Err(err))
		return nil, err
	}

	return conflicts, nil
}

// matchConfiguredLVGWithExistingOne finds the LVMVolumeGroup the set keeps where
// lvg is configured: on its node, for its Volume Group, and not of another
// LocalStorageClass or a PerBlockDevice set.
func matchConfiguredLVGWithExistingOne(lvg *v1alpha1.LVMVolumeGroup, lvgs map[string]v1alpha1.LVMVolumeGroup) *v1alpha1.LVMVolumeGroup {
	for _, l := range lvgs {
		if sameVolumeGroup(&l, lvg) && !foreignToPerNode(&l, lvg.Labels) {
			return &l
		}
	}

	return nil
}

func foreignToPerNode(group *v1alpha1.LVMVolumeGroup, setLabels map[string]string) bool {
	return group.Annotations[lvgSetUIDAnnotation] != "" || ownedByAnotherClass(group, setLabels)
}

func findForeignLVG(lvg *v1alpha1.LVMVolumeGroup, lvgs map[string]v1alpha1.LVMVolumeGroup) *v1alpha1.LVMVolumeGroup {
	for _, name := range slices.Sorted(maps.Keys(lvgs)) {
		l := lvgs[name]
		if sameVolumeGroup(&l, lvg) && foreignToPerNode(&l, lvg.Labels) {
			return &l
		}
	}
	return nil
}

func sameVolumeGroup(a, b *v1alpha1.LVMVolumeGroup) bool {
	return a.Spec.Local.NodeName == b.Spec.Local.NodeName && a.Spec.ActualVGNameOnTheNode == b.Spec.ActualVGNameOnTheNode
}

// ownedByAnotherClass reports whether existing is marked as the storage of a
// LocalStorageClass other than the one the set's labels name (or none): the
// set's own match by node and Volume Group name is not enough to take it over.
// A class deleted and created again under its name has another UID, so its
// set does not pick up the groups (and Retain volumes) of the old one. An
// LVMVolumeGroup without the label is matched as before.
func ownedByAnotherClass(existing *v1alpha1.LVMVolumeGroup, setLabels map[string]string) bool {
	uid, marked := existing.Labels[v1alpha1.LocalStorageClassUIDLabel]
	return marked && uid != setLabels[v1alpha1.LocalStorageClassUIDLabel]
}

// updateLVMVolumeGroupByConfiguredFromSet brings the fields the set manages back
// to the template. They are compared by value: the API server drops an empty
// fileDevices list and writes sizes back in their canonical form.
//
// existing is the child as the pass read it, from the cache or from the LIST
// that confirmed a cache miss. A child already in line with the template is
// returned with no read and no write. Otherwise the child is written under
// RetryOnConflict, and every attempt, the first one too, reads the child
// again by name through cl and puts the template on what it read: the copy
// of the pass may be older than the child. A child the cache does not show
// yet, one the confirming LIST found, fails that read: the pass then writes
// nothing to it and fails, and a later pass, once the cache shows the child,
// brings it to the template.
//
// The pass chose the child by its node and its Volume Group name, the read
// finds it by its resource name. The child may be gone and its name taken by
// another LVMVolumeGroup, so the read one gets the template only while its
// UID, node and Volume Group name are those of the chosen child; otherwise
// nothing is written, the pass fails, and the next pass chooses the child
// anew. A child the read finds already in line with the template, brought
// there by another writer, is not written.
//
// On success existing holds the child as it now is, the one written or the
// one the read found in line, and the result tells whether this call wrote
// it.
func updateLVMVolumeGroupByConfiguredFromSet(ctx context.Context, cl client.Client, existing, configured *v1alpha1.LVMVolumeGroup) (bool, error) {
	if managedLVGFieldsEqual(existing, configured) {
		return false, nil
	}

	key := client.ObjectKeyFromObject(existing)
	uid, nodeName, vgName := existing.UID, existing.Spec.Local.NodeName, existing.Spec.ActualVGNameOnTheNode
	var target *v1alpha1.LVMVolumeGroup
	written := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		target = &v1alpha1.LVMVolumeGroup{}
		if err := cl.Get(ctx, key, target); err != nil {
			return fmt.Errorf("unable to read the LVMVolumeGroup %s before bringing it to the template: %w", key.Name, err)
		}
		if target.UID != uid || target.Spec.Local.NodeName != nodeName || target.Spec.ActualVGNameOnTheNode != vgName || ownedByAnotherClass(target, configured.Labels) {
			return fmt.Errorf("the LVMVolumeGroup %s is no longer the one the LVMVolumeGroupSet keeps for the Volume Group %s on the node %s", key.Name, vgName, nodeName)
		}
		if managedLVGFieldsEqual(target, configured) {
			return nil
		}
		target.Spec.ThinPools = configured.Spec.ThinPools
		target.Spec.BlockDeviceSelector = configured.Spec.BlockDeviceSelector
		target.Spec.FileDevices = inheritFileDeviceDirectories(configured.Spec.FileDevices, target.Spec.FileDevices)
		target.Spec.ReleaseEmptyBlockDevices = configured.Spec.ReleaseEmptyBlockDevices
		if err := cl.Update(ctx, target); err != nil {
			return err
		}
		written = true
		return nil
	})
	if err != nil {
		return false, err
	}
	*existing = *target

	return written, nil
}

// inheritFileDeviceDirectories returns the template's fileDevices with every
// entry that names no directory given the directory of the stored entry with the
// same name.
//
// A template may leave `directory` out; the module's mutating webhook fills it in
// on each LVMVolumeGroup when the entry is created. Compared as they are, the
// template and the LVMVolumeGroup would then differ forever, and every pass would
// write the template back — a request the webhook would have to repair each
// time, and one that fails while the webhook is down. Entries new to the
// LVMVolumeGroup stay without a directory and get it from the webhook. The
// template is not modified.
func inheritFileDeviceDirectories(template, stored []v1alpha1.LVMVolumeGroupFileDeviceSpec) []v1alpha1.LVMVolumeGroupFileDeviceSpec {
	if !slices.ContainsFunc(template, func(fd v1alpha1.LVMVolumeGroupFileDeviceSpec) bool { return fd.Directory == "" }) {
		return template
	}
	dirs := make(map[string]string, len(stored))
	for _, fd := range stored {
		if fd.Directory != "" {
			dirs[fd.Name] = fd.Directory
		}
	}
	out := slices.Clone(template)
	for i := range out {
		if out[i].Directory == "" {
			out[i].Directory = dirs[out[i].Name]
		}
	}
	return out
}

// updateLVMVolumeGroupSetLVGsIfNeeded records in the status the LVMVolumeGroups
// of the set as they are now. lvgs are all the LVMVolumeGroups of the cluster.
func updateLVMVolumeGroupSetLVGsIfNeeded(ctx context.Context, cl client.Client, apiReader client.Reader, log logger.Logger, lvgSet *v1alpha1.LVMVolumeGroupSet, lvgs map[string]v1alpha1.LVMVolumeGroup, nodes map[string]v1.Node) error {
	clusterNodes := &v1.NodeList{}
	if err := cl.List(ctx, clusterNodes); err != nil {
		return fmt.Errorf("listing the nodes: %w", err)
	}
	existing := make(map[string]struct{}, len(clusterNodes.Items))
	for _, n := range clusterNodes.Items {
		existing[n.Name] = struct{}{}
	}

	// The state UpdateStatus read and wrote, kept so the server-side values can be
	// mirrored onto the caller's object below.
	var written *v1alpha1.LVMVolumeGroupSet

	err := updateStatus(ctx, apiReader, cl, lvgSet, func(fresh *v1alpha1.LVMVolumeGroupSet) {
		written = fresh
		setLVMVolumeGroupSetLVGs(fresh, lvgs, nodes, existing)
	})
	if err != nil {
		return err
	}

	lvgSet.Status = written.Status
	lvgSet.ResourceVersion = written.ResourceVersion

	log.Debug(fmt.Sprintf("the LVMVolumeGroupSet %s has %d LVMVolumeGroups, %d of them Ready, of %d desired", lvgSet.Name,
		lvgSet.Status.CurrentLVMVolumeGroupsCount, lvgSet.Status.ReadyLVMVolumeGroupsCount, lvgSet.Status.DesiredLVMVolumeGroupsCount))
	return nil
}

// setLVMVolumeGroupSetLVGs lists in the status the groups the set created that
// still exist, together with the group it keeps on each of its nodes, and counts
// how many of them are Ready.
//
// A group the set finds on its node under another name, left by an earlier pass
// whose status write was lost or created before the set, is the one the set
// keeps there and is listed with the rest.
//
// A group whose node is no longer in the cluster, existingNodes being every node
// there is, is dropped from the list but not deleted: its Volume Group outlives
// the node, and the node may come back under the same name.
func setLVMVolumeGroupSetLVGs(lvgSet *v1alpha1.LVMVolumeGroupSet, lvgs map[string]v1alpha1.LVMVolumeGroup, nodes map[string]v1.Node, existingNodes map[string]struct{}) {
	listed := make([]v1alpha1.LVMVolumeGroupSetStatusLVG, 0, len(nodes))
	for _, entry := range lvgSet.Status.CreatedLVGs {
		// The node is taken from the group, not from the entry: a name the set
		// gave back to a new group may now stand for one on another node.
		if lvg, exists := lvgs[entry.LVMVolumeGroupName]; exists {
			if _, onNode := existingNodes[lvg.Spec.Local.NodeName]; !onNode {
				continue
			}
			if foreignToPerNode(&lvg, lvgSet.Spec.LVGTemplate.Metadata.Labels) {
				continue
			}
			listed = append(listed, v1alpha1.LVMVolumeGroupSetStatusLVG{
				LVMVolumeGroupName: lvg.Name,
				NodeName:           lvg.Spec.Local.NodeName,
			})
		}
	}

	for _, nodeName := range slices.Sorted(maps.Keys(nodes)) {
		lvg := matchConfiguredLVGWithExistingOne(configureLVGBySet(lvgSet, nodes[nodeName]), lvgs)
		if lvg == nil || slices.ContainsFunc(listed, func(entry v1alpha1.LVMVolumeGroupSetStatusLVG) bool {
			return entry.LVMVolumeGroupName == lvg.Name
		}) {
			continue
		}
		listed = append(listed, v1alpha1.LVMVolumeGroupSetStatusLVG{
			LVMVolumeGroupName: lvg.Name,
			NodeName:           lvg.Spec.Local.NodeName,
		})
	}

	ready := 0
	for _, entry := range listed {
		if lvgs[entry.LVMVolumeGroupName].Status.Phase == v1alpha1.PhaseReady {
			ready++
		}
	}

	lvgSet.Status.CreatedLVGs = listed
	lvgSet.Status.CurrentLVMVolumeGroupsCount = len(listed)
	lvgSet.Status.DesiredLVMVolumeGroupsCount = len(nodes)
	lvgSet.Status.ReadyLVMVolumeGroupsCount = ready
}

func createLVMVolumeGroup(ctx context.Context, cl client.Client, lvg *v1alpha1.LVMVolumeGroup) error {
	return cl.Create(ctx, lvg)
}

// configureLVGBySet returns the LVMVolumeGroup the set keeps on node, without a
// name: the name is chosen only when the group is created.
func configureLVGBySet(lvgSet *v1alpha1.LVMVolumeGroupSet, node v1.Node) *v1alpha1.LVMVolumeGroup {
	return &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{
			Labels: lvgSet.Spec.LVGTemplate.Metadata.Labels,
		},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode:    lvgSet.Spec.LVGTemplate.ActualVGNameOnTheNode,
			BlockDeviceSelector:      lvgSet.Spec.LVGTemplate.BlockDeviceSelector,
			ThinPools:                slices.Clone(lvgSet.Spec.LVGTemplate.ThinPools),
			Type:                     lvgSet.Spec.LVGTemplate.Type,
			FileDevices:              lvgSet.Spec.LVGTemplate.FileDevices,
			ReleaseEmptyBlockDevices: lvgSet.Spec.LVGTemplate.ReleaseEmptyBlockDevices,
			Local: v1alpha1.LVMVolumeGroupLocalSpec{
				NodeName: node.Name,
			},
		},
	}
}

// configureLVGNameFromSet returns the first name of the form <set>-<n> that no
// LVMVolumeGroup has. A group deleted from the set gets its name back.
func configureLVGNameFromSet(lvgSet *v1alpha1.LVMVolumeGroupSet, lvgs map[string]v1alpha1.LVMVolumeGroup) string {
	for i := 0; ; i++ {
		name := fmt.Sprintf("%s-%d", lvgSet.Name, i)
		if _, taken := lvgs[name]; !taken {
			return name
		}
	}
}

func GetNodes(ctx context.Context, cl client.Client, metrics monitoring.Metrics, selector *metav1.LabelSelector) (map[string]v1.Node, error) {
	list := &v1.NodeList{}
	s, err := metav1.LabelSelectorAsSelector(selector)
	if err != nil {
		return nil, err
	}
	if s == labels.Nothing() {
		s = nil
	}
	start := time.Now()
	err = cl.List(ctx, list, &client.ListOptions{LabelSelector: s})
	metrics.APIMethodsDuration(LVMVolumeGroupSetCtrlName, "list").Observe(metrics.GetEstimatedTimeInSeconds(start))
	metrics.APIMethodsExecutionCount(LVMVolumeGroupSetCtrlName, "list").Inc()
	if err != nil {
		metrics.APIMethodsErrors(LVMVolumeGroupSetCtrlName, "list").Inc()
		return nil, err
	}

	result := make(map[string]v1.Node, len(list.Items))
	for _, item := range list.Items {
		result[item.Name] = item
	}

	return result, nil
}

// readyConditionForSetPhase translates a phase this controller is about to write
// into the Ready condition that goes with it.
//
// The phase is derived from the condition in the resources that were built this
// way from the start. Here it is the other way round, because the phase came
// first and is the load-bearing contract: the strings are part of the published
// API and are what operators watch. Deriving the condition from the phase keeps
// the two in step by construction, with one place to look.
//
// reason carries free-form text, including raw error strings, so it becomes the
// condition's message rather than its reason.
func readyConditionForSetPhase(generation int64, phase, reason string) metav1.Condition {
	cond := metav1.Condition{
		Type:               conditions.TypeReady,
		ObservedGeneration: generation,
		Message:            reason,
	}

	switch phase {
	case phaseCreated:
		cond.Status = metav1.ConditionTrue
		cond.Reason = conditions.ReasonReconciled
	case v1alpha1.PhasePending:
		cond.Status = metav1.ConditionFalse
		cond.Reason = conditions.ReasonPending
	case phaseNotCreated:
		cond.Status = metav1.ConditionFalse
		cond.Reason = conditions.ReasonReconcileFailed
	default:
		// Nothing has observed the set yet. The phase enum admits the empty
		// string, so this is reachable rather than defensive.
		cond.Status = metav1.ConditionUnknown
		cond.Reason = conditions.ReasonPending
	}

	if cond.Message == "" {
		cond.Message = fmt.Sprintf("the LVMVolumeGroupSet is in the %s phase", phase)
	}

	// reason is free-form and carries raw error strings, while the schema caps
	// the condition message at 32768. Over the cap the API server rejects the
	// whole status write, so the set would keep reporting its previous verdict
	// and the reconcile would fail on the write rather than on what actually
	// went wrong. conditions.Set does not truncate: it is a thin wrapper over
	// meta.SetStatusCondition.
	cond.Message = conditions.TruncateMessage(cond.Message)

	return cond
}

// updateLVMVolumeGroupSetPhaseIfNeeded writes the phase of the set together with
// the Ready condition that goes with it. A write that moves Ready records an
// Event on the set through recorder, which may be nil.
func updateLVMVolumeGroupSetPhaseIfNeeded(ctx context.Context, cl client.Client, apiReader client.Reader, recorder conditions.EventRecorder, log logger.Logger, lvgSet *v1alpha1.LVMVolumeGroupSet, phase, reason string) error {
	log.Debug(fmt.Sprintf("tries to update the LVMVolumeGroupSet %s status phase to %s and reason to %s", lvgSet.Name, phase, reason))

	// The state UpdateStatus read and wrote, kept so the server-side values can be
	// mirrored onto the caller's object below.
	var written *v1alpha1.LVMVolumeGroupSet

	err := updateStatus(ctx, apiReader, cl, lvgSet, func(fresh *v1alpha1.LVMVolumeGroupSet) {
		written = fresh
		fresh.Status.Phase = phase
		fresh.Status.Reason = reason
		// Acknowledge the generation this pass acted on. A status retry may read
		// a newer spec, which no pass has applied yet: observing it here would
		// keep its own pass from going through Pending.
		fresh.Status.ObservedGeneration = lvgSet.Generation
		conditions.Set(&fresh.Status.Conditions, readyConditionForSetPhase(lvgSet.Generation, phase, reason))
	}, conditions.WithEvents(recorder, lvgSetConditions))
	if err != nil {
		log.Error(fmt.Sprintf("unable to update the LVMVolumeGroupSet %s", lvgSet.Name), logger.Err(err))
		return err
	}

	lvgSet.Status = written.Status
	lvgSet.ResourceVersion = written.ResourceVersion

	log.Debug(fmt.Sprintf("successfully updated the LVMVolumeGroupSet %s to phase %s and reason %s", lvgSet.Name, phase, reason))
	return nil
}

func validateLVMVolumeGroupSetNodes(nodes map[string]v1.Node) (bool, string) {
	if len(nodes) == 0 {
		return false, "no nodes found by specified nodeSelector"
	}

	return true, ""
}

func managedLVGFieldsEqual(existing, desired *v1alpha1.LVMVolumeGroup) bool {
	return equality.Semantic.DeepEqual(existing.Spec.ThinPools, desired.Spec.ThinPools) &&
		equality.Semantic.DeepEqual(existing.Spec.BlockDeviceSelector, desired.Spec.BlockDeviceSelector) &&
		equality.Semantic.DeepEqual(existing.Spec.FileDevices, inheritFileDeviceDirectories(desired.Spec.FileDevices, existing.Spec.FileDevices)) &&
		existing.Spec.ReleaseEmptyBlockDevices == desired.Spec.ReleaseEmptyBlockDevices
}
