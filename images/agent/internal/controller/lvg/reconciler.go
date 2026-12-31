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

package lvg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/ondemand"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoollock"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const ReconcilerName = "lvm-volume-group-watcher-controller"

// udevadmTriggerTimeout is the deadline of the context each best-effort
// `udevadm trigger --action=change <paths>` the reconciler issues runs under
// (see triggerUdevForPaths). The trigger only enqueues uevents in the kernel
// and normally returns within ~100ms; 10s leaves a wide safety margin for
// nodes under heavy stress. It is the deadline of the context, not a cap on
// the call: once it passes, the nsenter wrapper the command started is killed,
// and the call returns only when the udevadm that nsenter forked closes the
// stderr it inherited, since the command sets no WaitDelay.
const udevadmTriggerTimeout = 10 * time.Second

// udevadmTriggerCmdLabel is the metric label used for UdevadmTrigger in
// UtilsCommandsDuration / UtilsCommandsExecutionCount / UtilsCommandsErrorsCount.
// Keep it in sync with how operators query Prometheus.
const udevadmTriggerCmdLabel = "udevadm-trigger"

// defaultRequeueInterval is the retry cadence used when VolumeGroupScanInterval
// carries no value. It exists because a zero RequeueAfter means "do not requeue"
// to controller-runtime, so an unset interval would silently turn every
// deliberate retry in this reconciler into a dropped one. config.NewConfig always
// sets a positive value; the fallback is for the zero-value Config a caller can
// still construct.
const defaultRequeueInterval = 5 * time.Second

// The backoff for retrying an LVMVolumeGroup whose reconcile made no progress.
const (
	// noProgressRetryMaxShift bounds the doubling. With the default 5s base the
	// intervals run 5s, 10s, 20s, 40s, 80s, 160s and then hit the ceiling below,
	// so an LVMVolumeGroup settles onto the ceiling on its seventh round, roughly
	// five minutes after the first round that made no progress.
	noProgressRetryMaxShift = 6
	// noProgressRetryMaxInterval is the ceiling. Deliberately far below
	// controller-runtime's resync — the LVMVolumeGroup has to keep being retried on
	// its own — and short enough that an operator who has just freed space or fixed
	// the node sees it recover rather than assuming it is stuck.
	noProgressRetryMaxInterval = 5 * time.Minute
)

// lvmDefaultPhysicalExtent is LVM's default PE when vgcreate is run without --physicalextentsize.
var lvmDefaultPhysicalExtent = resource.MustParse("4Mi")

// extentSizeForThinPoolAlign returns a positive extent size for AlignSizeToExtent.
// Status.ExtentSize stays zero until the discoverer runs; it is also zero before the VG exists.
func extentSizeForThinPoolAlign(lvg *v1alpha1.LVMVolumeGroup, vg *internal.VGData) resource.Quantity {
	if vg != nil && vg.VGExtentSize.Value() > 0 {
		return vg.VGExtentSize
	}
	if lvg != nil && lvg.Status.ExtentSize.Value() > 0 {
		return lvg.Status.ExtentSize
	}
	return lvmDefaultPhysicalExtent
}

// alignThinPoolSizeForValidation aligns a thin-pool's requested size to the
// extent boundary for the create-time capacity check. The rule it needs — up
// for absolute sizes, down for percentages — is the same one every requested
// size obeys, and lives in utils.AlignRequestedSizeToExtent.
func alignThinPoolSizeForValidation(specSize string, requested, extentSize resource.Quantity) (resource.Quantity, error) {
	return utils.AlignRequestedSizeToExtent(specSize, requested, extentSize)
}

type Reconciler struct {
	recorder         conditions.EventRecorder
	cl               client.Client
	log              logger.Logger
	lvgCl            *repository.LVGClient
	bdCl             *repository.BDClient
	bdAPICl          *repository.BDClient
	metrics          *monitoring.Metrics
	sdsCache         *cache.Cache
	cfg              ReconcilerConfig
	commands         utils.Commands
	poolStatusSource *PoolStatusSource
	apiReader        client.Reader
	// resolver maps a /dev/* PV name to its canonical block device. It is
	// only used to recognise a managed loop PV that the agent's lvm reported
	// under a /dev/disk/by-id or /dev/block/MAJ:MIN alias. Defaults to
	// utils.HostNsenterCanonicalResolver; overridable in tests.
	resolver utils.CanonicalPathResolver

	// reducedPVs and closedReleases are what this agent knows about the entries of
	// status.releasingPhysicalVolumes and could not write there, by releaseMemoryKey:
	// whether the vgreduce it ran itself has succeeded (func() bool, as a command left
	// running ends later), and the reason (string) an entry is of no use any more.
	reducedPVs, closedReleases sync.Map

	// aliasResolveFailures counts, per LVG name, how many consecutive
	// extendFileDevicesIfNeeded rounds made no progress purely because
	// alias-form PV names could not be resolved. It escalates the condition
	// from a generic "Updating" retry to ReasonAliasResolutionFailed once the
	// failures look persistent, so a stuck resolver is alertable instead of
	// looking like an ordinary in-flight update. Reset on any round that makes
	// progress or genuinely has nothing to do. The reconciler runs with
	// MaxConcurrentReconciles==1, but the mutex keeps the map safe if that ever
	// changes.
	aliasResolveFailuresMu sync.Mutex
	aliasResolveFailures   map[string]int

	// At most one streak per name, even if a resource is replaced while a
	// retry is queued. A new UID, generation or failure starts at the base.
	noProgressRetriesMu sync.Mutex
	noProgressRetries   map[string]noProgressRetry

	// adoptionTriggered holds the names of the LVMVolumeGroups whose Volume Group
	// this process has already re-probed for the discoverer (triggerUdevForAdoption)
	// and that have not been described since. Once per resource: a second uevent
	// changes nothing on the device, and every one of them runs the host's udev
	// rules. Same locking story as the two maps above.
	adoptionTriggeredMu sync.Mutex
	adoptionTriggered   map[string]struct{}
	udevRetries         *udevRetries

	// wakeups carries the LVMVolumeGroups other workers of the agent ask to
	// reconcile outside the events of the watch (WakeGroup).
	wakeups chan event.TypedGenericEvent[*v1alpha1.LVMVolumeGroup]

	releaseMu        sync.Mutex
	releaseSightings map[string]releaseSighting
	now              func() time.Time

	untaggedPoolsLogged sync.Map
	// thinPools serializes the removal of an empty thin pool with the LVM
	// commands of the other reconcilers on the same pool; see removeEmptyThinPoolLocked.
	thinPools *thinpoollock.Locks
	// commandDone reports the exit of a detached LVM command by its key:
	// utils.CommandDone, a fake one in tests.
	commandDone func(string) <-chan struct{}
}

// groupWakeupBuffer is how many wakeups wait for the controller before
// WakeGroup drops one. A node has a handful of LVMVolumeGroups, and a wakeup
// is dropped only while as many others are waiting.
const groupWakeupBuffer = 64

// WakeGroup asks the reconciler to reconcile the LVMVolumeGroup name, as an
// event of the watch would: for a change the watch does not see, such as an
// LVM command another worker of the agent ran on its Volume Group. It never
// blocks the caller; with the buffer full, the wakeup is dropped and logged,
// and the group waits for its next event or requeue as it would without it.
func (r *Reconciler) WakeGroup(name string) {
	select {
	case r.wakeups <- event.TypedGenericEvent[*v1alpha1.LVMVolumeGroup]{Object: &v1alpha1.LVMVolumeGroup{ObjectMeta: v1.ObjectMeta{Name: name}}}:
	default:
		r.log.Warn(fmt.Sprintf("dropped a wakeup of the LVMVolumeGroup %s: %d wakeups are waiting already", name, groupWakeupBuffer))
	}
}

var _ controller.Woken[*v1alpha1.LVMVolumeGroup] = (*Reconciler)(nil)

// Wakeups is the channel of WakeGroup, which controller.AddReconciler
// watches.
func (r *Reconciler) Wakeups() <-chan event.TypedGenericEvent[*v1alpha1.LVMVolumeGroup] {
	return r.wakeups
}

type ReconcilerConfig struct {
	SysBlockPath            string
	NodeName                string
	BlockDeviceScanInterval time.Duration
	VolumeGroupScanInterval time.Duration
	CmdDeadlineDuration     time.Duration
	// FileDevicesDirectory is the base directory backing files are confined
	// to; spec.fileDevices[].directory must be this path or a subdirectory of
	// it. Empty means "no restriction" (used by unit tests that do not care).
	FileDevicesDirectory string
	// FileDevicesMinFreeSpacePercent is the share of the backing-file filesystem
	// that must remain free after a backing file is created or grown.
	//
	// It is a share rather than an absolute size because that is the only form
	// that travels: the same setting has to be sensible on a 30Gi node root and
	// on a 4Ti data disk, and kubelet's own eviction thresholds are percentages
	// for the same reason. Zero disables the reserve, which is only defensible
	// for a filesystem nothing else on the node depends on.
	FileDevicesMinFreeSpacePercent int
	// FileDevicesOnDemandInitialBytes is the size an OnDemand backing file
	// starts with (fileDevicesOnDemand.initialSize); see ondemand.InitialFileBytes.
	FileDevicesOnDemandInitialBytes int64
	// OnDemandGrowth tells why the OnDemand file device of an LVMVolumeGroup
	// cannot grow (ondemand.Grower); nil: never.
	OnDemandGrowth interface {
		GrowthIssue(lvgName string) (ondemand.Issue, bool)
	}
	ThinPools  *thinpoollock.Locks
	ClusterTag string
}

func NewReconciler(
	cl client.Client,
	bdAPIReader UncachedReader,
	log logger.Logger,
	metrics *monitoring.Metrics,
	sdsCache *cache.Cache,
	commands utils.Commands,
	recorder conditions.EventRecorder,
	cfg ReconcilerConfig,
	source *PoolStatusSource,
) *Reconciler {
	if source == nil {
		panic("the LVMVolumeGroup reconciler requires the source of the thin pool figures")
	}
	thinPools := cfg.ThinPools
	if thinPools == nil {
		thinPools = &thinpoollock.Locks{}
	}
	return &Reconciler{
		poolStatusSource: source,
		recorder:         recorder,
		cl:               cl,
		log:              log.Named(ReconcilerName),
		lvgCl: repository.NewLVGClient(
			cl,
			bdAPIReader,
			log,
			metrics,
			cfg.NodeName,
			ReconcilerName,
			recorder,
		),
		bdCl:                 repository.NewBDClient(cl, metrics),
		bdAPICl:              repository.NewBDClient(bdAPIReader, metrics),
		apiReader:            bdAPIReader,
		metrics:              metrics,
		sdsCache:             sdsCache,
		cfg:                  cfg,
		commands:             commands,
		resolver:             utils.HostNsenterCanonicalResolver,
		aliasResolveFailures: make(map[string]int),
		noProgressRetries:    make(map[string]noProgressRetry),
		adoptionTriggered:    make(map[string]struct{}),
		udevRetries:          newUdevRetries(),
		wakeups:              make(chan event.TypedGenericEvent[*v1alpha1.LVMVolumeGroup], groupWakeupBuffer),
		thinPools:            thinPools,
		commandDone:          utils.CommandDone,
	}
}

func (r *Reconciler) Name() string {
	return ReconcilerName
}

func (r *Reconciler) MaxConcurrentReconciles() int {
	return 1
}

// ShouldReconcileUpdate implements controller.Reconciler.
func (r *Reconciler) ShouldReconcileUpdate(objectOld *v1alpha1.LVMVolumeGroup, objectNew *v1alpha1.LVMVolumeGroup) bool {
	return r.shouldLVGWatcherReconcileUpdateEvent(objectOld, objectNew)
}

// ShouldReconcileCreate implements controller.Reconciler.
func (r *Reconciler) ShouldReconcileCreate(obj *v1alpha1.LVMVolumeGroup) bool {
	return checkIfLVGBelongsToNode(obj, r.cfg.NodeName)
}

// Reconcile implements controller.Reconciler.
func (r *Reconciler) Reconcile(ctx context.Context, request controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]) (result controller.Result, err error) {
	log := r.log.Named("reconcile")

	lvg := request.Object
	applied := conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied)
	if !recordedFileGroup(lvg) || applied == nil || applied.Reason != reasonVGNotFound {
		log.Info(fmt.Sprintf("reconciler starts to reconcile the request %s", request.Object.Name))
	}

	belongs := checkIfLVGBelongsToNode(lvg, r.cfg.NodeName)
	if !belongs || lvg.DeletionTimestamp != nil {
		r.resetNoProgressRetries(lvg.Name)
	}
	if !belongs {
		log.Info(fmt.Sprintf("the LVMVolumeGroup %s does not belong to the node %s", lvg.Name, r.cfg.NodeName))
		return controller.Result{}, nil
	}
	log.Debug(fmt.Sprintf("the LVMVolumeGroup %s belongs to the node %s. Starts to reconcile", lvg.Name, r.cfg.NodeName))

	log.Debug(fmt.Sprintf("tries to add the finalizer %s to the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name))
	added, err := r.addLVGFinalizerIfNotExist(ctx, lvg)
	if err != nil {
		log.Error(fmt.Sprintf("unable to add the finalizer %s to the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name), logger.Err(err))
		return controller.Result{}, err
	}

	if added {
		log.Debug(fmt.Sprintf("successfully added a finalizer %s to the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name))
	} else {
		log.Debug(fmt.Sprintf("no need to add a finalizer %s to the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name))
	}

	// Nothing on the node is torn down while another controller still holds the
	// resource: its finalizer means it depends on the Volume Group. The wait is
	// published on the resource, since a deletion that holds silently looks like
	// one that is stuck for no reason.
	if lvg.DeletionTimestamp != nil {
		r.forgetReleaseSightings(lvg.Name, nil)
		if foreign := foreignFinalizers(lvg); len(foreign) > 0 {
			message := fmt.Sprintf("waiting for the finalizers %s to be removed by their owners before deleting VG %s", strings.Join(foreign, ", "), lvg.Spec.ActualVGNameOnTheNode)
			// Every status write on a group being deleted wakes the agent, its own
			// included, so a wait already on the resource is left as it is.
			if c := conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied); c != nil &&
				c.Status == v1.ConditionFalse && c.Reason == internal.ReasonTerminating && c.Message == message {
				return controller.Result{}, nil
			}
			if err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, message); err != nil {
				log.Error(fmt.Sprintf("unable to report the pending deletion of the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
				return controller.Result{}, err
			}
			log.Info(fmt.Sprintf("the deletion of the LVMVolumeGroup %s waits for the finalizers %s", lvg.Name, strings.Join(foreign, ", ")))
			return controller.Result{}, nil
		}
		// A stale event may predate the write before vgremove. In particular
		// it must not take the "VG never created" path past an unfinished wipe.
		fresh := &v1alpha1.LVMVolumeGroup{}
		if err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(lvg), fresh); err != nil {
			return controller.Result{}, client.IgnoreNotFound(err)
		}
		if fresh.UID != lvg.UID || fresh.DeletionTimestamp == nil || !checkIfLVGBelongsToNode(fresh, r.cfg.NodeName) ||
			!slices.Contains(fresh.Finalizers, internal.SdsNodeConfiguratorFinalizer) || len(foreignFinalizers(fresh)) > 0 {
			return controller.Result{}, nil
		}
		lvg = fresh
	}

	if waiting, err := r.waitForPendingChange(ctx, lvg); err != nil {
		return controller.Result{}, err
	} else if waiting {
		r.resetNoProgressRetries(lvg.Name)
		return controller.Result{RequeueAfter: r.requeueInterval()}, nil
	}

	if lvg.DeletionTimestamp != nil {
		done, err := r.resumeVGRemoval(ctx, lvg)
		if err != nil {
			return controller.Result{RequeueAfter: r.requeueInterval()}, r.holdDeletion(ctx, lvg, err.Error())
		}
		if done {
			requeue, err := r.finishLVGDeletion(ctx, lvg)
			return controller.Result{RequeueAfter: r.requeueIntervalIf(requeue)}, err
		}
	}

	// Also on deletion: what is left undone there is not finished later.
	if r.finishReleases(ctx, lvg) && lvg.DeletionTimestamp == nil {
		defer func() {
			if err == nil && (result.RequeueAfter == 0 || result.RequeueAfter > releaseConfirmWindow) {
				result.RequeueAfter = releaseConfirmWindow
			}
		}()
	}

	// this case handles the situation when a user decides to remove LVMVolumeGroup resource without created VG
	deleted, waitForCache, err := r.deleteLVGIfNeeded(ctx, lvg)
	if err != nil {
		return controller.Result{}, err
	}

	if deleted {
		log.Info(fmt.Sprintf("the LVMVolumeGroup %s was deleted, stop the reconciliation", lvg.Name))
		return controller.Result{}, nil
	}

	// The node has the Volume Group and the cache does not, so every delete
	// decision below it would be made on data that is known to be wrong. Stop the
	// reconcile here and come back: the scanner refills the cache on its own, and
	// nothing else in this function would wait for it.
	if waitForCache {
		return controller.Result{RequeueAfter: r.requeueInterval()}, nil
	}

	if _, exist := lvg.Labels[internal.LVGUpdateTriggerLabel]; exist {
		delete(lvg.Labels, internal.LVGUpdateTriggerLabel)
		err = r.cl.Update(ctx, lvg)
		if err != nil {
			log.Error(fmt.Sprintf("unable to update the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
			return controller.Result{}, err
		}
		log.Debug(fmt.Sprintf("successfully removed the label %s from the LVMVolumeGroup %s", internal.LVGUpdateTriggerLabel, lvg.Name))
	}

	// Teardown runs before the spec is validated, and must.
	//
	// Everything below — listing BlockDevices by the selector, validating that the
	// spec still describes them — exists to protect PROVISIONING. Gating deletion
	// behind it means a resource whose selector matches nothing can never be
	// deleted: the reconcile sets VGConfigurationApplied=ValidationFailed and
	// returns, the delete path is never reached, the finalizer stays, and the
	// resource sits in Terminating forever. With a cluster policy that forbids
	// removing Deckhouse finalizers by hand (deny-deckhouse-finalizers), there is
	// then no way out at all — which is the state a hundred and fifty-five
	// LVMVolumeGroups were found in, all of them referring to BlockDevices that no
	// longer exist, all of them asked to be deleted.
	//
	// A resource being deleted has nothing to validate: the question is not whether
	// its spec is right but what to tear down, and that is answered from the node
	// and the resource's own status (see vgRemovalAllowed).
	if lvg.DeletionTimestamp != nil {
		log.Info(fmt.Sprintf("the LVMVolumeGroup %s is being deleted; running the delete path without validating the spec", lvg.Name))
		shouldRequeue, err := r.reconcileLVGDeleteFunc(ctx, lvg)
		if err != nil {
			log.Error(fmt.Sprintf("unable to delete the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		}
		// Returning the error here as well would throw the interval away:
		// controller-runtime ignores a non-zero Result whenever the error is
		// non-nil and falls back to the workqueue's exponential backoff, which
		// climbs to sixteen minutes after a run of failures. Teardown is the one
		// path that must not slow down under repeated failure, and the error is
		// already reported above, so the interval is what travels out.
		if shouldRequeue {
			return controller.Result{RequeueAfter: r.requeueInterval()}, nil
		}
		return controller.Result{}, err
	}

	// After the delete path, so a duplicate can still be deleted: vgRemovalAllowed
	// keeps the Volume Group, which stays tagged for the resource that serves it.
	serving, err := r.duplicateOf(ctx, lvg)
	if err != nil {
		log.Error(fmt.Sprintf("unable to check whether another LVMVolumeGroup serves VG %s", lvg.Spec.ActualVGNameOnTheNode), logger.Err(err))
		return controller.Result{}, err
	}
	if serving != "" {
		message := fmt.Sprintf("VG %s on the node %s is already described by the LVMVolumeGroup %s; this resource is not served, delete it",
			lvg.Spec.ActualVGNameOnTheNode, lvg.Spec.Local.NodeName, serving)
		after, err := r.retryValidation(ctx, lvg, validationFailure{message: message})
		return controller.Result{RequeueAfter: after}, err
	}

	if vgs, _ := r.sdsCache.GetVGs(); utils.VGTakenBack(lvg, vgs) {
		after, err := r.retryValidation(ctx, lvg, validationFailure{message: utils.VGTakenBackMessage(lvg)})
		return controller.Result{RequeueAfter: after}, err
	}

	if len(lvg.Spec.FileDevices) > 0 {
		if after, err := r.waitForFileGroup(ctx, lvg); after > 0 || err != nil {
			return controller.Result{RequeueAfter: after}, err
		}
	}

	// blockDeviceSelector is optional: a file-only LVMVolumeGroup (only
	// spec.fileDevices) carries no selector. Listing block devices with a
	// nil selector would match EVERY BlockDevice on the node (the repository
	// maps an empty selector to "select all"), and validateSpecBlockDevices
	// dereferences the nil selector. So skip block-device discovery and
	// validation entirely when there is no selector, and reconcile only the
	// file devices.
	blockDevices := make(map[string]v1alpha1.BlockDevice)
	if lvg.Spec.BlockDeviceSelector != nil {
		log.Debug(fmt.Sprintf("tries to get block device resources for the LVMVolumeGroup %s by the selector %v", lvg.Name, lvg.Spec.BlockDeviceSelector))
		blockDevices, err = r.bdCl.GetAPIBlockDevices(ctx, ReconcilerName, lvg.Spec.BlockDeviceSelector)
		if err != nil {
			r.resetNoProgressRetries(lvg.Name)
			log.Error(fmt.Sprintf("unable to get BlockDevices. Retry in %s", r.cfg.BlockDeviceScanInterval.String()), logger.Err(err))
			err = r.lvgCl.UpdateLVGConditionIfNeeded(
				ctx,
				lvg,
				v1.ConditionFalse,
				internal.TypeVGConfigurationApplied,
				"NoBlockDevices",
				fmt.Sprintf("unable to get block devices resources, err: %s", err.Error()),
			)
			if err != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s. Retry in %s", internal.TypeVGConfigurationApplied, lvg.Name, r.cfg.BlockDeviceScanInterval.String()), logger.Err(err))
			}

			return controller.Result{RequeueAfter: r.cfg.BlockDeviceScanInterval}, nil
		}
		log.Debug(fmt.Sprintf("successfully got block device resources for the LVMVolumeGroup %s by the selector %v", lvg.Name, lvg.Spec.BlockDeviceSelector))

		blockDevices = filterBlockDevicesByNodeName(blockDevices, lvg.Spec.Local.NodeName)

		if len(blockDevices) > 0 {
			if message, requeueAfter := r.releaseLostBlockDevices(ctx, lvg, blockDevices); message != "" {
				err = r.reportValidationFailure(ctx, lvg, message)
				if err != nil {
					log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
					return controller.Result{}, err
				}
				return controller.Result{RequeueAfter: requeueAfter}, nil
			}
		}

		valid, reason := validateSpecBlockDevices(lvg, blockDevices)
		if !valid {
			r.resetNoProgressRetries(lvg.Name)
			err = r.reportValidationFailure(ctx, lvg, reason)
			if err != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s. Retry in %s", internal.TypeVGConfigurationApplied, lvg.Name, r.cfg.VolumeGroupScanInterval.String()), logger.Err(err))
				return controller.Result{}, err
			}

			return controller.Result{}, nil
		}
		log.Debug(fmt.Sprintf("successfully validated BlockDevices of the LVMVolumeGroup %s", lvg.Name))
	} else {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has no blockDeviceSelector (file-only); skipping block device discovery and validation", lvg.Name))
	}

	log.Debug(fmt.Sprintf("tries to add label %s to the LVMVolumeGroup %s", internal.LVGMetadataNameLabelKey, r.cfg.NodeName))
	added, err = r.addLVGLabelIfNeeded(ctx, lvg, internal.LVGMetadataNameLabelKey, lvg.Name)
	if err != nil {
		log.Error(fmt.Sprintf("unable to add label %s to the LVMVolumeGroup %s", internal.LVGMetadataNameLabelKey, lvg.Name), logger.Err(err))
		return controller.Result{}, err
	}

	if added {
		log.Debug(fmt.Sprintf("successfully added label %s to the LVMVolumeGroup %s", internal.LVGMetadataNameLabelKey, lvg.Name))
	} else {
		log.Debug(fmt.Sprintf("no need to add label %s to the LVMVolumeGroup %s", internal.LVGMetadataNameLabelKey, lvg.Name))
	}

	// Ahead of the check of the cache below: the publisher computes the rows
	// from the logical volumes and Volume Groups of the cache, not from its
	// block devices, so a changed limit has no reason to wait for them.
	r.wakeFiguresOnAllocationLimitChange(lvg)

	// We do this after BlockDevices validation and node belonging check to prevent multiple updates by all agents pods
	bds, _ := r.sdsCache.GetDevices()
	if len(bds) == 0 {
		r.resetNoProgressRetries(lvg.Name)
		log.Warn(fmt.Sprintf("no block devices in the cache, add the LVMVolumeGroup %s to requeue", lvg.Name))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(
			ctx,
			lvg,
			v1.ConditionFalse,
			internal.TypeVGConfigurationApplied,
			"CacheEmpty",
			"unable to apply configuration due to the cache's state",
		)
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s. Retry in %s", internal.TypeVGConfigurationApplied, lvg.Name, r.cfg.VolumeGroupScanInterval.String()), logger.Err(err))
		}

		return controller.Result{
			RequeueAfter: r.cfg.VolumeGroupScanInterval,
		}, nil
	}

	requeueAfter, err := r.runEventReconcile(ctx, lvg, blockDevices)
	if err != nil {
		log.Error(fmt.Sprintf("unable to reconcile the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
	}

	if requeueAfter > 0 {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s event will be requeued in %s", lvg.Name, requeueAfter.String()))
		return controller.Result{
			RequeueAfter: requeueAfter,
		}, nil
	}
	log.Info(fmt.Sprintf("reconciler successfully reconciled the LVMVolumeGroup %s", lvg.Name))

	return controller.Result{}, nil
}

// runEventReconcile dispatches to the create or the update path and reports how
// long to wait before coming back; zero means "do not requeue". Deletion is not
// one of its cases: Reconcile runs the delete path itself, ahead of the spec
// validation this function sits behind.
//
// A duration rather than a bool because not every retry deserves the same
// interval. VolumeGroupScanInterval (5s by default) is the right cadence for
// "something is in flight" and the wrong one for "an entry does not fit on this
// node", which is a state that can persist indefinitely — see
// noProgressRequeueAfter.
func (r *Reconciler) runEventReconcile(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	blockDevices map[string]v1alpha1.BlockDevice,
) (time.Duration, error) {
	log := r.log

	recType, vgStateKnown := r.identifyLVGReconcileFunc(ctx, lvg)

	switch recType {
	case internal.CreateReconcile:
		log.Info(fmt.Sprintf("CreateReconcile starts the reconciliation for the LVMVolumeGroup %s", lvg.Name))
		return r.reconcileLVGCreateFunc(ctx, lvg, blockDevices)
	case internal.UpdateReconcile:
		log.Info(fmt.Sprintf("UpdateReconcile starts the reconciliation for the LVMVolumeGroup %s", lvg.Name))
		return r.reconcileLVGUpdateFunc(ctx, lvg, blockDevices)
	// There is deliberately no delete case. Teardown is dispatched by Reconcile
	// before the spec is validated, so a resource with a deletionTimestamp never
	// reaches here — which is the invariant the default branch below rests on.
	default:
		// Reaching this is not "nothing to do", it is "the cache disagrees with
		// the node". The only way here is: the resource is not being deleted, its
		// VG is absent from the cache, and shouldReconcileLVGByCreateFunc
		// confirmed against live LVM that the VG nevertheless exists (or could
		// not tell and assumed it does) — so create is refused and update has no
		// cached VG to work with.
		//
		// Returning without a requeue would leave it there. The cache is filled
		// only by the scanner, the scanner runs only on udev events, and writing
		// LVM metadata to a loop device does not reliably raise one — which is
		// exactly the situation that guard exists for. Nothing else would wake
		// this LVMVolumeGroup until controller-runtime's resync, hours later.
		//
		// The two ways to get here need different words. "The cache has not
		// caught up" is a state that clears itself; "LVM could not be read" is a
		// broken node that will sit here forever, and a resource that only ever
		// says Pending sends the operator looking in the wrong place. Both write
		// a condition — silence here is what made this indistinguishable from an
		// ordinary in-flight update.
		// The interval differs for the same reason the words do. CacheStale clears
		// itself on the next scan, so it deserves the scan interval. VGCheckFailed
		// does not clear itself at all — the agent's lvm is missing, nsenter is broken,
		// /etc/lvm is unreadable — and polling it at 5s has every affected node
		// re-running `vgs` (and a `pvs` plus a `losetup` per loop PV, via
		// vgExistsOnNode) forever over a question whose answer cannot change until
		// somebody fixes the node. Same reasoning as noProgressRequeueAfter, whose
		// backoff this reuses.
		reason, msg := internal.ReasonCacheStale, fmt.Sprintf("VG %s is present on the node but missing from the agent's cache; waiting for the cache to catch up", lvg.Spec.ActualVGNameOnTheNode)
		requeueAfter := r.requeueInterval()
		if !vgStateKnown {
			reason, msg = internal.ReasonVGCheckFailed, fmt.Sprintf("unable to read the Volume Groups of the node to decide whether VG %s has to be created; nothing is created while this is unknown", lvg.Spec.ActualVGNameOnTheNode)
			requeueAfter = r.noProgressRequeueAfter(lvg, reason)
		} else {
			// The cache caught up enough to answer; do not carry a stale backoff
			// into the next round of a different problem.
			r.resetNoProgressRetries(lvg.Name)
		}
		log.Warn(fmt.Sprintf("%s (LVMVolumeGroup %s)", msg, lvg.Name))
		if err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, msg); err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s reason %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, reason, lvg.Name), logger.Err(err))
		}
		return requeueAfter, nil
	}
}

// requeueInterval is the reconciler's ordinary retry cadence.
func (r *Reconciler) requeueInterval() time.Duration {
	if r.cfg.VolumeGroupScanInterval > 0 {
		return r.cfg.VolumeGroupScanInterval
	}
	return defaultRequeueInterval
}

// requeueIntervalIf translates the delete path's yes/no answer into the
// ordinary retry cadence.
func (r *Reconciler) requeueIntervalIf(requeue bool) time.Duration {
	if !requeue {
		return 0
	}
	return r.requeueInterval()
}

func (r *Reconciler) reconcileLVGDeleteFunc(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	log := r.log

	log.Debug(fmt.Sprintf("starts to reconcile the LVMVolumeGroup %s", lvg.Name))
	log.Debug(fmt.Sprintf("tries to add the condition %s status false to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name))

	// this check prevents the LVMVolumeGroup resource's infinity updating after a retry
	for _, c := range lvg.Status.Conditions {
		if c.Type == internal.TypeVGConfigurationApplied && c.Reason != internal.ReasonTerminating {
			err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, "trying to delete VG")
			if err != nil {
				log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
				return true, err
			}
			break
		}
	}

	_, exist := lvg.Annotations[internal.DeletionProtectionAnnotation]
	if exist {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has a deletion timestamp but also has a deletion protection annotation %s. Remove it to proceed the delete operation", lvg.Name, internal.DeletionProtectionAnnotation))
		err := r.lvgCl.UpdateLVGConditionIfNeeded(
			ctx,
			lvg,
			v1.ConditionFalse,
			internal.TypeVGConfigurationApplied,
			internal.ReasonTerminating,
			fmt.Sprintf("to delete the LVG remove the annotation %s", internal.DeletionProtectionAnnotation),
		)
		if err != nil {
			log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
			return true, err
		}

		return false, nil
	}

	// Whether the Volume Group on the node is this resource's to remove is decided
	// before anything is removed. When it is not, the resource still goes away — it
	// is a leftover and the operator asked for it to be deleted — but the storage
	// stays and the condition says so.
	vgs, _ := r.sdsCache.GetVGs()
	why, allowed := vgRemovalAllowed(lvg, vgs)
	if allowed && lvg.Status.VGUuid != "" && checkIfVGExist(lvg.Spec.ActualVGNameOnTheNode, vgs) {
		// The group may have been taken back or replaced since the last scan.
		var err error
		if vgs, err = r.readVGs(ctx); err != nil {
			log.Error(fmt.Sprintf("unable to read the VGs before removing VG %s", lvg.Spec.ActualVGNameOnTheNode), logger.Err(err))
			if errors.Is(err, utils.ErrScanStillRunning) {
				// Its text has the age of the scan, and would write the status on every pass.
				err = utils.ErrScanStillRunning
			}
			err = fmt.Errorf("VG %s is not removed until its tags can be read: %w", lvg.Spec.ActualVGNameOnTheNode, err)
			return true, errors.Join(err, r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, err.Error()))
		}
		why, allowed = vgRemovalAllowed(lvg, vgs)
	}
	if !allowed {
		// Another Volume Group under this name does not mean that the one of this
		// resource is gone.
		if uuid := lvg.Status.VGUuid; uuid != "" && !slices.ContainsFunc(vgs, func(vg internal.VGData) bool { return vg.VGUUID == uuid }) {
			if sign := r.lostDiskSign(ctx, lvg); sign != "" {
				return true, r.holdDeletion(ctx, lvg, fmt.Sprintf("%s; %s", why, sign))
			}
		}

		if utils.VGTakenBack(lvg, vgs) {
			held, err := r.holdForVolumes(ctx, lvg)
			if held || err != nil {
				return true, err
			}
		}
		log.Warn(fmt.Sprintf("not removing VG %s while deleting the LVMVolumeGroup %s: %s",
			lvg.Spec.ActualVGNameOnTheNode, lvg.Name, why))
		// With file devices finishLVGDeletion may refuse and say why. The two messages
		// would replace each other forever, each write waking the agent.
		if len(lvg.Spec.FileDevices) == 0 && !slices.ContainsFunc(lvg.Status.Nodes, func(n v1alpha1.LVMVolumeGroupNode) bool { return len(n.FileDevices) > 0 }) {
			if err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating,
				fmt.Sprintf("removing the resource without touching VG %s: %s", lvg.Spec.ActualVGNameOnTheNode, why)); err != nil {
				log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
				return true, err
			}
		}
		return r.finishLVGDeletion(ctx, lvg)
	}

	log.Debug(fmt.Sprintf("check if VG %s of the LVMVolumeGroup %s uses LVs", lvg.Spec.ActualVGNameOnTheNode, lvg.Name))
	if lvs := r.lvsOfVG(lvg.Spec.ActualVGNameOnTheNode); len(lvs) > 0 {
		attempted, err := r.removeOwnEmptyThinPools(ctx, lvg, lvs)
		if err != nil {
			log.Error(fmt.Sprintf("unable to remove the empty thin pools of VG %s", lvg.Spec.ActualVGNameOnTheNode), logger.Err(err))
			if condErr := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, err.Error()); condErr != nil {
				log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(condErr))
				return true, condErr
			}
			return true, err
		}
		// The cache shows the pools until the next scan of the node, after a
		// block uevent or 30 seconds without one, so vgremove is left to a
		// retry after that scan.
		if attempted {
			return true, nil
		}

		message := vgRemovalBlockedMessage(lvg, lvs)
		log.Warn(fmt.Sprintf("unable to delete the LVMVolumeGroup %s: %s", lvg.Name, message))
		if err := r.reportVGRemovalBlocked(ctx, lvg, message); err != nil {
			log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
			return true, err
		}

		return true, nil
	}

	log.Debug(fmt.Sprintf("VG %s of the LVMVolumeGroup %s does not use any LV. Start to delete the VG", lvg.Spec.ActualVGNameOnTheNode, lvg.Name))
	// The vgremove failure is what this function has to report, so it is kept in a
	// variable of its own: assigning the condition write's result over it hands the
	// caller a nil error whenever the write succeeds, which is every ordinary run
	// of this branch.
	if vgErr := r.deleteVGIfExist(ctx, lvg); vgErr != nil {
		log.Error(fmt.Sprintf("unable to delete VG %s", lvg.Spec.ActualVGNameOnTheNode), logger.Err(vgErr))
		if condErr := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, vgErr.Error()); condErr != nil {
			log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(condErr))
			return true, condErr
		}

		return true, vgErr
	}

	return r.finishLVGDeletion(ctx, lvg)
}

// finishLVGDeletion is everything the delete path does once the question of the
// Volume Group is settled: clean up the backing files this resource owns, drop the
// finalizer, remove the resource.
//
// Shared by the two ways of getting here — the Volume Group was removed, or it was
// somebody else's and deliberately left alone — because the resource has to go away
// either way, with its own file devices cleaned up and nothing of anyone else's
// touched. cleanupFileDevices is safe on the second path by construction: it only
// acts on paths whose basename carries this LVMVolumeGroup's name.
func (r *Reconciler) finishLVGDeletion(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	log := r.log

	if err := r.cleanupFileDevices(ctx, lvg); err != nil {
		log.Error(fmt.Sprintf("unable to clean up file devices for the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		condErr := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, err.Error())
		if condErr != nil {
			log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(condErr))
		}
		return true, err
	}

	removed, err := r.removeLVGFinalizerIfExist(ctx, lvg)
	if err != nil {
		log.Error(fmt.Sprintf("unable to remove a finalizer %s from the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name), logger.Err(err))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, err.Error())
		if err != nil {
			log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}
		return true, err
	}

	if removed {
		log.Debug(fmt.Sprintf("successfully removed a finalizer %s from the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name))
	} else {
		log.Debug(fmt.Sprintf("no need to remove a finalizer %s from the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name))
	}

	err = r.lvgCl.DeleteLVMVolumeGroup(ctx, lvg)
	if err != nil {
		log.Error(fmt.Sprintf("unable to delete the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		return true, err
	}

	r.resetAliasResolveFailure(lvg.Name)
	r.resetNoProgressRetries(lvg.Name)
	log.Info(fmt.Sprintf("successfully reconciled VG %s of the LVMVolumeGroup %s", lvg.Spec.ActualVGNameOnTheNode, lvg.Name))
	return false, nil
}

func (r *Reconciler) reconcileLVGUpdateFunc(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	blockDevices map[string]v1alpha1.BlockDevice,
) (time.Duration, error) {
	log := r.log

	log.Debug(fmt.Sprintf("starts to reconcile the LVMVolumeGroup %s", lvg.Name))

	log.Debug(fmt.Sprintf("tries to validate the LVMVolumeGroup %s", lvg.Name))
	pvs, _ := r.sdsCache.GetPVs()
	failure, fdIssues := r.validateLVGForUpdateFunc(ctx, lvg, blockDevices)
	if failure.message != "" {
		return r.retryValidation(ctx, lvg, failure)
	}
	log.Debug(fmt.Sprintf("successfully validated the LVMVolumeGroup %s", lvg.Name))

	log.Debug(fmt.Sprintf("tries to get VG %s for the LVMVolumeGroup %s", lvg.Spec.ActualVGNameOnTheNode, lvg.Name))
	found, vg := r.tryGetVG(lvg.Spec.ActualVGNameOnTheNode)
	if !found {
		err := fmt.Errorf("VG %s not found", lvg.Spec.ActualVGNameOnTheNode)
		log.Error(fmt.Sprintf("unable to reconcile the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, reasonVGNotFound, err.Error())
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}
		return r.requeueInterval(), err
	}
	log.Debug(fmt.Sprintf("VG %s found for the LVMVolumeGroup %s", vg.VGName, lvg.Name))

	if fileGroupMismatch(lvg, vg.VGUUID) {
		return r.requeueInterval(), nil
	}

	// A resource that has never been described — status.vgUuid is written by the
	// discoverer alone — over a Volume Group that already exists is an adoption: the
	// LVMVolumeGroup an operator creates by hand, as the FAQ tells them to for a
	// group the discoverer refused to import. Nothing here changes a device, so no
	// udev event follows, and the discoverer runs on udev events only; on a quiet
	// node its status would wait for an unrelated device to appear — measured at
	// fifteen minutes and counting on an idle e2e node, under two on a hypervisor
	// where something re-probes a disk every minute. Re-probe the group's own
	// devices, exactly as after vgcreate and vgextend, so the discoverer describes
	// it now. Best-effort, like every other trigger here, and once per resource —
	// see triggerUdevForAdoption.
	r.triggerUdevForAdoption(ctx, lvg, vg, pvs)

	log.Debug(fmt.Sprintf("tries to check and update VG %s tag %s", lvg.Spec.ActualVGNameOnTheNode, internal.LVMTags[0]))
	updated, err := r.updateVGTagIfNeeded(ctx, lvg, vg)
	if err != nil {
		log.Error(fmt.Sprintf("unable to update VG %s tag of the LVMVolumeGroup %s", vg.VGName, lvg.Name), logger.Err(err))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, "VGUpdateFailed", fmt.Sprintf("unable to update VG tag, err: %s", err.Error()))
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}

		return r.requeueInterval(), err
	}

	if updated {
		log.Debug(fmt.Sprintf("successfully updated VG %s tag of the LVMVolumeGroup %s", vg.VGName, lvg.Name))
	} else {
		log.Debug(fmt.Sprintf("no need to update VG %s tag of the LVMVolumeGroup %s", vg.VGName, lvg.Name))
	}

	if err := r.ensureClusterTag(ctx, vg); err != nil {
		log.Error(fmt.Sprintf("unable to tag VG %s of the LVMVolumeGroup %s with %s", vg.VGName, lvg.Name, r.cfg.ClusterTag), logger.Err(err))
	}

	log.Debug(fmt.Sprintf("starts to resize PV of the LVMVolumeGroup %s", lvg.Name))
	err = r.resizePVIfNeeded(ctx, lvg)
	if err != nil {
		log.Error(fmt.Sprintf("unable to resize PV of the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, "PVResizeFailed", fmt.Sprintf("unable to resize PV, err: %s", err.Error()))
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}
		return r.requeueInterval(), err
	}
	log.Debug(fmt.Sprintf("successfully ended the resize operation for PV of the LVMVolumeGroup %s", lvg.Name))

	log.Debug(fmt.Sprintf("starts to extend VG %s of the LVMVolumeGroup %s", vg.VGName, lvg.Name))
	err = r.extendVGIfNeeded(ctx, lvg, vg, pvs, blockDevices)
	if err != nil {
		log.Error(fmt.Sprintf("unable to extend VG of the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, "VGExtendFailed", fmt.Sprintf("unable to extend VG, err: %s", err.Error()))
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}

		return r.requeueInterval(), err
	}
	log.Debug(fmt.Sprintf("successfully ended the extend operation for VG of the LVMVolumeGroup %s", lvg.Name))

	// Problems that concern individual spec.fileDevices entries are collected
	// here instead of aborting the reconcile. The Volume Group is intact in every
	// one of them, so the rest of the work — extending by the entries that ARE
	// usable, growing the thin-pools — has to go ahead, and the entries left
	// behind are named on the condition at the end under a reason that keeps the
	// LVMVolumeGroup in service. See fileDevicesUnappliedError.
	fdUnapplied := strings.Builder{}
	fdUnappliedReason := ""
	// First reason wins, not the last. Growth is attempted before the extend, and
	// the extend's own reason is the generic ReasonUpdating in the ordinary "retry
	// next round" case — letting it overwrite would replace the specific
	// ReasonFileDeviceGrowFailed with a label that says nothing. Every message is
	// appended regardless, so nothing is hidden either way; only the reason the
	// condition carries is decided here.
	noteUnapplied := func(msg, reason string) {
		fdUnapplied.WriteString(msg)
		if reason != "" && fdUnappliedReason == "" {
			fdUnappliedReason = reason
		}
	}

	log.Debug(fmt.Sprintf("starts to grow file devices of the LVMVolumeGroup %s", lvg.Name))
	growMsg, growReason, err := splitUnappliedFileDevices(r.growFileDevicesIfNeeded(ctx, lvg, vg, fdIssues))
	if err != nil {
		// A growth that did not go through never reaches here: it comes back
		// wrapped as a per-entry problem carrying ReasonFileDeviceGrowFailed and is
		// reported at the end of the reconcile, because every step of the sequence
		// fails towards the smaller size — the Volume Group is still the size it
		// was and still serving every volume on it.
		//
		// What reaches here is the reconcile itself being unable to continue: the
		// context was cancelled, or the condition write that marks the
		// LVMVolumeGroup as updating failed. Neither says anything about the file
		// devices, and neither can be written to the resource — under a cancelled
		// context the write fails too — so requeue and let the next round diagnose
		// it instead of labelling it a grow failure.
		log.Error(fmt.Sprintf("unable to grow file devices of the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		return r.requeueInterval(), err
	}
	noteUnapplied(growMsg, growReason)
	log.Debug(fmt.Sprintf("successfully ended the file-device grow operation for the LVMVolumeGroup %s", lvg.Name))

	log.Debug(fmt.Sprintf("starts to extend VG %s of the LVMVolumeGroup %s with file devices", vg.VGName, lvg.Name))
	extendMsg, extendReason, err := splitUnappliedFileDevices(r.extendFileDevicesIfNeeded(ctx, lvg, vg, pvs, fdIssues))
	if err != nil {
		log.Error(fmt.Sprintf("unable to extend VG of the LVMVolumeGroup %s with file devices", lvg.Name), logger.Err(err))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, "VGExtendFailed", fmt.Sprintf("unable to extend VG with file devices, err: %s", err.Error()))
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}

		return r.requeueInterval(), err
	}
	noteUnapplied(extendMsg, extendReason)
	log.Debug(fmt.Sprintf("successfully ended the file-device extend operation for VG of the LVMVolumeGroup %s", lvg.Name))

	var lvs []internal.LVData
	var listingFailed bool
	if lvg.Spec.ThinPools == nil {
		lvs, err = r.thinPoolLVs(ctx, vg.VGName)
		listingFailed = err != nil
	}
	var poolNameProblem thinPoolNameError
	growthDeferred := false
	unplaced := ""
	// The metadata step of a growth wants its target only while the pool is
	// in the spec; the message it left on a pool dropped from it is over.
	r.poolStatusSource.retireGrowthMetadataIssues(lvg.Spec.ActualVGNameOnTheNode, func(pool string) bool {
		return slices.ContainsFunc(lvg.Spec.ThinPools, func(spec v1alpha1.LVMVolumeGroupThinPoolSpec) bool { return spec.Name == pool })
	})
	// sizedBy is the Volume Group the thin pools were sized by in this pass;
	// the report of a pool at its addressable maximum judges it by the same.
	var sizedBy *internal.VGData
	if lvg.Spec.ThinPools != nil {
		log.Debug(fmt.Sprintf("starts to reconcile thin-pools of the LVMVolumeGroup %s", lvg.Name))

		// The thin pools are sized and grown from the Volume Group as LVM
		// reports it now, not as the cache took it at the start of the
		// reconcile: the cache is refreshed only by the scanner, on udev
		// events, so it has not seen what pvresize and vgextend did above.
		// A pool on the whole group judged by that snapshot sees none of the
		// space the group gained, takes no metadata step and then grows its
		// data with lvextend -l 100%VG over all of it, leaving metadata that
		// are full or below what the allocation limit requires with nothing
		// left to extend them from.
		var observed internal.VGData
		observed, err = r.observeVG(ctx, vg)
		if err == nil {
			sizedBy = &observed
			// A scan may predate a pool creation or its ownership tag. Use
			// one live listing for both reconciliation and removal.
			lvs, err = r.thinPoolLVs(ctx, observed.VGName)
			listingFailed = err != nil
			if err == nil {
				err = r.reconcileThinPoolsIfNeeded(ctx, lvg, observed, lvs)
				if problem, ok := errors.AsType[thinPoolNameError](err); ok {
					poolNameProblem = problem
					growthDeferred = problem.retry
					err = nil
				}
			}
		}
		// A pool that is not measured, readable and ready waits for a
		// measurement; that is the pool's own state, reported on the pool, and
		// does not take the whole group out of service.
		var deferral *thinPoolGrowthDeferred
		if errors.As(err, &deferral) {
			// Measurements and newly freed space need not raise an accepted
			// update event, so both kinds of deferral are retried below.
			growthDeferred = deferral.message != ""
			unplaced = deferral.unplaced
			err = nil
		}
	}
	if err != nil {
		if !listingFailed && unfinishedPoolCommand(err) {
			return r.requeueInterval(), nil
		}
		log.Error(fmt.Sprintf("unable to reconcile thin-pools of the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonThinPoolReconcileFailed, fmt.Sprintf("unable to reconcile thin-pools, err: %s", err.Error()))
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}
		return r.requeueInterval(), err
	}
	log.Debug(fmt.Sprintf("successfully reconciled thin-pools operation of the LVMVolumeGroup %s", lvg.Name))

	// Outside the block above: dropping the last pool leaves spec.thinPools empty.
	keptThinPools, err := r.removeThinPoolsDroppedFromSpec(ctx, lvg, vg.VGName, lvs)
	if err != nil || poolNameProblem.otherFailures != "" {
		if unfinishedPoolCommand(err) {
			return r.requeueInterval(), nil
		}
		message := poolNameProblem.Error()
		if err != nil {
			message += fmt.Sprintf("unable to reconcile thin-pools, err: %s", err)
		}
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonThinPoolReconcileFailed, message)
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}
		return r.requeueInterval(), err
	}

	// Everything that could be applied has been. Report the parts that could
	// not — unusable spec.fileDevices entries, entries the node could not bring
	// up, entries dropped from the spec while their PV is still in the VG, and
	// thin pools held at their addressable maximum — without having skipped the
	// rest of the reconcile over them, so the LVMVolumeGroup stays manageable
	// and in service while the admin fixes it.
	pending := joinFileDeviceIssues(fdIssues.reason, fdUnapplied.String(), r.fileDeviceDriftReason(lvg))
	if pending != "" {
		log.Warn(fmt.Sprintf("the LVMVolumeGroup %s has unapplied file devices: %s", lvg.Name, pending))
	}
	poolRetry := growthDeferred || unplaced != ""
	reason := fileDeviceConditionReason(fdIssues.reason, fdUnapplied.String(), fdUnappliedReason)
	if pending != "" && keptThinPools != "" {
		pending = joinConditionMessage(pending, keptThinPools)
	}
	if requeue, reported, err := r.reportUnappliedConfiguration(ctx, lvg, sizedBy, pending, reason, poolNameProblem.names+unplaced, fdUnapplied.Len() > 0 || poolRetry || keptThinPools != ""); reported {
		return requeue, err
	}
	if !poolRetry {
		r.resetNoProgressRetries(lvg.Name)
	}

	// Deleting the volumes raises no event on the LVMVolumeGroup, so the removal
	// is retried on the interval until the pool is empty.
	if keptThinPools != "" {
		log.Warn(fmt.Sprintf("the LVMVolumeGroup %s keeps thin pools removed from its spec: %s", lvg.Name, keptThinPools))
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonThinPoolHasVolumes, poolNameProblem.names+keptThinPools)
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}
		return r.requeueInterval(), err
	}

	// The growth state of an OnDemand file device is the grower's to change; the
	// reconcile only must not overwrite it with Applied.
	if r.cfg.OnDemandGrowth != nil {
		if issue, ok := r.cfg.OnDemandGrowth.GrowthIssue(lvg.Name); ok {
			err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, issue.Reason, poolNameProblem.names+issue.Message)
			if err != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
				return r.requeueInterval(), err
			}
			return 0, nil
		}
	}

	log.Debug(fmt.Sprintf("tries to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name))
	if poolNameProblem.names != "" {
		return r.reportThinPoolNameError(ctx, lvg, internal.ReasonThinPoolReconcileFailed, poolNameProblem)
	}
	// A thin pool not created for lack of room leaves the configuration
	// applied: the group serves what it has, and the pool is named in the
	// message until the Volume Group has room for it.
	err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionTrue, internal.TypeVGConfigurationApplied, internal.ReasonApplied, joinConditionMessage("configuration has been applied", unplaced))
	if err != nil {
		log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		return r.requeueInterval(), err
	}
	log.Debug(fmt.Sprintf("successfully added a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name))
	log.Info(fmt.Sprintf("successfully reconciled the LVMVolumeGroup %s", lvg.Name))

	// A deferred growth step waits for a pool measurement; an unplaced pool
	// waits for space, including space freed outside this reconcile. Both
	// also wait for the group to be read again after a command. None of these
	// changes need raise an accepted update event, so retry with backoff.
	if poolRetry {
		return r.noProgressRequeueAfter(lvg, "ThinPoolDeferred"), nil
	}
	return 0, nil
}

type validationFailure struct {
	message      string
	backoffCause string
}

const (
	invalidPoolSize = "InvalidPoolSize"
	zeroPoolSize    = "ZeroPoolSize"
	fullPoolSize    = "FullPoolWithOtherPools"
	poolsExceedVG   = "PoolsExceedVGSize"
	poolsExceedFree = "PoolsExceedVGFree"
	poolShrink      = "PoolShrink"
)

// Only failures with a known wake-up event opt into backoff. Keep the
// first such cause, unless any part of the validation needs a quick retry.
type validationMessages struct {
	text            strings.Builder
	backoffCause    string
	dependsOnVGSize bool
}

func (m *validationMessages) add(cause, format string, args ...any) {
	if m.text.Len() == 0 || cause == "" {
		m.backoffCause = cause
	}
	fmt.Fprintf(&m.text, format, args...)
}

func (m *validationMessages) failure(lvg *v1alpha1.LVMVolumeGroup) validationFailure {
	// A filesystem can grow without a Kubernetes event. This can change
	// the projected VG size, but cannot make an absolute shrink valid.
	if m.dependsOnVGSize {
		for _, fd := range lvg.Spec.FileDevices {
			if utils.IsPercentSize(fd.SizeLimit) {
				return validationFailure{message: m.text.String()}
			}
		}
	}
	return validationFailure{message: m.text.String(), backoffCause: m.backoffCause}
}

func (r *Reconciler) reportValidationFailure(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, message string) error {
	current := conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied)
	if current == nil || current.Status != v1.ConditionFalse || current.Reason != internal.ReasonValidationFailed ||
		current.ObservedGeneration != lvg.Generation || current.Message != conditions.TruncateMessage(message) {
		r.log.Warn(fmt.Sprintf("validation failed for the LVMVolumeGroup %s: %s", lvg.Name, message))
	}
	return r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonValidationFailed, message)
}

func (r *Reconciler) retryValidation(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, failure validationFailure) (time.Duration, error) {
	err := r.reportValidationFailure(ctx, lvg, failure.message)
	if err != nil || failure.backoffCause == "" {
		r.resetNoProgressRetries(lvg.Name)
		return r.requeueInterval(), err
	}
	return r.noProgressRequeueAfter(lvg, failure.backoffCause), nil
}

type noProgressRetry struct {
	uid        types.UID
	generation int64
	cause      string
	streak     int
}

// noProgressRequeueAfter returns how long to wait before retrying an
// LVMVolumeGroup whose reconcile made no progress, and records that this round
// did not either.
//
// A spec.fileDevices entry the node could not bring up: a
// filesystem briefly short of room clears in seconds and deserves the scan
// interval, while an entry asking for more than the node will ever have — a
// fat-fingered `size`, or a template rolled out by an LVMVolumeGroupSet to a fleet
// — never clears. A node whose Volume Groups cannot be read at all
// (ReasonVGCheckFailed): a transient nsenter failure clears, a missing lvm of
// the agent does not.
//
// At a fixed 5s the permanent variants have every affected node running a
// `stat -f`, a `losetup -j` per entry and a live `lvm pvs`/`vgs` forever over a
// question whose answer cannot change until somebody intervenes. Nothing
// distinguishes them from the inside, so the interval doubles until it reaches a
// ceiling: the transient case still recovers in one or two rounds, and the
// permanent one settles into a poll that costs nothing to leave running.
//
// The ceiling matters more than the growth rate. It has to stay well under
// controller-runtime's resync so the LVMVolumeGroup is still retried on its own,
// and short enough that an operator who frees space or fixes the node does not
// conclude nothing is happening.
func (r *Reconciler) noProgressRequeueAfter(lvg *v1alpha1.LVMVolumeGroup, cause string) time.Duration {
	base := r.requeueInterval()

	r.noProgressRetriesMu.Lock()
	prev := r.noProgressRetries[lvg.Name]
	streak := 1
	if prev.uid == lvg.UID && prev.generation == lvg.Generation && prev.cause == cause {
		streak += prev.streak
	}
	r.noProgressRetries[lvg.Name] = noProgressRetry{uid: lvg.UID, generation: lvg.Generation, cause: cause, streak: streak}
	r.noProgressRetriesMu.Unlock()

	// Shift rather than multiply, and cap the shift before it is applied: a streak
	// on a long-lived LVMVolumeGroup grows without bound, and 1<<64 is not a large
	// interval, it is zero.
	shift := min(streak-1, noProgressRetryMaxShift)
	backoff := base << shift
	if backoff <= 0 || backoff > noProgressRetryMaxInterval {
		backoff = noProgressRetryMaxInterval
	}
	// A SCAN_INTERVAL longer than the ceiling is a deliberate choice to poll the
	// node rarely, and the clamp above must not quietly override it into polling
	// more often than the operator asked for.
	if backoff < base {
		backoff = base
	}
	r.log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has made no progress for %d consecutive round(s); retrying in %s", lvg.Name, streak, backoff))
	return backoff
}

// resetNoProgressRetries clears the backoff after a round that made progress, so a
// transient shortage or an unreadable node does not leave the LVMVolumeGroup on a
// long interval once it is over.
func (r *Reconciler) resetNoProgressRetries(lvgName string) {
	r.noProgressRetriesMu.Lock()
	defer r.noProgressRetriesMu.Unlock()
	delete(r.noProgressRetries, lvgName)
}

func (r *Reconciler) reconcileLVGCreateFunc(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	blockDevices map[string]v1alpha1.BlockDevice,
) (time.Duration, error) {
	log := r.log

	log.Debug(fmt.Sprintf("starts to reconcile the LVMVolumeGroup %s", lvg.Name))

	// this check prevents the LVMVolumeGroup resource's infinity updating after a retry
	exist := false
	for _, c := range lvg.Status.Conditions {
		if c.Type == internal.TypeVGConfigurationApplied {
			exist = true
			break
		}
	}

	if !exist {
		log.Debug(fmt.Sprintf("tries to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name))
		err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonCreating, "trying to apply the configuration")
		if err != nil {
			log.Error(fmt.Sprintf("unable to add the condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
			return r.requeueInterval(), err
		}
	}

	log.Debug(fmt.Sprintf("tries to validate the LVMVolumeGroup %s", lvg.Name))
	if failure := r.validateLVGForCreateFunc(ctx, lvg, blockDevices); failure.message != "" {
		return r.retryValidation(ctx, lvg, failure)
	}
	r.resetNoProgressRetries(lvg.Name)
	log.Debug(fmt.Sprintf("successfully validated the LVMVolumeGroup %s", lvg.Name))

	// Discovery may have published the first UUID during validation, or
	// the scanner may have dropped the group since waitForFileGroup.
	if len(lvg.Spec.FileDevices) > 0 {
		fresh := &v1alpha1.LVMVolumeGroup{}
		if err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(lvg), fresh); err != nil {
			return r.requeueInterval(), err
		}
		if fresh.UID != lvg.UID || fresh.Generation != lvg.Generation || fresh.DeletionTimestamp != nil || fresh.Status.VGUuid != "" {
			return r.requeueInterval(), nil
		}
	}
	log.Debug(fmt.Sprintf("tries to create VG for the LVMVolumeGroup %s", lvg.Name))
	err := r.createVGComplex(ctx, lvg, blockDevices)
	if err != nil {
		log.Error(fmt.Sprintf("unable to create VG for the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
		reason, msg := classifyVGCreateFailure(err, lvg.Spec.ActualVGNameOnTheNode, r.cfg.NodeName)
		err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, msg)
		if err != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		}
		return r.requeueInterval(), err
	}
	log.Info(fmt.Sprintf("successfully created VG for the LVMVolumeGroup %s", lvg.Name))

	var unplaced []string
	if lvg.Spec.ThinPools != nil {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has thin-pools. Tries to create them", lvg.Name))

		var vgAfterCreate *internal.VGData
		if freshVG, _, _, getErr := r.commands.GetVG(lvg.Spec.ActualVGNameOnTheNode); getErr == nil {
			v := freshVG
			vgAfterCreate = &v
		} else {
			log.Warn(fmt.Sprintf("unable to get VG %s after creation, will use default extent size for thin-pool alignment: %v", lvg.Spec.ActualVGNameOnTheNode, getErr))
			if len(lvg.Spec.ThinPools) > 1 {
				return r.requeueInterval(), getErr
			}
		}
		extentForThinPools := extentSizeForThinPoolAlign(lvg, vgAfterCreate)
		// The pools are planned by the Volume Group LVM created, as the
		// update plans them: it is smaller than its devices by the metadata of
		// the PVs, so percentages are taken of it, and the one pool of the
		// spec whose size lies between the two is created on the whole group.
		// Only when the group cannot be read back, which stops a spec of
		// several pools above, is its size taken from the devices; that must
		// count the file-backed PVs too: a file-only group has no block
		// devices, and the block devices alone would give 0, collapsing every
		// percentage pool to 0 and putting every absolute one on the whole
		// group.
		vgSize := countVGSizeByBlockDevices(blockDevices)
		vgSize.Add(r.countVGSizeByFileDevices(ctx, lvg))
		creationVG := internal.VGData{VGName: lvg.Spec.ActualVGNameOnTheNode, VGSize: vgSize, VGFree: vgSize}
		if vgAfterCreate != nil {
			creationVG = *vgAfterCreate
		}
		var failed string
		unplaced, failed, err = r.createThinPools(ctx, lvg, creationVG, extentForThinPools)
		if problem, ok := errors.AsType[thinPoolNameError](err); ok {
			return r.reportThinPoolNameError(ctx, lvg, internal.ReasonThinPoolCreationFailed, problem)
		}
		if unfinishedPoolCommand(err) {
			return r.requeueInterval(), nil
		}
		if err != nil {
			return r.requeueInterval(), err
		}
		if failed != "" {
			message := joinConditionMessage(failed, strings.Join(unplaced, "; "))
			if err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonThinPoolCreationFailed, message); err != nil {
				return r.requeueInterval(), err
			}
			return r.requeueInterval(), errors.New(message)
		}
		log.Debug(fmt.Sprintf("successfully created thin-pools for the LVMVolumeGroup %s", lvg.Name))
	}

	// A thin pool not created for lack of room leaves the configuration
	// applied, as on the update: the group serves what it has, and the pool
	// is named in the message until the Volume Group has room for it.
	message := "all configuration has been applied"
	if len(unplaced) != 0 {
		message = joinConditionMessage("configuration has been applied", strings.Join(unplaced, "; "))
	}
	err = r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionTrue, internal.TypeVGConfigurationApplied, internal.ReasonApplied, message)
	if err != nil {
		log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
		return r.requeueInterval(), err
	}

	// Discovery and free-space updates may be filtered while Creating.
	// Partial success must schedule its own retry to reach the update path.
	return r.requeueIntervalIf(len(unplaced) > 0), nil
}

type thinPoolNameError struct {
	names, otherFailures string
	retry                bool
}

func (e thinPoolNameError) Error() string { return e.names + e.otherFailures }

func (r *Reconciler) reportThinPoolNameError(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, reason string, problem thinPoolNameError) (time.Duration, error) {
	if err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, problem.Error()); err != nil {
		return r.requeueInterval(), err
	}
	if problem.retry {
		return r.noProgressRequeueAfter(lvg, reason), nil
	}
	return 0, nil
}

// createThinPools creates the thin pools of a new group in the order of
// spec.thinPools, each from what the group has after the earlier ones
// (createThinPool). A size error, or a read after a command that fails, stops
// the queue because its remaining budget is unknown.
func (r *Reconciler) createThinPools(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, creationVG internal.VGData, extentForThinPools resource.Quantity) ([]string, string, error) {
	log := r.log
	var unplaced []string
	var failed, names strings.Builder
	var creationLVs []internal.LVData
	multiple := len(lvg.Spec.ThinPools) > 1
	for _, tp := range lvg.Spec.ThinPools {
		if problem := utils.NewLVNameProblem(lvg.Spec.ActualVGNameOnTheNode, tp.Name, true); problem != "" {
			names.WriteString(problem + " ")
			continue
		}
		if onDemandEntry(lvg) != nil {
			if cmd, err := r.createOnDemandThinPool(ctx, lvg, tp.Name); err != nil {
				log.Error(fmt.Sprintf("unable to create thin-pool %s of the LVMVolumeGroup %s, cmd: %s", tp.Name, lvg.Name, cmd), logger.Err(err))
				fmt.Fprintf(&failed, "unable to create thin-pool %s, err: %s. ", tp.Name, err.Error())
			}
			continue
		}
		tpRequestedSize, err := utils.GetRequestedSizeFromString(tp.Size, creationVG.VGSize)
		if err != nil {
			log.Error(fmt.Sprintf("unable to get thin-pool %s requested size of the LVMVolumeGroup %s", tp.Name, lvg.Name), logger.Err(err))
			return unplaced, "", err
		}

		alignedTpSize, alignErr := utils.AlignSizeToExtent(tpRequestedSize, extentForThinPools)
		if alignErr != nil {
			log.Error(fmt.Sprintf("unable to align thin-pool %s size for LVMVolumeGroup %s", tp.Name, lvg.Name), logger.Err(alignErr))
			return unplaced, "", alignErr
		}
		// The pools are created in the order of spec.thinPools, each from
		// what the earlier ones left. One whose data do not fit is named in
		// the message of the condition, as the update names it, and waits
		// for the group to grow.
		if !poolTakesWholeGroup(lvg) || alignedTpSize.Cmp(creationVG.VGSize) < 0 {
			free, err := quantityBytes(creationVG.VGFree)
			if err != nil {
				return unplaced, "", err
			}
			need, fits, err := planPoolCreation(lvg.Spec.ActualVGNameOnTheNode, tp, creationVG.VGSize, extentForThinPools, free, creationLVs)
			if err != nil {
				return unplaced, "", err
			}
			if !fits {
				log.Warn(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s is not created: it needs %d bytes, %d bytes are free in the Volume Group", tp.Name, lvg.Name, need, free))
				unplaced = append(unplaced, poolCreationShortageMessage(tp.Name, need, free))
				continue
			}
		}
		if err := r.authorizeThinPoolMutation(ctx, lvg); err != nil {
			log.Error(fmt.Sprintf("unable to create thin-pool %s of the LVMVolumeGroup %s", tp.Name, lvg.Name), logger.Err(err))
			fmt.Fprintf(&failed, "unable to create thin-pool %s, err: %s. ", tp.Name, err.Error())
			continue
		}
		creation, err := r.createThinPool(ctx, lvg, tp, alignedTpSize, extentForThinPools, creationVG, creationLVs, 0, multiple)
		if creation.read {
			creationVG, creationLVs = creation.vg, creation.lvs
			extentForThinPools = extentSizeForThinPoolAlign(lvg, &creationVG)
		}
		if err != nil {
			return unplaced, "", err
		}
		if creation.refused {
			log.Warn(fmt.Sprintf("LVM found no room for thin-pool %s of the LVMVolumeGroup %s, cmd: %s", tp.Name, lvg.Name, creation.cmd))
			unplaced = append(unplaced, poolCreationRefusedMessage(tp.Name))
			continue
		}
		if !creation.created {
			log.Error(fmt.Sprintf("unable to create thin-pool %s of the LVMVolumeGroup %s, cmd: %s", tp.Name, lvg.Name, creation.cmd), logger.Err(creation.failed))
			fmt.Fprintf(&failed, "unable to create thin-pool %s, err: %s. ", tp.Name, creation.failed.Error())
			continue
		}
		if creation.failed != nil {
			log.Error(fmt.Sprintf("unable to complete thin-pool %s of the LVMVolumeGroup %s", tp.Name, lvg.Name), logger.Err(creation.failed))
			fmt.Fprintf(&failed, "unable to complete thin-pool %s, err: %s. ", tp.Name, creation.failed.Error())
			continue
		}
		// What came of the metadata step is not known: the next pass, on
		// the update, takes the pool as the listing shows it.
		if creation.unconfirmed != "" {
			return unplaced, "", errors.New(creation.unconfirmed)
		}
	}
	if failed.Len() != 0 {
		return unplaced, failed.String() + names.String(), nil
	}
	if names.Len() != 0 {
		return unplaced, "", thinPoolNameError{names: joinConditionMessage(names.String(), strings.Join(unplaced, "; ")), retry: len(unplaced) > 0}
	}
	return unplaced, "", nil
}

func (r *Reconciler) shouldUpdateLVGLabels(lvg *v1alpha1.LVMVolumeGroup, labelKey, labelValue string) bool {
	log := r.log

	if lvg.Labels == nil {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has no labels.", lvg.Name))
		return true
	}

	val, exist := lvg.Labels[labelKey]
	if !exist {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has no label %s.", lvg.Name, labelKey))
		return true
	}

	if val != labelValue {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has label %s but the value is incorrect - %s (should be %s)", lvg.Name, labelKey, val, labelValue))
		return true
	}

	return false
}

func (r *Reconciler) shouldLVGWatcherReconcileUpdateEvent(oldLVG, newLVG *v1alpha1.LVMVolumeGroup) bool {
	log := r.log

	if !checkIfLVGBelongsToNode(newLVG, r.cfg.NodeName) {
		return false
	}

	if newLVG.DeletionTimestamp != nil {
		log.Debug(fmt.Sprintf("update event should be reconciled as the LVMVolumeGroup %s has deletionTimestamp", newLVG.Name))
		return true
	}

	// A new spec and the controller's update trigger are requests for work, and
	// they are let through whatever the state of the previous one. The reconcile in
	// progress writes its verdict with the generation it applied, so dropping a
	// newer spec here would leave it unapplied with nothing to come back for it:
	// the agent's own status writes that follow do not change the spec. The
	// workqueue does not run two reconciles of one group at once; the event is
	// handled once the current one returns.
	if _, exist := newLVG.Labels[internal.LVGUpdateTriggerLabel]; exist {
		log.Debug(fmt.Sprintf("update event should be reconciled as the LVMVolumeGroup %s has the label %s", newLVG.Name, internal.LVGUpdateTriggerLabel))
		return true
	}

	if !reflect.DeepEqual(oldLVG.Spec, newLVG.Spec) {
		log.Debug(fmt.Sprintf("update event should be reconciled as the LVMVolumeGroup %s configuration has been changed", newLVG.Name))
		return true
	}

	if recordedFileGroup(newLVG) && (newLVG.Status.VGUuid != oldLVG.Status.VGUuid || vgScanFailed(oldLVG) != vgScanFailed(newLVG)) {
		return true
	}

	for _, c := range newLVG.Status.Conditions {
		if c.Type == internal.TypeVGConfigurationApplied {
			if c.Status == v1.ConditionFalse && c.Reason == internal.ReasonValidationFailed && validationInputsChanged(oldLVG, newLVG) {
				return true
			}
			// An existing pool short of space leaves the group Applied and
			// has no retry timer. Wake it on a gain in free space.
			if c.Status == v1.ConditionTrue && c.Reason == internal.ReasonApplied &&
				newLVG.Status.VGFree.Cmp(oldLVG.Status.VGFree) > 0 && hasThinPoolWaitingForSpace(newLVG) {
				return true
			}
			if c.Reason == internal.ReasonUpdating || c.Reason == internal.ReasonCreating {
				log.Debug(fmt.Sprintf("update event should not be reconciled as the LVMVolumeGroup %s reconciliation still in progress", newLVG.Name))
				return false
			}
		}
	}

	if r.shouldUpdateLVGLabels(newLVG, internal.LVGMetadataNameLabelKey, newLVG.Name) {
		log.Debug(fmt.Sprintf("update event should be reconciled as the LVMVolumeGroup's %s labels have been changed", newLVG.Name))
		return true
	}

	if hasStatusNodesDiff(r.log, oldLVG.Status.Nodes, newLVG.Status.Nodes) {
		log.Debug(fmt.Sprintf("update event should be reconciled as the LVMVolumeGroup %s status nodes have changed", newLVG.Name))
		return true
	}

	return false
}

func hasThinPoolWaitingForSpace(group *v1alpha1.LVMVolumeGroup) bool {
	sizes := make(map[string]resource.Quantity, len(group.Status.ThinPools))
	for _, row := range group.Status.ThinPools {
		sizes[row.Name] = row.ActualSize
	}
	for _, pool := range group.Spec.ThinPools {
		actual, present := sizes[pool.Name]
		if !present {
			return true
		}
		requested, err := utils.GetRequestedSizeFromString(pool.Size, group.Status.VGSize)
		if err == nil && actual.Sign() > 0 && actual.Cmp(requested) < 0 {
			return true
		}
	}
	return false
}

func validationInputsChanged(oldLVG, newLVG *v1alpha1.LVMVolumeGroup) bool {
	old, current := &oldLVG.Status, &newLVG.Status
	if current.VGFree.Cmp(old.VGFree) > 0 || current.VGSize.Cmp(old.VGSize) > 0 ||
		len(current.ThinPools) != len(old.ThinPools) {
		return true
	}
	// A missing declared pool can stop the discoverer from publishing
	// sizes altogether. It publishes the failed scan instead.
	if !vgScanFailed(oldLVG) && vgScanFailed(newLVG) {
		return true
	}
	// Usage and allocation change with normal I/O and do not enter validation.
	sizes := make(map[string]int64, len(old.ThinPools))
	for _, pool := range old.ThinPools {
		sizes[pool.Name] = pool.ActualSize.Value()
	}
	for _, pool := range current.ThinPools {
		if size, ok := sizes[pool.Name]; !ok || size != pool.ActualSize.Value() {
			return true
		}
	}
	return false
}

func vgScanFailed(lvg *v1alpha1.LVMVolumeGroup) bool {
	ready := conditions.Get(lvg.Status.Conditions, internal.TypeVGReady)
	return ready != nil && ready.Status != v1.ConditionTrue
}

func (r *Reconciler) addLVGFinalizerIfNotExist(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	if slices.Contains(lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer) {
		return false, nil
	}

	lvg.Finalizers = append(lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer)
	err := r.cl.Update(ctx, lvg)
	if err != nil {
		return false, err
	}

	return true, nil
}

// wakeFiguresOnAllocationLimitChange wakes the figures publisher when a row of
// status.thinPools carries another allocation limit than the spec sets for its
// pool. The publisher is the one writer of the rows and computes allocationLimit
// and availableSpace from the spec on every pass; woken, it brings a changed
// limit to availableSpace within the throttle of its wakes rather than on
// whatever wakes the measurement next, which has no period, so a lowered limit
// does not go on admitting volumes until then. The rows themselves are not
// written here.
func (r *Reconciler) wakeFiguresOnAllocationLimitChange(lvg *v1alpha1.LVMVolumeGroup) {
	limits := allocationLimits(*lvg)
	for _, row := range lvg.Status.ThinPools {
		if row.AllocationLimit != limits.of(row.Name) {
			r.log.Debug(fmt.Sprintf("the allocation limit of the thin pool %s of the LVMVolumeGroup %s changed to %s; waking the figures publisher", row.Name, lvg.Name, limits.of(row.Name)))
			r.poolStatusSource.wakeFigures()
			return
		}
	}
}

// deleteLVGIfNeeded handles the deletion of an LVMVolumeGroup whose Volume Group
// was never created.
//
// deleted says the resource is gone and the reconcile is over. waitForCache says
// the opposite of "nothing to do": the node has the Volume Group and the cache
// does not, so no delete decision can be made from the data at hand and the
// caller must requeue without running any of them.
func (r *Reconciler) deleteLVGIfNeeded(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (deleted, waitForCache bool, err error) {
	log := r.log

	if lvg.DeletionTimestamp == nil {
		return false, false, nil
	}

	vgs, _ := r.sdsCache.GetVGs()
	if !checkIfVGExist(lvg.Spec.ActualVGNameOnTheNode, vgs) {
		// The cache alone is not enough to conclude the Volume Group was never
		// created, and here that conclusion is destructive rather than merely
		// wrong: this branch removes backing files and the finalizer, so a cache
		// that has simply not caught up would delete the storage of a live VG and
		// then delete the record of it. The cache is filled only on udev events,
		// and writing LVM metadata to a loop device does not reliably raise one —
		// which is exactly why shouldReconcileLVGByCreateFunc confirms against
		// LVM before it commits to the create path. The same confirmation belongs
		// here, for a stronger reason: create wedges a condition, this loses data.
		//
		// When the VG turns out to exist (or cannot be ruled out), the whole
		// reconcile stops here and is requeued. Falling through to the ordinary
		// delete path would not be a safer route to the same place: every step of
		// it reads the same stale cache. lvsOfVG finds no logical volumes and
		// waves the resource past the "delete used LVs first" guard, deleteVGIfExist
		// finds no Volume Group and reports success without doing anything, and for
		// an LVMVolumeGroup with no file devices cleanupFileDevices has nothing to
		// walk — so the finalizer comes off and the resource is deleted while its
		// Volume Group, and whatever is on it, stays on the node with no owner. Only
		// a file-backed group was ever saved from that, and by cleanupFileDevices'
		// own live `pvs` check rather than by this branch.
		//
		// The two ways this can answer "do not delete" need different words, exactly
		// as they do in runEventReconcile. "The cache has not caught up" clears
		// itself and is an acceptable reason, so the LVMVolumeGroup stays Ready
		// while it waits. "LVM could not be read at all" does not clear itself, and
		// an LVMVolumeGroup whose storage the agent has lost sight of must not keep
		// reporting Ready — ReasonVGCheckFailed is deliberately absent from the
		// conditions watcher's acceptableReasons for that reason. Reporting the
		// second as the first also sends the operator to look at the scanner while
		// the actual complaint is nsenter or the agent's lvm.
		exists, vgStateKnown := r.vgExistsOnNode(ctx, lvg.Spec.ActualVGNameOnTheNode)
		if exists {
			reason, msg := internal.ReasonCacheStale, fmt.Sprintf("VG %s is present on the node but missing from the agent's cache; the LVMVolumeGroup is not deleted until the cache catches up", lvg.Spec.ActualVGNameOnTheNode)
			if !vgStateKnown {
				reason, msg = internal.ReasonVGCheckFailed, fmt.Sprintf("unable to read the Volume Groups of the node to decide whether VG %s still exists; the LVMVolumeGroup is not deleted while this is unknown", lvg.Spec.ActualVGNameOnTheNode)
			}
			log.Warn(fmt.Sprintf("%s (LVMVolumeGroup %s)", msg, lvg.Name))
			if condErr := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, reason, msg); condErr != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s reason %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, reason, lvg.Name), logger.Err(condErr))
			}
			return false, true, nil
		}

		// LVM does not see a Volume Group on a disconnected disk either. Without the
		// resource nobody would manage it once the disk is back.
		if sign := r.lostDiskSign(ctx, lvg); sign != "" {
			return false, true, r.holdDeletion(ctx, lvg, sign)
		}

		log.Info(fmt.Sprintf("VG %s was not yet created for the LVMVolumeGroup %s and the resource is marked as deleting. Delete the resource", lvg.Spec.ActualVGNameOnTheNode, lvg.Name))

		// "No Volume Group" does not mean "nothing on the node". File devices are
		// provisioned before the VG is assembled, and when pvcreate succeeded but
		// vgcreate did not, rollbackProvisionedFileDevices deliberately keeps the
		// loop and its backing file — tearing down something that is already a PV
		// is how a live VG gets corrupted. The resource is then the only record of
		// what was left behind, so removing its finalizer without cleaning up
		// strands a preallocated file, a loop minor and an orphan PV that nothing
		// will ever collect: the reconciler is gone with the resource and the
		// discoverer has no VG to import. Deleting a stuck VGCreationFailed
		// LVMVolumeGroup is exactly what an operator does, and repeating it fills
		// the node.
		//
		// The call is free for a block-device-only LVMVolumeGroup (neither spec nor
		// status names a file device, so it walks an empty set) and refuses to act
		// on any path outside the managed naming pattern.
		if err := r.cleanupFileDevices(ctx, lvg); err != nil {
			log.Error(fmt.Sprintf("unable to clean up file devices of the LVMVolumeGroup %s; keeping the finalizer so the resource stays the record of what is on the node", lvg.Name), logger.Err(err))
			if condErr := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, err.Error()); condErr != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(condErr))
			}
			return false, false, err
		}

		removed, err := r.removeLVGFinalizerIfExist(ctx, lvg)
		if err != nil {
			log.Error(fmt.Sprintf("unable to remove the finalizer %s from the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name), logger.Err(err))
			return false, false, err
		}

		if removed {
			log.Debug(fmt.Sprintf("successfully removed the finalizer %s from the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name))
		} else {
			log.Debug(fmt.Sprintf("no need to remove the finalizer %s from the LVMVolumeGroup %s", internal.SdsNodeConfiguratorFinalizer, lvg.Name))
		}

		err = r.lvgCl.DeleteLVMVolumeGroup(ctx, lvg)
		if err != nil {
			log.Error(fmt.Sprintf("unable to delete the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
			return false, false, err
		}
		// Same bookkeeping as the other delete path: the resource is gone, so
		// neither its resolver-failure streak nor its file-device retry backoff may
		// outlive it and greet a future LVMVolumeGroup of the same name mid-escalation.
		r.resetAliasResolveFailure(lvg.Name)
		r.resetNoProgressRetries(lvg.Name)
		log.Info(fmt.Sprintf("successfully deleted the LVMVolumeGroup %s", lvg.Name))
		return true, false, nil
	}
	return false, false, nil
}

// thinPoolLargerThanGroup reports a thin pool whose data alone, as requested
// and aligned to the extent, is larger than the whole Volume Group: no order of
// spec.thinPools gives it the room, so the spec is rejected rather than left to
// a queue that would never place it, or that would place a pool of the whole
// group instead. The group is measured by its devices, on the create and on the
// update alike, and not by the size LVM reports for it, which is smaller by the
// metadata of its PVs. A pool of the size of the devices or less passes; one
// larger than the group LVM reports is a pool of the whole group, created on
// all its free extents, when it is the one pool of spec.thinPools, and an
// ordinary pool created by its size next to others (poolTakesWholeGroup). The
// check compares sizes and does not look at how the size is written; a
// percentage aligned down cannot ask for more than the group. measure names
// in the reason what vgSize is: groupMeasuredByDevices, or, when the update
// finds the Volume Group with the devices being added larger than the devices
// it counts, groupMeasuredByVolumeGroup.
func thinPoolLargerThanGroup(name string, aligned, vgSize resource.Quantity, measure string) (string, bool) {
	if aligned.Cmp(vgSize) <= 0 {
		return "", false
	}
	return fmt.Sprintf("Thin-pool %s requests %s, more than %s, %s. ", name, aligned.String(), measure, vgSize.String()), true
}

// What the size in the reason of thinPoolLargerThanGroup was measured by.
const (
	groupMeasuredByDevices     = "the devices of the group provide"
	groupMeasuredByVolumeGroup = "the Volume Group provides with the devices being added"
)

// takesWholeGroup reports a thin pool whose requested size reaches the whole
// Volume Group, before its alignment to the extent or after it: 100% of a
// group that is not a whole number of extents aligns down below the group,
// and is still a pool of the whole group. Such a pool may only be the one pool
// of spec.thinPools; see poolTakesWholeGroup.
func takesWholeGroup(aligned, requested, group resource.Quantity) bool {
	return aligned.Cmp(group) >= 0 || requested.Cmp(group) >= 0
}

// requestsWholeGroup resolves the size of a thin pool against the group, a
// percentage included, aligns it as the create aligns it, and reports whether
// it takes the whole group (takesWholeGroup).
func requestsWholeGroup(specSize string, group, extent resource.Quantity) (bool, error) {
	requested, err := utils.GetRequestedSizeFromString(specSize, group)
	if err != nil {
		return false, err
	}
	aligned, err := utils.AlignRequestedSizeToExtent(specSize, requested, extent)
	if err != nil {
		return false, err
	}
	return takesWholeGroup(aligned, requested, group), nil
}

func (r *Reconciler) holdDeletion(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, reason string) error {
	r.log.Warn(fmt.Sprintf("the deletion of the LVMVolumeGroup %s is held: %s", lvg.Name, reason))
	err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, reason)
	if err != nil {
		r.log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, lvg.Name), logger.Err(err))
	}
	return err
}

// lostDiskSign is repository.LostDiskSign for the Volume Group of lvg. A multipath map
// says nothing about a group that has only file devices or was never seen on the node.
func (r *Reconciler) lostDiskSign(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) string {
	maps := 0
	if lvg.Spec.BlockDeviceSelector != nil && lvg.Status.VGUuid != "" {
		maps = utils.CountUnreadableMultipathMaps(utils.UnreadableMultipathDevices())
	}
	vg := repository.VGOnNode{Node: r.cfg.NodeName, Name: lvg.Spec.ActualVGNameOnTheNode, UUID: lvg.Status.VGUuid, LVMVolumeGroup: lvg.Name}
	return repository.LostDiskSign(ctx, r.log, vg, maps, r.cl, r.apiReader)
}

func (r *Reconciler) validateLVGForCreateFunc(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	blockDevices map[string]v1alpha1.BlockDevice,
) validationFailure {
	log := r.log

	var reason validationMessages

	log.Debug(fmt.Sprintf("check if every selected BlockDevice of the LVMVolumeGroup %s is consumable", lvg.Name))
	// totalVGSize is what the requested thin-pool sizes are resolved and checked against
	totalVGSize := countVGSizeByBlockDevices(blockDevices)
	missingSize := false
	for _, name := range slices.Sorted(maps.Keys(blockDevices)) {
		bd := blockDevices[name]
		if bd.Status.Size.IsZero() {
			missingSize = true
		}
		if !bd.Status.Consumable {
			// A change to consumable alone does not wake the agent.
			log.Trace(fmt.Sprintf("BlockDevice name: %s, status: %+v", bd.Name, bd.Status))
			reason.add("", "BlockDevice %s is not consumable. ", bd.Name)
		} else if problem := r.multipathIdentityReason(bd); problem != "" {
			reason.add("", "%s", problem)
		}
	}

	if reason.text.Len() == 0 {
		log.Debug(fmt.Sprintf("all BlockDevices of the LVMVolumeGroup %s are consumable", lvg.Name))
	}

	r.validateFileDevices(ctx, lvg, &reason.text, &totalVGSize)

	if lvg.Spec.ThinPools != nil {
		// Whether the requested sizes fit in the group together is not
		// checked: the pools are created in the order of spec.thinPools, and
		// one that does not fit next to the earlier ones is left to the
		// update, which names it as not created yet. Only a pool that alone
		// is larger than the group is rejected.
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has thin-pools. Validate their requested sizes", lvg.Name))
		log.Trace(fmt.Sprintf("the LVMVolumeGroup %s has thin-pools %v", lvg.Name, lvg.Spec.ThinPools))
		log.Trace(fmt.Sprintf("total LVMVolumeGroup %s size: %s", lvg.Name, totalVGSize.String()))

		for _, tp := range lvg.Spec.ThinPools {
			tpRequestedSize, err := utils.GetRequestedSizeFromString(tp.Size, totalVGSize)
			if err != nil {
				reason.add(invalidPoolSize, "%s", err)
				continue
			}

			if tpRequestedSize.Value() == 0 {
				reason.dependsOnVGSize = reason.dependsOnVGSize || utils.IsPercentSize(tp.Size)
				reason.add(zeroPoolSize, "Thin-pool %s has zero size. ", tp.Name)
				continue
			}

			alignedTpSize, alignErr := alignThinPoolSizeForValidation(tp.Size, tpRequestedSize, extentSizeForThinPoolAlign(lvg, nil))
			if alignErr != nil {
				reason.add("", "Unable to align thin-pool %s size: %s. ", tp.Name, alignErr.Error())
				continue
			}
			if takesWholeGroup(alignedTpSize, tpRequestedSize, totalVGSize) && len(lvg.Spec.ThinPools) > 1 {
				reason.dependsOnVGSize = true
				reason.add(fullPoolSize, "Thin-pool %s requested size of full VG space, but there is any other thin-pool. ", tp.Name)
			}
			if message, larger := thinPoolLargerThanGroup(tp.Name, alignedTpSize, totalVGSize, groupMeasuredByDevices); larger {
				log.Warn(fmt.Sprintf("the LVMVolumeGroup %s: %s", lvg.Name, message))
				reason.dependsOnVGSize = true
				reason.add(poolsExceedVG, "%s", message)
			}
		}
	}

	if missingSize {
		return validationFailure{message: reason.text.String()}
	}
	return reason.failure(lvg)
}

func (r *Reconciler) validateLVGForUpdateFunc(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	blockDevices map[string]v1alpha1.BlockDevice,
) (validationFailure, fileDeviceIssues) {
	log := r.log

	var reason validationMessages
	var issues fileDeviceIssues

	// Bail out before any name-keyed cache lookups when the underlying VG name
	// is ambiguous on the node. Without this, FindVG/FindLV would return data
	// from an arbitrary VG of the same name and produce misleading reasons
	// (e.g. "Requested Spec.ThinPool ... is less than actual one") that hide
	// the real problem.
	allVGs, _ := r.sdsCache.GetVGs()
	if duplicateVGs := findDuplicateVGNames(allVGs); len(duplicateVGs) > 0 {
		if uuids, dup := duplicateVGs[lvg.Spec.ActualVGNameOnTheNode]; dup {
			return validationFailure{message: duplicateVGMessage(lvg.Spec.ActualVGNameOnTheNode, uuids)}, issues
		}
	}

	pvs, _ := r.sdsCache.GetPVs()
	log.Debug(fmt.Sprintf("check if every new BlockDevice of the LVMVolumeGroup %s is comsumable", lvg.Name))
	actualPVPaths := make(map[string]struct{}, len(pvs))
	for _, pv := range pvs {
		actualPVPaths[pv.PVName] = struct{}{}
	}

	//TODO: add a check if BlockDevice size got less than PV size

	// Check if added BlockDevices are consumable
	// additionBlockDeviceSpace is the capacity the added BlockDevices bring: the
	// requested thin-pool sizes are resolved against the VG size including it
	var additionBlockDeviceSpace int64
	for _, name := range slices.Sorted(maps.Keys(blockDevices)) {
		bd := blockDevices[name]
		if bd.Status.Consumable {
			if problem := r.multipathIdentityReason(bd); problem != "" {
				reason.add("", "%s", problem)
				continue
			}
		}
		if _, found := actualPVPaths[bd.Status.Path]; !found {
			log.Debug(fmt.Sprintf("unable to find the PV %s for BlockDevice %s. Check if the BlockDevice is already used", bd.Status.Path, bd.Name))
			for _, n := range lvg.Status.Nodes {
				for _, d := range n.Devices {
					if d.BlockDevice == bd.Name {
						reason.add("", "BlockDevice %s misses the PV %s (that might be because the device was removed from the node). ", bd.Name, bd.Status.Path)
					}

					if reason.text.Len() == 0 {
						log.Debug(fmt.Sprintf("BlockDevice %s does not miss a PV", d.BlockDevice))
					}
				}
			}

			log.Debug(fmt.Sprintf("PV %s for BlockDevice %s of the LVMVolumeGroup %s is not created yet, check if the BlockDevice is consumable", bd.Status.Path, bd.Name, lvg.Name))
			if reason.text.Len() > 0 {
				log.Debug("some BlockDevices misses its PVs, unable to check if they are consumable")
				continue
			}

			if !bd.Status.Consumable {
				reason.add("", "BlockDevice %s is not consumable. ", bd.Name)
				continue
			}

			log.Debug(fmt.Sprintf("BlockDevice %s is consumable", bd.Name))
			additionBlockDeviceSpace += bd.Status.Size.Value()
		}
	}

	// File-device problems are collected apart from `reason`: they must not make
	// the whole LVMVolumeGroup invalid on the update path. See validateFileDevices.
	fdReason := strings.Builder{}
	invalidFileDevices := r.validateFileDevices(ctx, lvg, &fdReason, nil)
	issues = fileDeviceIssues{reason: fdReason.String(), invalid: invalidFileDevices}

	// additionFileDeviceSpace mirrors additionBlockDeviceSpace for file
	// devices: it accounts for spec.fileDevices entries that are not yet PVs
	// in the VG (i.e. not yet reflected in status.nodes[].fileDevices). Without
	// it, a combined "append a fileDevices entry + grow a thin-pool" edit would
	// be validated against the current VG size, forcing an absolute-sized
	// thin-pool into the full-VG-space branch and wrongly rejecting a valid
	// request — the same defect the create path avoids via countVGSizeByFileDevices.
	var additionFileDeviceSpace int64
	// fileDeviceSize is what the file devices bring to the size of the group
	// as the create counts it: the requested size of every valid entry, and
	// the size of the PV of a provisioned entry that is not valid.
	var fileDeviceSize int64
	if len(lvg.Spec.FileDevices) > 0 {
		// Match by basename, not full path: status.nodes[].fileDevices[].FilePath
		// is the loop's backing file as reported by `losetup --output BACK-FILE`,
		// which canonicalizes symlink components of the directory (e.g. a spec
		// directory /data symlinked to /mnt/disk1/data is reported as
		// /mnt/disk1/data/...), while BuildFileDevicePath keeps the literal spec
		// directory. The basename `sds-<lvgName>.<entryName>.img` is identical on
		// both sides (it is built from the names alone and losetup leaves the
		// basename untouched), so a full-path compare would
		// miss an already-provisioned device whenever the directory is a symlink
		// and count it as new on every reconcile, inflating the VG size used for
		// thin-pool validation.
		//
		// Only this node's devices. A Local Volume Group has exactly one entry in
		// status.nodes, but the field is a list and the type may one day be Shared,
		// and another node's capacity is not this Volume Group's on this node.
		existingPVSize := make(map[string]int64)
		for _, n := range lvg.Status.Nodes {
			if n.Name != r.cfg.NodeName {
				continue
			}
			for _, fd := range n.FileDevices {
				existingPVSize[filepath.Base(fd.FilePath)] = fd.Size.Value()
			}
		}
		extentQuantity := extentSizeForThinPoolAlign(lvg, nil)
		extentSize := extentQuantity.Value()
		for _, fd := range lvg.Spec.FileDevices {
			base := filepath.Base(utils.BuildFileDevicePath(fd.Directory, lvg.Name, fd.Name))
			pvSize, provisioned := existingPVSize[base]
			if _, bad := invalidFileDevices[fd.Name]; bad {
				if provisioned {
					fileDeviceSize += pvSize
				}
				continue
			}
			sizeBytes, err := r.fileDeviceSize(ctx, fd)
			if err != nil {
				// Validation has reported it already.
				continue
			}
			fileDeviceSize += sizeBytes
			if !provisioned {
				additionFileDeviceSpace += sizeBytes
				continue
			}
			// An entry whose size was raised will grow in place, so the capacity
			// it is about to add counts too — otherwise "grow the file device and
			// grow the thin-pool" in one edit is validated against the pre-growth
			// VG size and wrongly rejected, the same way appending an entry used
			// to be. One extent is left out of the estimate: that is roughly what
			// LVM keeps for PV metadata, so counting the full delta would promise
			// space the VG never actually gains.
			if gain := sizeBytes - pvSize - extentSize; gain > 0 {
				additionFileDeviceSpace += gain
			}
		}
	}

	if lvg.Spec.ThinPools != nil {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s has thin-pools. Validate them", lvg.Name))
		actualThinPools := make(map[string]internal.LVData, len(lvg.Spec.ThinPools))
		for _, tp := range lvg.Spec.ThinPools {
			lv := r.sdsCache.FindLV(lvg.Spec.ActualVGNameOnTheNode, tp.Name)
			if lv != nil {
				if !isThinPool(lv.Data) {
					reason.add("", "LV %s is already created on the node and it is not a thin-pool", lv.Data.LVName)
					continue
				}

				actualThinPools[lv.Data.LVName] = lv.Data
			}
		}

		lvs, _ := r.sdsCache.PoolSnapshot()
		r.poolStatusSource.clearObsoleteDataShortages(lvg, lvs)

		// Check that every thin pool has a valid requested size. Whether the
		// requested sizes fit in the free space of the Volume Group is not
		// checked here: the pools share it in the order of spec.thinPools, and
		// a pool that does not fit reports the shortfall itself
		// (reconcileThinPoolsIfNeeded). Rejecting the group instead would grow
		// none of its pools. Only a pool that alone is larger than the whole
		// group, the devices being added included, is rejected.
		vg := r.sdsCache.FindVG(lvg.Spec.ActualVGNameOnTheNode)
		if vg == nil {
			reason.add("", "Missed VG %s in the cache", lvg.Spec.ActualVGNameOnTheNode)
			return reason.failure(lvg), issues
		}

		newTotalVGSize := resource.NewQuantity(vg.VGSize.Value()+additionBlockDeviceSpace+additionFileDeviceSpace, resource.BinarySI)
		// The check of a pool larger than the group measures the group as the
		// create does, by its devices: the group LVM reports is smaller than
		// them by the metadata of its PVs, and a pool of the size of the
		// devices, which the create made a pool of the whole group, would
		// otherwise fail every update after it. It is never smaller than the
		// group LVM reports with the devices being added, so that a device
		// whose size the agent cannot see does not make the check stricter.
		groupSize := r.groupDeviceSize(lvg, *vg, pvs, blockDevices) + additionBlockDeviceSpace + fileDeviceSize
		groupSizeQuantity := resource.NewQuantity(max(groupSize, newTotalVGSize.Value()), resource.BinarySI)
		groupMeasure := groupMeasuredByDevices
		if newTotalVGSize.Value() > groupSize {
			groupMeasure = groupMeasuredByVolumeGroup
		}
		for _, specTp := range lvg.Spec.ThinPools {
			// might be a case when Thin-pool is already created, but is not shown in status
			tpRequestedSize, err := utils.GetRequestedSizeFromString(specTp.Size, *newTotalVGSize)
			if err != nil {
				reason.add(invalidPoolSize, "%s", err)
				continue
			}

			if tpRequestedSize.Value() == 0 {
				reason.dependsOnVGSize = reason.dependsOnVGSize || utils.IsPercentSize(specTp.Size)
				reason.add(zeroPoolSize, "Thin-pool %s has zero size. ", specTp.Name)
				continue
			}

			log.Debug(fmt.Sprintf("the LVMVolumeGroup %s thin-pool %s requested size %s, Status VG size %s", lvg.Name, specTp.Name, tpRequestedSize.String(), lvg.Status.VGSize.String()))
			alignedTpSize, alignErr := utils.AlignSizeToExtent(tpRequestedSize, extentSizeForThinPoolAlign(lvg, vg))
			if alignErr != nil {
				reason.add("", "Unable to align thin-pool %s size: %s. ", specTp.Name, alignErr.Error())
				continue
			}
			originalTpSize := alignedTpSize.DeepCopy()
			// The size this check compares is aligned as the create aligns
			// it, down for a percentage: 100% of a group whose added devices
			// are not a whole number of extents is the whole group, not an
			// extent more. The alignment with the same extent has just
			// succeeded, and it fails only on an extent that is not positive.
			requestedTpSize, _ := utils.AlignRequestedSizeToExtent(specTp.Size, tpRequestedSize, extentSizeForThinPoolAlign(lvg, vg))
			if message, larger := thinPoolLargerThanGroup(specTp.Name, requestedTpSize, *groupSizeQuantity, groupMeasure); larger {
				log.Warn(fmt.Sprintf("the LVMVolumeGroup %s: %s", lvg.Name, message))
				reason.dependsOnVGSize = true
				reason.add(poolsExceedVG, "%s", message)
				continue
			}
			if actual, exists := actualThinPools[specTp.Name]; exists && !actual.ChunkSize.IsZero() {
				bounded, _, err := boundedPoolTarget(specTp, *newTotalVGSize, actual, extentSizeForThinPoolAlign(lvg, vg))
				if err != nil {
					reason.add("", "Unable to size thin-pool %s: %v. ", specTp.Name, err)
					continue
				}
				alignedTpSize = bounded
			}
			// A full-group request still excludes other pools, even when this
			// existing pool's immutable chunk bounds the actual allocation.
			// The group is measured as the create measures it, by its devices,
			// and a percentage is resolved against the same size: a pool
			// between the group LVM reports and its devices passed the create
			// next to other pools, is created and grown by its size, and would
			// otherwise fail every update after it.
			// Its errors, of a size that does not parse or of an extent that
			// is not positive, are those of the size parsed and aligned above.
			if len(lvg.Spec.ThinPools) > 1 {
				whole, _ := requestsWholeGroup(specTp.Size, *groupSizeQuantity, extentSizeForThinPoolAlign(lvg, vg))
				if whole {
					reason.dependsOnVGSize = true
					reason.add(fullPoolSize, "Thin-pool %s requests size of full VG space, but there are any other thin-pools. ", specTp.Name)
				}
			}
			// A pool that takes the whole group is not checked for a shrink:
			// its target follows the group.
			if alignedTpSize.Value() >= newTotalVGSize.Value() {
				continue
			}
			if actualThinPool, created := actualThinPools[specTp.Name]; created {
				log.Debug(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s is already created, check its requested size", specTp.Name, lvg.Name))
				// LVM rounds a freshly created thin-pool data LV up by up to one extent, so
				// flag a shrink only when the actual pool exceeds the aligned request by MORE
				// than one extent — otherwise the LVG loops "is not valid" forever.
				extentSize := extentSizeForThinPoolAlign(lvg, vg)
				if actualThinPool.LVSize.Value()-originalTpSize.Value() > extentSize.Value() {
					log.Debug(fmt.Sprintf("the LVMVolumeGroup %s Spec.ThinPool %s size %s is less than Status one: %s", lvg.Name, specTp.Name, tpRequestedSize.String(), actualThinPool.LVSize.String()))
					reason.dependsOnVGSize = reason.dependsOnVGSize || utils.IsPercentSize(specTp.Size)
					reason.add(poolShrink, "Requested Spec.ThinPool %s size %s is less than actual one %s. ", specTp.Name, tpRequestedSize.String(), actualThinPool.LVSize.String())
				}
			}
		}
	}

	if vgScanFailed(lvg) || len(invalidFileDevices) > 0 {
		return validationFailure{message: reason.text.String()}, issues
	}
	return reason.failure(lvg), issues
}

// identifyLVGReconcileFunc picks the reconcile path. vgStateKnown is carried out
// alongside it so the "none" caller can report why it got nothing to do without
// paying for a second `vgs`.
func (r *Reconciler) identifyLVGReconcileFunc(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (recType internal.ReconcileType, vgStateKnown bool) {
	shouldCreate, vgStateKnown := r.shouldReconcileLVGByCreateFunc(ctx, lvg)
	if shouldCreate {
		return internal.CreateReconcile, vgStateKnown
	}

	if r.shouldReconcileLVGByUpdateFunc(lvg) {
		return internal.UpdateReconcile, vgStateKnown
	}

	// Deletion is not asked about here. Reconcile dispatches it directly, so a
	// resource carrying a deletionTimestamp never gets this far.
	return "none", vgStateKnown
}

// shouldReconcileLVGByCreateFunc reports whether the Volume Group has to be
// created. vgStateKnown says whether that answer rests on an actual reading of
// the node — it is false only when LVM could not be queried, and it travels out
// so the caller can tell "waiting for the cache" from "cannot see the node".
func (r *Reconciler) shouldReconcileLVGByCreateFunc(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (shouldCreate, vgStateKnown bool) {
	if lvg.DeletionTimestamp != nil {
		return false, true
	}

	if vg := r.sdsCache.FindVG(lvg.Spec.ActualVGNameOnTheNode); vg != nil {
		return false, true
	}

	// The cache is filled only by the scanner, and the scanner only runs on udev
	// events. Writing LVM metadata to a loop device does not reliably raise one, so
	// after the agent creates a file-backed VG itself the cache can keep a snapshot
	// taken mid-operation — before vgcreate — with no way to notice. Attaching a
	// real disk raises plenty of events, which is why this never showed up for
	// block-device VGs.
	//
	// Taking the create path on that stale view is destructive rather than merely
	// slow: CreateVGComplex re-runs pvcreate on a device that is already a PV of
	// the very VG it is about to create, LVM refuses with "Can't initialize
	// physical volume ... without -ff", and the LVMVolumeGroup stays Pending with
	// vgSize=0 for good, because nothing will refresh the cache later either.
	//
	// So confirm against LVM before committing to it. This costs one vgs call, and
	// only on the path that would otherwise create a VG.
	exists, known := r.vgExistsOnNode(ctx, lvg.Spec.ActualVGNameOnTheNode)
	return !exists, known
}

// vgExistsOnNode asks LVM directly whether vgName is present.
//
// known distinguishes the two ways this can answer "exists": because LVM said so,
// and because LVM could not be asked. Both must keep the create path away from
// storage that may well be there, but they are different problems with different
// fixes, and a caller that reports one as the other sends the operator looking
// for a Volume Group that does not exist. Callers that only need the safe
// default can ignore it.
//
// A Volume Group that lives entirely on loop devices the agent does not own does
// not count as present. It is not this module's storage, so it is neither
// something to avoid overwriting nor something to reconcile — and taking it for
// ours has no way out: create is refused because "the VG is there", update finds
// nothing in the cache, and the LVMVolumeGroup sits in CacheStale forever while
// the condition tells the operator to wait for a cache that is not the problem.
// Before spec.fileDevices removed `loop` from LVMGlobalFilter such a Volume Group
// was invisible here. See utils/loopvg.go.
func (r *Reconciler) vgExistsOnNode(ctx context.Context, vgName string) (exists, known bool) {
	log := r.log

	type vgsResult struct {
		vgs []internal.VGData
		cmd string
	}
	res, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (vgsResult, error) {
		vgs, cmd, _, err := r.commands.GetAllVGs(ctx)
		return vgsResult{vgs: vgs, cmd: cmd}, err
	})
	r.log.Debug(res.cmd)
	if err != nil {
		log.Warn(fmt.Sprintf("unable to confirm whether VG %s exists; assuming it does so nothing is created over storage that may be there: %v", vgName, err))
		return true, false
	}

	candidates := make([]internal.VGData, 0, 1)
	for _, vg := range res.vgs {
		if vg.VGName == vgName {
			candidates = append(candidates, vg)
		}
	}
	if len(candidates) == 0 {
		return false, true
	}

	// The PV listing is paid for only when the name actually matched, which is the
	// rare branch: this function runs only when the VG is missing from the cache.
	type pvsResult struct {
		pvs []internal.PVData
		cmd string
	}
	pvsRes, pvsErr := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (pvsResult, error) {
		pvs, cmd, _, err := r.commands.GetAllPVs(ctx)
		return pvsResult{pvs: pvs, cmd: cmd}, err
	})
	r.log.Debug(pvsRes.cmd)
	if pvsErr != nil {
		log.Warn(fmt.Sprintf("VG %s is present on the node but its PVs could not be listed to tell whether it is the module's own; assuming it is so nothing is created over storage that may be there: %v", vgName, pvsErr))
		return true, false
	}

	verdicts := utils.ClassifyLoopVGs(ctx, r.log, r.commands, r.cfg.CmdDeadlineDuration, candidates, pvsRes.pvs)
	for _, vg := range candidates {
		if verdicts.IsUnowned(vg.VGUUID) {
			log.Warn(fmt.Sprintf("a VG named %s (VG_UUID=%s) is present on the node but lives entirely on loop devices this agent did not create; it is not ours and does not count as existing", vgName, vg.VGUUID))
			continue
		}
		log.Warn(fmt.Sprintf("VG %s is absent from the cache but present on the node; not re-creating it", vgName))
		return true, true
	}
	return false, true
}

func (r *Reconciler) shouldReconcileLVGByUpdateFunc(lvg *v1alpha1.LVMVolumeGroup) bool {
	if lvg.DeletionTimestamp != nil {
		return false
	}

	vg := r.sdsCache.FindVG(lvg.Spec.ActualVGNameOnTheNode)
	return vg != nil
}

// reconcileThinPoolsIfNeeded creates and grows the thin pools of the group.
// vg is the Volume Group as LVM reports it after the commands of this
// reconcile changed its physical volumes (observeVG): its size gives the
// targets of the pools of a percentage size and tells a pool on the whole
// group, and its free space the room for the metadata and data steps.
// lvg.Status.VGSize is not used for either: the discoverer writes it from the
// same cache, which has not seen those commands yet.
func (r *Reconciler) reconcileThinPoolsIfNeeded(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	vg internal.VGData,
	lvs []internal.LVData,
) error {
	log := r.log
	r.poolStatusSource.clearObsoleteDataShortages(lvg, lvs)

	actualThinPools := observedThinPools(vg.VGName, lvs)
	// The pools grow and are created one after another in the order of
	// spec.thinPools, each from what the Volume Group has when its turn comes:
	// a pool that does not fit keeps its size, or is not created yet, and the
	// next one may still fit. Holding the space of every pending pool at once
	// instead would let two pools that do not fit together block each other
	// although either one fits alone.
	multiple := len(lvg.Spec.ThinPools) > 1
	var errs, names strings.Builder
	var deferred, unplaced []string
	for _, specTp := range lvg.Spec.ThinPools {
		tpRequestedSize, err := utils.GetRequestedSizeFromString(specTp.Size, vg.VGSize)
		if err != nil {
			log.Error(fmt.Sprintf("unable to get requested thin-pool %s size of the LVMVolumeGroup %s", specTp.Name, lvg.Name), logger.Err(err))
			return err
		}
		free, freeErr := quantityBytes(vg.VGFree)
		if freeErr != nil {
			return freeErr
		}
		// The reserve is judged on the cache as it is when it is judged. A
		// group a command has changed and that was not read since is told
		// before the reserve as well as before the command: judged while the
		// group is outdated, the reserve holds nothing for a pool from 80%
		// whose verdict is not known, and a read that ends after it leaves
		// the group current and the reserve short of those steps. The
		// growth and the creation of the pool wait then as they do while
		// the group is outdated (metadataGrowthDeferral, below).
		outdated := r.groupOutdated(vg.VGName)
		held := r.metadataExtensionReserve(lvg, specTp.Name, free)

		if actualTp, exist := actualThinPools[specTp.Name]; !exist {
			if problem := utils.NewLVNameProblem(vg.VGName, specTp.Name, true); problem != "" {
				names.WriteString(problem + " ")
				continue
			}
			// A published row in this VG records a created pool, even if a
			// later scan cannot find it. A timer for another pending pool must
			// not recreate it empty under its existing volumes. New spec entries
			// and rows from a different VG incarnation still allow creation.
			if lvg.Status.VGUuid != "" && lvg.Status.VGUuid == vg.VGUUID && slices.ContainsFunc(lvg.Status.ThinPools, func(row v1alpha1.LVMVolumeGroupThinPoolStatus) bool { return row.Name == specTp.Name }) {
				deferred = append(deferred, fmt.Sprintf("previously published thin pool %s is missing; automatic recreation is disabled", specTp.Name))
				continue
			}
			extent := extentSizeForThinPoolAlign(lvg, &vg)
			alignedTpSize, alignErr := utils.AlignSizeToExtent(tpRequestedSize, extent)
			if alignErr != nil {
				log.Error(fmt.Sprintf("unable to align thin-pool %s size for LVMVolumeGroup %s", specTp.Name, lvg.Name), logger.Err(alignErr))
				return fmt.Errorf("unable to align thin-pool %s size: %w", specTp.Name, alignErr)
			}
			if err := r.authorizeThinPoolMutation(ctx, lvg); err != nil {
				log.Error(fmt.Sprintf("unable to create thin-pool %s of the LVMVolumeGroup %s", specTp.Name, lvg.Name), logger.Err(err))
				fmt.Fprintf(&errs, "unable to create thin-pool %s, err: %s. ", specTp.Name, err.Error())
				continue
			}
			// While a command has changed the group and it was not read
			// since, the reserve holds nothing for a pool from 80% whose
			// verdict is not known, and a pool created now would take, for
			// good, the room of the steps the read is about to show wanted:
			// the creation waits for the read, as a growth does
			// (metadataGrowthDeferral), and is retried as a pool without room
			// is. As the growth does, it waits when the group was outdated as
			// the reserve was judged, and when it is outdated once the
			// command is authorized: the read of the authorization is the
			// last thing before the condition Updating and lvcreate, and the
			// wait comes before Updating, which is written only for a command
			// that follows (markUpdating).
			if outdated || r.groupOutdated(vg.VGName) {
				log.Info(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s is not created yet: the Volume Group %s is not read since a command changed it", specTp.Name, lvg.Name, vg.VGName))
				unplaced = append(unplaced, poolCreationWaitMessage(specTp.Name))
				continue
			}
			// A pool of a size of its own is created when its data fit what
			// the others leave it; the pool of the whole group is created
			// from what the group has (createThinPool).
			if onDemandEntry(lvg) != nil {
				if err := r.markUpdating(ctx, lvg); err != nil {
					return err
				}
				if _, err := r.createOnDemandThinPool(ctx, lvg, specTp.Name); err != nil {
					return err
				}
				continue
			}
			if !poolTakesWholeGroup(lvg) || alignedTpSize.Cmp(vg.VGSize) < 0 {
				need, fits, planErr := planPoolCreation(vg.VGName, specTp, vg.VGSize, extent, free-min(free, held), lvs)
				if planErr != nil {
					return planErr
				}
				if !fits {
					log.Warn(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s is not created: it needs %d bytes, %d bytes are free in the Volume Group and %d of them are held for the metadata of the other thin pools", specTp.Name, lvg.Name, need, free, held))
					unplaced = append(unplaced, poolCreationShortageMessage(specTp.Name, need, free-min(free, held)))
					continue
				}
			}
			log.Debug(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s is not created yet. Create it", specTp.Name, lvg.Name))
			if err := r.markUpdating(ctx, lvg); err != nil {
				return err
			}

			creation, err := r.createThinPool(ctx, lvg, specTp, alignedTpSize, extent, vg, lvs, held, multiple)
			// The next pool plans from what the commands left, read rather
			// than guessed.
			if creation.read {
				vg, lvs = creation.vg, creation.lvs
				actualThinPools = observedThinPools(vg.VGName, lvs)
			}
			if err != nil {
				return err
			}
			if creation.refused {
				log.Warn(fmt.Sprintf("LVM found no room for thin-pool %s of the LVMVolumeGroup %s, cmd: %s", specTp.Name, lvg.Name, creation.cmd))
				unplaced = append(unplaced, poolCreationRefusedMessage(specTp.Name))
				continue
			}
			if !creation.created {
				log.Error(fmt.Sprintf("unable to create thin-pool %s of the LVMVolumeGroup %s, cmd: %s", specTp.Name, lvg.Name, creation.cmd), logger.Err(creation.failed))
				fmt.Fprintf(&errs, "unable to create thin-pool %s, err: %s. ", specTp.Name, creation.failed.Error())
				continue
			}

			log.Info(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s has been successfully created", specTp.Name, lvg.Name))
			if creation.failed != nil {
				log.Error(fmt.Sprintf("unable to complete thin-pool %s of the LVMVolumeGroup %s", specTp.Name, lvg.Name), logger.Err(creation.failed))
				fmt.Fprintf(&errs, "unable to complete thin-pool %s, err: %s. ", specTp.Name, creation.failed.Error())
			}
			if creation.unconfirmed != "" {
				deferred = append(deferred, creation.unconfirmed)
			}
			// The lvcreate that made the pool tagged it with the group
			// (utils.Commands.CreateThinPool); a pool created by an agent
			// before that is tagged on the passes that find it below.
		} else {
			if !hasLVTag(actualTp.LvTags, declaredThinPoolTag(lvg.Name)) {
				if err := r.tagDeclaredThinPool(ctx, lvg, vg.VGName, specTp.Name); err != nil {
					fmt.Fprintf(&errs, "%s. ", err.Error())
				}
			}

			if onDemandEntry(lvg) != nil {
				continue
			}
			target, _, targetErr := boundedPoolTarget(specTp, vg.VGSize, actualTp, extentSizeForThinPoolAlign(lvg, &vg))
			if targetErr != nil {
				// A pool whose cost is unknown stops the queue: the pools
				// after it could take the space it needs.
				if multiple {
					return fmt.Errorf("unable to size thin-pool %s: %w", specTp.Name, targetErr)
				}
				fmt.Fprintf(&errs, "unable to size thin-pool %s: %v. ", specTp.Name, targetErr)
				continue
			}
			if actualTp.LVSize.Value() >= target.Value() {
				log.Debug(fmt.Sprintf("the LVMVolumeGroup %s requested thin pool %s size is equal to actual one", lvg.Name, tpRequestedSize.String()))
				// A shortfall recorded for a target this group no longer
				// asks for, a smaller one after the group shrank, is over,
				// and so is a shortfall of the metadata the metadata step
				// of its growth or creation left; a spare that step left
				// short is not, until it covers the group.
				r.setDataShortage(lvg, specTp, vg, target, "")
				r.poolStatusSource.retireUnwantedGrowthMetadataIssue(thinpoolusage.PoolKey{VG: vg.VGName, Pool: specTp.Name})
				continue
			}

			log.Debug(fmt.Sprintf("the LVMVolumeGroup %s requested thin pool %s size is more than actual one. Resize it", lvg.Name, tpRequestedSize.String()))
			if problem := utils.NewLVNameProblem(vg.VGName, specTp.Name, true); problem != "" {
				names.WriteString(problem + " ")
				continue
			}
			var budget *poolPhysicalBudget
			if multiple {
				pass := r.poolStatusSource.Figures.Latest()
				own, budgetErr := pendingPoolPhysicalBudget(vg.VGName, poolEntries(lvg.Spec.ThinPools, specTp.Name), vg.VGSize, extentSizeForThinPoolAlign(lvg, &vg), lvs, pass)
				if budgetErr != nil {
					return budgetErr
				}
				budget = &own
			}
			err = r.extendThinPoolWithReserve(ctx, lvg, specTp, actualTp, target, budget, vg, held, outdated)
			if unfinishedPoolCommand(err) {
				return err
			}
			var deferral *thinPoolGrowthDeferred
			if errors.As(err, &deferral) {
				log.Info(fmt.Sprintf("the LVMVolumeGroup %s leaves the growth of thin pool %s for a later round: %s", lvg.Name, specTp.Name, deferral.Error()))
				deferred = append(deferred, deferral.Error())
				err = nil
			}
			if multiple {
				var readErr error
				vg, lvs, readErr = r.observePoolCreation(ctx, vg)
				if readErr != nil {
					return readErr
				}
				actualThinPools = observedThinPools(vg.VGName, lvs)
				if deferral == nil {
					r.recordDataShortage(lvg, specTp, vg, target, lvs)
				}
			}
			if err != nil {
				log.Error(fmt.Sprintf("unable to resize thin-pool %s of the LVMVolumeGroup %s", specTp.Name, lvg.Name), logger.Err(err))
				fmt.Fprintf(&errs, "unable to resize thin-pool %s, err: %s. ", specTp.Name, err.Error())
				continue
			}
		}
	}

	if names.Len() != 0 {
		return thinPoolNameError{names: joinConditionMessage(names.String(), strings.Join(unplaced, "; ")), otherFailures: errs.String(), retry: len(deferred)+len(unplaced) > 0}
	}
	if errs.Len() != 0 {
		return errors.New(joinConditionMessage(errs.String(), strings.Join(unplaced, "; ")))
	}
	if len(deferred) != 0 || len(unplaced) != 0 {
		return &thinPoolGrowthDeferred{message: strings.Join(deferred, "; "), unplaced: strings.Join(unplaced, "; ")}
	}

	return nil
}

// tagDeclaredThinPool marks the thin pool as declared by the LVMVolumeGroup's
// spec. Only a pool with the mark is ever removed when it leaves the spec; see
// removeThinPoolsDroppedFromSpec. A pool the agent creates carries the mark
// from its lvcreate (utils.Commands.CreateThinPool); this marks a pool of the
// spec without it, one created by an agent before that.
func (r *Reconciler) tagDeclaredThinPool(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, vgName, poolName string) error {
	start := time.Now()
	cmd, err := r.commands.LVChangeAddTag(ctx, vgName, poolName, declaredThinPoolTag(lvg.Name))
	r.metrics.UtilsCommandsDuration(ReconcilerName, "lvchange").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvchange").Inc()
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvchange").Inc()
		r.log.Error(fmt.Sprintf("unable to tag thin-pool %s of the LVMVolumeGroup %s, cmd: %s", poolName, lvg.Name, cmd), logger.Err(err))
		return fmt.Errorf("unable to tag thin-pool %s, err: %w", poolName, err)
	}
	return nil
}

// removeThinPoolsDroppedFromSpec removes the thin pools of the Volume Group that
// spec.thinPools declared and no longer does, and returns what it had to leave.
//
// A pool is considered only if it carries the tag of the group: the lvcreate
// of the agent puts it on every pool it creates, and tagDeclaredThinPool on any
// other pool the spec declares. A pool the spec never listed — one of a Volume
// Group the agent adopted, say — is not the module's to remove. A pool that
// still holds thin volumes is left as well: they may hold data, and they are
// named in the result so that the caller can report them.
func (r *Reconciler) removeThinPoolsDroppedFromSpec(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, vgName string, lvs []internal.LVData) (string, error) {
	declared := make(map[string]struct{}, len(lvg.Spec.ThinPools))
	for _, tp := range lvg.Spec.ThinPools {
		declared[tp.Name] = struct{}{}
	}

	var kept []string
	for _, pool := range lvs {
		if pool.VGName != vgName || !isThinPool(pool) {
			continue
		}
		if _, ok := declared[pool.LVName]; ok {
			continue
		}
		if !hasLVTag(pool.LvTags, declaredThinPoolTag(lvg.Name)) {
			if _, logged := r.untaggedPoolsLogged.LoadOrStore(vgName+"/"+pool.LVName, struct{}{}); !logged {
				r.log.Info(fmt.Sprintf("thin-pool %s of VG %s is neither in spec.thinPools of the LVMVolumeGroup %s nor tagged as declared by it earlier; the agent leaves it alone", pool.LVName, vgName, lvg.Name))
			}
			continue
		}

		if volumes := thinVolumesOf(lvs, vgName, pool.LVName); len(volumes) > 0 {
			kept = append(kept, fmt.Sprintf("thin pool %s was removed from spec.thinPools but holds %s; delete them to remove the pool", pool.LVName, strings.Join(volumes, ", ")))
			continue
		}

		removed, err := r.removeEmptyThinPoolLocked(ctx, vgName, pool.LVName)
		if err != nil {
			return "", fmt.Errorf("unable to remove thin-pool %s, err: %w", pool.LVName, err)
		}
		if !removed {
			// The agent's cache had no volume in the pool, LVM did: one was
			// created since the cache was filled.
			kept = append(kept, fmt.Sprintf("thin pool %s was removed from spec.thinPools but holds thin volumes; delete them to remove the pool", pool.LVName))
			continue
		}
		r.log.Info(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s has been removed as it is no longer in spec.thinPools", pool.LVName, lvg.Name))
	}

	return strings.Join(kept, "; "), nil
}

func (r *Reconciler) thinPoolLVs(ctx context.Context, vgName string) ([]internal.LVData, error) {
	if r.cfg.CmdDeadlineDuration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.cfg.CmdDeadlineDuration)
		defer cancel()
	}
	start := time.Now()
	lvs, cmd, _, err := r.commands.GetVGLogicalVolumes(ctx, vgName)
	r.metrics.UtilsCommandsDuration(ReconcilerName, "lvs").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvs").Inc()
	if errors.Is(err, context.DeadlineExceeded) {
		r.metrics.LVMScanAbandoned("lvs")
	}
	r.metrics.SetLVMScanOutstanding("lvs", utils.ScanOutstanding("lvs"))
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvs").Inc()
		return nil, fmt.Errorf("unable to list the Logical Volumes of VG %s, cmd: %s: %w", vgName, cmd, err)
	}
	return lvs, nil
}

func (r *Reconciler) lvsOfVG(vgName string) []internal.LVData {
	lvs, _ := r.sdsCache.GetLVs()
	own := make([]internal.LVData, 0, len(lvs))
	for _, lv := range lvs {
		if lv.VGName == vgName {
			own = append(own, lv)
		}
	}
	return own
}

func ownsThinPool(lvg *v1alpha1.LVMVolumeGroup, pool internal.LVData) bool {
	if !isThinPool(pool) {
		return false
	}
	if hasLVTag(pool.LvTags, declaredThinPoolTag(lvg.Name)) {
		return true
	}
	return slices.ContainsFunc(lvg.Spec.ThinPools, func(tp v1alpha1.LVMVolumeGroupThinPoolSpec) bool {
		return tp.Name == pool.LVName
	})
}

func isHiddenLV(lv internal.LVData) bool {
	return strings.HasPrefix(lv.LVName, "[")
}

func (r *Reconciler) removeOwnEmptyThinPools(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, lvs []internal.LVData) (bool, error) {
	vgName := lvg.Spec.ActualVGNameOnTheNode
	attempted := false
	for _, pool := range lvs {
		if !ownsThinPool(lvg, pool) || len(thinVolumesOf(lvs, vgName, pool.LVName)) > 0 {
			continue
		}
		attempted = true

		removed, err := r.removeEmptyThinPoolLocked(ctx, vgName, pool.LVName)
		if err != nil {
			return attempted, fmt.Errorf("unable to remove the empty thin pool %s of VG %s: %w", pool.LVName, vgName, err)
		}
		if removed {
			r.log.Info(fmt.Sprintf("thin-pool %s of the LVMVolumeGroup %s has been removed before removing VG %s", pool.LVName, lvg.Name, vgName))
		} else {
			r.log.Info(fmt.Sprintf("thin-pool %s of VG %s was not removed: it is already gone or holds thin volumes the cache does not show yet", pool.LVName, vgName))
		}
	}
	return attempted, nil
}

func (r *Reconciler) removeEmptyThinPoolLocked(ctx context.Context, vgName, poolName string) (bool, error) {
	unlock, err := r.thinPools.Lock(ctx, vgName, poolName)
	if err != nil {
		return false, err
	}
	// The removal is a detached command: at the deadline it returns here and
	// keeps running, so the pool is unlocked when its process exits.
	defer thinpoollock.UnlockAfter(r.commandDone, "lvremove:"+vgName+"/"+poolName, unlock)

	start := time.Now()
	removed, cmd, err := r.commands.RemoveEmptyThinPool(ctx, vgName, poolName)
	r.metrics.UtilsCommandsDuration(ReconcilerName, "lvremove").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "lvremove").Inc()
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "lvremove").Inc()
		r.log.Error(fmt.Sprintf("unable to remove thin-pool %s of VG %s, cmd: %s", poolName, vgName, cmd), logger.Err(err))
		return false, err
	}
	return removed, nil
}

func vgRemovalBlockedMessage(lvg *v1alpha1.LVMVolumeGroup, lvs []internal.LVData) string {
	vgName := lvg.Spec.ActualVGNameOnTheNode
	var blockers []string
	for _, lv := range lvs {
		switch {
		case isHiddenLV(lv), lv.PoolName != "":
			continue
		case isThinPool(lv):
			if volumes := thinVolumesOf(lvs, vgName, lv.LVName); len(volumes) > 0 {
				slices.Sort(volumes)
				blockers = append(blockers, fmt.Sprintf("thin pool %s holds %s", lv.LVName, strings.Join(volumes, ", ")))
			} else if !ownsThinPool(lvg, lv) {
				blockers = append(blockers, fmt.Sprintf("thin pool %s is not declared by this LVMVolumeGroup", lv.LVName))
			}
		default:
			blockers = append(blockers, fmt.Sprintf("logical volume %s", lv.LVName))
		}
	}
	if len(blockers) == 0 {
		for _, lv := range lvs {
			blockers = append(blockers, fmt.Sprintf("logical volume %s", lv.LVName))
		}
	}
	slices.Sort(blockers)
	return fmt.Sprintf("VG %s is not removed while it has logical volumes the LVMVolumeGroup does not remove itself: %s. Delete them first; the VG is removed once they are gone",
		vgName, strings.Join(blockers, "; "))
}

func (r *Reconciler) reportVGRemovalBlocked(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, message string) error {
	if c := conditions.Get(lvg.Status.Conditions, internal.TypeVGConfigurationApplied); c != nil &&
		c.Status == v1.ConditionFalse && c.Reason == internal.ReasonTerminating && c.Message == conditions.TruncateMessage(message) {
		return nil
	}
	if err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, message); err != nil {
		return err
	}
	conditions.RecordTransition(r.recorder, lvg, nil, v1.Condition{
		Type:    internal.TypeVGConfigurationApplied,
		Status:  v1.ConditionFalse,
		Reason:  internal.ReasonVGHasLogicalVolumes,
		Message: message,
	})
	return nil
}

func (r *Reconciler) resizePVIfNeeded(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) error {
	log := r.log

	if len(lvg.Status.Nodes) == 0 {
		log.Warn(fmt.Sprintf("the LVMVolumeGroup %s nodes are empty. Wait for the next update", lvg.Name))
		return nil
	}

	vg := r.sdsCache.FindVG(lvg.Spec.ActualVGNameOnTheNode)
	extentSize := extentSizeForThinPoolAlign(lvg, vg)

	errs := strings.Builder{}
	for _, n := range lvg.Status.Nodes {
		for _, d := range n.Devices {
			if d.DevSize.Value()-d.PVSize.Value() > extentSize.Value() {
				if isApplied(lvg) {
					err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonUpdating, "trying to apply the configuration")
					if err != nil {
						log.Error(fmt.Sprintf("unable to add the condition %s status False reason %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, internal.ReasonUpdating, lvg.Name), logger.Err(err))
						return err
					}
				}

				log.Debug(fmt.Sprintf("the LVMVolumeGroup %s BlockDevice %s PVSize is less than actual device size. Resize PV", lvg.Name, d.BlockDevice))

				start := time.Now()
				cmd, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
					return r.commands.ResizePV(ctx, lvg.Spec.ActualVGNameOnTheNode, d.Path)
				})
				r.metrics.UtilsCommandsDuration(ReconcilerName, "pvresize").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
				r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "pvresize").Inc()
				if err != nil {
					r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "pvresize").Inc()
					log.Error(fmt.Sprintf("unable to resize PV %s of BlockDevice %s of LVMVolumeGroup %s, cmd: %s", d.Path, d.BlockDevice, lvg.Name, cmd), logger.Err(err))
					fmt.Fprintf(&errs, "unable to resize PV %s, err: %s. ", d.Path, err.Error())
					continue
				}

				log.Info(fmt.Sprintf("successfully resized PV %s of BlockDevice %s of LVMVolumeGroup %s", d.Path, d.BlockDevice, lvg.Name))
			} else {
				log.Debug(fmt.Sprintf("no need to resize PV %s of BlockDevice %s of the LVMVolumeGroup %s", d.Path, d.BlockDevice, lvg.Name))
			}
		}
	}

	if errs.Len() != 0 {
		return errors.New(errs.String())
	}

	return nil
}

func (r *Reconciler) extendVGIfNeeded(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	vg internal.VGData,
	pvs []internal.PVData,
	blockDevices map[string]v1alpha1.BlockDevice,
) error {
	log := r.log

	for _, n := range lvg.Status.Nodes {
		for _, d := range n.Devices {
			log.Trace(fmt.Sprintf("the LVMVolumeGroup %s status block device: %s", lvg.Name, d.BlockDevice))
		}
	}

	pvsMap := make(map[string]struct{}, len(pvs))
	for _, pv := range pvs {
		pvsMap[pv.PVName] = struct{}{}
	}

	devicesToExtend := make([]string, 0, len(blockDevices))
	for _, bd := range blockDevices {
		if _, exist := pvsMap[bd.Status.Path]; !exist {
			log.Debug(fmt.Sprintf("the BlockDevice %s of LVMVolumeGroup %s Spec is not counted as used", bd.Name, lvg.Name))
			devicesToExtend = append(devicesToExtend, bd.Name)
		}
	}

	if len(devicesToExtend) == 0 {
		log.Debug(fmt.Sprintf("VG %s of the LVMVolumeGroup %s should not be extended", vg.VGName, lvg.Name))
		return nil
	}

	if isApplied(lvg) {
		err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonUpdating, "trying to apply the configuration")
		if err != nil {
			log.Error(fmt.Sprintf("unable to add the condition %s status False reason %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, internal.ReasonUpdating, lvg.Name), logger.Err(err))
			return err
		}
	}

	log.Debug(fmt.Sprintf("VG %s should be extended as there are some BlockDevices were added to Spec field of the LVMVolumeGroup %s", vg.VGName, lvg.Name))
	paths := extractPathsFromBlockDevices(devicesToExtend, blockDevices)
	err := r.extendVGComplex(ctx, nil, paths, vg.VGName)
	if err != nil {
		log.Error(fmt.Sprintf("unable to extend VG %s of the LVMVolumeGroup %s", vg.VGName, lvg.Name), logger.Err(err))
		return err
	}
	log.Info(fmt.Sprintf("VG %s of the LVMVolumeGroup %s was extended", vg.VGName, lvg.Name))

	return nil
}

func (r *Reconciler) tryGetVG(vgName string) (bool, internal.VGData) {
	vgs, _ := r.sdsCache.GetVGs()
	for _, vg := range vgs {
		if vg.VGName == vgName {
			return true, vg
		}
	}

	return false, internal.VGData{}
}

// removeLVGFinalizerIfExist retries a conflict on the resource read past the
// cache: the Volume Group is gone from the node by now, and another pass of the
// whole deletion would have nothing left to do there.
func (r *Reconciler) removeLVGFinalizerIfExist(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	if !slices.Contains(lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer) {
		return false, nil
	}

	uid, generation := lvg.UID, lvg.Generation
	removed := false
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		if hasVGRemoval(lvg) {
			return fmt.Errorf("the Physical Volumes of %s still need to be released", lvg.Name)
		}
		lvg.Finalizers = slices.DeleteFunc(lvg.Finalizers, func(f string) bool { return f == internal.SdsNodeConfiguratorFinalizer })
		updateErr := r.cl.Update(ctx, lvg)
		if !apierrors.IsConflict(updateErr) {
			removed = updateErr == nil
			return updateErr
		}

		fresh := &v1alpha1.LVMVolumeGroup{}
		if err := r.apiReader.Get(ctx, client.ObjectKeyFromObject(lvg), fresh); err != nil {
			return client.IgnoreNotFound(err)
		}
		if fresh.UID != uid {
			return nil
		}
		if fresh.Generation != generation {
			// The deletion was carried out for another spec.
			return fmt.Errorf("the LVMVolumeGroup %s was changed during its deletion: %s", lvg.Name, updateErr.Error())
		}
		fresh.DeepCopyInto(lvg)
		if !slices.Contains(lvg.Finalizers, internal.SdsNodeConfiguratorFinalizer) {
			return nil
		}
		return updateErr
	})

	return removed, err
}

func (r *Reconciler) deleteVGIfExist(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) error {
	log := r.log
	vgName := lvg.Spec.ActualVGNameOnTheNode

	vg := r.sdsCache.FindVG(vgName)
	if vg == nil {
		// It was there when the deletion started, so a scan has just lost it, perhaps
		// together with its disk. The next reconcile finds out: see deleteLVGIfNeeded.
		return fmt.Errorf("VG %s has left the agent's cache during the deletion", vgName)
	}

	pvs, _ := r.sdsCache.GetPVs()
	if len(pvs) == 0 {
		err := errors.New("no any PV found")
		log.Error(fmt.Sprintf("no any PV was found while deleting VG %s", vgName), logger.Err(err))
		return err
	}

	if err := r.confirmVGOnNode(ctx, lvg, vg); err != nil {
		log.Warn(fmt.Sprintf("VG %s is not removed", vgName), logger.Err(err))
		return err
	}

	if err := r.recordVGRemoval(ctx, lvg, vg); err != nil {
		return fmt.Errorf("cannot record the Physical Volumes before vgremove: %w", err)
	}
	// The API write may have taken a while. Check ownership again before
	// passing a name to vgremove.
	if err := r.confirmVGOnNode(ctx, lvg, vg); err != nil {
		return err
	}

	start := time.Now()
	command, err := r.commands.RemoveVG(vgName)
	r.metrics.UtilsCommandsDuration(ReconcilerName, "vgremove").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "vgremove").Inc()
	r.log.Debug(command)
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "vgremove").Inc()
		r.log.Error("RemoveVG "+command, logger.Err(err))
		return err
	}
	r.sdsCache.RemoveVG(vg.VGUUID)
	log.Debug(fmt.Sprintf("VG %s was successfully deleted from the node", vgName))

	return r.finishVGRemoval(ctx, lvg)
}

// confirmVGOnNode checks with LVM itself that vg is on the node. A cache that is
// behind may still have a Volume Group that is gone, and vgremove takes a name,
// which may belong to another one by now.
func (r *Reconciler) confirmVGOnNode(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, vg *internal.VGData) error {
	vgs, err := r.readVGs(ctx)
	if err != nil {
		return fmt.Errorf("unable to read the Volume Groups of the node before removing VG %s: %w", vg.VGName, err)
	}
	i := slices.IndexFunc(vgs, func(live internal.VGData) bool { return live.VGName == vg.VGName && live.VGUUID == vg.VGUUID })
	if i < 0 {
		return fmt.Errorf("VG %s (UUID %s) is not found on the node although the agent's cache has it; nothing is removed until the next scan", vg.VGName, vg.VGUUID)
	}
	if lvg.Status.VGUuid == "" && utils.HasManagedTag(vgs[i].VGTags) != utils.HasManagedTag(vg.VGTags) {
		return fmt.Errorf("the management tag of VG %s changed since the last scan", vg.VGName)
	}
	if why, allowed := vgRemovalAllowed(lvg, vgs); !allowed {
		return errors.New(why)
	}
	return nil
}

// extendVGComplex adds devices to an existing Volume Group.
//
// pvs may be nil, in which case the PV listing is taken here. Callers that
// already built one pass it in so the node is not asked twice; the important part
// is that the listing is live rather than the cache's — see pvView.
func (r *Reconciler) extendVGComplex(ctx context.Context, pvs *pvView, extendPVs []string, vgName string) error {
	if pvs == nil {
		pvs = r.newPVView(ctx, "ExtendVGComplex")
	}
	for _, pvPath := range extendPVs {
		if err := r.createPVIfNeeded(ctx, pvs, vgName, "ExtendVGComplex", pvPath); err != nil {
			return err
		}
	}

	start := time.Now()
	command, err := r.commands.ExtendVG(vgName, extendPVs)
	r.metrics.UtilsCommandsDuration(ReconcilerName, "vgextend").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "vgextend").Inc()
	r.log.Debug(command)
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "vgextend").Inc()
		r.log.Error("ExtendVG ", logger.Err(err))
		return err
	}

	r.triggerUdevForPaths(ctx, extendPVs)

	return nil
}

// pvPathsOfVG lists the Physical Volume paths of vg as the cache knows them, for a
// udev re-probe of the whole Volume Group.
func pvPathsOfVG(pvs []internal.PVData, vg internal.VGData) []string {
	paths := make([]string, 0, 2)
	for _, pv := range pvs {
		if pv.VGUuid == vg.VGUUID && pv.PVName != "" {
			paths = append(paths, pv.PVName)
		}
	}
	return paths
}

// triggerUdevForAdoption re-probes the Physical Volumes of a Volume Group that lvg
// describes for the first time — status.vgUuid is written by the discoverer alone,
// so an empty one over an existing Volume Group is an adoption — and reports
// whether it did.
//
// Once per resource for the life of the process. Nothing on the device changes
// between two reconciles of an undescribed resource: the trigger exists to wake
// the discoverer, and the discoverer either describes the group on the pass that
// follows or is holding the resource back for a reason of its own (a Physical
// Volume without a BlockDevice yet — handleUnnamedPVs), which a second uevent does
// not change. Without the memo every reconcile that reached this point — a spec
// edit, a label, a status.nodes write — would send another `change` event down
// the host's udev rules, where multipathd and lvm2-pvscan answer each one.
//
// The memo is dropped as soon as the resource carries a vgUuid, so a resource
// that is described, deleted and re-created under the same name is re-probed
// again. The command runs after the lock is released, so the memo is not held
// while it runs. That does not bound the wait of the other resources: the
// controller has a single worker (MaxConcurrentReconciles), so the next
// reconcile of any resource starts only when this one returns, and how long the
// command takes is not capped by the deadline of its context,
// udevadmTriggerTimeout (see triggerUdevForPaths).
func (r *Reconciler) triggerUdevForAdoption(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, vg internal.VGData, pvs []internal.PVData) bool {
	if !r.claimAdoptionTrigger(lvg) {
		return false
	}
	r.triggerUdevForPaths(ctx, pvPathsOfVG(pvs, vg))
	return true
}

// claimAdoptionTrigger decides, under the memo's lock, whether lvg is due a
// re-probe, and records the claim when it is.
func (r *Reconciler) claimAdoptionTrigger(lvg *v1alpha1.LVMVolumeGroup) bool {
	r.adoptionTriggeredMu.Lock()
	defer r.adoptionTriggeredMu.Unlock()

	if lvg.Status.VGUuid != "" {
		delete(r.adoptionTriggered, lvg.Name)
		return false
	}
	if _, done := r.adoptionTriggered[lvg.Name]; done {
		return false
	}
	r.adoptionTriggered[lvg.Name] = struct{}{}
	return true
}

// triggerUdevForPaths sends a "change" uevent for the given device paths so that
// the host udev re-probes them. The agent's lvm is built without udev integration, so
// after pvcreate/vgcreate the udev DB stays stale and lsblk never reports
// LVM2_member as fstype — which blocks the BD discoverer from linking the device
// to its VG. After pvremove it is the other way round: the udev DB keeps
// LVM2_member for a disk that no longer carries the label, and the BlockDevice of
// the freed disk can stay unconsumable.
//
// The first attempt is synchronous. A failure must not hold the LVG finalizer.
func (r *Reconciler) triggerUdevForPaths(parent context.Context, paths []string) {
	if len(paths) == 0 {
		return
	}
	err := r.runUdevTrigger(parent, paths)
	r.udevRetries.record(paths, err)
	if err != nil {
		r.log.Warn(fmt.Sprintf("udevadm trigger failed for %v (non-fatal): %v", paths, err))
	}
}

func (r *Reconciler) runUdevTrigger(parent context.Context, paths []string) error {
	ctx, cancel := context.WithTimeout(parent, udevadmTriggerTimeout)
	defer cancel()

	start := time.Now()
	cmd, err := r.commands.UdevadmTrigger(ctx, paths)
	r.metrics.UtilsCommandsDuration(ReconcilerName, udevadmTriggerCmdLabel).Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, udevadmTriggerCmdLabel).Inc()
	r.log.Debug(cmd)
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, udevadmTriggerCmdLabel).Inc()
	}
	return err
}

func (r *Reconciler) createVGComplex(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, blockDevices map[string]v1alpha1.BlockDevice) (retErr error) {
	log := r.log

	paths := extractPathsFromBlockDevices(nil, blockDevices)

	// The create path validates strictly (validateLVGForCreateFunc), so an
	// LVMVolumeGroup that reaches here has no rejected entries to skip — and
	// nothing to be lenient about: without a Volume Group, a partially
	// provisioned set of file devices is not a state worth keeping.
	loopPaths, provisioned, err := r.provisionFileDevices(ctx, lvg, fileDeviceIssues{}, false)
	if err != nil {
		return fmt.Errorf("file device provisioning failed: %w", err)
	}
	paths = append(paths, loopPaths...)

	// If a later step (pvcreate/vgcreate) fails, tear down ONLY the file devices
	// this call provisioned — and never one that already became a PV. This must
	// NOT use the broad cleanupFileDevices (the delete-path cleanup): it walks
	// spec+status and could remove the backing file of a loop that a concurrent
	// reconcile, or a pvcreate/vgcreate that materially succeeded but returned a
	// non-zero status, had already turned into a live PV of the VG — which the
	// next reconcile then re-provisions with a second loop, doubling the VG.
	// See rollbackProvisionedFileDevices. Runs on a detached context because the
	// failure is frequently the reconcile ctx being cancelled.
	if len(provisioned) > 0 {
		defer func() {
			if retErr == nil {
				return
			}
			rollbackCtx, cancel := r.newRollbackContext()
			defer cancel()
			r.rollbackProvisionedFileDevices(rollbackCtx, provisioned)
		}()
	}

	log.Trace(fmt.Sprintf("LVMVolumeGroup %s devices paths %v", lvg.Name, paths))

	existingPVs := r.newPVView(ctx, "CreateVGComplex")
	for _, path := range paths {
		if err := r.createPVIfNeeded(ctx, existingPVs, lvg.Spec.ActualVGNameOnTheNode, "CreateVGComplex", path); err != nil {
			return err
		}
	}

	log.Debug(fmt.Sprintf("successfully created all PVs for the LVMVolumeGroup %s", lvg.Name))
	log.Debug(fmt.Sprintf("the LVMVolumeGroup %s type is %s", lvg.Name, lvg.Spec.Type))
	switch lvg.Spec.Type {
	case internal.Local:
		start := time.Now()
		cmd, err := r.commands.CreateVGLocal(lvg.Spec.ActualVGNameOnTheNode, lvg.Name, paths)
		r.metrics.UtilsCommandsDuration(ReconcilerName, "vgcreate").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
		r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "vgcreate").Inc()
		r.log.Debug(cmd)
		if err != nil {
			r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "vgcreate").Inc()
			r.log.Error("error CreateVGLocal", logger.Err(err))
			return err
		}
	case internal.Shared:
		start := time.Now()
		cmd, err := r.commands.CreateVGShared(lvg.Spec.ActualVGNameOnTheNode, lvg.Name, paths)
		r.metrics.UtilsCommandsDuration(ReconcilerName, "vgcreate").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
		r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "vgcreate").Inc()
		r.log.Debug(cmd)
		if err != nil {
			r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "vgcreate").Inc()
			r.log.Error("error CreateVGShared", logger.Err(err))
			return err
		}
	}

	log.Debug(fmt.Sprintf("successfully create VG %s of the LVMVolumeGroup %s", lvg.Spec.ActualVGNameOnTheNode, lvg.Name))

	if err := r.ensureClusterTag(ctx, internal.VGData{VGName: lvg.Spec.ActualVGNameOnTheNode}); err != nil {
		log.Error(fmt.Sprintf("unable to tag VG %s of the LVMVolumeGroup %s with %s", lvg.Spec.ActualVGNameOnTheNode, lvg.Name, r.cfg.ClusterTag), logger.Err(err))
	}

	r.triggerUdevForPaths(ctx, paths)

	return nil
}

func (r *Reconciler) updateVGTagIfNeeded(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	vg internal.VGData,
) (bool, error) {
	log := r.log

	found, tagName := utils.ReadValueFromTags(vg.VGTags, internal.LVMVolumeGroupTag)
	if found && lvg.Name != tagName {
		// Retagging is how a VG follows its LVMVolumeGroup being renamed. For a
		// file-backed VG the rename is only half a rename: the backing files keep
		// the old name in their basenames, so after this the agent stops
		// recognising its own file devices (IsManagedFileDevicePath is gated on
		// the LVG name) and the next provision round creates a second set from
		// the spec, doubling the VG. The files are deliberately not renamed —
		// a live loop device is attached to them — so the honest thing is to warn
		// loudly and let the operator decide.
		if len(lvg.Spec.FileDevices) > 0 {
			log.Warn(fmt.Sprintf("VG %s is tagged for the LVMVolumeGroup %s but is being reconciled as %s, and it has file devices whose backing files still encode %s. "+
				"The file devices will stop being recognised as managed; move the backing files to the new name manually, or restore the original resource name",
				vg.VGName, tagName, lvg.Name, tagName))
		}

		if isApplied(lvg) {
			err := r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonUpdating, "trying to apply the configuration")
			if err != nil {
				log.Error(fmt.Sprintf("unable to add the condition %s status False reason %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, internal.ReasonUpdating, lvg.Name), logger.Err(err))
				return false, err
			}
		}

		start := time.Now()
		cmd, err := r.commands.VGChangeReplaceTag(ctx, vg.VGName,
			fmt.Sprintf("%s=%s", internal.LVMVolumeGroupTag, tagName), fmt.Sprintf("%s=%s", internal.LVMVolumeGroupTag, lvg.Name))
		r.metrics.UtilsCommandsDuration(ReconcilerName, "vgchange").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
		r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "vgchange").Inc()
		log.Debug(fmt.Sprintf("exec cmd: %s", cmd))
		if err != nil {
			log.Error(fmt.Sprintf("unable to replace LVMVolumeGroupTag: %s=%s with %s, vg: %s", internal.LVMVolumeGroupTag, tagName, lvg.Name, vg.VGName), logger.Err(err))
			r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "vgchange").Inc()
			return false, err
		}

		return true, nil
	}

	return false, nil
}

func (r *Reconciler) ensureClusterTag(ctx context.Context, vg internal.VGData) error {
	if r.cfg.ClusterTag == "" {
		return nil
	}

	if foreign := utils.ForeignClusterTags(vg.VGTags, r.cfg.ClusterTag); len(foreign) > 0 {
		return fmt.Errorf("the VG is tagged %s, so it belongs to another cluster; if it is this cluster's, remove the tag with `vgchange --deltag`", strings.Join(foreign, ","))
	}

	if utils.HasTag(vg.VGTags, r.cfg.ClusterTag) {
		return nil
	}
	return r.addVGTag(ctx, vg.VGName, r.cfg.ClusterTag)
}

func (r *Reconciler) addVGTag(ctx context.Context, vgName, tag string) error {
	start := time.Now()
	cmd, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
		return r.commands.VGChangeAddTag(ctx, vgName, tag)
	})
	r.metrics.UtilsCommandsDuration(ReconcilerName, "vgchange").Observe(r.metrics.GetEstimatedTimeInSeconds(start))
	r.metrics.UtilsCommandsExecutionCount(ReconcilerName, "vgchange").Inc()
	r.log.Debug(fmt.Sprintf("exec cmd: %s", cmd))
	if err != nil {
		r.metrics.UtilsCommandsErrorsCount(ReconcilerName, "vgchange").Inc()
		return err
	}
	return nil
}

func (r *Reconciler) addLVGLabelIfNeeded(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, labelKey, labelValue string) (bool, error) {
	if !r.shouldUpdateLVGLabels(lvg, labelKey, labelValue) {
		return false, nil
	}

	if lvg.Labels == nil {
		lvg.Labels = make(map[string]string)
	}

	lvg.Labels[labelKey] = labelValue
	err := r.cl.Update(ctx, lvg)
	if err != nil {
		return false, err
	}

	return true, nil
}

// vgRemovalAllowed answers whether the Volume Group named in lvg.Spec may be
// removed from the node as part of deleting this resource, and if not, why not.
//
// It exists because the removal addresses the Volume Group BY NAME, and a name is
// not a handle. Three ways that goes wrong, all of them seen on a live cluster:
//
//   - a leftover resource over somebody else's storage. Hundreds of stale
//     LVMVolumeGroups named after e2e runs pointed at one live VG; the first delete
//     would have vgremove'd it out from under the resource that owns it. The VG's
//     own storage.deckhouse.io/lvmVolumeGroupName tag says who that is.
//   - a Volume Group on shared storage. A LUN-backed VG is presented to several
//     hosts, so the same VG appears in one node's listing on one scan and another
//     node's on the next; a stale resource on the second host would remove it the
//     moment the LUN arrives there. status.vgUuid is what pins the identity.
//   - a duplicated name. Two Volume Groups answering to one name — a guest's LVM
//     inside a disk this node can see is enough — and `vgremove <name>` is then a
//     coin toss.
//   - a Volume Group taken back from the module: see utils.VGTakenBack.
//
// The permissive answer is deliberate for the two honest cases: no Volume Group of
// that name on the node (nothing to remove, and the caller no-ops), and a Volume
// Group with no owner tag at all (a manually created one this module adopted, whose
// removal on delete is the documented behaviour).
func vgRemovalAllowed(lvg *v1alpha1.LVMVolumeGroup, vgs []internal.VGData) (string, bool) {
	matched := make([]internal.VGData, 0, 1)
	for _, vg := range vgs {
		if vg.VGName == lvg.Spec.ActualVGNameOnTheNode {
			matched = append(matched, vg)
		}
	}

	switch len(matched) {
	case 0:
		return "", true
	case 1:
	default:
		uuids := make([]string, 0, len(matched))
		for _, vg := range matched {
			uuids = append(uuids, vg.VGUUID)
		}
		return fmt.Sprintf("%d VGs on the node answer to this name (UUIDs: %s), so removing it by name would be a guess",
			len(matched), strings.Join(uuids, ", ")), false
	}

	vg := matched[0]

	// status.vgUUID is also pinned before vgremove when discovery has not run, so
	// a mismatch means the VG under this name is not the one this resource was
	// serving. Empty status is not a mismatch: the resource never got that far.
	if lvg.Status.VGUuid != "" && vg.VGUUID != lvg.Status.VGUuid {
		return fmt.Sprintf("the VG under this name has VG_UUID=%s while the resource served %s, so it is a different Volume Group",
			vg.VGUUID, lvg.Status.VGUuid), false
	}

	if utils.VGTakenBack(lvg, matched) && !removingUntaggedVG(lvg) {
		return fmt.Sprintf("the tag %s was removed from it, so it was taken back from the module", internal.LVMTags[0]), false
	}

	// The first return of ReadValueFromTags says whether the VG is managed at all,
	// not whether the key was found, so the value is what has to be looked at. An
	// empty owner covers both honest cases — an unmanaged Volume Group and a managed
	// one carrying no name tag — and both keep the old behaviour.
	if _, owner := utils.ReadValueFromTags(vg.VGTags, internal.LVMVolumeGroupTag); owner != "" && owner != lvg.Name {
		return fmt.Sprintf("the VG is tagged %s=%s, so it belongs to that LVMVolumeGroup and not to this one", internal.LVMVolumeGroupTag, owner), false
	}

	return "", true
}

func (r *Reconciler) readVGs(ctx context.Context) ([]internal.VGData, error) {
	return utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) ([]internal.VGData, error) {
		vgs, cmd, _, err := r.commands.GetAllVGs(ctx)
		r.log.Debug(cmd)
		return vgs, err
	})
}

// holdForVolumes keeps an LVMVolumeGroup whose Volume Group stays on the node while
// there are LVMLogicalVolumes on it: without it nobody could remove their volumes.
func (r *Reconciler) holdForVolumes(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) (bool, error) {
	llvs := &v1alpha1.LVMLogicalVolumeList{}
	if err := r.apiReader.List(ctx, llvs); err != nil {
		return true, fmt.Errorf("unable to list the LVMLogicalVolumes: %w", err)
	}
	var names []string
	for i := range llvs.Items {
		if llvs.Items[i].Spec.LVMVolumeGroupName == lvg.Name {
			names = append(names, llvs.Items[i].Name)
		}
	}
	if len(names) == 0 {
		return false, nil
	}
	slices.Sort(names)
	shown := names[:min(len(names), 5)]
	message := fmt.Sprintf("the tag %s was removed from VG %s, but %d LVMLogicalVolumes are still on it (%s); delete them first",
		internal.LVMTags[0], lvg.Spec.ActualVGNameOnTheNode, len(names), strings.Join(shown, ", "))
	return true, r.lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, v1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonTerminating, message)
}

func checkIfVGExist(vgName string, vgs []internal.VGData) bool {
	for _, vg := range vgs {
		if vg.VGName == vgName {
			return true
		}
	}

	return false
}

// A pending group can reconcile before the first discovery after an
// upgrade, or while the informer still returns the deleted object.
func (r *Reconciler) multipathIdentityReason(bd v1alpha1.BlockDevice) string {
	pinned := bd.Annotations[internal.MultipathWWIDAnnotation]
	if !internal.MayBeMultipath(bd) {
		return ""
	}
	devices, _ := r.sdsCache.GetDevices()
	for _, dev := range devices {
		if dev.Name != bd.Status.Path {
			continue
		}
		wwid, err := internal.MultipathWWID(dev, devices, r.cfg.SysBlockPath)
		if err != nil {
			return fmt.Sprintf("BlockDevice %s: %v; retrying discovery. ", bd.Name, err)
		}
		if wwid == "" && pinned == "" && bd.Status.Type != internal.MultiPathType && !strings.HasPrefix(bd.Name, internal.MultipathNamePrefix) {
			return ""
		}
		if wwid != "" && dev.PartUUID == bd.Status.PartUUID &&
			(pinned == wwid || (pinned == "" && bd.Name == internal.MultipathName(bd.Status.NodeName, wwid, dev.PartUUID))) {
			return ""
		}
		return fmt.Sprintf("BlockDevice %s has an unverified legacy multipath name or changed identity. Verify the WWID and partition before selecting the device. ", bd.Name)
	}
	return fmt.Sprintf("BlockDevice %s: cannot verify DM_UUID for %s; retrying discovery. ", bd.Name, bd.Status.Path)
}

func validateSpecBlockDevices(lvg *v1alpha1.LVMVolumeGroup, blockDevices map[string]v1alpha1.BlockDevice) (bool, string) {
	if len(blockDevices) == 0 {
		if selector := lvg.Spec.BlockDeviceSelector; selector != nil {
			names := []string{}
			if name := selector.MatchLabels[internal.MetadataNameLabelKey]; name != "" {
				names = append(names, name)
			}
			for _, me := range selector.MatchExpressions {
				if me.Key == internal.MetadataNameLabelKey && me.Operator == v1.LabelSelectorOpIn {
					names = append(names, me.Values...)
				}
			}
			if len(names) != 0 {
				return false, fmt.Sprintf("no matching BlockDevices found for %s; for multipath, verify the WWID and check the current BlockDevice name after upgrade", strings.Join(names, ", "))
			}
		}
		return false, "none of specified BlockDevices were found"
	}

	if len(lvg.Status.Nodes) > 0 {
		lostBdNames := make([]string, 0, len(lvg.Status.Nodes[0].Devices))
		for _, n := range lvg.Status.Nodes {
			for _, d := range n.Devices {
				if _, found := blockDevices[d.BlockDevice]; !found {
					lostBdNames = append(lostBdNames, d.BlockDevice)
				}
			}
		}

		// that means some of the used BlockDevices no longer match the blockDeviceSelector
		if len(lostBdNames) > 0 {
			return false, fmt.Sprintf("these BlockDevices no longer match the blockDeviceSelector: %s", strings.Join(lostBdNames, ","))
		}
	}

	// A file-only LVMVolumeGroup has no blockDeviceSelector; there are no
	// match expressions to validate, and dereferencing the nil selector
	// would panic. (The production caller already skips this function for
	// file-only groups; this guard keeps it safe if called directly.)
	if lvg.Spec.BlockDeviceSelector == nil {
		return true, ""
	}

	for _, me := range lvg.Spec.BlockDeviceSelector.MatchExpressions {
		if me.Key == internal.MetadataNameLabelKey && me.Operator == v1.LabelSelectorOpIn {
			if len(me.Values) != len(blockDevices) {
				missedBds := make([]string, 0, len(me.Values))
				for _, bdName := range me.Values {
					if _, exist := blockDevices[bdName]; !exist {
						missedBds = append(missedBds, bdName)
					}
				}

				return false, fmt.Sprintf("unable to find specified BlockDevices: %s", strings.Join(missedBds, ","))
			}
		}
	}

	return true, ""
}

func filterBlockDevicesByNodeName(blockDevices map[string]v1alpha1.BlockDevice, nodeName string) map[string]v1alpha1.BlockDevice {
	bdsForUsage := make(map[string]v1alpha1.BlockDevice, len(blockDevices))
	for _, bd := range blockDevices {
		if bd.Status.NodeName == nodeName {
			bdsForUsage[bd.Name] = bd
		}
	}

	return bdsForUsage
}

func checkIfLVGBelongsToNode(lvg *v1alpha1.LVMVolumeGroup, nodeName string) bool {
	return lvg.Spec.Local.NodeName == nodeName
}

func extractPathsFromBlockDevices(targetDevices []string, blockDevices map[string]v1alpha1.BlockDevice) []string {
	var paths []string
	if len(targetDevices) > 0 {
		paths = make([]string, 0, len(targetDevices))
		for _, bdName := range targetDevices {
			bd := blockDevices[bdName]
			paths = append(paths, bd.Status.Path)
		}
	} else {
		paths = make([]string, 0, len(blockDevices))
		for _, bd := range blockDevices {
			paths = append(paths, bd.Status.Path)
		}
	}

	return paths
}

// groupDeviceSize is the size of the block devices of the PVs the Volume Group
// has on the node, as the create counts them: by the size of the device rather
// than of the PV. A device is measured by the BlockDevice the selector picks
// for it, or else by its size in status.nodes[].devices; a PV the agent knows
// no device of counts by its own size. Loop devices are the file devices of
// the group and are left to the caller, which counts them by spec.fileDevices,
// unless a selected BlockDevice stands for one.
func (r *Reconciler) groupDeviceSize(lvg *v1alpha1.LVMVolumeGroup, vg internal.VGData, pvs []internal.PVData, blockDevices map[string]v1alpha1.BlockDevice) int64 {
	selected := make(map[string]int64, len(blockDevices))
	for _, bd := range blockDevices {
		selected[bd.Status.Path] = bd.Status.Size.Value()
	}
	known := make(map[string]int64)
	for _, n := range lvg.Status.Nodes {
		if n.Name != r.cfg.NodeName {
			continue
		}
		for _, d := range n.Devices {
			known[d.Path] = d.DevSize.Value()
		}
	}
	var size int64
	for _, pv := range pvs {
		if pv.VGName != vg.VGName || (vg.VGUUID != "" && pv.VGUuid != "" && pv.VGUuid != vg.VGUUID) {
			continue
		}
		if device, found := selected[pv.PVName]; found {
			size += device
			continue
		}
		if device, found := known[pv.PVName]; found && device > 0 {
			size += device
			continue
		}
		if strings.HasPrefix(pv.PVName, utils.LoopDevicePathPrefix) {
			continue
		}
		size += pv.PVSize.Value()
	}
	return size
}

func countVGSizeByBlockDevices(blockDevices map[string]v1alpha1.BlockDevice) resource.Quantity {
	var totalVGSize int64
	for _, bd := range blockDevices {
		totalVGSize += bd.Status.Size.Value()
	}
	return *resource.NewQuantity(totalVGSize, resource.BinarySI)
}

func classifyVGCreateFailure(err error, vgName, nodeName string) (string, string) {
	if strings.Contains(err.Error(), fmt.Sprintf("/dev/%s: already exists in filesystem", vgName)) {
		return internal.ReasonVGNameTakenOnNode, fmt.Sprintf(
			"/dev/%[1]s exists on node %[2]s but LVM sees no volume group %[1]s: it is left from a volume group removed by hand. Check it with \"ls -l /dev/%[1]s\" and \"vgs %[1]s\"; if every entry is a dangling link, remove it with \"rm -r /dev/%[1]s\". The LVMVolumeGroup is created on the next reconcile.",
			vgName, nodeName)
	}
	return "VGCreationFailed", fmt.Sprintf("unable to create VG, err: %s", err.Error())
}
