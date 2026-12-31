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

package llv_extender

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const ReconcilerName = "lvm-logical-volume-extender-controller"

type Reconciler struct {
	cl        client.Client
	log       logger.Logger
	lvgCl     *repository.LVGClient
	llvCl     *repository.LLVClient
	metrics   *monitoring.Metrics
	sdsCache  *cache.Cache
	cfg       ReconcilerConfig
	commands  utils.Commands
	thinPools *thinpoolalloc.Locks
}

type ReconcilerConfig struct {
	PoolFigures             func() thinpoolusage.Pass
	NodeName                string
	VolumeGroupScanInterval time.Duration
	ThinPools               *thinpoolalloc.Locks
}

func NewReconciler(
	cl client.Client,
	apiReader client.Reader,
	log logger.Logger,
	metrics *monitoring.Metrics,
	sdsCache *cache.Cache,
	commands utils.Commands,
	recorder conditions.EventRecorder,
	cfg ReconcilerConfig,
) controller.Reconciler[*v1alpha1.LVMVolumeGroup] {
	if cfg.ThinPools == nil {
		panic("llv_extender: ReconcilerConfig.ThinPools must be the thin pool locks shared by the agent")
	}
	if cfg.PoolFigures == nil {
		panic("llv_extender: ReconcilerConfig.PoolFigures must be the thin pool measurements of the agent")
	}
	return &Reconciler{
		cl:  cl,
		log: log.Named(ReconcilerName),
		lvgCl: repository.NewLVGClient(
			cl,
			apiReader,
			log,
			metrics,
			cfg.NodeName,
			ReconcilerName,
			recorder,
		),
		llvCl:     repository.NewLLVClient(cl, apiReader, log, recorder),
		metrics:   metrics,
		sdsCache:  sdsCache,
		cfg:       cfg,
		commands:  commands,
		thinPools: cfg.ThinPools,
	}
}

// Name implements controller.Reconciler.
func (r *Reconciler) Name() string {
	return ReconcilerName
}

// MaxConcurrentReconciles implements controller.Reconciler.
func (r *Reconciler) MaxConcurrentReconciles() int {
	return 1
}

// ShouldReconcileUpdate implements controller.Reconciler.
func (r *Reconciler) ShouldReconcileUpdate(_ *v1alpha1.LVMVolumeGroup, objectNew *v1alpha1.LVMVolumeGroup) bool {
	return objectNew.Spec.Local.NodeName == r.cfg.NodeName
}

// ShouldReconcileCreate implements controller.Reconciler.
func (r *Reconciler) ShouldReconcileCreate(obj *v1alpha1.LVMVolumeGroup) bool {
	return obj.Spec.Local.NodeName == r.cfg.NodeName
}

// Reconcile implements controller.Reconciler.
func (r *Reconciler) Reconcile(
	ctx context.Context,
	req controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup],
) (controller.Result, error) {
	log := r.log

	lvg := req.Object

	if !r.shouldLLVExtenderReconcileEvent(lvg) {
		log.Info(fmt.Sprintf("no need to reconcile a request for the LVMVolumeGroup %s", lvg.Name))
		return controller.Result{}, nil
	}

	shouldRequeue := r.ReconcileLVMLogicalVolumeExtension(ctx, lvg)
	if shouldRequeue {
		log.Warn(fmt.Sprintf("reconciler needs a retry for the LVMVolumeGroup %s. Retry in %s", lvg.Name, r.cfg.VolumeGroupScanInterval.String()))
		return controller.Result{
			RequeueAfter: r.cfg.VolumeGroupScanInterval,
		}, nil
	}

	log.Info(fmt.Sprintf("successfully reconciled LVMLogicalVolumes for the LVMVolumeGroup %s", lvg.Name))
	return controller.Result{}, nil
}

func (r *Reconciler) shouldLLVExtenderReconcileEvent(newLVG *v1alpha1.LVMVolumeGroup) bool {
	log := r.log

	// for new LVMVolumeGroups
	if reflect.DeepEqual(newLVG.Status, v1alpha1.LVMVolumeGroupStatus{}) {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s should not be reconciled as its Status is not initialized yet", newLVG.Name))
		return false
	}

	if newLVG.Status.Phase != internal.PhaseReady {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s should not be reconciled as its Status.Phase is not Ready", newLVG.Name))
		return false
	}

	if newLVG.Status.ExtentSize.Value() == 0 {
		log.Debug(fmt.Sprintf("the LVMVolumeGroup %s should not be reconciled as its ExtentSize is not populated yet", newLVG.Name))
		return false
	}

	return true
}

func (r *Reconciler) ReconcileLVMLogicalVolumeExtension(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
) bool {
	log := r.log

	// Returning the tag changes the conditions of lvg, which starts another pass.
	if vgs, _ := r.sdsCache.GetVGs(); utils.VGTakenBack(lvg, vgs) {
		log.Warn(fmt.Sprintf("the LVMLogicalVolumes of the LVMVolumeGroup %s are not extended: %s", lvg.Name, utils.VGTakenBackMessage(lvg)))
		return false
	}

	log.Debug(fmt.Sprintf("tries to get LLV resources with percent size for the LVMVolumeGroup %s", lvg.Name))
	llvs, err := r.getAllLLVsWithPercentSize(ctx, lvg.Name)
	if err != nil {
		r.log.Error("unable to get LLV resources", logger.Err(err))
		return true
	}
	log.Debug(fmt.Sprintf("successfully got LLV resources for the LVMVolumeGroup %s", lvg.Name))

	if len(llvs) == 0 {
		log.Info(fmt.Sprintf("no LVMLogicalVolumes with percent size were found for the LVMVolumeGroup %s", lvg.Name))
		return false
	}

	// The cache does not have the outcome of an unfinished change yet.
	if err := utils.LVMChangePending(lvg.Spec.ActualVGNameOnTheNode); err != nil {
		log.Warn(fmt.Sprintf("the LVMLogicalVolumes of the LVMVolumeGroup %s are not extended yet: %s", lvg.Name, err))
		return true
	}

	shouldRetry := false
	for _, llv := range llvs {
		log.Info(fmt.Sprintf("starts to reconcile the LVMLogicalVolume %s", llv.Name))
		mismatch, err := r.llvCl.LocationMismatch(ctx, &llv, lvg)
		if err != nil {
			log.Error(fmt.Sprintf("the LVMLogicalVolume %s cannot be extended", llv.Name), logger.Err(err))
			shouldRetry = true
			continue
		}
		if mismatch != "" {
			log.Warn(fmt.Sprintf("the LVMLogicalVolume %s is not extended: %s", llv.Name, mismatch))
			if err := r.llvCl.UpdatePhaseIfNeeded(ctx, &llv, v1alpha1.PhaseFailed, mismatch); err != nil {
				log.Error(fmt.Sprintf("unable to update the LVMLogicalVolume %s", llv.Name), logger.Err(err))
				shouldRetry = true
			}
			continue
		}
		llvRequestedSize, err := utils.GetLLVRequestedSize(&llv, lvg)
		if err != nil {
			log.Error(fmt.Sprintf("unable to get requested size of the LVMLogicalVolume %s", llv.Name), logger.Err(err))
			shouldRetry = true
			continue
		}
		log.Debug(fmt.Sprintf("successfully got the requested size of the LVMLogicalVolume %s, size: %s", llv.Name, llvRequestedSize.String()))

		lv := r.sdsCache.FindLV(lvg.Spec.ActualVGNameOnTheNode, llv.Spec.ActualLVNameOnTheNode)
		if lv == nil {
			log.Warn(fmt.Sprintf("LV %s of the LVMLogicalVolume %s not found in cache, will retry", llv.Spec.ActualLVNameOnTheNode, llv.Name))
			shouldRetry = true
			continue
		}
		// The volume of a snapshot under the name of the LVMLogicalVolume is
		// not its volume: it is neither published as Created nor extended.
		// The main reconciler fails such an LVMLogicalVolume, which does not
		// keep it from being selected here.
		if utils.HasSnapshotTag(lv.Data.LvTags) {
			log.Warn(fmt.Sprintf("the LV %s/%s carries a tag of the volume of an LVMLogicalVolumeSnapshot and is not the volume of the LVMLogicalVolume %s; it is left as it is", lvg.Spec.ActualVGNameOnTheNode, llv.Spec.ActualLVNameOnTheNode, llv.Name))
			continue
		}

		// The reconciler of the LVMLogicalVolumes reports a Logical Volume that is
		// not the volume's own; this one must neither touch it nor replace the
		// Failed phase.
		ownership, err := r.llvCl.LVOwnership(ctx, &llv, &lv.Data)
		if err != nil {
			log.Error(fmt.Sprintf("the LVMLogicalVolume %s cannot be extended", llv.Name), logger.Err(err))
			shouldRetry = true
			continue
		}
		if !ownership.Own || !utils.LVMatchesLLV(&llv, &lv.Data) {
			log.Warn(fmt.Sprintf("the LVMLogicalVolume %s is not extended: LV %s of VG %s is not its own or does not match it. %s", llv.Name, llv.Spec.ActualLVNameOnTheNode, lvg.Spec.ActualVGNameOnTheNode, ownership.Reason))
			continue
		}

		if !ownership.Tagged() {
			log.Info(fmt.Sprintf("the LVMLogicalVolume %s is not extended yet: LV %s of VG %s has not been tagged", llv.Name, llv.Spec.ActualLVNameOnTheNode, lvg.Spec.ActualVGNameOnTheNode))
			shouldRetry = true
			continue
		}

		// Every LLV here has a percent size (that is what this reconciler
		// selects), so the alignment must floor: a "100%FREE" volume already
		// owns every free extent, and rounding its request up past the
		// unaligned VG size would send it into the extension below, where
		// there is nothing left to extend into.
		alignedRequestedSize, err := utils.AlignRequestedSizeToExtent(llv.Spec.Size, llvRequestedSize, lvg.Status.ExtentSize)
		if err != nil {
			log.Error(fmt.Sprintf("unable to align size for LVMLogicalVolume %s", llv.Name), logger.Err(err))
			shouldRetry = true
			continue
		}

		if lv.Data.LVSize.Value() >= alignedRequestedSize.Value() {
			log.Info(fmt.Sprintf("the LVMLogicalVolume %s should not be extended (actual %s >= aligned requested %s)", llv.Name, lv.Data.LVSize.String(), alignedRequestedSize.String()))
			// The volume is the size it asked for, so whatever an earlier pass
			// concluded about it no longer holds. A "not enough space" verdict
			// below is computed from the group's free space, which lags behind
			// the LV the agent has just created: for a moment the LV is full
			// size while the group still reports free extents, and the request
			// resolved against that stale free space asks for more than exists.
			// The phase written then is permanent - no later pass reaches the
			// extension that would clear it - and the volume stays Failed for
			// good, with a consumer (sds-elastic waits for every OSD volume)
			// blocked behind a volume that is in fact correct.
			if llv.Status == nil || llv.Status.Phase != v1alpha1.PhaseCreated || llv.Status.Reason != "" {
				if err := r.llvCl.UpdatePhaseToCreatedIfNeeded(ctx, &llv, lvg, lv.Data.LVSize, lv.Data.VGUuid); err != nil {
					log.Error(fmt.Sprintf("unable to clear the stale phase of the LVMLogicalVolume %s", llv.Name), logger.Err(err))
					shouldRetry = true
				}
			}
			continue
		}

		// A thin pool the agent published not ready refuses lvextend; the
		// volume waits for it, saying why, as in the extension of the main
		// reconciler: the phase stays what it was - the volume exists, only
		// its growth waits - and the lock of the pool is not taken. A volume
		// without a status yet, created over an LV that exists, gets Pending,
		// the phase the main reconciler gives it before it gets here.
		if reason := utils.ThinPoolNotReadyReason(&llv, lvg); reason != "" {
			phase := v1alpha1.PhasePending
			if llv.Status != nil {
				phase = llv.Status.Phase
			}
			log.Warn(fmt.Sprintf("the extension of the LVMLogicalVolume %s waits: %s", llv.Name, reason))
			if err := r.llvCl.UpdatePhaseIfNeeded(ctx, &llv, phase, reason); err != nil {
				log.Error(fmt.Sprintf("unable to update the LVMLogicalVolume %s", llv.Name), logger.Err(err))
			}
			shouldRetry = true
			continue
		}

		if failure, err := r.extendLV(ctx, lvg, &llv, lv.Data.LVSize, alignedRequestedSize); failure != "" || err != nil {
			if failure != "" {
				if err := r.llvCl.UpdatePhaseIfNeeded(ctx, &llv, v1alpha1.PhaseFailed, failure); err != nil {
					log.Error(fmt.Sprintf("unable to update the LVMLogicalVolume %s", llv.Name), logger.Err(err))
				}
			}
			// Retry: the numbers this verdict rests on - the group's free space
			// and the cached LV - are both refreshed out of band, so the same
			// volume can well fit on the next pass. Without a retry the failure
			// waits for an unrelated event to disturb the group.
			shouldRetry = true
			continue
		}
		log.Info(fmt.Sprintf("the LVMLogicalVolume %s has been successfully extended", llv.Name))

		lvData, getLVCmd, _, getLVErr := r.commands.GetLV(ctx, lvg.Spec.ActualVGNameOnTheNode, llv.Spec.ActualLVNameOnTheNode)
		log.Debug(fmt.Sprintf("ran cmd: %s", getLVCmd))
		if getLVErr != nil {
			log.Error(fmt.Sprintf("unable to get LV %s info from LVM after extension, will retry", llv.Spec.ActualLVNameOnTheNode), logger.Err(getLVErr))
			shouldRetry = true
			continue
		}
		lv = &cache.LVData{Data: lvData, Exist: true}
		if lv.Data.LVSize.Value() < alignedRequestedSize.Value() {
			log.Warn(fmt.Sprintf("LV %s of the LVMLogicalVolume %s was extended but LVM reports size %s, expected at least %s, will retry", lv.Data.LVName, llv.Name, lv.Data.LVSize.String(), alignedRequestedSize.String()))
			shouldRetry = true
			continue
		}
		log.Debug(fmt.Sprintf("LV %s of the LVMLogicalVolume %s has actual size %s matching aligned request", lv.Data.LVName, llv.Name, lv.Data.LVSize.String()))

		if err := r.llvCl.UpdatePhaseToCreatedIfNeeded(ctx, &llv, lvg, lv.Data.LVSize, lv.Data.VGUuid); err != nil {
			shouldRetry = true
			continue
		}
	}
	return shouldRetry
}

func (r *Reconciler) extendLV(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	llv *v1alpha1.LVMLogicalVolume,
	lvSize, size resource.Quantity,
) (string, error) {
	log := r.log

	if llv.Spec.Type == internal.Thin && llv.Spec.Thin != nil {
		unlock, err := r.thinPools.Lock(ctx, lvg.Spec.ActualVGNameOnTheNode, llv.Spec.Thin.PoolName)
		if errors.Is(err, thinpoolalloc.ErrBusy) {
			log.Info(fmt.Sprintf("the LV %s of the LVMLogicalVolume %s waits: thin pool %s has an operation in progress", llv.Spec.ActualLVNameOnTheNode, llv.Name, llv.Spec.Thin.PoolName))
			return "", err
		}
		if err != nil {
			log.Error(fmt.Sprintf("unable to extend the LV %s of the LVMLogicalVolume %s", llv.Spec.ActualLVNameOnTheNode, llv.Name), logger.Err(err))
			return "", err
		}
		defer unlock()

		pass := r.cfg.PoolFigures()
		listed, err := thinpoolalloc.CheckSpaceAndList(ctx, log, r.commands, lvg, llv.Spec.Thin.PoolName, llv.Spec.ActualLVNameOnTheNode, "", size, thinpoolalloc.MeasuredCharge(pass), r.thinPools)
		if errors.Is(err, thinpoolalloc.ErrNotEnoughSpace) {
			log.Error(fmt.Sprintf("unable to extend the LV %s of the LVMLogicalVolume %s to %s", llv.Spec.ActualLVNameOnTheNode, llv.Name, size.String()), logger.Err(err))
			return fmt.Sprintf("unable to extend LV, err: %s", err.Error()), nil
		}
		if err != nil {
			log.Error(fmt.Sprintf("unable to extend the LV %s of the LVMLogicalVolume %s", llv.Spec.ActualLVNameOnTheNode, llv.Name), logger.Err(err))
			return "", err
		}
		// The cache may lag behind LVM: the volume lvs has just listed under
		// the lock, the one the space was counted on, is the one lvextend
		// would grow.
		for _, lv := range listed {
			if lv.VGName == lvg.Spec.ActualVGNameOnTheNode && lv.LVName == llv.Spec.ActualLVNameOnTheNode && utils.HasSnapshotTag(lv.LvTags) {
				failure := fmt.Sprintf("the LV %s/%s carries a tag of the volume of an LVMLogicalVolumeSnapshot (%s or %s): it is the volume of a snapshot, not of this LVMLogicalVolume, and the agent leaves it as it is", lv.VGName, lv.LVName, v1alpha1.LLVSNameTag, v1alpha1.LLVSUIDTag)
				log.Error(fmt.Sprintf("unable to extend the LV %s of the LVMLogicalVolume %s", llv.Spec.ActualLVNameOnTheNode, llv.Name), logger.Err(errors.New(failure)))
				return failure, nil
			}
		}
	} else {
		extendingSize := size.Value() - lvSize.Value()
		freeSpace := utils.GetFreeLVGSpaceForLLV(lvg, llv)
		if extendingSize > freeSpace.Value() {
			err := errors.New("not enough space")
			log.Error(fmt.Sprintf("unable to extend the LV %s of the LVMLogicalVolume %s by %s, free space: %s", llv.Spec.ActualLVNameOnTheNode, llv.Name, resource.NewQuantity(extendingSize, resource.BinarySI).String(), freeSpace.String()), logger.Err(err))
			return fmt.Sprintf("unable to extend LV, err: %s", err.Error()), nil
		}
	}

	// The cache is as old as the last scan.
	fresh, cmd, _, err := r.commands.GetLV(ctx, lvg.Spec.ActualVGNameOnTheNode, llv.Spec.ActualLVNameOnTheNode)
	log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
	if err != nil {
		log.Error(fmt.Sprintf("unable to read the LV %s of the LVMLogicalVolume %s before extending it", llv.Spec.ActualLVNameOnTheNode, llv.Name), logger.Err(err))
		return "", err
	}
	ownership, err := r.llvCl.LVOwnership(ctx, llv, &fresh)
	if err != nil {
		return "", err
	}
	if !ownership.Own {
		return ownership.Reason, nil
	}
	if !ownership.Tagged() {
		return "", fmt.Errorf("LV %s of VG %s has lost its tag %s", llv.Spec.ActualLVNameOnTheNode, lvg.Spec.ActualVGNameOnTheNode, utils.LLVTag(llv.Name))
	}

	log.Info(fmt.Sprintf("the LVMLogicalVolume %s should be extended from %s to %s size", llv.Name, lvSize.String(), size.String()))
	if err := r.llvCl.UpdatePhaseIfNeeded(ctx, llv, v1alpha1.PhaseResizing, ""); err != nil {
		log.Error(fmt.Sprintf("unable to update the LVMLogicalVolume %s", llv.Name), logger.Err(err))
		return "", err
	}

	cmd, err = r.commands.ExtendLV(size.Value(), lvg.Spec.ActualVGNameOnTheNode, llv.Spec.ActualLVNameOnTheNode)
	if err != nil {
		log.Error(fmt.Sprintf("unable to extend LV %s of the LVMLogicalVolume %s, cmd: %s", llv.Spec.ActualLVNameOnTheNode, llv.Name, cmd), logger.Err(err))
		if errors.Is(err, utils.ErrLVMChangePending) {
			return "", err
		}
		return fmt.Sprintf("unable to extend LV, err: %s", err.Error()), nil
	}

	return "", nil
}

func (r *Reconciler) getAllLLVsWithPercentSize(ctx context.Context, lvgName string) ([]v1alpha1.LVMLogicalVolume, error) {
	llvList := &v1alpha1.LVMLogicalVolumeList{}
	err := r.cl.List(ctx, llvList)
	if err != nil {
		return nil, err
	}

	result := make([]v1alpha1.LVMLogicalVolume, 0, len(llvList.Items))
	for _, llv := range llvList.Items {
		// Only the main reconciler can verify a new clone's origin_uuid.
		if llv.Spec.Source != nil && !utils.WasLLVCreated(&llv) {
			continue
		}
		if llv.Spec.LVMVolumeGroupName == lvgName && utils.IsPercentSize(llv.Spec.Size) {
			result = append(result, llv)
		}
	}

	return result, nil
}
