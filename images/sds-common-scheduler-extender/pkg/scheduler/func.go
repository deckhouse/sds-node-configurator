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

package scheduler

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/stretchr/testify/assert/yaml"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/modulev2"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

const (
	annotationBetaStorageProvisioner = "volume.beta.kubernetes.io/storage-provisioner"
	annotationStorageProvisioner     = "volume.kubernetes.io/storage-provisioner"

	// IndexFieldLVGNodeName is the field indexer key for LVG -> node mapping.
	IndexFieldLVGNodeName = "status.nodes.name"

	// IndexFieldLLVLVGName is the field indexer key for LLV -> LVG name mapping.
	IndexFieldLLVLVGName = "spec.lvmVolumeGroupName"
)

// PVCRequest is a request for a PVC
type PVCRequest struct {
	DeviceType    string
	RequestedSize int64
	// ExistingOn has the nodes on which kube-scheduler binds the PVC to an existing
	// PersistentVolume instead of having a new one created, see findExistingVolumes.
	ExistingOn map[string]bool
}

// sizeOn returns the space the PVC needs on the node.
func (r PVCRequest) sizeOn(nodeName string) int64 {
	if r.ExistingOn[nodeName] {
		return 0
	}
	return r.RequestedSize
}

// SCLVMVolumeGroup represents an LVG reference from a StorageClass parameter.
type SCLVMVolumeGroup struct {
	Name string `yaml:"name"`
	Thin struct {
		PoolName string `yaml:"poolName"`
	} `yaml:"thin"`
}

// SCLVMVolumeGroups is a list of SCLVMVolumeGroup.
type SCLVMVolumeGroups []SCLVMVolumeGroup

// LVGSpaceInfo contains information about available space in LVG
type LVGSpaceInfo struct {
	AvailableSpace int64 // available space considering reservations
	TotalSize      int64 // total LVG size
}

// --- LVG readiness check ---

// isLVGSchedulable checks whether an LVG is eligible for scheduling.
// Returns (true, "") if schedulable, or (false, reason) if not.
// Extend this function to add new readiness conditions (e.g. Unschedulable field).
func isLVGSchedulable(lvg *snc.LVMVolumeGroup) (bool, string) {
	if lvg.Status.Phase != snc.PhaseReady {
		return false, fmt.Sprintf("LVG %s is not ready (phase: %s)", lvg.Name, lvg.Status.Phase)
	}
	// Future: check lvg.Status.Unschedulable, etc.
	return true, ""
}

// --- Available space helpers (combine informer cache + reservation cache) ---

// getAvailableSpace computes available space for a new volume.
func getAvailableSpace(ctx context.Context, cl client.Client, reservationCache *cache.Cache, key cache.StoragePoolKey, ownReservationIDs ...string) (LVGSpaceInfo, error) {
	return getAvailableSpaceForVolume(ctx, cl, reservationCache, poolCheck{key: key}, ownReservationIDs...)
}

// poolCheck distinguishes a new volume or replica from one that already uses the pool.
type poolCheck struct {
	key            cache.StoragePoolKey
	existingVolume bool
}

// getAvailableSpaceForVolume computes available space for a storage pool using
// min(llvBased, vgFreeBased) - reserved.
//
// ownReservationIDs are the reservations of the volumes being checked, none if the request has
// none: they are left out of reserved, because the request is about to replace them. Counting them
// would subtract a volume's own size twice, once as a reservation and once as the request.
//
// The LLV-based value (totalCapacity - sumAllLLV - unaccountedSpace) reacts
// immediately when new LLV CRs appear, avoiding the VGFree staleness race.
// VGFree serves as a safety net before calibration and when manual LVs are
// created after the last calibration.
func getAvailableSpaceForVolume(
	ctx context.Context,
	cl client.Client,
	reservationCache *cache.Cache,
	check poolCheck,
	ownReservationIDs ...string,
) (LVGSpaceInfo, error) {
	key := check.key
	lvg := &snc.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: key.LVGName}, lvg); err != nil {
		return LVGSpaceInfo{}, fmt.Errorf("unable to get LVG %s: %w", key.LVGName, err)
	}

	if ok, reason := isLVGSchedulable(lvg); !ok {
		return LVGSpaceInfo{}, fmt.Errorf("%s", reason)
	}

	var totalCapacity int64
	var reportedFree int64

	if key.ThinPoolName == "" {
		totalCapacity = lvg.Status.VGSize.Value()
		reportedFree = lvg.Status.VGFree.Value()
	} else {
		tp := findMatchedThinPool(lvg.Status.ThinPools, key.ThinPoolName)
		if tp == nil {
			return LVGSpaceInfo{}, fmt.Errorf("thin pool %s not found in LVG %s", key.ThinPoolName, key.LVGName)
		}
		// A pool the agent could not read keeps the figures it last wrote, which no longer
		// describe it, and a volume placed in it may not be creatable: the pool is offered to
		// no one, Pods and the replicas of sds-replicated-volume alike.
		if !tp.Ready {
			return LVGSpaceInfo{}, fmt.Errorf("thin pool %s in LVMVolumeGroup %s is not ready: %s", key.ThinPoolName, key.LVGName, tp.Message)
		}
		if !check.existingVolume && tp.MetadataVerdict == snc.ThinPoolMetadataVerdictCriticalNotExtendable {
			nodeName := lvg.Spec.Local.NodeName
			if len(lvg.Status.Nodes) > 0 {
				nodeName = lvg.Status.Nodes[0].Name
			}
			return LVGSpaceInfo{}, fmt.Errorf("thin pool %s in LVMVolumeGroup %s on node %s has metadata verdict %s; free metadata space or resolve the cause preventing metadata extension",
				key.ThinPoolName, key.LVGName, nodeName, tp.MetadataVerdict)
		}
		totalCapacity = tp.AllocatedSize.Value() + tp.AvailableSpace.Value()
		reportedFree = tp.AvailableSpace.Value()
	}

	sumAll, err := sumLLVSpace(ctx, cl, key, false, totalCapacity)
	if err != nil {
		return LVGSpaceInfo{}, fmt.Errorf("unable to compute LLV space for pool %s: %w", key, err)
	}

	unaccounted := reservationCache.GetUnaccountedSpace(key)
	reserved := reservationCache.GetReservedSpaceExcept(key, ownReservationIDs...)

	llvBased := totalCapacity - sumAll - unaccounted
	baseFree := llvBased
	if reportedFree < baseFree {
		baseFree = reportedFree
	}

	available := baseFree - reserved

	return LVGSpaceInfo{
		AvailableSpace: available,
		TotalSize:      totalCapacity,
	}, nil
}

// poolClaim is the space a PVC of the Pod asks of a pool on a node.
type poolClaim struct {
	pvc            string
	key            cache.StoragePoolKey
	size           int64
	existingVolume bool
	// sourceInAnotherNamespace is a claim of a PVC whose data source lies in another
	// namespace: the reasons on its pool do not describe the pool (see checkPodClaims).
	sourceInAnotherNamespace bool
}

// storagePoolKeyFromSCLVG creates a StoragePoolKey from an SCLVMVolumeGroup and device type.
func storagePoolKeyFromSCLVG(scLVG SCLVMVolumeGroup, deviceType string) cache.StoragePoolKey {
	key := cache.StoragePoolKey{LVGName: scLVG.Name}
	if deviceType == consts.Thin {
		key.ThinPoolName = scLVG.Thin.PoolName
	}
	return key
}

// getLVGsOnNode returns all LVMVolumeGroups on a node using the field indexer.
func getLVGsOnNode(ctx context.Context, cl client.Client, nodeName string) ([]snc.LVMVolumeGroup, error) {
	var lvgList snc.LVMVolumeGroupList
	if err := cl.List(ctx, &lvgList, client.MatchingFields{IndexFieldLVGNodeName: nodeName}); err != nil {
		return nil, fmt.Errorf("unable to list LVGs for node %s: %w", nodeName, err)
	}
	return lvgList.Items, nil
}

// --- LLV space computation ---

// sumLLVSpace sums the space taken by all LLVs on the given storage pool.
// If onlyOnDisk is true, only LLVs whose space is reflected on disk are included:
// phase == Created OR status.actualSize > 0 (e.g. Failed LLVs that were already
// provisioned). This prevents double-counting of on-disk LLVs that are not in
// Created phase (their space is already captured by reportedFree / availableSpace).
// For thick pools (key.ThinPoolName == ""), only LLVs without a thin spec are counted.
// For thin pools, only LLVs matching the thin pool name are counted.
//
// poolCapacity is the pool's total size and is what a percentage spec.size is
// resolved against; pass 0 when it is unknown, and percent-sized volumes that
// are not yet on disk then contribute nothing rather than breaking the sum.
func sumLLVSpace(ctx context.Context, cl client.Client, key cache.StoragePoolKey, onlyOnDisk bool, poolCapacity int64) (int64, error) {
	var llvList snc.LVMLogicalVolumeList
	if err := cl.List(ctx, &llvList, client.MatchingFields{IndexFieldLLVLVGName: key.LVGName}); err != nil {
		return 0, fmt.Errorf("unable to list LLVs for LVG %s: %w", key.LVGName, err)
	}

	var total int64
	for i := range llvList.Items {
		llv := &llvList.Items[i]

		if key.ThinPoolName == "" {
			if llv.Spec.Thin != nil {
				continue
			}
		} else {
			if llv.Spec.Thin == nil || llv.Spec.Thin.PoolName != key.ThinPoolName {
				continue
			}
		}

		if onlyOnDisk {
			if llv.Status == nil {
				continue
			}
			if llv.Status.Phase != snc.PhaseCreated && llv.Status.ActualSize.IsZero() {
				continue
			}
		}

		size, err := llvRequestedSpace(llv, poolCapacity)
		if err != nil {
			return 0, err
		}
		total += size
	}
	return total, nil
}

// llvRequestedSpace returns the space one LVMLogicalVolume asks of the pool.
//
// spec.size is the source in both of sumLLVSpace's modes, unchanged: the
// on-disk mode uses status.actualSize only to decide whether a volume counts,
// never as the amount.
//
// A percentage is resolved against the pool capacity rather than parsed as a
// quantity. sds-elastic asks for "100%FREE" to hand a whole VG to one OSD, and
// ParseQuantity on that returns an error which used to abort the accounting of
// the whole pool — on every reconcile, so the pool was never calibrated. A zero
// capacity means the caller does not know it; such a volume then contributes
// nothing, which keeps the sum usable instead of failing it outright.
func llvRequestedSpace(llv *snc.LVMLogicalVolume, poolCapacity int64) (int64, error) {
	if percent, ok := parsePercentSize(llv.Spec.Size); ok {
		if poolCapacity <= 0 {
			return 0, nil
		}
		return poolCapacity * percent / 100, nil
	}

	size, err := resource.ParseQuantity(llv.Spec.Size)
	if err != nil {
		return 0, fmt.Errorf("unable to parse LLV %s spec.size %q: %w", llv.Name, llv.Spec.Size, err)
	}
	return size.Value(), nil
}

// parsePercentSize recognises the percentage spellings the LVMLogicalVolume API
// accepts — "50%", "100%FREE", "100%VG" — and returns the percentage.
func parsePercentSize(size string) (int64, bool) {
	idx := strings.Index(size, "%")
	if idx <= 0 {
		return 0, false
	}
	percent, err := strconv.ParseInt(size[:idx], 10, 64)
	if err != nil || percent < 0 {
		return 0, false
	}
	return percent, true
}

// --- Unaccounted space calibration ---

// CalibratePoolUnaccountedSpace computes the space occupied by non-LLV volumes
// on the given storage pool and stores it in the cache. Uses on-disk LLVs
// (Created phase OR actualSize > 0) whose sizes are reflected in
// VGFree/AvailableSpace for calibration.
func CalibratePoolUnaccountedSpace(
	ctx context.Context,
	cl client.Client,
	schedulerCache *cache.Cache,
	lvg *snc.LVMVolumeGroup,
	key cache.StoragePoolKey,
) error {
	var totalCapacity int64
	var reportedFree int64

	if key.ThinPoolName == "" {
		totalCapacity = lvg.Status.VGSize.Value()
		reportedFree = lvg.Status.VGFree.Value()
	} else {
		tp := findMatchedThinPool(lvg.Status.ThinPools, key.ThinPoolName)
		if tp == nil {
			return fmt.Errorf("thin pool %s not found in LVG %s", key.ThinPoolName, key.LVGName)
		}
		totalCapacity = tp.AllocatedSize.Value() + tp.AvailableSpace.Value()
		reportedFree = tp.AvailableSpace.Value()
	}

	// The capacity is resolved first because a percent-sized volume is a share
	// of it: summing before it is known would count such a volume as nothing
	// and blame its space on non-LLV volumes.
	sumOnDisk, err := sumLLVSpace(ctx, cl, key, true, totalCapacity)
	if err != nil {
		return fmt.Errorf("unable to compute on-disk LLV space for pool %s: %w", key, err)
	}

	unaccounted := totalCapacity - sumOnDisk - reportedFree
	if unaccounted < 0 {
		unaccounted = 0
	}

	schedulerCache.SetUnaccountedSpace(key, unaccounted)
	return nil
}

// CalibrateAllPoolsForLVG calibrates unaccounted space for the thick pool
// and all thin pools of the given LVG.
func CalibrateAllPoolsForLVG(
	ctx context.Context,
	cl client.Client,
	schedulerCache *cache.Cache,
	lvg *snc.LVMVolumeGroup,
) error {
	thickKey := cache.StoragePoolKey{LVGName: lvg.Name}
	if err := CalibratePoolUnaccountedSpace(ctx, cl, schedulerCache, lvg, thickKey); err != nil {
		return err
	}

	for _, tp := range lvg.Status.ThinPools {
		thinKey := cache.StoragePoolKey{LVGName: lvg.Name, ThinPoolName: tp.Name}
		if err := CalibratePoolUnaccountedSpace(ctx, cl, schedulerCache, lvg, thinKey); err != nil {
			return err
		}
	}

	return nil
}

// --- Score calculation helpers ---

// getFreeSpaceLeftPercent calculates the percentage of free space left after placing the requested volume.
// A pool that cannot hold the volume gets 0, the same as a node without a pool: a negative
// percent is unbounded (a 500Gi request to a 100Gi pool with 1Gi free gives -499) and would
// outweigh the other PVCs of the pod in the average. A pool of zero size gets 0 too: converting
// the NaN of 0/0 to int64 depends on the CPU architecture.
func getFreeSpaceLeftPercent(freeSize, requestedSpace, totalSize int64) int64 {
	if totalSize <= 0 {
		return 0
	}
	leftFreeSize := freeSize - requestedSpace
	if leftFreeSize <= 0 {
		return 0
	}
	return int64(float64(leftFreeSize) / float64(totalSize) * 100)
}

// getNodeScore calculates score based on free space
func getNodeScore(freeSpace int64, divisor float64) int {
	converted := int(math.Round(math.Log2(float64(freeSpace) / divisor)))
	switch {
	case converted < 1:
		return 1
	case converted > 10:
		return 10
	default:
		return converted
	}
}

// --- PVC / StorageClass helpers (mostly unchanged) ---

// discoverProvisionerForPVC tries to detect a provisioner for the given PVC using:
// 1) PVC annotations
// 2) StorageClass referenced by the PVC
// 3) PV bound to the PVC
func discoverProvisionerForPVC(
	ctx context.Context,
	cl client.Client,
	log logger.Logger,
	pvc *corev1.PersistentVolumeClaim,
) (string, error) {
	var discoveredProvisioner string

	log.Trace(fmt.Sprintf("get pvc: %+v", pvc))
	log.Trace(fmt.Sprintf("check provisioner in pvc annotations: %+v", pvc.Annotations))

	// Get provisioner from PVC annotations
	discoveredProvisioner = pvc.Annotations[annotationStorageProvisioner]
	if discoveredProvisioner != "" {
		log.Trace(fmt.Sprintf("discovered provisioner in pvc annotations: %s", discoveredProvisioner))
		return discoveredProvisioner, nil
	}

	discoveredProvisioner = pvc.Annotations[annotationBetaStorageProvisioner]
	if discoveredProvisioner != "" {
		log.Trace(fmt.Sprintf("discovered provisioner in beta pvc annotations: %s", discoveredProvisioner))
		return discoveredProvisioner, nil
	}

	// Get provisioner from StorageClass.
	//
	// Tolerate a missing StorageClass: in Kubernetes, storageClassName is a
	// matching label between PV and PVC, not a hard reference, so PVs can
	// legitimately reference a non-existent SC (statically provisioned PVs,
	// PVs that survived their SC being deleted, SC migrations, etc.). In
	// such cases we fall through to PV-based provisioner discovery instead
	// of failing the whole scheduling request.
	if pvc.Spec.StorageClassName != nil && *pvc.Spec.StorageClassName != "" {
		log.Trace(fmt.Sprintf("can't find provisioner in pvc annotations, check in storageClass with name: %s", *pvc.Spec.StorageClassName))
		storageClass := &storagev1.StorageClass{}
		err := cl.Get(ctx, client.ObjectKey{Name: *pvc.Spec.StorageClassName}, storageClass)
		switch {
		case err == nil:
			discoveredProvisioner = storageClass.Provisioner
			log.Trace(fmt.Sprintf("discover provisioner %s in storageClass: %+v", discoveredProvisioner, storageClass))
			if discoveredProvisioner != "" {
				return discoveredProvisioner, nil
			}
		case apierrors.IsNotFound(err):
			log.Debug(fmt.Sprintf("StorageClass %s not found, falling back to PV-based provisioner discovery", *pvc.Spec.StorageClassName))
		default:
			return "", fmt.Errorf("[discoverProvisionerForPVC] error getting StorageClass %s: %v", *pvc.Spec.StorageClassName, err)
		}
	}

	// Get provisioner from PV
	if pvc.Spec.VolumeName != "" {
		log.Trace(fmt.Sprintf("can't find provisioner in pvc annotations and StorageClass, check in PV with name: %s", pvc.Spec.VolumeName))
		pv := &corev1.PersistentVolume{}
		if err := cl.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, pv); err != nil {
			return "", fmt.Errorf("[discoverProvisionerForPVC] error getting PV %s: %v", pvc.Spec.VolumeName, err)
		}

		if pv.Spec.CSI != nil {
			discoveredProvisioner = pv.Spec.CSI.Driver
		}

		log.Trace(fmt.Sprintf("discover provisioner %s in PV: %+v", discoveredProvisioner, pv))
	}

	return discoveredProvisioner, nil
}

// Get all node names from the request
func getNodeNames(inputData ExtenderArgs) ([]string, error) {
	if inputData.NodeNames != nil && len(*inputData.NodeNames) > 0 {
		return *inputData.NodeNames, nil
	}

	if inputData.Nodes != nil && len(inputData.Nodes.Items) > 0 {
		nodeNames := make([]string, 0, len(inputData.Nodes.Items))
		for _, node := range inputData.Nodes.Items {
			nodeNames = append(nodeNames, node.Name)
		}
		return nodeNames, nil
	}

	return nil, fmt.Errorf("no nodes provided")
}

// parseExtraPVCNames parses the CSV value of the PodExtraPVCsAnnotation
// annotation. Entries are trimmed and empty ones are dropped, so a malformed
// value ("a,,b", " , ") degrades to the usable names instead of an error: the
// annotation is a scheduling hint and must never fail a scheduling request.
// Input order is preserved; deduplication is the caller's job.
func parseExtraPVCNames(value string) []string {
	if value == "" {
		return nil
	}

	parts := strings.Split(value, ",")
	names := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			names = append(names, trimmed)
		}
	}

	if len(names) == 0 {
		return nil
	}
	return names
}

// podPVCNames returns the names of the PVCs relevant for scheduling this Pod:
// the ones mounted through pod.Spec.Volumes plus the ones listed in the
// PodExtraPVCsAnnotation annotation. Hotplug volumes are deliberately kept out
// of the launcher Pod's spec.volumes by KubeVirt, so the annotation is the only
// way the extender learns about them.
//
// A generic ephemeral volume counts as a mounted PVC under the name Kubernetes
// gives it, <pod name>-<volume name>. kube-scheduler does not pass the Pod past
// PreFilter until the ephemeral volume controller has created that PVC.
//
// Names are deduplicated, spec-volume order first. fromSpec marks the names that
// came from pod.Spec.Volumes: for those a missing PVC keeps failing the whole
// scheduling request (unchanged behavior), while a missing annotation-only PVC
// is skipped.
func podPVCNames(pod *corev1.Pod) (names []string, fromSpec map[string]bool) {
	fromSpec = make(map[string]bool, len(pod.Spec.Volumes))
	seen := make(map[string]struct{}, len(pod.Spec.Volumes))

	for _, volume := range pod.Spec.Volumes {
		var name string
		switch {
		case volume.PersistentVolumeClaim != nil:
			name = volume.PersistentVolumeClaim.ClaimName
		case volume.Ephemeral != nil:
			name = pod.Name + "-" + volume.Name
		default:
			continue
		}
		fromSpec[name] = true
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}

	for _, name := range parseExtraPVCNames(pod.Annotations[consts.PodExtraPVCsAnnotation]) {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}

	return names, fromSpec
}

// Get all PVCs from the Pod which are managed by our modules.
//
// The second return value marks the PVCs that came only from the
// PodExtraPVCsAnnotation annotation. Their origin has to survive this function:
// past it, any resolution error (a missing lvm-type parameter, a deleted RSC/RSP,
// a PV gone from under a bound PVC) would otherwise turn the hint into a hard
// requirement and reject every node for a Pod that does not even mount the volume.
// See extractRequestedSize.
func getManagedPVCsFromPod(ctx context.Context, cl client.Client, log logger.Logger, pod *corev1.Pod, targetProvisioners []string, moduleV2 bool) (map[string]*corev1.PersistentVolumeClaim, map[string]bool, error) {
	pvcNames, fromSpec := podPVCNames(pod)
	managedPVCs := make(map[string]*corev1.PersistentVolumeClaim, len(pvcNames))
	hintOnly := make(map[string]bool, len(pvcNames))
	var newControlPlane *bool
	var missingAnnotationPVCs []string

	// Emitted from a defer so the diagnostics survive the loop's error exits: a
	// stale annotation is most worth reporting exactly when some other PVC fails
	// and the operator is debugging both at once. Repeating it on every
	// filter/prioritize call for a Pod stuck Pending is deliberate — one line per
	// call is the price of keeping typo diagnostics at the default log level.
	defer func() {
		if len(missingAnnotationPVCs) > 0 {
			log.Warn(fmt.Sprintf("PVC name(s) listed in the %s annotation do not exist and were skipped (the annotation is a scheduling hint, not a guarantee): %v", consts.PodExtraPVCsAnnotation, missingAnnotationPVCs))
		}
	}()

	for _, pvcName := range pvcNames {
		// Named here rather than at every call below: Named allocates before the level
		// is checked, and this loop runs once per PVC of the pod.
		pvcLog := log.With("PVC", pvcName)

		pvc := &corev1.PersistentVolumeClaim{}
		err := cl.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: pvcName}, pvc)
		if err != nil {
			// A PVC named only in the annotation is a hint, not a mount: it may
			// legitimately not exist yet. Skip it instead of failing the whole
			// scheduling request. A PVC from pod.Spec.Volumes keeps the previous
			// fail-the-request behavior. Names are collected and reported in a
			// single aggregated Warning (see the defer above) instead of one
			// Warning per PVC, so a stale/mistyped annotation on a Pod that gets
			// retried by kube-scheduler doesn't flood the logs at the default
			// (INFO) log level.
			if apierrors.IsNotFound(err) && !fromSpec[pvcName] {
				pvcLog.Debug(fmt.Sprintf("PVC listed in the %s annotation does not exist, skipping it", consts.PodExtraPVCsAnnotation))
				missingAnnotationPVCs = append(missingAnnotationPVCs, pvcName)
				continue
			}
			return nil, nil, fmt.Errorf("[getManagedPVCsFromPod] error getting PVC: %v", err)
		}

		discoveredProvisioner, err := discoverProvisionerForPVC(ctx, cl, pvcLog, pvc)
		if err != nil {
			return nil, nil, fmt.Errorf("[getManagedPVCsFromPod] error getting provisioner: %v", err)
		}
		pvcLog.Trace(fmt.Sprintf("discovered provisioner: %s", discoveredProvisioner))

		if !slices.Contains(targetProvisioners, discoveredProvisioner) {
			pvcLog.Debug(fmt.Sprintf("provisioner not matches targetProvisioners %+v", targetProvisioners))
			continue
		}

		if discoveredProvisioner == consts.SdsReplicatedVolumeProvisioner {
			if newControlPlane == nil {
				newControlPlane, err = getNewControlPlane(ctx, cl, pvcLog, moduleV2)
				if err != nil {
					return nil, nil, fmt.Errorf("[getManagedPVCsFromPod] error getting newControlPlane: %v", err)
				}
			}

			if !*newControlPlane {
				pvcLog.Debug("filter out PVC due to used provisioner is managed by the Linstor")
				continue
			}
		}

		pvcLog.Debug("add PVC to the managed PVCs")
		managedPVCs[pvcName] = pvc
		if !fromSpec[pvcName] {
			hintOnly[pvcName] = true
		}
	}

	return managedPVCs, hintOnly, nil
}

// getStorageClassesUsedByPVCs fetches only the StorageClasses referenced by PVCs.
//
// It is intentionally tolerant towards PVCs without a StorageClassName and towards
// references to non-existent StorageClass objects: in both cases the corresponding
// entry is just absent from the returned map. Such PVCs represent statically
// provisioned PersistentVolumes (or PVCs that survived their StorageClass being
// removed/renamed) — both are valid scenarios per the Kubernetes API contract,
// where storageClassName is a matching label rather than a hard reference to a
// StorageClass object (see https://kubernetes.io/docs/concepts/storage/persistent-volumes/#class).
//
// Callers should drop PVCs whose StorageClass is missing from the returned map
// (e.g. via dropPVCsWithMissingSC) instead of failing the whole scheduling
// request.
func getStorageClassesUsedByPVCs(ctx context.Context, cl client.Client, pvcs map[string]*corev1.PersistentVolumeClaim) (map[string]*storagev1.StorageClass, error) {
	uniqueSCNames := make(map[string]struct{}, len(pvcs))
	for _, pvc := range pvcs {
		if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName == "" {
			continue
		}
		uniqueSCNames[*pvc.Spec.StorageClassName] = struct{}{}
	}

	result := make(map[string]*storagev1.StorageClass, len(uniqueSCNames))
	for scName := range uniqueSCNames {
		sc := &storagev1.StorageClass{}
		if err := cl.Get(ctx, client.ObjectKey{Name: scName}, sc); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("unable to get StorageClass %s: %w", scName, err)
		}
		result[sc.Name] = sc
	}

	return result, nil
}

// dropPVCsWithMissingSC removes from managedPVCs all PVCs whose StorageClass is
// not present in scs (either StorageClassName is empty/nil or the SC object does
// not exist in the cluster). It returns the list of dropped PVCs so the caller
// can log them and emit additional diagnostics (e.g. for Pending PVCs whose
// volume can never be provisioned without an existing StorageClass).
//
// Removing such PVCs (instead of failing the whole pod-scheduling request) is the
// behavior consistent with the upstream kube-scheduler VolumeBinding plugin:
// for bound PVCs it relies on the PV's nodeAffinity and never consults the
// StorageClass, so a PV referencing a missing StorageClass schedules normally.
func dropPVCsWithMissingSC(
	managedPVCs map[string]*corev1.PersistentVolumeClaim,
	scs map[string]*storagev1.StorageClass,
) []*corev1.PersistentVolumeClaim {
	var dropped []*corev1.PersistentVolumeClaim
	for pvcName, pvc := range managedPVCs {
		if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName == "" {
			dropped = append(dropped, pvc)
			delete(managedPVCs, pvcName)
			continue
		}
		if _, ok := scs[*pvc.Spec.StorageClassName]; !ok {
			dropped = append(dropped, pvc)
			delete(managedPVCs, pvcName)
		}
	}
	return dropped
}

// formatDroppedPVCsForLog returns a "namespace/name" list and a separate list of
// Pending PVCs that reference a missing StorageClass — those will never be
// dynamically provisioned and the resulting Pod will get stuck in
// ContainerCreating with FailedMount, so the operator deserves a louder warning
// than the generic "dropped from scheduling decision" message.
func formatDroppedPVCsForLog(dropped []*corev1.PersistentVolumeClaim) (allKeys []string, pendingKeys []string) {
	for _, pvc := range dropped {
		key := pvc.Namespace + "/" + pvc.Name
		allKeys = append(allKeys, key)
		if pvc.Status.Phase == corev1.ClaimPending {
			pendingKeys = append(pendingKeys, key)
		}
	}
	return allKeys, pendingKeys
}

// getNewControlPlane checks whether the sds-replicated-volume module uses the new control plane
// (as opposed to LINSTOR). When true, the extender handles replicated PVC scheduling;
// when false (or MC not found), LINSTOR manages scheduling and the extender skips them.
func getNewControlPlane(ctx context.Context, cl client.Client, log logger.Logger, moduleV2 bool) (*bool, error) {
	_true := true
	_false := false
	value, err := modulev2.ReadNewControlPlane(ctx, cl, moduleV2, "sds-replicated-volume")
	if err != nil {
		return &_false, err
	}
	if value {
		log.Debug("sds-replicated-volume runtime settings enable the new control plane")
		return &_true, nil
	}
	log.Debug("sds-replicated-volume runtime settings leave the new control plane disabled")
	return &_false, nil
}

// extractRequestedSize extracts the requested size from the PVC based on the PVC
// binding state (pvc.Spec.VolumeName) and the StorageClass parameters.
//
// Rationale for using Spec.VolumeName instead of Status.Phase: Status.Phase is set
// by kube-controller-manager in a separate status update after the PVC is created.
// A Pod scheduled together with its PVC reaches the extender before that update
// happens, so Status.Phase is observed empty and a Status.Phase-based switch
// silently drops the PVC. Spec.VolumeName, on the other hand, is set in the same
// transaction as the binding and matches what the upstream VolumeBinding plugin
// uses to decide whether a PVC is bound.
//
// hintOnly (from getManagedPVCsFromPod) marks PVCs known only from the
// PodExtraPVCsAnnotation annotation. A hint the extender cannot resolve must not
// cost the Pod its nodes, so instead of failing the whole request its name is
// returned in dropped and the caller removes it from its own PVC map. The
// asymmetry is deliberate: an unresolvable PVC from pod.Spec.Volumes keeps
// failing the request, because the Pod genuinely cannot run without that mount.
//
// The caller owns the removal (same shape as dropPVCsWithMissingSC) rather than
// this function mutating pvcs behind its back — filter/prioritize both guard on
// len(managedPVCs) after each such step.
func extractRequestedSize(
	ctx context.Context,
	cl client.Client,
	log logger.Logger,
	pvcs map[string]*corev1.PersistentVolumeClaim,
	scs map[string]*storagev1.StorageClass,
	hintOnly map[string]bool,
) (map[string]PVCRequest, []string, error) {
	pvcRequests := make(map[string]PVCRequest, len(pvcs))
	var dropped []string

	for name, pvc := range pvcs {
		log.Debug(fmt.Sprintf("PVC %s/%s has status phase: %q, spec.volumeName: %q", pvc.Namespace, pvc.Name, pvc.Status.Phase, pvc.Spec.VolumeName))

		req, err := requestForPVC(ctx, cl, pvc, scs[*pvc.Spec.StorageClassName])
		if err != nil {
			if !hintOnly[name] {
				return nil, nil, err
			}
			log.Warn(fmt.Sprintf("skipping PVC %s/%s listed only in the %s annotation: %v", pvc.Namespace, pvc.Name, consts.PodExtraPVCsAnnotation, err))
			dropped = append(dropped, name)
			continue
		}

		pvcRequests[name] = req
	}

	return pvcRequests, dropped, nil
}

// requestForPVC resolves the device type of a PVC and how much space it still
// needs from its pool. It is pure resolution: what to do with a failure (fail
// the whole scheduling request, or drop an annotation-only hint) is the caller's
// decision, so every failure here is just an error.
func requestForPVC(
	ctx context.Context,
	cl client.Client,
	pvc *corev1.PersistentVolumeClaim,
	sc *storagev1.StorageClass,
) (PVCRequest, error) {
	deviceType, err := deviceTypeForSC(ctx, cl, sc)
	if err != nil {
		return PVCRequest{}, err
	}
	if deviceType == "" {
		return PVCRequest{}, fmt.Errorf("[extractRequestedSize] unable to determine device type for PVC %s/%s", pvc.Namespace, pvc.Name)
	}

	requested := pvc.Spec.Resources.Requests.Storage().Value()
	if pvc.Spec.VolumeName == "" {
		return PVCRequest{DeviceType: deviceType, RequestedSize: requested}, nil
	}

	pv := &corev1.PersistentVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, pv); err != nil {
		return PVCRequest{}, fmt.Errorf("[extractRequestedSize] error getting PV %s: %v", pvc.Spec.VolumeName, err)
	}

	// A bound PVC only needs the growth delta. Clamp at 0: LVM rounds an LV up to
	// the extent boundary, so a PV backing a decimal-unit request ("10G") is
	// larger than the request itself. A negative size would be summed into
	// Cache.GetReservedSpace and, via getAvailableSpace's baseFree-reserved,
	// inflate the pool's free space for every other Pod scheduled in the same
	// window.
	return PVCRequest{
		DeviceType:    deviceType,
		RequestedSize: max(requested-pv.Spec.Capacity.Storage().Value(), 0),
	}, nil
}

// deviceTypeForSC maps a StorageClass to the LVM device type its volumes land
// on. A local class carries it directly in the lvm-type parameter; a replicated
// one hides it one hop away, behind RSC -> RSP.
func deviceTypeForSC(ctx context.Context, cl client.Client, sc *storagev1.StorageClass) (string, error) {
	if sc.Provisioner != consts.SdsReplicatedVolumeProvisioner {
		return sc.Parameters[consts.LvmTypeParamKey], nil
	}

	rsc, err := getReplicatedStorageClassForExtract(ctx, cl, sc.Name)
	if err != nil {
		return "", fmt.Errorf("[extractRequestedSize] unable to get RSC for SC %s: %w", sc.Name, err)
	}

	rspName := rscStoragePoolName(rsc)
	rsp, err := getReplicatedStoragePoolForExtract(ctx, cl, rspName)
	if err != nil {
		return "", fmt.Errorf("[extractRequestedSize] unable to get RSP %s: %w", rspName, err)
	}

	switch rsp.Spec.Type {
	case srv.ReplicatedStoragePoolTypeLVM:
		return consts.Thick, nil
	case srv.ReplicatedStoragePoolTypeLVMThin:
		return consts.Thin, nil
	default:
		return consts.Thick, nil
	}
}

func getReplicatedStorageClassForExtract(ctx context.Context, cl client.Client, scName string) (*srv.ReplicatedStorageClass, error) {
	rsc := &srv.ReplicatedStorageClass{}
	err := cl.Get(ctx, client.ObjectKey{Name: scName}, rsc)
	if err != nil {
		return nil, fmt.Errorf("unable to get ReplicatedStorageClass %s: %w", scName, err)
	}
	return rsc, nil
}

func getReplicatedStoragePoolForExtract(ctx context.Context, cl client.Client, rspName string) (*srv.ReplicatedStoragePool, error) {
	rsp := &srv.ReplicatedStoragePool{}
	err := cl.Get(ctx, client.ObjectKey{Name: rspName}, rsp)
	if err != nil {
		return nil, fmt.Errorf("unable to get ReplicatedStoragePool %s: %w", rspName, err)
	}
	return rsp, nil
}

// --- SC LVG extraction helpers ---

// GetLVGsFromStorageClasses gets LVMVolumeGroups from StorageClasses.
func GetLVGsFromStorageClasses(ctx context.Context, cl client.Reader, scs map[string]*storagev1.StorageClass) (map[string]SCLVMVolumeGroups, error) {
	result := make(map[string]SCLVMVolumeGroups, len(scs))
	for _, sc := range scs {
		lvgs, err := ExtractLVGsFromSC(ctx, cl, sc)
		if err != nil {
			return nil, err
		}
		result[sc.Name] = append(result[sc.Name], lvgs...)
	}
	return result, nil
}

// ExtractLVGsFromSC returns the LVMVolumeGroups of a StorageClass: from the
// status of the LocalStorageClass it names (LocalStorageClassParamKey), and
// otherwise from its own parameters.
func ExtractLVGsFromSC(ctx context.Context, cl client.Reader, sc *storagev1.StorageClass) (SCLVMVolumeGroups, error) {
	if name := sc.Parameters[consts.LocalStorageClassParamKey]; name != "" {
		return lvgsFromLocalStorageClass(ctx, cl, name)
	}
	var lvmVolumeGroups SCLVMVolumeGroups
	err := yaml.Unmarshal([]byte(sc.Parameters[consts.LVMVolumeGroupsParamKey]), &lvmVolumeGroups)
	if err != nil {
		return nil, err
	}
	return lvmVolumeGroups, nil
}

// localStorageClassGVK is read as unstructured: status.lvmVolumeGroups is newer
// than the LocalStorageClass API this module builds against, and a typed read
// would drop it.
var localStorageClassGVK = schema.GroupVersionKind{Group: "storage.deckhouse.io", Version: "v1alpha1", Kind: "LocalStorageClass"}

// lvgsFromLocalStorageClass reads status.lvmVolumeGroups of the LocalStorageClass
// name: the Volume Groups new volumes of the class go to now. Read from the API
// server, not from a cache: the list changes as nodes come and go.
func lvgsFromLocalStorageClass(ctx context.Context, cl client.Reader, name string) (SCLVMVolumeGroups, error) {
	lsc := &unstructured.Unstructured{}
	lsc.SetGroupVersionKind(localStorageClassGVK)
	if err := cl.Get(ctx, client.ObjectKey{Name: name}, lsc); err != nil {
		return nil, fmt.Errorf("unable to get the LocalStorageClass %s the StorageClass refers to: %w", name, err)
	}
	items, _, err := unstructured.NestedSlice(lsc.Object, "status", "lvmVolumeGroups")
	if err != nil {
		return nil, fmt.Errorf("status.lvmVolumeGroups of the LocalStorageClass %s: %w", name, err)
	}
	out := make(SCLVMVolumeGroups, 0, len(items))
	for i, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("status.lvmVolumeGroups[%d] of the LocalStorageClass %s is not an object", i, name)
		}
		var lvg SCLVMVolumeGroup
		lvg.Name, _, _ = unstructured.NestedString(m, "name")
		lvg.Thin.PoolName, _, _ = unstructured.NestedString(m, "thin", "poolName")
		if lvg.Name == "" {
			return nil, fmt.Errorf("status.lvmVolumeGroups[%d] of the LocalStorageClass %s has no name", i, name)
		}
		out = append(out, lvg)
	}
	return out, nil
}

// --- LVG matching helpers ---

// findMatchedThinPool finds a thin pool in the LVG by name.
func findMatchedThinPool(thinPools []snc.LVMVolumeGroupThinPoolStatus, name string) *snc.LVMVolumeGroupThinPoolStatus {
	for _, tp := range thinPools {
		if tp.Name == name {
			return &tp
		}
	}
	return nil
}

// findSCLVGForPVC finds the LVG of the node that the PVC takes from the list of its
// StorageClass. Only LVGs that pass the isLVGSchedulable check are considered.
//
// sds-local-volume does not create a volume in a thin pool outside spec.thinPools of
// its LVG, so such an LVG is passed over for a volume that is yet to be created. A bound
// PVC has its volume already, and so does one that kube-scheduler is about to bind to a
// PersistentVolume on the node.
//
// Without a match, the reason says why.
func findSCLVGForPVC(nodeName string, nodeLVGs []snc.LVMVolumeGroup, scLVGs SCLVMVolumeGroups, pvc *corev1.PersistentVolumeClaim, pvcReq PVCRequest) (*SCLVMVolumeGroup, string) {
	schedulable := make(map[string]*snc.LVMVolumeGroup, len(nodeLVGs))
	for i := range nodeLVGs {
		if ok, _ := isLVGSchedulable(&nodeLVGs[i]); ok {
			schedulable[nodeLVGs[i].Name] = &nodeLVGs[i]
		}
	}

	newThinVolume := pvc.Spec.VolumeName == "" && !pvcReq.ExistingOn[nodeName] && pvcReq.DeviceType == consts.Thin
	var outsideSpec []string
	for _, scLVG := range scLVGs {
		lvg, match := schedulable[scLVG.Name]
		if !match {
			continue
		}
		if newThinVolume && !thinPoolInSpec(lvg, scLVG.Thin.PoolName) {
			outsideSpec = append(outsideSpec, scLVG.Name+"/"+scLVG.Thin.PoolName)
			continue
		}
		return &scLVG, ""
	}

	if len(outsideSpec) > 0 {
		return nil, fmt.Sprintf("no new volumes are created in thin pools outside spec.thinPools of their LVMVolumeGroup: %s, Storage Class: %s, node: %s", strings.Join(outsideSpec, ", "), *pvc.Spec.StorageClassName, nodeName)
	}
	return nil, fmt.Sprintf("unable to match Storage Class's LVMVolumeGroup with the node's one, Storage Class: %s, node: %s", *pvc.Spec.StorageClassName, nodeName)
}

func thinPoolInSpec(lvg *snc.LVMVolumeGroup, poolName string) bool {
	return slices.ContainsFunc(lvg.Spec.ThinPools, func(tp snc.LVMVolumeGroupThinPoolSpec) bool { return tp.Name == poolName })
}

// lvgHasNode checks if the LVG belongs to the specified node.
func lvgHasNode(lvg *snc.LVMVolumeGroup, nodeName string) bool {
	for _, n := range lvg.Status.Nodes {
		if n.Name == nodeName {
			return true
		}
	}
	return false
}
