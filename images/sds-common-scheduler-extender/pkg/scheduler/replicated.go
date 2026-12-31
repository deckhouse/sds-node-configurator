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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/cache"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

func getReplicatedStorageClass(ctx context.Context, cl client.Client, scName string) (*srv.ReplicatedStorageClass, error) {
	rsc := &srv.ReplicatedStorageClass{}
	err := cl.Get(ctx, client.ObjectKey{Name: scName}, rsc)
	if err != nil {
		return nil, fmt.Errorf("unable to get ReplicatedStorageClass %s: %w", scName, err)
	}
	return rsc, nil
}

func getReplicatedStoragePool(ctx context.Context, cl client.Client, rspName string) (*srv.ReplicatedStoragePool, error) {
	rsp := &srv.ReplicatedStoragePool{}
	err := cl.Get(ctx, client.ObjectKey{Name: rspName}, rsp)
	if err != nil {
		return nil, fmt.Errorf("unable to get ReplicatedStoragePool %s: %w", rspName, err)
	}
	return rsp, nil
}

// rscStoragePoolName returns the storage pool name from RSC, falling back
// to the deprecated Spec.StoragePool if Status.StoragePoolName is empty.
func rscStoragePoolName(rsc *srv.ReplicatedStorageClass) string {
	if rsc.Status.StoragePoolName != "" {
		return rsc.Status.StoragePoolName
	}
	return rsc.Spec.StoragePool //nolint:staticcheck // backward compat fallback
}

func getDeviceTypeFromRSP(rsp *srv.ReplicatedStoragePool) string {
	switch rsp.Spec.Type {
	case srv.ReplicatedStoragePoolTypeLVM:
		return consts.Thick
	case srv.ReplicatedStoragePoolTypeLVMThin:
		return consts.Thin
	default:
		return consts.Thick
	}
}

func requiresLVGCheck(volumeAccess srv.ReplicatedStorageClassVolumeAccess) bool {
	return volumeAccess == srv.VolumeAccessLocal ||
		volumeAccess == srv.VolumeAccessEventuallyLocal
}

func isNodeInZones(node metav1.Object, zones []string) bool {
	if len(zones) == 0 {
		return true
	}
	nodeZone := node.GetLabels()["topology.kubernetes.io/zone"]
	for _, z := range zones {
		if z == nodeZone {
			return true
		}
	}
	return false
}

func hasReplicatedNodeLabel(node metav1.Object) bool {
	_, exists := node.GetLabels()[srv.AgentNodeLabelKey]
	return exists
}

// schedulableLVG reads the volume group and reports whether a pool in it may be a candidate: it
// can be read and is schedulable.
func schedulableLVG(ctx context.Context, cl client.Client, name string) (*snc.LVMVolumeGroup, bool) {
	lvg := &snc.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: name}, lvg); err != nil {
		return nil, false
	}
	ok, _ := isLVGSchedulable(lvg)
	return lvg, ok
}

// rspPoolsOnNode returns every pool of the RSP on the node, in the RSP's order: the volume groups
// of the RSP that are schedulable and belong to the node, with the RSP's thin pool for an LVMThin
// RSP.
func rspPoolsOnNode(ctx context.Context, cl client.Client, nodeName string, rsp *srv.ReplicatedStoragePool) []cache.StoragePoolKey {
	thin := getDeviceTypeFromRSP(rsp) == consts.Thin
	var pools []cache.StoragePoolKey
	for _, lvgRef := range rsp.Spec.LVMVolumeGroups {
		lvg, ok := schedulableLVG(ctx, cl, lvgRef.Name)
		if !ok || !lvgHasNode(lvg, nodeName) {
			continue
		}
		key := cache.StoragePoolKey{LVGName: lvgRef.Name}
		if thin {
			key.ThinPoolName = lvgRef.ThinPoolName
		}
		pools = append(pools, key)
	}
	return pools
}

// getReplicaNodesForBoundPVC resolves a bound PVC to the set of node names
// that host Diskful replicas. Chain: PVC -> RV ->
// datamesh members with HasBackingVolume().
func getReplicaNodesForBoundPVC(
	ctx context.Context,
	cl client.Client,
	pvc *corev1.PersistentVolumeClaim,
) ([]string, error) {
	if pvc.Spec.VolumeName == "" {
		return nil, fmt.Errorf("PVC %s/%s is bound but has no volume name", pvc.Namespace, pvc.Name)
	}

	rvName := pvc.Spec.VolumeName
	rv := &srv.ReplicatedVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: rvName}, rv); err != nil {
		return nil, fmt.Errorf("unable to get ReplicatedVolume %s: %w", rvName, err)
	}

	var nodes []string
	for _, m := range rv.Status.Datamesh.Members {
		if m.Type.HasBackingVolume() {
			nodes = append(nodes, m.NodeName)
		}
	}
	return nodes, nil
}

// filterNodesByVolumeZone is a stub for filtering by volume zone.
// TODO: Implement zone-based filtering for Zonal topology with Bound PVC.
func filterNodesByVolumeZone(
	log logger.Logger,
	nodeNames []string,
	pvc *corev1.PersistentVolumeClaim,
	_ *srv.ReplicatedStorageClass,
) []string {
	log.Debug(fmt.Sprintf("TODO: implement zone-based filtering for Zonal topology, PVC %s/%s", pvc.Namespace, pvc.Name))
	return nodeNames
}

func filterPVCsByProvisioner(
	pvcs map[string]*corev1.PersistentVolumeClaim,
	scs map[string]*storagev1.StorageClass,
	provisioner string,
) map[string]*corev1.PersistentVolumeClaim {
	result := make(map[string]*corev1.PersistentVolumeClaim)
	for name, pvc := range pvcs {
		if pvc.Spec.StorageClassName == nil {
			continue
		}
		sc, exists := scs[*pvc.Spec.StorageClassName]
		if !exists {
			continue
		}
		if sc.Provisioner == provisioner {
			result[name] = pvc
		}
	}
	return result
}

// replicatedPlacement is where the replicas of a replicated PVC of the Pod lie or will lie. It is
// resolved once per request, before the nodes are checked; the node-dependent part is
// candidatePools.
type replicatedPlacement struct {
	pvc          *corev1.PersistentVolumeClaim
	size         int64
	rsc          *srv.ReplicatedStorageClass
	rsp          *srv.ReplicatedStoragePool
	volumeAccess srv.ReplicatedStorageClassVolumeAccess
	bound        bool
	// derived is a new PVC restored from a VolumeSnapshot or cloned from a PVC of
	// sds-replicated-volume: its replicas are created where the source data is.
	derived bool
	// dataLocations are the source data of a derived PVC.
	dataLocations []derivedDataLocation
	// sourceInAnotherNamespace is a derived PVC whose source lies in another namespace: the
	// reasons for it do not describe the source data (see getDerivedDataLocations).
	sourceInAnotherNamespace bool
	// replicaNodes are the nodes of the volume's replicas: the diskful replicas of a bound
	// volume, the source data the RSP allows for a derived one. A new ordinary volume has none,
	// and neither has a bound one whose replicas could not be read (replicaNodesUnknown).
	replicaNodes        map[string]bool
	replicaNodesUnknown bool
	// failure, when set, fails the PVC on every node.
	failure string
}

// knowsReplicaNodes reports whether the volume's replicas are where the Pod should run, for the
// locality of volumeAccess: a bound volume and a derived one.
func (p *replicatedPlacement) knowsReplicaNodes() bool {
	return p.bound || p.derived
}

// claimsSpace reports whether the PVC asks for space on the node the Pod runs on, as in the
// filter of a single PVC: a new volume under Local or EventuallyLocal, which gets a replica
// there, and a bound one under EventuallyLocal, which may get one.
func (p *replicatedPlacement) claimsSpace() bool {
	if p.bound {
		return p.volumeAccess == srv.VolumeAccessEventuallyLocal
	}
	return requiresLVGCheck(p.volumeAccess)
}

// candidatePools returns the pools of the node the volume may take its space in: for a derived
// volume on a node holding its source data, the pools holding that data whose LVMVolumeGroup is
// schedulable, as on any other node, since its replica is created next to the data; otherwise
// every pool of the RSP on the node. For the pools holding the data it is not checked whether the
// volume group lists the node, which the check of their space does not ask either.
func (p *replicatedPlacement) candidatePools(ctx context.Context, cl client.Client, nodeName string) []cache.StoragePoolKey {
	if p.derived && p.replicaNodes[nodeName] {
		pools, _ := derivedDataPools(nodeName, p.rsp, p.dataLocations)
		schedulable := make([]cache.StoragePoolKey, 0, len(pools))
		for _, key := range pools {
			if _, ok := schedulableLVG(ctx, cl, key.LVGName); ok {
				schedulable = append(schedulable, key)
			}
		}
		return schedulable
	}
	return rspPoolsOnNode(ctx, cl, nodeName, p.rsp)
}

// resolveReplicatedPlacements resolves where the replicas of each replicated PVC of the Pod lie or
// will lie, once per request, in PVC name order:
//   - a bound PVC: the diskful replicas of its volume;
//   - a new PVC restored from a VolumeSnapshot or cloned from a PVC of sds-replicated-volume: the
//     replicas of the source and their pools, only the pools the RSP allows, whatever the
//     volumeAccess;
//   - a new ordinary PVC: no replicas yet; its candidate pools are all the pools of the RSP on a
//     node.
func resolveReplicatedPlacements(
	ctx context.Context,
	log logger.Logger,
	cl client.Client,
	replicas *volumeReplicaReader,
	replicatedPVCs map[string]*corev1.PersistentVolumeClaim,
	scUsedByPVCs map[string]*storagev1.StorageClass,
	pvcRequests map[string]PVCRequest,
) []replicatedPlacement {
	placements := make([]replicatedPlacement, 0, len(replicatedPVCs))
	for _, pvc := range replicatedPVCs {
		p := replicatedPlacement{pvc: pvc, size: pvcRequests[pvc.Name].RequestedSize}
		placements = append(placements, p)
		last := &placements[len(placements)-1]

		sc := scUsedByPVCs[*pvc.Spec.StorageClassName]
		rsc, err := getReplicatedStorageClass(ctx, cl, sc.Name)
		if err != nil {
			last.failure = fmt.Sprintf("unable to get RSC: %v", err)
			continue
		}
		rsp, err := getReplicatedStoragePool(ctx, cl, rscStoragePoolName(rsc))
		if err != nil {
			last.failure = fmt.Sprintf("unable to get RSP: %v", err)
			continue
		}
		last.rsc, last.rsp = rsc, rsp
		last.volumeAccess = rsc.Spec.VolumeAccess
		if last.volumeAccess == "" {
			last.volumeAccess = srv.VolumeAccessPreferablyLocal
		}

		// Use Spec.VolumeName as the source of truth for "bound" vs "pending".
		// Status.Phase is set by kube-controller-manager in a separate status
		// update and lags the binding, so a freshly created PVC may still have
		// Status.Phase == "" when the extender is consulted. See the comment on
		// extractRequestedSize for the longer rationale.
		last.bound = pvc.Spec.VolumeName != ""
		if last.bound {
			nodes, err := getReplicaNodesForBoundPVC(ctx, cl, pvc)
			if err != nil {
				log.Warn(fmt.Sprintf("unable to resolve replica nodes for PVC %s/%s: %v", pvc.Namespace, pvc.Name, err))
				last.replicaNodesUnknown = true
				continue
			}
			last.replicaNodes = make(map[string]bool, len(nodes))
			for _, node := range nodes {
				last.replicaNodes[node] = true
			}
			continue
		}

		locations, derived, err := getDerivedDataLocations(ctx, cl, replicas, pvc)
		source, inAnotherNamespace := dataSourceInAnotherNamespace(pvc)
		// unresolved sets the failure of a source that is not resolved yet; for a source in
		// another namespace the failure is the same whatever the reason, which goes to the log.
		unresolved := func(reason string) {
			if !inAnotherNamespace {
				last.failure = fmt.Sprintf("source data of PVC %s/%s is not resolved yet: %s", pvc.Namespace, pvc.Name, reason)
				return
			}
			log.Warn(fmt.Sprintf("source data of PVC %s/%s is not resolved yet: %s", pvc.Namespace, pvc.Name, reason))
			last.failure = fmt.Sprintf("source data of PVC %s/%s is not resolved yet: the data source %s in another namespace is not resolved; see the scheduler extender log", pvc.Namespace, pvc.Name, source)
		}
		if err != nil {
			// Under Any the replicas are placed without regard to the Pod, so the Pod can run
			// anywhere, as for an ordinary PVC. Under the other modes the volume is wanted next
			// to the Pod, and where its data will be is not known until the source is resolved:
			// placing the Pod now could put it where the data never comes, so every node waits
			// for the source. A source of another driver is not a derived volume and never
			// gets here.
			if last.volumeAccess != srv.VolumeAccessAny {
				unresolved(err.Error())
			} else {
				log.Warn(fmt.Sprintf("unable to resolve the source data of PVC %s/%s: %v; placing it as an ordinary PVC", pvc.Namespace, pvc.Name, err))
			}
			continue
		}
		if !derived {
			continue
		}
		// A source that is read but holds no data yet — a snapshot with no replica snapshot in
		// Ready, a source volume with no Diskful replica in UpToDate — is not resolved either:
		// the data will be on some node, and which one is not known yet. Taken as resolved, it
		// would leave no node holding data, and under PreferablyLocal or EventuallyLocal the Pod
		// would be placed on any node, possibly one the data never comes to. So under every mode
		// but Any it waits on every node, as for a source that cannot be read.
		if len(locations) == 0 && last.volumeAccess != srv.VolumeAccessAny {
			unresolved("no ready source data")
			continue
		}
		last.derived = true
		last.dataLocations = locations
		last.sourceInAnotherNamespace = inAnotherNamespace
		last.replicaNodes = make(map[string]bool, len(locations))
		for _, location := range locations {
			if rspAllowsDataLocation(rsp, location) {
				last.replicaNodes[location.node] = true
			}
		}
	}
	slices.SortFunc(placements, func(a, b replicatedPlacement) int { return strings.Compare(a.pvc.Name, b.pvc.Name) })
	return placements
}

// poolRequest is a PVC that asks for space in one of its candidate pools on a node.
type poolRequest struct {
	pvc            string
	candidates     []cache.StoragePoolKey
	size           int64
	existingVolume bool
	// sourceInAnotherNamespace is carried to the claim, see poolClaim.
	sourceInAnotherNamespace bool
}

// assignPools puts each request, in order, in the candidate pool with the most space left once
// the claims already made are taken: fixed, then the requests assigned before it. A pool whose
// space cannot be read is taken only when no candidate can be read, so checkPodClaims reports
// why; ties go to the first candidate.
//
// The choice is greedy and not a search: it can reject a node on which another arrangement fits.
// With 10Gi left in pool A and 6Gi in pool B, PVCs of 5Gi and 9Gi in that order go 5Gi to A, which
// leaves no pool for 9Gi, while 5Gi in B and 9Gi in A would fit. sds-replicated-volume places the
// replicas itself afterwards; the filter only has to keep the nodes where they are likely to fit.
func assignPools(
	ctx context.Context,
	log logger.Logger,
	cl client.Client,
	schedulerCache *cache.Cache,
	fixed []poolClaim,
	requests []poolRequest,
	podReservationIDs []string,
) []poolClaim {
	claimed := make(map[cache.StoragePoolKey]int64, len(fixed)+len(requests))
	for _, c := range fixed {
		claimed[c.key] += c.size
	}
	type space struct {
		available int64
		read      bool
	}
	spaces := make(map[poolCheck]space)
	claims := make([]poolClaim, 0, len(requests))
	for _, r := range requests {
		if len(r.candidates) == 0 {
			continue
		}
		best, bestLeft, bestRead := r.candidates[0], int64(0), false
		for _, key := range r.candidates {
			check := poolCheck{key: key, existingVolume: r.existingVolume}
			sp, seen := spaces[check]
			if !seen {
				info, err := getAvailableSpaceForVolume(ctx, cl, schedulerCache, check, podReservationIDs...)
				if err != nil {
					log.Debug(fmt.Sprintf("pool %s is not a candidate for PVC %s: %v", key.String(), r.pvc, err))
				} else {
					sp = space{available: info.AvailableSpace, read: true}
				}
				spaces[check] = sp
			}
			if !sp.read {
				continue
			}
			if left := sp.available - claimed[key]; !bestRead || left > bestLeft {
				best, bestLeft, bestRead = key, left, true
			}
		}
		claimed[best] += r.size
		claims = append(claims, poolClaim{pvc: r.pvc, key: best, size: r.size, existingVolume: r.existingVolume,
			sourceInAnotherNamespace: r.sourceInAnotherNamespace})
	}
	return claims
}

// filterNodeForReplicatedPVCs checks the node for the Pod's replicated PVCs and returns the space
// they claim on it, each in the pool assignPools chooses after the claims in fixed;
// checkPodClaims checks it together with the Pod's other PVCs.
func filterNodeForReplicatedPVCs(
	ctx context.Context,
	log logger.Logger,
	cl client.Client,
	schedulerCache *cache.Cache,
	nodeName string,
	node metav1.Object,
	placements []replicatedPlacement,
	fixed []poolClaim,
	podReservationIDs []string,
) (bool, string, []poolClaim) {
	var failReasons []string
	var requests []poolRequest
	for i := range placements {
		p := &placements[i]
		if p.failure != "" {
			failReasons = append(failReasons, fmt.Sprintf("PVC %s: %s", p.pvc.Name, p.failure))
			continue
		}
		if !hasReplicatedNodeLabel(node) {
			failReasons = append(failReasons, fmt.Sprintf("PVC %s: node %s missing label %s", p.pvc.Name, nodeName, srv.AgentNodeLabelKey))
			continue
		}
		if len(p.rsc.Spec.Zones) > 0 && !isNodeInZones(node, p.rsc.Spec.Zones) {
			failReasons = append(failReasons, fmt.Sprintf("PVC %s: node %s not in zones %v", p.pvc.Name, nodeName, p.rsc.Spec.Zones))
			continue
		}
		if p.bound && p.rsc.Spec.Topology == srv.TopologyZonal {
			log.Debug(fmt.Sprintf("TODO: zone filtering for Zonal topology, pvc=%s", p.pvc.Name))
		}

		// Local: the Pod runs only where the volume's replicas are.
		if p.volumeAccess == srv.VolumeAccessLocal && p.knowsReplicaNodes() && !p.replicaNodes[nodeName] {
			switch {
			case p.derived:
				_, reason := derivedDataPools(nodeName, p.rsp, p.dataLocations)
				if p.sourceInAnotherNamespace {
					log.Debug(fmt.Sprintf("PVC %s/%s: %s", p.pvc.Namespace, p.pvc.Name, reason))
					reason = "the node does not hold the data of the source in another namespace"
				}
				failReasons = append(failReasons, fmt.Sprintf("PVC %s: %s", p.pvc.Name, reason))
				continue
			case !p.replicaNodesUnknown:
				failReasons = append(failReasons, fmt.Sprintf("PVC %s: node %s has no diskful replica (volumeAccess=Local)", p.pvc.Name, nodeName))
				continue
			default:
				log.Warn(fmt.Sprintf("unable to resolve replica nodes for Local PVC %s; passing node", p.pvc.Name))
			}
		}

		if !p.claimsSpace() {
			continue
		}
		candidates := p.candidatePools(ctx, cl, nodeName)
		if len(candidates) == 0 {
			reason := fmt.Sprintf("no LVG from RSP %s found on node %s", p.rsp.Name, nodeName)
			if p.sourceInAnotherNamespace {
				// A node holding the source data has no candidate when the volume groups of the
				// pools holding the data are not schedulable. A reason naming the node would tell
				// it apart: under Local only a node holding the data gets this far.
				log.Debug(fmt.Sprintf("PVC %s/%s: %s", p.pvc.Namespace, p.pvc.Name, reason))
				reason = "the node has no ready pool for a PVC whose data source is in another namespace"
			}
			failReasons = append(failReasons, fmt.Sprintf("PVC %s: %s", p.pvc.Name, reason))
			continue
		}
		// On every node, not only on those holding the source data: otherwise the reasons would
		// tell the node holding the data from the others.
		requests = append(requests, poolRequest{pvc: p.pvc.Name, candidates: candidates, size: p.size,
			existingVolume: p.bound && p.replicaNodes[nodeName], sourceInAnotherNamespace: p.sourceInAnotherNamespace})
	}

	claims := assignPools(ctx, log, cl, schedulerCache, fixed, requests, podReservationIDs)
	if len(failReasons) > 0 {
		return false, strings.Join(failReasons, "; "), claims
	}
	return true, "", claims
}

func getNodes(ctx context.Context, cl client.Client, nodeNames []string) (map[string]metav1.Object, error) {
	nodes := make(map[string]metav1.Object, len(nodeNames))
	for _, nodeName := range nodeNames {
		node := &metav1.PartialObjectMetadata{}
		node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))
		err := cl.Get(ctx, client.ObjectKey{Name: nodeName}, node)
		if err != nil {
			return nil, fmt.Errorf("unable to get node %s: %w", nodeName, err)
		}
		nodes[nodeName] = node
	}
	return nodes, nil
}

func hasReplicatedPVCs(pvcs map[string]*corev1.PersistentVolumeClaim, scs map[string]*storagev1.StorageClass) bool {
	for _, pvc := range pvcs {
		if pvc.Spec.StorageClassName == nil {
			continue
		}
		sc, exists := scs[*pvc.Spec.StorageClassName]
		if !exists {
			continue
		}
		if sc.Provisioner == consts.SdsReplicatedVolumeProvisioner {
			return true
		}
	}
	return false
}
