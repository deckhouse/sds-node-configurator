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
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

const DiscovererName = "lvm-volume-group-discover-controller"

const missingPVName = "[unknown]"

type Discoverer struct {
	lvgCl      *repository.LVGClient
	poolSource *PoolStatusSource
	cl         client.Client
	log        logger.Logger
	bdCl       *repository.BDClient
	// bdAPICl reads BlockDevices straight from the API server, bypassing the
	// informer cache bdCl reads through. It is only used to re-read them when the
	// cached list turned out not to describe a Volume Group's Physical Volumes
	// (see LVMVolumeGroupDiscoverReconcile): the block-device discoverer runs
	// immediately before this one in the same scanner pass, and the BlockDevice
	// status it just wrote — the actualVGNameOnTheNode/vgUuid pair this discoverer
	// matches PVs by — is not in the cache yet.
	//
	// Every ordinary pass still reads through the cache; an uncached list of every
	// BlockDevice in the cluster from every agent on every scan is exactly the load
	// the cache exists to avoid.
	bdAPICl  *repository.BDClient
	metrics  *monitoring.Metrics
	sdsCache *cache.Cache
	cfg      DiscovererConfig
	commands utils.Commands
	// resolver resolves a host path to its canonical form. It is only used to
	// learn what the configured file-devices base directory really points at, so
	// a backing file reported under the resolved path can be written into a spec
	// as a path under the configured one. Defaults to
	// utils.HostNsenterCanonicalResolver; overridable in tests, mirroring
	// Reconciler.resolver.
	resolver utils.CanonicalPathResolver
	// stateMu guards what the discoverer remembers between passes. Two passes can
	// overlap: the scanner retries a requeued pass from a goroutine of its own
	// while its main loop keeps starting passes on udev events (see
	// scanner.runDiscoveryPass), and the BlockDeviceFilter reconciler runs a pass
	// of its own on top of both. Concurrent writes to a bare map take the process
	// down.
	//
	// A pass reads the maps once, works on copies and publishes them at the end, so
	// overlapping passes can lose an increment. That is acceptable for what the
	// counts are for — bounding a retry, not measuring it.
	stateMu sync.Mutex
	// refusedImports maps a Volume Group on this node to the reason its import was
	// refused on the previous pass, so the reason is logged when it appears or
	// changes rather than once per scan interval for as long as it holds. The
	// alertable form of the same fact is the lvm_volume_group_import_refused_total
	// counter — this is only about the log.
	refusedImports map[string]string
	// unnamedPVPasses counts, per Volume Group and Physical Volume, the consecutive
	// passes in which that PV was found with no BlockDevice resource naming it. It
	// is what ends the retry for a PV that will never have one: the scanner retries
	// a requeue in a goroutine that only exits once the requeue stops, so an
	// unbounded retry means a full discovery pass — host LVM commands and an
	// uncached list of every BlockDevice in the cluster — every scan interval,
	// forever, in a goroutine per udev event that ever hit this state.
	//
	// Keyed the same way it is rebuilt: an entry only survives a pass that saw the
	// PV unnamed again, so naming it resets the count.
	//
	// Three ways a pass can leave a still-unnamed PV out of the rebuild, and all
	// three restart its budget. Each is deliberate — in every one of them the pass
	// never got as far as looking at the Volume Group's BlockDevices, so charging it
	// would charge for the wrong thing — but only the first is visible at the place
	// it happens:
	//
	//   - the candidate's file devices could not all be classified
	//     (FileDeviceStateUnknown), which the loop skips before trackUnnamedPVs;
	//   - the VG's name is used by more than one Volume Group on the node, so
	//     filterCandidatesByDuplicateVGs dropped the candidate;
	//   - ReconcileUnhealthyLVMVolumeGroups removed it as unhealthy.
	//
	// All three requeue on their own account, so nothing is lost by the reset.
	unnamedPVPasses map[string]int
}

// maxUnnamedPVPasses is how many consecutive passes a Physical Volume with no
// BlockDevice keeps the discoverer requeueing before its absence is taken to be
// permanent.
//
// The budget is counted in passes, and a pass is worth roughly a scan interval
// because scanner.startRetry admits one retry chain. It was not always: the
// scanner used to start a chain for every pass that asked for a retry, those
// chains overlapped, and each of them spent a pass of this budget — twelve went in
// twenty-three seconds on a stand at the default five-second interval, which is
// the load the budget is meant to tolerate shrinking the budget instead. The two
// have to stay paired: raise the number of concurrent chains and this constant
// stops meaning what the paragraph below says it means.
//
// What the number has to be is more passes than the informer cache needs to catch up
// with the block-device discoverer's write — which is one, sometimes two — and few
// enough that a device filtered out on purpose stops costing full discovery passes
// quickly. The condition stays on the resource either way; only the retry stops.
//
// Giving up is not the same as never looking again, and it must not become the
// same. What ends this state is a later pass finding the BlockDevice there, and a
// pass runs on a udev event, on a BlockDeviceFilter change — the deliberate way a
// device excluded from discovery is let back in — and on an agent restart. The
// BlockDeviceFilter one is why controller.DiscoverInOrder exists: that path used
// to run the block-device discoverer alone, so the device an operator had just
// admitted appeared with nothing left to notice it, and the Volume Group stayed
// out of service on a resource nobody was going to look at again. Anything that
// creates BlockDevices has to run this discoverer after it, or this constant means
// "forever".
//
// The budget bounds two things, and both have to be bounded by it or it bounds
// nothing worth bounding: the requeue, and the uncached re-read the requeue would
// otherwise repeat — see anyUnnamedPVWithinBudget.
const maxUnnamedPVPasses = 12

// uncachedDiscovererName labels the metrics of the reads that bypass the informer
// cache. The cached and the uncached list are the same call on the same type, so
// without a label of its own the load rebuildCandidatesFromAPIServer adds is
// indistinguishable from every other list this controller does — and therefore
// impossible to alert on.
const uncachedDiscovererName = DiscovererName + "-uncached"

type DiscovererConfig struct {
	NodeName                string
	VolumeGroupScanInterval time.Duration
	// CmdDeadlineDuration bounds every host command the discoverer runs, the same
	// way it already bounds the reconciler's and the scanner's. Discovery gained
	// host commands of its own with spec.fileDevices (losetup, stat -f), and an
	// unbounded one of those blocks the whole loop: discovery runs to completion
	// or not at all, so a single hung filesystem freezes status.nodes[] for every
	// LVMVolumeGroup on the node.
	//
	// A non-positive value disables the deadline (see utils.RunWithTimeout),
	// which is what the unit tests with mocked commands rely on.
	CmdDeadlineDuration time.Duration
	// FileDevicesDirectory is the base directory backing files are confined to.
	// The discoverer needs it to express a re-imported spec.fileDevices entry as a
	// path its own validation will accept; see buildSpecFileDevicesFromCandidate.
	// Empty means "no restriction", matching ReconcilerConfig.
	FileDevicesDirectory string
}

// UncachedReader is a reader that does not go through the informer cache —
// mgr.GetAPIReader() in production. It is a named type rather than a bare
// client.Reader because handing NewDiscoverer the cached client instead compiles,
// runs, and silently gives up the one guarantee bdAPICl exists for; naming it
// makes every caller say which of the two it means. See Discoverer.bdAPICl.
//
// It is also what the LVMVolumeGroup status writes read the group from before
// they mutate it, for the same reason: see repository.updateStatus.
//
// A test that does not exercise the stale-cache path may wrap the same client it
// passes as cl.
type UncachedReader struct {
	client.Reader
}

func NewDiscoverer(
	cl client.Client,
	bdAPIReader UncachedReader,
	log logger.Logger,
	metrics *monitoring.Metrics,
	sdsCache *cache.Cache,
	commands utils.Commands,
	lvgCl *repository.LVGClient,
	cfg DiscovererConfig,
	source *PoolStatusSource,
) *Discoverer {
	if source == nil {
		panic("the LVMVolumeGroup discoverer requires the source of the thin pool figures")
	}
	if lvgCl == nil {
		lvgCl = repository.NewLVGClient(cl, bdAPIReader, log, metrics, cfg.NodeName, DiscovererName, nil)
	}
	return &Discoverer{
		lvgCl:      lvgCl,
		poolSource: source,
		cl:         cl,
		log:        log.Named(DiscovererName),
		bdCl:       repository.NewBDClient(cl, metrics),
		bdAPICl:    repository.NewBDClient(bdAPIReader, metrics),
		metrics:    metrics,
		sdsCache:   sdsCache,
		cfg:        cfg,
		commands:   commands,
		resolver:   utils.HostNsenterCanonicalResolver,

		refusedImports:  make(map[string]string),
		unnamedPVPasses: make(map[string]int),
	}
}

func (d *Discoverer) Name() string {
	return DiscovererName
}

func (d *Discoverer) Discover(ctx context.Context) (controller.Result, error) {
	log := d.log.Named("discover")

	log.Info("reconciler starts LVMVolumeGroup resources reconciliation")
	shouldRequeue := d.LVMVolumeGroupDiscoverReconcile(ctx)
	if shouldRequeue {
		// Not "an error occurred": the commonest reason to be here is a Physical
		// Volume whose BlockDevice has not been registered yet, which is the node
		// behaving normally and the state this whole retry exists for. Naming it an
		// error sent whoever read the log looking for one — in exactly the scenario
		// the requeue was added to make diagnosable.
		log.Warn(fmt.Sprintf("the reconciliation did not complete the node's description, retry in %s", d.cfg.VolumeGroupScanInterval.String()))
		return controller.Result{
			RequeueAfter: d.cfg.VolumeGroupScanInterval,
		}, nil
	}
	log.Info("reconciler successfully ended LVMVolumeGroup resources reconciliation")
	return controller.Result{}, nil
}

func (d *Discoverer) LVMVolumeGroupDiscoverReconcile(ctx context.Context) bool {
	log := d.log
	// The scan this pass runs over has refreshed the cache the figures
	// publisher reads the topology from, so the publisher writes the rows of
	// status.thinPools again, a pool LVM created or removed among them.
	// Whatever this pass ends in: the rows follow the cache,
	// not the LVMVolumeGroup objects this pass writes.
	defer d.poolSource.wakeFigures()

	reconcileStart := time.Now()
	log.Info("starts the reconciliation")

	currentLVMVGs, err := d.GetAPILVMVolumeGroups(ctx)
	if err != nil {
		d.log.Error("unable to run GetAPILVMVolumeGroups", logger.Err(err))
		return true
	}

	if len(currentLVMVGs) == 0 {
		log.Debug("no current LVMVolumeGroups found")
	}

	incomplete := d.sdsCache.DevicesIncomplete()
	blockDevices, err := d.bdCl.GetAPIBlockDevices(ctx, DiscovererName, nil)
	if err != nil {
		d.log.Error("unable to GetAPIBlockDevices", logger.Err(err))
		for _, lvg := range currentLVMVGs {
			err = d.lvgCl.UpdateLVGConditionIfCurrent(ctx, &lvg, metav1.ConditionFalse, internal.TypeVGReady, "NoBlockDevices", fmt.Sprintf("unable to get block devices resources, err: %s", err.Error()))
			if err != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGReady, lvg.Name), logger.Err(err))
			}
		}
		return true
	}

	filteredLVGs := filterLVGsByNode(currentLVMVGs, d.cfg.NodeName)

	// The gauges of the LVMVolumeGroups are published on every pass that got this
	// far, whichever way it ends. A pass that requeues is the usual one on a node
	// with any LVMVolumeGroup in trouble, and publishing only on the clean ending
	// froze the figures of all the others -- and kept the series of the groups and
	// thin pools that had been removed -- for as long as the trouble lasted. The
	// map is the one the pass keeps pruning (duplicate and unhealthy Volume Groups
	// are dropped from it), so the deferred call sees what the pass ended with, and
	// the statuses in it are the ones read from the API server at the start.
	defer d.publishLVGMetrics(ctx, filteredLVGs)

	// An empty BlockDevice list used to mean "no storage on this node, nothing to
	// discover". It stopped meaning that with spec.fileDevices: a file-backed
	// LVMVolumeGroup lives on a loop device, and the BlockDevice discoverer
	// deliberately does not publish loops as BlockDevices. Returning here left
	// such a node with no discovery at all — no candidates, so no VGReady and no
	// AgentReady, and the resource sat Pending with vgSize=0 indefinitely.
	//
	// It looked intermittent only because it depended on whether some unrelated
	// disk happened to be attached at the time: with one present the discoverer
	// ran and file-backed VGs were picked up as a side effect.
	//
	// The cache is consulted as well, and not only the LVMVolumeGroup resources:
	// importing a Volume Group whose resource is gone is exactly the case where
	// there is no resource to look at. Checking only the resources would make a
	// node whose sole storage is a file-backed VG unable to ever re-adopt it.
	if len(blockDevices) == 0 && !anyLVGHasFileDevices(filteredLVGs) && !d.cacheHasManagedVG() {
		log.Info("no BlockDevices, no file-backed LVMVolumeGroups and no managed VGs were found")
		return false
	}

	// Store managed VG names in cache for metrics filtering
	d.sdsCache.StoreManagedVGs(maps.Keys(filteredLVGs))

	log.Debug("tries to get LVMVolumeGroup candidates")
	candidates, err := d.GetLVMVolumeGroupCandidates(ctx, blockDevices)
	if err != nil {
		d.log.Error("unable to run GetLVMVolumeGroupCandidates", logger.Err(err))
		for _, lvg := range filteredLVGs {
			log.Trace(fmt.Sprintf("turn LVMVolumeGroup %s to non operational. LVG struct: %+v ", lvg.Name, lvg))
			err = d.lvgCl.UpdateLVGConditionIfCurrent(ctx, &lvg, metav1.ConditionFalse, internal.TypeVGReady, "DataConfigurationFailed", fmt.Sprintf("unable to configure data, err: %s", err.Error()))
			if err != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGReady, lvg.Name), logger.Err(err))
			}
		}
		return true
	}
	log.Debug("successfully got LVMVolumeGroup candidates")

	// A Physical Volume with no BlockDevice to name it is, most of the time, this
	// process reading its own write back too early rather than a device that has no
	// resource: the block-device discoverer runs immediately before this one in the
	// same discovery pass (see controller.DiscoverInOrder), and the status it
	// wrote there — actualVGNameOnTheNode and vgUuid, the pair sortBlockDevicesByVG
	// matches a PV by — reaches the informer cache blockDevices was listed from
	// only afterwards. Whether it arrives in time is a coin flip, and losing it
	// costs a whole scan interval at best.
	//
	// So ask the API server directly before concluding anything, and only in this
	// case: it is the one read where the cache is known to be behind.
	//
	// Bounded by the same budget as the requeue, and for the same reason. Past it
	// the PV is one that never becomes a BlockDevice, so a fresh read cannot change
	// the answer — it would just buy an uncached list of every BlockDevice in the
	// cluster, a second full candidate rebuild and a losetup probe per unnamed PV,
	// once per udev event, for the lifetime of the process. Bounding the requeue
	// while leaving this unbounded would bound the cheap half.
	previousRefusals, previousUnnamedPVPasses := d.rememberedState()

	if len(candidates) == 0 {
		log.Debug("no candidates were found on the node")
	}

	shouldRequeue := false

	// When LVM reports more than one VG with the same name, it stops resolving
	// such VGs by name (`vgs <name>`/`lvs <name>` fail with
	// `Multiple VGs found with the same name: skipping`). The agent's name-keyed
	// caches (`cache.FindVG`/`FindLV`) and the discoverer's `filteredLVGs` map
	// would silently mix LV data from unrelated VGs in that case, producing
	// misleading conditions such as `ThinPool ... size X is less than status one Y`.
	// Refuse to act on those LVGs and surface a single, actionable error message
	// instead.
	allVGs, _ := d.sdsCache.GetVGs()
	duplicateVGs := findDuplicateVGNames(allVGs)
	if len(duplicateVGs) > 0 {
		for name, uuids := range duplicateVGs {
			log.Warn(fmt.Sprintf("VG name %q is used by multiple VGs on the node (UUIDs: %s); LVMVolumeGroup resources referencing it will be marked NotReady until the duplicate is resolved", name, strings.Join(uuids, ", ")))
		}

		for _, lvg := range filteredLVGs {
			uuids, dup := duplicateVGs[lvg.Spec.ActualVGNameOnTheNode]
			if !dup {
				continue
			}
			if updErr := d.lvgCl.UpdateLVGConditionIfCurrent(ctx, &lvg, metav1.ConditionFalse, internal.TypeVGReady, internal.ReasonScanFailed, duplicateVGMessage(lvg.Spec.ActualVGNameOnTheNode, uuids)); updErr != nil {
				log.Error(fmt.Sprintf("unable to add VGReady=False condition for duplicate VG name to the LVMVolumeGroup %s", lvg.Name), logger.Err(updErr))
				shouldRequeue = true
			}
		}

		for vgName := range duplicateVGs {
			delete(filteredLVGs, vgName)
		}
		candidates = filterCandidatesByDuplicateVGs(candidates, duplicateVGs)
	}

	candidates, err = d.ReconcileUnhealthyLVMVolumeGroups(ctx, candidates, filteredLVGs)
	if err != nil {
		log.Error(fmt.Sprintf("an error has occurred while clearing the LVMVolumeGroups resources. Requeue the request in %s", d.cfg.VolumeGroupScanInterval.String()), logger.Err(err))
		return true
	}

	// After both filters, not before them. A candidate that duplicate-VG filtering
	// or ReconcileUnhealthyLVMVolumeGroups is about to drop must not pay for an
	// uncached read and a second full candidate build first; each of those branches
	// requeues on its own account and never looks at the Volume Group's
	// BlockDevices, which is also why neither spends the unnamed-PV budget.
	candidates = d.refreshUnnamedPVsFromAPIServer(ctx, candidates, previousUnnamedPVPasses)

	// Rebuilt from scratch every pass rather than added to, so a Volume Group that
	// stops being refused — the tag was fixed, the resource was deleted, the LUN
	// went away — drops out and the next refusal of it is reported afresh. Keyed by
	// the VG name on this node, so it is bounded by what the node can see.
	refusedThisPass := make(map[string]string, len(previousRefusals))
	// Same rebuilt-not-added-to rule, keyed by VG name and PV path: a PV that gets
	// its BlockDevice drops out, and its count starts over if it ever comes back.
	unnamedPVPassesThisPass := make(map[string]int, len(previousUnnamedPVPasses))

	runLVMVolumeGroupDiscoverControllerLog := d.log
	for _, candidate := range candidates {
		if candidate.Partial {
			// A partial scan cannot establish a selector or replace the device
			// list and capacity. Publish health only, and never import this VG.
			if lvg, ok := filteredLVGs[candidate.ActualVGNameOnTheNode]; ok {
				_, reason, message := vgReadyForPublishedStatus(candidate)
				if len(candidate.Nodes) == 0 && len(candidate.FileDeviceNodes) == 0 {
					_, reason, message = vgReadyForWithheldStatus(candidate)
				}
				if err := d.lvgCl.UpdatePartialVGStatus(ctx, &lvg, candidate, reason, message); err != nil {
					log.Error(fmt.Sprintf("unable to report partial VG %s", lvg.Name), logger.Err(err))
					shouldRequeue = true
				}
			}
			continue
		}
		// A candidate whose file devices could not all be classified describes the
		// node incompletely, and every use below turns it into a claim: an update
		// would drop a provisioned entry out of status.nodes[].fileDevices (read
		// downstream as "never provisioned" — no drift reported, a requested growth
		// skipped, capacity double-counted in thin-pool validation, and the record
		// refuseUnlinkedBackingFile needs to avoid a second backing file gone), and
		// an import would rebuild spec.fileDevices missing an entry whose Physical
		// Volume is in the Volume Group. Leave the resource exactly as it is and come
		// back; the cause is a host command that did not answer, which the next cycle
		// retries for free. See buildFileDeviceFromLoopPV.
		//
		// This returns before trackUnnamedPVs, so a candidate that is both
		// unclassifiable and short of a BlockDevice does not spend a pass of the
		// unnamed-PV budget — the counts are rebuilt from scratch each pass, so the
		// entry simply drops out and starts over. Deliberate: this branch requeues
		// unconditionally anyway, and charging a budget for a pass that never got as
		// far as looking at the BlockDevices would be charging for the wrong thing.
		if candidate.FileDeviceStateUnknown {
			log.Warn(fmt.Sprintf("the file devices of VG %s could not all be classified this cycle; leaving the LVMVolumeGroup as it is and retrying in %s",
				candidate.ActualVGNameOnTheNode, d.cfg.VolumeGroupScanInterval.String()))
			shouldRequeue = true
			continue
		}

		if len(candidate.UnnamedPVs) > 0 {
			// A partial publication replaces status.nodes wholesale. Do not
			// drop a previously named PV while the device scan is incomplete.
			if lvg, ok := filteredLVGs[candidate.ActualVGNameOnTheNode]; ok &&
				(incomplete || d.sdsCache.DevicesIncomplete()) && losesDevice(lvg, candidate) {
				msg := fmt.Sprintf("Block device scan incomplete; keeping the previous status for VG %s with unidentified PVs: %s",
					candidate.ActualVGNameOnTheNode, strings.Join(candidate.UnnamedPVs, ", "))
				if err := d.lvgCl.UpdateLVGConditionIfNeeded(ctx, &lvg, metav1.ConditionFalse, internal.TypeVGReady, internal.ReasonScanFailed, msg); err != nil {
					log.Error("unable to report incomplete device scan", logger.Err(err))
					shouldRequeue = true
				}
				continue
			}
			publish, requeue := d.handleUnnamedPVs(ctx, candidate, filteredLVGs, previousUnnamedPVPasses, unnamedPVPassesThisPass)
			if requeue {
				shouldRequeue = true
			}
			if !publish {
				continue
			}
		}

		if lvg, exist := filteredLVGs[candidate.ActualVGNameOnTheNode]; exist {
			log.Debug(fmt.Sprintf("the LVMVolumeGroup %s is already exist. Tries to update it", lvg.Name))
			log.Trace(fmt.Sprintf("candidate: %+v", candidate))
			log.Trace(fmt.Sprintf("lvg: %+v", lvg))

			if !hasLVMVolumeGroupDiff(d.log, lvg, candidate) {
				log.Debug(fmt.Sprintf("no data to update for LVMVolumeGroup, name: \"%s\"", lvg.Name))
				// The published verdict, not an unconditional True: a candidate with an
				// unnamed PV reaches this branch on every pass once its status has settled,
				// and a True here would undo the caveat the previous pass wrote — two
				// condition writes per pass, forever, saying opposite things. The status this
				// branch found nothing to change in is a published one, written by an earlier
				// pass of this same partial branch.
				err = d.updateVGReadyForCandidate(ctx, &lvg, candidate)
				if waitingForThinPoolStatus(&lvg) {
					shouldRequeue = true
				}
				if err != nil {
					log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGReady, lvg.Name), logger.Err(err))
					shouldRequeue = true
				}
				continue
			}

			log.Debug(fmt.Sprintf("the LVMVolumeGroup %s should be updated", lvg.Name))
			if err = d.UpdateLVMVolumeGroupByCandidate(ctx, &lvg, candidate); err != nil {
				log.Error(fmt.Sprintf("unable to update LVMVolumeGroup, name: \"%s\". Requeue the request in %s",
					lvg.Name, d.cfg.VolumeGroupScanInterval.String()), logger.Err(err))
				shouldRequeue = true
				continue
			}

			if waitingForThinPoolStatus(&lvg) {
				shouldRequeue = true
			}

			log.Info(fmt.Sprintf("updated LVMVolumeGroup, name: \"%s\"", lvg.Name))
		} else {
			// A file-backed Volume Group cannot be imported under any name but the
			// one in its backing files. They are named after the owning
			// LVMVolumeGroup, so under a generated name the agent would not
			// recognise the file devices already in the VG, would provision a
			// second set from the reconstructed spec and vgextend them in,
			// silently doubling the VG and leaving the original PVs orphaned —
			// with no drift reported, because the entry names would match.
			//
			// Two things force a generated name: the tag holds something that is
			// not a usable resource name (GetLVMVolumeGroupCandidates already said
			// so), or the name it holds is taken by another LVMVolumeGroup.
			refuseFileBackedImport := func(why string) {
				runLVMVolumeGroupDiscoverControllerLog.Error(fmt.Sprintf(
					"VG %s is backed by file devices whose names encode the owning LVMVolumeGroup, so it cannot be imported under a generated name: %s. "+
						"Retag the VG with a usable %s value, or free that name",
					candidate.ActualVGNameOnTheNode, why, internal.LVMVolumeGroupTag), logger.Err(fmt.Errorf("unable to import a file-backed Volume Group")))
				shouldRequeue = true
			}

			if candidate.LVMVGNameGenerated && len(candidate.FileDeviceNodes) > 0 {
				refuseFileBackedImport(fmt.Sprintf("the %s tag does not hold a usable LVMVolumeGroup name", internal.LVMVolumeGroupTag))
				continue
			}

			// The candidate's name comes from the Volume Group's own tag whenever it
			// has one, so that an import restores the LVMVolumeGroup it belonged to.
			// If something else already holds that name — it was reused for another
			// Volume Group, or the same tag ended up on two of them — creating it
			// would fail with AlreadyExists on every pass.
			if taken, exists := currentLVMVGs[candidate.LVMVGName]; exists {
				if len(candidate.FileDeviceNodes) > 0 {
					refuseFileBackedImport(fmt.Sprintf("the name %s it is tagged with already belongs to the LVMVolumeGroup of VG %s",
						candidate.LVMVGName, taken.Spec.ActualVGNameOnTheNode))
					continue
				}

				// Refused, not renamed. Minting a generated name here and creating the
				// resource anyway is an unbounded loop: the name is random, so the next
				// cycle finds no resource for this Volume Group either and creates
				// another one. On a cluster where this fired it produced ninety
				// LMVolumeGroups for one Volume Group inside four seconds and about nine
				// hundred over a day, every one of them Pending and never reconcilable.
				//
				// The loop needs shared storage to get going, which is ordinary here: a
				// LUN-backed Volume Group is presented to several hosts, the
				// LVMVolumeGroup for it belongs to one of them, and the agents on the
				// others do not find it in their per-node map — filteredLVGs is keyed by
				// the VG name of the resources on THIS node — so they all try to import
				// what is already owned.
				//
				// A Volume Group whose tag names an existing resource has an owner, and
				// that is the answer regardless of which node is asking. The other way to
				// get here is one tag on two Volume Groups, which is a mistake to report
				// rather than paper over with a name nobody chose.
				//
				// The refusal is terminal and leaves nothing in the API to look at:
				// there is no resource for this Volume Group, and the LVMVolumeGroup
				// whose name the tag claims is healthy on its own node and must not be
				// marked otherwise. The counter is what an operator can alert on; the
				// log line carries the detail, and only when the detail changes —
				// repeating it every scan interval buries the first, useful copy.
				why := importRefusalReason(candidate, taken)
				refusedThisPass[candidate.ActualVGNameOnTheNode] = why
				if previousRefusals[candidate.ActualVGNameOnTheNode] == why {
					log.Debug(fmt.Sprintf("still not importing VG %s: %s",
						candidate.ActualVGNameOnTheNode, why))
				} else {
					// Counted on the same transition the Warning is said on. A tag
					// naming another LVMVolumeGroup does not resolve itself, so a
					// counter incremented every pass would report a standing
					// misconfiguration as a stream of fresh refusals for as long as
					// it stands — and it is the alertable half of this pair, so it
					// has to mean "a refusal happened".
					d.metrics.LVMVolumeGroupImportRefusedTotal(candidate.ActualVGNameOnTheNode, candidate.LVMVGName).Inc()
					log.Warn(fmt.Sprintf("not importing VG %s: %s",
						candidate.ActualVGNameOnTheNode, why))
				}
				continue
			}

			// A Volume Group whose owner tag names an LVMVolumeGroup this cluster does
			// not have was created by an agent of this module in ANOTHER cluster, and
			// that is the only way such a Volume Group comes to exist: the tag is
			// written by vgcreate here and nowhere else, and a Volume Group handed
			// over by an operator carries no name at all.
			//
			// This used to be read as "the resource was lost, restore it under the
			// name in the tag" — and that reading is how, on a hypervisor, 108 of 113
			// LVMVolumeGroups came to describe nested clusters' Volume Groups: the
			// guests run this module too, their groups carry the names of THEIR
			// resources, and a LUN that a nested cluster's node can see is often one
			// the hypervisor can see as well. Importing such a group makes its
			// removal a vgremove on a running guest's storage.
			//
			// The device-level filter (utils.PublishedDevices) already hides the
			// common form of this — a guest's disk published to a VM on this node —
			// before lvm reads it. This is the check for what that filter cannot see:
			// a LUN mapped to this node but consumed on another, a LUN mapped by hand
			// to both the hypervisor and a guest, a LUN whose volume was deleted but
			// whose mapping was not. Nothing about the device says whose it is; the
			// name in the tag does.
			//
			// The price is deliberate and documented in the FAQ: a resource genuinely
			// lost here — deleted around its finalizer — is no longer recreated on its
			// own. The operator creates it under the tagged name and the reconciler
			// adopts the existing Volume Group, or removes the name tag and the group
			// is imported as a new one. Terminal, counted and logged on the transition
			// like the owner-tag conflict above, for the same reasons.
			//
			// A file-backed Volume Group is exempt. Its Physical Volumes are loop devices
			// over files this agent named after the owning LVMVolumeGroup, under its own
			// directory on this node (IsManagedFileDevicePath, applied by
			// configureCandidateNodeDevices before anything reaches here) — nothing a
			// nested cluster can produce. Re-adopting one after its resource is lost is
			// the documented behaviour and the tag is the only place its name survives.
			if candidate.OwnerTag != "" && len(candidate.FileDeviceNodes) == 0 {
				why := foreignOwnerRefusalReason(candidate, d.cfg.NodeName)
				refusedThisPass[candidate.ActualVGNameOnTheNode] = why
				if previousRefusals[candidate.ActualVGNameOnTheNode] == why {
					log.Debug(fmt.Sprintf("still not importing VG %s: %s",
						candidate.ActualVGNameOnTheNode, why))
				} else {
					d.metrics.LVMVolumeGroupImportRefusedTotal(candidate.ActualVGNameOnTheNode, refusedOwnerLabel(candidate)).Inc()
					log.Warn(fmt.Sprintf("not importing VG %s: %s",
						candidate.ActualVGNameOnTheNode, why))
				}
				continue
			}

			log.Debug(fmt.Sprintf("the LVMVolumeGroup %s is not yet created. Create it", candidate.LVMVGName))
			createdLvg, created, err := d.CreateLVMVolumeGroupByCandidate(ctx, candidate)
			if err != nil {
				log.Error(fmt.Sprintf("unable to CreateLVMVolumeGroupByCandidate %s. Requeue the request in %s", candidate.LVMVGName, d.cfg.VolumeGroupScanInterval.String()), logger.Err(err))
				shouldRequeue = true
				continue
			}

			// The import was postponed, not performed: the object exists only in
			// memory, so the two condition writes below would go to a resource the
			// API server has never seen and fail with NotFound. That turned a
			// deliberate "come back next pass" into an error log and an unbounded
			// requeue, and named the wrong cause in both. CreateLVMVolumeGroupByCandidate
			// has already said why at the place that decided it.
			if !created {
				shouldRequeue = true
				continue
			}

			// The conditions go on the resource that was just created, not on
			// `lvg` — which in this branch is the zero value the map lookup
			// returned, an LVMVolumeGroup with no name that the apiserver rejects.
			// It went unnoticed while this branch was near-unreachable (a
			// block-backed VG waits for its BlockDevices instead); automatic
			// re-import of a file-backed VG makes it a normal path.
			err = d.lvgCl.UpdateLVGConditionIfCurrent(ctx, createdLvg, metav1.ConditionTrue, internal.TypeVGConfigurationApplied, internal.ReasonApplied, "all configuration has been applied")
			if err != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGConfigurationApplied, createdLvg.Name), logger.Err(err))
				shouldRequeue = true
				continue
			}

			err = d.updateVGReadyForCandidate(ctx, createdLvg, candidate)
			if waitingForThinPoolStatus(createdLvg) {
				shouldRequeue = true
			}
			if err != nil {
				log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGReady, createdLvg.Name), logger.Err(err))
				shouldRequeue = true
				continue
			}

			log.Info(fmt.Sprintf("created new APILVMVolumeGroup, name: \"%s\"", createdLvg.Name))
		}
	}

	d.rememberState(refusedThisPass, unnamedPVPassesThisPass)

	log.Info("END discovery loop")
	d.metrics.ReconcileDuration(DiscovererName).Observe(d.metrics.GetEstimatedTimeInSeconds(reconcileStart))
	d.metrics.ReconcilesCountTotal(DiscovererName).Inc()
	if shouldRequeue {
		log.Warn(fmt.Sprintf("some problems have been occurred while iterating the lvmvolumegroup resources. Retry the reconcile in %s", d.cfg.VolumeGroupScanInterval.String()))
	}
	return shouldRequeue
}

// publishLVGMetrics publishes the capacity gauges built from the LVMVolumeGroup
// statuses and the file-device usage, and drops the series of whatever is no
// longer in lvgs. Keeping the file devices backed (keepFileDevicesBacked) runs
// here too: it has to happen once per pass whichever way the pass ends, and it
// produces one of the figures published.
func (d *Discoverer) publishLVGMetrics(ctx context.Context, lvgs map[string]v1alpha1.LVMVolumeGroup) {
	if errs := d.metrics.UpdateLVGStatusMetrics(lvgs); len(errs) > 0 {
		for _, err := range errs {
			d.log.Warn(fmt.Sprintf("metrics update error: %v", err))
		}
	}

	backing := d.keepFileDevicesBacked(ctx, lvgs)
	d.metrics.UpdateFileDeviceMetrics(lvgs, d.collectFileDeviceUsage(ctx, lvgs), backing)
}

func losesDevice(lvg v1alpha1.LVMVolumeGroup, candidate internal.LVMVolumeGroupCandidate) bool {
	for _, node := range lvg.Status.Nodes {
		for _, old := range node.Devices {
			if !slices.ContainsFunc(candidate.Nodes[node.Name], func(dev internal.LVMVGDevice) bool {
				return dev.BlockDevice == old.BlockDevice
			}) {
				return true
			}
		}
	}
	return false
}

func (d *Discoverer) GetAPILVMVolumeGroups(ctx context.Context) (map[string]v1alpha1.LVMVolumeGroup, error) {
	lvgList := &v1alpha1.LVMVolumeGroupList{}

	start := time.Now()
	err := d.cl.List(ctx, lvgList)
	d.metrics.APIMethodsDuration(DiscovererName, "list").Observe(d.metrics.GetEstimatedTimeInSeconds(start))
	d.metrics.APIMethodsExecutionCount(DiscovererName, "list").Inc()
	if err != nil {
		d.metrics.APIMethodsErrors(DiscovererName, "list").Inc()
		return nil, fmt.Errorf("[GetApiLVMVolumeGroups] unable to list LVMVolumeGroups, err: %w", err)
	}

	lvgs := make(map[string]v1alpha1.LVMVolumeGroup, len(lvgList.Items))
	for _, lvg := range lvgList.Items {
		lvgs[lvg.Name] = lvg
	}

	return lvgs, nil
}

// ReconcileUnhealthyLVMVolumeGroups turns LVMVolumeGroup resources without VG or ThinPools to NotReady.
func (d *Discoverer) ReconcileUnhealthyLVMVolumeGroups(
	ctx context.Context,
	candidates []internal.LVMVolumeGroupCandidate,
	lvgs map[string]v1alpha1.LVMVolumeGroup,
) ([]internal.LVMVolumeGroupCandidate, error) {
	log := d.log

	candidateMap := make(map[string]internal.LVMVolumeGroupCandidate, len(candidates))
	for _, candidate := range candidates {
		candidateMap[candidate.ActualVGNameOnTheNode] = candidate
	}
	vgNamesToSkip := make(map[string]struct{}, len(candidates))
	pvs, _ := d.sdsCache.GetPVs()
	vgs, _ := d.sdsCache.GetVGs()

	var err error
	for _, lvg := range lvgs {
		// During teardown the UUID and disk list identify what was removed.
		// A new VG under the same name must not replace either of them.
		if lvg.DeletionTimestamp != nil && hasVGRemoval(&lvg) {
			vgNamesToSkip[lvg.Spec.ActualVGNameOnTheNode] = struct{}{}
			continue
		}
		// this means VG was actually created on the node before
		if len(lvg.Status.VGUuid) > 0 {
			scanMessage := ""
			missingVGMessage := ""
			missingPools := make(map[string]string)
			candidate, exist := candidateMap[lvg.Spec.ActualVGNameOnTheNode]
			if fileGroupMismatch(&lvg, candidate.VGUUID) && !utils.VGTakenBack(&lvg, vgs) {
				missingVGMessage = fileGroupMessage(&lvg, candidate.VGUUID)
				scanMessage = missingVGMessage
			} else if !exist {
				log.Warn(fmt.Sprintf("the LVMVolumeGroup %s misses its VG %s", lvg.Name, lvg.Spec.ActualVGNameOnTheNode))
				missingVGMessage = fmt.Sprintf("Unable to find VG %s (it should be created with special tag %s)", lvg.Spec.ActualVGNameOnTheNode, internal.LVMTags[0])
				if utils.VGTakenBack(&lvg, vgs) {
					missingVGMessage = utils.VGTakenBackMessage(&lvg)
				}
				scanMessage = appendPoolMessage(scanMessage, missingVGMessage)
			} else if candidate.Partial {
				// The partial VG path also marks unreported pools unavailable.
				continue
			} else if lost := pvsGoneFromVG(lvg, candidate, pvs); len(lost) > 0 {
				// The thin pools of the status can be gone or smaller together with
				// these Physical Volumes, and the reconciler creates them again only
				// from a status that no longer names the devices.
				log.Warn(fmt.Sprintf("the Physical Volumes of the BlockDevices %s are no longer in VG %s, the status of the LVMVolumeGroup %s is updated from the node", strings.Join(lost, ", "), candidate.ActualVGNameOnTheNode, lvg.Name))
			} else {
				// candidate exists, check thin pools
				candidateTPs := make(map[string]internal.ThinPoolInput, len(candidate.StatusThinPools))
				for _, tp := range candidate.StatusThinPools {
					candidateTPs[tp.LV.LVName] = tp
				}

				specTPs := make(map[string]struct{}, len(lvg.Spec.ThinPools))
				for _, tp := range lvg.Spec.ThinPools {
					specTPs[tp.Name] = struct{}{}
				}

				// take thin-pools from status instead of spec to prevent miss never-created ones
				for _, statusTp := range lvg.Status.ThinPools {
					if candidateTp, exist := candidateTPs[statusTp.Name]; !exist {
						// A pool dropped from spec.thinPools is removed from the node
						// once it is empty, so its absence is the expected outcome.
						// Reporting it would take the LVMVolumeGroup out of the
						// reconcile for an expected removal. FiguresPublisher drops
						// the stale row from status.thinPools.
						if _, inSpec := specTPs[statusTp.Name]; !inSpec {
							continue
						}
						log.Warn(fmt.Sprintf("the LVMVolumeGroup %s misses its ThinPool %s", lvg.Name, statusTp.Name))
						missingPools[statusTp.Name] = fmt.Sprintf("Unable to find ThinPool %s", statusTp.Name)
						scanMessage = appendPoolMessage(scanMessage, missingPools[statusTp.Name])
					} else {
						extentSize := extentSizeForThinPoolAlign(&lvg, nil)
						vgTpDiff := candidate.VGSize.Value() - statusTp.ActualSize.Value()
						isFullVG := vgTpDiff >= 0 && vgTpDiff <= extentSize.Value()
						if !isFullVG && candidateTp.LV.LVSize.Value()+extentSize.Value() < statusTp.ActualSize.Value() {
							log.Warn(fmt.Sprintf("the LVMVolumeGroup %s ThinPool %s size %s is less than status one %s", lvg.Name, statusTp.Name, candidateTp.LV.LVSize.String(), statusTp.ActualSize.String()))
							scanMessage = appendPoolMessage(scanMessage, fmt.Sprintf("ThinPool %s on the node has size %s which is less than status one %s", statusTp.Name, candidateTp.LV.LVSize.String(), statusTp.ActualSize.String()))
						}
					}
				}
			}

			if scanMessage != "" {
				// Publish the failure and its pool flags together. Mutate the current
				// rows by name so a conflict retry keeps newer figures and other fields.
				_, err = d.lvgCl.UpdateLVGStatusIfCurrent(ctx, &lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
					for i := range fresh.Status.ThinPools {
						pool := &fresh.Status.ThinPools[i]
						message := missingVGMessage
						if message == "" {
							message = missingPools[pool.Name]
							// A concurrent spec update may have made this absence expected.
							if !slices.ContainsFunc(fresh.Spec.ThinPools, func(spec v1alpha1.LVMVolumeGroupThinPoolSpec) bool { return spec.Name == pool.Name }) {
								continue
							}
						}
						if message != "" {
							pool.Ready = false
							pool.Message = message
							// Nothing measures a missing pool: a
							// CriticalNotExtendable published for it stays
							// until a measurement judges it again, as the
							// figures publisher keeps it
							// (thinPoolStatuses); any other verdict is
							// Unknown.
							if pool.MetadataVerdict != v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable {
								pool.MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictUnknown
							}
						}
					}
					conditions.Set(&fresh.Status.Conditions, metav1.Condition{Type: internal.TypeVGReady, Status: metav1.ConditionFalse,
						ObservedGeneration: fresh.Generation, Reason: internal.ReasonScanFailed, Message: conditions.TruncateMessage(scanMessage)})
				})
				if err != nil {
					log.Error(fmt.Sprintf("unable to update the LVMVolumeGroup %s", lvg.Name), logger.Err(err))
					return nil, err
				}

				if !fileGroupMismatch(&lvg, candidate.VGUUID) {
					log.Warn(fmt.Sprintf("the LVMVolumeGroup %s and its data object will be removed from the reconcile due to unhealthy states", lvg.Name))
				}
				// Keyed off the resource, not off the candidate. In the branch above
				// that reports a missing Volume Group the candidate is the zero value
				// the map lookup returned, so this used to record the empty string —
				// which skips nothing, and left the very LVMVolumeGroup just marked
				// unhealthy in the reconcile. Where a candidate does exist the two
				// names are equal by construction: candidateMap is keyed by
				// ActualVGNameOnTheNode and looked up by this same field.
				vgNamesToSkip[lvg.Spec.ActualVGNameOnTheNode] = struct{}{}
			}
		}
	}

	for _, lvg := range lvgs {
		if _, shouldSkip := vgNamesToSkip[lvg.Spec.ActualVGNameOnTheNode]; shouldSkip {
			if !fileGroupMismatch(&lvg, candidateMap[lvg.Spec.ActualVGNameOnTheNode].VGUUID) {
				log.Warn(fmt.Sprintf("remove the LVMVolumeGroup %s from the reconcile", lvg.Name))
			}
			delete(lvgs, lvg.Spec.ActualVGNameOnTheNode)
		}
	}

	// slices.DeleteFunc rather than append-in-place while ranging: `range` fixes the
	// slice header once, and the append rewrites the same backing array, so every
	// removal shifted the elements the loop had not reached yet and it skipped the
	// one after each. Two adjacent unhealthy Volume Groups meant the second stayed
	// in the reconcile — see 100 Go Mistakes #30, "Ignoring how arguments are
	// evaluated in range loops". It matters more now than it did: these candidates
	// are the input to the unnamed-PV budget below.
	candidates = slices.DeleteFunc(candidates, func(c internal.LVMVolumeGroupCandidate) bool {
		if _, shouldSkip := vgNamesToSkip[c.ActualVGNameOnTheNode]; shouldSkip {
			d.log.Debug(fmt.Sprintf("remove the data object for VG %s from the reconcile", c.ActualVGNameOnTheNode))
			return true
		}

		return false
	})

	return candidates, nil
}

// pvsGoneFromVG returns the BlockDevices of the status whose Physical Volumes were
// removed from the Volume Group. A Physical Volume that is only missing is not one of
// them: LVM keeps it in the group, reports it with its UUID, and the group is not
// healthy.
func pvsGoneFromVG(lvg v1alpha1.LVMVolumeGroup, candidate internal.LVMVolumeGroupCandidate, pvs []internal.PVData) []string {
	if candidate.Health != internal.LVMVGHealthOperational || candidate.VGUUID != lvg.Status.VGUuid {
		return nil
	}
	inVG := make(map[string]struct{})
	for _, pv := range pvs {
		if pv.VGUuid == candidate.VGUUID {
			inVG[pv.PVUuid] = struct{}{}
		}
	}
	// A Volume Group has a Physical Volume, so this listing is not of its time.
	if len(inVG) == 0 {
		return nil
	}

	var gone []string
	for _, node := range lvg.Status.Nodes {
		for _, device := range node.Devices {
			if _, ok := inVG[device.PVUuid]; !ok && device.PVUuid != "" {
				gone = append(gone, device.BlockDevice)
			}
		}
	}
	return gone
}

func (d *Discoverer) GetLVMVolumeGroupCandidates(ctx context.Context, bds map[string]v1alpha1.BlockDevice) ([]internal.LVMVolumeGroupCandidate, error) {
	log := d.log

	vgs, vgErrs := d.sdsCache.GetVGs()
	vgWithTag := filterManagedVGs(vgs)
	candidates := make([]internal.LVMVolumeGroupCandidate, 0, len(vgWithTag))

	// If there is no VG with our tag, then there is no any candidate.
	if len(vgWithTag) == 0 {
		return candidates, nil
	}

	// If vgErrs is not empty, that means we have some problems on vgs, so we need to identify unhealthy vgs.
	var vgIssues map[string]string
	if vgErrs.Len() != 0 {
		log.Warn("some errors have been occurred while executing vgs command")
		vgIssues = d.sortVGIssuesByVG(d.log, vgWithTag)
	}

	pvs, pvErrs := d.sdsCache.GetPVs()
	if len(pvs) == 0 {
		err := errors.New("no PV found")
		d.log.Error("no PV was found, but VG with tags are not empty", logger.Err(err))
		return nil, err
	}

	// If pvErrs is not empty, that means we have some problems on vgs, so we need to identify unhealthy vgs.
	var pvIssues map[string][]string
	if pvErrs.Len() != 0 {
		log.Warn("some errors have been occurred while executing pvs command")
		pvIssues = d.sortPVIssuesByVG(d.log, pvs)
	}

	lvs, lvErrs := d.sdsCache.GetLVs()
	var thinPools []internal.LVData
	if len(lvs) > 0 {
		// Filter LV to get only thin pools as we do not support thick for now.
		thinPools = getThinPools(lvs)
	}

	// If lvErrs is not empty, that means we have some problems on vgs, so we need to identify unhealthy vgs.
	var lvIssues map[string]map[string]string
	if lvErrs.Len() != 0 {
		log.Warn("some errors have been occurred while executing lvs command")
		lvIssues = d.sortThinPoolIssuesByVG(ctx, d.log, thinPools)
	}

	// Sort PV,BlockDevices and LV by VG to fill needed information for LVMVolumeGroup resource further.
	sortedPVs := sortPVsByVG(pvs, vgWithTag)
	sortedBDs := sortBlockDevicesByVG(bds, vgWithTag, d.cfg.NodeName)
	log.Trace(fmt.Sprintf("BlockDevices: %+v", bds))
	log.Trace(fmt.Sprintf("sorted BlockDevices: %+v", sortedBDs))
	sortedThinPools := sortThinPoolsByVG(thinPools, vgWithTag)
	sortedLVByThinPool := sortLVByThinPool(lvs)
	d.poolSource.setIssues(lvIssues, vgWithTag)

	for _, vg := range vgWithTag {
		allocateSize := getVGAllocatedSize(vg)
		health, message := checkVGHealth(vgIssues, pvIssues, lvIssues, vg)

		lvgName, fromTag, nameUsable := lvgNameForCandidate(vg)
		if !nameUsable {
			log.Warn(fmt.Sprintf("VG %s is tagged %s=%q, which is not a usable LVMVolumeGroup name; generating one instead",
				vg.VGName, internal.LVMVolumeGroupTag, lvgName))
			lvgName, fromTag = generateLVMVGName(), false
		}

		_, ownerTag := utils.ReadValueFromTags(vg.VGTags, internal.LVMVolumeGroupTag)
		candidate := internal.LVMVolumeGroupCandidate{
			LVMVGName:             lvgName,
			LVMVGNameGenerated:    !fromTag,
			OwnerTag:              ownerTag,
			Finalizers:            internal.Finalizers,
			ActualVGNameOnTheNode: vg.VGName,
			BlockDevicesNames:     getBlockDevicesNames(sortedBDs, vg),
			SpecThinPools:         getSpecThinPools(sortedThinPools, vg),
			Type:                  getVgType(vg),
			AllocatedSize:         *resource.NewQuantity(allocateSize.Value(), resource.BinarySI),
			Health:                health,
			Message:               message,
			StatusThinPools:       poolInputs(sortedThinPools, sortedLVByThinPool, vg, lvIssues, lvs),
			VGSize:                *resource.NewQuantity(vg.VGSize.Value(), resource.BinarySI),
			VGFree:                *resource.NewQuantity(vg.VGFree.Value(), resource.BinarySI),
			VGUUID:                vg.VGUUID,
			ExtentSize:            *resource.NewQuantity(vg.VGExtentSize.Value(), resource.BinarySI),
		}
		var fileDevicesKnown bool
		candidate.Nodes, candidate.FileDeviceNodes, fileDevicesKnown, candidate.UnnamedPVs = d.configureCandidateNodeDevices(ctx, sortedPVs, sortedBDs, vg, d.cfg.NodeName)
		candidate.FileDeviceStateUnknown = !fileDevicesKnown
		candidate.Partial = utils.IsVGPartial(vg.VGAttr) || slices.Contains(candidate.UnnamedPVs, missingPVName)
		if candidate.Partial {
			// A missing disk is a failure even when LVM emitted no warnings.
			candidate.Health = internal.LVMVGHealthNonOperational
			for _, pv := range sortedPVs[vg.VGName+vg.VGUUID] {
				if pv.PVName == missingPVName && pv.PVUuid != "" {
					candidate.MissingPVUUIDs = append(candidate.MissingPVUUIDs, pv.PVUuid)
				}
			}
			slices.Sort(candidate.MissingPVUUIDs)
			candidate.Message = missingPVMessage(candidate)
			setPartialPoolHealth(&candidate, lvs)
		}

		candidates = append(candidates, candidate)
	}

	return candidates, nil
}

// anyUnnamedPVWithinBudget reports whether any candidate carries a Physical Volume
// whose absence from the BlockDevice list is still young enough for a fresh read to
// be worth its cost.
//
// passes holds the counts the previous pass left behind, so a PV at
// maxUnnamedPVPasses there is one whose count reaches maxUnnamedPVPasses+1 here —
// the pass on which the retry stops. The predicate is therefore the same one
// trackUnnamedPVs applies, evaluated one pass earlier.
//
// One consequence is worth naming: the pass that gives up is itself outside the
// budget, so it decides on the cached list. That is deliberate rather than
// overlooked — twelve passes in, the informer cache has long since caught up with
// a write that takes one of them, and paying for an uncached list of every
// BlockDevice in the cluster to confirm a verdict the previous eleven already
// reached is the cost this budget exists to refuse.
//
// A candidate whose file devices could not all be classified does not count, and
// that exclusion is what keeps the budget a budget. The loop skips such a
// candidate before it publishes anything, so a fresher BlockDevice list cannot
// change what this pass does with it; and the same skip happens before
// trackUnnamedPVs, so the counts this function reads are restarted for it on every
// pass. Left in, a probe that flaps would therefore buy an uncached list and a
// second full candidate build — a losetup call per loop Physical Volume among them
// — every pass, for as long as it flaps, which is exactly the unbounded cost
// maxUnnamedPVPasses exists to end.
//
// What that gives up is small and self-correcting: the rebuild re-runs the probes,
// so it could have turned FileDeviceStateUnknown back off a pass earlier than the
// requeue does on its own. That branch requeues unconditionally, so "a pass
// earlier" is one scan interval.
func anyUnnamedPVWithinBudget(candidates []internal.LVMVolumeGroupCandidate, passes map[string]int) bool {
	for _, candidate := range candidates {
		if candidate.FileDeviceStateUnknown {
			continue
		}

		for _, pv := range candidate.UnnamedPVs {
			if pv != missingPVName && passes[unnamedPVKey(candidate.ActualVGNameOnTheNode, pv)] < maxUnnamedPVPasses {
				return true
			}
		}
	}

	return false
}

// rebuildCandidatesFromAPIServer lists BlockDevices straight from the API server,
// skipping the informer cache, and builds the candidates again from that list.
//
// It costs a full rebuild, host commands for file devices included, which is why
// the caller only reaches for it once a candidate has come out incomplete. On the
// pass that follows a Volume Group's creation or extension that is a fair trade
// against waiting out a scan interval — or, before this discoverer requeued for a
// missing BlockDevice at all, against waiting for a udev event that never comes.
func (d *Discoverer) rebuildCandidatesFromAPIServer(ctx context.Context) ([]internal.LVMVolumeGroupCandidate, error) {
	// Selected by node, and server-side. The cached read above lists every
	// BlockDevice in the cluster, which costs nothing extra because the informer
	// holds them all anyway; this one goes straight to the API server, from every
	// agent, so the same list would be a real request per node — and none of the
	// devices of another node can name a Physical Volume of this one.
	//
	// The value has to be the one the writer wrote, hence internal.BlockDeviceLabelValue
	// rather than the node name: newBlockDeviceLabels slugs it.
	selector := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			internal.HostNameLabelKey: internal.BlockDeviceLabelValue(d.cfg.NodeName),
		},
	}

	// A stale miss can take a healthy VG out of service as NodeNotDescribed.
	// This read avoids that delay. An incomplete candidate already blocks
	// import and selector backfill until every PV is named.
	blockDevices, err := d.bdAPICl.GetAPIBlockDevices(ctx, uncachedDiscovererName, selector)
	if err != nil {
		return nil, fmt.Errorf("unable to list BlockDevices from the API server: %w", err)
	}

	candidates, err := d.GetLVMVolumeGroupCandidates(ctx, blockDevices)
	if err != nil {
		return nil, fmt.Errorf("unable to rebuild the LVMVolumeGroup candidates: %w", err)
	}

	return candidates, nil
}

// replaceWithRebuilt returns candidates with each entry replaced by its rebuilt
// counterpart, matched by the Volume Group's name on this node, and reports the
// Volume Groups whose rebuilt counterpart was refused.
//
// Not the rebuilt slice itself. It is built from the node's Volume Groups afresh,
// so taking it wholesale would put back every candidate this pass has already
// dropped — a Volume Group whose name is used twice on the node, or one whose
// LVMVolumeGroup ReconcileUnhealthyLVMVolumeGroups has just marked unhealthy —
// and the loop below would act on it after all.
//
// A candidate with no counterpart keeps the view it came with: the two reads are
// moments apart, and a Volume Group that disappeared between them is the next
// pass's business, not this one's to guess at.
//
// The re-read may only fill gaps, never open them, and that verdict is reached per
// Volume Group because per Volume Group is the grain everything downstream is
// decided at: the number of unnamed Physical Volumes of ONE candidate decides
// whether that candidate's status.nodes is published and whether its
// spec.blockDeviceSelector is derived, and a selector once written is never
// widened. Taken over the node's total instead, one Volume Group's gain pays for
// another's loss — vg-a going from two unnamed Physical Volumes to one while vg-b
// goes from none to one leaves the total unchanged, and vg-b is published
// describing less of the node than the cache had described. Nothing about the two
// Volume Groups makes that trade, so nothing should be able to make it for them.
//
// Refusing is not hypothetical: the re-read selects by the node label the
// block-device discoverer writes, so a device whose labels predate an upgrade is
// missing from it, and a BlockDevice deleted between the two reads is missing from
// it too.
func replaceWithRebuilt(candidates, rebuilt []internal.LVMVolumeGroupCandidate) (merged []internal.LVMVolumeGroupCandidate, refused []string) {
	byVGName := make(map[string]internal.LVMVolumeGroupCandidate, len(rebuilt))
	for _, candidate := range rebuilt {
		byVGName[candidate.ActualVGNameOnTheNode] = candidate
	}

	merged = make([]internal.LVMVolumeGroupCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		fresh, found := byVGName[candidate.ActualVGNameOnTheNode]
		switch {
		case !found:
			merged = append(merged, candidate)
		case describesLessOfTheNode(fresh, candidate):
			refused = append(refused, candidate.ActualVGNameOnTheNode)
			merged = append(merged, candidate)
		default:
			merged = append(merged, fresh)
		}
	}

	return merged, refused
}

// describesLessOfTheNode reports whether the rebuilt view of a Volume Group says
// less about the node than the cached one did, in any of the ways that decide what
// the pass is allowed to do with it.
//
// Not just the unnamed Physical Volumes, even though those are what the re-read is
// for. rebuildCandidatesFromAPIServer goes through GetLVMVolumeGroupCandidates
// again, which re-runs the file-device probes — nsenter and readlink on the node,
// each under CmdDeadlineDuration. One of them not answering the second time is
// enough to make the rebuilt candidate worse in a way len(UnnamedPVs) cannot see:
//
//   - FileDeviceStateUnknown flips to true, and the discovery loop skips such a
//     candidate before it publishes anything — so a pass that could have written
//     the status from the cached view writes nothing, only because it also asked
//     the API server. That same skip happens before trackUnnamedPVs, so the
//     unnamed-PV budget restarts too, and a probe that flaps keeps it from ever
//     reaching maxUnnamedPVPasses;
//   - FileDeviceNodes or Nodes comes back shorter, which can take a candidate that
//     described the node down to one that describes nothing of it — and that is
//     the case handleUnnamedPVs answers with ReasonNodeNotDescribed, which is
//     deliberately not among the controller's acceptableReasons and therefore
//     takes the LVMVolumeGroup out of Ready.
//
// Cheaper than it looks: this only runs for a Volume Group the pass has already
// found incomplete, and only within the budget.
func describesLessOfTheNode(fresh, cached internal.LVMVolumeGroupCandidate) bool {
	return len(fresh.UnnamedPVs) > len(cached.UnnamedPVs) ||
		(fresh.FileDeviceStateUnknown && !cached.FileDeviceStateUnknown) ||
		countDevices(fresh.Nodes) < countDevices(cached.Nodes) ||
		countFileDevices(fresh.FileDeviceNodes) < countFileDevices(cached.FileDeviceNodes)
}

// countDevices counts the block devices a candidate describes across every node it
// names — which for a candidate built by this discoverer is one, but counting the
// map's length instead would compare "how many nodes" and miss a node that lost a
// device.
func countDevices(nodes map[string][]internal.LVMVGDevice) int {
	var count int
	for _, devices := range nodes {
		count += len(devices)
	}

	return count
}

func countFileDevices(nodes map[string][]internal.LVMVGFileDevice) int {
	var count int
	for _, devices := range nodes {
		count += len(devices)
	}

	return count
}

// refreshUnnamedPVsFromAPIServer re-reads the BlockDevices straight from the API
// server when a candidate came out of the cached read incomplete, and takes the
// fresh view of each Volume Group it describes no worse than the cache did.
//
// Taking a worse view is the failure this guards against, and it is not
// hypothetical: the read is selected by a label the block-device discoverer writes,
// so a device whose labels have not been rewritten since an upgrade is absent from
// it, and a BlockDevice deleted between the two reads is absent from it too. Both
// would hand the loop below MORE unnamed Physical Volumes than the cache had — and
// that number is what decides whether status.nodes is published at all and whether
// a spec.blockDeviceSelector is derived. A later pass can repair status, but
// cannot widen a selector once written.
//
// "Worse" is not only the unnamed Physical Volumes, because the rebuild is a whole
// second candidate rather than a fresh BlockDevice list grafted onto the first: it
// re-runs the file-device probes as well, and one of those failing this time makes
// the rebuilt candidate unpublishable in a way the PV count does not show. See
// describesLessOfTheNode.
//
// The verdict is per Volume Group, not over the node's total — see
// replaceWithRebuilt for why summing them lets one Volume Group's gain pay for
// another's loss.
func (d *Discoverer) refreshUnnamedPVsFromAPIServer(
	ctx context.Context,
	candidates []internal.LVMVolumeGroupCandidate,
	previousUnnamedPVPasses map[string]int,
) []internal.LVMVolumeGroupCandidate {
	log := d.log

	if !anyUnnamedPVWithinBudget(candidates, previousUnnamedPVPasses) {
		return candidates
	}

	rebuilt, err := d.rebuildCandidatesFromAPIServer(ctx)
	if err != nil {
		// Keep the candidates built from the cached list: they still carry their
		// unnamed PVs, so the loop below reports them and retries, which is what a
		// failed re-read should lead to anyway.
		log.Warn(fmt.Sprintf("unable to re-read BlockDevices from the API server, keeping the cached view: %v", err))
		return candidates
	}

	merged, refused := replaceWithRebuilt(candidates, rebuilt)
	if len(refused) > 0 {
		log.Warn(fmt.Sprintf("the rebuilt candidate describes less of this node than the cached one did for the Volume Group(s) %s, keeping the cached view of those",
			strings.Join(refused, ", ")))
	}

	return merged
}

// CreateLVMVolumeGroupByCandidate imports a Volume Group the node carries but no
// LVMVolumeGroup describes yet.
//
// created says whether the resource reached the API server. Several conditions
// postpone an import — a Physical Volume with no BlockDevice, a Volume Group with
// neither BlockDevices nor file devices — and postponing is not an error: the next
// pass tries again, and nothing is wrong with the node. The caller has to be able
// to tell the two apart, because the returned object exists only in memory when
// created is false, and writing conditions on it fails with NotFound — an error
// that says nothing about what actually happened and requeues the pass under no
// budget at all.
func (d *Discoverer) CreateLVMVolumeGroupByCandidate(
	ctx context.Context,
	candidate internal.LVMVolumeGroupCandidate,
) (lvmVolumeGroup *v1alpha1.LVMVolumeGroup, created bool, err error) {
	log := d.log

	// Reconstruct spec.fileDevices from the backing files found on the node. The
	// basename encodes the owning LVMVolumeGroup and the entry name, and the
	// PV size gives the size, so a file-backed Volume Group can be re-adopted
	// after its resource is lost — the same automatic import that block-backed
	// VGs tagged storage.deckhouse.io/enabled=true already get.
	specFileDevices, err := d.buildSpecFileDevicesFromCandidate(ctx, candidate)
	if err != nil {
		return nil, false, err
	}

	lvmVolumeGroup = &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:            candidate.LVMVGName,
			OwnerReferences: []metav1.OwnerReference{},
			Finalizers:      candidate.Finalizers,
		},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: candidate.ActualVGNameOnTheNode,
			BlockDeviceSelector:   configureBlockDeviceSelector(candidate),
			ThinPools:             convertSpecThinPools(candidate.SpecThinPools),
			Type:                  candidate.Type,
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: d.cfg.NodeName},
			FileDevices:           specFileDevices,
		},
		// No status.thinPools: the figures publisher writes them
		// (FiguresPublisher), on the pass the discovery wakes.
		Status: v1alpha1.LVMVolumeGroupStatus{
			AllocatedSize: candidate.AllocatedSize,
			Nodes:         convertLVMVGNodes(candidate.Nodes, candidate.FileDeviceNodes),
			VGSize:        candidate.VGSize,
			VGUuid:        candidate.VGUUID,
			VGFree:        candidate.VGFree,
			ExtentSize:    candidate.ExtentSize,
		},
	}

	// A Volume Group still waits for all of its block devices: importing it while
	// some are undiscovered derives a blockDeviceSelector that does not cover the
	// whole VG, and nothing widens a selector afterwards —
	// hasEmptyBlockDeviceSelector stops being true the moment one is written, so the
	// omitted device is omitted permanently.
	//
	// This is what the loop over candidate.Nodes here used to be for, testing
	// dev.BlockDevice == "". It could not work: configureCandidateNodeDevices drops
	// a Physical Volume it cannot name instead of emitting a device with an empty
	// BlockDevice, so every device it does emit carries one — the field is assigned
	// in exactly one place, from bd.Name after a successful lookup.
	// candidate.UnnamedPVs is the signal the guard was reaching for.
	//
	// The discoverer's loop declines to publish such a candidate before it gets
	// here (see handleUnnamedPVs), which is what keeps the retry bounded — reaching
	// this return would requeue through the failed condition write below. The check
	// stays so the exported call is correct on its own.
	if len(candidate.UnnamedPVs) > 0 {
		log.Warn(fmt.Sprintf("the Physical Volumes %s of VG %s have no BlockDevice resource; postponing the import so the derived blockDeviceSelector covers the whole VG",
			strings.Join(candidate.UnnamedPVs, ", "), candidate.ActualVGNameOnTheNode))
		return lvmVolumeGroup, false, nil
	}

	// A Volume Group built entirely on file devices has no BlockDevices by design;
	// waiting for them would postpone its import forever.
	if len(candidate.BlockDevicesNames) == 0 {
		if len(specFileDevices) == 0 {
			log.Warn(fmt.Sprintf("no BlockDevices found for VG %s, postponing LVMVolumeGroup creation until BlockDevices are discovered", candidate.ActualVGNameOnTheNode))
			return lvmVolumeGroup, false, nil
		}
		log.Info(fmt.Sprintf("VG %s is backed by %d file device(s) and no BlockDevices; importing it", candidate.ActualVGNameOnTheNode, len(specFileDevices)))
	}

	start := time.Now()
	err = d.cl.Create(ctx, lvmVolumeGroup)
	d.metrics.APIMethodsDuration(DiscovererName, "create").Observe(d.metrics.GetEstimatedTimeInSeconds(start))
	d.metrics.APIMethodsExecutionCount(DiscovererName, "create").Inc()
	if err != nil {
		d.metrics.APIMethodsErrors(DiscovererName, "create").Inc()
		return nil, false, fmt.Errorf("unable to create LVMVolumeGroup, err: %w", err)
	}

	return lvmVolumeGroup, true, nil
}

func (d *Discoverer) UpdateLVMVolumeGroupByCandidate(
	ctx context.Context,
	lvg *v1alpha1.LVMVolumeGroup,
	candidate internal.LVMVolumeGroupCandidate,
) error {
	log := d.log
	// The caller hands in the group it matched to the candidate by node and
	// Volume Group, so this never holds; were it to, writing the spec of
	// another group from this candidate must not pass for success.
	if lvg.Spec.Local.NodeName != d.cfg.NodeName || lvg.Spec.ActualVGNameOnTheNode != candidate.ActualVGNameOnTheNode {
		return fmt.Errorf("the LVMVolumeGroup %s (node %s, Volume Group %s) is not the one of the candidate (node %s, Volume Group %s)",
			lvg.Name, lvg.Spec.Local.NodeName, lvg.Spec.ActualVGNameOnTheNode, d.cfg.NodeName, candidate.ActualVGNameOnTheNode)
	}

	// The one write to spec in this file, and it happens once: candidate.UnnamedPVs
	// has to be empty for it, because BlockDevicesNames is built by the same match
	// that left those Physical Volumes unnamed. Backfilling from an incomplete
	// candidate writes a selector that does not cover the whole Volume Group, and
	// hasEmptyBlockDeviceSelector is false from then on, so there is no second
	// chance to widen it. What the operator would see instead is
	// VGConfigurationApplied=False, "these BlockDevices no longer match the
	// blockDeviceSelector", for as long as the resource exists — under a reason the
	// controller keeps in service, so quietly.
	if len(candidate.BlockDevicesNames) > 0 && len(candidate.UnnamedPVs) == 0 && hasEmptyBlockDeviceSelector(lvg) {
		log.Warn(fmt.Sprintf("the LVMVolumeGroup %s has an empty blockDeviceSelector, updating it with discovered BlockDevices", lvg.Name))
		lvg.Spec.BlockDeviceSelector = configureBlockDeviceSelector(candidate)
		if err := d.cl.Update(ctx, lvg); err != nil {
			return fmt.Errorf("[UpdateLVMVolumeGroupByCandidate] unable to fix empty blockDeviceSelector for LVMVolumeGroup %s: %w", lvg.Name, err)
		}
	}

	// Check if VG has some problems
	if candidate.Health == internal.NonOperational {
		log.Warn(fmt.Sprintf("candidate for LVMVolumeGroup %s has NonOperational health, message %s. Update the VGReady condition to False", lvg.Name, candidate.Message))
		updErr := d.lvgCl.UpdateLVGConditionIfCurrent(ctx, lvg, metav1.ConditionFalse, internal.TypeVGReady, internal.ReasonScanFailed, candidate.Message)
		if updErr != nil {
			log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGReady, lvg.Name), logger.Err(updErr))
		}
		return updErr
	}

	start := time.Now()
	// The versioned status update protects concurrent condition and number writers.
	// Reads use the manager client: no irreversible action depends on an absence.
	updated, err := d.lvgCl.UpdateLVGStatusIfCurrent(ctx, lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
		// A conflict retry can see the first UUID recorded after candidate selection.
		if fileGroupMismatch(fresh, candidate.VGUUID) {
			return
		}
		fresh.Status.AllocatedSize = candidate.AllocatedSize
		// Once a PV is confirmed removed, a missing pool must not keep
		// the size of its predecessor across a recreation on a smaller VG.
		if d.sdsCache != nil && losesDevice(*fresh, candidate) {
			pvs, _ := d.sdsCache.GetPVs()
			if len(pvsGoneFromVG(*fresh, candidate, pvs)) > 0 {
				fresh.Status.ThinPools = slices.DeleteFunc(fresh.Status.ThinPools, func(row v1alpha1.LVMVolumeGroupThinPoolStatus) bool {
					return !slices.ContainsFunc(candidate.StatusThinPools, func(pool internal.ThinPoolInput) bool { return pool.LV.LVName == row.Name })
				})
			}
		}
		// Wholesale, not merged into what is already there. Twenty lines that computed a
		// per-node merge used to sit above and were thrown away by this assignment; they
		// are gone, because the wholesale write is the invariant several decisions in
		// this file depend on. It is why a candidate that names no device at all must not
		// be published — an empty status.nodes loses the node name itself, and with it
		// the AgentReady condition the controller only sets on an LVMVolumeGroup whose
		// status.nodes names a node. Making this a merge would silently make all of that
		// reasoning wrong, so it must not be changed without revisiting
		// handleUnnamedPVs, LVMVolumeGroupCandidate.UnnamedPVs and both VGReady verdicts.
		//
		// The wholesale write covers what the discoverer describes: status.nodes and
		// the sizes and identity of the Volume Group. status.thinPools is not among
		// them. FiguresPublisher computes and replaces its rows on every pass
		// from the measurement and the topology the cache holds. MetadataExtender
		// sets only the failed extension of the metadata in them; this pass wakes
		// the publisher
		// (LVMVolumeGroupDiscoverReconcile); a second writer computing them from its
		// own scan and an older pass would put back figures the publisher had already
		// replaced. None of the reasoning above rests on the rows naming the node. The
		// VGReady update below waits for their names before allowing readiness.
		// ReconcileUnhealthyLVMVolumeGroups reads them to find a pool gone from the node
		// and marks unreadable rows without recomputing their figures.
		//
		// One exception to "the publisher alone writes the rows": when this write puts
		// into the status the UUID of a Volume Group recreated under the same name, it
		// resets the metadata verdict of every row to Unknown and drops every
		// metadataExtensionFailedAt, in the same write. Both are about the Volume Group
		// that is gone. The publisher keeps a CriticalNotExtendable and a failure only
		// while the status names the Volume Group it computes the rows from, and by the
		// next publication the status names the new one; left to the publisher, the
		// verdict and the failure of the old group would pass to a pool of the same
		// name in the new one, where a CriticalNotExtendable refuses every snapshot
		// for good. Reset in a write of its own after this one, the first version of
		// the status with the new UUID would still carry them. The first UUID written
		// into an empty status resets nothing.
		if fresh.Status.VGUuid != "" && fresh.Status.VGUuid != candidate.VGUUID {
			for i := range fresh.Status.ThinPools {
				row := &fresh.Status.ThinPools[i]
				row.MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictUnknown
				row.MetadataExtensionFailedAt = nil
				// The next publisher will already see the new UUID. It must
				// not reuse the previous group's OnDemand window.
				if !row.PotentialSize.IsZero() {
					row.PotentialSize = resource.Quantity{}
					available, err := utils.GetThinPoolAvailableSpace(row.ActualSize, row.AllocatedSize, row.AllocationLimit)
					if err != nil {
						available = resource.Quantity{}
					}
					row.AvailableSpace = available
				}
			}
		}
		fresh.Status.Nodes = convertLVMVGNodes(candidate.Nodes, candidate.FileDeviceNodes)
		fresh.Status.VGSize = candidate.VGSize
		fresh.Status.VGFree = candidate.VGFree
		fresh.Status.VGUuid = candidate.VGUUID
		fresh.Status.ExtentSize = candidate.ExtentSize
	})
	d.metrics.APIMethodsDuration(DiscovererName, "update").Observe(d.metrics.GetEstimatedTimeInSeconds(start))
	d.metrics.APIMethodsExecutionCount(DiscovererName, "update").Inc()
	if err != nil {
		d.metrics.APIMethodsErrors(DiscovererName, "update").Inc()
		return fmt.Errorf("unable to update LVMVolumeGroup %s: %w", lvg.Name, err)
	}
	if !updated {
		return nil
	}

	// The status that was just written is the published one, so the verdict is about
	// it: an unnamed PV means the devices in it are not all there.
	err = d.updateVGReadyForCandidate(ctx, lvg, candidate)
	if err != nil {
		log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGReady, lvg.Name), logger.Err(err))
	}

	return err
}

// updateVGReadyForCandidate waits for the publisher's rows, including before
// an acceptable False verdict. Recheck inside the mutation so a conflict retry
// decides against the newly read rows rather than the previous attempt's rows.
func (d *Discoverer) updateVGReadyForCandidate(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, candidate internal.LVMVolumeGroupCandidate) error {
	_, err := d.lvgCl.UpdateLVGStatusIfCurrent(ctx, lvg, func(fresh *v1alpha1.LVMVolumeGroup) {
		if fileGroupMismatch(fresh, candidate.VGUUID) {
			return
		}
		status, reason, message := vgReadyForPublishedStatus(candidate)
		published := make(map[string]struct{}, len(fresh.Status.ThinPools))
		for _, pool := range fresh.Status.ThinPools {
			published[pool.Name] = struct{}{}
		}
		var missing []string
		for _, pool := range candidate.StatusThinPools {
			if _, found := published[pool.LV.LVName]; !found {
				missing = append(missing, pool.LV.LVName)
			}
		}
		if len(missing) > 0 {
			status = metav1.ConditionUnknown
			reason = internal.ReasonWaitingForThinPoolStatus
			message = fmt.Sprintf("waiting for status rows of discovered thin pools: %s", strings.Join(missing, ", "))
		}
		conditions.Set(&fresh.Status.Conditions, metav1.Condition{
			Type: internal.TypeVGReady, Status: status, ObservedGeneration: fresh.Generation,
			Reason: reason, Message: conditions.TruncateMessage(message),
		})
	})
	return err
}

// The publisher's notification can precede the informer cache update. Keep an
// interval retry until discovery actually sees the rows, even after a lost wakeup.
func waitingForThinPoolStatus(lvg *v1alpha1.LVMVolumeGroup) bool {
	ready := conditions.Get(lvg.Status.Conditions, internal.TypeVGReady)
	return ready != nil && ready.Status == metav1.ConditionUnknown && ready.Reason == internal.ReasonWaitingForThinPoolStatus
}

// vgReadyForPublishedStatus is the VGReady verdict that goes with a status.nodes
// this pass has just written — every publishing path, the create path and the
// no-diff branch that would otherwise undo what a previous pass wrote.
//
// It is False for as long as a Physical Volume of the Volume Group has no
// BlockDevice resource to name it, because the status it accompanies is then
// missing that device's entry — the write is wholesale, so a device that had an
// entry until its BlockDevice went away loses it on this same pass. It is
// deliberately the acceptable
// ReasonBlockDeviceNotFound: the figures of the Volume Group in the status were
// all refreshed this pass, and those of its thin pools follow on the pass of the
// figures publisher it wakes, and the Volume Group keeps serving its volumes, so
// the missing entry must not take it out of service. Use vgReadyForWithheldStatus where that is not
// true.
func vgReadyForPublishedStatus(candidate internal.LVMVolumeGroupCandidate) (status metav1.ConditionStatus, reason, message string) {
	// BlockDeviceNotFound keeps the group schedulable. A missing disk does not.
	if candidate.Partial || slices.Contains(candidate.UnnamedPVs, missingPVName) {
		return metav1.ConditionFalse, internal.ReasonScanFailed, missingPVMessage(candidate)
	}
	if len(candidate.UnnamedPVs) == 0 {
		return metav1.ConditionTrue, internal.ReasonUpdated, "ready to create LV"
	}

	return metav1.ConditionFalse, internal.ReasonBlockDeviceNotFound,
		unnamedPVMessage(candidate, "so status.nodes does not describe them")
}

// vgReadyForWithheldStatus is the VGReady verdict for the other case: not one
// Physical Volume could be named, so the candidate describes no node and the pass
// declined to write status.nodes at all.
//
// The two verdicts are kept apart by name rather than by a flag because the reason
// they carry is what the controller acts on, and only one of the two is meant to be
// survivable. Here the resource still shows the previous pass's status, whose free
// space nobody has re-measured, so the reason is the unacceptable
// ReasonNodeNotDescribed and the LVMVolumeGroup is meant to leave Ready and stop
// receiving new volumes until a device shows up.
func vgReadyForWithheldStatus(candidate internal.LVMVolumeGroupCandidate) (status metav1.ConditionStatus, reason, message string) {
	if candidate.Partial || slices.Contains(candidate.UnnamedPVs, missingPVName) {
		return metav1.ConditionFalse, internal.ReasonNodeNotDescribed, missingPVMessage(candidate) + " The node status may be out of date."
	}
	return metav1.ConditionFalse, internal.ReasonNodeNotDescribed,
		unnamedPVMessage(candidate, "so status.nodes does not describe this node at all and what it holds may be out of date")
}

func missingPVMessage(candidate internal.LVMVolumeGroupCandidate) string {
	message := fmt.Sprintf("Volume Group %s is partial: a disk is missing. Restore access to the missing disk and verify the Physical Volume UUIDs with pvs.", candidate.ActualVGNameOnTheNode)
	if len(candidate.MissingPVUUIDs) > 0 {
		message += " Missing Physical Volume UUIDs: " + strings.Join(candidate.MissingPVUUIDs, ", ") + "."
	}
	if len(candidate.UnnamedPVs) > 0 {
		message += " Physical Volumes without a BlockDevice: " + strings.Join(candidate.UnnamedPVs, ", ") + "."
	}
	return message
}

// unnamedPVMessage names the Physical Volumes and both ways their absence ends, so
// an operator reading the condition can tell "wait a moment" from "this device was
// filtered out and nothing will change on its own".
//
// consequence is passed in rather than selected from a bool for the same reason the
// two verdicts above are separate functions: each caller knows which case it is in,
// and a flag one of them could get wrong is a reason silently mismatched to a status.
func unnamedPVMessage(candidate internal.LVMVolumeGroupCandidate, consequence string) string {
	return fmt.Sprintf("no BlockDevice resource names the Physical Volume(s) %s of the Volume Group %s, %s. A BlockDevice appears once the block-device discoverer registers the device, which normally takes seconds; a device smaller than %s or excluded by a BlockDeviceFilter never gets one",
		strings.Join(candidate.UnnamedPVs, ", "), candidate.ActualVGNameOnTheNode, consequence, internal.BlockDeviceValidSize)
}

// reportUnnamedPVs puts the verdict on an LVMVolumeGroup whose status this pass
// declined to write, and reports whether it managed to. There is nothing to report
// on when the Volume Group has no resource yet — importing it is what the same
// pass just declined to do.
//
// Only the withheld verdict applies here, and this is the only place it is written;
// the published one belongs to whoever writes the status.
func (d *Discoverer) reportUnnamedPVs(
	ctx context.Context,
	lvgs map[string]v1alpha1.LVMVolumeGroup,
	candidate internal.LVMVolumeGroupCandidate,
) bool {
	lvg, exist := lvgs[candidate.ActualVGNameOnTheNode]
	if !exist {
		return true
	}

	status, reason, message := vgReadyForWithheldStatus(candidate)
	if err := d.lvgCl.UpdateLVGConditionIfCurrent(ctx, &lvg, status, internal.TypeVGReady, reason, message); err != nil {
		d.log.Error(fmt.Sprintf("unable to add a condition %s to the LVMVolumeGroup %s", internal.TypeVGReady, lvg.Name), logger.Err(err))
		return false
	}

	return true
}

// unnamedPVKey identifies one Physical Volume of one Volume Group on this node.
// Neither half can contain a NUL, so no pair of them can collide.
func unnamedPVKey(vgName, pvName string) string {
	return vgName + "\x00" + pvName
}

// unnamedPVVerdict is what a pass concludes about the Physical Volumes of one
// candidate that no BlockDevice names.
type unnamedPVVerdict struct {
	// retry is true while at least one of them is still within the budget.
	retry bool
	// gaveUp is true on the single pass that took the last of them out of the
	// budget, so giving up is logged once instead of every scan interval.
	gaveUp bool
	// firstSeen is true when at least one of them went unnamed on this pass rather
	// than on an earlier one. It is what decides whether the state is worth saying
	// out loud again: the set of Physical Volumes is what the message names, so a
	// new one joining an already-reported set changes what the message says, while
	// the same set reported again does not.
	firstSeen bool
	// waited is how many consecutive passes the longest-waiting of them has gone
	// unnamed. Reported rather than the constant, because overlapping retry
	// goroutines make the two diverge.
	waited int
}

// trackUnnamedPVs carries each unnamed Physical Volume's count over from the
// previous pass and records it in this pass's map.
//
// The verdict is reached per Physical Volume and only then combined, which is the
// whole point: a Volume Group can hold a PV that will never have a BlockDevice next
// to one that is a pass away from getting its own. Deciding on the longest wait
// alone — the highest count — let the first spend the second one's retry, so a disk
// added to such a Volume Group got no requeue at all and waited for a udev event
// that a settled node does not raise.
func trackUnnamedPVs(candidate internal.LVMVolumeGroupCandidate, previous, current map[string]int) unnamedPVVerdict {
	var (
		verdict      unnamedPVVerdict
		wasRetryable bool
	)

	for _, pv := range candidate.UnnamedPVs {
		if pv == missingPVName {
			continue
		}
		key := unnamedPVKey(candidate.ActualVGNameOnTheNode, pv)
		// What the previous pass concluded about this PV, so the transition can be
		// recognised without remembering it separately.
		if previous[key] <= maxUnnamedPVPasses {
			wasRetryable = true
		}

		passes := previous[key] + 1
		current[key] = passes
		if passes == 1 {
			verdict.firstSeen = true
		}
		if passes <= maxUnnamedPVPasses {
			verdict.retry = true
		}
		if passes > verdict.waited {
			verdict.waited = passes
		}
	}

	verdict.gaveUp = wasRetryable && !verdict.retry

	return verdict
}

// handleUnnamedPVs applies the retry budget to a candidate whose Physical Volumes
// are not all named by a BlockDevice, reports the state on the resource, and says
// whether the caller may publish the candidate at all.
//
// The retry exists because nothing else runs discovery again — the scanner drives it
// off udev events, and a node whose devices have settled raises none — so the "retry
// on the next iteration" the warning promises used to mean "never". The bound exists
// because the scanner runs a requeue in a goroutine that exits only when the requeue
// stops, so a PV that never gets a BlockDevice would otherwise cost a full discovery
// pass every scan interval for the lifetime of the process, once per goroutine that
// piled up.
func (d *Discoverer) handleUnnamedPVs(
	ctx context.Context,
	candidate internal.LVMVolumeGroupCandidate,
	lvgs map[string]v1alpha1.LVMVolumeGroup,
	previous, current map[string]int,
) (publish, requeue bool) {
	verdict := trackUnnamedPVs(candidate, previous, current)
	requeue = verdict.retry

	if verdict.gaveUp {
		// Once, at the transition: past here the condition on the resource is the
		// standing report, and repeating this every pass would bury it.
		//
		// It names what ends the state, because giving up the retry is the point at
		// which an operator has to do something and the condition alone does not say
		// what. Editing the BlockDeviceFilter runs a discovery pass of its own — see
		// controller.DiscoverInOrder — so the Volume Group recovers on its own from
		// the only action that can actually admit the device.
		d.log.Warn(fmt.Sprintf("the Physical Volumes %s of VG %s have had no BlockDevice resource for %d consecutive passes; taking their absence to be permanent and giving up the retry. A device below %s or excluded by a BlockDeviceFilter never becomes a BlockDevice; the %s condition keeps reporting this. Discovery runs again on the next udev event, on a BlockDeviceFilter change, or on an agent restart — so admitting the device through the BlockDeviceFilter clears this without further action",
			strings.Join(candidate.UnnamedPVs, ", "), candidate.ActualVGNameOnTheNode, verdict.waited, internal.BlockDeviceValidSize, internal.TypeVGReady))
	}

	// The three lines below describe a state, not an event, and the state can last
	// forever — a Physical Volume excluded by a BlockDeviceFilter never becomes a
	// BlockDevice. Said at Warning on every pass it would repeat for the lifetime
	// of the process and bury the first, useful copy, which is the same argument
	// refusedImports already answers with the same rule: loud when it appears or
	// changes, quiet while it merely holds. The condition on the resource is the
	// standing report; this is only about the log.
	report := d.log.Debug
	if verdict.firstSeen {
		report = d.log.Warn
	}

	// Counted here rather than inside one of the branches below, because the import
	// does not happen in either of them. It used to be counted only in the second,
	// which left the harder case — not one Physical Volume named, so no status to
	// publish and no resource to carry a condition — with no trace in the API at
	// all: after the give-up warning scrolls away, a single log line on one node is
	// the whole record. That is the shape of the incident this path exists for.
	//
	// Counted on the transition, not on every pass, and for the same reason the log
	// above is: this is a state that can last forever — a Physical Volume excluded
	// by a BlockDeviceFilter never becomes a BlockDevice — and a counter that climbs
	// on every udev event for a device somebody excluded on purpose makes
	// increase(lvm_volume_group_import_refused_total[…]) fire for as long as the
	// exclusion stands. That is the alert this counter exists for, so it has to mean
	// "a refusal happened", not "a pass ran while a refusal held". The other site,
	// the owner-tag conflict below, is gated the same way for the same reason: one
	// counter whose two increments count different things is worse than either.
	//
	// The label is the name the import would have used, and only when it is a name
	// somebody chose. A Volume Group with no LVMVolumeGroup yet — the precondition
	// of this whole branch — usually carries no owner tag either, and
	// lvgNameForCandidate then mints a fresh UUID on every pass. In a Prometheus
	// label that is a new time series per pass, retained for the lifetime of the
	// process, for exactly as long as the state that can last forever lasts.
	_, imported := lvgs[candidate.ActualVGNameOnTheNode]
	if !imported && verdict.firstSeen {
		lvgLabel := ""
		if !candidate.LVMVGNameGenerated {
			lvgLabel = candidate.LVMVGName
		}
		d.metrics.LVMVolumeGroupImportRefusedTotal(candidate.ActualVGNameOnTheNode, lvgLabel).Inc()
	}

	// With not one device named, the candidate does not even carry the node it
	// describes, and status.nodes is written wholesale: publishing it would empty the
	// node entry, or on a resource that has none yet never write one. The AgentReady
	// condition goes with it — the controller only sets it on LVMVolumeGroups whose
	// status.nodes names a node with a healthy agent's pod — leaving the resource
	// Pending. So leave status alone, and say why on the resource: what is kept there
	// is now known to be out of date, and a Pending LVMVolumeGroup with no
	// explanation is the symptom this whole path is about. The reason for that — see
	// vgReadyForWithheldStatus — is not one the controller keeps in service, because
	// the free space the scheduler would place against is whatever the last complete
	// pass measured.
	if len(candidate.Nodes) == 0 && len(candidate.FileDeviceNodes) == 0 {
		report(fmt.Sprintf("[RunLVMVolumeGroupDiscoverController] no Physical Volume of VG %s has a BlockDevice resource yet, so this node cannot be described at all; leaving status.nodes as it is",
			candidate.ActualVGNameOnTheNode))
		if !d.reportUnnamedPVs(ctx, lvgs, candidate) {
			requeue = true
		}

		return false, requeue
	}

	// A Volume Group with no LVMVolumeGroup yet is the other case that must not be
	// published, and it is spec rather than status that decides it: importing runs
	// CreateLVMVolumeGroupByCandidate, whose spec.blockDeviceSelector is derived from
	// candidate.BlockDevicesNames — built by the same match that left these PVs
	// unnamed. The selector would not cover the whole Volume Group, and nothing
	// widens a selector afterwards: hasEmptyBlockDeviceSelector stops being true the
	// moment one is written, so the omission is permanent and only an operator
	// editing spec by hand can undo it. Wait for the devices instead.
	//
	// There is nothing to report on either — the resource this would explain is the
	// one the same decision declines to create. Past the budget the Volume Group
	// simply stays unimported, which the give-up warning above names.
	//
	// The counter — incremented above, for both this branch and the one before it —
	// is the only thing that outlives the give-up warning, because this branch
	// returns before the loop reaches the refusal it would otherwise record.
	// Without it "the agent is not importing a Volume Group it can see" would be
	// invisible in the form that can last: a Physical Volume excluded by a
	// BlockDeviceFilter on this node never gets a BlockDevice, so the import never
	// happens and nothing says so past the give-up line.
	if !imported {
		report(fmt.Sprintf("[RunLVMVolumeGroupDiscoverController] VG %s has no LVMVolumeGroup yet and its Physical Volumes %s have no BlockDevice resource; postponing the import so the derived blockDeviceSelector covers the whole Volume Group",
			candidate.ActualVGNameOnTheNode, strings.Join(candidate.UnnamedPVs, ", ")))

		return false, requeue
	}

	// The node entry itself survives here, so publish what is known rather than hold
	// everything back: freezing vgSize, vgFree and thin-pool usage over a PV that may
	// never have a BlockDevice would cost more than the one missing device entry. The
	// VGReady condition the publish writes carries the caveat — see
	// vgReadyForPublishedStatus — under a reason the controller keeps in service,
	// since everything the scheduler reads off this status is current.
	report(fmt.Sprintf("[RunLVMVolumeGroupDiscoverController] not every Physical Volume of VG %s has a BlockDevice resource yet; publishing the devices that could be named",
		candidate.ActualVGNameOnTheNode))

	return true, requeue
}

// rememberedState reads what the previous pass left behind. The maps are only ever
// replaced, never mutated in place, so the caller can read them without the lock.
func (d *Discoverer) rememberedState() (refusedImports map[string]string, unnamedPVPasses map[string]int) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()

	return d.refusedImports, d.unnamedPVPasses
}

func (d *Discoverer) rememberState(refusedImports map[string]string, unnamedPVPasses map[string]int) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()

	d.refusedImports = refusedImports
	d.unnamedPVPasses = unnamedPVPasses
}

// configureCandidateNodeDevices maps the VG's Physical Volumes onto the block
// devices and file devices that back them.
//
// fileDevicesKnown is false when at least one loop PV could not be classified,
// i.e. when the returned file-device set is known to be incomplete. The caller
// must not write a status built from it — see buildFileDeviceFromLoopPV.
//
// unnamedPVs holds the block-device PVs no BlockDevice resource names, sorted so
// the condition built from them does not churn with `lvm pvs` report order. Their
// devices are missing from the returned set — see LVMVolumeGroupCandidate.
// UnnamedPVs.
func (d *Discoverer) configureCandidateNodeDevices(ctx context.Context, pvs map[string][]internal.PVData, bds map[string][]v1alpha1.BlockDevice, vg internal.VGData, currentNode string) (devices map[string][]internal.LVMVGDevice, fileDevices map[string][]internal.LVMVGFileDevice, fileDevicesKnown bool, unnamedPVs []string) {
	filteredPV := pvs[vg.VGName+vg.VGUUID]
	filteredBds := bds[vg.VGName+vg.VGUUID]
	result := make(map[string][]internal.LVMVGDevice, len(filteredPV))
	fileResult := make(map[string][]internal.LVMVGFileDevice)
	fileDevicesKnown = true

	// The agent stamps the owning LVMVolumeGroup name onto its VGs via
	// the storage.deckhouse.io/lvmVolumeGroupName tag — use it as the
	// authoritative owner for any loop PV that lives in this VG. An
	// untagged VG (foreign LVM imported by hand and then tagged enabled)
	// must never be claimed; in that case we leave file-device discovery
	// off entirely for safety.
	_, ownerLVGName := utils.ReadValueFromTags(vg.VGTags, internal.LVMVolumeGroupTag)

	configureCandidateNodeDevicesLog := d.log
	for _, pv := range filteredPV {
		if pv.PVName == missingPVName {
			unnamedPVs = append(unnamedPVs, pv.PVName)
			continue
		}
		if strings.HasPrefix(pv.PVName, utils.LoopDevicePathPrefix) {
			fileDev, known := d.buildFileDeviceFromLoopPV(ctx, pv, ownerLVGName, false)
			if !known {
				fileDevicesKnown = false
			}
			if fileDev != nil {
				fileResult[currentNode] = append(fileResult[currentNode], *fileDev)
			}
			continue
		}

		bd, exist := blockDeviceOfPV(pv, filteredBds)
		if !exist {
			// When udev integration is unavailable LVM may report a managed
			// loop PV under a /dev/block/MAJ:MIN or /dev/disk/by-id alias
			// instead of /dev/loopN (the same aliasing FilterForeignPVs
			// resolves). Probe it as a loop device before giving up:
			// buildFileDeviceFromLoopPV refuses anything whose backing file
			// is not one of ours, and a non-loop device simply yields no
			// backing file. The probe is quiet (Debug) so a genuine
			// not-yet-registered BlockDevice does not spam warnings.
			if ownerLVGName != "" {
				// The probe never reports "unknown"; see buildFileDeviceFromLoopPV
				// for why an unreadable alias cannot be told apart from the ordinary
				// not-yet-registered BlockDevice below.
				if fileDev, _ := d.buildFileDeviceFromLoopPV(ctx, pv, ownerLVGName, true); fileDev != nil {
					fileResult[currentNode] = append(fileResult[currentNode], *fileDev)
					continue
				}
			}
			// Incomplete: the device this PV stands for is missing from the set, and
			// when it is the VG's only PV the node entry is too — which is what used to
			// leave an LVMVolumeGroup Pending with nothing to explain it.
			unnamedPVs = append(unnamedPVs, pv.PVName)
			// Debug, because handleUnnamedPVs reports the same fact for the whole
			// candidate — naming every PV it collected here — and does it once, when
			// the state appears or changes. Repeating it per PV per pass at Warning
			// meant three lines a pass, forever, for a device that was filtered out
			// on purpose.
			configureCandidateNodeDevicesLog.Debug(fmt.Sprintf("no BlockDevice resource is yet configured for PV %s in VG %s, retry on the next iteration", pv.PVName, vg.VGName))
			continue
		}

		device := internal.LVMVGDevice{
			Path:   pv.PVName,
			PVSize: *resource.NewQuantity(pv.PVSize.Value(), resource.BinarySI),
			PVUUID: pv.PVUuid,
		}

		device.DevSize = *resource.NewQuantity(bd.Status.Size.Value(), resource.BinarySI)
		device.BlockDevice = bd.Name

		result[currentNode] = append(result[currentNode], device)
	}

	sort.Strings(unnamedPVs)

	return result, fileResult, fileDevicesKnown, unnamedPVs
}

// blockDeviceOfPV finds the BlockDevice of pv: the one with its UUID, or the one with
// its path. A new disk can get the path of a lost one, whose BlockDevice stays for a
// while, so a Missing BlockDevice never matches by the path.
func blockDeviceOfPV(pv internal.PVData, bds []v1alpha1.BlockDevice) (v1alpha1.BlockDevice, bool) {
	best, bestRank := -1, 0
	for i := range bds {
		missing := conditions.Get(bds[i].Status.Conditions, v1alpha1.BlockDeviceConditionMissing) != nil
		sameUUID := pv.PVUuid != "" && bds[i].Status.PVUuid == pv.PVUuid
		samePath := bds[i].Status.Path == pv.PVName

		rank := 0
		switch {
		case sameUUID && !missing && samePath:
			rank = 4
		case sameUUID && !missing:
			rank = 3
		case samePath && !missing:
			rank = 2
		case sameUUID:
			rank = 1
		}
		if rank > bestRank || (rank > 0 && rank == bestRank && bds[i].Name < bds[best].Name) {
			best, bestRank = i, rank
		}
	}
	if best < 0 {
		return v1alpha1.BlockDevice{}, false
	}
	return bds[best], true
}

// buildFileDeviceFromLoopPV resolves the backing file for a loop PV and
// returns a managed file-device record iff the basename matches the
// owner pattern produced by utils.BuildFileDevicePath. Any other loop
// PV — a foreign losetup-attached qcow2, a snap squashfs loop that
// somehow ended up in a VG, a manual experiment — is skipped with a
// warning so the agent never writes its path into status (and therefore
// never tries to rm it later during cleanup).
//
// expectedLVGName is the owner name pulled from the VG tag; when empty
// the function refuses to claim any loop PV.
//
// probe is set when the PV is not a /dev/loopN node but an alias we are
// only speculatively checking (it was not found among BlockDevices): in
// that mode "not a loop" / "not ours" outcomes are expected and logged at
// Debug instead of Warning, so an ordinary not-yet-registered BlockDevice
// does not produce misleading warnings.
//
// known separates "this loop PV is not a managed file device" from "the node
// could not be asked". A nil device with known=false is NOT a verdict, and the
// caller must not publish a status derived from it: dropping a provisioned entry
// out of status.nodes[].fileDevices makes the reconciler read it as never
// provisioned, which stops drift being reported for it, skips a requested growth,
// has validateLVGForUpdateFunc count its capacity as new on top of a VG size that
// already contains it, and takes away the record refuseUnlinkedBackingFile reads
// to avoid creating a second backing file at the same path. Everywhere else in
// this feature an unreadable device leaves things alone (LoopVGUnknown,
// cleanupFileDevices, rollbackProvisionedFileDevices, newPVView); this is the same
// rule for discovery.
//
// A failed probe still returns known=true, and deliberately so: an unreadable
// alias PV cannot be told apart from the ordinary, benign, self-healing state of a
// BlockDevice that is not registered yet — which is the overwhelmingly common
// reason a PV reaches the probe at all — so treating it as unknown would stop
// status from being written during every routine VG extension. The guarantee that
// matters is on the canonical /dev/loopN path, which is how a managed file device
// is reported once udev has settled.
//
// NOTE: this is one of two places that canonicalize an alias-reported loop
// PV. Here we resolve backing-file → canonical /dev/loopN via losetup (we
// have the backing file and need the loop). The reconciler does the inverse
// in Reconciler.loopPVState (canonical loop is known, alias PV names are resolved
// via readlink). They use different methods because their inputs differ; keep
// their ownership/aliasing assumptions in sync.
func (d *Discoverer) buildFileDeviceFromLoopPV(ctx context.Context, pv internal.PVData, expectedLVGName string, probe bool) (dev *internal.LVMVGFileDevice, known bool) {
	log := d.log

	if expectedLVGName == "" {
		// Debug, not Warning: this is a state that never clears itself — a VG
		// tagged managed but carrying no owner name stays that way — so a Warning
		// would repeat for every loop PV on every discovery cycle, forever, and
		// asks nothing of the operator. Skipping the PV is the correct and final
		// answer, not a problem report.
		log.Debug(fmt.Sprintf("VG of loop PV %s carries no %s tag; skipping file-device discovery", pv.PVName, internal.LVMVolumeGroupTag))
		return nil, true
	}

	// Each command gets its own deadline from CMD_DEADLINE_DURATION, the same
	// budget every other host command in the agent runs under. A per-command
	// bound rather than one shared by the whole function: this runs once per loop
	// PV per cycle and may issue two commands, and a hung losetup would otherwise
	// stall the entire discovery loop.
	backing, err := utils.RunWithTimeout(ctx, d.cfg.CmdDeadlineDuration, func(ctx context.Context) (internal.LoopBackingFile, error) {
		cmd, backing, err := d.commands.GetLoopBackingFile(ctx, pv.PVName)
		d.log.Debug(cmd)
		return backing, err
	})
	if err != nil {
		msg := fmt.Sprintf("[buildFileDeviceFromLoopPV] unable to read backing file for %s: %v", pv.PVName, err)
		if probe {
			d.log.Debug(msg)
		} else {
			d.log.Warn(msg + "; ownership cannot be established this round, so the status of this Volume Group is left as it is")
		}
		// known = probe: a gap on the canonical path, an expected answer on the
		// speculative one.
		return nil, probe
	}
	if backing.Path == "" {
		// For a device lvm has just reported as a Physical Volume, "not attached"
		// cannot be true — the same reasoning ClassifyLoopVGs applies. Count it as
		// unreadable rather than as evidence that this is not a file device. On the
		// probe path an empty path is the expected answer for a device that is
		// simply not a loop.
		if !probe {
			log.Warn(fmt.Sprintf("losetup reports no backing file for loop PV %s, which cannot be true of a device lvm just listed as a PV; leaving the status of this Volume Group as it is", pv.PVName))
		}
		return nil, probe
	}

	if !utils.IsManagedFileDevicePath(backing.Path, expectedLVGName) {
		msg := fmt.Sprintf("[buildFileDeviceFromLoopPV] backing file %q of loop PV %s does not match managed pattern for LVG %s; skipping", backing.Path, pv.PVName, expectedLVGName)
		if probe {
			d.log.Debug(msg)
		} else {
			d.log.Warn(msg)
		}
		// A read that succeeded and said "not ours" is a verdict, not a gap.
		return nil, true
	}

	// A backing file that has been unlinked while its loop is still attached is
	// still recorded, not hidden. The Physical Volume is live and the volumes on it
	// are working, so dropping the device from status would be a lie in the
	// direction that costs the most: the entry would look unprovisioned, drift would
	// stop being reported for it, and — because the record is what
	// Reconciler.refuseUnlinkedBackingFile reads to recognise the state — the
	// reconciler would create a second backing file at the same path, a second loop
	// and a second Physical Volume, doubling the Volume Group with half of it on an
	// inode nobody can open.
	//
	// It is also said out loud here, on every discovery cycle, because the state is
	// invisible otherwise: `kubectl get lvg` shows a healthy resource and the path
	// in status resolves to nothing.
	if backing.Deleted {
		log.Warn(fmt.Sprintf("the backing file %q of loop PV %s (LVG %s) has been unlinked while the loop is still attached; the Physical Volume is live but the file is gone — restore it, or move the PV out with pvmove + vgreduce + pvremove",
			backing.Path, pv.PVName, expectedLVGName))
	}

	// Status must record the canonical /dev/loopN device, never an alias.
	// In the probe path pv.PVName is a /dev/disk/by-id or /dev/block alias;
	// recording it verbatim makes status.loopDevice flip-flop between the
	// alias and /dev/loopN across reconciles (whichever lvm happens to
	// report), churning the resource with no-op updates. Re-resolve the
	// canonical loop from the backing file; keep pv.PVName only if that fails.
	loopDevice := pv.PVName
	if !strings.HasPrefix(loopDevice, utils.LoopDevicePathPrefix) {
		canonical, ferr := utils.RunWithTimeout(ctx, d.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
			findCmd, canonical, err := d.commands.FindLoopDeviceByFile(ctx, backing.Path)
			d.log.Debug(findCmd)
			return canonical, err
		})
		if ferr != nil {
			log.Debug(fmt.Sprintf("unable to resolve canonical loop for %s: %v; keeping %s", backing.Path, ferr, pv.PVName))
		} else if canonical != "" {
			loopDevice = canonical
		}
	}

	return &internal.LVMVGFileDevice{
		FilePath: backing.Path,
		// Size is the PV size, not the raw backing-file size: it is what lvm
		// reports for this device and is always slightly smaller than the
		// requested spec.fileDevices[].size (LVM metadata overhead). This
		// mirrors how block devices expose status...devices[].pvSize, and keeps
		// the value self-consistent across reconciles (hasStatusNodesDiff
		// compares PV size against PV size, so it never churns). Callers that
		// need the requested size must read spec, not status.
		LoopDevice: loopDevice,
		Size:       *resource.NewQuantity(pv.PVSize.Value(), resource.BinarySI),
		PVUUID:     pv.PVUuid,
	}, true
}

func checkVGHealth(vgIssues map[string]string, pvIssues map[string][]string, lvIssues map[string]map[string]string, vg internal.VGData) (health, message string) {
	issues := make([]string, 0, len(vgIssues)+len(pvIssues)+len(lvIssues)+1)

	if vgIssue, exist := vgIssues[vg.VGName+vg.VGUUID]; exist {
		issues = append(issues, vgIssue)
	}

	if pvIssue, exist := pvIssues[vg.VGName+vg.VGUUID]; exist {
		issues = append(issues, strings.Join(pvIssue, ""))
	}

	if lvIssue, exist := lvIssues[vg.VGName+vg.VGUUID]; exist {
		for _, lvName := range slices.Sorted(maps.Keys(lvIssue)) {
			issues = append(issues, fmt.Sprintf("%s: %s", lvName, lvIssue[lvName]))
		}
	}

	if len(issues) != 0 {
		result := removeDuplicates(issues)
		return internal.LVMVGHealthNonOperational, strings.Join(result, "")
	}

	return internal.LVMVGHealthOperational, ""
}

func removeDuplicates(strList []string) []string {
	unique := make(map[string]struct{}, len(strList))
	result := make([]string, 0, len(strList))

	for _, str := range strList {
		if _, ok := unique[str]; !ok {
			unique[str] = struct{}{}
			result = append(result, str)
		}
	}
	return result
}

func (d *Discoverer) sortThinPoolIssuesByVG(ctx context.Context, log logger.Logger, lvs []internal.LVData) map[string]map[string]string {
	var lvIssuesByVG = make(map[string]map[string]string, len(lvs))

	// One map per Volume Group, created once and added to. Re-creating it per
	// Logical Volume — which is what this did — keeps only whichever LV came last
	// in the listing, so a Volume Group with several unhealthy thin pools reports
	// one of them and the operator fixes that one, waits, and gets a different
	// message with no sign the list was ever longer.
	issuesOf := func(lv internal.LVData) map[string]string {
		key := lv.VGName + lv.VGUuid
		if issues, ok := lvIssuesByVG[key]; ok {
			return issues
		}
		issues := make(map[string]string, len(lvs))
		lvIssuesByVG[key] = issues
		return issues
	}

	for _, lv := range lvs {
		_, cmd, stdErr, err := d.commands.GetLV(ctx, lv.VGName, lv.LVName)
		log.Debug(fmt.Sprintf("runs cmd: %s", cmd))

		if err != nil {
			log.Error(fmt.Sprintf("unable to run lvs command for lv, name: \"%s\"", lv.LVName), logger.Err(err))
			issuesOf(lv)[lv.LVName] = err.Error()
		}

		if stdErr.Len() != 0 {
			log.Error(fmt.Sprintf("lvs command for lv \"%s\" has stderr: ", lv.LVName), logger.Err(errors.New(stdErr.String())))
			// Logged whole above, attributed in part: only what lvm said about this
			// Logical Volume may become this Volume Group's health. See
			// utils.ObjectDiagnostics.
			if aboutTheLV := utils.ObjectDiagnostics(cmd, stdErr); aboutTheLV.Len() != 0 {
				// Appended to whatever the command's own error already said, rather
				// than replacing it: a failed lvs that also printed a diagnostic about
				// this Logical Volume is two facts about it, not one.
				if existing := issuesOf(lv)[lv.LVName]; existing != "" {
					issuesOf(lv)[lv.LVName] = existing + "\n" + aboutTheLV.String()
				} else {
					issuesOf(lv)[lv.LVName] = aboutTheLV.String()
				}
			}
			stdErr.Reset()
		}
	}

	return lvIssuesByVG
}

func (d *Discoverer) sortPVIssuesByVG(log logger.Logger, pvs []internal.PVData) map[string][]string {
	pvIssuesByVG := make(map[string][]string, len(pvs))

	for _, pv := range pvs {
		if pv.PVName == missingPVName {
			key := pv.VGName + pv.VGUuid
			pvIssuesByVG[key] = append(pvIssuesByVG[key], fmt.Sprintf("Physical Volume %s is missing from VG %s. ", pv.PVUuid, pv.VGName))
			continue
		}
		_, cmd, stdErr, err := d.commands.GetPV(pv.PVName)
		log.Debug(fmt.Sprintf("runs cmd: %s", cmd))

		if err != nil {
			log.Error(fmt.Sprintf("unable to run pvs command for pv \"%s\"", pv.PVName), logger.Err(err))
			pvIssuesByVG[pv.VGName+pv.VGUuid] = append(pvIssuesByVG[pv.VGName+pv.VGUuid], err.Error())
		}

		if stdErr.Len() != 0 {
			log.Error(fmt.Sprintf("pvs command for pv \"%s\" has stderr: %s", pv.PVName, stdErr.String()), logger.Err(errors.New(stdErr.String())))
			if aboutThePV := utils.ObjectDiagnostics(cmd, stdErr); aboutThePV.Len() != 0 {
				pvIssuesByVG[pv.VGName+pv.VGUuid] = append(pvIssuesByVG[pv.VGName+pv.VGUuid], aboutThePV.String())
			}
			stdErr.Reset()
		}
	}

	return pvIssuesByVG
}

func (d *Discoverer) sortVGIssuesByVG(log logger.Logger, vgs []internal.VGData) map[string]string {
	vgIssues := make(map[string]string, len(vgs))
	for _, vg := range vgs {
		_, cmd, stdErr, err := d.commands.GetVG(vg.VGName)
		log.Debug(fmt.Sprintf("runs cmd: %s", cmd))
		if err != nil {
			log.Error(fmt.Sprintf("unable to run vgs command for vg, name: \"%s\"", vg.VGName), logger.Err(err))
			vgIssues[vg.VGName+vg.VGUUID] = err.Error()
		}

		if stdErr.Len() != 0 {
			log.Error(fmt.Sprintf("vgs command for vg \"%s\" has stderr: ", vg.VGName), logger.Err(errors.New(stdErr.String())))
			if aboutTheVG := utils.ObjectDiagnostics(cmd, stdErr); aboutTheVG.Len() != 0 {
				vgIssues[vg.VGName+vg.VGUUID] = aboutTheVG.String()
			}
			stdErr.Reset()
		}
	}

	return vgIssues
}

// sortLVByThinPool groups the thin LVs by their thin pool. A pool is known by
// its VG as well as its name: VGs on one node may have pools of the same name.
func sortLVByThinPool(lvs []internal.LVData) map[string][]internal.LVData {
	result := make(map[string][]internal.LVData, len(lvs))

	for _, lv := range lvs {
		if len(lv.PoolName) > 0 {
			k := thinPoolKey(lv.VGName, lv.VGUuid, lv.PoolName)
			result[k] = append(result[k], lv)
		}
	}

	return result
}

func thinPoolKey(vgName, vgUUID, poolName string) string {
	return vgName + vgUUID + "/" + poolName
}

func sortThinPoolsByVG(lvs []internal.LVData, vgs []internal.VGData) map[string][]internal.LVData {
	result := make(map[string][]internal.LVData, len(vgs))
	for _, vg := range vgs {
		result[vg.VGName+vg.VGUUID] = make([]internal.LVData, 0, len(lvs))
	}

	for _, lv := range lvs {
		if _, ok := result[lv.VGName+lv.VGUuid]; ok {
			result[lv.VGName+lv.VGUuid] = append(result[lv.VGName+lv.VGUuid], lv)
		}
	}

	return result
}

func sortPVsByVG(pvs []internal.PVData, vgs []internal.VGData) map[string][]internal.PVData {
	result := make(map[string][]internal.PVData, len(vgs))
	for _, vg := range vgs {
		result[vg.VGName+vg.VGUUID] = make([]internal.PVData, 0, len(pvs))
	}

	for _, pv := range pvs {
		if _, ok := result[pv.VGName+pv.VGUuid]; ok {
			result[pv.VGName+pv.VGUuid] = append(result[pv.VGName+pv.VGUuid], pv)
		}
	}

	return result
}

// sortBlockDevicesByVG groups the BlockDevices of nodeName by the Volume Group
// their status names.
//
// The node filter is not an optimisation. The list this reads is a cluster-wide
// one — GetAPIBlockDevices is called with no selector — and the key is
// ActualVGNameOnTheNode+VGUuid, neither half of which is per-node: a shared
// Volume Group (getVgType returns "Shared" whenever vg_shared is set) is
// presented to several hosts under one VG UUID, and device paths repeat across
// them, so /dev/sdc on another node would land in this node's group under the
// same path.
//
// Two things downstream then get it wrong, and both are one-way:
// configureCandidateNodeDevices keys its lookup by Status.Path, so another node's
// BlockDevice would name this node's Physical Volume — leaving candidate.UnnamedPVs
// empty and the guards that depend on it disarmed; and getBlockDevicesNames feeds
// configureBlockDeviceSelector, so an auto-derived spec.blockDeviceSelector would
// name BlockDevices belonging to other nodes. Nothing widens a selector once one
// is written (see UpdateLVMVolumeGroupByCandidate).
func sortBlockDevicesByVG(bds map[string]v1alpha1.BlockDevice, vgs []internal.VGData, nodeName string) map[string][]v1alpha1.BlockDevice {
	result := make(map[string][]v1alpha1.BlockDevice, len(vgs))
	for _, vg := range vgs {
		result[vg.VGName+vg.VGUUID] = make([]v1alpha1.BlockDevice, 0, len(bds))
	}

	for _, bd := range bds {
		if bd.Status.NodeName != nodeName {
			continue
		}
		if _, ok := result[bd.Status.ActualVGNameOnTheNode+bd.Status.VGUuid]; ok {
			result[bd.Status.ActualVGNameOnTheNode+bd.Status.VGUuid] = append(result[bd.Status.ActualVGNameOnTheNode+bd.Status.VGUuid], bd)
		}
	}

	return result
}

func getVgType(vg internal.VGData) string {
	if vg.VGShared == "" {
		return "Local"
	}

	return "Shared"
}

func getSpecThinPools(thinPools map[string][]internal.LVData, vg internal.VGData) map[string]resource.Quantity {
	lvs := thinPools[vg.VGName+vg.VGUUID]
	tps := make(map[string]resource.Quantity, len(lvs))

	for _, lv := range lvs {
		tps[lv.LVName] = lv.LVSize
	}

	return tps
}

func getThinPools(lvs []internal.LVData) []internal.LVData {
	thinPools := make([]internal.LVData, 0, len(lvs))

	for _, lv := range lvs {
		if isThinPool(lv) {
			thinPools = append(thinPools, lv)
		}
	}

	return thinPools
}

func poolInputs(thinPools, sortedLVs map[string][]internal.LVData, vg internal.VGData, lvIssues map[string]map[string]string, allLVs ...[]internal.LVData) []internal.ThinPoolInput {
	tps := thinPools[vg.VGName+vg.VGUUID]
	// The largest metadata of the group as the division of the room of the
	// metadata steps reads it (groupMetadataVolumes): the verdict and the
	// division cost the growth of the spare alike.
	var largest *resource.Quantity
	for _, lvs := range allLVs {
		if _, size := groupMetadataVolumes(vg.VGName, lvs); size > 0 && (largest == nil || byteQuantity(size).Cmp(*largest) > 0) {
			largest = byteQuantity(size)
		}
	}
	result := make([]internal.ThinPoolInput, 0, len(tps))
	for _, pool := range tps {
		input := internal.ThinPoolInput{Message: lvIssues[vg.VGName+vg.VGUUID][pool.LVName], LV: pool, VG: vg, Volumes: sortedLVs[thinPoolKey(pool.VGName, pool.VGUuid, pool.LVName)], Issue: lvIssues[vg.VGName+vg.VGUUID][pool.LVName]}
		if largest != nil {
			q := largest.DeepCopy()
			input.LargestMetadataLVSize = &q
		}
		for _, lvs := range allLVs {
			for _, lv := range lvs {
				if pool.MetadataLv != "" && lv.VGName == vg.VGName && strings.Trim(lv.LVName, "[]") == strings.Trim(pool.MetadataLv, "[]") {
					q := lv.LVSize.DeepCopy()
					input.MetadataLVSize = &q
				}
				if lv.VGName == vg.VGName && strings.HasSuffix(strings.Trim(lv.LVName, "[]"), "_pmspare") && (input.SpareLVSize == nil || lv.LVSize.Cmp(*input.SpareLVSize) > 0) {
					q := lv.LVSize.DeepCopy()
					input.SpareLVSize = &q
				}
			}
		}
		result = append(result, input)
	}
	return result
}

func getBlockDevicesNames(bds map[string][]v1alpha1.BlockDevice, vg internal.VGData) []string {
	sorted := bds[vg.VGName+vg.VGUUID]
	names := make([]string, 0, len(sorted))

	for _, bd := range sorted {
		names = append(names, bd.Name)
	}

	return names
}

// cacheHasManagedVG reports whether the node's LVM scan holds a Volume Group
// tagged as managed by this module. Such a VG is something to discover even when
// nothing else on the node suggests it: its LVMVolumeGroup resource may simply
// not exist yet, which is the state an import starts from.
func (d *Discoverer) cacheHasManagedVG() bool {
	vgs, _ := d.sdsCache.GetVGs()
	for _, vg := range vgs {
		if utils.HasManagedTag(vg.VGTags) {
			return true
		}
	}
	return false
}

// anyLVGHasFileDevices reports whether any of the LVMVolumeGroups declares
// spec.fileDevices, i.e. whether discovery has something to do on a node that
// carries no BlockDevices.
func anyLVGHasFileDevices(lvgs map[string]v1alpha1.LVMVolumeGroup) bool {
	for _, lvg := range lvgs {
		if len(lvg.Spec.FileDevices) > 0 {
			return true
		}
	}
	return false
}

func filterLVGsByNode(lvgs map[string]v1alpha1.LVMVolumeGroup, currentNode string) map[string]v1alpha1.LVMVolumeGroup {
	filtered := make(map[string]v1alpha1.LVMVolumeGroup, len(lvgs))
	for _, lvg := range lvgs {
		if lvg.Spec.Local.NodeName == currentNode {
			filtered[lvg.Spec.ActualVGNameOnTheNode] = lvg
		}
	}

	return filtered
}

// hasLVMVolumeGroupDiff reports whether the status the discoverer writes
// differs from the candidate. status.thinPools is not compared: the figures
// publisher writes it (UpdateLVMVolumeGroupByCandidate).
func hasLVMVolumeGroupDiff(log logger.Logger, lvg v1alpha1.LVMVolumeGroup, candidate internal.LVMVolumeGroupCandidate) bool {
	log.Trace(fmt.Sprintf(`AllocatedSize, candidate: %s, lvg: %s`, candidate.AllocatedSize.String(), lvg.Status.AllocatedSize.String()))
	log.Trace(fmt.Sprintf(`VGSize, candidate: %s, lvg: %s`, candidate.VGSize.String(), lvg.Status.VGSize.String()))
	log.Trace(fmt.Sprintf(`VGUUID, candidate: %s, lvg: %s`, candidate.VGUUID, lvg.Status.VGUuid))
	log.Trace(fmt.Sprintf(`Nodes, candidate: %+v, lvg: %+v`, convertLVMVGNodes(candidate.Nodes, candidate.FileDeviceNodes), lvg.Status.Nodes))

	return candidate.AllocatedSize.Value() != lvg.Status.AllocatedSize.Value() ||
		candidate.VGSize.Value() != lvg.Status.VGSize.Value() ||
		candidate.VGFree.Value() != lvg.Status.VGFree.Value() ||
		candidate.VGUUID != lvg.Status.VGUuid ||
		candidate.ExtentSize.Value() != lvg.Status.ExtentSize.Value() ||
		hasStatusNodesDiff(log, convertLVMVGNodes(candidate.Nodes, candidate.FileDeviceNodes), lvg.Status.Nodes)
}

func hasStatusNodesDiff(log logger.Logger, first, second []v1alpha1.LVMVolumeGroupNode) bool {
	if len(first) != len(second) {
		return true
	}

	for i := range first {
		if first[i].Name != second[i].Name {
			return true
		}

		if len(first[i].Devices) != len(second[i].Devices) {
			return true
		}

		for j := range first[i].Devices {
			log.Trace(fmt.Sprintf("first Device: name %s, PVSize %s, DevSize %s", first[i].Devices[j].BlockDevice, first[i].Devices[j].PVSize.String(), first[i].Devices[j].DevSize.String()))
			log.Trace(fmt.Sprintf("second Device: name %s, PVSize %s, DevSize %s", second[i].Devices[j].BlockDevice, second[i].Devices[j].PVSize.String(), second[i].Devices[j].DevSize.String()))
			if first[i].Devices[j].BlockDevice != second[i].Devices[j].BlockDevice ||
				first[i].Devices[j].Path != second[i].Devices[j].Path ||
				first[i].Devices[j].PVUuid != second[i].Devices[j].PVUuid ||
				first[i].Devices[j].PVSize.Value() != second[i].Devices[j].PVSize.Value() ||
				first[i].Devices[j].DevSize.Value() != second[i].Devices[j].DevSize.Value() {
				return true
			}
		}

		// File devices must be diffed too: a loop minor can change across
		// reboots (ReattachFileDevices re-attaches via `losetup --find`), so
		// without this the discoverer would never refresh a stale
		// loopDevice/pvUUID in status, and cleanup on delete would later act
		// on the stale value.
		//
		// Match by FilePath rather than by slice position: the candidate
		// slice is built in raw `lvm pvs` report order (sortPVsByVG does not
		// sort within a VG), and a loop PV can be reported under a /dev/loopN
		// or an alias on different scans, so the two slices may list the same
		// devices in a different order. A positional comparison would then
		// flag a spurious diff and rewrite status on every reconcile.
		if hasStatusFileDevicesDiff(first[i].FileDevices, second[i].FileDevices) {
			return true
		}
	}

	return false
}

func hasStatusFileDevicesDiff(first, second []v1alpha1.LVMVolumeGroupFileDevice) bool {
	if len(first) != len(second) {
		return true
	}

	byPath := make(map[string]v1alpha1.LVMVolumeGroupFileDevice, len(second))
	for _, fd := range second {
		byPath[fd.FilePath] = fd
	}

	for _, fd := range first {
		other, ok := byPath[fd.FilePath]
		if !ok ||
			fd.Name != other.Name ||
			fd.LoopDevice != other.LoopDevice ||
			fd.PVUuid != other.PVUuid ||
			fd.Size.Value() != other.Size.Value() {
			return true
		}
	}

	return false
}

func hasStatusPoolDiff(first, second []v1alpha1.LVMVolumeGroupThinPoolStatus) bool {
	if len(first) != len(second) {
		return true
	}

	for i := range first {
		if first[i].Name != second[i].Name ||
			first[i].UsedSize.Cmp(second[i].UsedSize) != 0 ||
			first[i].ActualSize.Cmp(second[i].ActualSize) != 0 ||
			first[i].AllocatedSize.Cmp(second[i].AllocatedSize) != 0 ||
			first[i].Ready != second[i].Ready ||
			first[i].Message != second[i].Message ||
			first[i].PotentialSize.Cmp(second[i].PotentialSize) != 0 ||
			first[i].AvailableSpace.Cmp(second[i].AvailableSpace) != 0 ||
			first[i].AllocationLimit != second[i].AllocationLimit ||
			first[i].MetadataVerdict != second[i].MetadataVerdict ||
			!equalQuantity(first[i].MetadataSize, second[i].MetadataSize) ||
			!equalQuantity(first[i].MetadataUsedSize, second[i].MetadataUsedSize) ||
			!equalQuantity(first[i].ChunkSize, second[i].ChunkSize) ||
			!equalQuantity(first[i].MaxAddressableSize, second[i].MaxAddressableSize) ||
			!equalTime(first[i].MetadataExtensionFailedAt, second[i].MetadataExtensionFailedAt) {
			return true
		}
	}

	return false
}

func equalTime(a, b *metav1.Time) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Equal(b)
}

func hasEmptyBlockDeviceSelector(lvg *v1alpha1.LVMVolumeGroup) bool {
	if lvg.Spec.BlockDeviceSelector == nil {
		return true
	}
	for _, me := range lvg.Spec.BlockDeviceSelector.MatchExpressions {
		if me.Key == internal.MetadataNameLabelKey && me.Operator == metav1.LabelSelectorOpIn {
			return len(me.Values) == 0
		}
	}
	return false
}

func configureBlockDeviceSelector(candidate internal.LVMVolumeGroupCandidate) *metav1.LabelSelector {
	// A Volume Group built entirely on file devices has no block devices to
	// select. Emitting an `In` requirement with an empty value list produces a
	// selector the apiserver rejects outright ("for 'in', 'notin' operators,
	// values set can't be empty"), so every attempt to list BlockDevices for
	// that LVMVolumeGroup fails and it never leaves NoBlockDevices. The CRD
	// makes blockDeviceSelector optional exactly for this case: leave it unset.
	if len(candidate.BlockDevicesNames) == 0 {
		return nil
	}

	return &metav1.LabelSelector{
		MatchExpressions: []metav1.LabelSelectorRequirement{
			{
				Key:      internal.MetadataNameLabelKey,
				Operator: metav1.LabelSelectorOpIn,
				Values:   candidate.BlockDevicesNames,
			},
		},
	}
}

// collectFileDeviceUsage samples, per backing-file directory used on this node,
// how much the module has allocated there and how much the filesystem has left.
//
// The allocated figure is the requested size of the entries that are actually on
// the node — those present in status.nodes[].fileDevices — because the metric is
// documented as bytes this module has taken from the filesystem, and an entry that
// was never provisioned took none. Summing the whole spec instead over-reports by
// the size of every entry rejected at validation or refused for want of space,
// which is exactly the situation in which the figure is being read. The requested
// size rather than the PV size, because that is what fallocate reserved; the PV is
// a little smaller.
//
// The free figure needs the node, so it costs one `stat -f` per distinct directory
// per discovery cycle — and only on nodes that actually use file devices, since
// the loop below produces nothing otherwise.
func (d *Discoverer) collectFileDeviceUsage(ctx context.Context, lvgs map[string]v1alpha1.LVMVolumeGroup) []monitoring.FileDeviceDirectoryUsage {
	allocated := make(map[string]int64)
	for _, lvg := range lvgs {
		provisioned := make(map[string]struct{})
		for _, n := range lvg.Status.Nodes {
			if n.Name != d.cfg.NodeName {
				continue
			}
			for _, fd := range n.FileDevices {
				provisioned[fd.Name] = struct{}{}
			}
		}
		for _, fd := range lvg.Spec.FileDevices {
			if fd.Directory == "" {
				continue
			}
			if _, ok := provisioned[fd.Name]; !ok {
				continue
			}
			sizeBytes, err := d.fileDeviceSize(ctx, fd)
			if err != nil {
				continue
			}
			allocated[fd.Directory] += sizeBytes
		}
	}
	if len(allocated) == 0 {
		return nil
	}

	usage := make([]monitoring.FileDeviceDirectoryUsage, 0, len(allocated))
	collectFileDeviceUsageLog := d.log
	for dir, bytes := range allocated {
		u := monitoring.FileDeviceDirectoryUsage{Directory: dir, AllocatedBytes: bytes}

		// Bounded like every other host command: `stat -f` blocks
		// uninterruptibly on a filesystem that has gone away, and this call sits
		// at the end of the discovery loop. Without a deadline a single
		// unreachable backing-file directory — a network or hot-plugged mount
		// under the base path, which the docs actively suggest — stops
		// status.nodes[] from being written for every LVMVolumeGroup on the node,
		// and it reads as "the agent is alive but nothing moves".
		space, err := utils.RunWithTimeout(ctx, d.cfg.CmdDeadlineDuration, func(ctx context.Context) (internal.FilesystemSpace, error) {
			cmd, space, err := d.commands.GetFilesystemSpace(ctx, dir)
			d.log.Debug(cmd)
			return space, err
		})
		if err != nil {
			// Leave the previous sample standing rather than publishing a false
			// zero, which would look exactly like a full filesystem.
			collectFileDeviceUsageLog.Warn(fmt.Sprintf("unable to read free space in %s: %v", dir, err))
		} else {
			u.FreeBytes, u.TotalBytes, u.Known = space.AvailableBytes, space.TotalBytes, true
		}

		usage = append(usage, u)
	}

	sort.Slice(usage, func(i, j int) bool { return usage[i].Directory < usage[j].Directory })
	return usage
}

// buildSpecFileDevicesFromCandidate rebuilds spec.fileDevices from the managed
// backing files discovered on the node, so that a Volume Group whose
// LVMVolumeGroup resource was lost can be imported back complete rather than as
// a block-device-only shell.
//
// Everything needed is on the node: the basename carries the entry name, the
// path carries the directory, and the PV size gives the size. The PV size is
// slightly below what the entry originally requested (LVM reserves PV metadata
// off the front of the device), so it is mapped back through the extent grid LVM
// itself works in — see reconstructFileDeviceSize.
//
// Rounding up to the next whole GiB instead would overshoot every entry whose
// size was not a multiple of a GiB — `1536Mi` is a valid size and would come
// back as `2Gi`. That is not a cosmetic difference: the reconciler compares the
// spec against the PV size and grows the file device to close the gap, so an
// import would silently enlarge the Volume Group it was supposed to restore, and
// fail outright when the filesystem has no room for the difference.
//
// The directory needs one translation before it can go into a spec. It comes from
// `losetup --output BACK-FILE`, which canonicalizes symlink components, whereas
// spec.fileDevices[].directory is validated against the allowed base directories
// lexically (IsWithinBaseDir does not resolve symlinks, deliberately). Make the
// base directory — or a component of it — a symlink, which is the natural way to
// point the default path at a data disk without touching the module config, and
// the canonical path is no longer under the configured base: the imported entry
// would be rejected by the agent's own validation on every reconcile, with no way
// out through the API, since `directory` is immutable once the entry exists.
//
// So the canonical path is mapped back onto the configured base by resolving that
// base once and substituting the prefix. Refusing the import outright is the
// fallback when the file genuinely does not live under the base: writing a
// directory that resolves somewhere else would have the reconciler provision a
// second backing file next to the one already in the Volume Group.
func (d *Discoverer) buildSpecFileDevicesFromCandidate(ctx context.Context, candidate internal.LVMVolumeGroupCandidate) ([]v1alpha1.LVMVolumeGroupFileDeviceSpec, error) {
	entries := make([]v1alpha1.LVMVolumeGroupFileDeviceSpec, 0)
	seen := make(map[string]struct{})

	// Resolved at most once per candidate, and only when a directory actually
	// needs translating — the common case (no symlink anywhere) costs nothing.
	resolvedBase := ""
	baseResolved := false

	for _, devices := range candidate.FileDeviceNodes {
		buildSpecFileDevicesFromCandidateLog := d.log
		for _, dev := range devices {
			_, entryName, ok := utils.ParseFileDevicePath(dev.FilePath)
			if !ok {
				continue
			}
			if _, dup := seen[entryName]; dup {
				continue
			}
			seen[entryName] = struct{}{}

			dir := filepath.Dir(dev.FilePath)
			// The legacy base directory is allowed as it stands, without the
			// symlink translation below: a backing file left in the old tree by a
			// cluster upgraded in place is where it is supposed to be, and an
			// entry naming it passes validation.
			if !isFileDeviceDirectoryAllowed(dir, d.cfg.FileDevicesDirectory) {
				if !baseResolved {
					var err error
					resolvedBase, err = utils.RunWithTimeout(ctx, d.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
						return d.resolver(ctx, d.cfg.FileDevicesDirectory)
					})
					if err != nil {
						return nil, fmt.Errorf("unable to resolve the base directory %q to map the backing file %s of VG %s onto it: %w",
							d.cfg.FileDevicesDirectory, dev.FilePath, candidate.ActualVGNameOnTheNode, err)
					}
					baseResolved = true
				}

				relocated, ok := relocateUnderBase(dir, resolvedBase, d.cfg.FileDevicesDirectory)
				if !ok {
					return nil, fmt.Errorf("backing file %s of VG %s is outside the configured base directory %q (which resolves to %q), so its spec.fileDevices entry cannot be expressed; move the file under the base directory or point fileDevicesDirectory at it",
						dev.FilePath, candidate.ActualVGNameOnTheNode, d.cfg.FileDevicesDirectory, resolvedBase)
				}
				buildSpecFileDevicesFromCandidateLog.Info(fmt.Sprintf("backing file %s is reported under the resolved base %q; recording its directory as %q so the imported entry passes validation",
					dev.FilePath, resolvedBase, relocated))
				dir = relocated
			}

			entries = append(entries, v1alpha1.LVMVolumeGroupFileDeviceSpec{
				Name:      entryName,
				Directory: dir,
				Size:      *reconstructFileDeviceSize(dev.Size, candidate.ExtentSize),
			})
		}
	}

	if len(entries) == 0 {
		return nil, nil
	}

	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	return entries, nil
}

// relocateUnderBase rewrites dir — a path as the node reports it, i.e. with every
// symlink component already resolved — to the equivalent path expressed under
// configuredBase, given that configuredBase resolves to resolvedBase.
//
// It reports false when dir is not under resolvedBase at all, which means the
// backing file is genuinely outside the configured subtree and no spec entry can
// describe it.
func relocateUnderBase(dir, resolvedBase, configuredBase string) (string, bool) {
	dir = filepath.Clean(dir)
	resolvedBase = filepath.Clean(resolvedBase)
	configuredBase = filepath.Clean(configuredBase)

	if dir == resolvedBase {
		return configuredBase, true
	}
	prefix := resolvedBase + string(filepath.Separator)
	if !strings.HasPrefix(dir, prefix) {
		return "", false
	}
	return filepath.Join(configuredBase, strings.TrimPrefix(dir, prefix)), true
}

// reconstructFileDeviceSize turns an observed PV size back into the size the
// spec.fileDevices entry that produced it most likely asked for.
//
// `pvs` reports the usable area, which is the backing file minus the metadata
// LVM keeps at the head of the device, floored to whole extents — so it lands
// somewhere in the extent below the requested size. Adding exactly one extent to
// the floored value recovers the request exactly whenever it was a multiple of
// the extent size — which the CRD guarantees, since `size` must be a whole number
// of the binary unit it names.
//
// The guarantee that matters is stated in terms of the PV, not the request: the
// result exceeds the PV size by at most fileDeviceGrowTolerance, which is exactly
// what growFileDevicesIfNeeded ignores. Flooring first is what delivers it.
//
// It can therefore land slightly ABOVE the original request — an entry grown to
// 1025Mi yields a 1024Mi PV and reconstructs as 1028Mi — and that is safe for the
// same reason: the reconciler closes a spec-to-PV gap by growing the backing file,
// and a gap within the tolerance is not a gap it acts on. What must never happen
// is a result that overshoots by MORE than that, because the import would then
// enlarge the Volume Group it was meant to restore and fail outright if the
// filesystem had no room for the difference.
//
// The lower clamp covers the smallest legal entry. A 1Gi file yields a PV of
// 1020Mi, and without the clamp a slightly smaller one could reconstruct to
// below the 1Gi minimum — an imported resource its own agent would then reject
// as invalid.
func reconstructFileDeviceSize(pvSize, extent resource.Quantity) *resource.Quantity {
	extentBytes := extent.Value()
	if extentBytes <= 0 {
		extentBytes = lvmDefaultPhysicalExtent.Value()
	}

	size := pvSize.Value()/extentBytes*extentBytes + extentBytes
	if size < minFileDeviceSize.Value() {
		size = minFileDeviceSize.Value()
	}

	// Round up to a whole mebibyte, because the value has to be writable into
	// spec.fileDevices[].size, whose CRD pattern is ^[0-9]+(Mi|Gi|Ti|Pi|Ei)$.
	// resource.Quantity in BinarySI prints a suffix only for a multiple of the
	// corresponding power of 1024 and falls back to a bare byte count otherwise —
	// and Ki is not in the pattern either. With LVM's default 4Mi extent every
	// result is already a multiple of a mebibyte, but `vgcreate -s` accepts 128Ki,
	// and a Volume Group an administrator handed over can have one: the import
	// would then fail apiserver validation on every discovery cycle with nothing
	// pointing at the extent size.
	//
	// This rounding is why the tolerance on the other side is
	// max(extent, 1Mi) and not one extent: for a sub-mebibyte extent it pushes
	// the result up to 1Mi above the PV, which is several extents. See
	// fileDeviceGrowTolerance.
	size = (size + fileDeviceSizeGranularity - 1) / fileDeviceSizeGranularity * fileDeviceSizeGranularity

	return resource.NewQuantity(size, resource.BinarySI)
}

func convertLVMVGNodes(nodes map[string][]internal.LVMVGDevice, fileNodes map[string][]internal.LVMVGFileDevice) []v1alpha1.LVMVolumeGroupNode {
	// Fast path for the overwhelmingly common case of no file devices
	// (every pure block-device LVG): a single pass over nodes, no extra
	// node-name set to allocate. This runs per LVG on every discover
	// reconcile via hasLVMVolumeGroupDiff, so the allocation matters.
	if len(fileNodes) == 0 {
		lvmvgNodes := make([]v1alpha1.LVMVolumeGroupNode, 0, len(nodes))
		for nodeName, nodeDevices := range nodes {
			lvmvgNodes = append(lvmvgNodes, v1alpha1.LVMVolumeGroupNode{
				Devices: convertLVMVGDevices(nodeDevices),
				Name:    nodeName,
			})
		}
		return lvmvgNodes
	}

	allNodeNames := make(map[string]struct{}, len(nodes)+len(fileNodes))
	for n := range nodes {
		allNodeNames[n] = struct{}{}
	}
	for n := range fileNodes {
		allNodeNames[n] = struct{}{}
	}

	lvmvgNodes := make([]v1alpha1.LVMVolumeGroupNode, 0, len(allNodeNames))
	for nodeName := range allNodeNames {
		node := v1alpha1.LVMVolumeGroupNode{
			Devices: convertLVMVGDevices(nodes[nodeName]),
			Name:    nodeName,
		}
		if fds := fileNodes[nodeName]; len(fds) > 0 {
			node.FileDevices = convertLVMVGFileDevices(fds)
		}
		lvmvgNodes = append(lvmvgNodes, node)
	}

	return lvmvgNodes
}

func convertLVMVGFileDevices(devices []internal.LVMVGFileDevice) []v1alpha1.LVMVolumeGroupFileDevice {
	result := make([]v1alpha1.LVMVolumeGroupFileDevice, 0, len(devices))
	for _, dev := range devices {
		// The entry name is read back out of the backing file's own name rather
		// than looked up in spec.fileDevices. That is what the invertible naming
		// buys: a device whose spec entry has just been removed keeps reporting
		// which entry created it, so the removal shows up as drift instead of
		// erasing the evidence for itself.
		_, entryName, _ := utils.ParseFileDevicePath(dev.FilePath)
		result = append(result, v1alpha1.LVMVolumeGroupFileDevice{
			Name:       entryName,
			FilePath:   dev.FilePath,
			LoopDevice: dev.LoopDevice,
			Size:       dev.Size,
			PVUuid:     dev.PVUUID,
		})
	}
	return result
}

func convertLVMVGDevices(devices []internal.LVMVGDevice) []v1alpha1.LVMVolumeGroupDevice {
	convertedDevices := make([]v1alpha1.LVMVolumeGroupDevice, 0, len(devices))

	for _, dev := range devices {
		convertedDevices = append(convertedDevices, v1alpha1.LVMVolumeGroupDevice{
			BlockDevice: dev.BlockDevice,
			DevSize:     dev.DevSize,
			PVSize:      dev.PVSize,
			PVUuid:      dev.PVUUID,
			Path:        dev.Path,
		})
	}

	return convertedDevices
}

func convertSpecThinPools(thinPools map[string]resource.Quantity) []v1alpha1.LVMVolumeGroupThinPoolSpec {
	result := make([]v1alpha1.LVMVolumeGroupThinPoolSpec, 0, len(thinPools))
	for name, size := range thinPools {
		result = append(result, v1alpha1.LVMVolumeGroupThinPoolSpec{
			Name:            name,
			AllocationLimit: "150%",
			Size:            size.String(),
		})
	}

	return result
}

// importRefusalReason explains why a Volume Group whose owner tag names an existing
// LVMVolumeGroup must not be imported under a new name.
//
// Separated from the discovery loop so the wording — the only thing an operator
// gets — is testable, and because the two cases it distinguishes are diagnosed
// completely differently.
func importRefusalReason(candidate internal.LVMVolumeGroupCandidate, taken v1alpha1.LVMVolumeGroup) string {
	why := fmt.Sprintf("its %s tag names the LVMVolumeGroup %s, which already exists", internal.LVMVolumeGroupTag, candidate.LVMVGName)
	if taken.Spec.ActualVGNameOnTheNode == candidate.ActualVGNameOnTheNode {
		return why + fmt.Sprintf(" for the same VG on node %s. If the VG is on shared storage, it must not be imported twice:"+
			" nothing is wrong if that node is the one serving it, otherwise move the LVMVolumeGroup to this node."+
			" If this node's disk is a clone of that node's, give the VG a new UUID (`vgchange -u %s`) and drop the tag"+
			" (`vgchange --deltag %s=%s %s`)",
			taken.Spec.Local.NodeName, candidate.ActualVGNameOnTheNode,
			internal.LVMVolumeGroupTag, candidate.LVMVGName, candidate.ActualVGNameOnTheNode)
	}
	// The remedy belongs in the message for the same reason it does in
	// refuseFileBackedImport: this is a terminal refusal, and the operator's only
	// other source is a metric that says a count and not what to do about it.
	return why + fmt.Sprintf(" for VG %s — the tag is on two Volume Groups."+
		" Retag one of them with vgchange --deltag/--addtag, or delete the LVMVolumeGroup that no longer describes its Volume Group",
		taken.Spec.ActualVGNameOnTheNode)
}

// foreignOwnerRefusalReason explains why a Volume Group whose owner tag names an
// LVMVolumeGroup this cluster does not have is not imported, and what to do about
// it. The remedy is in the message for the same reason it is in
// importRefusalReason: the refusal is terminal and leaves nothing in the API but a
// counter, so the operator's only other source is this line in one node's log.
func foreignOwnerRefusalReason(candidate internal.LVMVolumeGroupCandidate, nodeName string) string {
	return fmt.Sprintf("its %s tag names the LVMVolumeGroup %s, which does not exist in this cluster."+
		" The tag is written when this module creates a Volume Group, so this one was created by another cluster's agent"+
		" (a nested cluster whose disk this node can see), or its LVMVolumeGroup was deleted here."+
		" It is not imported. To take it under management deliberately, create an LVMVolumeGroup named %s with"+
		" spec.actualVGNameOnTheNode=%s and spec.local.nodeName=%s, or hand it over as a new Volume Group with"+
		" `vgchange --deltag %s=%s %s` on the node",
		internal.LVMVolumeGroupTag, candidate.OwnerTag, candidate.OwnerTag, candidate.ActualVGNameOnTheNode, nodeName,
		internal.LVMVolumeGroupTag, candidate.OwnerTag, candidate.ActualVGNameOnTheNode)
}

// refusedOwnerLabel is the lvg_name label a refusal over the owner tag is counted
// under: the tagged name when it is a usable LVMVolumeGroup name, empty otherwise.
//
// The tag was written by another cluster's agent, and it is the one piece of a
// foreign cluster's metadata that reaches this node's telemetry. A label value is
// a Prometheus series, and an unbounded set of foreign strings must not become a
// series each — a guest with a bug, or a hostile one, could mint thousands. A
// usable name is bounded the way every other lvg_name label already is, by the
// resource-name rules, and that bound is the label's protection. The log line
// keeps the raw tag: the operator needs the exact value for `vgchange --deltag`,
// and the LVM tag charset admits no newline to inject through.
func refusedOwnerLabel(candidate internal.LVMVolumeGroupCandidate) string {
	if candidate.LVMVGNameGenerated {
		return ""
	}
	return candidate.LVMVGName
}

func generateLVMVGName() string {
	return "vg-" + string(uuid.NewUUID())
}

// lvgNameForCandidate picks the name the imported LVMVolumeGroup will get.
//
// A Volume Group this module created carries the name of its LVMVolumeGroup in
// the storage.deckhouse.io/lvmVolumeGroupName tag, so re-importing one after its
// resource was lost should restore that name rather than mint a new one. For
// file-backed Volume Groups it is not merely nicer: the backing files are named
// after the owning LVMVolumeGroup, so a freshly generated name would not match
// them, the agent would fail to recognise its own file devices, and the import
// would produce a resource that cannot describe what is on the node.
//
// A Volume Group tagged only as managed — one an administrator created by hand
// and handed over with storage.deckhouse.io/enabled=true — carries no name, and
// still gets a generated one.
//
// The tag value is validated rather than trusted. The agent only ever writes a
// name that was already a valid resource name into it, but an administrator
// handing a Volume Group over can write the tag by hand, and LVM's own tag
// charset is far wider than a DNS-1123 subdomain (uppercase, '/', '=', ':', up
// to 1024 characters). An unusable value would make Create fail with Invalid on
// every discovery cycle, with nothing in the log pointing at the tag. ok is
// false in that case so the caller can say so once and decide what to do —
// for a file-backed VG the name is not substitutable, so it must not silently
// fall back to a generated one.
func lvgNameForCandidate(vg internal.VGData) (name string, fromTag, ok bool) {
	_, tagged := utils.ReadValueFromTags(vg.VGTags, internal.LVMVolumeGroupTag)
	if tagged == "" {
		return generateLVMVGName(), false, true
	}
	if errs := validation.IsDNS1123Subdomain(tagged); len(errs) > 0 {
		return tagged, true, false
	}
	// The agent copies the resource name into the kubernetes.io/metadata.name
	// label, and a label value is capped at 63 characters. A longer name leaves
	// the LVMVolumeGroup unable to ever be labelled, so it is no more usable than
	// a malformed one. The bound is the label-value limit specifically, not the
	// DNS-1035 one that happens to share its number: the two are independent and
	// only one of them is what actually rejects the write.
	if len(tagged) > validation.LabelValueMaxLength {
		return tagged, true, false
	}
	return tagged, true, true
}

func filterManagedVGs(vgs []internal.VGData) []internal.VGData {
	filtered := make([]internal.VGData, 0, len(vgs))

	for _, vg := range vgs {
		if utils.HasManagedTag(vg.VGTags) {
			filtered = append(filtered, vg)
		}
	}

	return filtered
}
