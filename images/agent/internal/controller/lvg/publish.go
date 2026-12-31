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

package lvg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpoolstatus"
)

// PoolStatusSource shares scan diagnostics and figures between the discoverer,
// which records the issues lvs reports, and the figures publisher, which alone
// computes the rows of status.thinPools. Data-growth observations belong to the exact
// request that produced them.
type PoolStatusSource struct {
	Potentials interface {
		PotentialDataBytes(vgName, poolName, vgUUID string) (int64, bool)
		PotentialForStatus(vgName, poolName, vgUUID string) (size int64, known, pending bool)
	}
	Cache          *cache.Cache
	Figures        *thinpoolusage.Store
	mu             sync.RWMutex
	issues         map[thinpoolusage.PoolKey]string
	shortages      map[thinpoolusage.PoolKey][]dataShortage
	metadataIssues map[thinpoolusage.PoolKey]metadataIssue
	// growthMetadataIssues holds the messages the metadata step of a growth
	// (extendThinPoolWithReserve) or of a creation
	// (Reconciler.growCreatedPoolMetadata) left. It is kept apart from the
	// records of the MetadataExtender because its target is the one the
	// target of the data needs, more than the pool needs at its present size:
	// a pass of the extender finding that the pool needs no extension does
	// not make it unwanted, and only the reconcile, which chose the target,
	// can tell that it is. Each owner writes and retires its own record. A
	// record of a step whose metadata reached the size sent (reached) names
	// the spare, which the group shares, not the target: the reconcile does
	// not retire it for a target it no longer wants. Only a recovery
	// (metadataIssueResolved), as for a record of the extender, the pool
	// leaving the spec (retireGrowthMetadataIssues) or another UUID of the
	// group retire it.
	growthMetadataIssues map[thinpoolusage.PoolKey]metadataIssue
	// WakeFigures asks the figures publisher for a pass
	// (thinpoolusage.Sampler.Wake); nil asks nothing. The discoverer calls it
	// after every pass over a scan of LVM, so the rows of status.thinPools,
	// which the publisher alone computes, follow a pool LVM created or
	// removed; the reconcile calls it when the spec changes the allocation
	// limit of a pool (Reconciler.wakeFiguresOnAllocationLimitChange), so
	// availableSpace follows the limit; snapshot admission calls it with a
	// request for metadata (RequestMetadataExtension).
	WakeFigures func()
	// requests are the one-off requests of snapshot admission for the
	// metadata of a pool, by the UID of the snapshot; the MetadataExtender
	// takes them all on its next pass (takeMetadataRequests).
	requests map[types.UID]metadataRequestOfSnapshot
	// steps are the sizes the metadata steps the MetadataExtender queued and
	// has not completed extend the metadata to, by pool. The reserve of a
	// growth holds them (metadataExtensionReserve): the request a step was
	// queued for is gone by then, and the occupancy alone may not ask for it.
	steps map[thinpoolusage.PoolKey]uint64
	// stepEnds are when the last command that may have grown the metadata of
	// each pool ended, by pool, whatever came of it: a step of the
	// MetadataExtender, and the metadata step and the extension of the data of
	// the growth of the pool (Reconciler.extendThinPoolWithReserve), with
	// which LVM grows the metadata when its estimate of them for the new size
	// is more than they have.
	// A request measured before it does not count (takeMetadataRequests).
	stepEnds map[thinpoolusage.PoolKey]time.Time
	// lastRoom is what the room of the metadata step of each pool made its
	// row say on the last pass of the MetadataExtender
	// (MetadataExtender.publishBudgets), by pool. A listing that predates a
	// command does not tell the room, and the series of the deficit and the
	// message of the row keep what of it was last published that the room
	// decides (thinPoolJudgements).
	lastRoom map[thinpoolusage.PoolKey]roomFindings
}

// roomFindings is what the room of the metadata step of a pool, as a listing
// of its Volume Group tells it, makes its row say: the cause of the metadata
// deficit (PoolJudgement.Deficit), and whether the message names the failed
// extension as what makes the pool CriticalNotExtendable
// (PoolJudgement.Refusal).
type roomFindings struct {
	deficit string
	refusal bool
}

// setLastRoom records what the room of the metadata step of the pools of the
// node made their rows say on a pass of the MetadataExtender (lastRoom).
func (s *PoolStatusSource) setLastRoom(findings map[thinpoolusage.PoolKey]roomFindings) {
	s.mu.Lock()
	s.lastRoom = findings
	s.mu.Unlock()
}

// metadataRequestOfSnapshot is what one snapshot asks of the metadata of a
// pool: the pool, the bytes of metadata it needs, and when the measurement
// they were judged on started.
type metadataRequestOfSnapshot struct {
	key      thinpoolusage.PoolKey
	need     uint64
	measured time.Time
}

// RequestMetadataExtension asks the MetadataExtender, for the snapshot of
// the UID snapshot, to extend the metadata of the pool of key so that need
// bytes more fit, judged on a measurement of the pool started at measured,
// and wakes the figures publisher for a pass. The request is kept by the
// snapshot across the whole store: a later request of the same snapshot
// replaces it, whichever pool it names, and requests of different snapshots
// add up. It lives until the next pass of the extender takes it
// (takeMetadataRequests), whatever comes of that pass; a snapshot still
// waiting asks again on its next admission. Requests are held in memory: a
// restart loses them, and the next admission asks again.
func (s *PoolStatusSource) RequestMetadataExtension(key thinpoolusage.PoolKey, snapshot types.UID, need uint64, measured time.Time) {
	s.mu.Lock()
	s.requests[snapshot] = metadataRequestOfSnapshot{key: key, need: need, measured: measured}
	s.mu.Unlock()
	s.wakeFigures()
}

// takeMetadataRequests takes every request held, leaving none, in one action
// under the lock: a request made while the pass that took them goes on stays
// for the next one. It returns the metadata asked of each pool, the sum over
// its snapshots, of the requests judged on a measurement started after the
// last command that may have grown the metadata of their pool ended
// (stepEnds): a step of the MetadataExtender, or the metadata step or the
// extension of the data of a growth. A request measured before it counts
// metadata the command may have grown since: an admission retried while the
// step it asked for is queued asks again on the metadata from before the
// step, a growth may have grown the metadata past what a request asked for,
// and a step for such a request, sized on the metadata after the command,
// would extend them, by up to as much again, for a need already met. Such a
// request goes with the others; a snapshot that still needs more asks again
// on its next admission, on a measurement after the command.
func (s *PoolStatusSource) takeMetadataRequests() map[thinpoolusage.PoolKey]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	taken := s.requests
	s.requests = map[types.UID]metadataRequestOfSnapshot{}
	needs := make(map[thinpoolusage.PoolKey]uint64, len(taken))
	for _, request := range taken {
		if request.measured.After(s.stepEnds[request.key]) {
			needs[request.key] += request.need
		}
	}
	return needs
}

// recordStepEnd records that a command that may have grown the metadata of
// the pool of key ended at ended (stepEnds), keeping the later of two ends.
func (s *PoolStatusSource) recordStepEnd(key thinpoolusage.PoolKey, ended time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ended.After(s.stepEnds[key]) {
		s.stepEnds[key] = ended
	}
}

// setPendingStep records the size the metadata step queued for the pool of
// key extends its metadata to, or retires it when size is 0.
func (s *PoolStatusSource) setPendingStep(key thinpoolusage.PoolKey, size uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if size == 0 {
		delete(s.steps, key)
	} else {
		s.steps[key] = size
	}
}

// PendingMetadataStep is the size the metadata step the MetadataExtender
// queued and has not completed for the pool of key extends its metadata to, 0
// when there is none.
func (s *PoolStatusSource) PendingMetadataStep(key thinpoolusage.PoolKey) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.steps[key]
}

func (s *PoolStatusSource) wakeFigures() {
	if s.WakeFigures != nil {
		s.WakeFigures()
	}
}

// NewPoolStatusSource is the one source of the figures of the thin pools of
// the agent. The cache and the store of the passes are required: every reader
// of the source judges pools on them, and the agent builds both; nil panics.
func NewPoolStatusSource(c *cache.Cache, figures *thinpoolusage.Store) *PoolStatusSource {
	if c == nil || figures == nil {
		panic("the cache and the store of the thin pool measurements are required")
	}
	return &PoolStatusSource{Cache: c, Figures: figures, issues: map[thinpoolusage.PoolKey]string{}, shortages: map[thinpoolusage.PoolKey][]dataShortage{}, metadataIssues: map[thinpoolusage.PoolKey]metadataIssue{}, growthMetadataIssues: map[thinpoolusage.PoolKey]metadataIssue{},
		requests: map[types.UID]metadataRequestOfSnapshot{}, steps: map[thinpoolusage.PoolKey]uint64{}, stepEnds: map[thinpoolusage.PoolKey]time.Time{}, lastRoom: map[thinpoolusage.PoolKey]roomFindings{}}
}

// metadataRefusalMessage names, on a pool whose metadata are at least 80%
// occupied, the failed extension (metadataExtensionFailedAt) that makes them
// CriticalNotExtendable although the Volume Group has room for the extension.
const metadataRefusalMessage = "Metadata are CriticalNotExtendable: a command extending the metadata failed and no extension has succeeded since metadataExtensionFailedAt; find the lvextend error in the agent log (sds_node_configurator_thin_pool_metadata_extensions_total{result=\"command_error\"} counts the attempts whose command reported an error, a refusal for want of free space and a warning of LVM that the metadata spare has no room to grow included) and remove its cause"

// metadataIssue is the message an extension of the metadata of a pool left on
// it, with the target it did not reach and the UUID of the Volume Group the
// pool was in. It is retired by a pass that sees the metadata at the target
// and the spare covering the largest metadata of the group, and once the
// Volume Group of that name has another UUID; a record of the
// MetadataExtender also by a measured pass in which the pool needs no
// extension; a record of the metadata step of a growth or of a creation also
// once its pool leaves the spec, whatever it names, and, when its metadata
// fell short of the size sent, by the reconcile that no longer wants its
// target.
type metadataIssue struct {
	message string
	target  uint64
	vgUUID  string
	after   time.Time
	// reached is a record of a step whose read after it listed the metadata
	// at least at the size sent: what it names is the spare left short, and
	// the error the command reported with it, not a shortfall of the
	// metadata.
	reached bool
}

// dataShortage is why a pool stays below the target the reconcile chose for
// it, kept with that target and with the UUID and size of the Volume Group the
// reconcile decided on: the group as vgs reported it after the commands of the
// reconcile, which the cache and status.vgSize may not have seen yet. Neither
// the publication nor the clean-up recomputes the target from them.
type dataShortage struct {
	groupName  string
	uid        types.UID
	generation int64
	spec       v1alpha1.LVMVolumeGroupThinPoolSpec
	message    string
	target     resource.Quantity
	vgUUID     string
	vgSize     resource.Quantity
	// deferred marks why the growth of the pool waits for a later round
	// rather than a shortfall of space; only it is retired by a round that
	// finds the pool fit to grow.
	deferred bool
}

// matches tells whether group is the object the record was made for: the
// same name, UID and generation. The spec of a group with a generation is the
// one the record was made from, entry of the pool included, as every change of
// the spec raises the generation, and its node never changes.
func (d dataShortage) matches(group *v1alpha1.LVMVolumeGroup) bool {
	return group.Name == d.groupName && group.UID == d.uid && group.Generation == d.generation
}

// current tells whether the shortage still describes the pool lv of the
// Volume Group vg: the group and its entry of the pool are the ones the
// reconcile decided for (matches), the Volume Group has the same UUID, the
// pool is still below the recorded target, and, for a pool of a percentage
// size, the Volume Group is no larger than the one the reconcile sized it by
// — a larger group gives another target, which the next reconcile chooses. A
// smaller size is most often a view that has not seen the growth yet (the
// cache lags behind vgs), so it neither retires nor reshapes the record; a
// group that did shrink is settled by the reconcile, which retires the record
// once it finds the pool at its new target.
func (d dataShortage) current(group *v1alpha1.LVMVolumeGroup, vg internal.VGData, lv internal.LVData) bool {
	if !d.matches(group) || vg.VGName != group.Spec.ActualVGNameOnTheNode || d.vgUUID != vg.VGUUID {
		return false
	}
	if lv.VGName != vg.VGName || lv.LVName != d.spec.Name || !isThinPool(lv) || lv.LVSize.Cmp(d.target) >= 0 {
		return false
	}
	return !strings.HasSuffix(d.spec.Size, "%") || vg.VGSize.Cmp(d.vgSize) <= 0
}

// poolObservation contains physical facts once per pool. Byte values keep
// equivalent LVM quantity encodings from looking like physical changes.
type poolObservation struct {
	data, metadata, spare uint64
}

func observePool(key thinpoolusage.PoolKey, lvs []internal.LVData) poolObservation {
	result := poolObservation{}
	metadataName := key.Pool + "_tmeta"
	for _, lv := range lvs {
		if lv.VGName == key.VG && lv.LVName == key.Pool && isThinPool(lv) {
			result.data, _ = quantityBytes(lv.LVSize)
			if lv.MetadataLv != "" {
				metadataName = strings.Trim(lv.MetadataLv, "[]")
			}
		}
	}
	var spare resource.Quantity
	for _, lv := range lvs {
		if lv.VGName != key.VG {
			continue
		}
		name := strings.Trim(lv.LVName, "[]")
		if name == metadataName {
			result.metadata, _ = quantityBytes(lv.LVSize)
		}
		if strings.HasSuffix(name, "_pmspare") && lv.LVSize.Cmp(spare) > 0 {
			spare = lv.LVSize
		}
	}
	result.spare, _ = quantityBytes(spare)
	return result
}

func (s *PoolStatusSource) storeDataObservation(key thinpoolusage.PoolKey, next dataShortage, remove bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := s.shortages[key]
	entries = slices.DeleteFunc(entries, func(old dataShortage) bool { return old.groupName == next.groupName && old.spec == next.spec })
	if !remove {
		entries = append(entries, next)
	}
	if len(entries) == 0 {
		delete(s.shortages, key)
	} else {
		s.shortages[key] = entries
	}
}

// SetDataShortage records why the pool of spec stays below target, the size
// the reconcile chose for it in the Volume Group vg, or retires the record
// when message is empty.
func (s *PoolStatusSource) SetDataShortage(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, target resource.Quantity, message string) {
	next := dataShortage{groupName: group.Name, uid: group.UID, generation: group.Generation, spec: spec, message: message, target: target.DeepCopy(), vgUUID: vg.VGUUID, vgSize: vg.VGSize.DeepCopy()}
	s.storeDataObservation(thinpoolusage.PoolKey{VG: group.Spec.ActualVGNameOnTheNode, Pool: spec.Name}, next, message == "")
}

// SetGrowthDeferral records why the growth of the pool of spec waits for a
// later round, in place of a shortfall recorded for it; target and vg are as
// in SetDataShortage.
func (s *PoolStatusSource) SetGrowthDeferral(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec, vg internal.VGData, target resource.Quantity, message string) {
	next := dataShortage{groupName: group.Name, uid: group.UID, generation: group.Generation, spec: spec, message: message, target: target.DeepCopy(), vgUUID: vg.VGUUID, vgSize: vg.VGSize.DeepCopy(), deferred: true}
	s.storeDataObservation(thinpoolusage.PoolKey{VG: group.Spec.ActualVGNameOnTheNode, Pool: spec.Name}, next, message == "")
}

// retireGrowthDeferral retires the record of a deferred growth of the pool of
// spec, if that is what is recorded for it; a shortfall stays.
func (s *PoolStatusSource) retireGrowthDeferral(group *v1alpha1.LVMVolumeGroup, spec v1alpha1.LVMVolumeGroupThinPoolSpec) {
	key := thinpoolusage.PoolKey{VG: group.Spec.ActualVGNameOnTheNode, Pool: spec.Name}
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := slices.DeleteFunc(s.shortages[key], func(old dataShortage) bool { return old.deferred && old.groupName == group.Name && old.spec == spec })
	if len(entries) == 0 {
		delete(s.shortages, key)
	} else {
		s.shortages[key] = entries
	}
}

// clearObsoleteDataShortages retires the records of group that no longer
// describe their pool (dataShortage.current) as the cache sees it: the group
// or its entry of the pool changed, the Volume Group was replaced, the pool
// reached the recorded target or is gone, or a percentage pool's Volume Group
// grew past the one the reconcile sized it by. Each entry is retired
// independently. Metadata and scan diagnostics have separate owners and
// remain available to publication. A stale group cannot retire records of a
// newer generation of the same UID.
func (s *PoolStatusSource) clearObsoleteDataShortages(group *v1alpha1.LVMVolumeGroup, lvs []internal.LVData) {
	s.clearDataShortages(group, lvs, false)
}

// clearDataShortages also limits publication cleanup to the UID whose status
// was accepted. A reconciler may retire records of a replaced object; a
// publisher completing an older write must leave the replacement's records.
func (s *PoolStatusSource) clearDataShortages(group *v1alpha1.LVMVolumeGroup, lvs []internal.LVData, sameUIDOnly bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, entries := range s.shortages {
		kept := entries[:0]
		for _, shortage := range entries {
			if shortage.groupName != group.Name || shortage.uid == group.UID && shortage.generation > group.Generation || sameUIDOnly && shortage.uid != group.UID {
				kept = append(kept, shortage)
				continue
			}
			if key.VG != group.Spec.ActualVGNameOnTheNode {
				continue
			}
			vg := s.Cache.FindVG(key.VG)
			if vg == nil {
				continue
			}
			for _, lv := range lvs {
				if lv.VGName == key.VG && lv.LVName == key.Pool && shortage.current(group, *vg, lv) {
					kept = append(kept, shortage)
					break
				}
			}
		}
		if len(kept) == 0 {
			delete(s.shortages, key)
		} else {
			s.shortages[key] = kept
		}
	}
}

// recordMetadataIssue records the message an extension of the metadata to
// target by the MetadataExtender left on the pool in the Volume Group of
// vgUUID, or retires the record when message is empty.
func (s *PoolStatusSource) recordMetadataIssue(key thinpoolusage.PoolKey, vgUUID string, target uint64, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	storeMetadataIssue(s.metadataIssues, key, vgUUID, target, message, false)
}

// recordGrowthMetadataIssue records the message the metadata step of a
// growth or of a creation, extending the metadata to target, left on the pool
// in the Volume Group of vgUUID, or retires the record when message is empty.
// reached tells that the read after the step listed the metadata at least at
// target (metadataIssue.reached).
func (s *PoolStatusSource) recordGrowthMetadataIssue(key thinpoolusage.PoolKey, vgUUID string, target uint64, message string, reached bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	storeMetadataIssue(s.growthMetadataIssues, key, vgUUID, target, message, reached)
}

func storeMetadataIssue(issues map[thinpoolusage.PoolKey]metadataIssue, key thinpoolusage.PoolKey, vgUUID string, target uint64, message string, reached bool) {
	if message == "" {
		delete(issues, key)
	} else {
		issues[key] = metadataIssue{message: message, target: target, vgUUID: vgUUID, after: time.Now(), reached: reached}
	}
}

// retireGrowthMetadataIssues retires the records the metadata step of a
// growth or of a creation left on the pools of the Volume Group vg for which
// wanted reports false: the pools are no longer in the spec.
func (s *PoolStatusSource) retireGrowthMetadataIssues(vg string, wanted func(pool string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key := range s.growthMetadataIssues {
		if key.VG == vg && !wanted(key.Pool) {
			delete(s.growthMetadataIssues, key)
		}
	}
}

// retireUnwantedGrowthMetadataIssue retires the record the metadata step of
// a growth or of a creation left on the pool of key when the reconcile no
// longer wants its target, unless the step reached the size it was sent with
// (metadataIssue.reached): the spare it names is short whatever the target.
// Only a recovery (clearRecoveredMetadataIssues), the pool leaving the spec
// (retireGrowthMetadataIssues) or another UUID of the group retire that
// record.
func (s *PoolStatusSource) retireUnwantedGrowthMetadataIssue(key thinpoolusage.PoolKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if issue, found := s.growthMetadataIssues[key]; found && !issue.reached {
		delete(s.growthMetadataIssues, key)
	}
}

// Retire only an observed recovery of the attempted metadata target. A later
// readable measurement must agree with discovered tmeta, and the shared spare
// must cover the largest metadata of the group (metadataIssueResolved).
// Neither an old pass nor a missing physical input proves recovery.
// A record made in a Volume Group that has another UUID now is retired as well.
func (s *PoolStatusSource) clearRecoveredMetadataIssues(pass thinpoolusage.Pass) {
	lvs, vgs := s.Cache.PoolSnapshot()
	duplicates := findDuplicateVGNames(vgs)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, issues := range []map[thinpoolusage.PoolKey]metadataIssue{s.metadataIssues, s.growthMetadataIssues} {
		for key, issue := range issues {
			if _, duplicate := duplicates[key.VG]; duplicate {
				continue
			}
			at := slices.IndexFunc(vgs, func(vg internal.VGData) bool { return vg.VGName == key.VG })
			if at < 0 {
				continue
			}
			// The Volume Group the record was made in is gone; a group of
			// the same name now does not inherit it.
			if issue.vgUUID != "" && vgs[at].VGUUID != issue.vgUUID {
				delete(issues, key)
				continue
			}
			if metadataIssueResolved(key, issue, pass, lvs, false) {
				delete(issues, key)
			}
		}
	}
}

// retireUnneededMetadataIssue retires the record the MetadataExtender left on
// a pool that pass found to need no extension of its metadata: the target of
// the record is no longer wanted. A record of the growth is not its to retire
// (see growthMetadataIssues). The rest of the proof is that of a recovery, so a pass older than
// the record, a pool not measured or measured unlike LVM reports it, and a
// spare that does not cover the largest metadata of the group keep it.
func (s *PoolStatusSource) retireUnneededMetadataIssue(key thinpoolusage.PoolKey, pass thinpoolusage.Pass) {
	lvs, vgs := s.Cache.PoolSnapshot()
	duplicates := findDuplicateVGNames(vgs)
	s.mu.Lock()
	defer s.mu.Unlock()
	issue, ok := s.metadataIssues[key]
	if _, duplicate := duplicates[key.VG]; !ok || duplicate || !slices.ContainsFunc(vgs, func(vg internal.VGData) bool { return vg.VGName == key.VG }) {
		return
	}
	if metadataIssueResolved(key, issue, pass, lvs, true) {
		delete(s.metadataIssues, key)
	}
}

// metadataIssueResolved tells whether pass, newer than the record, measured
// the pool readable and active with the metadata LVM reports, the spare
// covers the largest metadata of the thin pools of the group, those of the
// pool among them, and the metadata of the pool are at the target of the
// record, or need not be (unneeded). A spare that covers the pool and lags
// another pool of the group is still short: the next step of any pool asks
// LVM to grow it to the largest metadata (metadataReadbackIssue).
func metadataIssueResolved(key thinpoolusage.PoolKey, issue metadataIssue, pass thinpoolusage.Pass, lvs []internal.LVData, unneeded bool) bool {
	pool, ok := pass.Pools[key]
	if !pass.Started.After(issue.after) || !ok || !pool.Active || pool.Error != "" {
		return false
	}
	physical := observePool(key, lvs)
	_, largest := groupMetadataVolumes(key.VG, lvs)
	return physical.data > 0 && physical.metadata > 0 && (unneeded || physical.metadata >= issue.target) &&
		physical.spare >= max(physical.metadata, largest) && pool.Status.MetadataLVBytes == physical.metadata
}

func (s *PoolStatusSource) setIssues(issues map[string]map[string]string, vgs []internal.VGData) {
	next := map[thinpoolusage.PoolKey]string{}
	for _, vg := range vgs {
		for pool, message := range issues[vg.VGName+vg.VGUUID] {
			next[thinpoolusage.PoolKey{VG: vg.VGName, Pool: pool}] = message
		}
	}
	s.mu.Lock()
	s.issues = next
	s.mu.Unlock()
}

// poolStatusOptions are what the rows of the pools are computed with beyond
// the listing: the pass, the messages the steps left, the data shortages, and
// LastRoom, what the room of the metadata step of each pool made its row say
// when it was last published (PoolStatusSource.lastRoom).
type poolStatusOptions struct {
	Pass          thinpoolusage.Pass
	Log           logger.Logger
	Shortages     map[thinpoolusage.PoolKey]string
	DataShortages map[thinpoolusage.PoolKey][]dataShortage
	LastRoom      map[thinpoolusage.PoolKey]roomFindings
}

func (s *PoolStatusSource) options(pass thinpoolusage.Pass, log logger.Logger) poolStatusOptions {
	s.clearRecoveredMetadataIssues(pass)
	s.mu.RLock()
	defer s.mu.RUnlock()
	shortages := make(map[thinpoolusage.PoolKey]string, len(s.metadataIssues)+len(s.growthMetadataIssues))
	data := make(map[thinpoolusage.PoolKey][]dataShortage, len(s.shortages))
	for k, v := range s.shortages {
		data[k] = slices.Clone(v)
	}
	for k, v := range s.metadataIssues {
		shortages[k] = v.message
	}
	for k, v := range s.growthMetadataIssues {
		shortages[k] = appendPoolMessage(shortages[k], v.message)
	}
	return poolStatusOptions{Pass: pass, Log: log, Shortages: shortages, DataShortages: data, LastRoom: maps.Clone(s.lastRoom)}
}

// PoolStatus computes admission and publication from the same topology and
// capacity formula. The supplied pass may be a fresh, pool-local measurement.
//
// It only reads. Its callers — snapshot admission, the metadata extension
// handler and the metadata step of pool growth — may hold a copy of the
// LVMVolumeGroup older than the one the reconciler acted on, and retiring
// data-shortage records against that copy would erase what the reconciler
// wrote for the newer generation. Records are retired by their writers, which
// hold the current object: the figures publisher on every pass, before the
// metadata extension handler, and the reconciler before it validates or grows
// pools.
func (s *PoolStatusSource) PoolStatus(group v1alpha1.LVMVolumeGroup, pass thinpoolusage.Pass, poolName string, log logger.Logger) (v1alpha1.LVMVolumeGroupThinPoolStatus, error) {
	judgement, err := s.JudgePool(group, pass, poolName, log)
	return judgement.Status, err
}

// JudgePool is PoolStatus with what the same listing of the Volume Group
// tells of the metadata of the pool beyond its row (PoolJudgement): the
// verdict, the reason of a shortfall and whether a step fits are all judged
// on one snapshot of the cache, so no change of the group between two reads
// of it makes them disagree. A Volume Group the snapshot holds more than once
// or not at all is an error: the pool cannot be judged now.
func (s *PoolStatusSource) JudgePool(group v1alpha1.LVMVolumeGroup, pass thinpoolusage.Pass, poolName string, log logger.Logger) (PoolJudgement, error) {
	lvs, vgs := s.Cache.PoolSnapshot()
	if _, duplicate := findDuplicateVGNames(vgs)[group.Spec.ActualVGNameOnTheNode]; duplicate {
		return PoolJudgement{}, fmt.Errorf("ambiguous volume group %s", group.Spec.ActualVGNameOnTheNode)
	}
	for _, vg := range vgs {
		if vg.VGName != group.Spec.ActualVGNameOnTheNode {
			continue
		}
		inputs := poolInputs(sortThinPoolsByVG(getThinPools(lvs), []internal.VGData{vg}), sortLVByThinPool(lvs), vg, s.poolIssues(vg), lvs)
		judgements, err := thinPoolJudgements(group, inputs, s.options(pass, log))
		if err != nil {
			return PoolJudgement{}, err
		}
		for _, judgement := range judgements {
			if judgement.Status.Name == poolName {
				return judgement, nil
			}
		}
	}
	return PoolJudgement{}, fmt.Errorf("thin pool %s is not discovered", poolName)
}

// PoolJudgement is the status of a thin pool computed on one listing of its
// Volume Group, with what the same listing tells of its metadata: Deficit, the
// reason of their shortfall the message of the status names
// (metadataDeficit); Growth, whether they can grow by one extent; and
// Refusal, whether the message of the status names the failed extension as
// what makes them CriticalNotExtendable (metadataRefusalMessage), which it
// does when they can grow. A listing that predates a command does not tell
// whether the step fits: Growth is then unknown below the LVM limit; a
// Deficit that turns on the room is vg_free when the pool was last published
// with vg_free, and none otherwise; and the Refusal of a CriticalNotExtendable
// that stands is the one the pool was last published with
// (poolStatusOptions.LastRoom).
type PoolJudgement struct {
	Status  v1alpha1.LVMVolumeGroupThinPoolStatus
	Deficit string
	Growth  MetadataGrowth
	Refusal bool
}

// MetadataGrowth is whether the metadata of a pool can grow by one extent, as
// the verdict judges it: the LVM limit leaves an extent, and the free space of
// the Volume Group holds the extent with the growth the spare needs to cover
// the largest metadata of the group after it (thinpool.ExtentStepFits),
// counted from the metadata volume LVM lists. A failed extension, the third
// reason metadata cannot be extended, is in the status
// (metadataExtensionFailedAt).
type MetadataGrowth int

const (
	// MetadataGrowthUnknown is a growth the listing cannot tell: it predates a
	// command that changed the group (internal.VGData.Outdated), or it lists
	// no metadata volume of the pool.
	MetadataGrowthUnknown MetadataGrowth = iota
	// MetadataGrowthPossible is room for an extent below the LVM limit.
	MetadataGrowthPossible
	// MetadataGrowthImpossible is less than an extent left to the LVM limit,
	// or no room for the extent and the growth of the spare.
	MetadataGrowthImpossible
)

// metadataRoom is what one listing of a Volume Group tells of the room of
// the metadata step of one of its pools: the size of the metadata volume, the
// spare, the largest metadata of the pools of the group, which the spare grows
// to cover (thinpool.SpareGrowth), the extent and the free space of the group,
// and whether the listing predates a command that changed the group
// (unknown).
type metadataRoom struct {
	volume, spare, largest, extent, free uint64
	unknown                              bool
}

// growth is whether the metadata can grow by one extent (MetadataGrowth).
func (r metadataRoom) growth() MetadataGrowth {
	switch {
	case r.volume == 0 || r.extent == 0:
		return MetadataGrowthUnknown
	case thinpool.AtLimit(r.volume, r.extent):
		return MetadataGrowthImpossible
	case r.unknown:
		return MetadataGrowthUnknown
	case thinpool.ExtentStepFits(r.volume, r.spare, r.largest, r.extent, r.free):
		return MetadataGrowthPossible
	}
	return MetadataGrowthImpossible
}

// reaches tells whether the metadata can reach size by whole extents from the
// metadata volume without passing the LVM limit.
func (r metadataRoom) reaches(size *big.Int) bool {
	reachable := thinpool.MaxMetadata
	if r.extent > 0 && r.volume <= thinpool.MaxMetadata {
		reachable = r.volume + (thinpool.MaxMetadata-r.volume)/r.extent*r.extent
	}
	return size.Cmp(new(big.Int).SetUint64(reachable)) <= 0
}

// SourceCharge uses the same measured cell as read-only volume accounting.
func SourceCharge(pass thinpoolusage.Pass, lv internal.LVData) (uint64, uint64, error) {
	charge, used, err := utils.SnapshotCharge(pass, lv)
	if err != nil {
		return 0, 0, err
	}
	if used == nil {
		return 0, 0, fmt.Errorf("source volume %s is not measured", lv.LVName)
	}
	return charge, *used, nil
}

func equalQuantity(a, b *resource.Quantity) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Cmp(*b) == 0
}

func quantityOrZero(q *resource.Quantity) resource.Quantity {
	if q == nil {
		return resource.Quantity{}
	}
	return q.DeepCopy()
}
func byteQuantity(n uint64) *resource.Quantity  { return bigQuantity(new(big.Int).SetUint64(n)) }
func bigQuantity(n *big.Int) *resource.Quantity { q := resource.MustParse(n.String()); return &q }

// quantityBytes rounds fractional bytes upward and rejects values outside the
// unsigned byte representation, rather than narrowing a Quantity silently; it
// is thinpoolstatus.Bytes, which reads the rows of the status for the agent and
// the controller alike.
func quantityBytes(q resource.Quantity) (uint64, error) { return thinpoolstatus.Bytes(q) }

// poolAllocationLimits are the allocation limits spec.thinPools sets, by
// pool. A legacy spec may name a pool twice; its last entry sets the limit.
type poolAllocationLimits map[string]string

func allocationLimits(lvg v1alpha1.LVMVolumeGroup) poolAllocationLimits {
	return specAllocationLimits(lvg.Spec.ThinPools)
}

func specAllocationLimits(specs []v1alpha1.LVMVolumeGroupThinPoolSpec) poolAllocationLimits {
	limits := poolAllocationLimits{}
	for _, tp := range specs {
		limits[tp.Name] = tp.AllocationLimit
	}
	return limits
}

// of is the limit the row of the pool carries: the one the spec sets, the
// default when the spec sets none or does not name the pool.
func (l poolAllocationLimits) of(pool string) string {
	if limit := l[pool]; limit != "" {
		return limit
	}
	return internal.AllocationLimitDefaultValue
}

// entry is spec with the allocation limit of its pool. The physical steps of
// the agent — the metadata step of a growth and the budget checked before and
// after it, the metadata step of a creation and the room the pool of the
// whole group is created leaving for it — size the metadata by the limit the
// pool publishes, so a legacy spec that names a pool twice
// spends what the limit of its last entry requires, not what the limit of
// whichever entry comes first does. The size of the entry and its place in
// spec.thinPools stay its own; the checks of the object and the reasons a pool
// waits keep the entry as it is in the spec.
func (l poolAllocationLimits) entry(spec v1alpha1.LVMVolumeGroupThinPoolSpec) v1alpha1.LVMVolumeGroupThinPoolSpec {
	spec.AllocationLimit = l.of(spec.Name)
	return spec
}

// metadataDeficit is why the metadata of a pool, of size metadata, stay below
// what its allocations require (budget.Required), the reason of
// thin_pool_metadata_deficit_bytes, or "" when they do not, or when a step
// that covers them is coming. The causes are taken in this order:
//
//   - monitoring.MetadataDeficitLVMLimit: the metadata cannot reach the
//     requirement by whole extents below the LVM limit, whatever room the
//     Volume Group has;
//   - monitoring.MetadataDeficitBelowThreshold: the pool is measured less
//     than thinpool.MetadataStepPercent occupied, so no step is due, whatever
//     room the Volume Group has;
//   - none: the step is due, or the occupancy is not known — a pool not
//     measured is judged on its topology alone — and it fits the free space
//     of the Volume Group (thinpool.StepRoom of the whole step from the
//     metadata volume, the spare grown to cover the largest metadata of the
//     group included);
//   - monitoring.MetadataDeficitVGFree: the room is short.
//
// Between the last two the listing decides, and one that predates a command
// (room.unknown) does not tell: the reason is "" and known is false, and the
// series of the deficit and the message of the row keep vg_free when it is the
// reason last published (thinPoolJudgements); a lvm_limit or a below_threshold
// last published does not hold here, the cases before having passed.
func metadataDeficit(budget thinpool.Budget, measured bool, metadata uint64, room metadataRoom) (reason string, known bool) {
	switch {
	case new(big.Int).SetUint64(metadata).Cmp(budget.Required) >= 0:
		return "", true
	case !room.reaches(budget.Required):
		return monitoring.MetadataDeficitLVMLimit, true
	case measured && !budget.Due:
		return monitoring.MetadataDeficitBelowThreshold, true
	case room.unknown:
		return "", false
	case thinpool.StepRoom(physicalStep(budget, room.volume).Target, room.volume, room.spare, room.largest, room.extent) <= room.free:
		return "", true
	}
	return monitoring.MetadataDeficitVGFree, true
}

// dmName is the name device-mapper gives the logical volume lv of the Volume
// Group vg, as dmsetup prints it: the two joined by a hyphen, every hyphen of
// either doubled.
func dmName(vg, lv string) string {
	return strings.ReplaceAll(vg, "-", "--") + "-" + strings.ReplaceAll(lv, "-", "--")
}

// statusRowDeficit is metadataDeficit of a pool known from the status of its
// group alone, as after a restart before lvs has answered, with free its
// status.vgFree. The status keeps neither the spare nor the metadata volume,
// so the room is judged as it was before the steps took them: the metadata
// are at the LVM limit or the free space is less than twice the growth of the
// step.
func statusRowDeficit(budget thinpool.Budget, metadata, free uint64) string {
	switch {
	case new(big.Int).SetUint64(metadata).Cmp(budget.Required) >= 0:
		return ""
	case metadata < thinpool.MaxMetadata && free >= 2*budget.Delta:
		return ""
	case budget.Required.Cmp(new(big.Int).SetUint64(thinpool.MaxMetadata)) > 0:
		return monitoring.MetadataDeficitLVMLimit
	}
	return monitoring.MetadataDeficitVGFree
}

// metadataDeficitMessage is the message of the row of a pool whose metadata
// fall short for reason (metadataDeficit), or "" when there is none.
func metadataDeficitMessage(budget thinpool.Budget, reason string, actual, chunk uint64, total *big.Int, metadata uint64) string {
	var remedy string
	switch reason {
	case "":
		return ""
	case monitoring.MetadataDeficitBelowThreshold:
		remedy = fmt.Sprintf("the metadata are less than %d%% occupied, and the agent extends them by itself only from then on, or for a snapshot that needs more of them than are free", thinpool.MetadataStepPercent)
	case monitoring.MetadataDeficitLVMLimit:
		remedy = "LVM metadata size limit; reduce allocationLimit; extra Volume Group space cannot cover the requirement beyond the limit"
		// The lowest allocationLimit the schema accepts is 100%, and the
		// volumes the pool has keep their allocations. When the requirement
		// stays beyond the limit even then, lowering the limit does not
		// help: load has to leave the pool.
		if thinpool.RequiredMetadata(actual, chunk, thinpool.EffectiveRatio(big.NewRat(1, 1), total, actual)).Cmp(new(big.Int).SetUint64(thinpool.MaxMetadata)) > 0 {
			remedy = "LVM metadata size limit, which the requirement exceeds even at an allocationLimit of 100% with what the pool already allocates; move volumes to other thin pools, delete volumes the pool no longer needs, and place new volumes in pools whose metadata covers them; extra Volume Group space cannot cover the requirement beyond the limit"
		}
	default:
		remedy = "insufficient free space in the Volume Group; add a device to LVMVolumeGroup or grow its LUN so the agent can extend metadata"
	}
	return fmt.Sprintf("Metadata deficit: current %d bytes, required %s bytes: %s", metadata, budget.Required.String(), remedy)
}

// scanPostdatesFailure tells whether a scan started at started began after the
// failed extension recorded at failedAt (none recorded: it does). The status
// holds the time of the failure in whole seconds, so the failure happened
// within the second after failedAt, and only a scan started at least a second
// after failedAt surely began after it.
func scanPostdatesFailure(started time.Time, failedAt *metav1.Time) bool {
	return failedAt == nil || !started.Before(failedAt.Add(time.Second))
}

// thinPoolStatuses is the single final pool-status calculation, on the exact
// figures of the pass. The figures publisher writes its result, rounded to
// cells (roundOccupancyToCells); PoolStatus hands it to the readers that judge
// on the pass as it is.
func thinPoolStatuses(lvg v1alpha1.LVMVolumeGroup, inputs []internal.ThinPoolInput, options ...poolStatusOptions) ([]v1alpha1.LVMVolumeGroupThinPoolStatus, error) {
	judgements, err := thinPoolJudgements(lvg, inputs, options...)
	if err != nil {
		return nil, err
	}
	result := make([]v1alpha1.LVMVolumeGroupThinPoolStatus, 0, len(judgements))
	for _, judgement := range judgements {
		result = append(result, judgement.Status)
	}
	return result, nil
}

// thinPoolJudgements is thinPoolStatuses with what the listing tells of the
// metadata of each pool beyond its row (PoolJudgement).
func thinPoolJudgements(lvg v1alpha1.LVMVolumeGroup, inputs []internal.ThinPoolInput, options ...poolStatusOptions) ([]PoolJudgement, error) {
	opts := poolStatusOptions{Log: logger.NewNop()}
	if len(options) > 0 {
		opts = options[0]
	}
	limits := allocationLimits(lvg)
	result := make([]PoolJudgement, 0, len(inputs))
	for _, input := range inputs {
		judgement := PoolJudgement{}
		actual, err := quantityBytes(input.LV.LVSize)
		if err != nil {
			return nil, err
		}
		chunk, err := quantityBytes(input.LV.ChunkSize)
		if err != nil {
			return nil, err
		}
		vgFree, err := quantityBytes(input.VG.VGFree)
		if err != nil {
			return nil, err
		}
		limit := limits.of(input.LV.LVName)
		ratio, err := thinpool.AllocationRatio(limit)
		if err != nil {
			return nil, err
		}
		key := thinpoolusage.PoolKey{VG: input.VG.VGName, Pool: input.LV.LVName}
		pool, exists := opts.Pass.Pools[key]
		measured := exists && pool.Active && pool.Error == "" && pool.Status.MetadataTotalBytes > 0
		tp := v1alpha1.LVMVolumeGroupThinPoolStatus{Name: input.LV.LVName, ActualSize: input.LV.LVSize.DeepCopy(), UsedSize: *byteQuantity(0),
			AllocationLimit: limit, Ready: input.Issue == "", Message: input.Issue,
			MetadataSize: metadataCapacity(input.MetadataLVSize), MetadataVerdict: v1alpha1.ThinPoolMetadataVerdictUnknown}
		if !measured {
			// A pool the pass did not measure — inactive, suspended, needing
			// a check, or with figures that cannot be read — has an unknown
			// occupancy of the data, not zero, and no percentage lvs prints
			// for it stands in for a measurement. The pool keeps the usedSize
			// it was last published with, byte for byte; the unknown shows in
			// its message and metadataVerdict. A pool with none published yet
			// starts at 0.
			for _, published := range lvg.Status.ThinPools {
				if published.Name == input.LV.LVName {
					tp.UsedSize = published.UsedSize.DeepCopy()
				}
			}
		}
		if !measured {
			// The metadata occupancy of a pool without a measurement is
			// unknown as well, and lvs reports none in its place. The pool
			// keeps the metadataUsedSize it was last published with, so
			// what was known of a pool at risk is not lost while the pool
			// cannot be read; the unknown shows in its message and in
			// metadataVerdict, which keeps a CriticalNotExtendable published
			// for the pool and is Unknown otherwise (below), as only a
			// measurement judges it. A pool with none published has none.
			for _, published := range lvg.Status.ThinPools {
				if published.Name == input.LV.LVName && published.MetadataUsedSize != nil {
					kept := published.MetadataUsedSize.DeepCopy()
					tp.MetadataUsedSize = &kept
				}
			}
		}
		// A failed extension of the metadata stays in the status until a
		// measured pass below finds the metadata need nothing
		// (thinpool.Budget.Settled) or an extension succeeds
		// (MetadataExtender.recordExtensionFailure). While the metadata are
		// below the budget only a successful extension retires it, so a pool
		// below 50% whose step for a snapshot failed keeps refusing the
		// snapshots that need its metadata, rather than running the failing
		// command again on every admission. It was seen in the Volume Group
		// the status names, so a pass that computes the pools from a status
		// still naming another UUID than the group LVM has drops it here; the
		// discoverer drops it, and the verdict, from every row in the write
		// that puts the UUID of a Volume Group recreated under the same name
		// into the status (UpdateLVMVolumeGroupByCandidate). A pool the agent
		// cannot measure keeps the failure, as it keeps metadataUsedSize,
		// until it is measured.
		//
		// The same holds for a CriticalNotExtendable verdict: a pool with no
		// verdict of its own on this pass — not measured, or measured while
		// the listing of its group cannot cost a step (thinpool.JudgeMetadata
		// gives none) — keeps the one published for it in the same Volume
		// Group until a measurement judges it again, so an unreadable pool,
		// or one after a restart, does not turn from critical to unknown. Any
		// other verdict of such a pool is Unknown, and a new row, or the row
		// of another pool, inherits nothing.
		keptCritical := false
		for _, published := range lvg.Status.ThinPools {
			if published.Name != input.LV.LVName || lvg.Status.VGUuid != input.VG.VGUUID {
				continue
			}
			if published.MetadataExtensionFailedAt != nil {
				tp.MetadataExtensionFailedAt = published.MetadataExtensionFailedAt.DeepCopy()
			}
			keptCritical = published.MetadataVerdict == v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable
		}
		if keptCritical {
			tp.MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable
		}
		total := new(big.Int)
		for _, lv := range input.Volumes {
			charge, err := utils.ThinVolumeCharge(opts.Pass, lv)
			if err != nil {
				return nil, err
			}
			total.Add(total, new(big.Int).SetUint64(charge))
		}
		tp.AllocatedSize = *bigQuantity(total)
		tp.AvailableSpace, err = utils.GetThinPoolAvailableSpace(tp.ActualSize, tp.AllocatedSize, limit)
		if err != nil {
			return nil, err
		}
		if input.LV.ChunkSize.Sign() > 0 {
			q := input.LV.ChunkSize.DeepCopy()
			tp.ChunkSize = &q
			tp.MaxAddressableSize = bigQuantity(thinpool.AddressableSize(chunk))
		}
		if exists && pool.Error != "" {
			tp.Ready = false
			tp.Message = appendPoolMessage(tp.Message, "Pool measurement unavailable: "+pool.Error)
		}
		if exists && pool.Active && pool.Error == "" && pool.Status.Failed() {
			tp.Ready = false
			device := dmName(input.LV.VGName, input.LV.LVName)
			tp.Message = appendPoolMessage(tp.Message, "Thin pool has failed: LVM reports it failed both when the kernel fails every I/O to it and when the kernel cannot read its status, its metadata for example; dmsetup status --target thin-pool prints Fail for its device in the first case and Error in the second, the device being "+device+"-tpool, or "+device+" when none of its thin volumes is active. With Fail, bring back the device of the Volume Group that went missing or returns errors; reactivating the Volume Group (vgchange -an, then -ay) may then return the pool to service. With Error, or if reactivation does not help, deactivate the pool and its volumes and run lvconvert --repair with global/thin_repair_executable set to /var/lib/deckhouse/sds/bin/thin_repair, installed by the module")
		}
		if measured {
			tp.UsedSize = *byteQuantity(pool.Status.DataUsedBytes)
			tp.MetadataSize = byteQuantity(pool.Status.MetadataTotalBytes)
			tp.MetadataUsedSize = byteQuantity(pool.Status.MetadataUsedBytes)
		}
		// Topology can establish a structural deficit even when occupancy is
		// unknown. Only a successful measurement can establish the occupancy
		// verdict, and it is judged on the exact figures of the pass, the
		// extent, the spare and the largest metadata of the group, whatever
		// the budget of the pool.
		// The occupancy is that of the measurement, of the metadata size it
		// measured; what a step costs is judged on the listing of the group,
		// from the metadata volume it lists (thinpool.MetadataFigures): a step
		// may have completed after the measurement.
		if tp.MetadataSize != nil {
			metadata, err := quantityBytes(*tp.MetadataSize)
			if err != nil {
				return nil, err
			}
			extent, err := quantityBytes(extentSizeForThinPoolAlign(&lvg, &input.VG))
			if err != nil {
				return nil, err
			}
			room := metadataRoom{extent: extent, free: vgFree, unknown: input.VG.Outdated}
			if input.SpareLVSize != nil {
				if room.spare, err = quantityBytes(*input.SpareLVSize); err != nil {
					return nil, err
				}
			}
			if input.MetadataLVSize != nil {
				if room.volume, err = quantityBytes(*input.MetadataLVSize); err != nil {
					return nil, err
				}
			}
			if input.LargestMetadataLVSize != nil {
				if room.largest, err = quantityBytes(*input.LargestMetadataLVSize); err != nil {
					return nil, err
				}
			}
			judgement.Growth = room.growth()
			occupied := uint64(0)
			if measured {
				occupied = pool.Status.MetadataUsedBytes
			}
			var budget *thinpool.Budget
			if chunk > 0 {
				b := thinpool.MetadataBudget(actual, chunk, total, ratio, metadata, occupied)
				budget = &b
			}
			if measured && budget != nil && budget.Settled() && scanPostdatesFailure(opts.Pass.Started, tp.MetadataExtensionFailedAt) {
				// Only a measurement tells that the metadata need nothing:
				// without the occupancy a pool unreadable or inactive could
				// look as needing nothing. And only a measurement of a scan
				// started after the failure: a pass republishes the scan it
				// has whatever wakes it, and the figures of a scan from
				// before the failed command say nothing of the metadata after
				// it.
				tp.MetadataExtensionFailedAt = nil
			}
			critical := false
			if measured {
				figures := thinpool.MetadataFigures{MetadataSize: metadata, MetadataUsed: &occupied, MetadataVolume: room.volume, VGFree: vgFree, Extent: extent, Spare: room.spare,
					LargestMetadata: room.largest, RoomUnknown: room.unknown, ExtensionFailed: tp.MetadataExtensionFailedAt != nil}
				switch thinpool.JudgeMetadata(figures) {
				case thinpool.MetadataVerdictNormal:
					tp.MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictNormal
				case thinpool.MetadataVerdictCriticalNotExtendable:
					tp.MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable
					critical = true
				}
			}
			// A CriticalNotExtendable whose step fits is the failed
			// extension's: the message names it.
			judgement.Refusal = critical && judgement.Growth == MetadataGrowthPossible
			deficitKnown := true
			if budget != nil {
				judgement.Deficit, deficitKnown = metadataDeficit(*budget, measured, metadata, room)
			}
			if room.unknown {
				// The listing predates a command, and whether the step fits
				// is not known: the pool keeps what the room made its row say
				// when it was last published — the cause of its deficit, in
				// its series and in its message, and whether the message
				// names the failed extension of a CriticalNotExtendable that
				// stands — as a CriticalNotExtendable is kept while it cannot
				// be judged. Dropping them for the time the group is read
				// again would restart the "for" clock of the alerts on the
				// series, and write the message without them and back, on
				// every command in the group. A pool with nothing published
				// has neither. Only what the room decides is kept: the deficit
				// is not known here only when the requirement is within reach
				// below the LVM limit and the pool is not measured below
				// thinpool.MetadataStepPercent (metadataDeficit), so the room
				// alone tells "" from vg_free, and a lvm_limit or a
				// below_threshold last published is no longer so; the refusal
				// is taken only for a growth left unknown, which a growth at
				// the LVM limit is not (metadataRoom.growth).
				last := opts.LastRoom[key]
				if !deficitKnown && last.deficit == monitoring.MetadataDeficitVGFree {
					judgement.Deficit = last.deficit
				}
				if critical && judgement.Growth == MetadataGrowthUnknown {
					judgement.Refusal = last.refusal
				}
			}
			if judgement.Refusal {
				tp.Message = appendPoolMessage(tp.Message, metadataRefusalMessage)
			}
			if budget != nil {
				if message := metadataDeficitMessage(*budget, judgement.Deficit, actual, chunk, total, metadata); message != "" {
					tp.Message = appendPoolMessage(tp.Message, message)
				}
			}
		}

		for _, spec := range lvg.Spec.ThinPools {
			if spec.Name != input.LV.LVName || chunk == 0 {
				continue
			}
			target, capped, err := boundedPoolTarget(spec, input.VG.VGSize, input.LV, extentSizeForThinPoolAlign(&lvg, &input.VG))
			if err == nil && capped {
				tp.Message = appendPoolMessage(tp.Message, capacityMessage(spec.Name, target))
			}
		}
		for _, shortage := range opts.DataShortages[key] {
			if shortage.current(&lvg, input.VG, input.LV) {
				tp.Message = appendPoolMessage(tp.Message, shortage.message)
			}
		}
		tp.Message = appendPoolMessage(tp.Message, opts.Shortages[key])
		judgement.Status = tp
		result = append(result, judgement)
	}
	slices.SortFunc(result, func(a, b PoolJudgement) int { return strings.Compare(a.Status.Name, b.Status.Name) })
	return result, nil
}

// preserveMissingThinPools keeps the evidence that a requested pool existed
// in this Volume Group. Discovery uses it to distinguish a missing pool from
// one not created yet. Its figures remain the last published ones, as when the
// whole Volume Group is missing; none of them are current measurements.
func preserveMissingThinPools(group v1alpha1.LVMVolumeGroup, vg internal.VGData, rows []v1alpha1.LVMVolumeGroupThinPoolStatus) []v1alpha1.LVMVolumeGroupThinPoolStatus {
	if group.Status.VGUuid != vg.VGUUID {
		return rows
	}
	present := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		present[row.Name] = struct{}{}
	}
	for _, old := range group.Status.ThinPools {
		if _, found := present[old.Name]; found {
			continue
		}
		if !slices.ContainsFunc(group.Spec.ThinPools, func(spec v1alpha1.LVMVolumeGroupThinPoolSpec) bool { return spec.Name == old.Name }) {
			continue
		}
		kept := *old.DeepCopy()
		kept.Ready = false
		kept.Message = fmt.Sprintf("Unable to find ThinPool %s", old.Name)
		// The pool is not measured: a CriticalNotExtendable published for it
		// in this Volume Group stays until a measurement judges it again;
		// any other verdict is Unknown (thinPoolStatuses).
		if kept.MetadataVerdict != v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable {
			kept.MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictUnknown
		}
		rows = append(rows, kept)
		present[old.Name] = struct{}{}
	}
	slices.SortFunc(rows, func(a, b v1alpha1.LVMVolumeGroupThinPoolStatus) int { return strings.Compare(a.Name, b.Name) })
	return rows
}

// roundOccupancyToCells rounds the occupancy of the pools up to the cells the
// status publishes it in: usedSize to thinpool.CellUpperBound of actualSize,
// metadataUsedSize to thinpool.MetadataCellUpperBound of metadataSize. The
// status of an LVMVolumeGroup is then written when the occupancy of a pool
// moves into another cell, rather than on every pass that measures a byte
// more, and a reader of the status counts no less than is occupied.
//
// Only the rows the publisher writes are rounded. thinPoolStatuses keeps the
// figures of the pass, so the verdict of a measured pool and every caller of
// PoolStatus — snapshot admission, the metadata extension, the growth of a
// pool — judge on the exact occupancy; the metrics of the pass are exact as
// well. A pool the pass did not measure keeps what it was last published
// with, byte for byte, and is not rounded again: a value published by an
// earlier release, or before the pool grew, lies off the cells of its present
// size, and rounding it would change it without a measurement.
func roundOccupancyToCells(rows []v1alpha1.LVMVolumeGroupThinPoolStatus, measured func(pool string) bool) error {
	for i := range rows {
		row := &rows[i]
		if !measured(row.Name) {
			continue
		}
		actual, err := quantityBytes(row.ActualSize)
		if err != nil {
			return err
		}
		used, err := quantityBytes(row.UsedSize)
		if err != nil {
			return err
		}
		row.UsedSize = *byteQuantity(thinpool.CellUpperBound(used, actual))
		if row.MetadataUsedSize == nil || row.MetadataSize == nil {
			continue
		}
		metadata, err := quantityBytes(*row.MetadataSize)
		if err != nil {
			return err
		}
		metadataUsed, err := quantityBytes(*row.MetadataUsedSize)
		if err != nil {
			return err
		}
		row.MetadataUsedSize = byteQuantity(thinpool.MetadataCellUpperBound(metadataUsed, metadata))
	}
	return nil
}

// metadataCapacity is the metadata the kernel addresses of a pool whose
// metadata volume LVM records at size: whole blocks of 4 KiB, no more than the
// kernel takes (thinpoolusage.MetadataCapacity). Nil stays nil.
func metadataCapacity(size *resource.Quantity) *resource.Quantity {
	if size == nil || size.Sign() <= 0 {
		return size
	}
	return byteQuantity(thinpoolusage.MetadataCapacity(uint64(size.Value())))
}

func appendPoolMessage(a, b string) string {
	if a == "" {
		return b
	}
	if b == "" {
		return a
	}
	return a + "; " + b
}

// FiguresPublisher writes the figures of a pass to the thin pools of the
// node's LVMVolumeGroups. It computes and replaces the rows of
// status.thinPools. MetadataExtender (recordExtensionFailure) sets the failed
// extension of the metadata on a refused attempt and clears it on a successful
// one, and the publisher carries it from pass to pass. Discovery marks rows
// unreadable when their Volume Group or a requested pool is missing, preserving
// their figures until this publisher recomputes them. It computes the rows
// on every pass, whatever woke it — a full scan of LVM, the discovery, a
// changed allocation limit or a request of snapshot admission
// (PoolStatusSource.WakeFigures), or a retry — from the pass and the topology the cache holds then, so a pool LVM created
// appears and a pool LVM removed goes, and it writes them when they differ
// from the status, the occupancy compared in its cells (roundOccupancyToCells). That write is part of the pass: the pass is complete, and
// the agent ready, only once it has succeeded for every group. A group
// whose write fails does not keep the others from theirs; the errors of all
// groups are returned together. The occupied sizes of the LVMLogicalVolumes
// are not its concern: VolumeUsageWriter, a publisher of its own, writes them
// outside the pass.
type FiguresPublisher struct {
	// DiscoveryWakeups coalesces successful additions of pool names.
	DiscoveryWakeups chan<- struct{}
	Client           client.Client
	Source           *PoolStatusSource
	Node             string
	Log              logger.Logger
}

// VolumeUsageWriter writes the occupied sizes of the LVMLogicalVolumes of the
// node's thin pools. As a publisher it only takes the pass and the node's
// logical volumes and returns, so the number of volumes and the speed of the
// API server never decide whether a pass completes, and so readiness; Start
// writes them. It keeps only the newest pass offered to it: a pass that
// arrives while it writes replaces the one still waiting, so a slow API server
// delays the figures of volumes but never queues passes up.
type VolumeUsageWriter struct {
	Client  client.Client
	Cache   *cache.Cache
	Node    string
	Log     logger.Logger
	mu      sync.Mutex
	pending *volumeUsage
	wake    chan struct{}
}

type volumeUsage struct {
	pass thinpoolusage.Pass
	lvs  []internal.LVData
	vgs  []internal.VGData
	// failed reports a failed write to the sampler of the pass, which takes
	// the pass again (thinpoolusage.FailureReporter).
	failed func()
}

func NewVolumeUsageWriter(cl client.Client, c *cache.Cache, node string, log logger.Logger) *VolumeUsageWriter {
	return &VolumeUsageWriter{Client: cl, Cache: c, Node: node, Log: log, wake: make(chan struct{}, 1)}
}

// Publish hands the pass to Start and never fails the pass.
func (w *VolumeUsageWriter) Publish(ctx context.Context, pass thinpoolusage.Pass) error {
	lvs, vgs := w.Cache.PoolSnapshot()
	w.mu.Lock()
	w.pending = &volumeUsage{pass: pass, lvs: lvs, vgs: vgs, failed: thinpoolusage.FailureReporter(ctx)}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return nil
}

// Start writes the newest offered pass until ctx ends. A failed write is
// logged and reported to the sampler of the pass, which takes the pass again
// thinpoolusage.RetryInterval after it ended, or at once when the failure comes
// later than that; that pass, as every pass, writes every volume again. A
// failure that comes after a later pass started is the concern of that pass.
func (w *VolumeUsageWriter) Start(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-w.wake:
		}
		if err := w.writePending(ctx); err != nil && ctx.Err() == nil {
			w.Log.Warn("unable to write the occupied sizes of logical volumes", logger.Err(err))
		}
	}
}

// writePending writes the pass waiting, if any, and reports a failed write to
// the sampler of the pass.
func (w *VolumeUsageWriter) writePending(ctx context.Context) (err error) {
	w.mu.Lock()
	u := w.pending
	w.pending = nil
	w.mu.Unlock()
	if u == nil {
		return nil
	}
	defer func() {
		if err != nil && ctx.Err() == nil && u.failed != nil {
			u.failed()
		}
	}()
	own, err := w.ownGroups(ctx, u.vgs)
	if own == nil {
		return err
	}
	return errors.Join(err, writeVolumeUsage(ctx, w.Client, u.pass, own, u.lvs))
}

// ownGroups returns the LVMVolumeGroups whose volumes this node may write:
// those of the node in the client's list, without a Volume Group name the
// node sees twice, which name-keyed figures cannot tell apart. The list comes
// from the informer cache and can lag behind the API server: a group deleted
// and recreated for another node can still be listed as this node's, and
// until the cache catches up this node writes the usedSize of its volumes
// from its own figures. The harm does not outlast the lag: the passes of the
// right node write them again. A second read through the same cache would
// not catch it, and none is made.
func (w *VolumeUsageWriter) ownGroups(ctx context.Context, vgs []internal.VGData) (map[string]v1alpha1.LVMVolumeGroup, error) {
	var groups v1alpha1.LVMVolumeGroupList
	if err := w.Client.List(ctx, &groups); err != nil {
		return nil, err
	}
	duplicateVGs := findDuplicateVGNames(vgs)
	own := map[string]v1alpha1.LVMVolumeGroup{}
	for _, group := range groups.Items {
		if group.Spec.Local.NodeName != w.Node {
			continue
		}
		if _, ambiguous := duplicateVGs[group.Spec.ActualVGNameOnTheNode]; ambiguous {
			continue
		}
		own[group.Name] = group
	}
	return own, nil
}

// Keep small filesystem fluctuations out of status. A decrease below the
// published value must be visible immediately; only increases can wait.
func publishedPotential(exact, previous, actual int64) int64 {
	const step = 64 << 20
	if previous > 0 && exact >= previous && exact-previous < 1<<30 {
		return max(previous, actual)
	}
	return max(exact/step*step, actual)
}

func (s *PoolStatusSource) applyPotentials(rows []v1alpha1.LVMVolumeGroupThinPoolStatus, group *v1alpha1.LVMVolumeGroup, vg internal.VGData) error {
	if s.Potentials == nil {
		return nil
	}
	for i := range rows {
		row := &rows[i]
		exact, known, pending := s.Potentials.PotentialForStatus(vg.VGName, row.Name, vg.VGUUID)
		if !known && !pending {
			continue
		}
		var previous int64
		if vg.VGUUID != "" && group.Status.VGUuid == vg.VGUUID {
			for _, old := range group.Status.ThinPools {
				if old.Name == row.Name {
					previous = old.PotentialSize.Value()
					break
				}
			}
		}
		if pending {
			if previous <= 0 || onDemandEntry(group) == nil || len(group.Spec.ThinPools) != 1 || group.Spec.ThinPools[0].Name != row.Name {
				continue
			}
			exact = previous
		}
		size := publishedPotential(exact, previous, row.ActualSize.Value())
		row.PotentialSize = *resource.NewQuantity(size, resource.BinarySI)
		available, err := utils.GetThinPoolAvailableSpace(row.PotentialSize, row.AllocatedSize, row.AllocationLimit)
		if err != nil {
			return err
		}
		row.AvailableSpace = available
	}
	return nil
}

func (p *FiguresPublisher) Publish(ctx context.Context, pass thinpoolusage.Pass) error {
	var groups v1alpha1.LVMVolumeGroupList
	if err := p.Client.List(ctx, &groups); err != nil {
		return err
	}
	lvs, vgs := p.Source.Cache.PoolSnapshot()
	duplicateVGs := findDuplicateVGNames(vgs)
	byVG := map[string]internal.VGData{}
	for _, vg := range vgs {
		byVG[vg.VGName] = vg
	}
	var errs []error
	for _, group := range groups.Items {
		if group.Spec.Local.NodeName != p.Node {
			continue
		}
		var calculationErr error
		var addedNames bool
		var published *v1alpha1.LVMVolumeGroup
		err := conditions.UpdateStatus(ctx, p.Client, &group, func(fresh *v1alpha1.LVMVolumeGroup) {
			calculationErr = nil
			addedNames = false
			published = nil
			if !repository.SameLVGIdentity(&group, fresh, p.Node) {
				return
			}
			// Name-keyed topology and figures cannot identify one of two VGs.
			if _, ambiguous := duplicateVGs[fresh.Spec.ActualVGNameOnTheNode]; ambiguous {
				return
			}
			vg, ok := byVG[fresh.Spec.ActualVGNameOnTheNode]
			// Partial discovery publishes health only, preserving the last
			// complete figures and topology until all PVs return.
			if !ok || utils.IsVGPartial(vg.VGAttr) || fileGroupMismatch(fresh, vg.VGUUID) {
				return
			}
			opts := p.Source.options(pass, p.Log)
			issues := p.Source.poolIssues(vg)
			inputs := poolInputs(sortThinPoolsByVG(getThinPools(lvs), []internal.VGData{vg}), sortLVByThinPool(lvs), vg, issues, lvs)
			status, err := thinPoolStatuses(*fresh, inputs, opts)
			if err == nil {
				err = p.Source.applyPotentials(status, fresh, vg)
			}
			if err == nil {
				err = roundOccupancyToCells(status, func(name string) bool {
					pool, ok := pass.Pools[thinpoolusage.PoolKey{VG: vg.VGName, Pool: name}]
					return ok && pool.Active && pool.Error == "" && pool.Status.MetadataTotalBytes > 0
				})
			}
			if err != nil {
				calculationErr = err
				return
			}
			status = preserveMissingThinPools(*fresh, vg, status)
			if hasStatusPoolDiff(fresh.Status.ThinPools, status) {
				previous := make(map[string]struct{}, len(fresh.Status.ThinPools))
				for _, pool := range fresh.Status.ThinPools {
					previous[pool.Name] = struct{}{}
				}
				for _, pool := range status {
					if _, found := previous[pool.Name]; !found {
						addedNames = true
						break
					}
				}
				fresh.Status.ThinPools = status
			}
			published = fresh
		})
		if err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("LVMVolumeGroup %s: %w", group.Name, err))
			continue
		}
		if calculationErr != nil {
			errs = append(errs, fmt.Errorf("LVMVolumeGroup %s: %w", group.Name, calculationErr))
		}
		// Retire observations only after the status operation succeeds,
		// using the last retry's group. Concurrent records of a newer
		// generation or another UID belong to a later publication.
		if err == nil && published != nil {
			p.Source.clearDataShortages(published, lvs, true)
		}
		// Only a successful addition needs discovery to reconsider VGReady.
		// Occupancy changes must not keep the two passes waking each other.
		if err == nil && addedNames {
			select {
			case p.DiscoveryWakeups <- struct{}{}:
			default:
			}
		}
	}
	return errors.Join(errs...)
}

// writeVolumeUsage writes the occupied size of every thin LVMLogicalVolume in a
// group of own, measured by pass; a volume without a measurement loses it. A
// volume whose write fails does not keep the others from theirs.
func writeVolumeUsage(ctx context.Context, cl client.Client, pass thinpoolusage.Pass, own map[string]v1alpha1.LVMVolumeGroup, lvs []internal.LVData) error {
	var volumes v1alpha1.LVMLogicalVolumeList
	if err := cl.List(ctx, &volumes); err != nil {
		return err
	}
	byLV := map[string]internal.LVData{}
	for _, lv := range lvs {
		byLV[lv.VGName+"/"+lv.LVName] = lv
	}
	var errs []error
	for _, volume := range volumes.Items {
		var calculationErr error
		if _, ok := own[volume.Spec.LVMVolumeGroupName]; !ok {
			continue
		}
		err := conditions.UpdateStatus(ctx, cl, &volume, func(fresh *v1alpha1.LVMLogicalVolume) {
			calculationErr = nil
			group, ok := own[fresh.Spec.LVMVolumeGroupName]
			if !ok {
				return
			}
			var desired *resource.Quantity
			if fresh.Spec.Type == internal.Thin {
				if lv, ok := byLV[group.Spec.ActualVGNameOnTheNode+"/"+fresh.Spec.ActualLVNameOnTheNode]; ok {
					if used := utils.MeasuredVolume(pass, lv); used != nil {
						declared, err := quantityBytes(lv.LVSize)
						if err != nil {
							calculationErr = err
							return
						}
						desired = byteQuantity(thinpool.CellUpperBound(*used, declared))
					}
				}
			}
			if fresh.Status == nil {
				if desired == nil {
					return
				}
				fresh.Status = &v1alpha1.LVMLogicalVolumeStatus{}
			}
			if !equalQuantity(fresh.Status.UsedSize, desired) {
				fresh.Status.UsedSize = desired
			}
		})
		if err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("LVMLogicalVolume %s: %w", volume.Name, err))
			continue
		}
		if calculationErr != nil {
			errs = append(errs, fmt.Errorf("LVMLogicalVolume %s: %w", volume.Name, calculationErr))
		}
	}
	return errors.Join(errs...)
}
func (s *PoolStatusSource) poolIssues(vg internal.VGData) map[string]map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := map[string]string{}
	for key, message := range s.issues {
		if key.VG == vg.VGName {
			result[key.Pool] = message
		}
	}
	return map[string]map[string]string{vg.VGName + vg.VGUUID: result}
}
