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
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpoolstatus"
)

// metadataRequest is a metadata step queued for a pool: the group it was
// queued for, the size its metadata are extended to — their size on the pass
// that queued it plus the share that pass gave the pool (divideMetadataRoom),
// rounded down to whole extents — and whether a snapshot asked for it
// (requested), which lets the step run for a pool less than
// thinpool.MetadataStepPercent occupied.
type metadataRequest struct {
	group     v1alpha1.LVMVolumeGroup
	key       thinpoolusage.PoolKey
	size      uint64
	requested bool
	// pass is the end of the pass that queued the request.
	pass *passEnd
}

// passEnd is when a pass ended, zero while it runs. Each pass has its own: a
// request holds the one of its pass however many passes end after it, and
// the sampler numbers passes and measurements of single pools from one
// counter, so the ID of a pass says nothing of how many passes ended since.
// It is set as Publish returns, and then, by the sampler, to when the pass
// ended for it (PassEnded): once Store recorded the pass, which a reader of
// Store can delay past the return of the last publisher. It is read and
// written under MetadataExtender.endMu.
type passEnd struct{ at time.Time }

// MetadataExtender queues work after the preceding status publishers. Its worker
// is separate from the sampler so an unfinished LVM command cannot stall figures.
//
// The outcome of each extension attempt goes to the status of the pool, which
// the metadata verdict is judged on: an attempt the command refused for a
// reason other than a lack of free space sets metadataExtensionFailedAt, and an
// attempt that brings the metadata to the size of the step clears it
// (recordExtensionFailure), as does a pass that measured the occupancy of the
// pool and in which its metadata need nothing (thinPoolStatuses). An attempt
// LVM refused for want of free space, one whose outcome is unknown, and a pass
// without the occupancy leave it as it is: the next pass divides the room
// again.
type MetadataExtender struct {
	Client      client.Client
	Source      *PoolStatusSource
	Commands    utils.Commands
	Node        string
	Log         logger.Logger
	Metrics     *monitoring.Metrics
	Recorder    conditions.EventRecorder
	MeasurePool func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error)
	// ReadDeadline bounds each read of LVM after a command, of the Volume
	// Group and of its volumes, the first one and those made again
	// (readUnread), as it bounds the commands of the scanner
	// (cfg.CmdDeadlineDuration): the worker is the one of every pool of the
	// node, and a read that hangs would keep them all waiting.
	ReadDeadline time.Duration
	// Wake asks the LVMVolumeGroup reconciler to reconcile the group named
	// after a step of one of its pools released room the reconcile held for
	// it (metadataExtensionReserve), so another pool of the group, which may
	// have kept its size or not been created for want of it, takes what is
	// left of the room now rather than on the next event of the group, which
	// may not come for long. A step releases it when it brought the metadata
	// of the pool to the size of the step and the spare to cover the largest
	// metadata of the group (metadataReadbackIssue), and whatever came of
	// it when a snapshot asked for it: the reconcile held the room of such a
	// step (PoolStatusSource.PendingMetadataStep) only while it was queued. A
	// step the occupancy asked for that fell short, was refused or whose
	// outcome is unknown releases nothing for sure: the occupancy still asks
	// for it, and the reconcile holds its room again. Nil wakes nothing.
	//
	// The wakeup comes from Publish of the first pass started after the step
	// completed, not from the step itself: the reconcile judges the room on
	// the latest pass, which the sampler stores before it hands it to the
	// publishers, and only a pass started after the step has measured the
	// metadata it grew. Woken on a pass before it, the reconcile would still
	// hold the room for the step taken and give the other pools nothing more.
	Wake      func(group string)
	mu        sync.Mutex
	queue     []metadataRequest
	published map[thinpoolusage.PoolKey]bool
	pending   map[thinpoolusage.PoolKey]bool
	completed map[thinpoolusage.PoolKey]time.Time
	// woken holds the group to wake for each pool whose last step released
	// room (Wake), until a pass started after the step wakes it.
	woken map[thinpoolusage.PoolKey]string
	// unread holds, by name, the Volume Groups a command changed whose read
	// after it failed: the cache keeps them outdated, and the worker reads
	// them again (readUnread) until a read succeeds or they are gone. Each
	// has a due of its own (unreadGroup).
	unread map[string]unreadGroup
	// endMu guards ending, endingID and the time of every passEnd, apart
	// from mu: PassEnded takes it before Measure returns, and the worker
	// holds mu while it ends a step, which would end the pass later than
	// the time the sampler tells. It is taken after mu, never before.
	endMu sync.Mutex
	// ending is the end of the last pass Publish was handed, and endingID
	// its ID, until the sampler tells when it ended (PassEnded).
	ending   *passEnd
	endingID uint64
	wake     chan struct{}
	// Clock times the reads of unread; nil is the real clock.
	Clock clock.Clock
}

// unreadRetryInterval is the time from the end of the pass a failed read of a
// Volume Group after a command comes from, and then from each failed read
// again, to the next read.
const unreadRetryInterval = thinpoolusage.RetryInterval

// unreadGroup is a Volume Group left unread (MetadataExtender.unread) and when
// the worker reads it again: unreadRetryInterval after the end of the pass
// whose step left it so (awaitUnread), then unreadRetryInterval after each of
// its own reads that failed (readGroups), or sooner when a Publish came while
// it was left unread and it was not read since (woken). The due of one group
// does not move with the reads of another.
type unreadGroup struct {
	vg    internal.VGData
	due   time.Time
	woken bool
}

func (e *MetadataExtender) clock() clock.Clock {
	if e.Clock == nil {
		return clock.RealClock{}
	}
	return e.Clock
}

// NewMetadataExtender builds the extender of the metadata of the thin pools
// of node. The source of the figures, the measurement of a pool and the
// deadline of a read of LVM (ReadDeadline) are required: the agent builds
// them all, and nil or no deadline panics.
func NewMetadataExtender(cl client.Client, source *PoolStatusSource, commands utils.Commands, node string, log logger.Logger, metrics *monitoring.Metrics, measure func(context.Context, thinpoolusage.PoolKey) (thinpoolusage.Pass, error), deadline time.Duration) *MetadataExtender {
	if source == nil || measure == nil || deadline <= 0 {
		panic("the metadata extender requires the source of the thin pool figures, the measurement of a pool and the deadline of a read of LVM")
	}
	return &MetadataExtender{Client: cl, Source: source, Commands: commands, Node: node, Log: log, Metrics: metrics, MeasurePool: measure, ReadDeadline: deadline,
		pending: map[thinpoolusage.PoolKey]bool{}, completed: map[thinpoolusage.PoolKey]time.Time{}, woken: map[thinpoolusage.PoolKey]string{}, unread: map[string]unreadGroup{}, wake: make(chan struct{}, 1)}
}

// metadataBudget is the budget of the pool from its status row, read by
// thinpoolstatus.MetadataFigures, counting an occupancy the row keeps none of
// as zero. Only the budget is read from the row: the verdict of the pool is
// the one its row publishes (thinpoolstatus.Verdict), and nothing judges it
// again from the figures of the row.
func metadataBudget(group v1alpha1.LVMVolumeGroup, status v1alpha1.LVMVolumeGroupThinPoolStatus) (thinpool.Budget, error) {
	f, err := thinpoolstatus.MetadataFigures(status)
	if err != nil {
		return thinpool.Budget{}, fmt.Errorf("LVMVolumeGroup %s: %w", group.Name, err)
	}
	used := uint64(0)
	if f.MetadataUsed != nil {
		used = *f.MetadataUsed
	}
	return thinpool.MetadataBudget(f.PoolSize, f.Chunk, f.Allocated, f.Limit, f.MetadataSize, used), nil
}

// metadataStepWanted is the rule of the metadata step, one for the queue of
// the extender, its worker and the reserve of a growth: a step is wanted for
// metadata at least thinpool.MetadataStepPercent occupied, whether or not they
// cover the budget, or for metadata a snapshot asks for (requested), and only
// below the LVM limit. Metadata less occupied are not extended, not even
// below the budget: their shortfall is reported instead (metadataDeficit).
func metadataStepWanted(b thinpool.Budget, requested bool) bool {
	return (b.Due || requested) && b.Delta > 0
}

// physicalStep is budget with the target and the delta of its step those of
// the metadata volume LVM records, of volume bytes (thinpool.StepTarget): a
// command extends that volume, which is past what the kernel addresses of it
// when it is not a whole number of blocks of 4 KiB or above the size LVM crops
// metadata to. The budget itself, and the threshold of the step, stay judged
// on what the kernel addresses, the size of the row of the pool.
func physicalStep(budget thinpool.Budget, volume uint64) thinpool.Budget {
	budget.Target = thinpool.StepTarget(volume, budget.Recommended)
	budget.Delta = 0
	if budget.Target > volume {
		budget.Delta = budget.Target - volume
	}
	return budget
}

// metadataBudgetSample is what the series of one pool are published from:
// its verdict, which every row has, and its budget, nil for a row whose
// budget cannot be computed, with the cause of its deficit — vg_free when the
// listing does not tell it and vg_free is the one last published
// (PoolJudgement) — and the size of its metadata. refusal is whether the
// message of its row names the failed extension (PoolJudgement.Refusal), kept
// with the cause for the next passes.
type metadataBudgetSample struct {
	key      thinpoolusage.PoolKey
	budget   *thinpool.Budget
	reason   string
	metadata int64
	verdict  thinpool.MetadataVerdict
	refusal  bool
}

// publishBudgets replaces the series of the previous completed pass. New values
// are written before stale pools are removed, so a pool judged in both passes
// never drops out of a scrape.
//
// The verdict series of a pool is the verdict of its row
// (MetadataExtender.Publish): 1 for CriticalNotExtendable, 0 for Normal, and no
// series for Unknown. It does not depend on the budget: a row whose budget
// cannot be computed, one without chunkSize or metadataSize above all, keeps
// its verdict series and has no budget series. The series of a pool go once a
// completed pass has no sample of it: the pool is gone from the pass and from
// the status of its LVMVolumeGroup, or its LVMVolumeGroup is being deleted or
// names a Volume Group the node has more than one of.
//
// A deficit whose cause the listing does not tell — it predates a command in
// the group — comes with vg_free when that is the cause last published for
// the pool, and with none otherwise (thinPoolJudgements), counted on the
// figures of this pass. The causes of the samples, and whether the messages
// of their rows name a failed extension, are what the next passes keep so
// (PoolStatusSource.lastRoom): they are recorded whether or not there are
// series to publish.
func (e *MetadataExtender) publishBudgets(samples []metadataBudgetSample) {
	findings := make(map[thinpoolusage.PoolKey]roomFindings, len(samples))
	for _, sample := range samples {
		findings[sample.key] = roomFindings{deficit: sample.reason, refusal: sample.refusal}
	}
	e.Source.setLastRoom(findings)
	if e.Metrics == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	next := make(map[thinpoolusage.PoolKey]bool, len(samples))
	for _, sample := range samples {
		if sample.budget != nil {
			e.Metrics.SetThinPoolMetadataBudget(sample.key.VG, sample.key.Pool, sample.budget.Required, sample.reason, sample.metadata)
		} else {
			e.Metrics.DeleteThinPoolMetadataRequirement(sample.key.VG, sample.key.Pool)
		}
		if sample.verdict == thinpool.MetadataVerdictUnknown {
			e.Metrics.DeleteThinPoolMetadataVerdictCritical(sample.key.VG, sample.key.Pool)
		} else {
			e.Metrics.SetThinPoolMetadataVerdictCritical(sample.key.VG, sample.key.Pool, sample.verdict == thinpool.MetadataVerdictCriticalNotExtendable)
		}
		next[sample.key] = true
	}
	for key := range e.published {
		if !next[key] {
			e.Metrics.DeleteThinPoolMetadataBudget(key.VG, key.Pool)
		}
	}
	e.published = next
}

// ReadinessNeutral marks the extender as a publisher that does not hold agent
// readiness: it acts on the figures of a pass, computing metadata budgets and
// queueing extensions, rather than publishes them, so its failure leaves the
// published figures complete. Its errors are logged and counted under this name
// instead of keeping the pass from completing.
func (e *MetadataExtender) ReadinessNeutral() string { return "metadata_extender" }

// Publish publishes the metadata series of every pool of the node's
// LVMVolumeGroups that the pass or the status of its group lists, and queues
// the metadata steps of the pass. The figures of a pool come from:
//
//   - the pass, for a pool it measured, with the topology of the pool and the
//     free space of the Volume Group as the cache of lvs and vgs has them;
//   - the status, for the occupancy of a pool the pass did not measure but the
//     cache knows, which keeps the metadataUsedSize of the last measurement,
//     with the topology and free space from the cache;
//   - the status alone, for a pool the cache does not know, as after a restart
//     before lvs has answered: its row of status.thinPools and status.vgFree.
//
// The verdict of a pool is that of its row, computed on the pass or, for a
// pool known from the status alone, the one published. The failure of an
// extension comes from the status in every case. A pool that can be judged in
// none of these ways is skipped without keeping the others from theirs. A
// failed list of the groups leaves the series of the previous pass as they
// were rather than leaving a gap, which would restart the "for" clock of the
// alerts on them.
//
// The pass first takes every request of snapshot admission
// (takeMetadataRequests), in one action and for good: whatever comes of the
// pass, they are not put back, and one judged on a measurement started before
// the last command that may have grown the metadata of its pool ended — a step
// of the extender, or the metadata step or the extension of the data of a
// growth (PoolStatusSource.stepEnds) — does not count. Then, per group, it
// divides the free space of the Volume Group among the pools whose step is
// wanted (metadataStepWanted) once (divideMetadataRoom) and queues a step for
// each pool with a share, sized to its metadata plus its share and marked
// when a snapshot asked for it. Only the pools of spec.thinPools take part,
// and only those the pass measured readable and active that are ready, with a
// known verdict; a pool a snapshot asks for takes part whatever its
// occupancy, its occupancy counted with the need of the snapshots. There is
// no queue between passes and no lock of the group: a step that finds no room
// for itself is refused by LVM, one that finds room for itself and not for the
// growth of the spare is taken with the spare left as it was
// (metadataReadbackIssue), and the next pass divides the room again.
func (e *MetadataExtender) Publish(ctx context.Context, pass thinpoolusage.Pass) error {
	// The extender is the last publisher: the end of the pass is taken as
	// Publish returns, and then, as the sampler tells it, once Store recorded
	// the pass (PassEnded), which a reader of Store can delay.
	end := &passEnd{}
	e.endMu.Lock()
	e.ending, e.endingID = end, pass.ID
	e.endMu.Unlock()
	defer e.passEnded(end)
	needs := e.Source.takeMetadataRequests()
	e.wakeAfterSteps(pass)
	e.mu.Lock()
	for vg, left := range e.unread {
		left.woken = true
		e.unread[vg] = left
		select {
		case e.wake <- struct{}{}:
		default:
		}
	}
	e.mu.Unlock()
	var samples []metadataBudgetSample
	var groups v1alpha1.LVMVolumeGroupList
	if err := e.Client.List(ctx, &groups); err != nil {
		return err
	}
	lvs, vgs := e.Source.Cache.PoolSnapshot()
	duplicate := findDuplicateVGNames(vgs)
	for _, group := range groups.Items {
		if group.Spec.Local.NodeName != e.Node || !group.DeletionTimestamp.IsZero() {
			continue
		}
		if _, bad := duplicate[group.Spec.ActualVGNameOnTheNode]; bad {
			continue
		}
		var vg *internal.VGData
		var free uint64
		for i := range vgs {
			if vgs[i].VGName == group.Spec.ActualVGNameOnTheNode {
				free, _ = quantityBytes(vgs[i].VGFree)
				vg = &vgs[i]
			}
		}
		extent, _ := quantityBytes(extentSizeForThinPoolAlign(&group, vg))
		spare, largest := groupMetadataVolumes(group.Spec.ActualVGNameOnTheNode, lvs)
		// A group a command changed and that was not read again since has no
		// known free space to divide: its steps wait for the read
		// (readUnread), and the next pass divides the room it finds.
		var names []string
		for key := range pass.Pools {
			if key.VG == group.Spec.ActualVGNameOnTheNode {
				names = append(names, key.Pool)
			}
		}
		for _, published := range group.Status.ThinPools {
			if !slices.Contains(names, published.Name) {
				names = append(names, published.Name)
			}
		}
		slices.Sort(names)
		var participants []metadataShareInput
		for _, name := range names {
			key := thinpoolusage.PoolKey{VG: group.Spec.ActualVGNameOnTheNode, Pool: name}
			judgement, discovered, ok := e.poolFigures(group, pass, name, vg != nil)
			if !ok {
				continue
			}
			status := judgement.Status
			pool, inPass := pass.Pools[key]
			measured := discovered && inPass && pool.Active && pool.Error == "" && pool.Status.MetadataTotalBytes > 0
			sample := metadataBudgetSample{key: key, verdict: thinpoolstatus.Verdict(status), refusal: judgement.Refusal}
			budget, budgetErr := metadataBudget(group, status)
			if budgetErr == nil {
				sample.budget = &budget
				sample.metadata = status.MetadataSize.Value()
				sample.reason = judgement.Deficit
			}
			samples = append(samples, sample)
			if !measured || budgetErr != nil {
				continue
			}
			// A message an earlier extension left is stale once the
			// metadata need nothing, but only a pass that measured the
			// occupancy tells that: without it the budget counts the
			// occupancy last published, or none, and a pool unreadable or
			// inactive could look as needing nothing.
			if budget.Settled() {
				e.Source.retireUnneededMetadataIssue(key, pass)
			}
			if p, ok := metadataParticipant(group, pass, key, status, needs[key]); ok {
				participants = append(participants, p)
			}
		}
		if vg == nil || vg.Outdated || len(participants) == 0 || !managedMetadataVG(&group, *vg) {
			continue
		}
		shares := divideMetadataRoom(metadataShareGroup{free: free, extent: extent, spare: spare, largest: largest}, participants)
		for _, p := range participants {
			step := shares.steps[p.pool]
			if step == 0 {
				continue
			}
			key := thinpoolusage.PoolKey{VG: group.Spec.ActualVGNameOnTheNode, Pool: p.pool}
			e.mu.Lock()
			if !e.pending[key] && pass.Started.After(e.completed[key]) {
				e.queue = append(e.queue, metadataRequest{group: *group.DeepCopy(), key: key, size: p.size + step, requested: p.need > 0, pass: end})
				e.pending[key] = true
				e.Source.setPendingStep(key, p.size+step)
				select {
				case e.wake <- struct{}{}:
				default:
				}
			}
			e.mu.Unlock()
		}
	}
	e.publishBudgets(samples)
	return nil
}

// metadataParticipant is the pool of key as a participant of the division of
// pass, with status its row computed on the pass and need the metadata the
// snapshots ask of it, or false when it takes no part: it is not in
// spec.thinPools, the pass did not measure it readable and active, it is not
// ready or its verdict is not known, or its step is not wanted
// (metadataStepWanted). Its target is that of its budget and, with a need, at
// least its metadata plus the need, never past the LVM limit.
func metadataParticipant(group v1alpha1.LVMVolumeGroup, pass thinpoolusage.Pass, key thinpoolusage.PoolKey, status v1alpha1.LVMVolumeGroupThinPoolStatus, need uint64) (metadataShareInput, bool) {
	if utils.NewLVNameProblem(key.VG, key.Pool, true) != "" {
		return metadataShareInput{}, false
	}
	pool, ok := pass.Pools[key]
	if !ok || !pool.Active || pool.Error != "" || pool.Status.MetadataTotalBytes == 0 || !status.Ready || status.MetadataVerdict == v1alpha1.ThinPoolMetadataVerdictUnknown {
		return metadataShareInput{}, false
	}
	if !slices.ContainsFunc(group.Spec.ThinPools, func(spec v1alpha1.LVMVolumeGroupThinPoolSpec) bool { return spec.Name == key.Pool }) {
		return metadataShareInput{}, false
	}
	budget, err := metadataBudget(group, status)
	if err != nil || !metadataStepWanted(budget, need > 0) {
		return metadataShareInput{}, false
	}
	// The step and its target are sizes of the metadata volume LVM records,
	// which a command changes, not of the metadata the kernel addresses.
	size := pool.Status.MetadataLVBytes
	target := physicalStep(budget, size).Target
	if need > 0 {
		target = max(target, min(thinpool.MaxMetadata, size+need))
	}
	return metadataShareInput{pool: key.Pool, used: pool.Status.MetadataUsedBytes, size: size, need: need, target: target}, true
}

// groupMetadataVolumes reads from lvs the size of the spare (pmspare) of the
// Volume Group vg and the largest metadata of its thin pools, which the spare
// has to cover.
func groupMetadataVolumes(vg string, lvs []internal.LVData) (spare, largest uint64) {
	for _, lv := range lvs {
		if lv.VGName != vg {
			continue
		}
		if strings.HasSuffix(strings.Trim(lv.LVName, "[]"), "_pmspare") {
			if size, err := quantityBytes(lv.LVSize); err == nil {
				spare = max(spare, size)
			}
		}
		if isThinPool(lv) {
			largest = max(largest, observePool(thinpoolusage.PoolKey{VG: vg, Pool: lv.LVName}, lvs).metadata)
		}
	}
	return spare, largest
}

// poolFigures returns the judgement the metadata of the pool are judged on:
// the one JudgePool computes from the pass and the cache (discovered), or,
// when the cache does not know the pool or the row cannot be computed, the
// row the status of the group keeps, with the reason of its shortfall judged
// on status.vgFree (statusRowDeficit). ok is false when neither has the pool.
func (e *MetadataExtender) poolFigures(group v1alpha1.LVMVolumeGroup, pass thinpoolusage.Pass, name string, cached bool) (judgement PoolJudgement, discovered, ok bool) {
	if cached {
		computed, err := e.Source.JudgePool(group, pass, name, e.Log)
		if err == nil {
			return computed, true, true
		}
		e.Log.Debug("thin pool metadata taken from the row of its LVMVolumeGroup status", "pool", group.Spec.ActualVGNameOnTheNode+"/"+name, "reason", err.Error())
	}
	at := slices.IndexFunc(group.Status.ThinPools, func(tp v1alpha1.LVMVolumeGroupThinPoolStatus) bool { return tp.Name == name })
	if at < 0 {
		return PoolJudgement{}, false, false
	}
	recordedFree, err := quantityBytes(group.Status.VGFree)
	if err != nil {
		return PoolJudgement{}, false, false
	}
	judgement = PoolJudgement{Status: group.Status.ThinPools[at]}
	if budget, err := metadataBudget(group, judgement.Status); err == nil {
		metadata, _ := quantityBytes(*judgement.Status.MetadataSize)
		judgement.Deficit = statusRowDeficit(budget, metadata, recordedFree)
	}
	return judgement, false, true
}

// wakeAfterSteps wakes the group of each pool whose step succeeded before the
// pass started, once per step.
func (e *MetadataExtender) wakeAfterSteps(pass thinpoolusage.Pass) {
	var groups []string
	e.mu.Lock()
	for key, group := range e.woken {
		if pass.Started.After(e.completed[key]) {
			groups = append(groups, group)
			delete(e.woken, key)
		}
	}
	e.mu.Unlock()
	if e.Wake == nil {
		return
	}
	for _, group := range groups {
		e.Wake(group)
	}
}

// passEnded records the end of a pass as Publish returns.
func (e *MetadataExtender) passEnded(end *passEnd) {
	e.endMu.Lock()
	defer e.endMu.Unlock()
	end.at = e.clock().Now()
}

var _ thinpoolusage.PassEndObserver = (*MetadataExtender)(nil)

// PassEnded records when the pass id ended, as the sampler tells it once
// Store recorded the pass (thinpoolusage.PassEndObserver): the read of a group
// a step of the pass left unread is due unreadRetryInterval after that. It
// does not wait for the worker (endMu).
func (e *MetadataExtender) PassEnded(id uint64, ended time.Time) {
	e.endMu.Lock()
	defer e.endMu.Unlock()
	if e.ending != nil && e.endingID == id {
		e.ending.at = ended
		e.ending = nil
	}
}

// awaitUnread leaves the Volume Group vg unread, its read due
// unreadRetryInterval after the end of the pass end; a group left unread
// before keeps the due it has. The due of the other groups left unread stays
// as it is. e.mu is held.
//
// The pass has ended by then: a step runs only after the measurement of its
// pool (extend), which the agent takes through the sampler under the lock its
// pass holds until the sampler recorded it and told the extender when it
// ended (PassEnded). A pass not ended would leave the read due at once.
func (e *MetadataExtender) awaitUnread(vg internal.VGData, end *passEnd) {
	e.endMu.Lock()
	due := end.at.Add(unreadRetryInterval)
	e.endMu.Unlock()
	if left, ok := e.unread[vg.VGName]; ok {
		due = left.due
	}
	e.unread[vg.VGName] = unreadGroup{vg: vg, due: due}
}

// nextUnreadDue is the earliest due of the groups left unread, and false when
// none is left.
func (e *MetadataExtender) nextUnreadDue() (time.Time, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var next time.Time
	for _, left := range e.unread {
		if next.IsZero() || left.due.Before(next) {
			next = left.due
		}
	}
	return next, len(e.unread) > 0
}

// Start runs the worker: it reads again the Volume Groups whose read after a
// command failed and takes the metadata steps queued. Each group left unread
// is read on its own due (unreadGroup): the worker waits until the earliest
// due of them all, reads the groups due by then and no other, and before each
// step queued reads first the groups that fell due meanwhile, those that fall
// due while it reads others included (readDueUnread), so no group waits for
// the due of another, and none waits for more than one step of the queue past
// its due (readDueUnread). A wakeup by Publish reads every group left unread
// when it came and not read since. Once no group is left unread, the worker
// has no timer.
func (e *MetadataExtender) Start(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		due, left := e.nextUnreadDue()
		// A read due already, which fell due while the worker was busy, is
		// made at once.
		if wait := due.Sub(e.clock().Now()); !left || wait > 0 {
			var timer clock.Timer
			var retry <-chan time.Time
			if left {
				timer = e.clock().NewTimer(wait)
				retry = timer.C()
			}
			woken := false
			select {
			case <-ctx.Done():
			case <-e.wake:
				woken = true
			case <-retry:
			}
			if timer != nil {
				timer.Stop()
			}
			if ctx.Err() != nil {
				return nil
			}
			if woken {
				e.readUnread(ctx)
			}
		}
		for {
			// A read due, including one that fell due during the step just
			// taken, comes before the next one: while the group stays
			// outdated, no pass divides its room.
			e.readDueUnread(ctx)
			e.mu.Lock()
			if len(e.queue) == 0 {
				e.mu.Unlock()
				break
			}
			job := e.queue[0]
			e.queue = e.queue[1:]
			e.mu.Unlock()
			succeeded, ran := e.extend(ctx, job)
			e.mu.Lock()
			delete(e.pending, job.key)
			e.Source.setPendingStep(job.key, 0)
			// The step and its completion are recorded together, so no
			// pass started before the step ended can queue it again or wake
			// the group, and a request measured before it does not count
			// (PoolStatusSource.takeMetadataRequests). A step that ran no
			// command changed nothing in the pool and is not recorded: a
			// pass started before it, as the next pass is while the scans
			// fail, still queues it.
			if ran {
				e.completed[job.key] = time.Now()
				e.Source.recordStepEnd(job.key, e.completed[job.key])
			}
			if succeeded || job.requested {
				e.woken[job.key] = job.group.Name
			}
			e.mu.Unlock()
		}
	}
}

func managedMetadataVG(group *v1alpha1.LVMVolumeGroup, vg internal.VGData) bool {
	return vg.VGName == group.Spec.ActualVGNameOnTheNode && vg.VGUUID != "" && vg.VGUUID == group.Status.VGUuid && utils.HasManagedTag(vg.VGTags)
}

// extend takes the metadata step of the job and reports whether it brought the
// metadata to the size of the step and the spare to cover the largest
// metadata of the group (metadataReadbackIssue), and whether it ran the
// command (ran), which may have changed the pool whatever came of it. It checks
// again, before the command, that the group and its spec are the ones the
// step was queued for and that a fresh measurement finds the pool fit for a
// command, but it does not size the step again: one lvextend extends the
// metadata to the size of the job, and the readback is checked against that
// size. No command runs when the fresh measurement finds the step no longer
// wanted (metadataStepWanted: less than thinpool.MetadataStepPercent occupied,
// and not asked for by a snapshot) or the metadata already at the size of the
// job. After a command that ran to an exit, the free space of the Volume Group
// is read anew into the cache (refreshVolumeGroup), so the next pass divides,
// and judges, and snapshot admission checks, on what the command left free.
func (e *MetadataExtender) extend(ctx context.Context, job metadataRequest) (succeeded, ran bool) {
	if utils.NewLVNameProblem(job.key.VG, job.key.Pool, true) != "" {
		return false, false
	}
	var group v1alpha1.LVMVolumeGroup
	if err := e.Client.Get(ctx, types.NamespacedName{Name: job.group.Name}, &group); err != nil {
		return false, false
	}
	if !repository.SameLVGIdentity(&job.group, &group, e.Node) || !group.DeletionTimestamp.IsZero() || group.Generation != job.group.Generation || !reflect.DeepEqual(group.Spec, job.group.Spec) {
		return false, false
	}
	pass, err := e.MeasurePool(ctx, job.key)
	if err != nil {
		return false, false
	}
	status, err := e.Source.metadataMutationStatus(group, pass, job.key, e.Log)
	if err != nil {
		return false, false
	}
	vg := e.Source.Cache.FindVG(job.key.VG)
	if vg == nil {
		return false, false
	}
	budget, err := metadataBudget(group, status)
	if err != nil || !metadataStepWanted(budget, job.requested) || pass.Pools[job.key].Status.MetadataLVBytes >= job.size {
		return false, false
	}
	var authorized v1alpha1.LVMVolumeGroup
	if err := e.Client.Get(ctx, types.NamespacedName{Name: job.group.Name}, &authorized); err != nil {
		return false, false
	}
	if !repository.SameLVGIdentity(&job.group, &authorized, e.Node) || authorized.Generation != job.group.Generation || !authorized.DeletionTimestamp.IsZero() || !reflect.DeepEqual(authorized.Spec, job.group.Spec) {
		return false, false
	}
	fresh, _, _, err := e.Commands.GetVG(job.key.VG)
	if err != nil || ctx.Err() != nil || !managedMetadataVG(&job.group, fresh) || !managedMetadataVG(&authorized, fresh) {
		return false, false
	}
	_, commandErr := e.Commands.ExtendThinPoolMetadata(ctx, job.key.VG, job.key.Pool, job.size)
	if unfinishedPoolCommand(commandErr) {
		// An attempt with an unknown outcome neither records a refusal nor
		// retires one.
		if e.Metrics != nil {
			e.Metrics.ThinPoolMetadataExtension(job.key.VG, job.key.Pool, "unknown")
		}
		// lvextend did not start while another command of the group, the
		// growth of a neighbour pool among them, held the key of the group:
		// it ran no command.
		return false, !errors.Is(commandErr, utils.ErrCommandStillRunning) && !errors.Is(commandErr, utils.ErrCommandNotStarted)
	}
	// The command ran to an exit, and may have taken room whether or not it
	// failed: until the group is read again, what the cache holds of it is
	// not known to be current (cache.Cache.MarkVGOutdated). One whose process
	// could not be started (utils.ErrCommandNotStarted) ran nothing and is
	// reported as failed, but does not count as run.
	ran = !errors.Is(commandErr, utils.ErrCommandNotStarted)
	e.Source.Cache.MarkVGOutdated(job.key.VG, time.Now())

	// A deadline does not establish completion. Leave the command key occupied;
	// the next pass can retry only after the detached executor releases it.
	lvs, readErr := e.readVolumes(ctx, job.key.VG)
	message := ""
	result := "success"
	if readErr != nil {
		message = fmt.Sprintf("Unable to read metadata after extension: %v", readErr)
		result = "readback_error"
	} else {
		message = metadataReadbackIssue(lvs, job.key, job.size)
		if message != "" {
			result = "incomplete"
		}
	}
	if !e.refreshVolumeGroup(ctx, *vg) || readErr != nil {
		e.mu.Lock()
		e.awaitUnread(*vg, job.pass)
		e.mu.Unlock()
	}
	if commandErr != nil {
		message = appendPoolMessage(message, commandErr.Error())
		result = "command_error"
	}
	switch metadataExtensionOutcome(commandErr, readErr, lvs, job.key, job.size) {
	case extensionRefused:
		// lvextend exited non-zero and the metadata are not at the size of
		// the step: LVM found no room for the step itself, or refused it
		// for another reason. Room for the step and not for the growth of
		// the spare does not end here: LVM takes the step and leaves the
		// spare as it was (extensionSucceeded, metadataReadbackIssue). For
		// want of room the next pass divides the room again; a lack of room
		// is no failure of the command, and a failure recorded before stays
		// as it is.
		if !errors.Is(commandErr, utils.ErrInsufficientSpace) {
			e.recordExtensionFailure(ctx, job, vg.VGUUID, true)
		}
	case extensionSucceeded:
		e.recordExtensionFailure(ctx, job, vg.VGUUID, false)
		reportMetadataExtension(e.Log, e.Recorder, &authorized, job.key, pass.Pools[job.key].Status.MetadataLVBytes, observePool(job.key, lvs).metadata)
	case extensionUnknown:
	}
	e.Source.recordMetadataIssue(job.key, vg.VGUUID, job.size, message)
	if e.Metrics != nil {
		e.Metrics.ThinPoolMetadataExtension(job.key.VG, job.key.Pool, result)
	}
	if message != "" {
		e.Log.Warn("thin pool metadata extension incomplete", "pool", job.key.VG+"/"+job.key.Pool, "message", message)
	}
	return result == "success", ran
}

// readVolumes reads the volumes of the Volume Group vg from LVM after a
// command, within ReadDeadline, and puts them into the cache with when they
// were read, so a scan that read the group before the command does not bring
// back what the command changed (cache.Cache.StoreVGLogicalVolumesReadAt).
func (e *MetadataExtender) readVolumes(ctx context.Context, vg string) ([]internal.LVData, error) {
	readCtx, cancel := context.WithTimeout(ctx, e.ReadDeadline)
	defer cancel()
	readAt := time.Now()
	lvs, _, _, err := e.Commands.GetVGLogicalVolumes(readCtx, vg)
	if err == nil {
		e.Source.Cache.StoreVGLogicalVolumesReadAt(vg, lvs, readAt)
	}
	return lvs, err
}

// refreshVolumeGroup reads the Volume Group vg from LVM after a command
// extending the metadata of one of its pools, within ReadDeadline, and puts it
// into the cache with when it was read, the free space the command left with
// it. The cache is what the three readers of that free space take it from —
// the division of the next pass, the verdict the figures publisher judges
// before it, and the fresh status snapshot admission computes — and the
// scanner may not read the group again for long. It reports false for a read
// that failed: the cache keeps the group outdated, and the read is to be
// made again (readUnread). A read that finds the group gone or replaced
// leaves it to the scan that finds it so.
func (e *MetadataExtender) refreshVolumeGroup(ctx context.Context, vg internal.VGData) bool {
	readCtx, cancel := context.WithTimeout(ctx, e.ReadDeadline)
	defer cancel()
	readAt := time.Now()
	vgs, _, _, err := e.Commands.GetAllVGs(readCtx)
	if err != nil {
		e.Log.Warn(fmt.Sprintf("unable to read the free space of the Volume Group %s after a metadata extension; it is read again in %s", vg.VGName, unreadRetryInterval), logger.Err(err))
		return false
	}
	for _, read := range vgs {
		if read.VGName == vg.VGName && read.VGUUID == vg.VGUUID {
			e.Source.Cache.StoreVGReadAt(read, readAt)
		}
	}
	return true
}

// readUnread reads again every Volume Group whose read after a command
// failed, due or not, that was left unread when a Publish came and not read
// since (unreadGroup.woken), the group and its volumes, until a read of both
// succeeds. The worker makes it whenever Publish wakes it, which Publish does
// on every pass while one is left; a group is read on its own due otherwise
// (readDueUnread).
//
// Until then the group stays outdated (cache.Cache.MarkVGOutdated), and while
// it is, the agent does not extend anything in it: no pass divides its room
// (Publish), so no metadata step is queued for any of its pools, and no pool
// of it grows (Reconciler.metadataGrowthDeferral). A free space the agent
// cannot read is not one it takes room from, even at
// thinpool.MetadataStepPercent occupied. The read is refused at once, not
// waited for, while a scan the agent gave up on still holds the vgs of the
// node (utils.ErrScanStillRunning): such a scan holds the reads of the
// scanner too and can last for days, and the alert on an abandoned scan is
// what tells the administrator. The group stays outdated until a read after
// the scan is over, or a scan, finds it.
//
// A group the cache no longer holds is not read again: the scan that found it
// gone took its mark with it (cache.Cache.StoreVGsReadAt), and a read of it
// could only fail.
func (e *MetadataExtender) readUnread(ctx context.Context) {
	e.readGroups(ctx, func(left unreadGroup) bool { return left.woken })
}

// readDueUnread reads again, as readUnread does, the groups left unread whose
// read is due, the earliest due first, and no other. The time is taken again
// before each read, so a group that falls due while the worker reads another
// is read too before the worker goes on to a step. Each group is read at most
// once a call, so reads that keep failing do not hold the steps for ever; the
// cost is a bound, not a schedule kept to the second: a group whose read
// failed is due again unreadRetryInterval after that read returned
// (readGroups), however long the read took, and when the reads of the other
// groups after it take that long, it falls due again before the call is over,
// waits for the step that follows the call and is read before the next one.
// A step thus overtakes a read already due by one call at most: past its due,
// the group waits for one step of the queue at most, besides the reads, its
// own among them, that come before the step and after it.
func (e *MetadataExtender) readDueUnread(ctx context.Context) {
	read := map[string]bool{}
	for {
		now := e.clock().Now()
		e.mu.Lock()
		next, found := "", false
		var due time.Time
		for vg, left := range e.unread {
			if read[vg] || left.due.After(now) || found && !left.due.Before(due) {
				continue
			}
			next, due, found = vg, left.due, true
		}
		e.mu.Unlock()
		if !found {
			return
		}
		read[next] = true
		e.readGroups(ctx, func(left unreadGroup) bool { return left.vg.VGName == next })
	}
}

// readGroups reads again the groups left unread that read selects: a group
// read is no longer left unread, and a group whose read failed again is due
// unreadRetryInterval after that read, whatever the due of the others, and no
// longer woken by a Publish that came before the read ended.
func (e *MetadataExtender) readGroups(ctx context.Context, read func(unreadGroup) bool) {
	e.mu.Lock()
	var groups []internal.VGData
	for _, left := range e.unread {
		if read(left) {
			groups = append(groups, left.vg)
		}
	}
	e.mu.Unlock()
	failed := func(vg internal.VGData) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if left, ok := e.unread[vg.VGName]; ok {
			left.due, left.woken = e.clock().Now().Add(unreadRetryInterval), false
			e.unread[vg.VGName] = left
		}
	}
	for _, vg := range groups {
		if e.Source.Cache.FindVG(vg.VGName) == nil {
			e.mu.Lock()
			delete(e.unread, vg.VGName)
			e.mu.Unlock()
			continue
		}
		if _, err := e.readVolumes(ctx, vg.VGName); err != nil {
			e.Log.Warn(fmt.Sprintf("unable to read the volumes of the Volume Group %s after a metadata extension; they are read again in %s", vg.VGName, unreadRetryInterval), logger.Err(err))
			failed(vg)
			continue
		}
		if !e.refreshVolumeGroup(ctx, vg) {
			failed(vg)
			continue
		}
		e.mu.Lock()
		delete(e.unread, vg.VGName)
		e.mu.Unlock()
	}
}

// reportMetadataExtension records confirmed growth from either metadata writer.
// The final size is the readback, which can exceed the requested target.
func reportMetadataExtension(log logger.Logger, recorder conditions.EventRecorder, group *v1alpha1.LVMVolumeGroup, key thinpoolusage.PoolKey, before, after uint64) {
	message := fmt.Sprintf("metadata of thin pool %s in VG %s extended from %d bytes to %d bytes", key.Pool, key.VG, before, after)
	log.Info(message)
	if recorder != nil {
		recorder.Eventf(group, nil, corev1.EventTypeNormal, "ThinPoolMetadataExtended", "ExtendThinPoolMetadata", "%s", message)
	}
}

// recordExtensionFailure sets metadataExtensionFailedAt of the pool of the job
// in the status of its group (failed), or clears it. It is written before the
// step counts as completed (Start), so no later pass queues another attempt
// on a status without it, and nothing about the failure is held in memory: an
// agent restarted between the command and the write loses this one failure,
// and the next attempt, which a pass after the restart queues the same way,
// meets it again. A failure already set keeps its time, the first failure
// since the last success, so a pool that keeps failing writes nothing more.
// It is set only while the status names the Volume Group of vgUUID, the one
// the command ran in: a status naming another group is about to have its pools
// recomputed without the failure (thinPoolStatuses). A group whose status has
// no row of the pool gets none from here; a failed write is logged, and the
// next failed attempt writes again.
func (e *MetadataExtender) recordExtensionFailure(ctx context.Context, job metadataRequest, vgUUID string, failed bool) {
	group := job.group.DeepCopy()
	err := conditions.UpdateStatus(ctx, e.Client, group, func(fresh *v1alpha1.LVMVolumeGroup) {
		if !repository.SameLVGIdentity(&job.group, fresh, e.Node) || failed && fresh.Status.VGUuid != vgUUID {
			return
		}
		for i := range fresh.Status.ThinPools {
			tp := &fresh.Status.ThinPools[i]
			switch {
			case tp.Name != job.key.Pool:
			case !failed:
				tp.MetadataExtensionFailedAt = nil
			case tp.MetadataExtensionFailedAt == nil:
				now := metav1.Now()
				tp.MetadataExtensionFailedAt = &now
			}
		}
	})
	if err != nil && !apierrors.IsNotFound(err) {
		e.Log.Warn(fmt.Sprintf("unable to record the outcome of the metadata extension of thin pool %s/%s (failed: %t) in the status", job.key.VG, job.key.Pool, failed), logger.Err(err))
	}
}

// extensionOutcome is what an extension attempt tells about whether the
// metadata of the pool can be extended.
type extensionOutcome int

const (
	// extensionUnknown is an attempt that tells nothing either way.
	extensionUnknown extensionOutcome = iota
	// extensionRefused is an attempt the command refused.
	extensionRefused
	// extensionSucceeded is an attempt after which the metadata are at the
	// target.
	extensionSucceeded
)

// metadataExtensionOutcome judges an extension attempt that reached the
// readback against the size it extended the metadata to (target). It
// succeeded when the metadata are read back at the target,
// whatever the command returned. It was refused when lvextend ran and exited
// with a positive exit code, and the metadata are not at the target or could
// not be read back. Anything else is unknown: a command that did not run to an
// exit - not started, killed by a signal, past its deadline, cancelled, or still
// running from an earlier attempt - and a zero exit after which the metadata
// are below the target or could not be read back.
func metadataExtensionOutcome(commandErr, readErr error, lvs []internal.LVData, key thinpoolusage.PoolKey, target uint64) extensionOutcome {
	if readErr == nil && observePool(key, lvs).metadata >= target {
		return extensionSucceeded
	}
	var exit *exec.ExitError
	if errors.As(commandErr, &exit) && exit.ExitCode() > 0 {
		return extensionRefused
	}
	return extensionUnknown
}

// metadataReadbackIssue is what the read of the volumes of the Volume Group
// after a metadata step of the pool of key tells is wrong with it, or "": the
// metadata are below target, or the spare (pmspare) is below the largest
// metadata of the thin pools of the group, the pool of key among them. LVM
// grows the spare to that size on a step of any pool, and a step without
// room for it leaves the spare short: the next step of any pool asks for that
// growth again.
func metadataReadbackIssue(lvs []internal.LVData, key thinpoolusage.PoolKey, target uint64) string {
	var metadata, spare uint64
	metadataName := key.Pool + "_tmeta"
	for _, lv := range lvs {
		if lv.VGName == key.VG && lv.LVName == key.Pool && lv.MetadataLv != "" {
			metadataName = strings.Trim(lv.MetadataLv, "[]")
		}
	}
	for _, lv := range lvs {
		if lv.VGName != key.VG {
			continue
		}
		name := strings.Trim(lv.LVName, "[]")
		size, err := quantityBytes(lv.LVSize)
		if err != nil {
			continue
		}
		if name == metadataName {
			metadata = size
		}
		if strings.HasSuffix(name, "_pmspare") && size > spare {
			spare = size
		}
	}
	if metadata < target {
		return fmt.Sprintf("Thin pool %s metadata is %d bytes after extension to %d bytes", key.Pool, metadata, target)
	}
	_, largest := groupMetadataVolumes(key.VG, lvs)
	if largest = max(largest, metadata); spare < largest {
		return fmt.Sprintf("Thin pool %s metadata spare is %d bytes, below the largest thin pool metadata in the Volume Group, %d bytes; insufficient free space in the Volume Group", key.Pool, spare, largest)
	}
	return ""
}

// Both explicit metadata callers use a successful pool measurement plus the
// existing topology/readiness calculation. Published Ready alone is insufficient.
func (s *PoolStatusSource) metadataMutationStatus(group v1alpha1.LVMVolumeGroup, pass thinpoolusage.Pass, key thinpoolusage.PoolKey, log logger.Logger) (v1alpha1.LVMVolumeGroupThinPoolStatus, error) {
	pool, ok := pass.Pools[key]
	if !ok || !pool.Active || pool.Error != "" || pool.Status.MetadataTotalBytes == 0 {
		return v1alpha1.LVMVolumeGroupThinPoolStatus{}, fmt.Errorf("pool %s has no readable measurement", key.Pool)
	}
	status, err := s.PoolStatus(group, pass, key.Pool, log)
	if err != nil {
		return status, err
	}
	if !status.Ready {
		return status, fmt.Errorf("pool %s is not ready for metadata growth", key.Pool)
	}
	return status, nil
}
