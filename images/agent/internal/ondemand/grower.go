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

package ondemand

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoollock"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// Name names the grower in logs, metrics and events.
const Name = "ondemand-grower"

// AllocationOnDemand is the value of spec.fileDevices[].allocation this package
// serves.
const AllocationOnDemand = "OnDemand"

const (
	// metadataGrowPercent is how full a pool's metadata may get before it is
	// grown, whatever the data does: unlike data, full metadata has no queue to
	// fall back on.
	metadataGrowPercent = 50

	// stepTimeout bounds each command of a pass, and the wait for a pool's
	// lock, in place of the agent's general command deadline: the queue of a
	// full pool lasts 60 seconds.
	stepTimeout = 10 * time.Second
	// sequenceTimeout bounds everything one pool's turn does in a pass.
	sequenceTimeout = 40 * time.Second
)

// The results of one pass for a pool that needed to grow, as counted by
// file_device_grow_total.
const (
	resultOK      = "ok"
	resultLimit   = "limit"
	resultBlocked = "blocked"
	resultError   = "error"
)

// Config is the module's fileDevicesOnDemand settings, and what the agent needs
// besides.
type Config struct {
	NodeName string
	// Interval is how often the pools are looked at.
	Interval time.Duration
	// InitialBytes is the size a backing file starts with (at least what the
	// pool needs, at most sizeLimit).
	InitialBytes int64
	// ThresholdPercent is how full a pool's data gets before its file grows.
	ThresholdPercent float64
	// StepPercent and StepMinBytes size one growth step.
	StepPercent, StepMinBytes int64
	// MinFreeSpacePercent is fileDevicesMinFreeSpacePercent.
	MinFreeSpacePercent int64
	// CmdTimeout bounds the commands that are not part of a growth step.
	CmdTimeout time.Duration
}

// Grower grows the backing files of OnDemand file devices as their thin pools
// fill, and keeps the size each pool can reach for the space checks.
//
// It is a loop of its own, not part of the LVMVolumeGroup reconcile: the
// reconcile runs on changes to the resource, and a pool filling up is not one;
// the scanner looks at the node every 30 seconds, which is too slow for a pool
// being written to. One pass reads every OnDemand pool of the node afresh, works
// out the budget of each filesystem (Plan), publishes the potential sizes and
// grows the files that need it.
//
// A growth step is a sequence — allocate the file's new tail, resize the loop
// device, resize the PV, extend the metadata, extend the data — and each step of
// it can fail. Every pass therefore first brings a pool up to the capacity it
// already has (converge) and only then decides whether the file has to grow:
// a sequence that stopped half-way is finished on the next pass, at sizeLimit
// or with the filesystem down to its reserve alike, instead of adding another
// tail on top of it.
type Grower struct {
	cl         client.Reader
	log        logger.Logger
	metrics    *monitoring.Metrics
	commands   utils.Commands
	cache      *cache.Cache
	locks      *thinpoollock.Locks
	conditions ConditionWriter
	cfg        Config

	mu         sync.RWMutex
	potentials map[string]poolPotential // nil until the first calculation
	// issues is the growth state of each OnDemand LVMVolumeGroup of the node as
	// of the last pass; a missing entry is a pool that grows as it should.
	issues map[string]Issue

	// reported is the issue last written to the condition of each
	// LVMVolumeGroup, so that it is written on a change only. Used by the pass
	// goroutine only.
	reported map[string]Issue

	// settled holds the pools whose loop device and PV are known to have caught
	// up with their file: a pool not in it (seen for the first time since the
	// agent started, or whose last growth stopped half-way) is converged first.
	// The pools of different filesystems are served side by side, hence the
	// lock.
	settledMu sync.Mutex
	settled   map[string]bool
	// spareFailed holds the pools whose spare metadata volume LVM did not bring
	// up to the metadata although there was room: growing the metadata by an
	// extent for it again on every pass would only eat the free extents. Kept
	// until the agent restarts; reported meanwhile. Under settledMu.
	spareFailed map[string]bool
}

type poolPotential struct {
	vgUUID string
	bytes  int64
}

func (g *Grower) isSettled(key string) bool {
	g.settledMu.Lock()
	defer g.settledMu.Unlock()
	return g.settled[key]
}

func (g *Grower) setSettled(key string, v bool) {
	g.settledMu.Lock()
	defer g.settledMu.Unlock()
	g.settled[key] = v
}

func (g *Grower) hasSpareFailed(key string) bool {
	g.settledMu.Lock()
	defer g.settledMu.Unlock()
	return g.spareFailed[key]
}

func (g *Grower) setSpareFailed(key string) {
	g.settledMu.Lock()
	defer g.settledMu.Unlock()
	g.spareFailed[key] = true
}

// Issue is why an OnDemand thin pool that needs to grow cannot: a reason of
// VGConfigurationApplied (internal.ReasonFileDeviceGrowthLimitReached or
// internal.ReasonFileDeviceGrowthBlocked) and the message to go with it. The
// message stays the same while the cause does, so that it is not rewritten on
// every pass.
type Issue struct {
	Reason, Message string
}

// ConditionWriter writes the condition of an LVMVolumeGroup
// (repository.LVGClient).
type ConditionWriter interface {
	UpdateLVGConditionIfNeeded(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, status metav1.ConditionStatus, conType, reason, message string) error
}

func NewGrower(cl client.Reader, log logger.Logger, metrics *monitoring.Metrics, commands utils.Commands, c *cache.Cache, locks *thinpoollock.Locks, conditions ConditionWriter, cfg Config) *Grower {
	return &Grower{
		cl: cl, log: log.Named("ondemand"), metrics: metrics, commands: commands, cache: c, locks: locks, conditions: conditions, cfg: cfg,
		issues:   make(map[string]Issue),
		reported: make(map[string]Issue),
		settled:  make(map[string]bool),

		spareFailed: make(map[string]bool),
	}
}

// PotentialDataBytes is the size the data of vgName/poolName can reach, as of
// the last pass; ok is false for a pool that is not an OnDemand one.
func (g *Grower) PotentialDataBytes(vgName, poolName, vgUUID string) (int64, bool) {
	size, known, _ := g.PotentialForStatus(vgName, poolName, vgUUID)
	return size, known
}

// PotentialForStatus distinguishes startup from a completed pass that could
// not measure the pool. Admission never falls back to the published value.
func (g *Grower) PotentialForStatus(vgName, poolName, vgUUID string) (size int64, known, pending bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	v, ok := g.potentials[vgName+"/"+poolName]
	return v.bytes, ok && vgUUID != "" && v.vgUUID == vgUUID, g.potentials == nil
}

// GrowthIssue is why the OnDemand thin pool of the LVMVolumeGroup lvgName
// cannot grow, as of the last pass; ok is false when it grows as it should.
// The LVMVolumeGroup reconciler reports it on VGConfigurationApplied, so that
// the end of a reconcile does not overwrite what the grower wrote there.
func (g *Grower) GrowthIssue(lvgName string) (Issue, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	i, ok := g.issues[lvgName]
	return i, ok
}

// Start runs the passes until ctx ends. It implements manager.Runnable.
func (g *Grower) Start(ctx context.Context) error {
	interval := g.cfg.Interval
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		g.Pass(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// target is one OnDemand file device and its pool, as one pass sees them.
type target struct {
	lvg                       *v1alpha1.LVMVolumeGroup
	lvgName, vgName, poolName string
	fdName, filePath          string
	limitBytes                int64
	// metaTarget is the size the pool's metadata should have.
	metaTarget int64
	fs         internal.FilesystemInfo
	usage      internal.ThinPoolUsage
	fileBytes  int64
	// spareFailed: do not grow the metadata for the spare's sake (see
	// Grower.spareFailed).
	spareFailed bool
}

func (t target) key() string { return t.vgName + "/" + t.poolName }

// Pass looks at every OnDemand pool of the node once.
func (g *Grower) Pass(ctx context.Context) {
	var lvgs v1alpha1.LVMVolumeGroupList
	if err := g.cl.List(ctx, &lvgs); err != nil {
		g.mu.Lock()
		if g.potentials == nil {
			g.potentials = make(map[string]poolPotential)
		}
		g.mu.Unlock()
		g.log.Warn(fmt.Sprintf("unable to list LVMVolumeGroups: %v", err))
		return
	}

	// The grower can start before the scanner. An empty cache cannot yet
	// identify the pools to inspect and does not finish the initial calculation.
	vgs, _ := g.cache.GetVGs()
	candidates := make([]*v1alpha1.LVMVolumeGroup, 0)
	for i := range lvgs.Items {
		if g.isCandidate(&lvgs.Items[i], vgs) {
			candidates = append(candidates, &lvgs.Items[i])
		}
	}
	// The pools are read side by side: a command that hangs on one of them
	// (a held VG lock, a stuck device) must not keep the others from growing.
	results := make([]*target, len(candidates))
	var wg sync.WaitGroup
	for i, lvg := range candidates {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = g.inspect(ctx, lvg)
		}()
	}
	wg.Wait()

	targets := make([]*target, 0, len(results))
	for _, t := range results {
		if t != nil {
			targets = append(targets, t)
		}
	}
	g.settledMu.Lock()
	// Present is every OnDemand pool of the node, read this pass or not: a
	// pool whose read failed for a moment keeps what is known about it.
	present := make(map[string]bool, len(candidates))
	for _, lvg := range candidates {
		present[lvg.Spec.ActualVGNameOnTheNode+"/"+lvg.Spec.ThinPools[0].Name] = true
	}
	for _, t := range targets {
		// A pool met for the first time since the agent started is converged
		// first: the agent may have been stopped half-way through a growth.
		if _, known := g.settled[t.key()]; !known {
			g.settled[t.key()] = false
		}
	}
	for key := range g.settled {
		if !present[key] {
			delete(g.settled, key)
			delete(g.spareFailed, key)
		}
	}
	g.settledMu.Unlock()

	limits := make(map[[2]string]int64, len(targets))
	for _, t := range targets {
		limits[[2]string{t.lvgName, t.fdName}] = t.limitBytes
	}
	if g.metrics != nil {
		g.metrics.SetFileDeviceSizeLimits(limits)
	}

	budgets := Plan(g.pools(targets), g.filesystems(targets))
	potentials := make(map[string]poolPotential, len(targets))
	for _, t := range targets {
		potentials[t.key()] = poolPotential{vgUUID: t.lvg.Status.VGUuid, bytes: budgets[t.key()].PotentialDataBytes}
	}
	g.mu.Lock()
	if g.potentials != nil || len(vgs) != 0 {
		g.potentials = potentials
	}
	g.mu.Unlock()

	// The filesystems are served side by side, so that a pool that takes long
	// (a held lock, a slow command) does not hold up the pools elsewhere; the
	// pools of one filesystem one after another, each with the budget worked
	// out afresh after the previous one took its part.
	byFS := make(map[string][]*target)
	for _, t := range targets {
		byFS[t.fs.ID] = append(byFS[t.fs.ID], t)
	}
	var (
		issuesMu sync.Mutex
		issues   = make(map[string]Issue)
	)
	var fsWG sync.WaitGroup
	for _, group := range byFS {
		fsWG.Add(1)
		go func() {
			defer fsWG.Done()
			for _, t := range group {
				if ctx.Err() != nil {
					return
				}
				budgets := Plan(g.pools(group), g.filesystems(group))
				before := t.fileBytes
				result, issue := g.serveBounded(ctx, t, budgets[t.key()])
				if grown := t.fileBytes - before; grown > 0 {
					for _, u := range group {
						u.fs.AvailableBytes -= grown
					}
				}
				if result != "" && g.metrics != nil {
					g.metrics.FileDeviceGrowth(t.lvgName, result)
				}
				if issue.Reason != "" {
					issuesMu.Lock()
					issues[t.lvgName] = issue
					issuesMu.Unlock()
				}
			}
		}()
	}
	fsWG.Wait()
	if ctx.Err() != nil {
		return
	}
	g.mu.Lock()
	g.issues = issues
	g.mu.Unlock()

	byName := make(map[string]*v1alpha1.LVMVolumeGroup, len(targets))
	for _, t := range targets {
		byName[t.lvgName] = t.lvg
	}
	g.report(ctx, byName, issues)
}

// pools is what Plan needs of the targets, as they are now.
func (g *Grower) pools(targets []*target) []Pool {
	out := make([]Pool, 0, len(targets))
	for _, t := range targets {
		out = append(out, Pool{
			Key:                    t.key(),
			Filesystem:             t.fs.ID,
			DataBytes:              t.usage.DataBytes,
			AllocatedBytes:         t.usage.AllocatedBytes,
			AllocationLimitPercent: allocationLimitPercent(t.lvg.Spec.ThinPools[0].AllocationLimit),
			FileBytes:              t.fileBytes,
			LimitBytes:             t.limitBytes,
			ServiceBytes:           serviceDeficit(t),
		})
	}
	return out
}

func (g *Grower) filesystems(targets []*target) map[string]Filesystem {
	out := make(map[string]Filesystem)
	for _, t := range targets {
		out[t.fs.ID] = Filesystem{
			AvailableBytes: t.fs.AvailableBytes,
			ReserveBytes:   mulDiv(t.fs.TotalBytes, g.cfg.MinFreeSpacePercent, 100),
		}
	}
	return out
}

// report writes the growth state onto VGConfigurationApplied of each OnDemand
// LVMVolumeGroup whose state changed. It only ever replaces Applied or a growth
// reason of its own: any other reason is the reconciler's, about something more
// urgent, and the reconciler reports the growth state itself once that clears
// (GrowthIssue).
func (g *Grower) report(ctx context.Context, lvgs map[string]*v1alpha1.LVMVolumeGroup, issues map[string]Issue) {
	for name, lvg := range lvgs {
		issue := issues[name]
		if prev, seen := g.reported[name]; seen && prev == issue {
			continue
		}
		current := ""
		for _, c := range lvg.Status.Conditions {
			if c.Type == internal.TypeVGConfigurationApplied {
				current = c.Reason
			}
		}
		var err error
		switch {
		case issue.Reason != "" && (current == internal.ReasonApplied || isGrowthReason(current)):
			g.log.Warn(fmt.Sprintf("the LVMVolumeGroup %s: %s", name, issue.Message))
			err = g.conditions.UpdateLVGConditionIfNeeded(ctx, lvg, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, issue.Reason, issue.Message)
		case issue.Reason == "" && isGrowthReason(current):
			g.log.Info(fmt.Sprintf("the OnDemand file device of the LVMVolumeGroup %s grows again", name))
			err = g.conditions.UpdateLVGConditionIfNeeded(ctx, lvg, metav1.ConditionTrue, internal.TypeVGConfigurationApplied, internal.ReasonApplied, "configuration has been applied")
		}
		if err != nil {
			g.log.Warn(fmt.Sprintf("unable to report the growth state of the LVMVolumeGroup %s: %v", name, err))
			continue
		}
		g.reported[name] = issue
	}
	for name := range g.reported {
		if _, ok := lvgs[name]; !ok {
			delete(g.reported, name)
		}
	}
}

func isGrowthReason(reason string) bool {
	return reason == internal.ReasonFileDeviceGrowthLimitReached || reason == internal.ReasonFileDeviceGrowthBlocked
}

// isCandidate reports whether lvg has an OnDemand file device on this node, is
// provisioned and its Volume Group is the one lvg owns.
func (g *Grower) isCandidate(lvg *v1alpha1.LVMVolumeGroup, vgs []internal.VGData) bool {
	if lvg.Spec.Local.NodeName != g.cfg.NodeName || lvg.DeletionTimestamp != nil || len(lvg.Spec.ThinPools) != 1 {
		return false
	}
	return onDemandEntry(lvg) != nil && ownsVG(lvg, vgs) && filePathOf(lvg, g.cfg.NodeName) != ""
}

func onDemandEntry(lvg *v1alpha1.LVMVolumeGroup) *v1alpha1.LVMVolumeGroupFileDeviceSpec {
	for i := range lvg.Spec.FileDevices {
		if lvg.Spec.FileDevices[i].Allocation == AllocationOnDemand {
			return &lvg.Spec.FileDevices[i]
		}
	}
	return nil
}

// filePathOf is the backing file of lvg's OnDemand entry on node, as the
// discoverer recorded it; empty while it is not provisioned.
func filePathOf(lvg *v1alpha1.LVMVolumeGroup, node string) string {
	fd := onDemandEntry(lvg)
	for _, n := range lvg.Status.Nodes {
		if n.Name != node {
			continue
		}
		for _, s := range n.FileDevices {
			if s.Name == fd.Name && utils.IsManagedFileDevicePath(s.FilePath, lvg.Name) {
				return s.FilePath
			}
		}
	}
	return ""
}

// inspect reads what a pass needs about a candidate; nil when it cannot.
func (g *Grower) inspect(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup) *target {
	fd := onDemandEntry(lvg)
	t := &target{
		lvg: lvg, lvgName: lvg.Name,
		vgName: lvg.Spec.ActualVGNameOnTheNode, poolName: lvg.Spec.ThinPools[0].Name,
		fdName: fd.Name, filePath: filePathOf(lvg, g.cfg.NodeName),
	}

	var err error
	t.fs, err = utils.FilesystemOf(ctx, g.commands, stepTimeout, fd.Directory)
	if err != nil {
		g.log.Warn(fmt.Sprintf("OnDemand %s of the LVMVolumeGroup %s: %v", fd.Name, lvg.Name, err))
		return nil
	}
	t.limitBytes, err = utils.FileDeviceSizeBytes(*fd, func(string) (int64, error) { return t.fs.TotalBytes, nil })
	if err != nil {
		g.log.Warn(fmt.Sprintf("OnDemand %s of the LVMVolumeGroup %s: %v", fd.Name, lvg.Name, err))
		return nil
	}
	if err := g.refresh(ctx, t); err != nil {
		g.log.Warn(fmt.Sprintf("OnDemand %s of the LVMVolumeGroup %s: %v", fd.Name, lvg.Name, err))
		return nil
	}
	return t
}

// refresh reads the pool, the file and the metadata target of t afresh.
func (g *Grower) refresh(ctx context.Context, t *target) error {
	if err := utils.LVMChangePending(t.vgName); err != nil {
		return err
	}
	usage, err := utils.RunWithTimeout(ctx, stepTimeout, func(ctx context.Context) (internal.ThinPoolUsage, error) {
		return g.commands.GetThinPoolUsage(ctx, t.vgName, t.poolName)
	})
	if err != nil {
		return fmt.Errorf("unable to read the thin pool %s/%s: %w", t.vgName, t.poolName, err)
	}
	fileUsage, err := utils.RunWithTimeout(ctx, stepTimeout, func(ctx context.Context) (internal.FileUsage, error) {
		_, u, err := g.commands.GetFileUsage(ctx, t.filePath)
		return u, err
	})
	if err != nil {
		return fmt.Errorf("unable to measure %s: %w", t.filePath, err)
	}
	t.usage = usage
	t.fileBytes = fileUsage.Length

	_, metaTarget := PoolGeometry(t.limitBytes)
	if usage.MetadataPercent >= metadataGrowPercent {
		metaTarget = max(metaTarget, roundUpMiB(usage.MetadataBytes*3/2))
	}
	t.metaTarget = min(metaTarget, maxMetadataBytes)
	return nil
}

// extentOf is the extent size of t's Volume Group (4MiB when LVM did not say).
func extentOf(t *target) int64 {
	if t.usage.ExtentBytes > 0 {
		return t.usage.ExtentBytes
	}
	return 4 * mib
}

// metadataAdd is what t's metadata has to grow by, in whole extents: up to its
// target, and by one extent when the spare metadata has fallen behind it (LVM
// brings the spare up to the metadata's size whenever the metadata grows, but
// only warns when it cannot). Zero when nothing is needed.
func metadataAdd(t *target) int64 {
	ext := extentOf(t)
	add := t.metaTarget - t.usage.MetadataBytes
	if add < mib {
		add = 0
	}
	add = roundUp(add, ext)
	if add == 0 && spareBehind(t) && !t.spareFailed {
		add = ext
	}
	return add
}

// spareBehind reports a spare metadata volume smaller than the metadata, or
// none at all: either way there is not room to repair the metadata into.
func spareBehind(t *target) bool {
	return t.usage.SpareBytes < t.usage.MetadataBytes
}

// serviceBytes is the room metadataAdd needs in the Volume Group: the metadata
// grows by add and the spare comes up to the new size (from nothing, if there
// is none).
func serviceBytes(t *target) int64 {
	add := metadataAdd(t)
	if add == 0 {
		return 0
	}
	spare := min(max(t.usage.SpareBytes, 0), t.usage.MetadataBytes)
	return add + (t.usage.MetadataBytes + add - spare)
}

// serviceDeficit is what of serviceBytes the Volume Group does not have free
// yet, in whole extents: what the file has to grow by for the metadata.
func serviceDeficit(t *target) int64 {
	return roundUp(max(0, serviceBytes(t)-t.usage.VGFreeBytes), extentOf(t))
}

// serveBounded is serve within sequenceTimeout.
func (g *Grower) serveBounded(ctx context.Context, t *target, b Budget) (string, Issue) {
	ctx, cancel := context.WithTimeout(ctx, sequenceTimeout)
	defer cancel()
	return g.serve(ctx, t, b)
}

// serve brings one pool up to the capacity it has, then grows its file when it
// needs to. It returns the result of a pass that needed growth ("" for one that
// did not) and why the pool cannot grow, if it cannot.
func (g *Grower) serve(ctx context.Context, t *target, b Budget) (string, Issue) {
	log := g.log
	if t.usage.WhenFull == "error" {
		if _, err := utils.RunWithTimeout(ctx, stepTimeout, func(ctx context.Context) (string, error) {
			return g.commands.SetThinPoolQueueWhenFull(ctx, t.vgName, t.poolName)
		}); err != nil {
			log.Warn(fmt.Sprintf("unable to make %s/%s queue writes when full: %v", t.vgName, t.poolName, err))
		} else {
			log.Info(fmt.Sprintf("%s/%s now queues writes when full instead of failing them, so that a write that overtakes the growth waits for it", t.vgName, t.poolName))
		}
	}

	lockCtx, cancel := context.WithTimeout(ctx, stepTimeout)
	unlock, err := g.locks.Lock(lockCtx, t.vgName, t.poolName)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return "", Issue{}
		}
		if errors.Is(err, utils.ErrLVMChangePending) {
			return resultError, blockedByError(t, err)
		}
		return resultError, Issue{internal.ReasonFileDeviceGrowthBlocked,
			fmt.Sprintf("the thin pool %s/%s has been locked by a volume operation for longer than %s; growth is retried on the next pass", t.vgName, t.poolName, stepTimeout)}
	}
	defer unlock()

	t.spareFailed = g.hasSpareFailed(t.key())
	converged, err := g.converge(ctx, t)
	if err != nil {
		return resultError, blockedByError(t, err)
	}
	if converged {
		// Whatever converge changed, the budget computed before it is stale;
		// the file is grown, if it still has to, on the next pass.
		return "", g.spareIssue(t)
	}

	needsData := t.usage.DataPercent >= g.cfg.ThresholdPercent
	// What the file has to give the metadata beyond the free extents the
	// Volume Group already has.
	deficit := serviceDeficit(t)
	if !needsData && serviceBytes(t) == 0 {
		return "", g.spareIssue(t)
	}

	ext := extentOf(t)
	var step int64
	if needsData {
		step = Step(t.fileBytes, g.cfg.StepPercent, g.cfg.StepMinBytes, b.Growth)
	} else {
		// For the metadata alone: its deficit, and an extent for the PV's own
		// rounding when the budget has it.
		step = min(deficit+ext, b.Growth/ext*ext)
	}
	if step <= 0 || step < deficit {
		return g.cannotGrow(t, needsData)
	}

	if err := g.grow(ctx, t, step); err != nil {
		return resultError, blockedByError(t, err)
	}
	return resultOK, g.spareIssue(t)
}

// spareIssue keeps reporting a spare metadata volume LVM would not bring up.
func (g *Grower) spareIssue(t *target) Issue {
	if !t.spareFailed || !spareBehind(t) {
		return Issue{}
	}
	return Issue{internal.ReasonFileDeviceGrowthBlocked,
		fmt.Sprintf("the spare metadata volume of the Volume Group %s is smaller than the metadata of the thin pool %s and LVM did not bring it up: a repair of the pool's metadata (lvconvert --repair) would have no room. Check the agent log", t.vgName, t.poolName)}
}

// cannotGrow says why t's file cannot grow while the pool needs it.
func (g *Grower) cannotGrow(t *target, needsData bool) (string, Issue) {
	pool := fmt.Sprintf("the thin pool %s/%s", t.vgName, t.poolName)
	switch {
	case serviceBytes(t) > 0 && (t.usage.MetadataPercent >= metadataGrowPercent || spareBehind(t)):
		return resultBlocked, Issue{internal.ReasonFileDeviceGrowthBlocked,
			pool + " needs its metadata or spare metadata grown and its backing file cannot grow: a thin pool whose metadata fills up has to be repaired offline. Free volumes or snapshots, raise sizeLimit or free space on the filesystem"}
	case t.fileBytes >= t.limitBytes-mib:
		return resultLimit, Issue{internal.ReasonFileDeviceGrowthLimitReached,
			pool + fmt.Sprintf(" is above the growth threshold and its backing file %s is at sizeLimit (%d bytes). Writes beyond the pool's size are queued and then fail; raise sizeLimit or free volumes", t.filePath, t.limitBytes)}
	case needsData || serviceBytes(t) > 0:
		return resultBlocked, Issue{internal.ReasonFileDeviceGrowthBlocked,
			pool + fmt.Sprintf(" needs to grow and its backing file %s cannot: the filesystem has no room left above the free-space reserve (fileDevicesMinFreeSpacePercent)", t.filePath)}
	}
	return "", Issue{}
}

func blockedByError(t *target, err error) Issue {
	return Issue{internal.ReasonFileDeviceGrowthBlocked,
		fmt.Sprintf("a growth step of %s for the thin pool %s/%s failed and is retried: %v", t.filePath, t.vgName, t.poolName, err)}
}

// converge brings t's pool up to the capacity it already has, without growing
// the file: the loop device and the PV up to the file (when the last growth may
// have stopped half-way), then the free extents of the Volume Group to the
// metadata, if it needs them, and otherwise to the data. It reports whether it
// changed anything. Called with the pool locked.
func (g *Grower) converge(ctx context.Context, t *target) (bool, error) {
	changed := false
	if !g.isSettled(t.key()) {
		if err := g.resizeDevice(ctx, t); err != nil {
			return false, err
		}
		g.setSettled(t.key(), true)
		if err := g.refresh(ctx, t); err != nil {
			return false, err
		}
	}

	ext := extentOf(t)
	if add := metadataAdd(t); add > 0 && serviceBytes(t) <= t.usage.VGFreeBytes {
		if err := g.extendMetadata(ctx, t, add); err != nil {
			return false, err
		}
		changed = true
	}
	if metadataAdd(t) == 0 && t.usage.VGFreeBytes >= ext {
		if err := g.run(ctx, func(ctx context.Context) (string, error) {
			return g.commands.ExtendThinPoolToFreeSpace(ctx, t.vgName, t.poolName)
		}); err != nil {
			return false, fmt.Errorf("lvextend: %w", err)
		}
		g.log.Info(fmt.Sprintf("gave the %d free bytes of the Volume Group %s to the data of the thin pool %s", t.usage.VGFreeBytes, t.vgName, t.poolName))
		changed = true
	}
	return changed, nil
}

// extendMetadata grows t's metadata by add and checks that the spare metadata
// came along: lvextend succeeds even when it could not grow the spare.
func (g *Grower) extendMetadata(ctx context.Context, t *target, add int64) error {
	if err := g.run(ctx, func(ctx context.Context) (string, error) {
		return g.commands.AddThinPoolMetadata(ctx, t.vgName, t.poolName, add)
	}); err != nil {
		return fmt.Errorf("grow the metadata by %d bytes: %w", add, err)
	}
	if err := g.refresh(ctx, t); err != nil {
		return err
	}
	if spareBehind(t) {
		g.setSpareFailed(t.key())
		t.spareFailed = true
		return fmt.Errorf("the metadata of %s/%s grew to %d bytes but LVM left its spare metadata volume at %d bytes", t.vgName, t.poolName, t.usage.MetadataBytes, t.usage.SpareBytes)
	}
	g.log.Info(fmt.Sprintf("grew the metadata of the thin pool %s/%s to %d bytes", t.vgName, t.poolName, t.usage.MetadataBytes))
	return nil
}

// resizeDevice makes t's loop device and PV take up the whole file.
func (g *Grower) resizeDevice(ctx context.Context, t *target) error {
	loopDev, err := utils.RunWithTimeout(ctx, stepTimeout, func(ctx context.Context) (string, error) {
		_, dev, err := g.commands.FindLoopDeviceByFile(ctx, t.filePath)
		return dev, err
	})
	if err != nil {
		return fmt.Errorf("find the loop device of %s: %w", t.filePath, err)
	}
	if loopDev == "" {
		return fmt.Errorf("%s is not attached to a loop device", t.filePath)
	}
	if err := g.run(ctx, func(ctx context.Context) (string, error) { return g.commands.SetLoopCapacity(ctx, loopDev) }); err != nil {
		return fmt.Errorf("losetup -c: %w", err)
	}
	if err := g.run(ctx, func(ctx context.Context) (string, error) { return g.commands.ResizePV(ctx, t.vgName, loopDev) }); err != nil {
		return fmt.Errorf("pvresize: %w", err)
	}
	return nil
}

// grow adds step bytes to the backing file and gives them to the pool: to its
// metadata first, if it needs any, then the rest to data. Called with the pool
// locked. Until the whole sequence has gone through the pool is not settled, so
// the next pass finishes it (converge) before anything else.
func (g *Grower) grow(ctx context.Context, t *target, step int64) error {
	from := t.fileBytes
	g.setSettled(t.key(), false)
	if err := g.run(ctx, func(ctx context.Context) (string, error) {
		return g.commands.AllocateFileRange(ctx, t.filePath, from, step)
	}); err != nil {
		return fmt.Errorf("allocate: %w", err)
	}
	if err := g.resizeDevice(ctx, t); err != nil {
		return err
	}
	g.setSettled(t.key(), true)
	if err := g.refresh(ctx, t); err != nil {
		return err
	}
	if add := metadataAdd(t); add > 0 {
		if err := g.extendMetadata(ctx, t, add); err != nil {
			// The free extents stay in the Volume Group: converge gives them to
			// the metadata on the next pass rather than to data.
			return err
		}
	}
	if err := g.run(ctx, func(ctx context.Context) (string, error) {
		return g.commands.ExtendThinPoolToFreeSpace(ctx, t.vgName, t.poolName)
	}); err != nil {
		return fmt.Errorf("lvextend: %w", err)
	}

	g.log.Info(fmt.Sprintf("grew %s by %d bytes to %d for the thin pool %s/%s of the LVMVolumeGroup %s",
		t.filePath, step, from+step, t.vgName, t.poolName, t.lvgName))
	return nil
}

func (g *Grower) run(ctx context.Context, f func(context.Context) (string, error)) error {
	cmd, err := utils.RunWithTimeout(ctx, stepTimeout, f)
	g.log.Debug(cmd)
	return err
}

// ownsVG reports whether the Volume Group the cache has under lvg's name is the
// one lvg owns: the UUID recorded in its status and the tag naming it. One taken
// back from the module (see utils.VGTakenBack) is not.
func ownsVG(lvg *v1alpha1.LVMVolumeGroup, vgs []internal.VGData) bool {
	if lvg.Status.VGUuid == "" {
		return false
	}
	for _, vg := range vgs {
		if vg.VGName == lvg.Spec.ActualVGNameOnTheNode && vg.VGUUID == lvg.Status.VGUuid &&
			utils.HasManagedTag(vg.VGTags) && utils.HasTag(vg.VGTags, internal.LVMVolumeGroupTag+"="+lvg.Name) {
			return true
		}
	}
	return false
}

// allocationLimitPercent parses a thin pool's allocationLimit ("150%"); the
// default is 150.
func allocationLimitPercent(limit string) int64 {
	v, err := strconv.ParseInt(strings.TrimSuffix(limit, "%"), 10, 64)
	if err != nil || v <= 0 {
		return 150
	}
	return v
}
