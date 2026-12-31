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

package scanner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/pilebones/go-udev/netlink"
	"k8s.io/utils/clock"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/throttler"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/udev"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/udev/crawler"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// PostDiscoverRegistrar is neutral to the module edition. Hooks are registered
// during startup and run only after the scanner refreshed the discovery cache.
type PostDiscoverRegistrar interface {
	AddPostDiscoverHook(func(context.Context) error) error
}

// Scanner runs the passes of the node: a scan of LVM into the cache, then a
// discovery pass. A pass runs after a block uevent, and also, without one,
// when the scan the last completed pass ran on is config.Config.RescanInterval
// (30 seconds) old: the state of LVM and the owners of the Volume Groups
// change without a block uevent. An inactive logical volume is removed
// without one, a Volume Group handed over to the module is owned once the
// discoverer has created its LVMVolumeGroup, after the scan that found it,
// and an activation that failed is tried again only by a later pass. A pass
// that fails is retried on the scan it failed on, and with a new scan once
// that one is RescanInterval old, so a discoverer or a post-discovery hook
// that keeps failing does not stop the scans either. The post-discovery hooks
// of a pass run within RescanInterval: a hook that does not return in time
// fails its pass like any other failure.
type Scanner interface {
	PostDiscoverRegistrar
	FirstDiscoveryCompleted() time.Time
	Run(ctx context.Context,
		log logger.Logger,
		cfg config.Config,
		sdsCache *cache.Cache,
		metrics *monitoring.Metrics,
		// discover is one discovery pass: every discoverer of the agent, in the
		// order they have to run in. The scanner decides when a pass happens, not
		// what is in one — see controller.DiscoverInOrder for the order and why it
		// is a contract.
		//
		// It is expected to be wrapped in controller.WithSingleRetryChain, which is
		// what honours a requeue the pass asks for. The scanner is one of two things
		// that run a pass — the BlockDeviceFilter reconciler is the other — so the
		// chain cannot belong to either of them without becoming two chains.
		discover func(context.Context) (controller.Result, error)) error
}

const defaultDebounce = time.Second

type scanner struct {
	unknownDevices map[string]string
	crawl          func(context.Context) ([]crawler.Device, error)
	debounce       time.Duration
	// hostMountInfo is the mountinfo both discovery paths take mount points
	// from: utils.ProcHostMountInfo, a fake one in tests.
	volumes *VolumeReporter
	// onForeignLoopEvent is called for every udev event dropped as a foreign
	// loop's; Run points it at the metric. Nil in tests that do not count.
	onForeignLoopEvent func()
	// hostMountInfo is the mountinfo both discovery paths take mount points
	// from: utils.ProcHostMountInfo, a fake one in tests.
	hostMountInfo  string
	commands       utils.Commands
	deviceMap      *udev.DeviceMap
	clock          clock.Clock
	mu             sync.RWMutex
	started        bool
	hooks          []func(context.Context) error
	firstCompleted time.Time
	// owners says which Volume Groups belong to this node's LVMVolumeGroups:
	// only those are activated when the scan finds inactive Logical Volumes.
	owners utils.VGOwnershipSource
	// hookDeadline, when set, replaces config.Config.RescanInterval as the
	// deadline of the post-discovery hooks of a pass (runDiscoveryPass). Only
	// tests set it: the deadline of a context runs on the real clock, not on
	// the fake one the loop of a test runs on.
	hookDeadline time.Duration
}

func NewScanner(commands utils.Commands, owners utils.VGOwnershipSource, volumes *VolumeReporter) Scanner {
	return &scanner{commands: commands, clock: clock.RealClock{}, hostMountInfo: utils.ProcHostMountInfo, owners: owners, volumes: volumes}
}

func (s *scanner) AddPostDiscoverHook(hook func(context.Context) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return errors.New("post-discovery hooks must be registered before the scanner starts")
	}
	if hook == nil {
		return errors.New("post-discovery hook is nil")
	}
	s.hooks = append(s.hooks, hook)
	return nil
}

func (s *scanner) FirstDiscoveryCompleted() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.firstCompleted
}

func (s *scanner) sealHooks() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.started = true
}

func (s *scanner) Run(
	ctx context.Context,
	log logger.Logger,
	cfg config.Config,
	sdsCache *cache.Cache,
	metrics *monitoring.Metrics,
	discover func(context.Context) (controller.Result, error),
) error {
	log = log.Named("scanner")

	log.Info("starts the work")

	if metrics != nil {
		s.onForeignLoopEvent = metrics.ForeignLoopUdevEventSkipped
	}

	t := throttler.New(cfg.ThrottleInterval)

	if cfg.Features.NetlinkBlockDeviceDiscovery {
		s.deviceMap = udev.NewDeviceMap(udev.DefaultRunUdevDataPath)
		s.crawl = func(ctx context.Context) ([]crawler.Device, error) {
			return crawler.BlockDevices(ctx, udev.SysClassBlockPath)
		}
	}

	fill := func() error {
		return s.fillTheCache(ctx, log, sdsCache, cfg, metrics)
	}

	return s.listen(ctx, log, cfg, t, monitorBlockDevices, fill, discover)
}

// Each monitor compiles its matcher in place.
func blockMatcher() netlink.Matcher {
	return &netlink.RuleDefinitions{Rules: []netlink.RuleDefinition{{Env: map[string]string{"SUBSYSTEM": "block"}}}}
}

func monitorBlockDevices(ctx context.Context) (<-chan netlink.UEvent, <-chan error, error) {
	conn := new(netlink.UEventConn)
	if err := conn.Connect(netlink.UdevEvent); err != nil {
		return nil, nil, fmt.Errorf("connect to netlink: %w", err)
	}
	events := make(chan netlink.UEvent)
	errs := make(chan error)
	go func() {
		defer func() { _ = conn.Close() }()
		conn.MonitorWithContext(ctx, events, errs, blockMatcher())
	}()
	return events, errs, nil
}

func (s *scanner) listen(
	ctx context.Context,
	log logger.Logger,
	cfg config.Config,
	t throttler.Throttler,
	monitor func(context.Context) (<-chan netlink.UEvent, <-chan error, error),
	fill func() error,
	discover func(context.Context) (controller.Result, error),
) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var eventChan <-chan netlink.UEvent
	var errChan <-chan error
	var stop context.CancelFunc
	connect := func() error {
		if stop != nil {
			stop()
		}
		var monitorCtx context.Context
		monitorCtx, stop = context.WithCancel(ctx)
		var err error
		eventChan, errChan, err = monitor(monitorCtx)
		return err
	}
	if err := connect(); err != nil {
		return err
	}
	log.Info("start to listen to events")

	if s.volumes != nil {
		reportCtx, cancel := context.WithCancel(ctx)
		var worker sync.WaitGroup
		worker.Go(func() { s.volumes.run(reportCtx, log, cfg.CmdDeadlineDuration) })
		defer func() {
			cancel()
			worker.Wait()
		}()
	}
	// duration debounces a burst of udev events: every event pushes the fill back
	// by a second so the cache is built once the burst settles.
	duration := s.debounce
	if duration <= 0 {
		duration = defaultDebounce
	}
	rescanInterval := cfg.RescanInterval
	if rescanInterval <= 0 {
		rescanInterval = config.DefaultRescanInterval
	}
	s.sealHooks()
	retryCap := cfg.VolumeGroupScanInterval
	if s.clock == nil {
		s.clock = clock.RealClock{}
	}
	debounce := duration
	hookDeadline := rescanInterval
	if s.hookDeadline > 0 {
		hookDeadline = s.hookDeadline
	}
	timer := s.clock.NewTimer(debounce)
	defer timer.Stop()
	// A pass that fails is retried after retry, which doubles with every
	// failure up to retryCap and returns to the debounce once a pass
	// completes: a failure that persists does not run every second.
	retry := debounce
	// filled is a cache fill no discovery pass has completed on yet, started
	// at filledAt. The retry of a failed discovery or hook reuses it instead
	// of scanning LVM again, but not once it is rescanInterval old: a hook
	// that keeps failing must not keep the cache from the state LVM reaches
	// without a block uevent, which a node where every pass completes scans
	// at that period. A udev event, or a reconnect that may have missed some,
	// asks for a new scan.
	filled := false
	var filledAt time.Time
	// untilRescan is what is left until the fill at filledAt turns
	// rescanInterval old, however little, or the debounce when the fill is
	// that old already, the pass on it having run that long itself.
	untilRescan := func() time.Duration {
		if left := rescanInterval - s.clock.Since(filledAt); left > 0 {
			return left
		}
		return debounce
	}
	fail := func(what string, err error) {
		wait := retry
		if filled {
			// The retry that scans LVM again is not put off by the pause:
			// it comes when the fill turns rescanInterval old.
			wait = min(wait, untilRescan())
		}
		log.Error(fmt.Sprintf("unable to %s; retrying in %s", what, wait), logger.Err(err))
		timer.Reset(wait)
		retry = min(2*retry, max(retryCap, debounce))
	}
	// pass reports whether it completed; a pass that fails has already set
	// the timer to its retry.
	pass := func() bool {
		if filled && s.clock.Since(filledAt) >= rescanInterval {
			filled = false
		}
		if !filled {
			filledAt = s.clock.Now()
			if err := fill(); err != nil {
				fail("fill the discovery cache", err)
				return false
			}
			filled = true
		}
		if err := s.runDiscoveryPass(ctx, log, hookDeadline, discover); err != nil {
			fail("complete discovery and its post-discovery hooks", err)
			return false
		}
		filled = false
		retry = debounce
		return true
	}
	var refresh <-chan time.Time
	var retryInitial <-chan time.Time
	backoff := time.Second
	var walks deviceCrawls
	initial := cfg.Features.NetlinkBlockDeviceDiscovery
	if initial {
		// A partial map would make discovery delete existing BlockDevices.
		// Keep draining events, but arm neither fill timer until a walk succeeds.
		timer.Stop()

		// Independent of rescan: events on another disk can postpone that
		// timer indefinitely.
		ticker := time.NewTicker(deviceCrawlInterval)
		defer ticker.Stop()
		refresh = ticker.C
		walks.start(ctx, s, 0)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-retryInitial:
			retryInitial = nil
			walks.start(ctx, s, 0)
		case <-refresh:
			if initial {
				continue
			}
			if walks.done == nil {
				walks.start(ctx, s, cfg.CmdDeadlineDuration)
			} else {
				log.Warn("previous device crawl is still running; skipping the periodic crawl")
			}
		case result := <-walks.done:
			walks.done = nil
			if initial {
				retry := walks.retry
				walks.retry = false
				if result.err != nil {
					log.Error(fmt.Sprintf("initial device crawl failed; retrying in %s", backoff), logger.Err(result.err))
					retryInitial = time.After(backoff)
					backoff = min(2*backoff, 30*time.Second)
					continue
				}
				if retry {
					// The monitor lost events during the initial walk.
					walks.start(ctx, s, 0)
					continue
				}
				initial = false
				log.Info(fmt.Sprintf("initial crawl found %d block devices", s.deviceMap.Len()))
				filled = false
				timer.Reset(duration)
				continue
			}
			if result.err != nil {
				log.Error("device crawl failed; keeping the previous device map", logger.Err(result.err))
			}
			if result.changed {
				filled = false
				timer.Reset(duration)
			}
			if walks.retry {
				walks.retry = false
				walks.start(ctx, s, cfg.CmdDeadlineDuration)
			}
		case device, open := <-eventChan:
			if !open {
				if ctx.Err() != nil {
					return nil
				}
				err := errors.New("EventChan has been closed when monitor udev event")
				log.Error("unable to read from the event channel", logger.Err(err))
				return err
			}

			// A loop device the agent did not attach — on a node with containerd's
			// erofs snapshotter, one per image layer, thousands of them churning
			// with every container start — cannot change what a pass produces, so
			// its event neither re-arms the debounce nor starts one. See
			// utils.IsForeignLoopEvent for what counts as the agent's own.
			foreignLoop := utils.IsForeignLoopEvent(device.Action.String(), device.Env)

			if cfg.Features.NetlinkBlockDeviceDiscovery {
				// Every event, foreign loops included: the map mirrors the crawl,
				// and which of its devices matter is decided where it is read.
				if err := s.deviceMap.HandleEvent(device.Action, device.Env); err != nil {
					log.Error(fmt.Sprintf("handle event error: %s", device.String()), logger.Err(err))
				}
				msg := fmt.Sprintf("udev event action=%s devname=%s", device.Action.String(), device.Env["DEVNAME"])
				if foreignLoop {
					log.Debug(msg)
				} else {
					log.Info(msg)
				}
			}

			if foreignLoop {
				log.Trace(fmt.Sprintf("skipping the event of a loop device this agent does not own: %s", device.String()))
				if s.onForeignLoopEvent != nil {
					s.onForeignLoopEvent()
				}
				continue
			}

			if initial {
				continue
			}
			timer.Reset(duration)
			log.Debug(fmt.Sprintf("event triggered for device: %s", device.Env["DEVNAME"]))
			log.Trace(fmt.Sprintf("device from the event: %s", device.String()))

			filled = false
			t.Do(func() { pass() })
		case monitorErr, open := <-errChan:
			if ctx.Err() != nil {
				return nil
			}
			if !open {
				return errors.New("udev monitor error channel closed unexpectedly")
			}
			log.Error("Monitor udev event error", logger.Err(monitorErr))
			// go-udev closes its queue on a read error but keeps reading
			// after a parse error. Neither queue nor socket can be reused.
			if err := connect(); err != nil {
				return err
			}
			if cfg.Features.NetlinkBlockDeviceDiscovery && retryInitial == nil {
				if walks.done == nil {
					walks.start(ctx, s, cfg.CmdDeadlineDuration)
				} else {
					walks.retry = true
				}
			}
			if !initial {
				filled = false
				timer.Reset(duration)
			}

		case <-timer.C():
			// The node stays quiet after a pass that completes: the next one
			// scans LVM again when the fill the pass completed on turns
			// rescanInterval old, unless a uevent brings it sooner. That fill
			// can be older than the pass: a retry reuses the fill of the pass
			// that failed, and a discovery takes its time. Waiting the whole
			// rescanInterval after the pass would leave the cache older than
			// that by the age of the fill when the pass completed. A pass on a
			// uevent leaves the timer at the debounce the uevent set.
			//
			// The first discovery is followed by one early scan instead: the
			// fill it completed on was read before it, and readiness counts
			// only figures from a scan that started after it (the Started of
			// a measurement pass), which a quiet node would otherwise have
			// only after a whole rescanInterval. The early scan comes no later
			// than the one the fill turning rescanInterval old would bring.
			first := s.FirstDiscoveryCompleted().IsZero()
			if pass() {
				wait := untilRescan()
				if first {
					wait = min(wait, defaultDebounce)
				}
				log.Debug(fmt.Sprintf("the next pass without a block uevent in %s", wait))
				timer.Reset(wait)
			}
		}
	}
}

func (s *scanner) runDiscoveryPass(
	ctx context.Context,
	log logger.Logger,
	hookDeadline time.Duration,
	discover func(context.Context) (controller.Result, error),
) error {
	log.Info("run the discovery pass")

	// The requeue a discoverer asks for is not handled here and does not come back
	// in the Result either. It belongs to controller.WithSingleRetryChain, which
	// wraps this pass in main: the scanner is not the only caller that runs one, and
	// a retry chain per caller is what lvg.maxUnnamedPVPasses cannot survive.
	if _, err := discover(ctx); err != nil {
		log.Error("an error occurred while running the discovery pass", logger.Err(err))
		return err
	}

	// The hooks run within one deadline for all of them, hookDeadline: the
	// loop waits for them, and while it does it handles no uevent and runs no
	// pass of a quiet node. A hook that misses the deadline fails the pass,
	// which is retried as any failed pass: a write to an API server that does
	// not answer does not stop the scans. The hook of snapshot presence
	// writes a status only when it changes, so one cut short goes on from
	// what its earlier attempts wrote.
	hookCtx, cancel := context.WithTimeout(ctx, hookDeadline)
	defer cancel()
	for _, hook := range s.hooks {
		if err := hook(hookCtx); err != nil {
			return fmt.Errorf("post-discovery hook failed: %w", err)
		}
	}
	s.mu.Lock()
	if s.firstCompleted.IsZero() {
		s.firstCompleted = s.clock.Now()
	}
	s.mu.Unlock()

	log.Info("the discovery pass and its post-discovery hooks successfully completed")

	return nil
}

func (s *scanner) fillTheCache(ctx context.Context, log logger.Logger, cache *cache.Cache, cfg config.Config, metrics *monitoring.Metrics) error {
	// Before any LVM command, because it decides what they are allowed to see:
	// internal.LVMGlobalFilter rejects /dev/loop* — a loop device on a hypervisor
	// is a virtual machine's disk — and this is what exempts the ones the agent
	// attached itself. In-process bookkeeping covers the loops this incarnation
	// created; the full reconcile here is what covers the rest, chiefly the loops
	// that survived a restart of the agent.
	//
	// A failure is logged and not returned: it leaves the previously known set in
	// place, which is the conservative direction. Returning would abort the whole
	// cache fill over losetup, taking down block-device-backed Volume Groups that
	// have nothing to do with loop devices.
	if err := utils.RefreshOwnedLoops(ctx, log, s.commands, cfg.CmdDeadlineDuration); err != nil {
		log.Warn(fmt.Sprintf("%v", err))
	}

	// Also before any LVM command, for the same reason: the filter every command
	// below carries rejects the devices this cluster has published to workloads as
	// block volumes, and a pass should run under a set as fresh as itself rather
	// than one up to publishedDevicesTTL old. A block volume published a moment
	// ago is a guest's disk, and the LVM inside it must not be read even once if
	// that can be helped. Cheap: a walk over kubelet's tree, no host command.
	published, publishedDirPresent := utils.RefreshPublishedDevices(log)
	metrics.SetPublishedBlockDevices(published.Len(), publishedDirPresent)

	// And the multipath maps that cannot be read, for the strongest reason of the
	// three: a map that lost its last path since the cache was filled is the one
	// device this pass must not open, because the open does not fail, it blocks,
	// and the blocked scan then holds every map it reached before. The window
	// the TTL left was the whole interval between passes; what remains is the
	// moment between this scan and the first lvm command below.
	//
	// The gauge of these maps follows every rebuild of the set, this one, the
	// periodic one and the one a stale cache starts, and is set under the lock
	// of the set by the observer installed for it
	// (utils.SetUnreadableMultipathMapsObserver). The pass does not set it: a
	// count it read here could be overwritten by a rebuild between the read and
	// the write, and the gauge would hold the older count until the next one.
	utils.RefreshUnreadableMultipathDevices(log)

	// A scan abandoned at its deadline on an earlier pass may still be running;
	// this pass will not start another of that kind, and the gauge is how the
	for _, command := range utils.LVMChangeCommands {
		metrics.SetLVMChangeOutstanding(command, utils.ChangeOutstanding(command))
	}

	// the scan operations order is very important as it guarantees the consistent and reliable data from the node
	//
	// The cache keeps, of each Volume Group, the later of what a scan read and
	// what a readback after a command read (cache.Cache.StoreVGsReadAt), so
	// the lists are stored with when they were read: before the command that
	// read them started. The times come from the clock of the scanner, the one
	// the measurement passes and readiness count the age of the figures by:
	// the Started of a pass is when the lvs it reads started.
	realClock := clock.RealClock{}
	now := time.Now()
	lvsReadAt := s.clock.Now()
	started := now
	var reportLog []string
	scanCtx := utils.WithReportLog(ctx, func(line string) { reportLog = append(reportLog, line) })
	lvs, lvsErr, err := s.scanLVs(scanCtx, log, cfg)
	log.Trace(fmt.Sprintf("LVS command runs for: %s", realClock.Since(now).String()))
	if err != nil {
		countAbandonedScan(metrics, "lvs", err)
		return err
	}

	now = time.Now()
	vgsReadAt := s.clock.Now()
	vgs, vgsErr, err := s.scanVGs(scanCtx, log, cfg)
	log.Trace(fmt.Sprintf("VGS command runs for: %s", realClock.Since(now).String()))
	if err != nil {
		countAbandonedScan(metrics, "vgs", err)
		return err
	}

	now = time.Now()
	pvs, pvsErr, err := s.scanPVs(scanCtx, log, cfg)
	log.Trace(fmt.Sprintf("PVS command runs for: %s", realClock.Since(now).String()))
	if err != nil {
		countAbandonedScan(metrics, "pvs", err)
		return err
	}

	// VGs were listed before PVs, so a VG created in between — including one this
	// agent has just created for a spec.fileDevices LVMVolumeGroup — is missing
	// from vgs while its PV is already here. Re-list VGs once when a PV points at
	// a VG we do not have: without it the cache stores a PV whose VG is unknown,
	// FindVG returns nil, and the reconciler re-runs create on an existing VG.
	if missingVGs := utils.PVsReferenceUnknownVG(vgs, pvs); missingVGs {
		log.Info("a PV references a VG absent from the VG list, re-scanning VGs")
		now = time.Now()
		vgsReadAt = s.clock.Now()
		vgs, vgsErr, err = s.scanVGs(scanCtx, log, cfg)
		log.Trace(fmt.Sprintf("VGS re-scan for late VG runs for: %s", realClock.Since(now).String()))
		if err != nil {
			return err
		}
	}

	// The PV count before any filter of this pass. The pruning of VGs and LVs at
	// the end is keyed on it: EnsureVGActivation re-lists VGs and LVs raw after it
	// activates something, so the prune has to fire whenever ANY PV was dropped,
	// not only when the filters below the activation dropped one.
	rawPVCount := len(pvs)

	// Second line behind lvm's own filter, which already rejects these devices
	// (see utils.PublishedDevices): it catches a PV read in the window between the
	// device being published and the filter learning of it. Before activation,
	// because a guest Volume Group that reaches EnsureVGActivation gets a
	// `vgchange -ay` on the host — see dropPublishedPVs.
	pvs, vgs, lvs = dropPublishedPVs(log, pvs, vgs, lvs, published)

	now = time.Now()
	var devices []internal.Device
	var devErr bytes.Buffer
	var scanDevErr error
	if cfg.Features.NetlinkBlockDeviceDiscovery {
		devices, devErr, scanDevErr = s.scanDevicesNetlink(log)
		log.Trace(fmt.Sprintf("device scan runs for: %s", realClock.Since(now).String()))
	} else {
		devices, devErr, scanDevErr = s.scanDevices(ctx, log, cfg)
		log.Trace(fmt.Sprintf("LSBLK command runs for: %s", realClock.Since(now).String()))
	}

	if scanDevErr != nil {
		return scanDevErr
	}

	// Work out once, for this scan, which Volume Groups are the module's own. Both
	// consumers below need the same answer, and the classification costs host
	// commands only for Volume Groups that live entirely on loop devices — none, on
	// a node that does not use spec.fileDevices.
	//
	// It has to happen before EnsureVGActivation, not after: that call issues
	// `vgchange -ay`, and until spec.fileDevices removed `loop` from
	// LVMGlobalFilter it could not see a loop-backed Volume Group at all. Handing
	// it the raw scan means an image of a former node disk — attached with
	// `losetup` for a restore, or backing a nested cluster — gets activated on the
	// host, once per udev burst, because it carries the managed tag.
	loopVerdicts := utils.ClassifyLoopVGs(ctx, log, s.commands, cfg.CmdDeadlineDuration, vgs, pvs)

	if utils.EnsureVGActivation(ctx, log, s.commands, metrics, vgs, lvs, loopVerdicts, s.owners, cfg.CmdDeadlineDuration) {
		log.Info("re-scanning LVs and VGs after activation attempt")
		now = time.Now()
		lvsReadAt = s.clock.Now()
		lvs, lvsErr, err = s.scanLVs(scanCtx, log, cfg)
		log.Trace(fmt.Sprintf("LVS re-scan runs for: %s", realClock.Since(now).String()))
		if err != nil {
			return err
		}
		now = time.Now()
		vgsReadAt = s.clock.Now()
		vgs, vgsErr, err = s.scanVGs(scanCtx, log, cfg)
		log.Trace(fmt.Sprintf("VGS re-scan runs for: %s", realClock.Since(now).String()))
		if err != nil {
			return err
		}
	}

	log.Debug("successfully scanned entities. Starts to fill the cache")

	// The lvm bundled in /var/lib/deckhouse/sds/bin is built without udev
	// integration and so reports PVs found on any block device it sees in
	// /dev, including Ceph RBD/DRBD/NBD images that happen to carry LVM
	// signatures from nested LVM (see ADR / PR description). Filter those out
	// before feeding the cache so that the LVG/BD reconcile logic never sees
	// duplicate VG names produced by foreign storage layers.
	//
	// FilterForeignPVs does NOT reject loop devices: the agent manages
	// file-backed loop devices as LVM PVs (spec.fileDevices). PVs of a
	// loop-backed VG the agent does not own are dropped just below by
	// FilterForeignLoopPVs so a guest VM's nested-LVM loop VG cannot collide by
	// name with a managed VG. Ownership is the backing file's name, not the LVM
	// tag — see utils.ClassifyLoopVGs.
	//
	// cfg.CmdDeadlineDuration bounds every per-PV nsenter+readlink call:
	// a hung resolver on a single foreign device cannot block the entire
	// scan loop. This is the same per-command timeout contract every
	// other lvm invocation in this function obeys (see PR #290).
	beforeForeignPV := len(pvs)
	pvs = utils.FilterForeignPVs(ctx, log, nil, pvs, cfg.CmdDeadlineDuration)
	if dropped := beforeForeignPV - len(pvs); dropped > 0 {
		log.Info(fmt.Sprintf("dropped %d foreign PV(s) backed by rbd/drbd/nbd devices", dropped))
	}

	// Also drop PVs of foreign, purely loop-backed VGs (nested LVM inside a
	// guest VM's file-backed disk attached via losetup, an image of another
	// node's disk mounted for a restore). Loop PVs are not rejected by
	// FilterForeignPVs because the agent manages its own file-backed loop
	// devices, but a foreign loop VG that shares a name with a managed VG would
	// otherwise be detected as a duplicate by findDuplicateVGNames and take the
	// managed LVMVolumeGroup offline.
	//
	// The verdicts were computed above, before activation: a VG that appeared in
	// the post-activation re-scan carries no verdict and is kept, which is the
	// safe direction — a VG of ours must never be dropped for want of an answer.
	beforeLoopPV := len(pvs)
	pvs = utils.FilterForeignLoopPVs(log, pvs, loopVerdicts)
	if dropped := beforeLoopPV - len(pvs); dropped > 0 {
		log.Info(fmt.Sprintf("dropped %d PV(s) of unmanaged loop-backed VG(s)", dropped))
	}

	vgs, lvs = pruneToPresentPVs(log, pvs, vgs, lvs, rawPVCount)

	cache.StoreDeviceScan(devices, devErr, len(s.unknownDevices) > 0)
	cache.StorePVs(pvs, pvsErr)
	cache.StoreVGsReadAt(vgs, vgsErr, vgsReadAt)

	// Publish LV identities before storing the scan wakes the measurement pass.
	managedVGs := cache.GetManagedVGs()
	if errs := metrics.UpdateLVMMetrics(vgs, lvs, managedVGs); len(errs) > 0 {
		for _, err := range errs {
			log.Warn(fmt.Sprintf("metrics update error: %v", err))
		}
	}
	cache.StoreLVsReadAt(lvs, lvsErr, lvsReadAt)
	utils.ConfirmLVMRead(started)
	log.Debug("successfully filled the cache")
	cache.PrintTheCache(log)

	if s.volumes != nil {
		scan := s.volumes.newScan(vgs, lvs)
		scan.pvs = pvs
		scan.reportLog = reportLog
		scan.diagnostics = []bytes.Buffer{lvsErr, vgsErr, pvsErr}
		s.volumes.submit(scan)
	}

	return nil
}

func (s *scanner) scanDevices(ctx context.Context, log logger.Logger, cfg config.Config) ([]internal.Device, bytes.Buffer, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.CmdDeadlineDuration)
	defer cancel()
	devices, cmdStr, stdErr, err := s.commands.GetBlockDevices(ctx)
	if err != nil {
		log.Error(fmt.Sprintf("unable to scan the devices, cmd: %s", cmdStr), logger.Err(err))
		return nil, stdErr, err
	}

	// lsblk sees the agent container's mounts, not the host's.
	mounts, err := utils.ParseMountInfo(s.hostMountInfo)
	if err != nil {
		return nil, stdErr, fmt.Errorf("[scanDevices] failed to parse mountinfo: %w", err)
	}
	if err := utils.ApplyHostMountPoints(devices, mounts); err != nil {
		return nil, stdErr, fmt.Errorf("[scanDevices] %w", err)
	}
	return devices, stdErr, nil
}

func (s *scanner) scanDevicesNetlink(log logger.Logger) ([]internal.Device, bytes.Buffer, error) {
	var stderr bytes.Buffer
	mounts, err := utils.ParseMountInfo(s.hostMountInfo)
	if err != nil {
		return []internal.Device{}, stderr, fmt.Errorf("[scanDevicesNetlink] failed to parse mountinfo: %v", err)
	}
	devices, errs, unknown := s.deviceMap.Snapshot(mounts)
	for key, reason := range unknown {
		if s.unknownDevices[key] != reason {
			log.Warn(fmt.Sprintf("cannot read block device %s; deferring removal of absent BlockDevices on this node", reason))
		}
	}
	s.unknownDevices = unknown
	for _, e := range errs {
		stderr.WriteString(e.Error() + "\n")
	}
	return devices, stderr, nil
}

// countAbandonedScan counts the scan when its error says the deadline passed:
// that is the one failure after which the process is still there (see
// utils.SetAbandonedScanObserver), as opposed to a scan that ran and reported.
// The gauge of a running abandoned scan is not set here: the executor sets it
// at the moment the wait ends, and clears it when the process exits, which may
// be before this line runs.
func countAbandonedScan(metrics *monitoring.Metrics, command string, err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		metrics.LVMScanAbandoned(command)
	}
}

func (s *scanner) scanPVs(ctx context.Context, log logger.Logger, cfg config.Config) ([]internal.PVData, bytes.Buffer, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.CmdDeadlineDuration)
	defer cancel()
	pvs, cmdStr, stdErr, err := s.commands.GetAllPVs(ctx)
	if err != nil {
		log.Error(fmt.Sprintf("unable to scan the PVs, cmd: %s", cmdStr), logger.Err(err))
		return nil, stdErr, err
	}

	return pvs, stdErr, nil
}

func (s *scanner) scanVGs(ctx context.Context, log logger.Logger, cfg config.Config) ([]internal.VGData, bytes.Buffer, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.CmdDeadlineDuration)
	defer cancel()
	vgs, cmdStr, stdErr, err := s.commands.GetAllVGs(ctx)
	if err != nil {
		log.Error(fmt.Sprintf("unable to scan the VGs, cmd: %s", cmdStr), logger.Err(err))
		return nil, stdErr, err
	}

	return vgs, stdErr, nil
}

func (s *scanner) scanLVs(ctx context.Context, log logger.Logger, cfg config.Config) ([]internal.LVData, bytes.Buffer, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.CmdDeadlineDuration)
	defer cancel()
	lvs, cmdStr, stdErr, err := s.commands.GetAllLVs(ctx)
	if err != nil {
		log.Error(fmt.Sprintf("unable to scan LVs, cmd: %s", cmdStr), logger.Err(err))
		return nil, stdErr, err
	}

	return lvs, stdErr, nil
}
