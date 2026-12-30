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

	"github.com/pilebones/go-udev/crawler"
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
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type Scanner interface {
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
	commands  utils.Commands
	deviceMap *udev.DeviceMap
	debounce  time.Duration
	// hostMountInfo is the mountinfo both discovery paths take mount points
	// from: utils.ProcHostMountInfo, a fake one in tests.
	hostMountInfo string
	owners        utils.VGOwnershipSource
	volumes       *VolumeReporter
	// onForeignLoopEvent is called for every udev event dropped as a foreign
	// loop's; Run points it at the metric. Nil in tests that do not count.
	onForeignLoopEvent func()
}

func NewScanner(commands utils.Commands, owners utils.VGOwnershipSource, volumes *VolumeReporter) Scanner {
	return &scanner{commands: commands, hostMountInfo: utils.ProcHostMountInfo, owners: owners, volumes: volumes}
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

	conn := new(netlink.UEventConn)
	if err := conn.Connect(netlink.UdevEvent); err != nil {
		log.Error("Failed to connect to Netlink", logger.Err(err))
		return err
	}
	log.Debug("system socket connection succeeded")

	errChan := make(chan error)
	eventChan := make(chan netlink.UEvent)
	matcher := &netlink.RuleDefinitions{
		Rules: []netlink.RuleDefinition{
			{
				Env: map[string]string{
					"SUBSYSTEM": "block",
				},
			},
		},
	}
	if cfg.Features.NetlinkBlockDeviceDiscovery {
		s.deviceMap = udev.NewDeviceMap(udev.DefaultRunUdevDataPath)

		crawlerDevs, crawlErr := s.collectCrawlerDevices(ctx, matcher)
		if crawlErr != nil {
			log.Error("Failed to collect crawler devices", logger.Err(crawlErr))
		} else {
			fillErr := s.deviceMap.FillFromCrawler(ctx, crawlerDevs)
			if fillErr != nil {
				log.Error("Failed to fill device map", logger.Err(fillErr))
			}
		}

		log.Info(fmt.Sprintf("initial crawl found %d block devices", s.deviceMap.Len()))
	}

	quit := conn.Monitor(eventChan, errChan, matcher)

	log.Info("start to listen to events")

	remonitor := func() chan struct{} {
		q := conn.Monitor(eventChan, errChan, matcher)
		if cfg.Features.NetlinkBlockDeviceDiscovery {
			devs, crErr := s.collectCrawlerDevices(ctx, matcher)
			if crErr != nil {
				log.Error("unable to collect crawler devices", logger.Err(crErr))
			} else {
				fillErr := s.deviceMap.FillFromCrawler(ctx, devs)
				if fillErr != nil {
					log.Error("Failed to fill device map", logger.Err(fillErr))
				}
			}
			log.Info(fmt.Sprintf("re-crawl found %d block devices", s.deviceMap.Len()))
		}
		return q
	}

	fill := func() error {
		return s.fillTheCache(ctx, log, sdsCache, cfg, metrics)
	}

	return s.listen(ctx, log, cfg, t, eventChan, errChan, quit, remonitor, fill, discover)
}

func (s *scanner) listen(
	ctx context.Context,
	log logger.Logger,
	cfg config.Config,
	t throttler.Throttler,
	eventChan chan netlink.UEvent,
	errChan <-chan error,
	quit chan struct{},
	remonitor func() chan struct{},
	fill func() error,
	discover func(context.Context) (controller.Result, error),
) error {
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
	timer := time.NewTimer(duration)
	defer timer.Stop()

	rescanInterval := cfg.RescanInterval
	if rescanInterval <= 0 {
		rescanInterval = config.DefaultRescanInterval
	}
	rescan := time.NewTimer(rescanInterval)
	defer rescan.Stop()

	for {
		select {
		case device, open := <-eventChan:
			if !open {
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

			timer.Reset(duration)
			log.Debug(fmt.Sprintf("event triggered for device: %s", device.Env["DEVNAME"]))
			log.Trace(fmt.Sprintf("device from the event: %s", device.String()))

			t.Do(func() {
				log := log

				rescan.Reset(rescanInterval)
				log.Info("start to fill the cache")
				err := fill()
				if err != nil {
					log.Error("unable to fill the cache. Retry", logger.Err(err))
					go func() {
						eventChan <- device
					}()
					return
				}
				log.Info("successfully filled the cache")

				err = s.runDiscoveryPass(ctx, log, discover)
				if err != nil {
					log.Error("unable to run controllers reconciliations", logger.Err(err))
				}

				log.Info("successfully ran the controllers reconcile funcs")
			})

		case err := <-errChan:
			log.Error("Monitor udev event error", logger.Err(err))
			quit = remonitor()
			timer.Reset(duration)
			continue

		case <-quit:
			err := errors.New("receive quit signal when monitor udev event")
			log.Error("unable to read from the event channel", logger.Err(err))
			return err

		case <-timer.C:
			rescan.Reset(rescanInterval)
			log.Info("events ran out. Start to fill the cache")
			err := fill()
			if err != nil {
				log.Error("unable to fill the cache after all events passed. Retry", logger.Err(err))
				timer.Reset(duration)
				continue
			}

			log.Info("successfully filled the cache after all events passed")

			err = s.runDiscoveryPass(ctx, log, discover)
			if err != nil {
				log.Error("unable to run controllers reconciliations", logger.Err(err))
			}

			log.Info("successfully ran the controllers reconcile funcs")

		case <-rescan.C:
			rescan.Reset(rescanInterval)
			log.Debug(fmt.Sprintf("no events for %s. Start to re-scan the node", rescanInterval.String()))
			if err := fill(); err != nil {
				log.Error("unable to fill the cache on the periodic re-scan", logger.Err(err))
				continue
			}

			if err := s.runDiscoveryPass(ctx, log, discover); err != nil {
				log.Error("unable to run controllers reconciliations", logger.Err(err))
			}
		}
	}
}

func (s *scanner) runDiscoveryPass(
	ctx context.Context,
	log logger.Logger,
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

	log.Info("the discovery pass successfully reconciled")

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
	unreadable := utils.RefreshUnreadableMultipathDevices(log)
	metrics.SetUnreadableMultipathMaps(utils.CountUnreadableMultipathMaps(unreadable))

	// A scan abandoned at its deadline on an earlier pass may still be running;
	// this pass will not start another of that kind, and the gauge is how the
	// operator learns which process on the node to look for.
	for _, command := range []string{"pvs", "vgs", "lvs"} {
		metrics.SetLVMScanOutstanding(command, utils.ScanOutstanding(command))
	}
	for _, command := range utils.LVMChangeCommands {
		metrics.SetLVMChangeOutstanding(command, utils.ChangeOutstanding(command))
	}

	// the scan operations order is very important as it guarantees the consistent and reliable data from the node
	realClock := clock.RealClock{}
	now := time.Now()
	started := now
	lvs, lvsErr, err := s.scanLVs(ctx, log, cfg)
	log.Trace(fmt.Sprintf("LVS command runs for: %s", realClock.Since(now).String()))
	if err != nil {
		countAbandonedScan(metrics, "lvs", err)
		return err
	}

	now = time.Now()
	vgs, vgsErr, err := s.scanVGs(ctx, log, cfg)
	log.Trace(fmt.Sprintf("VGS command runs for: %s", realClock.Since(now).String()))
	if err != nil {
		countAbandonedScan(metrics, "vgs", err)
		return err
	}

	now = time.Now()
	pvs, pvsErr, err := s.scanPVs(ctx, log, cfg)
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
		vgs, vgsErr, err = s.scanVGs(ctx, log, cfg)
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
		devices, devErr, scanDevErr = s.scanDevicesNetlink()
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
		lvs, lvsErr, err = s.scanLVs(ctx, log, cfg)
		log.Trace(fmt.Sprintf("LVS re-scan runs for: %s", realClock.Since(now).String()))
		if err != nil {
			return err
		}
		now = time.Now()
		vgs, vgsErr, err = s.scanVGs(ctx, log, cfg)
		log.Trace(fmt.Sprintf("VGS re-scan runs for: %s", realClock.Since(now).String()))
		if err != nil {
			return err
		}
	}

	log.Debug("successfully scanned entities. Starts to fill the cache")

	// lvm.static bundled in /var/lib/deckhouse/sds/bin is built without udev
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
	// other lvm.static invocation in this function obeys (see PR #290).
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

	cache.StoreDevices(devices, devErr)
	cache.StorePVs(pvs, pvsErr)
	cache.StoreVGs(vgs, vgsErr)
	cache.StoreLVs(lvs, lvsErr)
	utils.ConfirmLVMRead(started)
	log.Debug("successfully filled the cache")
	cache.PrintTheCache(log)

	// Update LVM metrics only for VGs managed by LVMVolumeGroup resources
	managedVGs := cache.GetManagedVGs()
	if errs := metrics.UpdateLVMMetrics(vgs, lvs, managedVGs); len(errs) > 0 {
		for _, err := range errs {
			log.Warn(fmt.Sprintf("metrics update error: %v", err))
		}
	}

	if s.volumes != nil {
		scan := s.volumes.newScan(vgs, lvs)
		scan.pvs = pvs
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

func (s *scanner) scanDevicesNetlink() ([]internal.Device, bytes.Buffer, error) {
	var stderr bytes.Buffer
	mounts, err := utils.ParseMountInfo(s.hostMountInfo)
	if err != nil {
		return []internal.Device{}, stderr, fmt.Errorf("[scanDevicesNetlink] failed to parse mountinfo: %v", err)
	}
	devices, errs := s.deviceMap.Snapshot(mounts)
	for _, e := range errs {
		stderr.WriteString(e.Error() + "\n")
	}
	return devices, stderr, nil
}

// countAbandonedScan counts the scan when its error says the deadline passed:
// that is the one failure after which the process is still there (see
// utils.ScanOutstanding), as opposed to a scan that ran and reported.
func countAbandonedScan(metrics *monitoring.Metrics, command string, err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		metrics.LVMScanAbandoned(command)
		metrics.SetLVMScanOutstanding(command, true)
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

func (s *scanner) collectCrawlerDevices(ctx context.Context, matcher netlink.Matcher) ([]crawler.Device, error) {
	queue := make(chan crawler.Device)
	// The crawler reports a wrong matcher without looking at the quit channel, so
	// that one error needs a place to go when nobody reads errs any more.
	errs := make(chan error, 1)
	quit := crawler.ExistingDevices(queue, errs, matcher)
	defer close(quit)

	result := make([]crawler.Device, 0)
	var crawlErr error

	for queue != nil {
		select {
		case <-ctx.Done():
			if crawlErr != nil {
				return result, errors.Join(crawlErr, ctx.Err())
			}
			return result, ctx.Err()
		case dev, ok := <-queue:
			if !ok {
				queue = nil
				continue
			}
			result = append(result, dev)
		case err := <-errs:
			crawlErr = errors.Join(crawlErr, err)
		}
	}

	// The queue is closed after the last error is sent, which may still be in the
	// buffer.
	select {
	case err := <-errs:
		crawlErr = errors.Join(crawlErr, err)
	default:
	}

	return result, crawlErr
}
