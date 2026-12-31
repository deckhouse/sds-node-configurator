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

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	"sync/atomic"
	"syscall"
	"time"

	v1 "k8s.io/api/core/v1"
	sv1 "k8s.io/api/storage/v1"
	extv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	crcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/bd"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/bdf"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/llv"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/llv_extender"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller/lvg"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/health"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/kubutils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/metricsauth"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/ondemand"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/scanner"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/feature"
)

var (
	resourcesSchemeFuncs = []func(*runtime.Scheme) error{
		v1alpha1.AddToScheme,
		clientgoscheme.AddToScheme,
		extv1.AddToScheme,
		v1.AddToScheme,
		sv1.AddToScheme,
	}
)

// lvmVersionRetryInterval is how long the agent waits to read the version of
// its lvm again after a failed read.
const lvmVersionRetryInterval = 30 * time.Second

// unreadableMultipathRefreshPeriod is how often the agent rebuilds and
// announces the set of multipath maps with no usable path on its own, apart
// from the passes of its scanner, so that the set is announced as soon as the
// agent starts and while a pass of the scanner is held up.
// A minute adds at most about a tenth to the ten minutes
// D8SdsNodeConfiguratorUnreadableMultipathMaps waits before it fires, and costs
// a walk over /sys/block and one dmsetup status a minute.
const unreadableMultipathRefreshPeriod = time.Minute

func main() {
	// Keep main minimal so that `defer cancel()` from signal.NotifyContext
	// (set up in run) is honored even on startup failures. Doing os.Exit
	// next to a defer in the same function would skip the deferred cleanup
	// (gocritic: exitAfterDefer).
	os.Exit(run())
}

func run() int {
	// Cancel ctx on SIGTERM/SIGINT so the controller-runtime manager (and
	// any nsenter-backed LVM commands launched via exec.CommandContext)
	// terminate gracefully instead of being killed mid-flight.
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	cfgParams, err := config.NewConfig()
	if err != nil {
		// NewConfig returns nil on error, so the next line -- cfgParams.Loglevel --
		// used to panic on a nil pointer and bury the message printed here. A
		// missing NODE_NAME or an unreadable machine-id is a plain configuration
		// error and has to read as one.
		fmt.Printf("unable to create the config: %v\n", err)
		return 1
	}

	baseLog, err := logger.NewLogger(cfgParams.Loglevel)
	if err != nil {
		fmt.Printf("unable to create NewLogger, err: %v\n", err)
		return 1
	}
	ctrl.SetLogger(baseLog.GetLogger())
	log := baseLog.Named("main")

	log.Info(fmt.Sprintf("go Version:%s ", goruntime.Version()))
	log.Info(fmt.Sprintf("OS/Arch:Go OS/Arch:%s/%s ", goruntime.GOOS, goruntime.GOARCH))

	log.Info(fmt.Sprintf("feature SnapshotsEnabled: %t", feature.SnapshotsEnabled()))
	log.Info(fmt.Sprintf("feature VolumeCleanupEnabled: %t", feature.VolumeCleanupEnabled()))
	log.Info(fmt.Sprintf("feature NetlinkBlockDeviceDiscoveryEnabled: %t", cfgParams.Features.NetlinkBlockDeviceDiscovery))

	log.Info("CfgParams has been successfully created")
	log.Info(fmt.Sprintf("%s = %s", logger.EnvLogLevel, cfgParams.Loglevel))
	log.Info(fmt.Sprintf("%s = %s", config.NodeName, cfgParams.NodeName))
	log.Info(fmt.Sprintf("%s = %s", config.MachineID, cfgParams.MachineID))
	log.Info(fmt.Sprintf("%s = %s", config.ScanInterval, cfgParams.BlockDeviceScanInterval.String()))
	log.Info(fmt.Sprintf("%s = %s", config.ThrottleInterval, cfgParams.ThrottleInterval.String()))
	log.Info(fmt.Sprintf("%s = %s", config.CmdDeadlineDuration, cfgParams.CmdDeadlineDuration.String()))
	log.Info(fmt.Sprintf("%s = %s", config.MissingBlockDeviceRetentionHours, cfgParams.MissingBlockDeviceRetention.String()))

	kConfig, err := kubutils.KubernetesDefaultConfigCreate()
	if err != nil {
		// Without a config the manager cannot be built at all; continuing only moved
		// the failure a few lines down, to a message that does not name the cause.
		// return and not os.Exit: main is kept minimal precisely so that the
		// `defer cancel()` above still runs on a startup failure.
		log.Error("unable to KubernetesDefaultConfigCreate", logger.Err(err))
		return 1
	}
	log.Info("kubernetes config has been successfully created.")

	scheme := runtime.NewScheme()
	for _, f := range resourcesSchemeFuncs {
		err := f(scheme)
		if err != nil {
			log.Error("unable to add scheme to func", logger.Err(err))
			return 1
		}
	}
	log.Info("successfully read scheme CR")

	managerOpts := manager.Options{
		Scheme:                 scheme,
		Logger:                 baseLog.GetLogger(),
		Metrics:                metricsauth.Apply(server.Options{BindAddress: cfgParams.MetricsBindAddress}, metricsauth.TargetFromEnv()),
		HealthProbeBindAddress: cfgParams.HealthProbeBindAddress,
		Cache: crcache.Options{
			DefaultTransform: crcache.TransformStripManagedFields(),
		},
	}

	mgr, err := manager.New(kConfig, managerOpts)
	if err != nil {
		log.Error("unable to manager.New", logger.Err(err))
		return 1
	}
	log.Info("successfully created kubernetes manager")

	metrics := monitoring.GetMetrics(cfgParams.NodeName)
	// The gauge of abandoned scans follows the executor, not the scan passes: a pass
	// may be half a minute away, and the gauge must rise when a scan is left behind
	// and fall when it exits, whoever started it.
	utils.SetAbandonedScanObserver(metrics.SetLVMScanOutstanding)
	// The gauge of unreadable multipath maps follows the rebuilds of their set
	// for the same reason: whoever rebuilds it, the scanner, the periodic
	// refresh below or a stale cache, the gauge is set under the lock of the set.
	utils.SetUnreadableMultipathMapsObserver(metrics.SetUnreadableMultipathMaps)
	commands := utils.NewCommandsWithExecution(log, metrics, cfgParams.CmdDeadlineDuration)
	clusterTag := utils.ClusterTag(cfgParams.ClusterUUID)
	vgOwners := utils.NewVGOwnershipSource(log, cfgParams.NodeName, clusterTag, cfgParams.CmdDeadlineDuration, mgr.GetClient(), mgr.GetAPIReader())

	// Run ReTag and VG activation only after the manager has started its
	// HTTP servers (including health probes). These nsenter-backed LVM
	// operations may take longer than the liveness probe failure window,
	// so executing them synchronously before mgr.Start() makes kubelet
	// SIGTERM the container with exit code 143 (no error in logs).
	// The runnable also receives a cancellable context, so a graceful
	// shutdown can interrupt long-running LVM commands.
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		// Before ReTag, because every LVM command below is filtered by what the
		// agent believes its own loop devices to be, and after a restart that belief
		// starts out empty while the loops of a file-backed Volume Group are still
		// attached from the previous incarnation. Without this pass ReTag and
		// ActivateVGs would not see those Volume Groups at all.
		if err := utils.RefreshOwnedLoops(ctx, log, commands, cfgParams.CmdDeadlineDuration); err != nil {
			log.Warn("unable to refresh the owned loop devices", logger.Err(err))
		}

		log.Info("ReTag starts")
		if err := commands.ReTag(ctx, log, metrics, bd.DiscovererName, vgOwners, cfgParams.CmdDeadlineDuration); err != nil {
			log.Error("unable to run ReTag", logger.Err(err))
		}

		log.Info("ReattachFileDevices starts")
		// Best-effort fast path: re-establish loop mappings for file-backed
		// PVs so ActivateVGs can see them right after a reboot. A failure
		// here must NOT suppress ActivateAllManagedVGs — that would hold
		// every healthy VG on the node (including pure block-device ones)
		// hostage to one unrelated file device. The LVG reconciler retries
		// reattach idempotently via provisionFileDevices on its next pass,
		// so a transient losetup failure recovers without a pod restart.
		if err := reattachFileDevicesAtStartup(ctx, log, mgr, commands, cfgParams.NodeName, cfgParams.FileDevicesDirectory, cfgParams.CmdDeadlineDuration); err != nil {
			log.Error("file device reattach failed; the LVG reconciler will retry, continuing to ActivateVGs", logger.Err(err))
		} else {
			log.Info("ReattachFileDevices completed")
		}

		log.Info("ActivateVGs starts")
		if err := utils.ActivateAllManagedVGs(ctx, log, commands, metrics, vgOwners, cfgParams.CmdDeadlineDuration); err != nil {
			log.Error("unable to activate managed VGs", logger.Err(err))
		}
		log.Info("ActivateVGs completed")
		return nil
	})); err != nil {
		log.Error("unable to add startup tasks runnable", logger.Err(err))
		return 1
	}

	// The version of the lvm every LVM command of the agent runs, read the way
	// those commands run it, in the log and in sds_node_configurator_lvm_info.
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		utils.PublishLVMVersion(ctx, log, commands, metrics.SetLVMVersion, lvmVersionRetryInterval)
		return nil
	})); err != nil {
		log.Error("unable to add the LVM version runnable", logger.Err(err))
		return 1
	}

	// The multipath maps with no usable path are announced, in the log and in the
	// gauge, by every pass of the scanner as well. This loop announces them on
	// its own period, as soon as the agent starts and while a pass is held up.
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		utils.RefreshUnreadableMultipathDevicesEvery(ctx, log, clock.RealClock{}, unreadableMultipathRefreshPeriod)
		return nil
	})); err != nil {
		log.Error("unable to add the multipath map refresh runnable", logger.Err(err))
		return 1
	}

	sdsCache := cache.New()
	figuresClock := clock.RealClock{}
	// The occupied sizes of logical volumes are written outside the pass: as a
	// publisher, volumeUsage only takes the pass and returns, so the volumes of
	// the node and the speed of the API server never hold readiness.
	volumeUsage := lvg.NewVolumeUsageWriter(mgr.GetClient(), sdsCache, cfgParams.NodeName, log)
	discoveryWakeups := make(chan struct{}, 1)
	figures := newThinPoolFigures(mgr.GetClient(), sdsCache, commands, cfgParams, log, metrics, figuresClock, volumeUsage, discoveryWakeups)
	figuresStore, poolStatusSource, figuresSampler, metadataExtender := figures.store, figures.source, figures.sampler, figures.extender
	metadataExtender.Recorder = internal.NewEventRecorder(mgr, "thin-pool-metadata-extender")
	if err := addThinPoolFigures(mgr, figures); err != nil {
		log.Error("unable to add the thin pool figures runnables", logger.Err(err))
		return 1
	}

	rediscoverBlockDevices, err := controller.AddDiscoverer(
		mgr,
		log,
		bd.NewDiscoverer(
			mgr.GetClient(),
			log,
			metrics,
			sdsCache,
			bd.DiscovererConfig{
				Recorder:                    internal.NewEventRecorder(mgr, bd.DiscovererName),
				APIReader:                   mgr.GetAPIReader(),
				NodeName:                    cfgParams.NodeName,
				MachineID:                   cfgParams.MachineID,
				BlockDeviceScanInterval:     cfgParams.BlockDeviceScanInterval,
				MissingBlockDeviceRetention: cfgParams.MissingBlockDeviceRetention,
			},
		),
	)
	if err != nil {
		log.Error("unable to controller.RunBlockDeviceController", logger.Err(err))
		return 1
	}

	// One set of thin pool locks for the agent: everything that allocates from a
	// thin pool or grows it serializes on them, and through them the space checks
	// and the status see the potential sizes of OnDemand pools.
	thinPoolCfgs := newThinPoolReconcilerConfigs(cfgParams, figuresStore.Latest)
	thinPoolLocks := thinPoolCfgs.llv.ThinPools

	rediscoverLVGs, err := controller.AddDiscoverer(
		mgr,
		log,
		lvg.NewDiscoverer(
			mgr.GetClient(),
			// Uncached on purpose: this discoverer runs right after the block-device
			// one in the same scanner pass and has to be able to see the BlockDevice
			// status it just wrote. See Discoverer.bdAPICl.
			lvg.UncachedReader{Reader: mgr.GetAPIReader()},
			log,
			metrics,
			sdsCache,
			commands,
			repository.NewLVGClient(mgr.GetClient(), mgr.GetAPIReader(), log, metrics, cfgParams.NodeName, lvg.DiscovererName, internal.NewEventRecorder(mgr, lvg.DiscovererName)),
			lvg.DiscovererConfig{
				NodeName:                cfgParams.NodeName,
				VolumeGroupScanInterval: cfgParams.VolumeGroupScanInterval,
				CmdDeadlineDuration:     cfgParams.CmdDeadlineDuration,
				FileDevicesDirectory:    cfgParams.FileDevicesDirectory,
			},
			poolStatusSource,
		),
	)
	if err != nil {
		log.Error("unable to controller.RunLVMVolumeGroupDiscoverController", logger.Err(err))
		return 1
	}

	lostVolumes := llv.NewLostVolumeFinder(mgr.GetClient(), log, sdsCache, cfgParams.NodeName)

	// One discovery pass, and the only place the order of the two discoverers is
	// stated. The BlockDeviceFilter reconciler, the scanner and the pool-row
	// publication wakeup all run this pass, so each runs the block-device half
	// followed by the LVMVolumeGroup half. See
	// controller.DiscoverInOrder for why that is a contract and not a convenience.
	//
	// Wrapped once, here, so that all callers share ONE retry chain. The
	// requeue is a property of the node's state rather than of whoever noticed it,
	// and lvg.maxUnnamedPVPasses is counted in passes on the assumption that a pass
	// is worth about a scan interval — an assumption that only holds while there is
	// a single chain. See controller.WithSingleRetryChain.
	//
	// ctx and not a per-caller context: the chain outlives the pass that started it,
	// and it has to end with the process rather than with one reconcile.
	discover := controller.WithSingleRetryChain(
		ctx,
		log,
		controller.DiscoveryPassName,
		controller.DiscoverInOrder(rediscoverBlockDevices, rediscoverLVGs, lostVolumes.Discover),
	)
	onScan, onFilter := discover, discover
	if cfgParams.Features.NetlinkBlockDeviceDiscovery {
		onScan, onFilter = afterFirstScan(discover)
	}

	// Pool rows can arrive after discovery's condition update. Reuse the same
	// retry chain as the scanner and filter reconciler; one buffered wakeup
	// covers any number of groups published while a discovery pass is running.
	if err := mgr.Add(poolPublicationDiscoveryWakeup(log, discoveryWakeups, onFilter)); err != nil {
		log.Error("unable to add thin pool discovery wakeup runnable", logger.Err(err))
		return 1
	}

	err = controller.AddReconciler(
		mgr,
		log,
		bdf.NewReconciler(
			mgr.GetClient(),
			log,
			metrics,
			onFilter,
			bdf.ReconcilerConfig{
				NodeName: cfgParams.NodeName,
				Loglevel: cfgParams.Loglevel,
			},
		),
	)
	if err != nil {
		log.Error("unable to run BlockDeviceFilter controller", logger.Err(err))
		return 1
	}

	grower := ondemand.NewGrower(mgr.GetClient(), log, metrics, commands, sdsCache, thinPoolLocks,
		repository.NewLVGClient(mgr.GetClient(), mgr.GetAPIReader(), log, metrics, cfgParams.NodeName, ondemand.Name, internal.NewEventRecorder(mgr, ondemand.Name)),
		ondemand.Config{
			NodeName:            cfgParams.NodeName,
			Interval:            cfgParams.FileDevicesOnDemand.PollInterval,
			InitialBytes:        cfgParams.FileDevicesOnDemand.InitialSizeBytes,
			ThresholdPercent:    float64(cfgParams.FileDevicesOnDemand.GrowThresholdPercent),
			StepPercent:         int64(cfgParams.FileDevicesOnDemand.GrowStepPercent),
			StepMinBytes:        cfgParams.FileDevicesOnDemand.GrowStepMinBytes,
			MinFreeSpacePercent: int64(cfgParams.FileDevicesMinFreeSpacePercent),
			CmdTimeout:          cfgParams.CmdDeadlineDuration,
		})
	thinPoolLocks.SetPotentialSource(grower)
	poolStatusSource.Potentials = grower
	if err := mgr.Add(grower); err != nil {
		log.Error("unable to add the OnDemand file device grower", logger.Err(err))
		return 1
	}

	lvgReconciler := lvg.NewReconciler(
		mgr.GetClient(),
		lvg.UncachedReader{Reader: mgr.GetAPIReader()},
		log,
		metrics,
		sdsCache,
		commands,
		internal.NewEventRecorder(mgr, lvg.ReconcilerName),
		lvg.ReconcilerConfig{
			NodeName:                cfgParams.NodeName,
			VolumeGroupScanInterval: cfgParams.VolumeGroupScanInterval,
			BlockDeviceScanInterval: cfgParams.BlockDeviceScanInterval,
			CmdDeadlineDuration:     cfgParams.CmdDeadlineDuration,
			FileDevicesDirectory:    cfgParams.FileDevicesDirectory,

			FileDevicesMinFreeSpacePercent:  cfgParams.FileDevicesMinFreeSpacePercent,
			FileDevicesOnDemandInitialBytes: cfgParams.FileDevicesOnDemand.InitialSizeBytes,
			OnDemandGrowth:                  grower,
			ThinPools:                       thinPoolCfgs.llv.ThinPools,
			ClusterTag:                      clusterTag,
		},
		poolStatusSource,
	)
	metadataExtender.Wake = lvgReconciler.WakeGroup
	if err := mgr.Add(manager.RunnableFunc(lvgReconciler.RunUdevRetries)); err != nil {
		log.Error("unable to add the udev trigger retry worker", logger.Err(err))
		return 1
	}
	err = controller.AddReconciler(mgr, log, lvgReconciler)
	if err != nil {
		log.Error("unable to controller.RunLVMVolumeGroupWatcherController", logger.Err(err))
		return 1
	}

	volumes := scanner.NewVolumeReporter(mgr.GetClient(), mgr.GetAPIReader(), internal.NewEventRecorder(mgr, "volume-reporter"), metrics, cfgParams.NodeName, clusterTag)
	err = controller.AddReconciler(
		mgr,
		log,
		llv.NewReconciler(
			mgr.GetClient(),
			mgr.GetAPIReader(),
			log,
			metrics,
			sdsCache,
			commands,
			internal.NewEventRecorder(mgr, llv.ReconcilerName),
			thinPoolCfgs.llv,
		),
		lostVolumes.Source(),
	)
	if err != nil {
		log.Error("unable to controller.RunLVMVolumeGroupWatcherController", logger.Err(err))
		return 1
	}

	err = controller.AddReconciler(
		mgr,
		log,
		llv_extender.NewReconciler(
			mgr.GetClient(),
			mgr.GetAPIReader(),
			log,
			metrics,
			sdsCache,
			commands,
			internal.NewEventRecorder(mgr, llv_extender.ReconcilerName),
			thinPoolCfgs.llvExtender,
		),
	)
	if err != nil {
		log.Error("unable to controller.RunLVMLogicalVolumeExtenderWatcherController", logger.Err(err))
		return 1
	}

	nodeScanner := scanner.NewScanner(commands, vgOwners, volumes)
	if err := addScannerAndProbes(mgr, nodeScanner, func(hooks scanner.PostDiscoverRegistrar) {
		addLLVSReconciler(mgr, log, metrics, sdsCache, commands, thinPoolCfgs.llvs, hooks, nodeScanner.FirstDiscoveryCompleted, figuresSampler, poolStatusSource)
	}, scannerRuntime{
		log: log, cfg: *cfgParams, cache: sdsCache, metrics: metrics, discover: onScan,
	}, scannerProbes{
		clock: figuresClock, figures: figuresStore,
		outstandingCommands: utils.OutstandingCommands, outstandingScans: utils.OutstandingScans,
		// The inner liveness check is a stub: healthz.Ping shows only that the probe
		// HTTP server answers. Checking that the scanner itself is alive is separate work.
		commandDeadline: cfgParams.CmdDeadlineDuration, inner: healthz.Ping,
		warn: func(reason string) { log.Warn(reason) },
	}); err != nil {
		log.Error("unable to add scanner and health checks", logger.Err(err))
		return 1
	}

	err = mgr.Start(ctx)
	if err != nil {
		log.Error("unable to mgr.Start", logger.Err(err))
		return 1
	}

	log.Info("successfully starts the manager")
	return 0
}

// thinPoolFigures is the one store of the thin pool measurements of the agent,
// the one source of the figures read from it, the sampler that takes the
// passes, and the two publishers of a pass that read the source: the figures
// publisher and the metadata extender. Every other reader of the measurements
// — the LVMVolumeGroup discoverer and reconciler, the reconcilers of logical
// volumes and snapshot admission — is given this store and this source.
type thinPoolFigures struct {
	store     *thinpoolusage.Store
	source    *lvg.PoolStatusSource
	sampler   *thinpoolusage.Sampler
	publisher *lvg.FiguresPublisher
	extender  *lvg.MetadataExtender
	// usage writes status.usedSize of the logical volumes the passes hand
	// it, as a publisher of the sampler.
	usage *lvg.VolumeUsageWriter
}

// newThinPoolFigures assembles thinPoolFigures. The sampler reads the pools
// from what LVM reports of them, through the provider here: a pass from the
// snapshot of the last scan the cache keeps, the measurement of a pool from
// lvs of its Volume Group run then; the extender measures a pool through the
// sampler and is its last publisher, after the figures publisher; the source,
// and every scan the cache stores, wake the sampler.
func newThinPoolFigures(cl client.Client, sdsCache *cache.Cache, commands utils.Commands, cfgParams *config.Config, log logger.Logger, metrics *monitoring.Metrics, figuresClock clock.Clock, volumeUsage *lvg.VolumeUsageWriter, discoveryWakeups chan<- struct{}) thinPoolFigures {
	store := &thinpoolusage.Store{}
	source := lvg.NewPoolStatusSource(sdsCache, store)
	publisher := &lvg.FiguresPublisher{DiscoveryWakeups: discoveryWakeups, Client: cl, Source: source, Node: cfgParams.NodeName, Log: log}
	provider := &thinpoolusage.LVSProvider{
		Snapshot: func() thinpoolusage.Snapshot {
			lvs, managed, started := sdsCache.MeasurementSnapshot()
			return thinpoolusage.Snapshot{LVs: lvs, Managed: managed, Started: started}
		},
		ReadGroup: func(ctx context.Context, vg string) ([]internal.LVData, error) {
			lvs, _, _, err := commands.GetVGLogicalVolumes(ctx, vg)
			return lvs, err
		},
		Unmeasured: metrics.SetThinPoolsUnreadable,
	}
	sampler := &thinpoolusage.Sampler{
		Provider: provider, Store: store, Clock: figuresClock,
		Publishers:     []thinpoolusage.Publisher{monitoring.PassPublisher{Metrics: metrics, Recorded: lvg.RecordedOccupancy{Client: cl, Node: cfgParams.NodeName, Log: log}.Read}, publisher, volumeUsage},
		OnError:        func(err error) { log.Warn("unable to complete thin pool measurement pass", logger.Err(err)) },
		OnNeutralError: metrics.ThinPoolPassNeutralErrors(log),
		// A pass reads the snapshot of the last scan, so every scan the cache
		// stores wakes the sampler; the discovery wakes it after every scan,
		// so the rows of status.thinPools, which the figures publisher alone
		// computes, follow a pool LVM created or removed, and the reconcile
		// wakes it when the spec changes the allocation limit of a pool, so
		// availableSpace follows the limit. A woken pass comes WakeInterval,
		// the throttle of the scans, after the previous one at the soonest,
		// which bounds the passes they add; a failed pass is taken again
		// thinpoolusage.RetryInterval after it ended.
		WakeInterval: cfgParams.ThrottleInterval,
	}
	sdsCache.NotifyLVsScanned(sampler.Wake)
	source.WakeFigures = sampler.Wake
	extender := lvg.NewMetadataExtender(cl, source, commands, cfgParams.NodeName, log, metrics, sampler.MeasurePool, cfgParams.CmdDeadlineDuration)
	sampler.Publishers = append(sampler.Publishers, extender)
	return thinPoolFigures{store: store, source: source, sampler: sampler, publisher: publisher, extender: extender, usage: volumeUsage}
}

// runnableAdder is the part of the manager the runnables of the agent are
// added to.
type runnableAdder interface {
	Add(manager.Runnable) error
}

// addThinPoolFigures registers the runnables of the thin pool figures: the
// writer of status.usedSize of the logical volumes, which writes what the
// passes hand it; the worker of the metadata extender, which runs the steps
// the passes queue; and the sampler, whose passes publish the figures and run
// when woken (PoolStatusSource.WakeFigures, cache.Cache.NotifyLVsScanned) or
// to retry a failed one.
func addThinPoolFigures(mgr runnableAdder, figures thinPoolFigures) error {
	if err := mgr.Add(figures.usage); err != nil {
		return fmt.Errorf("logical volume usage runnable: %w", err)
	}
	if err := mgr.Add(figures.extender); err != nil {
		return fmt.Errorf("thin pool metadata runnable: %w", err)
	}
	if err := mgr.Add(figures.sampler); err != nil {
		return fmt.Errorf("thin pool measurement runnable: %w", err)
	}
	return nil
}

// scannerRuntime carries the existing Run inputs into the startup assembly.
type scannerRuntime struct {
	log      logger.Logger
	cfg      config.Config
	cache    *cache.Cache
	metrics  *monitoring.Metrics
	discover func(context.Context) (controller.Result, error)
}

type scannerProbes struct {
	clock               clock.PassiveClock
	figures             *thinpoolusage.Store
	outstandingCommands func() map[string]time.Time
	outstandingScans    func() map[string]time.Time
	commandDeadline     time.Duration
	inner               healthz.Checker
	warn                func(string)
}

type scannerManager interface {
	runnableAdder
	GetCache() crcache.Cache
}

type scannerProbeManager interface {
	scannerManager
	AddHealthzCheck(string, healthz.Checker) error
	AddReadyzCheck(string, healthz.Checker) error
}

// addScannerAndProbes is the production registration path. The manager receives
// the scanner only after edition setup, and probes observe that same scanner.
func addScannerAndProbes(mgr scannerProbeManager, nodeScanner scanner.Scanner, configure func(scanner.PostDiscoverRegistrar), runtime scannerRuntime, probes scannerProbes) error {
	if err := addScanner(mgr, nodeScanner, configure, func(ctx context.Context) error {
		return nodeScanner.Run(ctx, runtime.log, runtime.cfg, runtime.cache, runtime.metrics, runtime.discover)
	}); err != nil {
		return err
	}
	readiness := &health.Readiness{
		Clock: probes.clock, FirstDiscovery: nodeScanner.FirstDiscoveryCompleted,
		CompletedFigures: probes.figures.Completed, OutstandingScans: probes.outstandingScans,
		CommandDeadline: probes.commandDeadline, Log: probes.warn,
	}
	liveness := health.Liveness(probes.clock, probes.outstandingCommands, probes.inner, probes.warn)
	if err := mgr.AddHealthzCheck("healthz", liveness); err != nil {
		return err
	}
	runtime.log.Info("successfully AddHealthzCheck")
	if err := mgr.AddReadyzCheck("readyz", readiness.Check); err != nil {
		return err
	}
	runtime.log.Info("successfully AddReadyzCheck")
	return nil
}

// addScanner completes edition-specific hook registration before exposing the
// scanner to the manager. Even a manager that starts a runnable immediately
// cannot race the first pass with hook registration.
func addScanner(mgr scannerManager, nodeScanner scanner.Scanner, configure func(scanner.PostDiscoverRegistrar), run func(context.Context) error) error {
	configure(nodeScanner)
	return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		// Once the cache is running, GetInformer waits for sync only here.
		_, err := mgr.GetCache().GetInformer(ctx, &v1alpha1.BlockDevice{})
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("get BlockDevice informer: %w", err)
		}
		return run(ctx)
	}))
}

type discoveryPass func(context.Context) (controller.Result, error)

// BlockDeviceFilter can fire on startup before the scanner has filled the
// cache. The first scanner pass already reads all current filters.
func afterFirstScan(discover discoveryPass) (onScan, onFilter discoveryPass) {
	var ready atomic.Bool
	onScan = func(ctx context.Context) (controller.Result, error) {
		ready.Store(true)
		return discover(ctx)
	}
	onFilter = func(ctx context.Context) (controller.Result, error) {
		if !ready.Load() {
			return controller.Result{}, nil
		}
		return discover(ctx)
	}
	return onScan, onFilter
}

// reattachFileDevicesAtStartup re-establishes the loop mappings of every managed
// backing file on this node, before ActivateAllManagedVGs, so LVM can see the
// file-backed PVs of a Volume Group that has just survived a reboot.
//
// baseDir is the configured file-devices base directory. Spec-derived paths are
// confined to it exactly as provisioning and cleanup confine theirs: a directory
// outside it cannot name a file this agent created, so there is nothing here to
// reattach for it, and losetup must not be pointed at an arbitrary host path
// just because it happens to carry a matching basename. Empty disables the check,
// matching ReconcilerConfig.FileDevicesDirectory.
func reattachFileDevicesAtStartup(ctx context.Context, log logger.Logger, mgr manager.Manager, commands utils.Commands, nodeName, baseDir string, cmdTimeout time.Duration) error {
	var lvgList v1alpha1.LVMVolumeGroupList
	// After a base directory change, only status may authorize the old path.
	// A synced cache can still miss that update and leave a PV detached at activation.
	if err := mgr.GetAPIReader().List(ctx, &lvgList); err != nil {
		log.Error("unable to list LVMVolumeGroups", logger.Err(err))
		return err
	}

	items := collectFileDevicesToReattach(log, lvgList.Items, nodeName, baseDir)
	if len(items) == 0 {
		log.Debug("no file devices to reattach")
		return nil
	}

	return utils.ReattachFileDevices(ctx, log, commands, cmdTimeout, items)
}

// collectFileDevicesToReattach works out which backing files on this node have to
// be re-attached, and is where the confinement to baseDir is applied. Separated
// from the listing and the losetup calls so that decision is testable on its own.
func collectFileDevicesToReattach(log logger.Logger, lvgs []v1alpha1.LVMVolumeGroup, nodeName, baseDir string) []utils.LVGWithFileDevices {
	var items []utils.LVGWithFileDevices
	for _, lvg := range lvgs {
		if lvg.Spec.Local.NodeName != nodeName {
			continue
		}

		// Collect backing-file paths from BOTH the observed status and the
		// desired spec. Status alone is not enough: a node can reboot after
		// the LVG was provisioned but before the discoverer wrote
		// status.nodes[].fileDevices, in which case reattach would find
		// nothing and ActivateVGs would bring the VG up missing its loop PV.
		// The spec path is deterministic (BuildFileDevicePath), so it lets
		// reattach recover even without a status entry. ReattachFileDevices
		// never creates files (only losetup --find on an existing backing
		// file), so a spec entry whose file does not exist yet is a harmless
		// best-effort miss the LVG reconciler provisions on its next pass.
		seen := make(map[string]struct{})
		fds := make([]utils.FileDeviceStatus, 0)
		for _, node := range lvg.Status.Nodes {
			if node.Name != nodeName {
				continue
			}
			for _, fd := range node.FileDevices {
				if fd.FilePath == "" {
					continue
				}
				if _, ok := seen[fd.FilePath]; ok {
					continue
				}
				seen[fd.FilePath] = struct{}{}
				fds = append(fds, utils.FileDeviceStatus{
					FilePath:   fd.FilePath,
					LoopDevice: fd.LoopDevice,
				})
			}
		}
		for _, fd := range lvg.Spec.FileDevices {
			// Status-derived paths above are already known to be ours — the
			// discoverer only records a backing file that matched the managed
			// pattern. A spec-derived path is not: the apiserver does not
			// constrain `directory` to the allowed base directories, so this is
			// the same confinement validateFileDevice puts in front of
			// provisioning and cleanupFileDevices puts in front of `rm`. Without
			// it, this is the one file-device path that would hand an arbitrary
			// host path to losetup.
			if !utils.IsFileDeviceDirectoryAllowed(filepath.Clean(fd.Directory), baseDir) {
				log.Warn(fmt.Sprintf("skipping the fileDevices entry %q of the LVMVolumeGroup %s: its directory %q is neither inside the configured base directory %q nor inside the legacy %q, so nothing there was created by this agent",
					fd.Name, lvg.Name, fd.Directory, baseDir, internal.LegacyFileDevicesDirectory))
				continue
			}
			path := utils.BuildFileDevicePath(fd.Directory, lvg.Name, fd.Name)
			if _, ok := seen[path]; ok {
				continue
			}
			seen[path] = struct{}{}
			fds = append(fds, utils.FileDeviceStatus{FilePath: path})
		}

		if len(fds) == 0 {
			continue
		}
		items = append(items, utils.LVGWithFileDevices{
			LVGName:     lvg.Name,
			FileDevices: fds,
		})
	}

	return items
}

type thinPoolReconcilerConfigs struct {
	llv         llv.ReconcilerConfig
	llvExtender llv_extender.ReconcilerConfig
	llvs        llvsReconcilerConfig
}

func newThinPoolReconcilerConfigs(cfgParams *config.Config, poolFigures func() thinpoolusage.Pass) thinPoolReconcilerConfigs {
	thinPools := &thinpoolalloc.Locks{}
	return thinPoolReconcilerConfigs{
		llv: llv.ReconcilerConfig{
			PoolFigures:             poolFigures,
			NodeName:                cfgParams.NodeName,
			VolumeGroupScanInterval: cfgParams.VolumeGroupScanInterval,
			Loglevel:                cfgParams.Loglevel,
			CmdDeadlineDuration:     cfgParams.CmdDeadlineDuration,
			LLVRequeueInterval:      cfgParams.LLVRequeueInterval,
			ThinPools:               thinPools,
		},
		llvExtender: llv_extender.ReconcilerConfig{
			PoolFigures:             poolFigures,
			NodeName:                cfgParams.NodeName,
			VolumeGroupScanInterval: cfgParams.VolumeGroupScanInterval,
			ThinPools:               thinPools,
		},
		llvs: newLLVSReconcilerConfig(cfgParams, thinPools),
	}
}
