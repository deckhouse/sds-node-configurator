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

package monitoring

import (
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

const (
	namespace = "sds_node_configurator"
)

var (
	unreferencedVolumes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_unreferenced_logical_volumes",
		Help:      "Number of tagged logical volumes whose volume or snapshot resource is missing. An empty thin_pool denotes thick volumes.",
	}, []string{"node", "volume_group", "thin_pool"})
	unreferencedVolumeSize = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_unreferenced_logical_volume_size_bytes",
		Help:      "Sum of logical sizes of tagged volumes without a resource, including virtual sizes of thin volumes and snapshots.",
	}, []string{"node", "volume_group", "thin_pool"})

	reconcilesCountTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "reconciles_count_total",
		Help:      "Total number of times the resources were reconciled.",
	}, []string{"node", "controller"})

	reconcileDuration = prometheus.NewSummaryVec(prometheus.SummaryOpts{
		Namespace:  namespace,
		Name:       "reconcile_duration_seconds",
		Help:       "How long in seconds reconciling of resource takes.",
		Objectives: map[float64]float64{0.5: 0.05, 0.9: 0.01, 0.99: 0.001},
	}, []string{"node", "controller"})

	utilsCommandsDuration = prometheus.NewSummaryVec(prometheus.SummaryOpts{
		Namespace:  namespace,
		Name:       "custom_utils_commands_duration_seconds",
		Help:       "How long in seconds utils commands execution takes.",
		Objectives: map[float64]float64{0.5: 0.05, 0.9: 0.01, 0.99: 0.001},
	}, []string{"node", "controller", "command"})

	utilsCommandsExecutionCount = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "utils_commands_execution_count_total",
		Help:      "Total number of times the util-command was executed.",
	}, []string{"node", "controller", "method"})

	utilsCommandsErrorsCount = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "utils_commands_errors_count_total",
		Help:      "How many errors occurs during utils-command executions.",
	}, []string{"node", "controller", "method"})

	apiMethodsDuration = prometheus.NewSummaryVec(prometheus.SummaryOpts{
		Namespace:  namespace,
		Name:       "api_commands_duration_seconds",
		Help:       "How long in seconds kube-api methods execution takes.",
		Objectives: map[float64]float64{0.5: 0.05, 0.9: 0.01, 0.99: 0.001},
	}, []string{"node", "controller", "method"})

	apiMethodsExecutionCount = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "api_methods_execution_count_total",
		Help:      "Total number of times the method was executed.",
	}, []string{"node", "controller", "method"})

	apiMethodsErrorsCount = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "api_methods_errors_count_total",
		Help:      "How many errors occur during api-method executions.",
	}, []string{"node", "controller", "method"})

	noOperationalResourcesCount = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "no_operational_resources_count_total",
		Help:      "How many LVMVolumeGroup resources are in Nooperational state.",
	}, []string{"resource"})

	lvmVolumeGroupSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_volume_group_size_bytes",
		Help:      "Size of LVM volume group in bytes.",
	}, []string{"node", "volume_group"})

	lvmVolumeGroupFreeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_volume_group_free_bytes",
		Help:      "Free size of LVM volume group in bytes.",
	}, []string{"node", "volume_group"})

	lvmVolumeGroupUsedBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_volume_group_used_bytes",
		Help:      "Used size of LVM volume group in bytes.",
	}, []string{"node", "volume_group"})

	lvmVolumeGroupUsedPercent = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_volume_group_used_percent",
		Help:      "Used percentage of LVM volume group.",
	}, []string{"node", "volume_group"})

	lvmThinPoolSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_thin_pool_size_bytes",
		Help:      "Size of LVM thin pool in bytes.",
	}, []string{"node", "volume_group", "thin_pool"})

	lvmThinPoolUsedBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_thin_pool_used_bytes",
		Help:      "Used size of LVM thin pool in bytes.",
	}, []string{"node", "volume_group", "thin_pool"})

	lvmThinPoolUsedPercent = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_thin_pool_used_percent",
		Help:      "Used percentage of LVM thin pool.",
	}, []string{"node", "volume_group", "thin_pool"})

	lvmThinPoolMetadataUsedPercent = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_thin_pool_metadata_used_percent",
		Help:      "Used percentage of LVM thin pool metadata.",
	}, []string{"node", "volume_group", "thin_pool"})

	lvmLogicalVolumeSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_logical_volume_size_bytes",
		Help:      "Size of LVM logical volume in bytes.",
	}, []string{"node", "volume_group", "logical_volume"})

	lvmLogicalVolumeUsedBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_logical_volume_used_bytes",
		Help:      "Used size of LVM logical volume in bytes.",
	}, []string{"node", "volume_group", "logical_volume"})

	lvmLogicalVolumeUsedPercent = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_logical_volume_used_percent",
		Help:      "Used percentage of LVM logical volume.",
	}, []string{"node", "volume_group", "logical_volume"})

	// LVMVolumeGroup status metrics
	lvgVGSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvg_vg_size_bytes",
		Help:      "VG size from LVMVolumeGroup status in bytes.",
	}, []string{"node", "lvg_name", "volume_group"})

	lvgVGFreeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvg_vg_free_bytes",
		Help:      "VG free space from LVMVolumeGroup status in bytes.",
	}, []string{"node", "lvg_name", "volume_group"})

	lvgDedicated = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvg_dedicated",
		Help:      "1 for an LVMVolumeGroup annotated as dedicated: its owner allocates the whole Volume Group by design. Absent for other groups.",
	}, []string{"node", "lvg_name", "volume_group"})

	lvgThinPoolActualSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvg_thin_pool_actual_size_bytes",
		Help:      "Actual size of thin pool from LVMVolumeGroup status in bytes.",
	}, []string{"node", "lvg_name", "volume_group", "thin_pool"})

	lvgThinPoolAllocatedSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvg_thin_pool_allocated_size_bytes",
		Help:      "Allocated size of thin pool from LVMVolumeGroup status in bytes.",
	}, []string{"node", "lvg_name", "volume_group", "thin_pool"})

	lvgThinPoolUsedSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvg_thin_pool_used_size_bytes",
		Help:      "Used size of thin pool from LVMVolumeGroup status in bytes.",
	}, []string{"node", "lvg_name", "volume_group", "thin_pool"})

	lvgThinPoolAllocationLimitBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvg_thin_pool_allocation_limit_bytes",
		Help:      "Maximum allocatable size of thin pool considering allocation limit (actual_size * allocation_limit / 100) in bytes.",
	}, []string{"node", "lvg_name", "volume_group", "thin_pool"})

	lvmActivationTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "lvm_activation_total",
		Help:      "Total number of LVM VG activation attempts.",
	}, []string{"node", "volume_group", "result"})

	// File-backed device metrics. Backing files are preallocated, so the module
	// holds a fixed share of a filesystem it does not own: the two gauges below
	// are what makes that share, and what is left of the filesystem, visible.
	// Without them the only protection against filling a node is the free-space
	// check the agent runs once, at provisioning time.
	fileDeviceSizeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "file_device_size_bytes",
		Help:      "Size of the physical volume created on a spec.fileDevices backing file, in bytes.",
	}, []string{"node", "lvg_name", "volume_group", "file_device"})

	// The part of a backing file that is not backed by the filesystem: a hole
	// punched by discard that the agent could not allocate again, usually for
	// want of space. Anything above zero means a write through the loop device
	// into that part can fail with ENOSPC under the Volume Group.
	fileDeviceUnbackedBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "file_device_unbacked_bytes",
		Help:      "Bytes of a spec.fileDevices backing file not backed by the filesystem (holes the agent could not allocate again).",
	}, []string{"node", "lvg_name", "volume_group", "file_device"})

	fileDeviceSizeLimitBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "file_device_size_limit_bytes",
		Help:      "sizeLimit of an OnDemand spec.fileDevices entry, in bytes (a share of the filesystem resolved to bytes).",
	}, []string{"node", "lvg_name", "file_device"})

	// One sample per pass in which an OnDemand pool needed to grow: ok (grew),
	// limit (at sizeLimit), blocked (no room above the reserve) or error (a step
	// failed).
	fileDeviceGrowTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "file_device_grow_total",
		Help:      "Growth attempts of OnDemand spec.fileDevices backing files, by result: ok, limit, blocked, error.",
	}, []string{"node", "lvg_name", "result"})

	fileDevicesDirectoryFreeBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "file_devices_directory_free_bytes",
		Help:      "Free space on the filesystem holding spec.fileDevices backing files, in bytes.",
	}, []string{"node", "directory"})

	fileDevicesDirectoryAllocatedBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "file_devices_directory_allocated_bytes",
		Help:      "Total size of the backing files this module has allocated in the directory, in bytes.",
	}, []string{"node", "directory"})

	// Published alongside the free figure so the share that is left can be
	// expressed without knowing anything about the node. The agent refuses to
	// allocate below a configured share of the filesystem, and kubelet evicts
	// below a share of it too — an absolute number of free bytes cannot be
	// compared against either.
	fileDevicesDirectoryTotalBytes = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "file_devices_directory_total_bytes",
		Help:      "Size of the filesystem holding spec.fileDevices backing files, in bytes.",
	}, []string{"node", "directory"})

	// A Volume Group the discoverer refuses to import leaves no other trace in the
	// API: there is no resource for it, and the LVMVolumeGroup whose name its tag
	// claims is healthy and must not be marked otherwise. Without this counter the
	// only record is a line in one node's agent log, so `kubectl get lvg` looks
	// clean while a Volume Group on the node is permanently unmanaged.
	//
	// A counter rather than a gauge because the state never resolves on its own:
	// a non-zero rate is "this is happening now" and falls back to zero by itself
	// once the tag is fixed, whereas a gauge set to 1 would need clearing by
	// whichever pass stops seeing the Volume Group.
	// The devices this cluster has published to workloads as block volumes on the
	// node, partitions and holders included — the set every lvm command's filter
	// rejects (utils.PublishedDevices). Two gauges rather than one because the
	// two answers an operator has to tell apart both look like an empty set: a
	// node that has published nothing, and a node where the agent is looking at
	// the wrong place (a relocated kubelet root). The second silently restores
	// the leak the filter exists to close, and the count cannot show it.
	publishedBlockDevices = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "published_block_devices",
		Help:      "Number of block devices on the node that kubelet has published to workloads as block volumes, with their partitions and holders; the agent's lvm commands reject these devices.",
	}, []string{"node"})

	publishedDevicesDirectoryPresent = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "published_devices_directory_present",
		Help:      "1 when kubelet's CSI volumeDevices/publish directory exists on the node, 0 when it does not: either no block volume was ever published here, or kubelet's root is not where the agent reads it and nothing is filtered as published.",
	}, []string{"node"})

	// The multipath maps the agent keeps lvm away from because reading them
	// blocks (utils.UnreadableMultipathDevices). A non-zero value is a node
	// state nobody else reports: the maps sit in `multipath -ll` with every path
	// failed, and the first process to read one hangs holding every map it
	// opened before — which is what stops a CSI driver from detaching its
	// volume. The agent only steps around them; whoever owns the maps has to
	// remove them, and this gauge is what tells that someone there is work.
	unreadableMultipathMaps = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "unreadable_multipath_maps",
		Help:      "Number of multipath maps on the node with no usable path (no slaves, or every path failed): reading one blocks in the kernel, so the agent's lvm commands reject them and they are not BlockDevice candidates. A non-zero value means a SAN volume was unmapped or lost its paths while the map stayed; it is the CSI driver's or the operator's to remove.",
	}, []string{"node"})

	// The whole-node lvm scans that the agent abandoned at their deadline rather
	// than killed (utils.runScanDetached): killed, a scan blocked on such a map
	// turns into a D-state process a reboot alone removes; abandoned, it sleeps
	// until the map is dealt with. The counter says it happened, the gauge says
	// the process is still there.
	lvmScansAbandonedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "lvm_scans_abandoned_total",
		Help:      "Number of pvs/vgs/lvs scans the agent abandoned because they did not finish within CMD_DEADLINE_DURATION; the process is left running, not killed, and holds whatever device it blocked on until that device is dealt with.",
	}, []string{"node", "command"})

	lvmScansOutstanding = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_scans_outstanding",
		Help:      "1 while a pvs/vgs/lvs scan abandoned at its deadline is still running on the node, 0 otherwise; while it is 1 the agent does not repeat the stuck scan, be it of the whole node or of one Volume Group.",
	}, []string{"node", "command"})

	lvmChangesOutstanding = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_changes_outstanding",
		Help:      "1 while an LVM command that changes something (lvcreate, vgextend and so on) and did not finish within CMD_DEADLINE_DURATION is still running on the node, 0 otherwise; while it is 1 the agent changes nothing else in the same Volume Group or on the same device.",
	}, []string{"node", "command"})

	// The lvm the agent runs. It is the one the module puts on the node, on a
	// node with LVM of its own as well, and its version is otherwise known only
	// to whoever looks into the module's build.
	lvmInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_info",
		Help:      "1 for the version of the lvm the agent runs on the node, as `lvm version` prints it on its \"LVM version:\" line, e.g. 2.03.42(2); the agent runs the lvm the module puts in /var/lib/deckhouse/sds/bin, whether or not the node has LVM of its own. No series until the agent has read the version.",
	}, []string{"node", "version"})

	// A publisher of the thin pool measurement pass that does not hold
	// readiness (thinpoolusage.ReadinessNeutral) fails without failing the pass: the
	// agent stays ready, so this counter and the warning logged with it are
	// where such a failure shows. The publisher label is the name the publisher
	// reports; metadata_extender is the only one.
	thinPoolPassPublisherErrorsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "thin_pool_pass_publisher_errors_total",
		Help:      "Number of thin pool measurement passes in which a publisher that does not hold agent readiness failed; the pass completed regardless. publisher=metadata_extender: the agent could not list the LVMVolumeGroups or compute a thin pool status for the metadata budgets and extensions of the pass; the metadata budget series keep their previous values.",
	}, []string{"node", "publisher"})

	thinPoolsUnreadable = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "thin_pools_unreadable",
		Help:      "Number of managed thin pools the last measurement pass did not measure: LVM reports the pool, its data or metadata volume suspended, or, while the pool has no device of its own, one of its thin volumes suspended; the pool needing a check; the pool partial, a physical volume of its Volume Group missing; or figures that cannot be read.",
	}, []string{"node"})

	lvmCommandsOutstanding = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "lvm_commands_outstanding",
		Help:      "Number of unfinished logical-volume commands by LVM subcommand, including processes left running after their caller's deadline; a command key remains occupied until its process exits.",
	}, []string{"node", "command"})

	lvmVolumeGroupImportRefusedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "lvm_volume_group_import_refused_total",
		// Both reasons, because HELP is what an operator reads in /metrics and in
		// Grafana's completion — not the Go doc comment on the accessor. Naming only
		// the tag conflict sent whoever the alert woke looking for a duplicate
		// lvmVolumeGroupName that was not there.
		Help: "Number of times the discoverer started refusing to import a Volume Group: its owner tag names an existing LVMVolumeGroup, or names one that does not exist in this cluster (the Volume Group was created by another cluster's agent, e.g. a nested cluster, or its LVMVolumeGroup was deleted here), or one of its Physical Volumes has no BlockDevice resource yet and a selector derived now would not cover the whole group. Counted when the refusal appears or changes, not once per discovery pass, so increase() over a window means new refusals rather than the age of a standing one.",
		// lvg_name is empty when the import had no name of its own to use — an
		// unimported Volume Group with no owner tag is given a freshly generated
		// name on every pass, and that is not something to put in a label. Empty
		// as well when the owner tag holds something that is not a usable resource
		// name: the tag is another cluster's string, and a label value is a series.
	}, []string{"node", "volume_group", "lvg_name"})

	// A BlockDevice whose device is gone is kept, not deleted, when it is not
	// Consumable (see BlockDeviceConditionMissing), and deleted only after the
	// configured retention. The gauge is what shows how many such records a node
	// holds now: on a node with dynamic LUN mapping a stuck count is the first
	// sign the deletion is not happening.
	// udev events of loop devices that are not the agent's, which the scanner
	// receives and drops without starting a pass (utils.IsForeignLoopEvent). On a
	// node with containerd's erofs snapshotter that is most of the block events it
	// gets, and the rate is what shows the filter is what keeps the agent idle.
	foreignLoopUdevEventsSkippedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "foreign_loop_udev_events_skipped_total",
		Help:      "Number of udev events about loop devices (or their partitions) not attached by this agent that the scanner received and did not start a discovery pass for.",
	}, []string{"node"})

	blockDevicesMissing = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "block_devices_missing",
		Help:      "Number of BlockDevice resources of the node with the Missing condition True, by the condition's reason. Counted after the agent deleted the ones past the retention, so what remains is waiting for it or is kept because an LVMVolumeGroup references it.",
	}, []string{"node", "reason"})
)

// thinPoolWriteStopped says why the kernel fails writes to a thin pool, one
// series per cause: out_of_metadata_space (read-only mode without needs_check:
// writes that need a new chunk or go to a chunk shared with a snapshot fail,
// and reads and writes to a chunk the volume alone maps pass; the kernel puts
// a pool in this mode when its metadata is full, but the mode does not prove
// it: a pool whose device-mapper table sets read_only reports it with the
// metadata not full), needs_check (the metadata needs a repair) and fail (LVM reports the
// pool failed: the kernel has failed the pool, or the kernel status of the
// pool cannot be read, which LVM reports the same way and which need not fail
// writes). A pool the pass measured, and one LVM reports failed or as needing
// a check, which the pass does not measure, have the series; a pool the pass
// could not read otherwise, or an inactive one, has none.
var thinPoolWriteStopped = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: namespace, Name: "thin_pool_write_stopped", Help: "1 when LVM reports a thin pool in a state in which the kernel fails writes to it, for the cause, 0 otherwise: out_of_metadata_space (read-only mode without needs_check: writes that need a new chunk or go to a chunk shared with a snapshot fail, and reads and writes to a chunk the volume alone maps pass; the kernel puts a pool in this mode when its metadata is full, but the mode does not prove it: a pool whose device-mapper table sets read_only reports it with the metadata not full), needs_check (the metadata needs a repair) or fail (LVM reports the pool failed, both when the kernel failed it and when the kernel status of the pool cannot be read, which need not fail writes). Published for a measured pool, and for a pool LVM reports failed or as needing a check, which the pass does not measure."}, []string{"node", "volume_group", "thin_pool", "cause"})

// thinPoolMetadataVerdictCritical is 1 while the metadata verdict of a pool is
// CriticalNotExtendable, and 0 while it is Normal: the verdict of its row of
// status.thinPools as the agent computes it on a pass, or, for a pool the
// agent does not find in lvs, after a restart above all, the verdict published
// in the status. A pool no measurement judges again — one the agent cannot
// measure, and one it measured from 80% occupied on a listing of the group
// that predates a command of the MetadataExtender — keeps a CriticalNotExtendable published for it
// until a measurement judges it again; a pool with any other verdict it
// cannot judge, Unknown, has no series (MetadataExtender.Publish).
var thinPoolMetadataVerdictCritical = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: namespace, Name: "thin_pool_metadata_verdict_critical", Help: "1 when the thin pool metadata are at least 80% occupied and cannot be extended by an extent (CriticalNotExtendable), 0 when they are Normal: the metadataVerdict the agent publishes for the pool. A CriticalNotExtendable stays while no measurement judges the pool again: the agent cannot measure it, or measures it at least 80% occupied before the free space of its Volume Group is read again after a metadata step for the occupancy or for a snapshot. No series while the verdict is Unknown."}, []string{"node", "volume_group", "thin_pool"})

// Causes of thinPoolWriteStopped.
const (
	WriteStoppedOutOfMetadataSpace = "out_of_metadata_space"
	WriteStoppedNeedsCheck         = "needs_check"
	WriteStoppedFail               = "fail"
)

var writeStoppedCauses = []string{WriteStoppedOutOfMetadataSpace, WriteStoppedNeedsCheck, WriteStoppedFail}

var thinPoolMetadataRequired = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: namespace, Name: "thin_pool_metadata_required_bytes", Help: "Unclamped metadata bytes required to cover the effective allocation limit."}, []string{"node", "volume_group", "thin_pool"})
var thinPoolMetadataDeficit = prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: namespace, Name: "thin_pool_metadata_deficit_bytes", Help: "Metadata bytes missing below what the allocations require while no step covers them, by cause: lvm_limit (whole extents below the LVM limit cannot reach the requirement), below_threshold (the metadata were measured less than 50% occupied, so no step is due), vg_free (no room for the step that is due or, for a pool not measured, for a step whose need is not known)."}, []string{"node", "volume_group", "thin_pool", "reason"})

// Causes of thinPoolMetadataDeficit, judged in this order: the requirement is
// out of reach of whole extents below the LVM limit, whatever room the Volume
// Group has (lvm_limit); the metadata were measured less than 50% occupied, so
// no step is due, whatever room the Volume Group has (below_threshold); the
// Volume Group has no room for the step that is due or, for a pool not
// measured, for a step whose need is not known (vg_free).
const (
	MetadataDeficitVGFree         = "vg_free"
	MetadataDeficitLVMLimit       = "lvm_limit"
	MetadataDeficitBelowThreshold = "below_threshold"
)

var metadataDeficitReasons = []string{MetadataDeficitVGFree, MetadataDeficitLVMLimit, MetadataDeficitBelowThreshold}
var thinPoolMetadataExtensions = prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: namespace, Name: "thin_pool_metadata_extensions_total", Help: "Thin pool metadata extension attempts by observed result."}, []string{"node", "volume_group", "thin_pool", "result"})

func init() {
	metrics.Registry.MustRegister(thinPoolMetadataRequired, thinPoolMetadataDeficit, thinPoolMetadataExtensions, thinPoolMetadataVerdictCritical, thinPoolWriteStopped)
	metrics.Registry.MustRegister(unreferencedVolumes, unreferencedVolumeSize)
	metrics.Registry.MustRegister(reconcilesCountTotal)
	metrics.Registry.MustRegister(reconcileDuration)
	metrics.Registry.MustRegister(utilsCommandsDuration)
	// Both of these are incremented in about forty places in this binary -- every
	// lvm and lsblk call goes through them -- and were never registered, so nothing
	// they counted left the process.
	metrics.Registry.MustRegister(utilsCommandsExecutionCount)
	metrics.Registry.MustRegister(utilsCommandsErrorsCount)
	metrics.Registry.MustRegister(apiMethodsDuration)
	metrics.Registry.MustRegister(apiMethodsExecutionCount)
	metrics.Registry.MustRegister(apiMethodsErrorsCount)
	metrics.Registry.MustRegister(noOperationalResourcesCount)
	metrics.Registry.MustRegister(lvmVolumeGroupSizeBytes)
	metrics.Registry.MustRegister(fileDeviceSizeLimitBytes)
	metrics.Registry.MustRegister(fileDeviceGrowTotal)
	metrics.Registry.MustRegister(lvmVolumeGroupFreeBytes)
	metrics.Registry.MustRegister(lvmVolumeGroupUsedBytes)
	metrics.Registry.MustRegister(lvmVolumeGroupUsedPercent)
	metrics.Registry.MustRegister(lvmThinPoolSizeBytes)
	metrics.Registry.MustRegister(lvmThinPoolUsedBytes)
	metrics.Registry.MustRegister(lvmThinPoolUsedPercent)
	metrics.Registry.MustRegister(lvmThinPoolMetadataUsedPercent)
	metrics.Registry.MustRegister(lvmLogicalVolumeSizeBytes)
	metrics.Registry.MustRegister(lvmLogicalVolumeUsedBytes)
	metrics.Registry.MustRegister(lvmLogicalVolumeUsedPercent)
	metrics.Registry.MustRegister(lvgVGSizeBytes)
	metrics.Registry.MustRegister(lvgVGFreeBytes)
	metrics.Registry.MustRegister(lvgDedicated)
	metrics.Registry.MustRegister(lvgThinPoolActualSizeBytes)
	metrics.Registry.MustRegister(lvgThinPoolAllocatedSizeBytes)
	metrics.Registry.MustRegister(lvgThinPoolUsedSizeBytes)
	metrics.Registry.MustRegister(lvgThinPoolAllocationLimitBytes)
	metrics.Registry.MustRegister(lvmActivationTotal)
	metrics.Registry.MustRegister(fileDeviceSizeBytes)
	metrics.Registry.MustRegister(fileDeviceUnbackedBytes)
	metrics.Registry.MustRegister(fileDevicesDirectoryFreeBytes)
	metrics.Registry.MustRegister(fileDevicesDirectoryAllocatedBytes)
	metrics.Registry.MustRegister(fileDevicesDirectoryTotalBytes)
	metrics.Registry.MustRegister(lvmVolumeGroupImportRefusedTotal)
	metrics.Registry.MustRegister(publishedBlockDevices)
	metrics.Registry.MustRegister(publishedDevicesDirectoryPresent)
	metrics.Registry.MustRegister(blockDevicesMissing)
	metrics.Registry.MustRegister(unreadableMultipathMaps)
	metrics.Registry.MustRegister(lvmScansAbandonedTotal)
	metrics.Registry.MustRegister(lvmScansOutstanding)
	metrics.Registry.MustRegister(lvmCommandsOutstanding)
	metrics.Registry.MustRegister(lvmInfo)
	metrics.Registry.MustRegister(thinPoolsUnreadable)
	metrics.Registry.MustRegister(thinPoolPassPublisherErrorsTotal)
	metrics.Registry.MustRegister(lvmChangesOutstanding)
	metrics.Registry.MustRegister(foreignLoopUdevEventsSkippedTotal)
}

type scannedVolume struct {
	thin bool
	uuid string
}

type Metrics struct {
	node string
	c    clock.Clock

	// State for tracking previous metrics to cleanup stale ones
	mu                sync.Mutex
	previousVGs       map[string]bool
	previousThinPools map[string]bool
	previousLVs       map[[2]string]scannedVolume
	previousLVGVGs    map[string]bool
	previousLVGTPs    map[string]bool
	previousFileDevs  map[string]bool
	previousFileDirs  map[string]bool
	// Series of the last measurement pass, apart from the LVM scan's.
	scanVolumes          map[[2]string]string
	passPools            map[string]bool
	passVolumes          map[[2]string]string
	passStopped          map[thinpoolusage.PoolKey]bool
	previousUnreferenced map[VolumeLocation]VolumeTotals
	previousSizeLimits   map[[2]string]bool
	// Reasons SetBlockDevicesMissing has published for this node, so a reason
	// that no longer occurs drops to zero instead of keeping its last count.
	missingReasons map[string]struct{}
}

func GetMetrics(nodeName string) *Metrics {
	// Most nodes have no foreign loop devices and never count an event, and a
	// query over a series that does not exist returns nothing instead of zero.
	foreignLoopUdevEventsSkippedTotal.WithLabelValues(nodeName)

	return &Metrics{
		node:              nodeName,
		c:                 clock.RealClock{},
		previousVGs:       make(map[string]bool),
		previousThinPools: make(map[string]bool),
		previousLVGVGs:    make(map[string]bool),
		previousLVGTPs:    make(map[string]bool),
		previousFileDevs:  make(map[string]bool),
		previousFileDirs:  make(map[string]bool),
		missingReasons:    make(map[string]struct{}),
	}
}

type VolumeLocation struct{ VG, ThinPool string }
type VolumeTotals struct{ Count, Bytes float64 }

func (m *Metrics) SetUnreferencedVolumes(totals map[VolumeLocation]VolumeTotals) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for loc := range m.previousUnreferenced {
		if _, ok := totals[loc]; !ok {
			unreferencedVolumes.DeleteLabelValues(m.node, loc.VG, loc.ThinPool)
			unreferencedVolumeSize.DeleteLabelValues(m.node, loc.VG, loc.ThinPool)
		}
	}
	for loc, total := range totals {
		unreferencedVolumes.WithLabelValues(m.node, loc.VG, loc.ThinPool).Set(total.Count)
		unreferencedVolumeSize.WithLabelValues(m.node, loc.VG, loc.ThinPool).Set(total.Bytes)
	}
	m.previousUnreferenced = totals
}

func (m *Metrics) GetEstimatedTimeInSeconds(since time.Time) float64 {
	return m.c.Since(since).Seconds()
}

func (m *Metrics) ReconcilesCountTotal(controllerName string) prometheus.Counter {
	return reconcilesCountTotal.WithLabelValues(m.node, controllerName)
}

func (m *Metrics) ReconcileDuration(controllerName string) prometheus.Observer {
	return reconcileDuration.WithLabelValues(m.node, controllerName)
}

func (m *Metrics) UtilsCommandsDuration(controllerName, command string) prometheus.Observer {
	return utilsCommandsDuration.WithLabelValues(m.node, controllerName, strings.ToLower(command))
}

func (m *Metrics) UtilsCommandsExecutionCount(controllerName, command string) prometheus.Counter {
	return utilsCommandsExecutionCount.WithLabelValues(m.node, controllerName, strings.ToLower(command))
}

func (m *Metrics) UtilsCommandsErrorsCount(controllerName, command string) prometheus.Counter {
	return utilsCommandsErrorsCount.WithLabelValues(m.node, controllerName, strings.ToLower(command))
}

func (m *Metrics) APIMethodsDuration(controllerName, method string) prometheus.Observer {
	return apiMethodsDuration.WithLabelValues(m.node, controllerName, strings.ToLower(method))
}

func (m *Metrics) APIMethodsExecutionCount(controllerName, method string) prometheus.Counter {
	return apiMethodsExecutionCount.WithLabelValues(m.node, controllerName, strings.ToLower(method))
}

func (m *Metrics) APIMethodsErrors(controllerName, method string) prometheus.Counter {
	return apiMethodsErrorsCount.WithLabelValues(m.node, controllerName, strings.ToLower(method))
}

func (m *Metrics) NoOperationalResourcesCount(resourceName string) prometheus.Gauge {
	return noOperationalResourcesCount.WithLabelValues(strings.ToLower(resourceName))
}

func (m *Metrics) LVMVolumeGroupSizeBytes(volumeGroup string) prometheus.Gauge {
	return lvmVolumeGroupSizeBytes.WithLabelValues(m.node, volumeGroup)
}

func (m *Metrics) LVMVolumeGroupFreeBytes(volumeGroup string) prometheus.Gauge {
	return lvmVolumeGroupFreeBytes.WithLabelValues(m.node, volumeGroup)
}

func (m *Metrics) LVMVolumeGroupUsedBytes(volumeGroup string) prometheus.Gauge {
	return lvmVolumeGroupUsedBytes.WithLabelValues(m.node, volumeGroup)
}

func (m *Metrics) LVMVolumeGroupUsedPercent(volumeGroup string) prometheus.Gauge {
	return lvmVolumeGroupUsedPercent.WithLabelValues(m.node, volumeGroup)
}

func (m *Metrics) LVMThinPoolSizeBytes(volumeGroup, thinPool string) prometheus.Gauge {
	return lvmThinPoolSizeBytes.WithLabelValues(m.node, volumeGroup, thinPool)
}

func (m *Metrics) LVMThinPoolUsedBytes(volumeGroup, thinPool string) prometheus.Gauge {
	return lvmThinPoolUsedBytes.WithLabelValues(m.node, volumeGroup, thinPool)
}

func (m *Metrics) LVMThinPoolUsedPercent(volumeGroup, thinPool string) prometheus.Gauge {
	return lvmThinPoolUsedPercent.WithLabelValues(m.node, volumeGroup, thinPool)
}

func (m *Metrics) LVMThinPoolMetadataUsedPercent(volumeGroup, thinPool string) prometheus.Gauge {
	return lvmThinPoolMetadataUsedPercent.WithLabelValues(m.node, volumeGroup, thinPool)
}

func (m *Metrics) LVMLogicalVolumeSizeBytes(volumeGroup, logicalVolume string) prometheus.Gauge {
	return lvmLogicalVolumeSizeBytes.WithLabelValues(m.node, volumeGroup, logicalVolume)
}

func (m *Metrics) LVMLogicalVolumeUsedBytes(volumeGroup, logicalVolume string) prometheus.Gauge {
	return lvmLogicalVolumeUsedBytes.WithLabelValues(m.node, volumeGroup, logicalVolume)
}

func (m *Metrics) LVMLogicalVolumeUsedPercent(volumeGroup, logicalVolume string) prometheus.Gauge {
	return lvmLogicalVolumeUsedPercent.WithLabelValues(m.node, volumeGroup, logicalVolume)
}

func (m *Metrics) LVGVGSizeBytes(lvgName, volumeGroup string) prometheus.Gauge {
	return lvgVGSizeBytes.WithLabelValues(m.node, lvgName, volumeGroup)
}

func (m *Metrics) LVGVGFreeBytes(lvgName, volumeGroup string) prometheus.Gauge {
	return lvgVGFreeBytes.WithLabelValues(m.node, lvgName, volumeGroup)
}

func (m *Metrics) LVGDedicated(lvgName, volumeGroup string) prometheus.Gauge {
	return lvgDedicated.WithLabelValues(m.node, lvgName, volumeGroup)
}

func (m *Metrics) LVGThinPoolActualSizeBytes(lvgName, volumeGroup, thinPool string) prometheus.Gauge {
	return lvgThinPoolActualSizeBytes.WithLabelValues(m.node, lvgName, volumeGroup, thinPool)
}

func (m *Metrics) LVGThinPoolAllocatedSizeBytes(lvgName, volumeGroup, thinPool string) prometheus.Gauge {
	return lvgThinPoolAllocatedSizeBytes.WithLabelValues(m.node, lvgName, volumeGroup, thinPool)
}

func (m *Metrics) LVGThinPoolUsedSizeBytes(lvgName, volumeGroup, thinPool string) prometheus.Gauge {
	return lvgThinPoolUsedSizeBytes.WithLabelValues(m.node, lvgName, volumeGroup, thinPool)
}

func (m *Metrics) LVGThinPoolAllocationLimitBytes(lvgName, volumeGroup, thinPool string) prometheus.Gauge {
	return lvgThinPoolAllocationLimitBytes.WithLabelValues(m.node, lvgName, volumeGroup, thinPool)
}

// SetPublishedBlockDevices publishes the size of the published-devices set and
// whether kubelet's publish directory was there to read.
func (m *Metrics) SetPublishedBlockDevices(count int, directoryPresent bool) {
	publishedBlockDevices.WithLabelValues(m.node).Set(float64(count))
	present := 0.0
	if directoryPresent {
		present = 1
	}
	publishedDevicesDirectoryPresent.WithLabelValues(m.node).Set(present)
}

// SetUnreadableMultipathMaps publishes how many multipath maps on the node the
// agent's lvm commands reject because reading them would block.
func (m *Metrics) SetUnreadableMultipathMaps(count int) {
	unreadableMultipathMaps.WithLabelValues(m.node).Set(float64(count))
}

// LVMScanAbandoned counts a pvs/vgs/lvs scan the agent left running at its
// deadline instead of killing it.
func (m *Metrics) LVMScanAbandoned(command string) {
	lvmScansAbandonedTotal.WithLabelValues(m.node, command).Inc()
}

// ForeignLoopUdevEventSkipped counts a udev event of a foreign loop device the
// scanner dropped without a pass.
func (m *Metrics) ForeignLoopUdevEventSkipped() {
	foreignLoopUdevEventsSkippedTotal.WithLabelValues(m.node).Inc()
}

// SetLVMScanOutstanding publishes whether an abandoned scan of the given kind
// is still running on the node.
func (m *Metrics) SetLVMScanOutstanding(command string, outstanding bool) {
	v := 0.0
	if outstanding {
		v = 1
	}
	lvmScansOutstanding.WithLabelValues(m.node, command).Set(v)
}

// SetLVMChangeOutstanding is SetLVMScanOutstanding for the commands that change LVM.
func (m *Metrics) SetLVMChangeOutstanding(command string, outstanding bool) {
	v := 0.0
	if outstanding {
		v = 1
	}
	lvmChangesOutstanding.WithLabelValues(m.node, command).Set(v)
}

// SetBlockDevicesMissing publishes how many of the node's BlockDevices are
// Missing=True, by reason. A reason published before and absent from byReason
// is set to zero rather than deleted, so `> 0` alerts resolve instead of going
// stale on an absent series.
func (m *Metrics) SetBlockDevicesMissing(byReason map[string]int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for reason := range m.missingReasons {
		if _, ok := byReason[reason]; !ok {
			blockDevicesMissing.WithLabelValues(m.node, reason).Set(0)
		}
	}
	for reason, count := range byReason {
		blockDevicesMissing.WithLabelValues(m.node, reason).Set(float64(count))
		m.missingReasons[reason] = struct{}{}
	}
}

func (m *Metrics) LVMActivationTotal(volumeGroup, result string) prometheus.Counter {
	return lvmActivationTotal.WithLabelValues(m.node, volumeGroup, result)
}

// LVMVolumeGroupImportRefusedTotal counts a Volume Group the discoverer will not
// import, whichever of the two reasons it has: the name its owner tag claims is
// already taken by another LVMVolumeGroup, or one of its Physical Volumes has no
// BlockDevice yet and a selector derived now would not cover the whole group.
//
// lvgName is the name the import would have used — in the first case, the
// LVMVolumeGroup that already holds it — so an operator reading the metric has
// both ends of the conflict without going to the node's log.
//
// It must be a name somebody chose, and callers are responsible for that: a
// Volume Group with no owner tag is given a generated name, minted afresh on
// every discovery pass, and a label that changes every pass is a new time series
// every pass, retained for the lifetime of the process. Pass "" instead —
// LVMVolumeGroupCandidate.LVMVGNameGenerated says which case it is.
//
// Both are counted because both can be permanent: a tag on two Volume Groups is
// not going to resolve itself, and a Physical Volume excluded by a
// BlockDeviceFilter never becomes a BlockDevice. Counting one and not the other
// would make "the agent can see a Volume Group it will not adopt" alertable only
// half the time.
//
// And because both can be permanent, callers must increment when the refusal
// appears or changes, not on every pass that finds it still holding — the same
// rule, and the same condition, their log lines are gated on. The discoverer runs
// on every udev event, so a per-pass increment would keep increase(…[1h]) non-zero
// for as long as a deliberate BlockDeviceFilter exclusion stands, which is this
// counter's own alert firing on a decision somebody made on purpose.
func (m *Metrics) LVMVolumeGroupImportRefusedTotal(volumeGroup, lvgName string) prometheus.Counter {
	return lvmVolumeGroupImportRefusedTotal.WithLabelValues(m.node, volumeGroup, lvgName)
}

// isThinPool determines if an LVM logical volume is a thin pool
func isThinPool(lv internal.LVData) bool {
	return len(lv.LVAttr) > 0 && lv.LVAttr[0] == 't'
}

func isThinVolume(lv internal.LVData) bool {
	return len(lv.LVAttr) > 0 && lv.LVAttr[0] == 'V'
}

// UpdateLVMMetrics updates metrics for LVM volume groups, thin pools, and logical volumes.
// Only VGs and LVs that belong to managed VGs (from LVMVolumeGroup resources) are included.
// Returns collected parsing errors that should be logged by the caller.
func (m *Metrics) UpdateLVMMetrics(vgs []internal.VGData, lvs []internal.LVData, managedVGs map[string]struct{}) []error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var errs []error

	// Track current VGs to remove metrics for deleted ones
	currentVGs := make(map[string]bool)

	for _, vg := range vgs {
		// Skip VGs that are not managed by LVMVolumeGroup resources
		if _, managed := managedVGs[vg.VGName]; !managed {
			continue
		}

		key := m.node + ":" + vg.VGName
		currentVGs[key] = true

		// Update size metric
		sizeBytes := float64(vg.VGSize.Value())
		m.LVMVolumeGroupSizeBytes(vg.VGName).Set(sizeBytes)

		// Update free bytes metric
		freeBytes := float64(vg.VGFree.Value())
		m.LVMVolumeGroupFreeBytes(vg.VGName).Set(freeBytes)

		// Calculate and update used bytes and percent
		usedBytes := sizeBytes - freeBytes
		var usedPercent float64
		if sizeBytes > 0 {
			usedPercent = (usedBytes / sizeBytes) * 100.0
		}

		m.LVMVolumeGroupUsedBytes(vg.VGName).Set(usedBytes)
		m.LVMVolumeGroupUsedPercent(vg.VGName).Set(usedPercent)
	}

	// Remove stale VG metrics
	for key := range m.previousVGs {
		if !currentVGs[key] {
			parts := strings.SplitN(key, ":", 2)
			if len(parts) == 2 {
				lvmVolumeGroupSizeBytes.DeleteLabelValues(parts[0], parts[1])
				lvmVolumeGroupFreeBytes.DeleteLabelValues(parts[0], parts[1])
				lvmVolumeGroupUsedBytes.DeleteLabelValues(parts[0], parts[1])
				lvmVolumeGroupUsedPercent.DeleteLabelValues(parts[0], parts[1])
			}
		}
	}
	m.previousVGs = currentVGs

	// Update metrics for thin pools and logical volumes
	currentThinPools := make(map[string]bool)
	if m.passVolumes == nil {
		m.scanVolumes = map[[2]string]string{}
	}
	currentLVs := make(map[[2]string]scannedVolume)

	for _, lv := range lvs {
		// Skip LVs that belong to VGs not managed by LVMVolumeGroup resources
		if _, managed := managedVGs[lv.VGName]; !managed {
			continue
		}

		// Skip internal LVM volumes (they start with [ and end with ])
		if strings.HasPrefix(lv.LVName, "[") && strings.HasSuffix(lv.LVName, "]") {
			continue
		}

		lvKey := m.node + ":" + lv.VGName + ":" + lv.LVName

		if isThinPool(lv) {
			// Process thin pools
			currentThinPools[lvKey] = true

			// Update size metric
			sizeBytes := float64(lv.LVSize.Value())
			m.LVMThinPoolSizeBytes(lv.VGName, lv.LVName).Set(sizeBytes)

			// Once the first measurement pass has run, it owns occupancy.
			if m.passPools != nil {
				continue
			}
			var usedBytes float64
			var usedPercent float64
			dataKnown := false
			var metadataUsedPercent float64
			metadataKnown := false

			if lv.DataPercent != "" {
				dataPercent, err := strconv.ParseFloat(lv.DataPercent, 64)
				if err != nil {
					errs = append(errs, fmt.Errorf("failed to parse DataPercent %q for thin pool %s/%s: %w",
						lv.DataPercent, lv.VGName, lv.LVName, err))
				} else {
					usedPercent = dataPercent
					usedBytes = sizeBytes * dataPercent / 100.0
					dataKnown = true
				}
			}

			if lv.MetadataPercent != "" {
				metadataPercent, err := strconv.ParseFloat(lv.MetadataPercent, 64)
				if err != nil {
					errs = append(errs, fmt.Errorf("failed to parse MetadataPercent %q for thin pool %s/%s: %w",
						lv.MetadataPercent, lv.VGName, lv.LVName, err))
				} else {
					metadataUsedPercent = metadataPercent
					metadataKnown = true
				}
			}

			// LVM reports no figures for a pool it cannot read, an inactive one included,
			// and a figure that does not parse is as good as none. Publishing 0 for it
			// would read as an empty pool or metadata volume and silence the alert on it;
			// no series says "unknown".
			if dataKnown {
				m.LVMThinPoolUsedBytes(lv.VGName, lv.LVName).Set(usedBytes)
				m.LVMThinPoolUsedPercent(lv.VGName, lv.LVName).Set(usedPercent)
			} else {
				lvmThinPoolUsedBytes.DeleteLabelValues(m.node, lv.VGName, lv.LVName)
				lvmThinPoolUsedPercent.DeleteLabelValues(m.node, lv.VGName, lv.LVName)
			}
			if metadataKnown {
				m.LVMThinPoolMetadataUsedPercent(lv.VGName, lv.LVName).Set(metadataUsedPercent)
			} else {
				lvmThinPoolMetadataUsedPercent.DeleteLabelValues(m.node, lv.VGName, lv.LVName)
			}
		} else {
			// Process regular logical volumes (both thick and thin)
			key := [2]string{lv.VGName, lv.LVName}
			thin := isThinVolume(lv)
			currentLVs[key] = scannedVolume{thin: thin, uuid: lv.LVUuid}

			// Update size metric
			sizeBytes := float64(lv.LVSize.Value())
			m.LVMLogicalVolumeSizeBytes(lv.VGName, lv.LVName).Set(sizeBytes)

			if thin {
				if m.passVolumes != nil {
					// The labels may now name a different LV. Clear occupancy
					// until the pass measures the LV the scan just saw.
					if uuid, measured := m.passVolumes[key]; !measured || uuid == "" || uuid != lv.LVUuid {
						lvmLogicalVolumeUsedBytes.DeleteLabelValues(m.node, lv.VGName, lv.LVName)
						lvmLogicalVolumeUsedPercent.DeleteLabelValues(m.node, lv.VGName, lv.LVName)
						delete(m.passVolumes, key)
					}
					continue
				}
				m.scanVolumes[key] = lv.LVUuid
			} else {
				// The scan now owns occupancy at these labels.
				delete(m.passVolumes, key)
			}
			var usedBytes float64
			var usedPercent float64
			usedKnown := false

			switch {
			case lv.DataPercent != "":
				dataPercent, err := strconv.ParseFloat(lv.DataPercent, 64)
				if err != nil {
					errs = append(errs, fmt.Errorf("failed to parse DataPercent %q for LV %s/%s: %w",
						lv.DataPercent, lv.VGName, lv.LVName, err))
				} else {
					usedPercent = dataPercent
					usedBytes = sizeBytes * dataPercent / 100.0
					usedKnown = true
				}
			case !thin:
				// Thick volume - 100% of allocated size is used
				usedBytes = sizeBytes
				usedPercent = 100.0
				usedKnown = true
			}

			// A thin volume without a figure is not measured, usually because it is
			// inactive: it is neither empty nor full, so it has no used series.
			if usedKnown {
				m.LVMLogicalVolumeUsedBytes(lv.VGName, lv.LVName).Set(usedBytes)
				m.LVMLogicalVolumeUsedPercent(lv.VGName, lv.LVName).Set(usedPercent)
			} else {
				lvmLogicalVolumeUsedBytes.DeleteLabelValues(m.node, lv.VGName, lv.LVName)
				lvmLogicalVolumeUsedPercent.DeleteLabelValues(m.node, lv.VGName, lv.LVName)
			}
		}
	}

	// Remove stale thin pool metrics
	for key := range m.previousThinPools {
		if !currentThinPools[key] {
			parts := strings.SplitN(key, ":", 3)
			if len(parts) == 3 {
				lvmThinPoolSizeBytes.DeleteLabelValues(parts[0], parts[1], parts[2])
				lvmThinPoolUsedBytes.DeleteLabelValues(parts[0], parts[1], parts[2])
				lvmThinPoolUsedPercent.DeleteLabelValues(parts[0], parts[1], parts[2])
				lvmThinPoolMetadataUsedPercent.DeleteLabelValues(parts[0], parts[1], parts[2])
			}
		}
	}
	m.previousThinPools = currentThinPools

	// Remove stale LV metrics
	for key := range m.previousLVs {
		if _, ok := currentLVs[key]; !ok {
			lvmLogicalVolumeSizeBytes.DeleteLabelValues(m.node, key[0], key[1])
			lvmLogicalVolumeUsedBytes.DeleteLabelValues(m.node, key[0], key[1])
			lvmLogicalVolumeUsedPercent.DeleteLabelValues(m.node, key[0], key[1])
			delete(m.passVolumes, key)
		}
	}
	m.previousLVs = currentLVs

	return errs
}

// UpdateLVGStatusMetrics updates metrics based on LVMVolumeGroup resource status.
// This includes VG size/free and thin pool actual/allocated sizes from the LVG status.
// Returns collected parsing errors that should be logged by the caller.
func (m *Metrics) UpdateLVGStatusMetrics(lvgs map[string]v1alpha1.LVMVolumeGroup) []error {
	var errs []error

	currentLVGVGs := make(map[string]bool)
	currentLVGTPs := make(map[string]bool)

	for _, lvg := range lvgs {
		vgName := lvg.Spec.ActualVGNameOnTheNode

		// Skip LVGs that don't have VG created yet
		if vgName == "" {
			continue
		}

		vgKey := m.node + ":" + lvg.Name + ":" + vgName
		currentLVGVGs[vgKey] = true

		// Update VG metrics from LVG status
		m.LVGVGSizeBytes(lvg.Name, vgName).Set(float64(lvg.Status.VGSize.Value()))
		m.LVGVGFreeBytes(lvg.Name, vgName).Set(float64(lvg.Status.VGFree.Value()))
		if lvg.Annotations[v1alpha1.DedicatedVolumeGroupAnnotation] == v1alpha1.DedicatedVolumeGroupValue {
			m.LVGDedicated(lvg.Name, vgName).Set(1)
		} else {
			lvgDedicated.DeleteLabelValues(m.node, lvg.Name, vgName)
		}

		// Update thin pool metrics from LVG status
		for _, tp := range lvg.Status.ThinPools {
			tpKey := m.node + ":" + lvg.Name + ":" + vgName + ":" + tp.Name
			currentLVGTPs[tpKey] = true

			actualSize := float64(tp.ActualSize.Value())
			m.LVGThinPoolActualSizeBytes(lvg.Name, vgName, tp.Name).Set(actualSize)
			m.LVGThinPoolAllocatedSizeBytes(lvg.Name, vgName, tp.Name).Set(float64(tp.AllocatedSize.Value()))
			m.LVGThinPoolUsedSizeBytes(lvg.Name, vgName, tp.Name).Set(float64(tp.UsedSize.Value()))

			// Calculate allocation limit in bytes: actualSize * allocationLimit / 100
			// AllocationLimit is stored as "150%" string, default is 150%
			allocationLimitPercent := 150.0 // default value
			if tp.AllocationLimit != "" {
				limitStr := strings.TrimSuffix(tp.AllocationLimit, "%")
				parsed, err := strconv.ParseFloat(limitStr, 64)
				if err != nil {
					errs = append(errs, fmt.Errorf("failed to parse AllocationLimit %q for thin pool %s in LVG %s: %w",
						tp.AllocationLimit, tp.Name, lvg.Name, err))
					// Keep default value of 150%
				} else {
					allocationLimitPercent = parsed
				}
			}
			allocationLimitBytes := actualSize * allocationLimitPercent / 100.0
			m.LVGThinPoolAllocationLimitBytes(lvg.Name, vgName, tp.Name).Set(allocationLimitBytes)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Remove stale LVG VG metrics
	for key := range m.previousLVGVGs {
		if !currentLVGVGs[key] {
			parts := strings.SplitN(key, ":", 3)
			if len(parts) == 3 {
				lvgVGSizeBytes.DeleteLabelValues(parts[0], parts[1], parts[2])
				lvgVGFreeBytes.DeleteLabelValues(parts[0], parts[1], parts[2])
				lvgDedicated.DeleteLabelValues(parts[0], parts[1], parts[2])
			}
		}
	}
	m.previousLVGVGs = currentLVGVGs

	// Remove stale LVG thin pool metrics
	for key := range m.previousLVGTPs {
		if !currentLVGTPs[key] {
			parts := strings.SplitN(key, ":", 4)
			if len(parts) == 4 {
				lvgThinPoolActualSizeBytes.DeleteLabelValues(parts[0], parts[1], parts[2], parts[3])
				lvgThinPoolAllocatedSizeBytes.DeleteLabelValues(parts[0], parts[1], parts[2], parts[3])
				lvgThinPoolUsedSizeBytes.DeleteLabelValues(parts[0], parts[1], parts[2], parts[3])
				lvgThinPoolAllocationLimitBytes.DeleteLabelValues(parts[0], parts[1], parts[2], parts[3])
			}
		}
	}
	m.previousLVGTPs = currentLVGTPs

	return errs
}

// FileDeviceDirectoryUsage is one directory's worth of backing-file accounting,
// as observed on the node.
type FileDeviceDirectoryUsage struct {
	Directory string
	// FreeBytes is what the filesystem holding the directory has left. Zero when
	// the agent could not read it this cycle; the caller reports the error and
	// the previous sample is left standing rather than replaced with a false 0.
	FreeBytes int64
	// TotalBytes is the size of that filesystem. Free alone cannot be compared
	// against either the agent's reserve or kubelet's eviction threshold, since
	// both are shares of the whole.
	TotalBytes int64
	Known      bool
	// AllocatedBytes is the total size of the backing files this module put there.
	AllocatedBytes int64
}

// FileDeviceBacking is how much of one backing file is not backed by the
// filesystem, as the last discovery pass left it.
type FileDeviceBacking struct {
	LVGName       string
	VGName        string
	FileDevice    string
	UnbackedBytes int64
}

// UpdateFileDeviceMetrics publishes per-file-device sizes and, per directory,
// how much of the filesystem the module has taken and how much is left.
//
// Backing files are preallocated, so a file-backed Volume Group holds a fixed
// share of a filesystem the module does not own — usually the node's root. The
// agent refuses to create a file larger than the free space at provisioning
// time, but nothing watches that filesystem afterwards, and anything else on the
// node can fill it. That failure is node-level (kubelet DiskPressure eviction),
// so it needs to be visible before it happens rather than diagnosed after.
//
// backing carries the unbacked bytes of the file devices that were measured this
// pass; a file device missing from it keeps its previous sample.
// FileDeviceGrowth counts one growth attempt of an OnDemand file device.
func (m *Metrics) FileDeviceGrowth(lvgName, result string) {
	fileDeviceGrowTotal.WithLabelValues(m.node, lvgName, result).Inc()
}

// SetFileDeviceSizeLimits publishes the sizeLimit of every OnDemand file device
// of the node, keyed by LVMVolumeGroup name and entry name, and drops the ones
// that are gone.
func (m *Metrics) SetFileDeviceSizeLimits(limits map[[2]string]int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, v := range limits {
		fileDeviceSizeLimitBytes.WithLabelValues(m.node, key[0], key[1]).Set(float64(v))
	}
	for key := range m.previousSizeLimits {
		if _, ok := limits[key]; !ok {
			fileDeviceSizeLimitBytes.DeleteLabelValues(m.node, key[0], key[1])
		}
	}
	m.previousSizeLimits = make(map[[2]string]bool, len(limits))
	for key := range limits {
		m.previousSizeLimits[key] = true
	}
}

func (m *Metrics) UpdateFileDeviceMetrics(lvgs map[string]v1alpha1.LVMVolumeGroup, usage []FileDeviceDirectoryUsage, backing []FileDeviceBacking) {
	currentDevs := make(map[string]bool)
	currentDirs := make(map[string]bool)

	for _, lvg := range lvgs {
		vgName := lvg.Spec.ActualVGNameOnTheNode
		if vgName == "" {
			continue
		}
		for _, node := range lvg.Status.Nodes {
			if node.Name != m.node {
				continue
			}
			for _, fd := range node.FileDevices {
				if fd.Name == "" {
					continue
				}
				currentDevs[m.node+":"+lvg.Name+":"+vgName+":"+fd.Name] = true
				fileDeviceSizeBytes.WithLabelValues(m.node, lvg.Name, vgName, fd.Name).
					Set(float64(fd.Size.Value()))
			}
		}
	}

	for _, b := range backing {
		if !currentDevs[m.node+":"+b.LVGName+":"+b.VGName+":"+b.FileDevice] {
			continue
		}
		fileDeviceUnbackedBytes.WithLabelValues(m.node, b.LVGName, b.VGName, b.FileDevice).
			Set(float64(b.UnbackedBytes))
	}

	for _, u := range usage {
		currentDirs[m.node+":"+u.Directory] = true
		fileDevicesDirectoryAllocatedBytes.WithLabelValues(m.node, u.Directory).
			Set(float64(u.AllocatedBytes))
		if u.Known {
			fileDevicesDirectoryFreeBytes.WithLabelValues(m.node, u.Directory).
				Set(float64(u.FreeBytes))
			fileDevicesDirectoryTotalBytes.WithLabelValues(m.node, u.Directory).
				Set(float64(u.TotalBytes))
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for key := range m.previousFileDevs {
		if !currentDevs[key] {
			if parts := strings.SplitN(key, ":", 4); len(parts) == 4 {
				fileDeviceSizeBytes.DeleteLabelValues(parts[0], parts[1], parts[2], parts[3])
				fileDeviceUnbackedBytes.DeleteLabelValues(parts[0], parts[1], parts[2], parts[3])
			}
		}
	}
	m.previousFileDevs = currentDevs

	for key := range m.previousFileDirs {
		if !currentDirs[key] {
			if parts := strings.SplitN(key, ":", 2); len(parts) == 2 {
				fileDevicesDirectoryFreeBytes.DeleteLabelValues(parts[0], parts[1])
				fileDevicesDirectoryTotalBytes.DeleteLabelValues(parts[0], parts[1])
				fileDevicesDirectoryAllocatedBytes.DeleteLabelValues(parts[0], parts[1])
			}
		}
	}
	m.previousFileDirs = currentDirs
}

// LVMCommandsOutstanding counts running non-scan commands, across all keys of a subcommand.
func (m *Metrics) LVMCommandsOutstanding(command string) prometheus.Gauge {
	return lvmCommandsOutstanding.WithLabelValues(m.node, command)
}

// SetLVMVersion publishes version as the version of the lvm the agent runs on
// the node, in place of any version published before.
func (m *Metrics) SetLVMVersion(version string) {
	lvmInfo.DeletePartialMatch(prometheus.Labels{"node": m.node})
	lvmInfo.WithLabelValues(m.node, version).Set(1)
}

func (m *Metrics) SetThinPoolsUnreadable(count int) {
	thinPoolsUnreadable.WithLabelValues(m.node).Set(float64(count))
}

// ThinPoolPassNeutralErrors returns the thinpoolusage.Sampler.OnNeutralError of the
// thin pool measurement pass: it logs the error of a publisher that does not
// hold readiness and counts it in
// sds_node_configurator_thin_pool_pass_publisher_errors_total by publisher.
func (m *Metrics) ThinPoolPassNeutralErrors(log logger.Logger) func(publisher string, err error) {
	return func(publisher string, err error) {
		log.Warn("a thin pool measurement pass publisher that does not hold readiness failed; the pass completed", logger.Err(err), slog.String("publisher", publisher))
		thinPoolPassPublisherErrorsTotal.WithLabelValues(m.node, publisher).Inc()
	}
}

// DeleteThinPoolMetadataBudget removes the series of one pool.
func (m *Metrics) DeleteThinPoolMetadataBudget(vg, pool string) {
	thinPoolMetadataExtensions.DeletePartialMatch(prometheus.Labels{"node": m.node, "volume_group": vg, "thin_pool": pool})
	thinPoolMetadataRequired.DeleteLabelValues(m.node, vg, pool)
	thinPoolMetadataVerdictCritical.DeleteLabelValues(m.node, vg, pool)
	for _, reason := range metadataDeficitReasons {
		thinPoolMetadataDeficit.DeleteLabelValues(m.node, vg, pool, reason)
	}
}

// DeleteThinPoolMetadataRequirement removes the requirement and deficit
// series of one pool, leaving its verdict series: a pool whose budget cannot
// be computed keeps its verdict.
func (m *Metrics) DeleteThinPoolMetadataRequirement(vg, pool string) {
	thinPoolMetadataRequired.DeleteLabelValues(m.node, vg, pool)
	for _, reason := range metadataDeficitReasons {
		thinPoolMetadataDeficit.DeleteLabelValues(m.node, vg, pool, reason)
	}
}

// ResetThinPoolMetadataBudgets removes every metadata budget series of the node.
func (m *Metrics) ResetThinPoolMetadataBudgets() {
	thinPoolMetadataExtensions.DeletePartialMatch(prometheus.Labels{"node": m.node})
	thinPoolMetadataRequired.DeletePartialMatch(prometheus.Labels{"node": m.node})
	thinPoolMetadataDeficit.DeletePartialMatch(prometheus.Labels{"node": m.node})
	thinPoolMetadataVerdictCritical.DeletePartialMatch(prometheus.Labels{"node": m.node})
}

// SetThinPoolMetadataBudget publishes what the metadata of a pool require
// and, for the cause of their deficit (one of the MetadataDeficit reasons,
// "" for none), how many bytes they miss; the series of the other causes are
// 0, so a changed cause leaves no series of the previous one behind.
func (m *Metrics) SetThinPoolMetadataBudget(vg, pool string, required *big.Int, cause string, metadata int64) {
	value, _ := new(big.Float).SetInt(required).Float64()
	thinPoolMetadataRequired.WithLabelValues(m.node, vg, pool).Set(value)
	for _, reason := range metadataDeficitReasons {
		missing := float64(0)
		if reason == cause {
			raw := new(big.Int).Sub(new(big.Int).Set(required), big.NewInt(metadata))
			if raw.Sign() > 0 {
				missing, _ = new(big.Float).SetInt(raw).Float64()
			}
		}
		thinPoolMetadataDeficit.WithLabelValues(m.node, vg, pool, reason).Set(missing)
	}
}

func (m *Metrics) ThinPoolMetadataExtension(vg, pool, result string) {
	thinPoolMetadataExtensions.WithLabelValues(m.node, vg, pool, result).Inc()
}

// DeleteThinPoolMetadataVerdictCritical removes the verdict series of one
// pool, leaving the rest of its budget series.
func (m *Metrics) DeleteThinPoolMetadataVerdictCritical(vg, pool string) {
	thinPoolMetadataVerdictCritical.DeleteLabelValues(m.node, vg, pool)
}

// SetThinPoolMetadataVerdictCritical publishes whether the metadata verdict of
// a pool, as MetadataExtender.Publish gathers it, is CriticalNotExtendable.
// DeleteThinPoolMetadataVerdictCritical and DeleteThinPoolMetadataBudget
// remove it.
func (m *Metrics) SetThinPoolMetadataVerdictCritical(vg, pool string, critical bool) {
	value := float64(0)
	if critical {
		value = 1
	}
	thinPoolMetadataVerdictCritical.WithLabelValues(m.node, vg, pool).Set(value)
}

// PoolOccupancy is the occupancy of a thin pool as the status of its
// LVMVolumeGroup records it: usedSize of actualSize, and metadataUsedSize of
// metadataSize.
type PoolOccupancy struct {
	UsedBytes, SizeBytes                 uint64
	MetadataUsedBytes, MetadataSizeBytes uint64
}

// PassPublisher publishes the occupancy figures and write-stop causes of every
// measurement pass. It never fails the pass.
type PassPublisher struct {
	Metrics *Metrics
	// Recorded returns the occupancy the LVMVolumeGroup statuses of the node
	// record for their thin pools, keyed by Volume Group and pool; a pool the
	// statuses hold no metadataUsedSize for is left out, and a failed read
	// returns none. It is called only for a pass with a pool that the pass
	// cannot measure and that has no series in this process; nil leaves such
	// a pool without series. See UpdateThinPoolPass.
	Recorded func(context.Context) map[thinpoolusage.PoolKey]PoolOccupancy
}

func (p PassPublisher) Publish(ctx context.Context, pass thinpoolusage.Pass) error {
	var recorded map[thinpoolusage.PoolKey]PoolOccupancy
	if p.Recorded != nil && p.Metrics.awaitsRecorded(pass) {
		recorded = p.Recorded(ctx)
	}
	p.Metrics.UpdateThinPoolPass(pass, recorded)
	return nil
}

// measurable tells whether a pass measured the occupancy of a pool: the pool is
// active, the pass read it, it has not failed, and it reports its totals.
func measurable(pool thinpoolusage.Pool) bool {
	st := pool.Status
	return pool.Active && pool.Error == "" && !st.Failed() && st.DataTotalBytes != 0 && st.MetadataTotalBytes != 0
}

// awaitsRecorded tells whether the pass has a pool it cannot measure and that
// has no occupancy series in this process.
func (m *Metrics) awaitsRecorded(pass thinpoolusage.Pass) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for key, pool := range pass.Pools {
		if !measurable(pool) && !m.passPools[key.VG+"\x00"+key.Pool] {
			return true
		}
	}
	return false
}

// UpdateThinPoolPass publishes the occupancy of thin pools and thin volumes from
// a measurement pass. The percentages are the ones LVM prints; the bytes are
// the upper bounds the pass takes from them (thinpoolusage.PoolStatus), of a
// volume no more than its size.
//
// A pool the pass lists but does not measure — it is suspended or needs a
// check, the pool is inactive or failed, or its figures cannot be read — keeps
// the occupancy series of its last measurement, and so do those of its volumes
// LVM still lists in it: a pool near full that turns unmeasured is still near
// full, and the alerts on its occupancy must not go out over that; for an
// unmeasured pool ThinPoolsUnreadable tells that the figures are not fresh. The
// series go when the pool is gone from the pass, which lists the thin pools the
// LVM scan reports in the Volume Groups of the LVMVolumeGroups of the node: the
// pool, its Volume Group or its LVMVolumeGroup was removed. A volume goes when
// LVM no longer lists it in its pool. An inactive or unmeasured volume of a
// measured pool has no series.
//
// The held figures live in this process. A pool the pass cannot measure and
// that has no series in it — after a restart of the agent, or once it is back
// in the pass — takes the series of the pool from recorded, the occupancy its
// LVMVolumeGroup status keeps from the last measurement the status recorded,
// which need not be the last one taken, its percentages of the sizes of the
// status (heldPercent), and holds them from then on like
// measured ones; the first measurement replaces them. A pool
// recorded holds nothing for, never measured, has no series. Recorded does not
// restore the series of its volumes: after a restart they have no series until
// the pool is measured, and the alerts on them, which read the last value over
// 10 minutes, hold the last one scraped for that long. Nor is the metadata
// verdict of the pool its concern: MetadataExtender publishes its series from
// the row of the pool in the status, which keeps a CriticalNotExtendable
// published for a pool without a measurement and holds Unknown otherwise.
//
// The write-stop causes are published for every pool the pass measured, and
// for a pool LVM reports failed or as needing a check, which the pass does not
// measure.
func (m *Metrics) UpdateThinPoolPass(pass thinpoolusage.Pass, recorded map[thinpoolusage.PoolKey]PoolOccupancy) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Retire startup observations even if a pool or a volume has
	// disappeared between the first scan and the first measurement.
	if m.passPools == nil {
		for key := range m.previousThinPools {
			parts := strings.SplitN(key, ":", 3)
			if len(parts) == 3 {
				lvmThinPoolUsedBytes.DeleteLabelValues(parts...)
				lvmThinPoolUsedPercent.DeleteLabelValues(parts...)
				lvmThinPoolMetadataUsedPercent.DeleteLabelValues(parts...)
			}
		}
		m.passVolumes = m.scanVolumes
		m.scanVolumes = nil
	}
	pools := map[string]bool{}
	volumes := map[[2]string]string{}
	for key, pool := range pass.Pools {
		read := pool.Active && (pool.Error == "" || pool.Status.NeedsCheck)
		for _, cause := range writeStoppedCauses {
			if !read {
				thinPoolWriteStopped.DeleteLabelValues(m.node, key.VG, key.Pool, cause)
				continue
			}
			stopped := false
			switch cause {
			case WriteStoppedOutOfMetadataSpace:
				stopped = pool.Status.Mode == "ro" && !pool.Status.NeedsCheck
			case WriteStoppedNeedsCheck:
				stopped = pool.Status.NeedsCheck
			case WriteStoppedFail:
				stopped = pool.Status.Failed()
			}
			value := float64(0)
			if stopped {
				value = 1
			}
			thinPoolWriteStopped.WithLabelValues(m.node, key.VG, key.Pool, cause).Set(value)
		}
		st := pool.Status
		if !measurable(pool) {
			// Held at the last measurement, the pool's and its volumes'.
			if m.passPools[key.VG+"\x00"+key.Pool] {
				pools[key.VG+"\x00"+key.Pool] = true
				for name, volume := range pool.Volumes {
					lvKey := [2]string{key.VG, name}
					if uuid := m.passVolumes[lvKey]; uuid != "" && uuid == volume.LV.LVUuid {
						volumes[lvKey] = uuid
					}
				}
				continue
			}
			// Or at the one the LVMVolumeGroup status keeps, the pool's alone.
			if rec, ok := recorded[key]; ok && rec.SizeBytes > 0 && rec.MetadataSizeBytes > 0 {
				pools[key.VG+"\x00"+key.Pool] = true
				m.LVMThinPoolUsedBytes(key.VG, key.Pool).Set(float64(rec.UsedBytes))
				m.LVMThinPoolUsedPercent(key.VG, key.Pool).Set(heldPercent(rec.UsedBytes, rec.SizeBytes))
				m.LVMThinPoolMetadataUsedPercent(key.VG, key.Pool).Set(heldPercent(rec.MetadataUsedBytes, thinpoolusage.MetadataCroppedCapacity(rec.MetadataSizeBytes)))
			}
			continue
		}
		pools[key.VG+"\x00"+key.Pool] = true
		m.LVMThinPoolUsedBytes(key.VG, key.Pool).Set(float64(st.DataUsedBytes))
		m.LVMThinPoolUsedPercent(key.VG, key.Pool).Set(printed(st.DataPercent))
		m.LVMThinPoolMetadataUsedPercent(key.VG, key.Pool).Set(printed(st.MetadataPercent))
		for name, volume := range pool.Volumes {
			if volume.UsedBytes == nil {
				continue
			}
			lvKey := [2]string{key.VG, name}
			if scanned, ok := m.previousLVs[lvKey]; ok && (!scanned.thin || scanned.uuid != volume.LV.LVUuid) {
				continue
			}
			volumes[lvKey] = volume.LV.LVUuid
			// The kernel counts the last chunk of the volume whole, past its
			// end when its size is not a multiple of the chunk; that part is
			// the pool's, and the bytes of the volume stop at its size. The
			// percentage is the one LVM prints, of the size rounded up to
			// whole chunks.
			usedBytes := *volume.UsedBytes
			if size := volume.LV.LVSize.Value(); size > 0 {
				usedBytes = min(usedBytes, uint64(size))
			}
			m.LVMLogicalVolumeUsedBytes(key.VG, name).Set(float64(usedBytes))
			m.LVMLogicalVolumeUsedPercent(key.VG, name).Set(printed(volume.Percent))
		}
	}
	for key := range m.passPools {
		if !pools[key] {
			vg, pool, _ := strings.Cut(key, "\x00")
			lvmThinPoolUsedBytes.DeleteLabelValues(m.node, vg, pool)
			lvmThinPoolUsedPercent.DeleteLabelValues(m.node, vg, pool)
			lvmThinPoolMetadataUsedPercent.DeleteLabelValues(m.node, vg, pool)
		}
	}
	for key := range m.passVolumes {
		if _, ok := volumes[key]; !ok {
			lvmLogicalVolumeUsedBytes.DeleteLabelValues(m.node, key[0], key[1])
			lvmLogicalVolumeUsedPercent.DeleteLabelValues(m.node, key[0], key[1])
		}
	}
	for key := range m.passStopped {
		if _, ok := pass.Pools[key]; !ok {
			for _, cause := range writeStoppedCauses {
				thinPoolWriteStopped.DeleteLabelValues(m.node, key.VG, key.Pool, cause)
			}
		}
	}
	m.passStopped = make(map[thinpoolusage.PoolKey]bool, len(pass.Pools))
	for key := range pass.Pools {
		m.passStopped[key] = true
	}
	m.passPools, m.passVolumes = pools, volumes
}

// heldPercent is the percentage an occupancy the status of a group keeps
// (PoolOccupancy) is published at: used of total, rounded up to hundredths and
// no more than 100. The occupancy the status keeps is at least the one of the
// measurement it recorded, whose percentage LVM printed rounded to two
// decimals; rounded up, its share of the total LVM printed it of is not below
// the percentage printed. The total is the one the status has, actualSize and
// metadataSize, which the agent publishes from its reads of LVM whether it
// measures the pool or not. The metadata of a pool are taken against the
// smaller of the capacities the kernel may address
// (thinpoolusage.MetadataCroppedCapacity). The measurement the status recorded
// is the last one whose write of the status the API server applied, which a
// write that returned an error may have been.
func heldPercent(used, total uint64) float64 {
	if total == 0 {
		return 0
	}
	hi, lo := bits.Mul64(used, 10000)
	if hi >= total {
		return 100
	}
	q, r := bits.Div64(hi, lo, total)
	if r != 0 {
		q++
	}
	return float64(min(q, 10000)) / 100
}

// printed is a percentage LVM printed, as a number.
func printed(p thinpoolusage.Percent) float64 {
	return float64(p) / 100
}
