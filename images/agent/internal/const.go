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

package internal

import (
	"regexp"
	"strings"
)

const (
	// LVGUpdateTriggerLabel if you change this value, you must change its value in controller/pkg/block_device_labels_watcher.go as well
	LVGUpdateTriggerLabel = "storage.deckhouse.io/update-trigger"

	PartType                     = "part"
	MultiPathType                = "mpath"
	MultipathNamePrefix          = "dev-mpath-"
	MultipathWWIDAnnotation      = "storage.deckhouse.io/multipath-wwid"
	CDROMDeviceType              = "rom"
	DRBDName                     = "/dev/drbd"
	RBDName                      = "/dev/rbd"
	NBDName                      = "/dev/nbd"
	LoopDeviceType               = "loop"
	LVMDeviceType                = "lvm"
	LVMFSType                    = "LVM2_member"
	MultiPathMemberFSType        = "mpath_member"
	SdsNodeConfiguratorFinalizer = "storage.deckhouse.io/sds-node-configurator"
	LVMVGHealthOperational       = "Operational"
	LVMVGHealthNonOperational    = "NonOperational"
	BlockDeviceValidSize         = "1G"
	NSENTERCmd                   = "/var/lib/deckhouse/sds/bin/nsenter"
	DMSetupCmd                   = "/var/lib/deckhouse/sds/bin/dmsetup"
	LSBLKCmd                     = "/var/lib/deckhouse/sds/bin/lsblk.dynamic"
	LVMCmd                       = "/var/lib/deckhouse/sds/bin/lvm"
	ThinDumpCmd                  = "thin_dump"

	// The commands below are the node's own, not the module's. Everything above
	// ships in the agent image under /var/lib/deckhouse/sds/bin precisely so the
	// agent does not depend on what the host happens to have installed;
	// spec.fileDevices cannot do the same, because attaching a loop device and
	// preallocating a file have to happen in PID 1's mount namespace with the
	// host's own tooling.
	//
	// They are named here rather than spelled out at each call site for the same
	// reason the four above are: a path that appears seven times as a literal is
	// a path nobody can move.
	//
	// LosetupCmd carries the only hard version requirement the feature adds:
	// `--nooverlap` is util-linux 2.29 (2016) or newer. On an older host every
	// provisioning attempt fails with "unrecognized option", which reaches the
	// operator as a bare FileDeviceNotApplied. See docs/FAQ.md.
	LosetupCmd   = "/sbin/losetup"
	FallocateCmd = "/usr/bin/fallocate"
	StatCmd      = "/usr/bin/stat"
	MkdirCmd     = "/bin/mkdir"
	RmCmd        = "/bin/rm"

	// LVMGlobalFilter is passed via `lvm --config` for every LVM
	// subcommand the agent runs. It rejects canonical names of block
	// devices that always belong to a foreign storage layer (Ceph RBD,
	// DRBD, NBD) so lvm does not even read PV labels from them
	// when udev integration is unavailable.
	//
	// Loop devices are rejected too, and this filter is therefore the
	// FALLBACK form — the one used when the agent owns no loop device.
	// Build the filter through LVMGlobalFilterAcceptingLoops instead
	// wherever the agent's own file-backed devices have to be visible;
	// utils.LVMGlobalFilterForOwnedLoops does that from the registry of
	// loops the agent attached itself.
	//
	// Why the loop rule has to be here at all: on a hypervisor /dev/loopN
	// is a block-mode PersistentVolume handed to a virtual machine, and
	// the LVM inside it is the guest's. Without the rule the agent reads
	// the guests' Volume Groups as if they were the node's — the guests'
	// names collide with each other and with the node's own, lvm then
	// warns about that on every single invocation and archives metadata
	// on reads, and the node's own storage goes offline through channels
	// that have nothing to do with adoption. The module's own
	// NodeGroupConfiguration already puts this rule in the host's
	// /etc/lvm/lvm.conf; the agent's --config overrides that file, so
	// dropping the rule here silently un-does the node configuration the
	// module itself shipped.
	//
	// There is intentionally no blanket "a|.*|" accept rule. When a
	// device matches none of the reject patterns, LVM accepts it by
	// default. Adding an explicit accept-all rule would override LVM's
	// built-in device filter and cause it to scan non-standard paths
	// (e.g. /dev/disk/by-diskseq/*), surfacing duplicate VG names when
	// the same PV is visible through multiple aliases and breaking
	// commands like lvremove that address LVs by VG name.
	//
	// The authoritative foreign-PV filter (FilterForeignPVs) still runs
	// after lvm returns and catches any PVs that slip through
	// via /dev/block/MAJ:MIN or /dev/disk/by-id/... aliases.
	LVMGlobalFilter = `devices/global_filter=[` + lvmForeignDeviceRejects + `]`

	// lvmForeignDeviceRejects is the reject-rule body shared by every form
	// of the filter. Order matters only against the accept rules that may
	// precede it: LVM takes the first matching rule.
	//
	// /dev/mapper/shlun-* are the device-mapper stacks csi-scsi-generic
	// builds over its shared LUNs: a thin pool per volume and the volume,
	// snapshot and standby devices on it, each carrying whatever a guest
	// put inside -- Volume Groups included. csi-scsi-generic's own
	// NodeGroupConfiguration rejects them in the host's lvm.conf, and this
	// --config overrides that file too: without the rule here a
	// `vgchange -ay` for a node's Volume Group of the same name activated
	// a guest's thin pool on the host and held the guest's volume open,
	// so that its node could neither tear it down nor migrate it away.
	lvmForeignDeviceRejects = `"r|^/dev/rbd|","r|^/dev/drbd|","r|^/dev/nbd|","r|^/dev/loop|","r|^/dev/mapper/shlun-|"`

	// LVMArchiveRetention caps the size of /etc/lvm/archive: keep at
	// most the last 10 metadata snapshots and at most 7 days of history.
	// This only affects new metadata-changing operations; existing
	// archives must be pruned manually on impacted nodes.
	LVMArchiveRetention = `backup/retain_min=10 backup/retain_days=7`

	// LVMLogFormat fixes the format of the messages lvm logs to its own
	// defaults: two spaces in front of each, no name of the command, no
	// indent. The agent tells outcomes apart by the lines lvm prints to stderr
	// (a refusal for want of room, a resize that changed nothing, the warning
	// of a duplicate Volume Group name) and reads them as starting with
	// whitespace, so these three settings must not come from lvm.conf of the
	// node: a log/prefix set there would come before every such line, and
	// they would not be recognized. The other settings of the log section are
	// not fixed. command_names=0 is given although, by the source of lvm2
	// 2.03.42, --config already resets it in the command itself: the
	// processes lvm starts read it again from the configuration.
	LVMLogFormat = `log/prefix="  " log/command_names=0 log/indent=0`

	// LVMScanLVs keeps lvm from looking for Physical Volumes inside Logical
	// Volumes. It is LVM's own default, and it is what keeps a guest's Physical
	// Volume inside a local volume this cluster handed to a virtual machine (an
	// LV of sds-local-volume, published as a block volume) out of the node's view.
	// Pinned in the agent's --config so a node whose lvm.conf says otherwise does
	// not silently reopen that case.
	LVMScanLVs = `devices/scan_lvs=0`

	// LVMThinTools points lvm at the thin-provisioning-tools the module installs on the node.
	LVMThinTools = `global/thin_check_executable="` + HostThinCheckCmd + `"` +
		` global/thin_dump_executable="` + HostThinDumpCmd + `"` +
		` global/thin_repair_executable="` + HostThinRepairCmd + `"`

	HostThinCheckCmd  = "/var/lib/deckhouse/sds/bin/thin_check"
	HostThinDumpCmd   = "/var/lib/deckhouse/sds/bin/thin_dump"
	HostThinRepairCmd = "/var/lib/deckhouse/sds/bin/thin_repair"

	// DefaultCSIVolumeDevicesDirectory is kubelet's CSI volumeDevices tree. Its
	// `publish/<pvName>/<podUID>` entries are the device nodes kubelet created for
	// the block volumes it published to pods on this node, and `staging/<pvName>`
	// holds the volumes staged on it; the agent reads both to know which devices
	// this cluster has handed to a consumer — see utils.PublishedDevices.
	//
	// Kubelet's root is fixed on every bundle the module supports, and the
	// DaemonSet hard-codes the same path in hostPath and mountPath; moving it means
	// moving all three together. A node that has relocated its kubelet root reads
	// as "nothing is published", which is the behaviour the agent had before it
	// looked there, and the published_devices_directory_present metric is what
	// makes that visible rather than silent.
	DefaultCSIVolumeDevicesDirectory = "/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices"

	TypeVGConfigurationApplied = "VGConfigurationApplied"
	TypeVGReady                = "VGReady"

	AllocationLimitDefaultValue = "150%"

	PhaseReady = "Ready"

	ReasonValidationFailed   = "ValidationFailed"
	ReasonCreating           = "Creating"
	ReasonUpdating           = "Updating"
	ReasonTerminating        = "Terminating"
	ReasonRemovingUntaggedVG = "RemovingUntaggedVG"
	ReasonScanFailed         = "ScanFailed"
	// ReasonResizing marks an LVMLogicalVolume whose Logical Volume is being grown
	// to the requested size. Not a failure, but not usable at the new size yet.
	ReasonResizing = "Resizing"
	// ReasonCleaning marks an LVMLogicalVolume whose Logical Volume is being wiped
	// before removal, as spec.volumeCleanup asks. The volume still exists and is
	// on its way out.
	ReasonCleaning = "Cleaning"
	ReasonUpdated  = "Updated"
	ReasonApplied  = "Applied"
	// ReasonAliasResolutionFailed is set when the agent has repeatedly failed
	// to canonicalize the alias-form PV names it needs to decide whether a
	// file-backed loop device is already part of the VG. Unlike the transient
	// ReasonUpdating requeue, this reason signals a stuck resolver (e.g. a
	// missing nsenter binary or a genuinely broken alias) that will not clear
	// on its own, so it can be alerted on distinctly.
	ReasonAliasResolutionFailed = "AliasResolutionFailed"
	// ReasonFileDeviceDrift is set when spec.fileDevices no longer describes the
	// file-backed Physical Volumes the Volume Group actually has — the only way
	// to reach it is removing an entry that backs a live PV, which the apiserver
	// allows on purpose (an unprovisioned entry must stay removable). It is not a
	// validation error: the spec is well-formed and the agent applied everything
	// it could. Keeping it apart from ReasonValidationFailed is what lets an
	// operator alert on "the node and the spec disagree" — which needs a human
	// decision (restore the entry, or pvmove + vgreduce by hand) — without
	// drowning in genuinely malformed entries.
	ReasonFileDeviceDrift = "FileDeviceDrift"
	// ReasonThinPoolHasVolumes is set when a thin pool was removed from
	// spec.thinPools while it still holds thin volumes. The pool stays, and so does
	// every volume in it, until they are deleted; the message names them.
	ReasonThinPoolHasVolumes = "ThinPoolHasVolumes"
	// ReasonThinPoolCreationFailed is set when lvcreate failed for a thin pool
	// of a Volume Group being created, and ReasonThinPoolReconcileFailed when a
	// thin pool of an existing Volume Group could not be created, extended, tagged
	// or removed. Either way the Volume Group and its other thin pools keep serving
	// their volumes; the message names the thin pools that failed, and they are
	// absent from status.thinPools or keep their old size.
	ReasonThinPoolCreationFailed  = "ThinPoolCreationFailed"
	ReasonThinPoolReconcileFailed = "ThinPoolReconcileFailed"
	// ReasonFileDeviceNotApplied is set when a spec.fileDevices entry could not
	// be brought up on the node — no free space for the backing file, losetup
	// refused, pvresize failed while growing one — while the Volume Group itself
	// is intact and serving every volume on it.
	//
	// It is deliberately distinct from the reasons that mean "the Volume Group
	// failed" (VGExtendFailed, VGCreationFailed). Those describe storage that is
	// broken; this one describes capacity that has not arrived yet. Reporting the
	// second as the first is what would let a single oversized entry appended to
	// a healthy LVMVolumeGroup take it out of service and stop the scheduler from
	// placing new volumes on it.
	ReasonFileDeviceNotApplied = "FileDeviceNotApplied"

	// ReasonThinPoolAddressLimit keeps serving storage whose requested capacity exceeds its fixed chunk addressing.
	ReasonThinPoolAddressLimit = "ThinPoolAddressLimit"
	// ReasonFileDeviceGrowFailed is set when growing a spec.fileDevices entry in
	// place did not go through — the filesystem had no room for the larger
	// backing file, losetup could not refresh the device's capacity, pvresize
	// failed, or the reconcile was cut short before the sequence finished.
	//
	// It is not fatal, for the reason the growth sequence is ordered the way it
	// is: every step fails towards the smaller size, so a grow that stopped
	// half-way leaves a working file device that is merely still small. Nothing
	// that already exists has broken, and reporting it as a broken Volume Group
	// would take an LVMVolumeGroup out of service over capacity that has not
	// arrived — the same mistake VGExtendFailed used to make.
	ReasonFileDeviceGrowFailed = "FileDeviceGrowFailed"
	// ReasonFileDeviceGrowthLimitReached is set when the thin pool of an OnDemand
	// file device is above the growth threshold and the backing file is already
	// at its sizeLimit. The pool works on; it fills up unless sizeLimit is raised
	// or volumes are freed.
	ReasonFileDeviceGrowthLimitReached = "FileDeviceGrowthLimitReached"
	// ReasonFileDeviceGrowthBlocked is set when the thin pool of an OnDemand file
	// device needs to grow and cannot: the filesystem is down to its free-space
	// reserve, or a step of the growth failed. Every step fails towards the
	// smaller size, so the pool works on at the size it has.
	ReasonFileDeviceGrowthBlocked = "FileDeviceGrowthBlocked"
	// ReasonCacheStale is set when the node has a Volume Group that the agent's
	// own LVM cache does not know about yet, so neither the create path (refused,
	// the VG is there) nor the update path (no cached VG to work from) can run.
	//
	// It clears itself once the scanner catches up. It exists as a distinct
	// reason because the alternative was silence: the reconcile requeued with no
	// condition at all, which is indistinguishable from an update in flight.
	ReasonCacheStale = "CacheStale"
	// ReasonVGCheckFailed is set when the agent cannot read the node's Volume
	// Groups at all and therefore refuses to decide whether one has to be
	// created. Unlike ReasonCacheStale this does not clear itself — the agent's lvm is
	// missing, nsenter is broken, /etc/lvm is unreadable — and the two must not
	// be reported as the same thing, or the operator waits for a cache that is
	// not the problem.
	ReasonVGCheckFailed = "VGCheckFailed"
	// ReasonWaitingForThinPoolStatus holds VGReady at Unknown until the figures
	// publisher has written a row for every thin pool discovered in LVM.
	ReasonWaitingForThinPoolStatus = "WaitingForThinPoolStatus"
	// ReasonVGNameTakenOnNode is set when vgcreate refuses because /dev/<vg>
	// exists on the node while LVM sees no Volume Group of that name: the
	// directory is left from a Volume Group that was removed by hand. It does not
	// clear itself; the operator removes the directory, and the next reconcile
	// creates the Volume Group. It is deliberately NOT acceptable to the
	// controller's aggregate verdict, as VGCreationFailed is not: the Volume Group
	// does not exist.
	ReasonVGNameTakenOnNode = "VGNameTakenOnNode"
	// ReasonBlockDeviceNotFound is set when SOME of the node's Volume Group's
	// Physical Volumes have no BlockDevice resource to name them, while the rest
	// could be named: the status published in that pass describes the node, and only
	// the device entries for the unnamed PVs are absent from it.
	//
	// Usually it clears itself within seconds, as soon as the block-device
	// discoverer registers the device. It does not clear itself when the device is
	// one that never becomes a BlockDevice — below BlockDeviceValidSize, or excluded
	// by a BlockDeviceFilter — which is the case this reason exists for: the agent
	// stops retrying at that point, and without a condition the resource would sit
	// with a device silently missing from status.nodes and nothing to say so.
	//
	// It has to be listed in the controller's acceptableReasons (mirrored there as
	// internal.ReasonBlockDeviceNotFound), because everything the aggregate verdict
	// is about is still true: vgSize, vgFree and thin-pool usage were all written
	// this pass and none of them is affected by the missing device entry, so the
	// Volume Group keeps serving its volumes and can take new ones. A PV that is
	// deliberately below BlockDeviceValidSize or filtered out must not take an
	// otherwise healthy Volume Group out of service.
	ReasonBlockDeviceNotFound = "BlockDeviceNotFound"
	// ReasonNodeNotDescribed is set when NOT ONE of the Volume Group's Physical
	// Volumes could be named by a BlockDevice resource. The candidate then carries
	// no node at all, and since status.nodes is written wholesale the agent declines
	// to write it: publishing would empty the node entry, or never create one on a
	// resource that has none yet, and the controller only sets AgentReady on an
	// LVMVolumeGroup whose status.nodes names a node.
	//
	// So what the resource keeps showing is the previous pass's status, and its
	// free-space numbers are as old as it is. Unlike ReasonBlockDeviceNotFound this
	// reason is deliberately NOT mirrored in the controller and therefore NOT among
	// its acceptableReasons — the same arrangement ReasonVGCheckFailed has. Placing
	// new volumes against figures nobody refreshed is exactly what the scheduler
	// must not do, so this one has to drag the aggregate Ready condition, the phase
	// and the scheduler's willingness down with it.
	ReasonNodeNotDescribed = "NodeNotDescribed"

	ReasonVGHasLogicalVolumes = "VGHasLogicalVolumes"

	MetadataNameLabelKey = "kubernetes.io/metadata.name"
	HostNameLabelKey     = "kubernetes.io/hostname"

	Thick = "Thick"
	Thin  = "Thin"

	Local  = "Local"
	Shared = "Shared"

	NonOperational = "NonOperational"

	DeletionProtectionAnnotation = "storage.deckhouse.io/deletion-protection"
	LVMVolumeGroupTag            = "storage.deckhouse.io/lvmVolumeGroupName"
	ClusterTagKey                = "storage.deckhouse.io/cluster"
	LVGMetadataNameLabelKey      = "kubernetes.io/metadata.name"

	// FileDeviceImageSuffix is the trailing component the agent appends
	// to every backing file it creates for spec.fileDevices entries.
	FileDeviceImageSuffix = ".img"

	// FileDevicePrefix anchors the basename of every backing file the
	// agent creates. The full pattern is `sds-<lvgName>.<entryName>.img` and
	// is the sole owner marker: the discoverer treats a loop PV as a
	// managed file device only when its backing file's basename matches
	// this pattern (see utils.IsManagedFileDevicePath). Reusing the LVG
	// name in the basename means a foreign loop device backed by an
	// unrelated file (a libvirt qcow2, a snap, …) is never misidentified
	// as ours during discovery or cleanup.
	FileDevicePrefix = "sds-"

	// LegacyFileDevicesDirectory is the base directory backing files were
	// confined to before the module's node tree moved from /opt/deckhouse/sds to
	// /var/lib/deckhouse/sds. It is accepted alongside the configured base
	// directory, and that is a migration shim rather than a second setting.
	//
	// It has to be: spec.fileDevices[].directory is immutable at admission
	// (`self.directory == oldSelf.directory` in crds/storage.deckhouse.io_lvmvolumegroups.yaml), so an
	// entry created under the old default cannot be edited to the new one — not
	// by the admin and not by a hook either. Every file-backed Volume Group in
	// every upgraded cluster keeps naming this path forever. Without accepting
	// it, those entries fail validateFileDevice on every reconcile, which parks
	// VGConfigurationApplied on ValidationFailed, skips the entries when
	// provisioning (so `size` can no longer be raised), and makes re-importing
	// such a Volume Group fail outright.
	//
	// Widening the confinement by exactly this one subtree costs nothing the
	// guard was built to prevent: the point of the check is that a mistyped
	// `directory` must not fill an arbitrary host path, and this is the module's
	// own former home, not an arbitrary path.
	//
	// It can be dropped once no LVMVolumeGroup names it any more; the
	// 035-legacy-file-devices-directory hook reports how many still do.
	LegacyFileDevicesDirectory = "/opt/deckhouse/sds/file-devices"
)

var (
	AllowedFSTypes     = [...]string{LVMFSType}
	InvalidDeviceTypes = [...]string{LoopDeviceType, LVMDeviceType, CDROMDeviceType}
	Finalizers         = []string{SdsNodeConfiguratorFinalizer}
	LVMTags            = []string{"storage.deckhouse.io/enabled=true", "linstor-"}

	// ForeignDeviceBasePrefixes lists canonical block-device basenames
	// that always belong to a foreign storage layer and must never be
	// considered an LVM PV by the agent regardless of what lvm
	// reported. The list intentionally matches /proc/devices entries:
	//
	//   rbd   - Ceph RBD (kernel rbd module, major 251)
	//   drbd  - DRBD     (sds-replicated-volume, major 147)
	//   nbd   - network block device (major 43)
	//
	// Loop devices (major 7) are NOT in this list: the agent manages
	// file-backed loop devices as LVM PVs via spec.fileDevices.
	// Unmanaged loop PVs forming a whole VG are dropped from the cache by
	// utils.FilterForeignLoopPVs so they cannot collide by name with a
	// managed VG; the discoverer additionally only acts on VGs tagged with
	// storage.deckhouse.io/enabled=true.
	//
	// Used after lvm returns the PV list, against the canonical
	// path resolved via readlink -f in the host mount namespace.
	ForeignDeviceBasePrefixes = []string{"rbd", "drbd", "nbd"}
)

// Block device majors the device listing excludes by number (lsblk -e).
const (
	// LoopDeviceMajor is the major of every /dev/loopN. Partitions of a loop
	// device carry it only with loop.max_part set, and the extended major 259
	// otherwise, which is why their exclusion relies on lsblk not walking an
	// excluded device's children rather than on the number.
	LoopDeviceMajor = 7
	// RAMDiskMajor is the major of /dev/ramN, which lsblk hides only as long as
	// no exclusion list of its own is given.
	RAMDiskMajor = 1
)

const (
	CreateReconcile ReconcileType = "Create"
	UpdateReconcile ReconcileType = "Update"
	DeleteReconcile ReconcileType = "Delete"
)

type (
	ReconcileType string
)

// loopDevicePath is what a loop device may look like for the filter builder to
// accept it. Anything else is refused rather than escaped: the value is spliced
// into an LVM configuration string whose own field separator is `|`, and the
// only inputs this function has any business taking are canonical loop paths.
var loopDevicePath = regexp.MustCompile(`^/dev/loop\d+$`)

// rejectDevicePath is what a device the builder may reject by name looks like.
// Same reasoning as loopDevicePath, and the same consequence for getting it
// wrong: the value is spliced into a configuration string whose field separator
// is `|`, so the charset is restricted rather than escaped. It admits every
// spelling the two callers produce — /dev/dm-N and /dev/mapper/<name> for a
// multipath map, /dev/<kname> for a device published to a workload and for its
// partitions and holders — and nothing with a quote, a pipe, a bracket or
// whitespace in it. The trailing character
// has to be alphanumeric so that a truncated name ("/dev/dm-") is refused too.
//
// Two of the admitted characters, `.` and `+`, are regex metacharacters, and a
// device-mapper name may carry both. The builder wraps them in a bracket
// expression (rejectRuleLiteral) rather than dropping them, because dropping
// would leave that device unfiltered, and a rule left as `vg0-data.1` would also
// match `vg0-dataX1` — a device of the node's own, rejected over a lookalike.
var rejectDevicePath = regexp.MustCompile(`^/dev/[A-Za-z0-9_./:+-]*[A-Za-z0-9]$`)

// rejectRuleLiteralEscaper turns a device path into a regex that matches that
// path and nothing else, within the charset rejectDevicePath admits. Bracket
// expressions rather than backslashes: libdm's regex engine reads both, but a
// bracket expression survives every layer the value passes through — Go string,
// argv, lvm's config parser — without anyone having to agree on escaping.
var rejectRuleLiteralEscaper = strings.NewReplacer(".", "[.]", "+", "[+]")

// rejectRuleLiteral is the regex body for an exact-path reject rule.
func rejectRuleLiteral(devicePath string) string {
	return rejectRuleLiteralEscaper.Replace(devicePath)
}

// LVMGlobalFilterAcceptingLoops builds the `lvm --config` filter that rejects
// foreign devices as LVMGlobalFilter does, but first accepts the loop devices
// named in loops.
//
// The accept rules have to come first because LVM applies the first matching
// rule, and they have to be exact (`^/dev/loopN$`) because the point is to admit
// this agent's own file-backed devices without admitting the neighbouring minor
// that belongs to a virtual machine.
//
// A path that is not a canonical loop device is skipped, and skipping is the safe
// direction: the device stays invisible to lvm, which for a file device the agent
// is about to provision surfaces as a plain provisioning failure, whereas a
// mangled filter value makes EVERY lvm command fail with "Invalid filter pattern"
// and takes the whole node's storage with it.
func LVMGlobalFilterAcceptingLoops(loops []string) string {
	return LVMGlobalFilterFor(loops, nil)
}

// LVMGlobalFilterFor builds the same filter and additionally rejects the devices
// named in rejectDevices by exact path.
//
// Its caller passes two kinds of device, and both must be rejected by name and
// not by a blanket device-mapper rule, because a Volume Group on a SAN LUN is a
// supported layout and healthy multipath devices have to stay visible:
//
//   - multipath maps that cannot be read. Reading one blocks in the kernel
//     instead of failing, and the blocked reader holds the map open, which is
//     what eventually prevents the volume from ever being detached from the node
//     — see utils.UnreadableMultipathDevices for the full chain;
//   - devices this cluster published to a workload as block volumes, with their
//     partitions and holders. What is written inside them is the consumer's — on
//     a hypervisor, a nested cluster's LVM — and rejecting them here is what keeps
//     lvm from ever reading it; see utils.PublishedDevices.
//
// Rejects are emitted after the loop accepts and before the static foreign-device
// rejects. Order among rejects does not matter; order against the accepts does,
// and no device can be in both lists.
func LVMGlobalFilterFor(loops, rejectDevices []string) string {
	if len(loops) == 0 && len(rejectDevices) == 0 {
		return LVMGlobalFilter
	}

	var b strings.Builder
	b.WriteString(`devices/global_filter=[`)
	for _, loop := range loops {
		if !loopDevicePath.MatchString(loop) {
			continue
		}
		b.WriteString(`"a|^`)
		b.WriteString(loop)
		b.WriteString(`$|",`)
	}
	for _, dev := range rejectDevices {
		if !rejectDevicePath.MatchString(dev) {
			continue
		}
		b.WriteString(`"r|^`)
		b.WriteString(rejectRuleLiteral(dev))
		b.WriteString(`$|",`)
	}
	b.WriteString(lvmForeignDeviceRejects)
	b.WriteString(`]`)

	return b.String()
}
