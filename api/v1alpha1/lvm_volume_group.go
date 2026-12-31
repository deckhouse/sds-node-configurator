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

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type LVMVolumeGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`

	Items []LVMVolumeGroup `json:"items"`
}

// An interface for managing Volume Groups and Thin pools on the nodes.
//
// > These resources might be created both by a user and the `sds-node-configurator` controller. `sds-node-configurator` controller will automatically create an LVMVolumeGroup resource if it detects an existing Volume Group on a node tagged with 'storage.deckhouse.io/enabled=true'. Controller will fill in both the 'spec' and 'status' fields.
// > `spec.thinPools` field must be filled in by yourself.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=lvg
// +kubebuilder:subresource:status
// +kubebuilder:metadata:labels={"heritage=deckhouse","module=sds-node-configurator","backup.deckhouse.io/cluster-config=true"}
// +kubebuilder:printcolumn:name="ThinPools",type="string",JSONPath=".status.thinPoolReady",description="Current and total Thin pools count."
// +kubebuilder:printcolumn:name="Configuration Applied",type="string",JSONPath=".status.configurationApplied",description="If last configuration has been successfully applied."
// +kubebuilder:printcolumn:name="phase",type="string",JSONPath=".status.phase",description="Resource phase."
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type==\"Ready\")].status",description="Whether every stage condition has been reported and passed."
// +kubebuilder:printcolumn:name="node",type="string",JSONPath=".status.nodes..name",description="Node the Volume Group is on."
// +kubebuilder:printcolumn:name="size",type="string",JSONPath=".status.vgSize",description="Total Volume Group size."
// +kubebuilder:printcolumn:name="allocated size",type="string",JSONPath=".status.allocatedSize",description="Actual Volume Group size."
// +kubebuilder:printcolumn:name="VG",type="string",JSONPath=".spec.actualVGNameOnTheNode",description="Actual Volume Group name."
// +kubebuilder:printcolumn:name="type",type="string",JSONPath=".spec.type",priority=1,description="Volume Group type."
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp",description="Age of this resource."
// +crd-enricher:crd:minimal=true
// +crd-enricher:crd:preserveUnknownFields=false
type LVMVolumeGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   LVMVolumeGroupSpec   `json:"spec"`
	Status LVMVolumeGroupStatus `json:"status,omitempty"`
}

// The per-entry rules -- 'directory' is immutable, 'size' may only grow -- live
// on LVMVolumeGroupFileDeviceSpec itself rather than here. See the comment on
// that type.

// +k8s:deepcopy-gen=true
// +kubebuilder:validation:XValidation:rule="(self.type == \"Local\" && has(self.local)) || self.type != \"Local\"",message="The 'local' field is required when the 'type' field is 'Local'."
// +kubebuilder:validation:XValidation:rule="has(self.blockDeviceSelector) || (has(self.fileDevices) && size(self.fileDevices) > 0)",message="At least one of 'blockDeviceSelector' or 'fileDevices' must be specified."
// +kubebuilder:validation:XValidation:rule="!has(self.fileDevices) || self.fileDevices.filter(f, has(f.allocation) && f.allocation == 'OnDemand').size() == 0 || (self.fileDevices.filter(f, has(f.allocation) && f.allocation == 'OnDemand').size() == 1 && has(self.thinPools) && size(self.thinPools) == 1 && self.thinPools[0].size == '100%')",message="A Volume Group may have at most one 'OnDemand' file device, and then exactly one thin pool, sized 100%."
type LVMVolumeGroupSpec struct {
	// Desired name of a Volume Group. Must be unique for the node it is on.
	// Must be a valid LVM Volume Group name: up to 127 characters from a-z, A-Z, 0-9, +, _, . and -, not starting with a hyphen, and other than `.` and `..`.
	//
	// > This field is immutable.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="The actualVGNameOnTheNode field is immutable."
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +kubebuilder:validation:XValidation:rule="self.matches('^[a-zA-Z0-9+_.-]+$')",message="A Volume Group name may contain only the characters a-z, A-Z, 0-9, +, _, . and -."
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('-')",message="A Volume Group name must not start with a hyphen."
	// +kubebuilder:validation:XValidation:rule="self != '.' && self != '..'",message="A Volume Group name must not be '.' or '..'."
	ActualVGNameOnTheNode string `json:"actualVGNameOnTheNode"`
	// Desired block device selector.
	//
	// > Note: Selected block devices must belong to the same node for a volume group of type ‘Local’.
	// +optional
	// +crd-enricher:unset:x-kubernetes-map-type
	// +crd-enricher:raw:properties.matchLabels.description=Desired block device selector labels.
	// +crd-enricher:raw:properties.matchExpressions.description=Desired block device selector expressions.
	// +crd-enricher:unset:properties.matchExpressions.x-kubernetes-list-type
	// +crd-enricher:unset:properties.matchExpressions.items.description
	// +crd-enricher:raw:properties.matchExpressions.items.properties.key.description=Label key to check.
	// +crd-enricher:raw:properties.matchExpressions.items.properties.operator.description=Operator used to compare values.
	// +crd-enricher:raw:properties.matchExpressions.items.properties.operator.enum=[In, NotIn, Exists, DoesNotExist]
	// +crd-enricher:raw:properties.matchExpressions.items.properties.values.description=Array of values to compare. Required if the operator is `In` or `NotIn`.
	// +crd-enricher:unset:properties.matchExpressions.items.properties.values.x-kubernetes-list-type
	BlockDeviceSelector *metav1.LabelSelector `json:"blockDeviceSelector,omitempty"`
	// Desired thin pool configuration.
	//
	// LVM chooses the chunk size of a new pool as lvcreate does without a chunk or metadata size.
	// The actual chunk size is in status.thinPools[].chunkSize.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	ThinPools []LVMVolumeGroupThinPoolSpec `json:"thinPools"`
	// Type of a Volume Group.
	//
	// Possible values:
	//
	// - `Local`: Local volume group; the devices used are not distributed (not Shared LUN).
	// +kubebuilder:validation:Enum=Local
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="The type field is immutable."
	Type string `json:"type"`
	// Desired configuration for a local Volume Group.
	// +optional
	Local LVMVolumeGroupLocalSpec `json:"local"`
	// File-backed block devices to create as LVM PVs for this Volume Group.
	//
	// The agent will create a preallocated file in the specified directory,
	// attach it as a loop device, and use it as a Physical Volume.
	// File devices and block devices can be used together in the same VG.
	//
	// Each entry is identified by its `name`. `directory` cannot be changed,
	// and `size` can only be increased: raising it grows the backing file, the
	// loop device and the Physical Volume in place, without unmounting anything
	// or interrupting the volumes on top. Lowering it is rejected: giving
	// capacity back means shrinking the Volume Group, which the module does
	// not do for file devices; for block devices it only removes an empty
	// Physical Volume (see `releaseEmptyBlockDevices`).
	//
	// Capacity can therefore be added two ways: raise the size of an existing
	// entry, or add a new entry under a new name when the extra space has to
	// come from a different filesystem. Prefer fewer, larger entries — every
	// entry costs a loop device, a PV and VG metadata, and thick logical volumes
	// requesting contiguous space get harder to place as free space is spread
	// across many small PVs.
	//
	// An entry that was never provisioned (it is not present in
	// `status.nodes[].fileDevices`, for example because it failed validation)
	// can be removed from the spec. Removing an entry that backs a live PV is
	// not supported — the module never shrinks a Volume Group; the agent
	// reports the drift on the `VGConfigurationApplied` condition (reason
	// `FileDeviceDrift`) and takes no destructive action. The Volume Group
	// keeps working and stays `Ready`. Freeing space inside a file device is
	// done with `fstrim` instead, see the module FAQ.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	// +listType=map
	// +listMapKey=name
	FileDevices []LVMVolumeGroupFileDeviceSpec `json:"fileDevices,omitempty"`
	// Lets the agent take a block device out of the Volume Group once it no longer
	// matches `blockDeviceSelector`, provided its Physical Volume is empty.
	//
	// When `true`, the agent runs `vgreduce` and `pvremove` for such a device,
	// and only when all of these hold:
	//
	// - the BlockDevice exists, its labels do not match `blockDeviceSelector`, and it has no `Missing` condition;
	// - no other BlockDevice on the node carries the same Physical Volume;
	// - the Physical Volume holds no data (`pv_used` is zero when checked right before `vgreduce`);
	// - the Physical Volume belongs to this Volume Group, which carries the tag of this resource, is neither shared nor owned by another host, and keeps at least one other Physical Volume;
	// - no `pvmove` is running in the Volume Group;
	// - no thin pool sized as a percentage would be larger than its share of the Volume Group without this Physical Volume;
	// - all of the above has held on two reconciliation passes at least a minute apart.
	//
	// A Physical Volume that still holds data is never touched: the condition
	// `VGConfigurationApplied` names the device and the amount of data on it, and the
	// data has to be moved off with `pvmove` on the node first. With the default
	// `false` the agent removes nothing and the same condition tells what to do.
	//
	// Use it with a `blockDeviceSelector` on labels that stay with the device, not on the
	// `status.blockdevice.storage.deckhouse.io/*` labels, which the agent changes itself.
	//
	// File devices (`fileDevices`) are not affected by this field.
	// +optional
	ReleaseEmptyBlockDevices bool `json:"releaseEmptyBlockDevices,omitempty"`
}

// The first rule is checked on every entry; the two below it are transition
// rules, evaluated only against the entry that carried the same `name` before
// the edit.
//
// That correlation is the apiserver's, not ours: `fileDevices` is an
// x-kubernetes-list-type=map keyed on `name`, which makes this a correlatable
// position, so `oldSelf` here is the entry with the same name -- and the rules
// are simply not evaluated for an entry that had no predecessor. Appending an
// entry and removing one are therefore exempt by construction rather than by
// being spelled out, and a reorder is a no-op because nothing is matched by
// position. See
// https://kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#transition-rules
//
// Expressing them per entry instead of as one nested all() over both the old
// and the new list also keeps the cost linear in maxItems rather than
// quadratic, and lets each violation report itself -- one message naming both
// invariants tells an admin who edited `directory` about shrinking too.
//
// The minimum size is rejected at admission for the same reason a decimal unit
// is: `size` cannot be lowered afterwards, so an entry accepted below the
// minimum is an entry the agent refuses forever and the user can only escape by
// removing and re-adding it. The agent keeps its own check for objects that were
// imported or already exist.

// +k8s:deepcopy-gen=true
// +kubebuilder:validation:XValidation:rule="has(self.size) != has(self.sizeLimit)",message="A fileDevices entry needs exactly one of 'sizeLimit' or the deprecated 'size'."
// +kubebuilder:validation:XValidation:rule="!has(self.size) || quantity(self.size).compareTo(quantity('1Gi')) >= 0",message="A fileDevices entry's 'size' must be at least 1Gi."
// +kubebuilder:validation:XValidation:rule="!has(self.sizeLimit) || self.sizeLimit.endsWith('%') || quantity(self.sizeLimit).compareTo(quantity('1Gi')) >= 0",message="A fileDevices entry's 'sizeLimit' must be at least 1Gi."
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.directory) || (has(self.directory) && self.directory == oldSelf.directory)",message="A fileDevices entry's 'directory' is immutable."
// +kubebuilder:validation:XValidation:rule="!has(self.size) || !has(oldSelf.size) || quantity(self.size).compareTo(quantity(oldSelf.size)) >= 0",message="A fileDevices entry's 'size' can only be increased. Shrinking a Volume Group is not supported."
// +kubebuilder:validation:XValidation:rule="!has(self.sizeLimit) || !has(oldSelf.sizeLimit) || self.sizeLimit.endsWith('%') || oldSelf.sizeLimit.endsWith('%') || quantity(self.sizeLimit).compareTo(quantity(oldSelf.sizeLimit)) >= 0",message="A fileDevices entry's 'sizeLimit' can only be increased. Shrinking a Volume Group is not supported."
// +kubebuilder:validation:XValidation:rule="!has(self.sizeLimit) || !has(oldSelf.sizeLimit) || !self.sizeLimit.endsWith('%') || !oldSelf.sizeLimit.endsWith('%') || int(self.sizeLimit.substring(0, size(self.sizeLimit) - 1)) >= int(oldSelf.sizeLimit.substring(0, size(oldSelf.sizeLimit) - 1))",message="A fileDevices entry's 'sizeLimit' can only be increased. Shrinking a Volume Group is not supported."
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.size) || !has(self.sizeLimit) || self.sizeLimit.endsWith('%') || quantity(self.sizeLimit).compareTo(quantity(oldSelf.size)) >= 0",message="A fileDevices entry's 'sizeLimit' must not be smaller than the 'size' it replaces."
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.sizeLimit) || !has(self.size)",message="A fileDevices entry that uses 'sizeLimit' cannot go back to the deprecated 'size'."
// +kubebuilder:validation:XValidation:rule="!has(self.allocation) || self.allocation != 'OnDemand' || has(self.sizeLimit)",message="'allocation: OnDemand' needs 'sizeLimit'; the deprecated 'size' is always preallocated."
type LVMVolumeGroupFileDeviceSpec struct {
	// Name is the entry's primary key (x-kubernetes-list-map-keys) and the only
	// part of the backing file's path the user controls, which is what keeps
	// `size` editable in principle and lets two entries of equal size share a
	// directory.

	// Identifier of this file device within the Volume Group, unique among
	// the entries of this LVMVolumeGroup. It becomes part of the backing
	// file's name on the node, so it is restricted to lowercase
	// alphanumerics and '-'.
	//
	// > This field is the entry's key: an entry is identified by it, and
	// > changing it is not an edit but the removal of one entry and the
	// > addition of another. If the old name had already been provisioned,
	// > its Physical Volume stays in the Volume Group and the agent reports
	// > it on the `VGConfigurationApplied` condition.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// The pattern is rejected at admission for the same reason `size` and
	// `name` are: `directory` is immutable once the entry exists, so a malformed
	// value is one the agent refuses forever and the user can only escape by
	// removing and re-adding the entry. This is the same shape the
	// fileDevicesDirectory module setting enforces -- an absolute path of at
	// least one non-empty component. A '..' component cannot be excluded here
	// (an RE2 regexp has no lookahead), so the agent keeps its own check for
	// that, and for the base-directory subtree.

	// Absolute directory on the node's filesystem where the backing file
	// will be created.
	//
	// Optional. When omitted, the module's admission webhook sets it to the
	// current value of the module setting fileDevicesDirectory when the entry
	// is created, and the value is stored in the resource: changing the module
	// setting later does not move existing entries.
	//
	// Must be the module's configured base directory
	// (fileDevicesDirectory, default /var/lib/deckhouse/sds/file-devices) or a
	// subdirectory of it; the agent rejects paths outside that subtree so a
	// stray entry cannot fill an arbitrary host path. The previous default,
	// /opt/deckhouse/sds/file-devices, is still accepted: this field is
	// immutable, so an entry created before the directory moved cannot be
	// edited to the new one.
	//
	// The agent creates the directory automatically (mkdir -p) if it does
	// not exist. The path must be absolute and must not contain '..'
	// segments. Provisioning fails if the path is on a read-only
	// filesystem, a non-directory component is in the way, or there is not
	// enough free space for the requested size.
	// +kubebuilder:validation:MaxLength=4096
	// +kubebuilder:validation:Pattern=`^/[^/]+(/[^/]+)*$`
	// +optional
	Directory string `json:"directory,omitempty"`
	// Superseded by sizeLimit, which new entries should use; kept for the
	// entries that already have it. It means the same as sizeLimit with an
	// absolute value and allocation Preallocated. An entry has exactly one of the two, and one that has moved
	// to sizeLimit cannot move back.
	//
	// Size of the preallocated backing file. Must be at least 1Gi;
	// a smaller value is rejected at admission, because `size` cannot
	// be lowered afterwards and an entry accepted below the minimum is
	// one the agent refuses forever.
	//
	// Only binary units are accepted. Decimal units are rejected at
	// admission for the same reason: `1G` is 10^9 bytes, which is below
	// the 1Gi (2^30 bytes) minimum, and the mistake is easy to miss.
	//
	// The value must be a whole number of the unit it names: `1536Mi`,
	// not `1.5Gi`. A Physical Volume is always a little smaller than
	// its backing file (LVM keeps metadata at the head of the device
	// and then rounds down to whole extents), and the reconciler treats
	// a difference of up to one extent as "already the right size". That
	// tolerance covers the metadata gap exactly as long as the requested
	// size is a whole number of mebibytes; a finer value can leave a
	// permanent gap the agent would try to close on every reconcile.
	// +crd-enricher:raw:type=string
	// +crd-enricher:raw:maxLength=32
	// +crd-enricher:unset:anyOf
	// +crd-enricher:unset:x-kubernetes-int-or-string
	// +crd-enricher:raw:pattern=^[0-9]+(Mi|Gi|Ti|Pi|Ei)$
	// +optional
	Size resource.Quantity `json:"size,omitzero"`
	// How much of the node's filesystem the backing file may take: an
	// absolute size in binary units (`200Gi`, at least 1Gi, a whole number of
	// the unit), or a share of the filesystem that holds the directory
	// (`40%`, from 1% to 90%).
	//
	// A share is taken of the filesystem's total size, not of its free space,
	// so it does not drift as the disk fills, and it is converted to bytes on
	// the node, rounded down to whole mebibytes: one entry in an
	// LVMVolumeGroupSet fits nodes with disks of different sizes. If the
	// filesystem is enlarged, the file device grows with it. It never shrinks:
	// a share that comes to less than the file device already is (after the
	// value changed from absolute to a share) is reported and left as it is.
	//
	// The free-space reserve fileDevicesMinFreeSpacePercent applies as for
	// any growth. `sizeLimit` can only be increased within the same form; a
	// change between absolute and share is checked by the agent.
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[0-9]+(Mi|Gi|Ti|Pi|Ei)$|^([1-9]|[1-8][0-9]|90)%$`
	// +optional
	SizeLimit string `json:"sizeLimit,omitempty"`
	// When the space within sizeLimit is taken from the filesystem.
	//
	// - `Preallocated` (default): the backing file is allocated in full right
	//   away, as with `size`.
	// - `OnDemand`: the backing file starts small and the agent grows it as the
	//   Volume Group's thin pool fills, up to sizeLimit and as far as the
	//   filesystem's free-space reserve allows. The file stays fully allocated
	//   at every size it reaches; it does not shrink. Thin volumes only: a
	//   Volume Group with an OnDemand entry has exactly one thin pool, sized
	//   100%, and no thick volumes; at most one OnDemand entry per Volume Group.
	//   The thin pool's metadata is sized for the whole sizeLimit when the pool
	//   is created.
	// +kubebuilder:validation:Enum=Preallocated;OnDemand
	// +kubebuilder:default=Preallocated
	// +optional
	Allocation string `json:"allocation,omitempty"`
}

// +k8s:deepcopy-gen=true
type LVMVolumeGroupStatus struct {
	// Amount of space currently occupied on the Volume Group.
	// +optional
	AllocatedSize resource.Quantity `json:"allocatedSize"`
	// Information about the nodes the Volume Group is on.
	// +optional
	Nodes []LVMVolumeGroupNode `json:"nodes"`
	// Current state of the Volume Group's thin pools.
	//
	// > Might be empty if there are no thin pools in the Volume Group.
	// +optional
	ThinPools []LVMVolumeGroupThinPoolStatus `json:"thinPools"`
	// Volume Group capacity.
	// +optional
	VGSize resource.Quantity `json:"vgSize"`
	// Volume Group UUID.
	// +optional
	VGUuid string `json:"vgUUID"`
	// General LVMVolumeGroup condition.
	// +optional
	// +kubebuilder:validation:Enum=Pending;Ready;NotReady;Terminating;""
	Phase string `json:"phase"`
	// The value of `metadata.generation` the conditions watcher last computed a
	// verdict against. When it trails `metadata.generation`, the phase and the
	// aggregate `Ready` condition still describe the previous spec.
	//
	// Only the conditions watcher sets it, because it is the only writer that
	// looks at the resource as a whole. The agent and the infrastructure watcher
	// each own individual stage conditions and stamp the generation on those.
	// +kubebuilder:validation:Minimum=0
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// LVMVolumeGroup conditions.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +crd-enricher:unset:items.description
	// +crd-enricher:raw:items.properties.type.description=Condition type.
	// +crd-enricher:raw:items.properties.type.enum=[VGConfigurationApplied, VGReady, NodeReady, AgentReady, Ready]
	// +crd-enricher:raw:items.properties.status.description=Condition status.
	// +crd-enricher:raw:items.properties.reason.description="Machine-readable reason for the current status, suitable for log filtering\nand alerting."
	// +crd-enricher:raw:items.properties.message.description=Information about the current status.
	// +crd-enricher:raw:items.properties.lastTransitionTime.description="Timestamp of the last status transition for this condition. It is not bumped\nwhen only the reason or the message changes."
	// +crd-enricher:raw:items.properties.observedGeneration.description=The value of `metadata.generation` this condition was set against.
	Conditions []metav1.Condition `json:"conditions"`
	// Shows the number of healthy and total thin pools.
	// +optional
	ThinPoolReady string `json:"thinPoolReady"`
	// Indicates if the last configuration has been successfully applied.
	// +optional
	ConfigurationApplied string `json:"configurationApplied"`
	// Volume Group free space.
	// +optional
	VGFree resource.Quantity `json:"vgFree"`
	// Physical extent size of the Volume Group.
	// +optional
	ExtentSize resource.Quantity `json:"extentSize"`
	// Physical Volumes the agent releases on deletion or because of
	// `spec.releaseEmptyBlockDevices`. An entry is written before `vgremove` or `vgreduce` and removed
	// once `pvremove` has wiped the label of the Physical Volume or the agent gives it up.
	// +optional
	// +listType=map
	// +listMapKey=pvUUID
	ReleasingPhysicalVolumes []LVMVolumeGroupReleasingPhysicalVolume `json:"releasingPhysicalVolumes,omitempty"`
}

// +k8s:deepcopy-gen=true
type LVMVolumeGroupReleasingPhysicalVolume struct {
	// LVM Physical Volume UUID.
	PVUuid string `json:"pvUUID"`
	// Name of the BlockDevice resource, empty for a file device or an unidentified disk.
	BlockDevice string `json:"blockDevice"`
	// Set only on deletion: Pending before `vgremove`, Removed after the Volume Group is gone.
	// +optional
	// +kubebuilder:validation:Enum=Pending;Removed
	VGRemoval string `json:"vgRemoval,omitempty"`
	// Whether `vgreduce` of the agent has taken the Physical Volume out of the Volume
	// Group. Applies only to `spec.releaseEmptyBlockDevices`.
	// +optional
	RemovedFromVG bool `json:"removedFromVG,omitempty"`
	// Why the label of the Physical Volume has not been wiped yet. The agent retries.
	// +optional
	Message string `json:"message,omitempty"`
}

// +k8s:deepcopy-gen=true
type LVMVolumeGroupDevice struct {
	// Name of the corresponding block device resource.
	// +optional
	BlockDevice string `json:"blockDevice"`
	// Block device size.
	// +optional
	DevSize resource.Quantity `json:"devSize"`
	// Physical Volume size.
	// +optional
	PVSize resource.Quantity `json:"pvSize"`
	// LVM Physical Volume UUID.
	// +optional
	PVUuid string `json:"pvUUID"`
	// Device path on the node (e.g., `/dev/sda`).
	// +optional
	Path string `json:"path"`
}

// +k8s:deepcopy-gen=true
type LVMVolumeGroupNode struct {
	// Information about the devices used in the Volume Group on the current node.
	// +optional
	Devices []LVMVolumeGroupDevice `json:"devices"`
	// Information about the file-backed devices used in the Volume Group on the current node.
	// +optional
	FileDevices []LVMVolumeGroupFileDevice `json:"fileDevices,omitempty"`
	// Node name.
	// +optional
	Name string `json:"name"`
}

// +k8s:deepcopy-gen=true
type LVMVolumeGroupFileDevice struct {
	// Name is what lets the reconciler tell "this entry was never provisioned"
	// (safe to drop from the spec) from "this entry backs a live PV" (dropping
	// it needs pvmove/vgreduce, which the module does not do).

	// Name of the `spec.fileDevices` entry this device was provisioned from.
	//
	// An entry present here backs a live Physical Volume and cannot be
	// removed from the spec; an entry absent from this list has not been
	// provisioned and may be removed.
	// +optional
	Name string `json:"name"`
	// Path to the backing file on the node.
	// +optional
	FilePath string `json:"filePath"`
	// Loop device path (e.g., `/dev/loop0`).
	// +optional
	LoopDevice string `json:"loopDevice"`
	// Size of the Physical Volume created on the backing file.
	// This is slightly smaller than the requested `spec.fileDevices[].size`
	// because LVM reserves space for PV metadata (the same way
	// `status.nodes[].devices[].pvSize` differs from the raw device size).
	// +optional
	Size resource.Quantity `json:"size"`
	// LVM Physical Volume UUID.
	// +optional
	PVUuid string `json:"pvUUID"`
}

// +k8s:deepcopy-gen=true
type LVMVolumeGroupThinPoolStatus struct {
	// Thin pool name.
	Name string `json:"name"`
	// Estimated data capacity of an OnDemand pool including its share of filesystem
	// space above the reserve, after accounting for metadata and its spare. The
	// agent keeps this value while the estimate is less than 1 GiB above it and
	// has not fallen below it. New values round down to 64 MiB, never below
	// `actualSize`. After a restart the previous value can remain until the first
	// calculation. Admission uses only the current calculation or `actualSize`.
	// +optional
	PotentialSize resource.Quantity `json:"potentialSize,omitzero"`
	// Thin pool capacity.
	ActualSize resource.Quantity `json:"actualSize"`
	// Occupied size of the thin pool's data. The agent measures it from the percentage LVM
	// reports for the pool in its reads of LVM on the node. It is an upper bound as of the agent's
	// last measurement recorded in this field: not less than what the pool held then, and above
	// it by no more than the agent's publication step plus 0.02% of `actualSize`. The precision
	// of the measurement may change; the bound does not. It does not hold after the metadata of
	// the Volume Group was restored by hand (`vgcfgrestore --force`) while the pool was active:
	// the kernel may then use a larger pool than LVM records, and the field can be lower than
	// the occupancy until the pool is deactivated.
	//
	// While the pool is not measured — it is inactive, suspended or needs a check, a data,
	// metadata or, while only the thin volumes of the pool are active, thin volume of it is
	// suspended, it is partial because a physical volume of its Volume Group is missing, or
	// its reading cannot be interpreted (see ready) — the field keeps the value published
	// before.
	UsedSize resource.Quantity `json:"usedSize"`
	// Total size charged to the thin pool's volume budget. Successfully measured active
	// thin volumes protected from writes count by their occupied size, rounded up to the
	// publication step; all other volumes, including unmeasured snapshots, count by their
	// declared size.
	// +optional
	AllocatedSize resource.Quantity `json:"allocatedSize"`
	// Remaining allocation budget: `potentialSize` when set, otherwise `actualSize`,
	// multiplied by `allocationLimit`, minus `allocatedSize`. This value can be
	// negative or exceed the physical free space of the pool.
	// +optional
	AvailableSpace resource.Quantity `json:"availableSpace"`
	// Overprovisioning limit applied to the thin pool, taken from the spec. The agent
	// sizes metadata for a pool it creates or extends towards the allocation budget;
	// a pool it creates without room for it keeps a metadata deficit.
	// +optional
	// +kubebuilder:default="150%"
	// +kubebuilder:validation:Pattern=`^[1-9][0-9]{2,3}%$`
	AllocationLimit string `json:"allocationLimit"`
	// Thin pool health status. False for a pool LVM reports failed (health `F` in
	// `lv_attr`), whether the kernel status of the pool is `Fail` or cannot be read. False
	// also when the pool is suspended or needs a check, its data or metadata volume is
	// suspended, LVM reports it partial because a physical volume of its Volume Group is
	// missing while a device of the pool is active, its own or the one under its thin
	// volumes, or its reading cannot be interpreted: the agent does not measure it, message
	// explains why, usedSize and metadataUsedSize keep the values published before, if any,
	// and metadataVerdict keeps a `CriticalNotExtendable` published before and is Unknown
	// otherwise. The same holds for a pool whose own device is not active, with only its thin
	// volumes active, while one of those volumes is suspended, though the LVM line of the
	// pool then prints its usage and shows no suspension: LVM reports a suspended pool and a
	// volume suspended alone the same way in this state. Such a state remains after an
	// interrupted LVM operation until the suspended device is resumed (`dmsetup resume`). An
	// inactive pool, a partial one with no device of the pool active included, is not
	// measured either, but inactivity alone does not make the field false. A thin volume
	// whose state LVM cannot tell (`X` in `lv_attr`) counts as one holding the device of the
	// pool: it makes the field false only for a partial pool with neither a device of its
	// own nor usage printed. A pool whose usage LVM prints is measured with such a volume,
	// which stays unmeasured, unless one of the states above holds.
	// +optional
	Ready bool `json:"ready"`
	// Information about the pool status. May be non-empty even when ready is true;
	// in that case it is a warning, for example about insufficient metadata or
	// a pool size below the requested size. Pool readiness is determined by ready.
	// +optional
	Message string `json:"message"`
	// Size of the thin pool metadata the kernel addresses: the hidden logical volume
	// `<pool>_tmeta`, which maps the blocks of the pool's volumes onto its data, at the size
	// LVM reports for it in whole blocks of 4 KiB, and at most 16256.25 MiB, the most the
	// kernel takes. Above 16192 MiB, to which LVM crops the metadata of a pool it creates or
	// converts, the kernel addresses either 16192 MiB or that size, and the field holds the
	// larger. The agent publishes it from its reads of LVM. It changes only when the metadata
	// is extended; LVM caps its size.
	//
	// No value means that the agent of this version does not publish it.
	// +optional
	MetadataSize *resource.Quantity `json:"metadataSize,omitempty"`
	// How much of `metadataSize` is occupied. The agent measures it from the percentage LVM
	// reports for the metadata of the pool in its reads of LVM on the node. It is an upper bound as
	// of the agent's last measurement recorded in this field: not less than what the metadata
	// held then, and above it by no more than the agent's publication step plus 0.02% of
	// `metadataSize`, or plus 0.42% of it for metadata above 16192 MiB. The bound does not hold
	// after the metadata of the Volume Group was restored by hand (`vgcfgrestore --force`) while
	// the pool was active: the kernel may then use larger metadata than LVM records, and the
	// field can be lower than the occupancy until the pool is deactivated.
	//
	// While the pool is not measured — it is inactive, suspended or needs a check, a data,
	// metadata or, while only the thin volumes of the pool are active, thin volume of it is
	// suspended, it is partial because a physical volume of its Volume Group is missing, or
	// its reading cannot be interpreted (see ready) — the field keeps the value published
	// before, and metadataVerdict keeps a `CriticalNotExtendable` published before and is Unknown
	// otherwise; ready is then false, unless the pool is just inactive. No value means that
	// the agent of this version does not publish it, or that it has not measured the pool
	// yet.
	// +optional
	MetadataUsedSize *resource.Quantity `json:"metadataUsedSize,omitempty"`
	// Verdict on the thin pool metadata. The agent publishes it from periodic measurements of the node.
	//
	// - `CriticalNotExtendable`: the metadata is at least 80% occupied, and the agent cannot extend it by one extent: the Volume Group has no room for an extent of the metadata together with the growth of the metadata spare, which LVM grows to the largest thin pool metadata of the Volume Group on an extension; `metadataSize` is less than an extent below the size LVM allows; or a command extending the metadata failed for another reason than a lack of free space and no extension has succeeded since (`metadataExtensionFailedAt` is set). A new volume or snapshot in this pool may exhaust the metadata, and then writes to the volumes of the pool fail wherever they need a new chunk or go to a chunk shared with a snapshot. The agent keeps this verdict while it cannot judge the pool again — the pool is not measured or is missing from the node — until a measurement judges it.
	// - `Normal`: there is no such verdict: the metadata is less than 80% occupied, or the agent can still extend it.
	// - `Unknown`: the agent computes the verdict but could not measure the metadata occupancy, because the pool is not measured or is missing from the node, or could not tell whether an extension fits, because the Volume Group has not been read again since a command extending thin pool metadata for their occupancy or for a snapshot changed it. A `CriticalNotExtendable` published before stays in its place.
	// - Empty: the agent of this version does not compute the verdict; the field is published in the API before agents fill it.
	//
	// The thresholds of 80% here and of 50% in `metadataExtensionFailedAt` compare the upper
	// bound of the occupancy the agent takes from the percentage LVM prints, before it is
	// rounded up to the publication step: metadata just below a threshold can count as
	// reaching it.
	//
	// Together with `metadataSize`, `metadataUsedSize` and `status.vgFree` it tells what to
	// do: extend the Volume Group, or free metadata by deleting snapshots.
	//
	// Like the other figures of the thin pool, it is current only while the `AgentReady`
	// condition of the LVMVolumeGroup is `True`.
	// +optional
	// +kubebuilder:validation:Enum=Unknown;Normal;CriticalNotExtendable;""
	MetadataVerdict string `json:"metadataVerdict,omitempty"`
	// When a command extending the thin pool metadata failed and no extension has succeeded
	// since: the time of the first such failure. A failed command is one that ran and exited
	// with an error other than a lack of free space in the Volume Group, after which the
	// metadata was not read back at the size of the step. A refusal for want of free space is
	// no failure: the next measurement divides the free space of the Volume Group again. Any
	// other attempt, one that did not run to an exit (not started, past its deadline,
	// cancelled) or one that exited without an error but left the metadata below the size of
	// the step, neither sets nor clears the field.
	//
	// The agent clears it when an extension succeeds, and when a pass that measured the
	// metadata occupancy on an LVM scan started at least a second after the time the field
	// records, which keeps whole seconds, so surely after the failure, finds the metadata
	// less than 50% occupied and not below what the allocations of the pool
	// require. While the metadata is below that, only a successful
	// extension clears it, or a measurement once the requirement has come down to the
	// metadata: a lower `allocationLimit`, or deleted volumes that had allocated more than it
	// allows. A pass that did not measure the pool leaves it as it is. Kept in the status,
	// the failure outlasts a restart of the agent. When the Volume Group is recreated under
	// the same name, the agent clears the field of every pool in the same status update that
	// records the new `status.vgUUID`.
	//
	// While it is set, a snapshot that needs more metadata than the pool can have free fails
	// rather than waits for an extension; a snapshot for which the measurement does not tell
	// whether its need fits in the free metadata, both known only between two bounds from the
	// percentages LVM prints, waits in `Pending`. Metadata at least 80% occupied is
	// `CriticalNotExtendable` even when the Volume Group has room for an extension, and that
	// verdict refuses a snapshot whatever its source maps, before the bounds are compared.
	// The error of the command is in the agent log.
	// +optional
	MetadataExtensionFailedAt *metav1.Time `json:"metadataExtensionFailedAt,omitempty"`
	// Chunk size of the thin pool as LVM reports it: the unit in which the pool allocates
	// data and copies it on a write after a snapshot. Fixed when the pool is created.
	// No value means that the agent of this version does not publish it.
	// +optional
	ChunkSize *resource.Quantity `json:"chunkSize,omitempty"`
	// The largest `actualSize` this pool can reach with its `chunkSize`: beyond it the pool
	// metadata, which LVM caps in size, could not map all the data. The agent does not grow
	// the pool past it and reports the refusal on the `VGConfigurationApplied` condition.
	// This limits the pool's own size, not how much its volumes may request: that is `allocationLimit`.
	// No value means that the agent of this version does not publish it.
	// +optional
	MaxAddressableSize *resource.Quantity `json:"maxAddressableSize,omitempty"`
}

// Values of LVMVolumeGroupThinPoolStatus.MetadataVerdict. An empty value means that
// the agent does not compute the verdict.
const (
	ThinPoolMetadataVerdictUnknown               = "Unknown"
	ThinPoolMetadataVerdictNormal                = "Normal"
	ThinPoolMetadataVerdictCriticalNotExtendable = "CriticalNotExtendable"
)

// LVMVolumeGroupConditionAgentReady is written by the controller from the readiness
// of the node's agent pod. True means the agent publishes current measurements for
// the node and has completed discovery, including checking snapshot volumes.
const LVMVolumeGroupConditionAgentReady = "AgentReady"

// +k8s:deepcopy-gen=true
type LVMVolumeGroupThinPoolSpec struct {
	// Desired thin pool name.
	// Must be a valid LVM logical volume name: up to 127 characters from a-z, A-Z, 0-9, +, _, . and -, not starting with a hyphen or with snapshot or pvmove, not `.` or `..`, and not containing a suffix LVM reserves for its internal volumes, such as _tdata or _tmeta.
	//
	// > This field is immutable.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=127
	// +kubebuilder:validation:XValidation:rule="self.matches('^[a-zA-Z0-9+_.-]+$')",message="A logical volume name may contain only the characters a-z, A-Z, 0-9, +, _, . and -."
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('-')",message="A logical volume name must not start with a hyphen."
	// +kubebuilder:validation:XValidation:rule="self != '.' && self != '..'",message="A logical volume name must not be '.' or '..'."
	// +kubebuilder:validation:XValidation:rule="!self.startsWith('snapshot') && !self.startsWith('pvmove')",message="LVM reserves logical volume names that start with snapshot or pvmove."
	// +kubebuilder:validation:XValidation:rule="!self.matches('_(cdata|cmeta|corig|cpool|cvol|wcorig|mimage|mlog|rimage|rmeta|tdata|tmeta|vdata|imeta|iorig|pmspare|vorigin)')",message="LVM reserves logical volume names that contain _cdata, _cmeta, _corig, _cpool, _cvol, _wcorig, _mimage, _mlog, _rimage, _rmeta, _tdata, _tmeta, _vdata, _imeta, _iorig, _pmspare or _vorigin."
	Name string `json:"name"`
	// Desired thin pool size. Might be specified as number or percent size of total Volume Group space.
	//
	// > Note, that if you specify the percent size, the thin pool will be automatically extended when Volume Group is extended.
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:Type=""
	// +kubebuilder:validation:Pattern=`^[0-9]+(\.[0-9]+)?(E|P|T|G|M|k|Ei|Pi|Ti|Gi|Mi|Ki)?$|^[1-9][0-9]?%$|100%`
	Size string `json:"size"`
	// Overprovisioning limit of the thin pool: the total size counted against the allocation budget for thin volumes and snapshots may not exceed the pool size multiplied by this value. `100%` sets the calculated budget equal to the pool data size; it does not prevent physical pool exhaustion from subsequent copy-on-write growth of snapshot data when the source is overwritten. See snapshot accounting in the FAQ: https://deckhouse.io/modules/sds-node-configurator/faq.html#read-only-snapshots.
	//
	// The value can be changed at any time. Lowering it below the size already allocated keeps the existing volumes but refuses new volumes, expansions and snapshots in the pool.
	// The agent sizes metadata for a pool it creates or extends towards the
	// allocation budget at this limit; a pool it creates without room for it keeps
	// a metadata deficit.
	//
	// When `thinPools` names a pool in more than one entry, as an older object may, the limit of the last of them is the limit of the pool: the agent sizes the metadata of the pool by it, and `status.thinPools` of the LVMVolumeGroup, standalone or created by an LVMVolumeGroupSet, reports it in the row of a pool the agent finds on the node; the row kept for a pool missing from the node keeps the limit it had. The size of each entry still applies in its turn.
	// +optional
	// +kubebuilder:default="150%"
	// +kubebuilder:validation:Pattern=`^[1-9][0-9]{2,3}%$`
	AllocationLimit string `json:"allocationLimit"`
}

// +k8s:deepcopy-gen=true
type LVMVolumeGroupLocalSpec struct {
	// Desired node for the LVM Volume Group.
	//
	// > This field is immutable.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="The nodeName field is immutable."
	NodeName string `json:"nodeName"`
}
