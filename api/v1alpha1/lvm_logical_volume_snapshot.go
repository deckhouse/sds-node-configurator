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
	"encoding/json"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type LVMLogicalVolumeSnapshotList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`

	Items []LVMLogicalVolumeSnapshot `json:"items"`
}

// The rules on the placement of the snapshot in its status sit on the root of
// the object, not on its status: a write of the status subresource without the
// key status removes the whole status, and a rule on the status or below it
// would not run on such a write. Once written, sourceRef and a non-empty node
// and Volume Group are neither changed nor removed, the whole status with them;
// a volume name of the source comes only with a node and a Volume Group, and
// sourceRef only with a node.

// LVMLogicalVolumeSnapshot resource defines the storage where a VolumeSnapshot will be created.
//
// +k8s:deepcopy-gen=true
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=llvs
// +kubebuilder:subresource:status
// +kubebuilder:metadata:labels={"heritage=deckhouse","module=sds-node-configurator","backup.deckhouse.io/cluster-config=true"}
// +kubebuilder:printcolumn:name="Snapshotted LLV Name",type="string",JSONPath=".spec.lvmLogicalVolumeName",description="Snapshotted LLV name"
// +kubebuilder:printcolumn:name="NodeName",type="string",JSONPath=".status.nodeName",description="Name of the Kubernetes node the snapshot resides in."
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase",description="Current resource status."
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type==\"Ready\")].status"
// +kubebuilder:printcolumn:name="Size",type="string",JSONPath=".status.size",description="Snapshotted Logical Volume size."
// +kubebuilder:printcolumn:name="UsedSize",type="string",JSONPath=".status.usedSize",description="Space the snapshot maps when it is created, shared blocks included."
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp",description="Age of this resource."
// +crd-enricher:crd:minimal=true
// +crd-enricher:crd:preserveUnknownFields=false
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.sourceRef) || (has(self.status) && has(self.status.sourceRef) && self.status.sourceRef == oldSelf.status.sourceRef)",message="status.sourceRef cannot be changed or removed once set."
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.nodeName) || oldSelf.status.nodeName == \"\" || (has(self.status) && has(self.status.nodeName) && self.status.nodeName == oldSelf.status.nodeName)",message="status.nodeName cannot be changed or removed once set."
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.actualVGNameOnTheNode) || oldSelf.status.actualVGNameOnTheNode == \"\" || (has(self.status) && has(self.status.actualVGNameOnTheNode) && self.status.actualVGNameOnTheNode == oldSelf.status.actualVGNameOnTheNode)",message="status.actualVGNameOnTheNode cannot be changed or removed once set."
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.actualLVNameOnTheNode) || self.status.actualLVNameOnTheNode == \"\" || (has(self.status.nodeName) && self.status.nodeName != \"\" && has(self.status.actualVGNameOnTheNode) && self.status.actualVGNameOnTheNode != \"\")",message="status.actualLVNameOnTheNode can be set only together with status.nodeName and status.actualVGNameOnTheNode."
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.sourceRef) || (has(self.status.nodeName) && self.status.nodeName != \"\")",message="status.sourceRef can be set only together with status.nodeName."
type LVMLogicalVolumeSnapshot struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec LVMLogicalVolumeSnapshotSpec `json:"spec"`
	// Describes the resource status.
	Status *LVMLogicalVolumeSnapshotStatus `json:"status,omitempty"`
}

func (llvs *LVMLogicalVolumeSnapshot) ActualSnapshotNameOnTheNode() string {
	if llvs.Spec.ActualSnapshotNameOnTheNode != "" {
		return llvs.Spec.ActualSnapshotNameOnTheNode
	}
	return llvs.Name
}

// +k8s:deepcopy-gen=true
// +kubebuilder:validation:XValidation:rule="(has(self.actualSnapshotNameOnTheNode) ? self.actualSnapshotNameOnTheNode : \"\") == (has(oldSelf.actualSnapshotNameOnTheNode) ? oldSelf.actualSnapshotNameOnTheNode : \"\")",message="actualSnapshotNameOnTheNode is immutable from creation; omitted and empty values are equivalent."
type LVMLogicalVolumeSnapshotSpec struct {
	// Name of the snapshot's own LVM logical volume on the node.
	// Optional: if omitted or empty, the agent uses the LVMLogicalVolumeSnapshot object name
	// (`metadata.name`). The value is fixed at creation, including when omitted:
	// it cannot be added, removed or changed later. Omitted and empty are equivalent.
	// The name the agent uses, this field or `metadata.name`, must be a valid LVM logical volume name: up to 127 characters from a-z, A-Z, 0-9, +, _, . and -, not starting with a hyphen or with snapshot or pvmove, not `.` or `..`, and not containing a suffix LVM reserves for its internal volumes, such as _tdata or _tmeta.
	// +optional
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="Value is immutable."
	// +kubebuilder:validation:MaxLength=127
	// +kubebuilder:validation:XValidation:rule="self == '' || (self.matches('^[a-zA-Z0-9+_.-]+$'))",message="A logical volume name may contain only the characters a-z, A-Z, 0-9, +, _, . and -."
	// +kubebuilder:validation:XValidation:rule="self == '' || (!self.startsWith('-'))",message="A logical volume name must not start with a hyphen."
	// +kubebuilder:validation:XValidation:rule="self == '' || (self != '.' && self != '..')",message="A logical volume name must not be '.' or '..'."
	// +kubebuilder:validation:XValidation:rule="self == '' || (!self.startsWith('snapshot') && !self.startsWith('pvmove'))",message="LVM reserves logical volume names that start with snapshot or pvmove."
	// +kubebuilder:validation:XValidation:rule="self == '' || (!self.matches('_(cdata|cmeta|corig|cpool|cvol|wcorig|mimage|mlog|rimage|rmeta|tdata|tmeta|vdata|imeta|iorig|pmspare|vorigin)'))",message="LVM reserves logical volume names that contain _cdata, _cmeta, _corig, _cpool, _cvol, _wcorig, _mimage, _mlog, _rimage, _rmeta, _tdata, _tmeta, _vdata, _imeta, _iorig, _pmspare or _vorigin."
	ActualSnapshotNameOnTheNode string `json:"actualSnapshotNameOnTheNode,omitempty"`
	// Name of the snapshotted LLV resource.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="Value is immutable."
	// +kubebuilder:validation:MinLength=1
	LVMLogicalVolumeName string `json:"lvmLogicalVolumeName"`
}

// +k8s:deepcopy-gen=true
type LVMLogicalVolumeSnapshotStatus struct {
	// UUID of the source LV saved before lvcreate. The agent verifies the
	// resulting snapshot's origin_uuid before reporting Created.
	// +optional
	OriginUUID string `json:"originUUID,omitempty"`
	// LVM UUID (lv_uuid) of the snapshot volume, distinct from the UID of this
	// resource. Recorded once on creation or when identifying a legacy snapshot,
	// before adding a missing UID tag or removing the volume. A different UUID
	// at the same name blocks tagging and removal.
	// +optional
	LVUUID string `json:"lvUUID,omitempty"`
	// UUID of the Volume Group containing the identified snapshot volume.
	// A missing volume is only confirmed lost in this same, complete group.
	// +optional
	VGUUID string `json:"vgUUID,omitempty"`
	// Name of the Kubernetes node the snapshot resides in.
	// +optional
	NodeName string `json:"nodeName"`
	// Name of the Volume Group, where the snapshot resides in.
	// +optional
	ActualVGNameOnTheNode string `json:"actualVGNameOnTheNode"`
	// Name of the thin pool the snapshot resides in, the pool of the volume it was
	// created from. Set when the snapshot is admitted and never changed. For a snapshot
	// created before this field existed, the agent fills it in while the snapshot's
	// volume is visible on the node; otherwise it remains empty.
	// To restore this snapshot, set the new LVMLogicalVolume's `spec.thin.poolName`
	// to the snapshot's pool. The validating webhook rejects a different pool
	// when the snapshot's pool is known. If the agent discovers the mismatch
	// after admission, it sets the volume's phase to `Failed` and names both
	// pools in `status.reason`.
	// +optional
	ActualThinPoolNameOnTheNode string `json:"actualThinPoolNameOnTheNode,omitempty"`
	// Name of the source LVM logical volume on the node. For the snapshot's own
	// volume name, use `spec.actualSnapshotNameOnTheNode`, or `metadata.name`
	// if that field is omitted or empty.
	// +optional
	ActualLVNameOnTheNode string `json:"actualLVNameOnTheNode"`
	// The LVMLogicalVolume object the snapshot is taken of: its kind, name and UID.
	// The agent writes it with `nodeName` and `actualVGNameOnTheNode` on the first
	// pass that reaches the admission of the snapshot, including a pass that leaves
	// the snapshot `Pending` on a temporary cause, and does not change it afterwards.
	// Before every step of creation the agent checks that the LLV named by
	// `spec.lvmLogicalVolumeName` is this object: an LLV recreated under the name is
	// another object, and the snapshot waits for the one it was admitted for. It
	// waits as well while the LVMVolumeGroup of the LLV is not at `nodeName` and
	// `actualVGNameOnTheNode`: a group recreated under its name elsewhere. A snapshot
	// whose status an agent of an earlier version wrote, admitted or not, gets it from
	// the agent of its node once the address in its status matches the LLV, and waits
	// until then.
	// +optional
	SourceRef *LVMLogicalVolumeSnapshotSourceRef `json:"sourceRef,omitempty"`
	// Current resource's phase.
	//
	// Possible values:
	//
	// - `Created`: Snapshot was created successfully.
	// - `Pending`: Snapshot is being created, or waits for a temporary cause to clear:
	//   its source LLV or the LVMVolumeGroup of the source is not found; the LLV is not
	//   the object `sourceRef` names, or it or its LVMVolumeGroup is not at the address
	//   the status records; the startup checks of the agent are not complete; its thin
	//   pool is not discovered, not ready (`ready` of the pool in `status.thinPools` of
	//   the LVMVolumeGroup), not measured, held by another operation of the agent, or its
	//   fresh measurement did not finish in time; the metadata of the pool are short of
	//   what the source maps while the agent extends them, or cannot be extended while the
	//   measurement does not tell whether what the source maps fits in what is free (LVM
	//   prints both as percentages, which leave each known only between two bounds) and the
	//   verdict of the pool is not `CriticalNotExtendable`; the
	//   allocation budget of the
	//   pool, its `allocationLimit`, is short of space for the source; the status of a
	//   snapshot of an earlier version names no thin pool while the agent does not see the
	//   volume of the source; a command creating the snapshot failed.
	//   The agent of the node in `nodeName` retries it for as long as the cause holds,
	//   with no time limit. A snapshot whose node is not written, and cannot be told
	//   because its source or the group of the source is not found, is written once and
	//   is not retried.
	// - `Failed`: The snapshot is not created and is not retried: admission refused it,
	//   the metadata of its pool being `CriticalNotExtendable`, or not extendable and
	//   short, by the measurement, of the least the source maps; its source is not a thin volume; a logical
	//   volume of the snapshot's name exists without the tags of this snapshot; or the
	//   name is held by a historical logical volume, the record LVM keeps of a removed
	//   thin volume. A snapshot whose creating command may have run fails only once LVM
	//   shows no volume of it. `reason` names the cause.
	//   A snapshot taken later would capture a different moment, so a retry is a new
	//   LVMLogicalVolumeSnapshot.
	// +optional
	// +kubebuilder:validation:Enum=Created;Pending;Failed
	Phase string `json:"phase"`
	// Reason carries free-form detail about the current phase, including raw error
	// text. Machine-readable reasons live on Conditions.

	// Reason of the phase.
	// +optional
	Reason string `json:"reason"`
	// Snapshotted Logical Volume size on the node.
	// +optional
	Size resource.Quantity `json:"size"`
	// Space the snapshot Logical Volume maps on the node when the snapshot is created: its
	// Data% times its size. The snapshot is thin, so this counts the blocks it shares with
	// the origin as well, and it does not grow as the origin is written to. It is not the
	// space that deleting the snapshot would free. The agent omits this field until LVM
	// reports Data%. A measured zero is published as `0`.
	// +optional
	UsedSize resource.Quantity `json:"usedSize"`
	// The latest observations of the resource state. Condition types: `Ready` and `VolumePresent`.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +crd-enricher:unset:items.description
	// +crd-enricher:raw:items.properties.type.description="Condition type. `Ready` is `True` once the snapshot is in place, `False`\nwhile it is not, and `Unknown` before anything has observed it.\n`VolumePresent` reports the presence of a Created snapshot's volume on its node\nafter the last completed discovery pass: `True`/`Present` when it is found,\n`False`/`NotFound` when it is confirmed absent, and `Unknown` when the Volume Group\nis absent (`VolumeGroupNotFound`) or partial with the snapshot's pool affected\nby a missing disk or unknown (`VolumeGroupPartial`), or ownership is uncertain\n(`OwnershipUnknown`). It does not change the phase."
	// +crd-enricher:raw:items.properties.status.description=Current status of the condition.
	// +crd-enricher:raw:items.properties.observedGeneration.description=The value of `metadata.generation` this condition was set against.
	// +crd-enricher:raw:items.properties.lastTransitionTime.description="Timestamp of the last status transition for this condition. It is not bumped\nwhen only the reason or the message changes."
	// +crd-enricher:raw:items.properties.reason.description="Machine-readable reason for the current status, suitable for log filtering\nand alerting."
	// +crd-enricher:raw:items.properties.message.description=Human-readable explanation of the current status.
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// The value of `metadata.generation` the controller has last acted on. When it trails
	// `metadata.generation`, the controller has not yet processed the latest spec, and the
	// conditions below still describe the previous one.
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// LVMLogicalVolumeSnapshotSourceRef names the object of the source LLV of a
// snapshot.
// +k8s:deepcopy-gen=true
type LVMLogicalVolumeSnapshotSourceRef struct {
	// Kind of the source object, always `LVMLogicalVolume`.
	// +kubebuilder:validation:Enum=LVMLogicalVolume
	Kind string `json:"kind"`
	// Name of the source LVMLogicalVolume.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// UID of the source LVMLogicalVolume object.
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	UID types.UID `json:"uid"`
}

// LVMLogicalVolumeSnapshotConditionVolumePresent reports whether a Created
// snapshot's volume was present on its node in the last completed discovery pass.
// The agent can confirm presence or absence only when the Volume Group is complete
// or the snapshot's thin pool is unaffected by a missing disk. Otherwise the status
// is Unknown, which may change to any status when the Volume Group returns.
// A failed pass leaves the condition unchanged. An absent condition means the
// snapshot is not Created or the agent of this version does not publish it.
// This condition does not change the snapshot's phase.
const LVMLogicalVolumeSnapshotConditionVolumePresent = "VolumePresent"

// Reasons for LVMLogicalVolumeSnapshotConditionVolumePresent.
const (
	// ReasonVolumePresent accompanies VolumePresent=True when the snapshot's
	// volume is found in a complete Volume Group or an unaffected thin pool.
	ReasonVolumePresent    = "Present"
	ReasonOwnershipUnknown = "OwnershipUnknown"
	// ReasonVolumeNotFound accompanies VolumePresent=False when the snapshot's
	// volume is absent from a complete Volume Group or an unaffected thin pool.
	ReasonVolumeNotFound = "NotFound"
	// ReasonVolumeGroupNotFound accompanies VolumePresent=Unknown when the last
	// completed discovery pass did not find the snapshot's Volume Group.
	ReasonVolumeGroupNotFound = "VolumeGroupNotFound"
	// ReasonVolumeGroupPartial accompanies VolumePresent=Unknown when a missing
	// disk affects the snapshot's thin pool in a partial Volume Group, or the
	// pool is unknown because actualThinPoolNameOnTheNode could not be filled in.
	ReasonVolumeGroupPartial = "VolumeGroupPartial"
)

// MarshalJSON keeps UsedSize a value for existing Go clients. Before completion
// the zero value means unknown; a Created snapshot has a measurement even at 0%.
func (s LVMLogicalVolumeSnapshotStatus) MarshalJSON() ([]byte, error) {
	type status LVMLogicalVolumeSnapshotStatus
	if s.Phase == PhaseCreated || !s.UsedSize.IsZero() {
		return json.Marshal(status(s))
	}
	return json.Marshal(struct {
		status
		UsedSize *resource.Quantity `json:"usedSize,omitempty"`
	}{status: status(s)})
}
