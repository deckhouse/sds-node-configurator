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

const (
	PhaseCreated     = "Created"
	PhasePending     = "Pending"
	PhaseCleaning    = "Cleaning"
	PhaseResizing    = "Resizing"
	PhaseFailed      = "Failed"
	PhaseNotReady    = "NotReady"
	PhaseReady       = "Ready"
	PhaseTerminating = "Terminating"

	LLVSNameTag = "storage.deckhouse.io/lvmLogicalVolumeSnapshotName"
	// LLVSUIDTag is the second tag the agent puts on the volume of an
	// LVMLogicalVolumeSnapshot, in the same lvcreate as LLVSNameTag, with the
	// UID of the snapshot as its value. A snapshot created later under the same
	// name has another UID, and only a volume tagged with the UID of a snapshot
	// is taken or removed as the volume of that snapshot.
	LLVSUIDTag = "storage.deckhouse.io/lvmLogicalVolumeSnapshotUID"

	// LLVNameTag is the LVM tag that says which LVMLogicalVolume a Logical Volume
	// belongs to. The value is the name of the resource and not its UID: a resource
	// restored from a backup has the same name and another UID.
	LLVNameTag = "storage.deckhouse.io/lvmLogicalVolumeName"

	// WaitingForFinalizersMessage begins the message of the Ready condition of an
	// LVMLogicalVolume being deleted while the finalizers of other controllers are
	// on it. The condition stays until the agent gets to the volume again, so
	// without such a finalizer it tells nothing about the volume.
	WaitingForFinalizersMessage = "waiting for the finalizers"

	// NodeMissingSinceAnnotation is set by the controller on an LVMVolumeGroup
	// whose node is not in the cluster, to the time (RFC 3339) it first found the
	// node gone, and removed once the node is back. The release of the agent's
	// finalizer from the resources of that node counts its grace period from it,
	// so a restart of the controller does not start the period over.
	NodeMissingSinceAnnotation = "storage.deckhouse.io/node-missing-since"

	// DedicatedVolumeGroupAnnotation, set to DedicatedVolumeGroupValue on an
	// LVMVolumeGroup, says that the module owning the group allocates its whole
	// Volume Group by design, for example to one thick volume sized 100%FREE.
	// The free space of such a group is not a capacity signal, so the
	// D8SdsNodeConfiguratorLVMVolumeGroupSpace* alerts skip it; the thin pool
	// alerts still apply.
	DedicatedVolumeGroupAnnotation = "storage.deckhouse.io/dedicated-volume-group"
	DedicatedVolumeGroupValue      = "true"

	// LocalStorageClassUIDLabel marks an LVMVolumeGroupSet and the
	// LVMVolumeGroups it creates as the storage of the LocalStorageClass with
	// that UID. A set never takes over an LVMVolumeGroup that carries the label
	// with another value, even on its node and under its Volume Group name: that
	// group, and the volumes on it, belong to another class.
	LocalStorageClassUIDLabel = "storage.deckhouse.io/local-storage-class-uid"

	blockDeviceLabelPrefix                = "status.blockdevice.storage.deckhouse.io"
	BlockDeviceTypeLabelKey               = blockDeviceLabelPrefix + "/type"
	BlockDeviceFSTypeLabelKey             = blockDeviceLabelPrefix + "/fstype"
	BlockDevicePVUUIDLabelKey             = blockDeviceLabelPrefix + "/pvuuid"
	BlockDeviceVGUUIDLabelKey             = blockDeviceLabelPrefix + "/vguuid"
	BlockDevicePartUUIDLabelKey           = blockDeviceLabelPrefix + "/partuuid"
	BlockDevicePartLabelLabelKey          = blockDeviceLabelPrefix + "/partlabel"
	BlockDeviceLVMVolumeGroupNameLabelKey = blockDeviceLabelPrefix + "/lvmvolumegroupname"
	BlockDeviceActualVGNameLabelKey       = blockDeviceLabelPrefix + "/actualvgnameonthenode"
	BlockDeviceWWNLabelKey                = blockDeviceLabelPrefix + "/wwn"
	BlockDeviceSerialLabelKey             = blockDeviceLabelPrefix + "/serial"
	BlockDeviceSizeLabelKey               = blockDeviceLabelPrefix + "/size"
	BlockDeviceModelLabelKey              = blockDeviceLabelPrefix + "/model"
	BlockDeviceRotaLabelKey               = blockDeviceLabelPrefix + "/rota"
	BlockDeviceHotPlugLabelKey            = blockDeviceLabelPrefix + "/hotplug"
	BlockDeviceMachineIDLabelKey          = blockDeviceLabelPrefix + "/machineid"
	// BlockDeviceSCSITargetLabelKey names the SCSI target the device is reached
	// through; the value is built by SCSITargetLabelValue.
	BlockDeviceSCSITargetLabelKey = blockDeviceLabelPrefix + "/scsitarget"
)
