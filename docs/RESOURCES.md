---
title: "sds-node-configurator module: working with resources"
linkTitle: "Working with resources"
description: "Creating and managing BlockDevice and LVMVolumeGroup resources."
weight: 5
---

{{< alert level="warning" >}}
Module functionality is guaranteed only when using stock kernels provided with [supported distributions](/products/kubernetes-platform/documentation/v1/reference/supported_versions.html#linux).

Module functionality when using other kernels or distributions is possible but not guaranteed.
{{< /alert >}}

The controller works with two types of resources:
- [BlockDevice](./cr.html#blockdevice)
- [LVMVolumeGroup](./cr.html#lvmvolumegroup)

## Working with BlockDevice resources

### Creating a BlockDevice resource

The controller regularly scans devices on the node. If a device meets the controller requirements, a [BlockDevice](./cr.html#blockdevice) resource with a unique name is created, containing complete information about the device.

#### Controller requirements for devices

For the controller to create a [BlockDevice](./cr.html#blockdevice) resource for a device, it must meet the following requirements:

- The device must not be a DRBD device.
- The device must not be a pseudo-device (loop device).
- The device must not be a Logical Volume.
- The device must not be a block volume that kubelet has published to a workload on this node (a `volumeMode: Block` PersistentVolume attached to a pod, e.g. a virtual machine's disk), nor a partition of one or a device stacked on one: whatever is written inside such a device belongs to the volume's consumer. The agent's LVM commands do not read these devices either.
- The file system must be absent or of type `LVM2_MEMBER`.
- No other device may be built on the device: no partitions and no devices stacked on it (in the `lsblk` output, the device has no children). An LVM Physical Volume is the exception: its Logical Volumes do not count. A disk with partitions therefore gets no [BlockDevice](./cr.html#blockdevice) resource of its own; each of its partitions is checked against these requirements as a separate device (see [Creating a partition on a block device](#creating-a-partition-on-a-block-device)).
- The block device size must exceed 1 GB.
- If the device is a virtual disk, it must have a serial number (see the [FAQ](./faq.html#how-to-configure-serial-numbers-for-virtual-disks) for how to set it in different virtualization systems). A partition does not need a serial number if it has a PARTUUID.

##### The system disk

The controller has no separate rule for the disk the OS is installed on: it is checked against the same requirements as any other device. With a usual layout, therefore, neither the disk nor its partitions get a [BlockDevice](./cr.html#blockdevice) resource:

- The disk has partitions, so it gets no BlockDevice resource of its own.
- Partitions with a file system or another signature (the root, `/boot`, the EFI partition, the swap partition) fail the file system requirement, and service partitions smaller than 1 GB fail the size requirement.
- If the root is on LVM, its Logical Volumes are filtered out as Logical Volumes, and the Physical Volume (a partition or the whole disk) because its Volume Group is not managed by the module: the controller creates no BlockDevice resource for a Physical Volume of a Volume Group without the LVM tag `storage.deckhouse.io/enabled=true`.

If the Volume Group with the root is handed over to the module with this tag, its Physical Volumes get BlockDevice resources, but they are not consumable, with the reason `HasFilesystem`: the devices are already taken by the Volume Group. A mounted device whose file system `lsblk` does not see (for example, its signature is missing from the udev database) also gets a BlockDevice resource, but it is not consumable, with the reason `Mounted`.

For how to give the module the free space on the system disk, see the [FAQ](./faq.html#how-do-i-give-the-module-the-free-space-on-the-system-disk).

#### Creating a partition on a block device

For the controller, a partition is a device of its own. After a partition is created on a block device, the controller creates a [BlockDevice](./cr.html#blockdevice) resource for the partition if the partition meets the requirements above, and stops creating one for the disk. If the disk already had a BlockDevice resource in the Consumable status, the controller deletes that resource.

A partition table without any partitions in it does not hide the disk: the disk still gets a BlockDevice resource, but it is not consumable, with the reason `HasPartitionTable` (see the [FAQ](./faq.html#why-is-a-blockdevice-not-consumable-with-the-reason-haspartitiontable)).

Example of creating a partition on a block device:

```shell
fdisk /dev/sdb
```

The controller uses information from the created resource when working with [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources.

### Updating a BlockDevice resource

The controller automatically updates information in the resource when the state of the corresponding block device on the node changes.

### Deleting a BlockDevice resource

The controller will automatically delete the resource if the corresponding block device becomes unavailable. Deletion will only occur in the following cases:
- If the resource was in Consumable status.
- If the block device belongs to a Volume Group that does not have the LVM tag `storage.deckhouse.io/enabled=true` (this Volume Group is not managed by the module controller).

{{< alert level="info" >}}
The controller performs all listed operations automatically without user intervention.

If the resource is manually deleted, it will be recreated by the controller.
{{< /alert >}}

## Working with LVMVolumeGroup resources

[BlockDevice](./cr.html#blockdevice) resources are required to create and update [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources. Currently, only local Volume Groups are supported.

[LVMVolumeGroup](./cr.html#lvmvolumegroup) resources are designed to interact with LVM Volume Groups on nodes and display current information about their state.

### Using one LVM Volume Group with both SDS storage modules

If the same LVM Volume Group must be used with **sds-replicated-volume** and **sds-local-volume** at the same time, create several thin pools in that volume group and bind them separately: reference one thin pool in [ReplicatedStoragePool](/modules/sds-replicated-volume/cr.html#replicatedstoragepool) and another in [LocalStorageClass](/modules/sds-local-volume/cr.html#localstorageclass), using the `thinPools` entries declared in the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource.

### Creating an LVMVolumeGroup resource

An [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource can be created in three ways described below.

#### Automatic creation

The controller automatically scans LVM Volume Groups on nodes. If an LVM Volume Group has the LVM tag `storage.deckhouse.io/enabled=true` and the corresponding Kubernetes resource [LVMVolumeGroup](./cr.html#lvmvolumegroup) is missing, the controller creates it automatically.

In this case, the controller automatically fills all fields in the `spec` section of the resource, except `thinPools`. To manage an existing thin pool on the node, you need to manually add information about it to the `spec` section of the resource.

#### Creation by a user

The user manually creates the resource by filling in the `metadata.name` and `spec` fields, specifying the desired state of the new Volume Group.

The specified configuration is validated. After successful validation, the controller creates the LVM Volume Group on the node according to the configuration. Then the controller updates the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource with current information about the state of the created LVM Volume Group.

#### Manual Volume Group creation on the node

The user manually creates a Volume Group on the node using standard LVM commands.

After creating the Volume Group, the user adds the LVM tag `storage.deckhouse.io/enabled=true` to transfer control to the controller.

The controller automatically discovers the Volume Group with this tag and creates the corresponding [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource.

#### Examples of creating LVMVolumeGroup resources

The examples below show various configuration options using different selectors and with or without thin pool.

After an upgrade, a free multipath disk or partition may have a new BlockDevice name. Before selecting it by `kubernetes.io/metadata.name`, verify its WWID with `multipath -ll` and look up its current name with `d8 k get blockdevices -o wide`. Check existing selectors for groups that have not been created yet.

An unambiguous full WWN, PV UUID or recorded WWID match preserves the existing BlockDevice and its labels. Otherwise a free device can lose its old name and labels. Save custom metadata before upgrading and check the agent log for keys to restore.

Examples without thin pool:

Creating an LVM Volume Group with selection of specific devices by [BlockDevice](./cr.html#blockdevice) resource names (using `matchExpressions`):

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroup
metadata:
  name: "vg-0-on-node-0"
spec:
  type: Local
  local:
    nodeName: "node-0"
  blockDeviceSelector:
    matchExpressions:
      - key: kubernetes.io/metadata.name
        operator: In
        values:
          - dev-07ad52cef2348996b72db262011f1b5f896bb68f
          - dev-e90e8915902bd6c371e59f89254c0fd644126da7
  actualVGNameOnTheNode: "vg-0"
```

Creating an LVM Volume Group with selection of all devices on the node (using `matchLabels`):

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroup
metadata:
  name: "vg-0-on-node-0"
spec:
  type: Local
  local:
    nodeName: "node-0"
  blockDeviceSelector:
    matchLabels:
      kubernetes.io/hostname: node-0
  actualVGNameOnTheNode: "vg-0"
```

Examples with thin pool:

Creating an LVM Volume Group with thin pool and selection of specific devices by names (using `matchExpressions`):

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroup
metadata:
  name: "vg-0-on-node-0"
spec:
  type: Local
  local:
    nodeName: "node-0"
  blockDeviceSelector:
    matchExpressions:
      - key: kubernetes.io/metadata.name
        operator: In
        values:
          - dev-07ad52cef2348996b72db262011f1b5f896bb68f
          - dev-e90e8915902bd6c371e59f89254c0fd644126da7
  actualVGNameOnTheNode: "vg-0"
  thinPools:
    - name: thin-1
      size: 250Gi
```

Creating an LVM Volume Group with thin pool and selection of all devices on the node (using `matchLabels`):

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroup
metadata:
  name: "vg-0-on-node-0"
spec:
  type: Local
  local:
    nodeName: "node-0"
  blockDeviceSelector:
    matchLabels:
      kubernetes.io/hostname: node-0
  actualVGNameOnTheNode: "vg-0"
  thinPools:
    - name: thin-1
      size: 250Gi
```

{{< alert level="info" >}}
You can use any convenient selectors for [BlockDevice](./cr.html#blockdevice) resources. For example, select all devices on a node (using `matchLabels`) or part of devices by specifying their names or other parameters.

The `spec.local` field is mandatory for the `Local` type. If there's a discrepancy between the name in `spec.local.nodeName` and selectors, [LVMVolumeGroup](./cr.html#lvmvolumegroup) creation will not be executed.
{{< /alert >}}

{{< alert level="warning" >}}
All selected block devices must belong to the same node for [LVMVolumeGroup](./cr.html#lvmvolumegroup) with type `Local`.
{{< /alert >}}

#### Creating an LVMVolumeGroup with file-backed devices

When dedicated block devices are not available, you can allocate part of an existing filesystem for LVM by using file-backed devices (`spec.fileDevices`). The agent will create a preallocated file, attach it as a loop device, and use it as an LVM Physical Volume.

`spec.fileDevices[].directory` may be omitted: the module's admission webhook then sets it to the current `fileDevicesDirectory` when the entry is created, and the value is stored in the resource, so a later change of the setting does not move existing entries. A directory that is given must be inside the base directory configured by the `fileDevicesDirectory` module setting (default `/var/lib/deckhouse/sds/file-devices`); the agent rejects paths outside it so a stray entry cannot fill an arbitrary host path. To place backing files on a dedicated data disk, mount the disk on the node and set `fileDevicesDirectory` to its mount point in the module configuration.

Creating a Volume Group backed by a 50Gi file on an existing filesystem:

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroup
metadata:
  name: "vg-file-on-node-0"
spec:
  type: Local
  local:
    nodeName: "node-0"
  actualVGNameOnTheNode: "vg-file"
  fileDevices:
    - name: data-0
      sizeLimit: 50Gi
```

`sizeLimit` may also be a share of the filesystem that holds the directory: `sizeLimit: 40%` is converted to bytes on each node, so one LVMVolumeGroupSet template fits nodes with disks of different sizes, and the file device grows when the filesystem is enlarged. The older field `size` (an absolute size) still works and is deprecated; an entry has one of the two, and can move from `size` to a `sizeLimit` that is not smaller.

Combining block devices and file-backed devices in a single Volume Group:

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroup
metadata:
  name: "vg-mixed-on-node-0"
spec:
  type: Local
  local:
    nodeName: "node-0"
  blockDeviceSelector:
    matchExpressions:
      - key: kubernetes.io/metadata.name
        operator: In
        values:
          - dev-07ad52cef2348996b72db262011f1b5f896bb68f
  actualVGNameOnTheNode: "vg-mixed"
  fileDevices:
    - name: data-0
      directory: /var/lib/deckhouse/sds/file-devices
      sizeLimit: 100Gi
```

{{< alert level="warning" >}}
File-backed devices add overhead due to double indirection (LVM on loop device on filesystem). Use them only when dedicated block devices are not available.
{{< /alert >}}

##### Growing a file-backed Volume Group

The straightforward way is to raise the size of an existing entry:

```yaml
  fileDevices:
    - name: data-0
      directory: /var/lib/deckhouse/sds/file-devices
      sizeLimit: 100Gi         # was 50Gi
```

The agent grows the backing file, tells the loop device to re-read it and resizes the Physical Volume. All three steps run online: nothing is unmounted, no logical volume is deactivated, and volumes in use keep working throughout. A thin pool sized as a percentage of the Volume Group follows automatically.

`sizeLimit` can only be increased (an absolute value only to a larger absolute value, a share only to a larger share). Lowering it is rejected at admission: returning capacity means shrinking the Volume Group (`pvmove` + `vgreduce`), which can be impossible when the remaining Physical Volumes have no room and is destructive when it is not. For block devices the module only removes a Physical Volume that is already empty, see [Extracting a BlockDevice resource from LVMVolumeGroup](#extracting-a-blockdevice-resource-from-lvmvolumegroup).

When the extra capacity has to come from a different filesystem, add a new entry instead:

```yaml
  fileDevices:
    - name: data-0        # unchanged
      directory: /var/lib/deckhouse/sds/file-devices
      sizeLimit: 50Gi
    - name: data-1        # new file, new loop device, new PV
      directory: /mnt/second-disk/sds-file-devices
      sizeLimit: 50Gi
```

Entries are distinguished by name, so several entries of the same size may share a directory.

An entry that has not been provisioned — it is absent from `status.nodes[].fileDevices`, for example because the agent rejected it — can be removed from the spec. Removing an entry that backs a live Physical Volume is not supported: the module never shrinks a Volume Group. The agent reports such a removal on the `VGConfigurationApplied` condition and leaves the Physical Volume in place; restore the entry, or remove the Physical Volume manually with `pvmove` + `vgreduce` + `pvremove`.

{{< alert level="warning" >}}
Prefer raising an existing entry over adding entries: at most 32 are allowed, and every one of them costs a loop device, a Physical Volume and Volume Group metadata. Thick logical volumes requesting contiguous space also become harder to place as free space is spread across many small Physical Volumes.
{{< /alert >}}

{{< alert level="info" >}}
The agent automatically recovers loop device mappings after a node reboot.

To reclaim space taken by deleted data without changing any size, use `fstrim` — see the [FAQ](./faq.html#how-do-file-backed-devices-filedevices-work).
{{< /alert >}}

### Updating an LVMVolumeGroup resource

To change the desired state of a Volume Group or thin pool on nodes, modify the `spec` field of the corresponding [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource. The controller automatically validates the new data and, if correct, makes the necessary changes to entities on the node.

The controller automatically updates the `status` field of the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource, displaying current data about the corresponding LVM Volume Group on the node. It is not recommended to manually modify the `status` field.

{{< alert level="info" >}}
The controller does not modify the `spec` field, as it reflects the desired state of the LVM Volume Group. To change the state of the corresponding LVM Volume Group on the node, the user can modify the `spec` field.
{{< /alert >}}

#### Adding capacity on a node used by a LocalStorageClass

A [LocalStorageClass](/modules/sds-local-volume/cr.html#localstorageclass) accepts only one [LVMVolumeGroup](./cr.html#lvmvolumegroup) per node. Several LVMVolumeGroup resources may exist on the same node, but each of them must be used in a different LocalStorageClass. If a LocalStorageClass lists two LVMVolumeGroup resources from the same node, it goes to the `Failed` phase with the following reason:

```text
Some LVMVolumeGroups use the same node (|node: LVG names): |node1: vg-1-on-node1,vg-2-on-node1,
```

The restriction exists for two reasons:

- A volume of the storage class is placed by node: the CSI driver picks the single LVMVolumeGroup of the class on the node selected by the scheduler.
- Separate Volume Groups do not share free space. Thin volumes in a thin pool of one Volume Group cannot grow into another Volume Group, even when it has free space.

To add capacity on such a node, extend the Volume Group that is already in the LocalStorageClass instead of creating a new LVMVolumeGroup resource: change `spec.blockDeviceSelector` of the existing LVMVolumeGroup so that it also selects the new [BlockDevice](./cr.html#blockdevice) resource. The controller adds the device to the Volume Group. A thin pool whose `size` is set as a percentage grows together with the Volume Group; for a thin pool with an absolute `size`, increase the value in `spec.thinPools`.

### Deleting an LVMVolumeGroup resource

#### When the Volume Group becomes unavailable

The resource is not deleted automatically if the Volume Group specified in it becomes unavailable (for example, all block devices that made up the Volume Group were disconnected on the node). The resource remains, and its `VGReady` condition is set to `False` with the reason `ScanFailed` and a message naming the missing Volume Group. To remove such a resource, delete it manually as described below.

#### Manual deletion

The user can delete the LVM Volume Group on the node along with the associated LVM Physical Volumes by deleting the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource:

```shell
d8 k delete lvg %lvg-name%
```

#### Deletion protection

The user can prevent deletion of the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource by adding the `storage.deckhouse.io/deletion-protection` annotation to the resource. If this annotation is present, the controller will not delete either the resource or the corresponding Volume Group until the annotation is removed from the resource.

{{< alert level="warning" >}}
If the deleting [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource contains a Logical Volume (even if it's only a thin pool specified in `spec`), you must manually delete all Logical Volumes in the Volume Group being deleted. Otherwise, neither the resource nor the Volume Group will be deleted.
{{< /alert >}}

### Extracting a BlockDevice resource from LVMVolumeGroup

To extract a [BlockDevice](./cr.html#blockdevice) resource from an [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource, do the following:

1. Modify the `spec.blockDeviceSelector` field of the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource (add other selectors) or modify the corresponding labels on the [BlockDevice](./cr.html#blockdevice) resource so they no longer match the [LVMVolumeGroup](./cr.html#lvmvolumegroup) selectors.
1. If the Physical Volume of the device holds data, move it off with `pvmove <device>` on the node. The module never moves data.
1. Remove the empty Physical Volume from the Volume Group. Either let the agent do it (see below) or run `vgreduce <vg> <device>` and `pvremove <device>` on the node.

By default, the agent does not remove anything. While a device that has left the selector is still in the Volume Group, the `VGConfigurationApplied` condition is `False` with the reason `ValidationFailed`, and the Volume Group is not extended further. The message of the condition names the device and what is in the way: the amount of data on its Physical Volume and the `pvmove` to run, or, if the Physical Volume is empty, the `spec.releaseEmptyBlockDevices` field. While the field is `false`, the agent runs no LVM command for this message: it is built from the agent's latest scan of the node and refreshed periodically.

#### Releasing empty Physical Volumes automatically

Set `spec.releaseEmptyBlockDevices` to `true` on the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource (or in `spec.lvmVolumeGroupTemplate` of an [LVMVolumeGroupSet](./cr.html#lvmvolumegroupset), from where it is copied to every LVMVolumeGroup of the set) to let the agent run `vgreduce` and `pvremove` for a device that has left `blockDeviceSelector`. The agent acts only when all of the following hold:

- The BlockDevice resource exists, its labels do not match `blockDeviceSelector`, and it has no `Missing` condition. A device that has disappeared from the node is not a device taken out of the selector, and the agent leaves it alone.
- No other BlockDevice on the same node carries the same Physical Volume. Two BlockDevices with one Physical Volume mean that the device has changed its identity or is seen through another path, for example after its multipath map was removed, and not that it was taken out of the selector.
- The Physical Volume is found in LVM by the UUID recorded in the status of the resource, never by its path alone, and holds no data: `pv_used` is zero when it is read from LVM right before `vgreduce`.
- The Physical Volume belongs to the Volume Group of this resource, and the Volume Group carries the `storage.deckhouse.io/lvmVolumeGroupName` tag with the name of this resource, is not shared (lvmlockd), is listed by LVM on this node (a Volume Group whose system ID belongs to another host is not), and keeps at least one other Physical Volume. The last Physical Volume is never removed.
- No `pvmove` is running in the Volume Group.
- No thin pool whose `size` is a percentage would be larger than that percentage of the Volume Group without this Physical Volume (see below).
- All of the above held on two reconciliation passes in a row, at least a minute apart, so that a label changed and changed back does not remove a disk.

A Physical Volume that still holds data is never touched, whatever the value of the field. `vgreduce` is run without `--removemissing` and `--force`, so LVM itself also refuses a Physical Volume that is in use. After `pvmove` ends, the agent notices the empty Physical Volume on its next retry and removes it.

A Physical Volume that is in no Volume Group is not removed automatically, even if its device was in this resource before: the condition names it, and `pvremove` is run by hand. The only exception is a Physical Volume the agent has just taken out of the Volume Group itself.

If `vgreduce` went through and `pvremove` failed, for example because something held the disk open, the agent retries `pvremove` at least once a minute, also after a restart. While it does, `status.releasingPhysicalVolumes` names the Physical Volume, the BlockDevice and the last error:

```shell
d8 k get lvg %lvg-name% -o jsonpath='{.status.releasingPhysicalVolumes}'
```

The agent wipes only a Physical Volume that its own `vgreduce` took out of the Volume Group: `removedFromVG` is `true` for it. Before each attempt the agent reads LVM again. It wipes the label only if the Physical Volume has the same UUID, is in no Volume Group and is still on the same BlockDevice. It gives up for good, leaves the disk as it is and records the `PhysicalVolumeReleaseGivenUp` event with the reason if:

- the Physical Volume is in another Volume Group, or the disk has another Physical Volume or another signature;
- the disk or its BlockDevice is gone, or another BlockDevice has the same Physical Volume. A disk that comes back later is not wiped;
- the BlockDevice matches `blockDeviceSelector` again, or `spec.releaseEmptyBlockDevices` was turned off;
- the Volume Group is not on the node or no longer has the tag of this resource;
- `vgreduce` of the agent is not known to have succeeded, for example because the agent was restarted while it ran.

If LVM no longer sees the Physical Volume, there is nothing to wipe, and the entry is removed without an event.

If the disk is not used by anything else, run `pvremove <device>` on the node after that. An earlier version of the module ignores the field and does not retry, so after a rollback `pvremove` is also run by hand.

{{< alert level="warning" >}}
Enable the field only with a `blockDeviceSelector` on labels that stay with the device, such as labels you set on the BlockDevice resources yourself. Do not select by the `status.blockdevice.storage.deckhouse.io/*` labels: the agent changes them itself when the state of the device changes, and the device then leaves the selector without anyone asking for it. A device that changes its identity gets a new BlockDevice, which neither the labels set on the old one nor its name select: while the old BlockDevice exists, the agent refuses to act, and after it is deleted, an empty Physical Volume of such a device is released.
{{< /alert >}}

The field applies to block devices only. A file device is changed through `spec.fileDevices`, see the [FAQ](./faq.html#how-do-file-backed-devices-filedevices-work).

Thin pools are never shrunk. A thin pool whose `size` is a percentage is checked against the Volume Group without the Physical Volume: if the thin pool is already larger than its percentage of the smaller Volume Group, the resource would fail validation after `vgreduce`, so the agent does not remove the Physical Volume and the condition names the thin pool. To release such a device, first set the `size` of the thin pool to an absolute value no smaller than its current size. Otherwise, only the free space of the Volume Group becomes smaller.

### Physical Volume labels when deleting an LVMVolumeGroup

Before `vgremove`, the agent records each Physical Volume UUID and its BlockDevice in `status.releasingPhysicalVolumes` with `vgRemoval: Pending`. If `status.vgUUID` is empty, the same update records the UUID of the Volume Group verified on the node. Once the Volume Group is gone, `vgRemoval` changes to `Removed`. This cleanup runs independently of `spec.releaseEmptyBlockDevices`.

If `pvremove` fails, the agent keeps the finalizer, reports the reason in `VGConfigurationApplied` and retries, including after a restart. If a Volume Group has reused the name, the agent compares its UUID with `status.vgUUID`. If either UUID is missing, the agent keeps the finalizer until it can identify the group.

For an older `Pending` record with `missing VG UUID`, check the node in `spec.local.nodeName`:

1. Run `vgs -o vg_name,vg_uuid,vg_tags`, `pvs -o pv_name,pv_uuid,vg_name,vg_uuid` and `lvs -a -o vg_name,vg_uuid,lv_name`. Compare the group and all its PV UUIDs with the LVM metadata backup from before deletion and `status.releasingPhysicalVolumes`. Check that all disks are accessible and there are no duplicate names or UUIDs.
2. Only if the original group is uniquely identified, still intended for deletion and has no logical volumes or users, have the storage administrator remove that empty group with `vgremove` without force. The agent will retry PV cleanup. If the name has been reused, a disk is missing or ownership is uncertain, leave the disks and finalizer intact and contact support with the reports and the resource YAML. Do not copy a UUID from a name match into the status.

The agent checks that LVM and the BlockDevice point to the same disk and the Physical Volume belongs to no Volume Group. If a path cannot be resolved, the agent retries. If LVM reports a duplicate Physical Volume UUID or the disk disappears, changes identity or joins another group, the agent leaves the label in place and reports `PhysicalVolumeReleaseGivenUp`. An older controller can drop `vgRemoval` during a rolling update. In that case or after a rollback to v0.13.0, check for remaining labels before reusing the disks.

## Protection against data leakage between volumes

When deleting files, the operating system does not physically delete the contents, but only marks the corresponding blocks as "free". If a new volume receives physical blocks previously used by another volume, the previous user's data may remain in them.

### Data leakage problem

Data leakage is possible under the following conditions:

1. User #1 created a volume from StorageClass 1 on node 1 (mode "Block" or "Filesystem" doesn't matter), placed data in it, and then deleted the volume.
1. Physical blocks occupied by user #1 are marked as free, but their contents are not cleared.
1. User #2 requests a new volume from the same StorageClass 1 on the same node 1 in "Block" mode.
1. When allocating volumes, the system may provide the same physical blocks that user #1 previously used.
1. User #2 gets access to user #1's data that remained in these blocks.

### Thick volumes

To prevent leaks through thick volumes, the `volumeCleanup` parameter is provided, which allows you to select the volume cleanup method before deleting the Physical Volume.

#### Available cleanup methods

- Parameter not specified — no additional actions are performed when deleting a volume. Data may remain available to the next user who gets the same volume.

- `RandomFillSinglePass` — the volume will be overwritten with random data once before deletion. Not recommended for solid-state drives as it reduces the drive lifespan.

- `RandomFillThreePass` — the volume will be overwritten with random data three times before deletion. Not recommended for solid-state drives as it reduces the drive lifespan.

- `Discard` — all volume blocks will be marked as free using the `discard` system call before deletion. This option is only applicable to solid-state drives.

#### Recommendations for using `Discard`

Most modern solid-state drives guarantee that after executing the `discard` command, a block will not return previous data when read. This makes the `Discard` option the most effective way to prevent data leakage when using solid-state drives.

The following limitations should be considered:

- Cell clearing is a relatively long operation, so it's performed by the device in the background.
- Many drives cannot clear individual cells, only groups of cells (pages).
- Not all drives guarantee immediate unavailability of freed data.
- Not all drives that claim such guarantees actually meet them in practice.

It's not recommended to use drives that don't guarantee Deterministic TRIM (DRAT) and Deterministic Read Zero after TRIM (RZAT) or haven't been tested for compliance with these standards.

### Thin volumes

When a thin volume block is released via `discard` by the guest operating system, the command is passed to the physical device. When using a hard disk drive or when there's no `discard` support on the solid-state drive, data may remain in the thin pool until the block is reused by another volume.

Users only have access to thin volumes, not the thin pool itself. When allocating a new volume from the pool for thin volumes, LVM performs zeroing of the thin pool block before using it. This prevents data leakage between clients and is guaranteed by the `thin_pool_zero=1` setting in LVM.
