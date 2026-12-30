---
title: "sds-node-configurator module: FAQ"
description: "sds-node-configurator module: frequently asked questions and answers."
weight: 2
---
{{< alert level="warning" >}}
Module functionality is guaranteed only when using stock kernels provided with [supported distributions](/products/kubernetes-platform/documentation/v1/reference/supported_versions.html#linux).

Module functionality when using other kernels or distributions is possible but not guaranteed.
{{< /alert >}}

## Why are BlockDevice and LVMVolumeGroup resources not created in the cluster?

- Check that the agent runs on the node: `d8 k -n d8-sds-node-configurator get pods -l app=sds-node-configurator -o wide`. If it is missing, check `disableDs` and `dataNodes.nodeSelector` in the [module settings](./configuration.html). With an empty or omitted selector, only nodes labelled for `sds-local-volume`, `sds-replicated-volume` or `sds-elastic` run the agent.

- [BlockDevice](./cr.html#blockdevice) resources may not be created if devices do not pass controller filtering. Ensure that devices meet the [requirements](./resources.html#controller-requirements-for-devices).

- For virtual machines, a common cause is a virtual disk without a serial number. See ["How to configure serial numbers for virtual disks?"](#how-to-configure-serial-numbers-for-virtual-disks) for how to check and set it.

- With a usual layout, the disk the OS is installed on and its partitions get no [BlockDevice](./cr.html#blockdevice) resources; see [The system disk](./resources.html#the-system-disk) for why. For how to give the module the free space on it, see ["How do I give the module the free space on the system disk?"](#how-do-i-give-the-module-the-free-space-on-the-system-disk).

- [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources may not be created due to the absence of [BlockDevice](./cr.html#blockdevice) resources in the cluster, as their names are used in the [LVMVolumeGroup](./cr.html#lvmvolumegroup) specification.

- If [BlockDevice](./cr.html#blockdevice) resources exist but [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources are missing, ensure that existing LVM Volume Groups on the node have the LVM tag `storage.deckhouse.io/enabled=true`.

- A device that kubelet has published to a pod as a block volume (a `volumeMode: Block` PersistentVolume, e.g. a virtual machine's disk on a hypervisor) never becomes a [BlockDevice](./cr.html#blockdevice), and a Volume Group inside it never becomes an [LVMVolumeGroup](./cr.html#lvmvolumegroup), even when it carries the module's tags: the LVM inside such a volume belongs to the volume's consumer (a nested cluster), not to the node. The agent reads the set of published devices from kubelet's `/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices` tree and reports its size as the `sds_node_configurator_published_block_devices` metric; `sds_node_configurator_published_devices_directory_present` is `0` when that tree is not where the agent expects it.

- A multipath map with no usable path (no slaves left, or every path failed, as `multipath -ll` shows after a SAN volume was unmapped while the map stayed) never becomes a [BlockDevice](./cr.html#blockdevice), and the agent's LVM commands do not read it: reading such a map blocks in the kernel instead of failing, and a blocked scan holds every device it opened before, which is what stops a CSI driver from detaching its volume from the node.
  The agent only steps around such maps; the `sds_node_configurator_unreadable_multipath_maps` metric counts them, and the agent log names them whenever the set changes. A scan that still blocks past `CMD_DEADLINE_DURATION` is left running rather than killed (killed, it would become a D-state process that stays until the map is released or the node is rebooted); `sds_node_configurator_lvm_scans_abandoned_total` counts these and `sds_node_configurator_lvm_scans_outstanding` is `1` while such a process is still on the node. Remove the maps with `multipath -f <map>` after disabling queueing on them (`dmsetup message <map> 0 fail_if_no_path`), and the abandoned scan exits on its own.
  A command that changes LVM (`lvcreate`, `vgextend` and so on) is not killed at the deadline either: killed between two writes, it could leave the Volume Group half changed. Until it exits and the agent has read LVM again, the agent changes nothing else in that Volume Group, and its resources say so in their status; `sds_node_configurator_lvm_changes_outstanding` is `1` while the process is running.

- A path of a multipath map (a device listed in `/sys/block/dm-N/slaves` of a map whose `dm/uuid` starts with `mpath-`) never becomes a [BlockDevice](./cr.html#blockdevice), even when `lsblk` shows it without the `mpath_member` filesystem type. udev marks a path `mpath_member` only if multipath claimed it when it appeared, and with `find_multipaths yes` it does not claim a path that appeared before the LUN's WWID was registered — the order in which a CSI driver connects a volume. Such a path is a raw way into the LUN the map serves; an LVM Volume Group on it would overwrite the volume's data.

<a id="restart-with-abandoned-scan"></a>

## Why can restarting or updating the agent leave a node without it?

This happens when an LVM command of the agent is blocked on a device that does not answer, for example a multipath map with no usable path. The command runs in the agent's container, so the container cannot stop until the device is released. The pod stays in `Terminating`, the DaemonSet does not start a new one, and nothing manages LVM on the node. Any stop of the container leads to this: deleting the pod, updating the module or running out of memory.

Before restarting the agent or updating the module, check that no node has such a command. The alerts `D8SdsNodeConfiguratorLVMScanAbandoned` and `D8SdsNodeConfiguratorLVMChangeAbandoned` report one after 5 minutes; this query shows it at once and must return nothing:

```promql
sds_node_configurator_lvm_scans_outstanding > 0 or sds_node_configurator_lvm_changes_outstanding > 0
```

If it returns a node, follow the steps of the alert: find the device, restore its paths or stop queueing on the dead map (`dmsetup message <map> 0 fail_if_no_path`), and wait for the command to exit. Then restart or update the agent.

If the pod is already stuck in `Terminating`, release the device the same way: the process exits and the new pod starts on its own. Reboot the node only if the device cannot be released or the process stays after that.

## A nested cluster's Logical Volumes are still active on the hypervisor after the upgrade. What do I do with them?

Before the agent learned to keep away from published block volumes, it could activate a nested cluster's Volume Group right through a virtual machine's disk: the guest's thin pools and Logical Volumes appeared on the hypervisor as device-mapper devices stacked on the published volume. Upgrading does not undo that. The agent now rejects the volume and everything stacked on it, so its `lvs` no longer lists those Logical Volumes and `vgchange -an` cannot find their Volume Group — but the device-mapper devices stay, and they hold the volume open. The symptom appears when the virtual machine's disk is deleted: `lvremove` fails with `Logical volume … is used by another device`, and the PersistentVolumeClaim stays `Terminating`.

Remove those mappings by hand, on the node:

1. Find them. The agent logs the set when it starts and whenever it changes — `devices published to workloads as block volumes, with their partitions and holders: <count>: <kernel names>` — and `dmsetup ls --tree` shows what is stacked on each published volume. A device stacked on a published volume is the guest's, seen through the volume.
2. Make sure nothing on the hypervisor holds it: `dmsetup info -c --noheadings -o name,open_count <name>` must report `0`.
3. Remove it, from the top of the stack down: `dmsetup remove <name>`. A mapping that still has something on top of it answers `Device or resource busy` — remove that first.

The guest's data is not touched: the virtual machine reads its disk through the published volume, not through the hypervisor's mapping, and the guest's own LVM activates its Logical Volumes inside the machine as before. Delete the stale [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources that described those Volume Groups afterwards; the agent no longer sees the Volume Group, so deleting the resource does not touch it.

## Why does an LVMVolumeGroup report `BlockDeviceNotFound` or `NodeNotDescribed`?

Both reasons appear on the `VGReady` condition and mean the same thing: a Physical Volume of the Volume Group has no [BlockDevice](./cr.html#blockdevice) resource naming it, so `status.nodes` cannot list that device. They differ in how much of the node the agent could still describe, and that difference decides whether the Volume Group keeps taking new volumes.

| Reason | Meaning | What to do |
|---|---|---|
| `BlockDeviceNotFound` | Some Physical Volumes were named, some were not. `status.nodes` was refreshed in that same pass, so `vgSize`, `vgFree` and thin-pool usage are current — only the entries for the unnamed devices are missing. The Volume Group stays `Ready` and keeps receiving volumes. | Usually nothing: it clears within seconds, once the block-device discoverer registers the device. If it persists, the device is one that never becomes a `BlockDevice` — see below. |
| `NodeNotDescribed` | Not one Physical Volume could be named, so the agent declined to overwrite `status.nodes` at all. What the resource shows is an earlier pass's status, and its free space is as old as that pass. The LVMVolumeGroup leaves `Ready` on purpose, and the scheduler stops placing new volumes on it. | Find out why the node's devices produce no `BlockDevice` at all — see below — then check the agent's log on that node. |

A device never becomes a `BlockDevice` in two cases, and in both the condition stays until you act:

- it is smaller than the minimum size the controller accepts (see the [requirements](./resources.html#controller-requirements-for-devices));
- it is excluded by a [BlockDeviceFilter](./cr.html#blockdevicefilter).

The agent retries for a bounded number of discovery passes and then stops, logging that it has given up; the condition keeps reporting the state. Editing the `BlockDeviceFilter` to admit the device runs a discovery pass of its own, so the Volume Group recovers without an agent restart.

An LVMVolumeGroup that has never described its node stays in the `Pending` phase rather than `NotReady`, because the `AgentReady` condition is only ever set on a resource whose `status.nodes` names a node. Its aggregate `Ready` message carries the blocking reason, so `kubectl describe` shows the cause rather than a bare "waiting for the conditions AgentReady to be configured".

## Why did the LVMVolumeGroup resource and Volume Group remain after deletion attempt?

This situation can occur in four cases:

1. The Volume Group contains Logical Volumes.

   The controller is not responsible for deleting Logical Volumes from the node. If the Volume Group created using the resource contains Logical Volumes, delete them manually on the node. After that, the resource and Volume Group along with Physical Volumes will be automatically deleted.

1. The resource has the `storage.deckhouse.io/deletion-protection` annotation.

   This annotation protects the resource and the Volume Group it created from deletion. Remove the annotation by running the command:

   ```shell
   d8 k annotate lvg %lvg-name% storage.deckhouse.io/deletion-protection-
   ```

   After executing the command, the resource and Volume Group will be automatically deleted.

1. The resource has finalizers of other controllers.

   The agent does not touch the Volume Group while another controller still holds the resource. The `VGConfigurationApplied` condition names the finalizers it waits for:

   ```shell
   d8 k get lvg %lvg-name% -o jsonpath='{.status.conditions[?(@.type=="VGConfigurationApplied")].message}'
   ```

   Once their owners remove them, the resource and Volume Group will be automatically deleted.

1. A disk of the Volume Group is disconnected.

   If LVM on the node does not find the Volume Group, the agent looks for signs of a lost disk: BlockDevices of the node that still name this Volume Group and multipath maps with no usable path. While there are any, the resource stays, and the `VGConfigurationApplied` condition says why. Connect the disk again: the agent then removes the Volume Group and the resource. If the disk will not come back, delete the BlockDevices named in the condition, or remove the multipath maps with no usable path from the node. The Volume Group is not erased from the lost disk. If the disk is connected later, see [A disk came back with a Volume Group whose resources were deleted](#a-disk-came-back-with-a-volume-group-whose-resources-were-deleted-what-do-i-do-with-it).

1. The node of the resource was deleted from the cluster.

   Only the agent of a node removes its finalizer `storage.deckhouse.io/sds-node-configurator`, and a deleted node has no agent. The controller removes the finalizer for it once the node has been gone for `missingNodeGracePeriodMinutes` of the module configuration (10 minutes by default) and no LVMLogicalVolume or LVMLogicalVolumeSnapshot is left on the resource. The Volume Group stays on the node's disks. See [A node was deleted from the cluster](#a-node-was-deleted-from-the-cluster-what-happens-to-its-resources-and-how-do-i-clean-them-up).

## Why is the name of a volume, snapshot or thin pool too long?

With the default LVM settings (full metadata validation), the combined names of the Volume Group and the Logical Volume, snapshot or pool on the node must fit in 124 bytes. The device-mapper name also has to fit in 127 bytes: join the names with one hyphen and count each hyphen inside either name twice. An underscore counts once. For a thin pool, include six extra bytes in both checks for `_tdata`, `_tmeta` or `-tpool`.

The agent reports the excess in `status.reason` for a volume or snapshot and in the `VGConfigurationApplied` condition for a pool.

- Volume: recreate the failed `LVMLogicalVolume` with a shorter `spec.actualLVNameOnTheNode`. This field is immutable.
- Snapshot: recreate the failed `LVMLogicalVolumeSnapshot` with a shorter `spec.actualSnapshotNameOnTheNode`. Editing a snapshot in the `Failed` phase does not trigger another attempt.
- Thin pool: replace the rejected entry in `LVMVolumeGroup.spec.thinPools` with a new entry that has a shorter name.

## Why does an LVMLogicalVolume not accept an existing Logical Volume?

The agent tells its Logical Volumes by the LVM tag `storage.deckhouse.io/lvmLogicalVolumeName=<name of the LVMLogicalVolume>`, which it sets when it creates them. A Logical Volume that has the right name but not the tag may hold somebody else's data, so the agent does not serve, extend, erase or remove it. The LVMLogicalVolume gets the `Failed` phase, and the reason names the Logical Volume and the command that hands it over:

```shell
d8 k get lvmlogicalvolume <name> -o jsonpath='{.status.reason}'
```

Look at the Logical Volume on the node first:

```shell
lvs -o vg_name,lv_name,lv_size,pool_lv,lv_attr,lv_tags <vg>/<lv>
```

- If it is the volume of this resource, add the tag. The agent accepts the Logical Volume on the next check. From then on the module manages it: deleting the LVMLogicalVolume removes the Logical Volume together with its data.

  ```shell
  lvchange --addtag storage.deckhouse.io/lvmLogicalVolumeName=<name> <vg>/<lv>
  ```

- If it is not, delete the LVMLogicalVolume and create one with another `spec.actualLVNameOnTheNode`. Deleting the resource leaves the Logical Volume in place.

If the tag names another LVMLogicalVolume, the Logical Volume belongs to that one. Do not change the tag while that resource exists.

### Sources of clones and snapshots

The same tag is checked on the source right before a clone or a snapshot is created from it. A volume restored from a snapshot needs the tag of that LVMLogicalVolumeSnapshot on the Logical Volume of the snapshot. If the Logical Volume under the name of the source belongs to somebody else, nothing is created, and the reason is in the `status.reason` of the new resource.

The tag has the name of the resource. If the source is deleted and created again under the same name while its clone or snapshot is waiting, the check does not tell the new volume from the old one. Do not reuse the name of a source until its clones and snapshots are `Created`.

### Volumes created before the tag was introduced

After the upgrade, the agent tags the Logical Volumes of the existing LVMLogicalVolumes itself, when nothing speaks against it: the resource has already been in the `Created` phase, the type, the thin pool and the allocation match, the size is not less than the recorded one, and no other LVMLogicalVolume claims the same Logical Volume. Otherwise the volume gets the `Failed` phase with the reason. The Logical Volume and its data are not touched and stay available, but the volume is not extended until the tag is added by hand.

If such a volume is deleted before the agent has tagged it, the agent adds the tag first and only then erases and removes the Logical Volume. If the tag cannot be added, the deletion waits, and the `Ready` condition says why.

The tag is only added to the Logical Volume that has been checked: if its UUID or tags have changed meanwhile, nothing is changed, and the check is repeated.

List the Logical Volumes of a node that have no tag:

```shell
lvs --noheadings -o vg_name,lv_name,lv_tags -S 'segtype!="thin-pool"' | grep -v storage.deckhouse.io/lvmLogicalVolume
```

### Rolling back to a version without the tag

The previous versions ignore the tag and take over any Logical Volume by its name again: an LVMLogicalVolume that was refused becomes `Created` after the rollback, and deleting it removes a Logical Volume that is not its own. Before the rollback, while the new version is still running, stop creating and deleting volumes and find the resources that were refused, are being deleted, or are left without their Logical Volume or Volume Group:

```shell
d8 k get lvg,llv,llvs -o json | jq -r '(.items | map(select(.kind == "LVMVolumeGroup") | {(.metadata.name): (.status.vgUUID // "")}) | add) as $vg
  | .items[]
  | ([.status.conditions[]? | select(.status != "True") | .message // ""] | join("; ")) as $why
  | select(.metadata.deletionTimestamp != null
      or (.status.phase | IN("Created", "Ready") | not)
      or (.kind == "LVMVolumeGroup" and $why != "")
      or (.kind == "LVMLogicalVolume" and (.status.vgUUID // "") != $vg[.spec.lvmVolumeGroupName]))
  | [.kind, .metadata.name, (if .metadata.deletionTimestamp then "Terminating" else .status.phase end), (if $why != "" then $why else .status.reason // "" end)] | @tsv'
```

Resolve every one of them:

- **An LVMVolumeGroup with an error.** First remove the cause named in the message: the Volume Group and its data may be intact. If a disk is missing, compare the LVMLogicalVolumes of the group with the output of `lvs`: a volume that is no longer on the node can stay in `Created`.
- **The Logical Volume is not on the node.** Bring it back or, if the data is not needed, delete the volume: an earlier version creates it again, empty.
- **The `Resizing` phase.** Wait for `Created`.
- **Being deleted.** Wait until the resource is gone. If it is not, the `Ready` condition says what holds it. A deletion that waits for a finalizer of another module has not been checked against the tag yet, so it has to finish as well.
- **The Logical Volume belongs to the resource.** Add the tag as described above. A resource being deleted is then removed together with the Logical Volume.
- **The Logical Volume does not belong to the resource.** Delete the LVMLogicalVolume, if it is not being deleted yet, and wait until it is gone: the new version leaves the Logical Volume in place. If the deletion is held because the Logical Volume has no tag, tag it with a name that no LVMLogicalVolume has, which tells the agent that it is somebody else's. Remove the tag once the resource is gone:

  ```shell
  lvchange --addtag storage.deckhouse.io/lvmLogicalVolumeName=not-managed <vg>/<lv>
  lvchange --deltag storage.deckhouse.io/lvmLogicalVolumeName=not-managed <vg>/<lv>
  ```

Delete the LVMLogicalVolumeSnapshots whose `status.reason` says that the Logical Volume is not tagged for them, too.

Roll back only when every resource in the list has been resolved. A volume with an empty `status.vgUUID` can stay in the list: check with `lvs` that its Logical Volume is on the node. The tags of the volumes that are served may stay.

### Migration from LINSTOR

A Logical Volume created by LINSTOR has no tag. The migrator of `sds-replicated-volume` creates the LVMLogicalVolumes for such volumes, and the released versions of it do not add the tag either. The agent recognizes these volumes, tags them and only then accepts them, so the migration needs no manual steps. A migration interrupted by the upgrade of `sds-node-configurator` goes on as well.

An untagged Logical Volume is accepted this way only if all of the following is true:

- The Logical Volume is named `<resource>_00000`, and the LVMLogicalVolume has exactly the name the migrator gives it: `<resource>-<node ID from 0 to 31>-<hash of the LVMVolumeGroup and thin pool names>`.
- The type, the thin pool and the allocation match, and the Logical Volume is not smaller than `spec.size`.
- No other LVMLogicalVolume names the same Logical Volume in the same LVMVolumeGroup.
- The LVMLogicalVolume has never been `Created` and is not being deleted.

The agent records the `AdoptedFromLINSTOR` Event on the LVMLogicalVolume. After that the volume is like any other one: deleting the LVMLogicalVolume removes the Logical Volume together with its data. If the LVMLogicalVolume is deleted before the Logical Volume has been tagged, the Logical Volume stays on the node.

If a condition is not met, the LVMLogicalVolume gets the `Failed` phase, the Logical Volume is left alone, and the agent log says which condition it is. Check the Logical Volume and add the tag by hand as described [above](#why-does-an-lvmlogicalvolume-not-accept-an-existing-logical-volume). The same applies to LVMLogicalVolumes with other names that you create for LINSTOR volumes yourself.

## Why is an LVMLogicalVolume `Failed` with "is no longer in VG"?

The volume was created, and later its Logical Volume disappeared from the Volume Group: for example, the disk with its thin pool failed and `vgreduce --removemissing --force` was run, or the Logical Volume was removed or renamed by hand. The agent does not create such a volume again: the new one would be empty, and an application would take it for its own data.

The agent decides so only when LVM shows the whole Volume Group and the volume is not in it. While a disk is missing, the Volume Group is not found or LVM cannot be read, the phase does not change. The same goes for a Volume Group that has been replaced by another one of the same name: its UUID is not the one in `status.vgUUID` of the volume. If the old Volume Group will not come back, delete the volume.

What to do:

- **The data is lost or is in a backup.** Delete the volume and create a new one. For a volume of `sds-local-volume`, stop its Pods, delete the PersistentVolumeClaim, create it again and restore the data. With the `Retain` policy, delete the PersistentVolume and the LVMLogicalVolume as well.
- **The Logical Volume was renamed.** Give it back the name from `spec.actualLVNameOnTheNode` with `lvrename`.
- **The Logical Volume was removed by mistake.** Stop using the Volume Group and restore its metadata with `vgcfgrestore`. This rolls back every later change in the Volume Group and does not guarantee that the data is intact.
- **An empty volume under the same name is fine**, for example when the application replicates the data itself. Create the Logical Volume by hand with the tag of the resource and a size not less than `status.actualSize`:

  ```shell
  lvcreate -T <vg>/<thin pool> -V <size> -n <lv> --addtag storage.deckhouse.io/lvmLogicalVolumeName=<name>
  ```

  For a thick volume, use `lvcreate -L <size> -n <lv> --addtag storage.deckhouse.io/lvmLogicalVolumeName=<name> <vg>`, and add `-C y` if `spec.thick.contiguous` is `true`. The type and the thin pool must be the ones from the spec, otherwise the resource stays `Failed`.

Once a Logical Volume with the right name and tag is there, the agent returns the resource to `Created` by itself.

Before rolling the module back to a version without this check, deal with every volume whose Logical Volume is not on the node, including those still `Created` because the Volume Group was replaced by another one of the same name: the agent of that version creates them again, empty.

## Why is an LVMLogicalVolume not deleted?

The agent removes the Logical Volume only after every other controller has removed its finalizer from the [LVMLogicalVolume](./cr.html#lvmlogicalvolume): a finalizer of another module, such as `storage.deckhouse.io/sds-local-volume-csi` of `sds-local-volume`, means the volume may still be in use. While it waits, the resource reports it in the `Ready` condition: `status: "False"`, `reason: Deleting`, and the finalizers it waits for in the message:

```shell
d8 k get lvmlogicalvolume <name> -o jsonpath='{.status.conditions[?(@.type=="Ready")]}'
```

The finalizer belongs to the module that put it there and is removed by that module once it has released the volume (for `sds-local-volume`, when the PersistentVolume is deleted). Look for the cause on that side rather than removing the finalizer by hand: doing so lets the agent delete a Logical Volume that may still hold data in use.

The agent also keeps the resource when the LVMVolumeGroup it names is no longer the one the volume was created in: the old LVMVolumeGroup was deleted, and its name now belongs to one on another node or for another Volume Group. A Logical Volume with the same name there may hold the data of another volume, so the agent does not touch it. The LVMLogicalVolume gets the `Failed` phase, and the reason names both places:

```shell
d8 k get lvmlogicalvolume <name> -o jsonpath='{.status.reason}'
```

The third case is an LVMVolumeGroup that does not exist at all: it was deleted before its volumes. The agent of the node recorded in the status then reads LVM on the node and removes its finalizer only when LVM answers that the Logical Volume is not there. Otherwise the `Ready` condition with `reason: Deleting` says what holds the deletion:

- The Logical Volume is still on the node. The agent does not remove it without the LVMVolumeGroup: create the LVMVolumeGroup for this Volume Group again, or remove the Logical Volume on the node by hand.
- LVM on the node cannot be read, or the node has multipath maps with no usable path. The agent repeats the check until it succeeds.
- The status does not say on which node and in which Volume Group the volume was. Create the LVMVolumeGroup for its Volume Group again under the same name. If the node is not known, this condition is written by the controller of the module.

A deleted LVMLogicalVolumeSnapshot can have no node in its status, for example after a restore from a backup. Its node and Volume Group are then those of the source LVMLogicalVolume: the agent there removes the Logical Volume tagged for the snapshot and then the finalizer. If the source or its LVMVolumeGroup does not exist, the resource stays, and the `Ready` condition with `reason: Deleting` names the Logical Volume and its tag. Create the source again only in the Volume Group it was in: the agent looks for the Logical Volume of the snapshot there and nowhere else. If that is not possible, follow [Removing the agent's finalizer by hand](#removing-the-agents-finalizer-by-hand).

If the Logical Volume is not in that Volume Group, or is not tagged for this snapshot, the agent removes nothing and lets the resource go. It records this in its log and as a Warning Event with the reason `ReleasedWithoutVolume`: the node, the Volume Group and the Logical Volume. If the source was created again in another Volume Group, the Logical Volume of the snapshot may still be on its old disk:

```shell
d8 k -n default get events --field-selector reason=ReleasedWithoutVolume
```

The same check is made when the LVMVolumeGroup exists but the agent does not know of the Logical Volume. If the whole Volume Group is not found on the node, its disk may be missing, and the resource stays until the disk is back or the LVMVolumeGroup is deleted.

When neither the LVMVolumeGroup nor the Volume Group on the node exists, the agent first looks for signs of a disconnected disk: multipath maps with no usable path, and BlockDevices of the node that still name this Volume Group in `status.actualVGNameOnTheNode`. While there are any, the resource stays. Connect the disk again or, if it will not come back, delete the BlockDevices named in the condition; the agent deletes them itself after `missingBlockDeviceRetentionHours` (24 hours by default).

With no such signs, the agent releases the resource without having removed the Logical Volume, and records it as a Warning Event with the reason `ReleasedWithoutVolumeGroup`: the node, the Volume Group, the Logical Volume and its size, and, if `volumeCleanup` was set, that the cleanup was not performed. The same text is written to the agent's log, which matters later, since Events are kept for a short time:

```shell
d8 k -n default get events --field-selector reason=ReleasedWithoutVolumeGroup
```

If such a disk comes back, see [A disk came back with a Volume Group whose resources were deleted](#a-disk-came-back-with-a-volume-group-whose-resources-were-deleted-what-do-i-do-with-it).

A Logical Volume that is tagged for another resource, or was not created by the module, is left on the node, and the resource is deleted. If the volume had been created before the ownership tag was introduced and its Logical Volume no longer matches it, the resource stays: add the tag to have the Logical Volume removed, or remove or rename it on the node by hand. See [Why does an LVMLogicalVolume not accept an existing Logical Volume?](#why-does-an-lvmlogicalvolume-not-accept-an-existing-logical-volume).

If the original Volume Group is lost for good, or its Logical Volume has been removed on the node by hand, follow [Removing the agent's finalizer by hand](#removing-the-agents-finalizer-by-hand).

## What does the D8SdsNodeConfiguratorLVMLogicalVolumeDeletionHeld alert mean?

An [LVMLogicalVolume](./cr.html#lvmlogicalvolume) has been in `Terminating` for more than 30 minutes. A PersistentVolume, a disk replacement or a node drain may be waiting for it. One alert covers all such volumes of an LVMVolumeGroup with the same reason:

- `Unconfirmed`: nothing confirms that the Logical Volume is gone. Most often its Volume Group is not found on the node because the disk is disconnected. Connect it again, and the deletion goes on by itself. If the disk is lost for good, delete its LVMVolumeGroup and then the BlockDevices named in the `Ready` condition of the volume.
- `ForeignFinalizers`: the finalizer of another controller holds the volume.
- `Failed`: the agent cannot remove the Logical Volume.
- `NotReported`: the agent has not handled the deletion; check its Pod on the node.

The message of the `Ready` condition says exactly what holds a volume, see [Why is an LVMLogicalVolume not deleted?](#why-is-an-lvmlogicalvolume-not-deleted).

The alert does not fire while the data of a volume is being erased (`volumeCleanup`), which can take hours, or while other volumes wait for the agent of the same node to erase it. It does not fire for the volumes of a node that is not in the cluster either: `D8SdsNodeConfiguratorResourcesOfMissingNodeStuck` covers those.

## What does the D8SdsNodeConfiguratorUnreferencedLogicalVolumes alert mean?

**Check with the data owner before cleaning anything up.** A logical volume can still contain the only copy of the data. For example, a node may have returned after the controller released the finalizer of a deleted volume or snapshot while the node was away. The agent reports the finding and leaves the volume and its tags intact.

1. Find the `UnreferencedLogicalVolumes` Warning on the LVMVolumeGroup. It names newly detected volumes and can truncate a long list. Events expire, and the agent does not repeat the warning on every scan.

   ```shell
   d8 k -n default get events --field-selector reason=UnreferencedLogicalVolumes
   d8 k get lvg,llv,llvs -o wide
   ```

2. On the node in the alert, list the volumes and check the VG UUID against `status.vgUUID` of the LVMVolumeGroup:

   ```shell
   lvs -o vg_name,vg_uuid,lv_name,lv_uuid,lv_size,pool_lv,lv_tags <vg>
   ```

3. Compare `storage.deckhouse.io/lvmLogicalVolumeName` with the LVMLogicalVolume name. For a snapshot, check both `storage.deckhouse.io/enabled=true` and `storage.deckhouse.io/lvmLogicalVolumeSnapshotName`. Check the actual volume name, node, pool, PersistentVolumes and snapshots as well. If the owner is unclear, keep the volume. Recover any required data and verify the backup before considering manual cleanup.

The agent checks managed VGs on this node. It skips a VG if its LVMVolumeGroup is missing, is being deleted or has a different VG UUID. The agent must see the same LV UUID and confirm the absence of the named resource directly with the API server on two scans. A deleting resource still counts. The tags contain names only: even a resource in another VG with the same name suppresses the warning. Pools and volumes without an owner tag, including older untagged volumes, are outside this check. The event can recur after an agent restart.

The agent checks its local resource cache on each processed scan and rechecks reported findings with the API server every 10 minutes. An LVM warning specific to one VG suspends detection only for that VG. If the agent cannot identify the affected VG, it suspends detection for the node. In either case it clears a finding when the owner reappears in the cache. After an hour without a successful check it logs one warning until checks resume.

`sds_node_configurator_lvm_unreferenced_logical_volumes` counts the volumes by node, VG and thin pool (empty for thick volumes). `sds_node_configurator_lvm_unreferenced_logical_volume_size_bytes` sums their logical sizes. Thin volumes and snapshots may share blocks, so this sum cannot predict how much space cleanup would free. A failed scan or API read leaves the last confirmed figures in place. The alert fires after 10 minutes.

## A disk came back with a Volume Group whose resources were deleted. What do I do with it?

The LVMVolumeGroup and its LVMLogicalVolumes were deleted while the disk was disconnected, so their Logical Volumes and the data on them are still on the disk. The signs of it:

- A BlockDevice names an LVMVolumeGroup that does not exist in the cluster:

  ```shell
  d8 k get lvg -o json | jq '[.items[].metadata.name]' > /tmp/lvgs.json
  d8 k get bd -o json | jq -r --slurpfile lvgs /tmp/lvgs.json '.items[]
    | select((.status.lvmVolumeGroupName // "") as $n | $n != "" and ($lvgs[0] | index($n) | not))
    | [.metadata.name, .status.nodeName, .status.actualVGNameOnTheNode, .status.lvmVolumeGroupName] | @tsv'
  ```

- The agent's log on the node has `not importing VG <vg>`: the agent does not take such a Volume Group under management by itself.
- The agent's log, or the `ReleasedWithoutVolumeGroup` Events, name this node and Volume Group with the Logical Volumes that were left.

A Volume Group without the `storage.deckhouse.io/lvmVolumeGroupName` tag but with `storage.deckhouse.io/enabled=true` is imported again, and an LVMVolumeGroup is created for it. The Logical Volumes left on it get no LVMLogicalVolume.

First make sure that the Volume Group is not in use by another cluster, for example a nested one: its Volume Groups look the same, see [Why is a Volume Group with the module's tags not imported, and how do I adopt it?](#why-is-a-volume-group-with-the-modules-tags-not-imported-and-how-do-i-adopt-it). Compare its name and Logical Volumes with the log and list them on the node:

```shell
lvs -a -o vg_name,lv_name,lv_size,pool_lv,lv_tags <vg>
```

Then do one of the following:

- **The data is needed.** Activate the Logical Volume, copy the data from it to a new volume, and go on to the next item:

  ```shell
  lvchange -ay -K <vg>/<lv>
  ```

- **The data is not needed.** If the volume had `volumeCleanup` set, the data has not been erased: erase it before removing the Logical Volume, for example with `blkdiscard` or `shred` on `/dev/<vg>/<lv>`. The commands below destroy the data for good:

  ```shell
  lvremove <vg>/<lv>
  ```

  To free the whole disk, remove the Volume Group and the Physical Volume as well. The BlockDevice then becomes consumable:

  ```shell
  vgremove <vg>
  pvremove <device>
  ```

- **The Volume Group is needed again.** Create an LVMVolumeGroup for it as described in the section linked above. Logical Volumes that no resource describes keep taking up space in it until they are removed by hand.

## What do I check before taking a node out of the cluster?

The module does not move data between nodes. The Volume Groups and Logical Volumes of a node stay on its disks after the node leaves the cluster, and the data in them is lost when the server is reinstalled, when its disks are wiped or reused, and when the virtual machine of the node is deleted with its disks. Draining and rebooting a node keep the data.

Before you take a node out of the cluster, check what it stores:

1. Find the LVMVolumeGroups of the node:

   ```shell
   d8 k get lvg -o json | jq -r --arg node <node-name> '.items[] | select(.spec.local.nodeName == $node) | .metadata.name'
   ```

1. Find the LVMLogicalVolumes in these LVMVolumeGroups and the LVMLogicalVolumeSnapshots on the node:

   ```shell
   lvgs=$(d8 k get lvg -o json | jq -c --arg node <node-name> '[.items[] | select(.spec.local.nodeName == $node) | .metadata.name]')
   d8 k get lvmlogicalvolume -o json | jq -r --argjson lvgs "$lvgs" '.items[] | select(.spec.lvmVolumeGroupName as $g | $lvgs | index($g)) | [.metadata.name, .spec.lvmVolumeGroupName, (.metadata.finalizers // [] | join(","))] | @tsv'
   d8 k get lvmlogicalvolumesnapshot -o json | jq -r --arg node <node-name> '.items[] | select(.status.nodeName == $node) | [.metadata.name, .spec.lvmLogicalVolumeName] | @tsv'
   ```

   A finalizer other than `storage.deckhouse.io/sds-node-configurator` names the module that uses the volume, for example `storage.deckhouse.io/sds-local-volume-csi` for `sds-local-volume`. The volumes of `sds-replicated-volume` with the LINSTOR control plane have no LVMLogicalVolumes: check them as described in the documentation of that module.

1. Move the data off the node with the module that uses it:

   - `sds-local-volume`: [How do I take a node with volumes out of the cluster?](/modules/sds-local-volume/faq.html#how-do-i-take-a-node-with-volumes-out-of-the-cluster)
   - `sds-replicated-volume`: [How do I take a node with DRBD replicas out of the cluster?](/modules/sds-replicated-volume/faq.html#how-do-i-take-a-node-with-drbd-replicas-out-of-the-cluster)

1. Take the node out of the cluster as described in [How do I take a node with volume data out of the cluster?](/modules/node-manager/faq.html#how-do-i-take-a-node-with-volume-data-out-of-the-cluster) in the `node-manager` documentation.

What happens to the resources of the node after it is gone is described in [A node was deleted from the cluster. What happens to its resources, and how do I clean them up?](#a-node-was-deleted-from-the-cluster-what-happens-to-its-resources-and-how-do-i-clean-them-up).

## A node was deleted from the cluster. What happens to its resources, and how do I clean them up?

Deleting the Node object of a node does not delete the module's resources of that node, and does not touch its disks:

- **LVMVolumeGroup.** The controller sets its `NodeReady` condition to `False` with the reason `MissingNode`, and records when it first found the node gone in the `storage.deckhouse.io/node-missing-since` annotation. The resource is not deleted automatically: the Volume Group on the disks outlives the node, and a node reinstalled under the same name finds it again. An LVMVolumeGroupSet stops listing it in its status but does not delete it either. After 6 hours the `D8SdsNodeConfiguratorLVMVolumeGroupNodeMissing` alert fires.
- **LVMLogicalVolume and LVMLogicalVolumeSnapshot.** They stay as they are until they are deleted.
- **BlockDevice.** The controller marks them `Missing` with the reason `NodeNotFound` and deletes them after `missingBlockDeviceRetentionHours`, except those an LVMVolumeGroup still refers to: they go after the LVMVolumeGroup.

A node counts as gone only when the API server has no Node object with its name. A node that is `NotReady`, or whose agent is not running, is still in the cluster, and nothing described here happens to its resources.

The agent normally removes its finalizer `storage.deckhouse.io/sds-node-configurator` after it has cleaned up on the node. For a resource of a deleted node, the controller removes it instead, once:

- the resource is being deleted;
- the node has been gone for `missingNodeGracePeriodMinutes` of the module configuration (10 minutes by default; `0` disables the removal), counted from the time in the annotation, so a restart of the controller does not start the period over;
- the agent's finalizer is the only one left. A finalizer of another controller, such as `storage.deckhouse.io/sds-local-volume-csi`, is never removed: its owner removes it, usually when the PersistentVolume is deleted;
- for an LVMVolumeGroup, no LVMLogicalVolume or LVMLogicalVolumeSnapshot is left on it.

Every removal is recorded as an Event with the reason `AgentFinalizerReleased`. The Events of cluster-scoped resources are in the `default` namespace:

```shell
d8 k -n default get events --field-selector reason=AgentFinalizerReleased
```

Deleting an LVMLogicalVolume or LVMLogicalVolumeSnapshot needs the `ClusterAdmin` access level, or the superadmin role of the storage subsystem in the role model of DKP 1.78 and later: the module and the CSI drivers create and keep these resources, so `ClusterEditor` only reads them. Deleting an LVMVolumeGroup needs `ClusterEditor`.

To clean up after a node that will not come back:

1. Make sure the node is gone and will not return under the same name:

   ```shell
   d8 k get node <node-name>
   ```

1. Find its LVMVolumeGroups and the volumes on them:

   ```shell
   d8 k get lvg -o json | jq -r '.items[] | select(.spec.local.nodeName == "<node-name>") | .metadata.name'
   d8 k get lvmlogicalvolume -o json | jq -r '.items[] | select(.spec.lvmVolumeGroupName == "<lvg-name>") | .metadata.name'
   ```

1. Delete the PersistentVolumeClaims and VolumeSnapshots that use those volumes; an LVMLogicalVolume or LVMLogicalVolumeSnapshot that nothing else owns can be deleted directly.
1. Delete the LVMVolumeGroups:

   ```shell
   d8 k delete lvg <lvg-name>
   ```

   The resources go away once the conditions above hold. Their BlockDevices are deleted after `missingBlockDeviceRetentionHours`.

1. If a resource stays in `Terminating`, the `D8SdsNodeConfiguratorResourcesOfMissingNodeStuck` alert names the reason. If the reason is `ReleaseDisabled`, set `missingNodeGracePeriodMinutes` to a positive value: the controller removes the finalizer itself. The setting applies to the resources of all missing nodes. As a last resort, follow [Removing the agent's finalizer by hand](#removing-the-agents-finalizer-by-hand).

If the server is later added to a cluster again, its disks still carry the Volume Groups and the data. Wipe them before reusing the disks, or let the agent import the Volume Group as described in [How do I transfer control of an existing LVM Volume Group to the controller?](#how-do-i-transfer-control-of-an-existing-lvm-volume-group-to-the-controller).

## Removing the agent's finalizer by hand

This is the last resort for a resource that is already being deleted. Make sure of all of the following first:

- Nothing uses the volume or the snapshot any more, and the agent's finalizer is the only one left on the resource.
- The Logical Volume has been found by its tag and removed, or its disk will never come back, or you accept that the Logical Volume stays on the disk. A node or a disk that is unavailable now does not prove that the Logical Volume is gone.
- An LVMVolumeGroup has no LVMLogicalVolume and no LVMLogicalVolumeSnapshot left.

Removing the finalizer deletes only the resource in the cluster. The Volume Group, the Logical Volume and its data stay on the disk and take up space, `volumeCleanup` is not performed, and the module no longer keeps track of them. Write down the node, the Volume Group and the Logical Volume.

Deckhouse does not let users remove its finalizers, so the command runs on behalf of `system:sudouser`. That user bypasses other checks of the cluster as well: use it for this command only. Take the `resourceVersion` from the resource you have just checked:

```shell
d8 k get <resource> <name> -o yaml
d8 k --as=system:sudouser patch <resource> <name> --type=json -p '[{"op":"test","path":"/metadata/resourceVersion","value":"<resourceVersion>"},{"op":"test","path":"/metadata/finalizers","value":["storage.deckhouse.io/sds-node-configurator"]},{"op":"remove","path":"/metadata/finalizers"}]'
```

If the resource has changed in the meantime, the command fails and changes nothing. Check the resource again.

## How do I remove a thin pool?

Remove it from `spec.thinPools` of the [LVMVolumeGroup](./cr.html#lvmvolumegroup). The agent removes the thin pool from the node once it holds no thin volumes.

While the thin pool still holds volumes, the agent keeps it and the volumes in it, and the `VGConfigurationApplied` condition is `False` with the reason `ThinPoolHasVolumes` and the volumes in the message:

```shell
d8 k get lvg %lvg-name% -o jsonpath='{.status.conditions[?(@.type=="VGConfigurationApplied")]}'
```

Delete those volumes first, for example the PersistentVolumeClaims behind them. The agent removes the thin pool on its next pass. The LVMVolumeGroup stays `Ready` meanwhile.

Only a thin pool that was listed in `spec.thinPools` is removed: the agent tags every such thin pool with `storage.deckhouse.io/lvmVolumeGroupName=<LVMVolumeGroup name>`. A thin pool that the spec never listed, such as one in a Volume Group the module took over, is not touched.

The agent of an earlier version could leave a thin pool it had created without the tag. After the update, the agent tags such a thin pool if it is still listed in `spec.thinPools`. If it was removed from `spec.thinPools` before that, the agent cannot tell it from a thin pool created by hand: it stays on the node, is neither tagged nor removed, and is mentioned once in the agent's log after each start. Such a thin pool is in `status.thinPools` but not in `spec.thinPools`.

If you are sure that the thin pool is not needed, add it to `spec.thinPools` with the size from `status.thinPools[].actualSize`, wait until the agent has applied the new spec, and remove the thin pool from `spec.thinPools` again. The spec is applied when the `VGConfigurationApplied` condition is `True` and its `observedGeneration` equals `metadata.generation`:

```shell
d8 k get lvg %lvg-name% -o jsonpath='{.metadata.generation}{" "}{.status.conditions[?(@.type=="VGConfigurationApplied")].observedGeneration}{" "}{.status.conditions[?(@.type=="VGConfigurationApplied")].status}{"\n"}'
```

Removing a thin pool from the template of an [LVMVolumeGroupSet](./cr.html#lvmvolumegroupset) removes it from every LVMVolumeGroup of the set.

Before removing a thin pool, remove it from the classes of storage that use it: the LocalStorageClass of `sds-local-volume` and the ReplicatedStoragePool of `sds-replicated-volume`.

The scheduler extender does not offer a node for a new `sds-local-volume` volume if the thin pool that the class uses there is not in `spec.thinPools`. If no other node fits, the Pod stays `Pending`, and its events name the LVMVolumeGroup and the thin pool. Pods with volumes that are already in such a thin pool are still scheduled to its node.

New volumes in a thin pool that is not in `spec.thinPools` are rejected, see [What is rejected in a thin pool that is not in the LVMVolumeGroup spec?](#what-is-rejected-in-a-thin-pool-that-is-not-in-the-lvmvolumegroup-spec).

## Does deleting a volume return its space to the disk or the storage array?

By default, no. The agent does not turn on LVM's `devices/issue_discards`: deleting a thick volume frees its space in the Volume Group, but the disk or the array is not told about it. A LUN with thin provisioning therefore stays allocated on the array until the space is overwritten or discarded. Deleting a thin volume returns its space to the thin pool.

The option is off on purpose. A Logical Volume removed by mistake can sometimes be brought back from the LVM metadata backup with `vgcfgrestore`, but after a discard its data is most likely gone. On some arrays a discard of a large volume is also slow and loads the array.

To discard the blocks of a particular thick volume, set `volumeCleanup: Discard` in its [LVMLogicalVolume](./cr.html#lvmlogicalvolume) before deleting it. For the methods and their limits, see [Resources](./resources.html).

An administrator who needs this for every deletion on a node can set `issue_discards = 1` in the `devices` section of `/etc/lvm/lvm.conf` there. The agent does not override this setting, so it applies to the volumes and thin pools the module deletes as well.

## What is rejected in a thin pool that is not in the LVMVolumeGroup spec?

The module extends only the thin pools listed in `spec.thinPools` of the [LVMVolumeGroup](./cr.html#lvmvolumegroup). Any other thin pool on the node can run out of data or metadata space, so the module's webhook rejects the creation of:

- a thin [LVMLogicalVolume](./cr.html#lvmlogicalvolume) in such a pool, including a clone;
- a volume restored from a snapshot that is in such a pool.

> **Warning.** The next version of the module will also reject new [LVMLogicalVolumeSnapshots](./cr.html#lvmlogicalvolumesnapshot) of volumes in such a pool. VolumeSnapshots of their PersistentVolumeClaims, and the backups that rely on them, will then stop being created. Add the thin pools to the spec before that update.

The message names the thin pool and the LVMVolumeGroup. To allow new volumes, clones and restores, and to keep snapshots working after the next update, add the thin pool to `spec.thinPools` with a size not less than `status.thinPools[].actualSize`:

```shell
d8 k get lvg %lvg-name% -o jsonpath='{range .status.thinPools[*]}{.name}{"\t"}{.actualSize}{"\n"}{end}'
```

Volumes and snapshots that are already in such a thin pool keep working and can be extended and deleted. A resource that is created again, for example from a backup, is checked like a new one.

While the webhook is unavailable, requests are let through.

LVM restores a volume in the thin pool of the snapshot, even if `spec.thin.poolName` of the volume names another one, so the pool of the snapshot is checked as well. The agent writes it to the status of the snapshot:

```shell
d8 k get llvs %llvs-name% -o jsonpath='{.status.actualThinPoolNameOnTheNode}'
```

For the snapshots created by an earlier version, the agent reads the thin pool from LVM when it starts after the update. The field stays empty while the node is unavailable or LVM does not show the snapshot. Until then the thin pool of the source volume is checked instead. If the source volume has been deleted too, the restore is let through with a check of its own `spec.thin.poolName` only; the alert below reports the volume once the thin pool of the snapshot is known. Before such a restore, make sure that the thin pool of the snapshot is in `spec.thinPools`.

The [D8SdsNodeConfiguratorThinPoolOutsideSpecHasVolumes](#what-does-the-d8sdsnodeconfiguratorthinpooloutsidespechasvolumes-alert-mean) alert reports volumes that got into such a thin pool.

## What does the D8SdsNodeConfiguratorThinPoolOutsideSpecHasVolumes alert mean?

A thin pool that is on the node but not in `spec.thinPools` of its [LVMVolumeGroup](./cr.html#lvmvolumegroup) holds volumes or snapshots of the module. This happens in two cases:

- the thin pool was removed from `spec.thinPools` while it still held volumes;
- the thin pool was created on the node by hand, or came with a Volume Group the module took over, and was never added to `spec.thinPools`. Volumes may have got there through a LocalStorageClass that names the thin pool. New volumes in such a thin pool are [rejected](#what-is-rejected-in-a-thin-pool-that-is-not-in-the-lvmvolumegroup-spec), but those created by an earlier version or while the module's webhook was unavailable stay there.

The module does not manage such a pool and does not extend it. If the pool runs out of data or metadata space, writes to its volumes fail.

To list the volumes, use the `sds_node_configurator_thin_pool_outside_spec_volume` metric: it has one series for each volume. A snapshot is counted in the thin pool from its `status.actualThinPoolNameOnTheNode`. A snapshot whose source volume has been deleted is not in the metric while this field is empty. A volume restored from a snapshot is counted in the pool of the snapshot, and after the snapshot is deleted in the pool from its own `spec.thin.poolName`.

New volumes in the pool, clones and restored volumes included, are [rejected](#what-is-rejected-in-a-thin-pool-that-is-not-in-the-lvmvolumegroup-spec). The next version of the module will also reject new snapshots of the volumes in it: their VolumeSnapshots, and the backups that rely on them, will stop being created.

To keep the thin pool, add it to `spec.thinPools` with a size not less than `status.thinPools[].actualSize`. To get rid of it, follow [How do I remove a thin pool?](#how-do-i-remove-a-thin-pool).

> **Warning.** Do not delete the volumes before deciding whether the thin pool is needed. The agent removes a thin pool that was in `spec.thinPools` before as soon as its last volume is deleted.

## How does allocationLimit of a thin pool work, and can I change it?

`allocationLimit` in `spec.thinPools[]` of an [LVMVolumeGroup](./cr.html#lvmvolumegroup) limits overprovisioning of the thin pool. A thin volume takes space in the pool only as data is written to it, so the total size of the volumes may exceed the size of the pool. The agent allows that up to the pool size multiplied by `allocationLimit` and reports what is left in `status.thinPools[].availableSpace`:

```text
availableSpace = actualSize × allocationLimit − allocatedSize
```

`allocatedSize` is the total size of all thin volumes in the pool, snapshots included. `availableSpace` is therefore not the physical free space of the pool: how much of the pool is actually taken by data is shown by `usedSize`. The agent reads `usedSize` from LVM at least every 30 seconds and publishes a change once it reaches 1% of the pool or the pool fills up; the `sds_node_configurator_lvm_thin_pool_used_bytes` metric holds the exact value of the same scan.

The default is `150%`, which allows overprovisioning. `100%` turns it off: the volumes in the pool can then never hold more data than the pool fits. The limit counts data space only. The pool metadata can run out regardless of it, so monitor the thin pool with the `sds_node_configurator_lvm_thin_pool_used_percent` and `sds_node_configurator_lvm_thin_pool_metadata_used_percent` metrics. If the pool runs out of space, writes to its volumes fail and data may be lost.

A request that does not fit into `availableSpace` is refused rather than carried out:

- a new thin LVMLogicalVolume, or an expansion of an existing one, gets the `Failed` phase with `not enough space` in the reason, and the agent retries it;
- an LVMLogicalVolumeSnapshot stays `Pending` until `availableSpace` is at least the size of the source volume: a snapshot is counted at the full size of its source, although it shares the data with it;
- the scheduler extender does not place a new volume on a node whose thin pool lacks the space.

The agent checks a new volume, an expansion and a snapshot against what LVM reports at that moment rather than against `availableSpace`, which only the periodic Volume Group scan refreshes, and handles the requests to one thin pool one at a time. Volumes, expansions of volumes sized in percent and snapshots requested at the same time therefore cannot exceed the limit together.

The value can be changed at any time, for both a new and an existing thin pool. The agent applies it on its next pass, and `status.thinPools[].allocationLimit` and `availableSpace` show the result:

```shell
d8 k get lvg %lvg-name% -o jsonpath='{range .status.thinPools[*]}{.name}{"\t"}{.allocationLimit}{"\t"}{.allocatedSize}{"\t"}{.availableSpace}{"\n"}{end}'
```

Lowering the limit below what is already allocated deletes nothing: the existing volumes and snapshots stay as they are and keep working, `availableSpace` becomes negative, and new volumes, expansions and snapshots in the pool are refused until volumes are deleted or the limit is raised again.

A thin LVMLogicalVolume whose `size` is set in percent takes that share of the pool size multiplied by `allocationLimit`. Raising the limit therefore makes the agent extend such a volume if `availableSpace` allows it; lowering the limit does not shrink it.

The limit applies to the volumes of `sds-local-volume`. `sds-replicated-volume` does not use it: overprovisioning of its LVMThin pools is limited by LINSTOR.

## Why do the Volume Group space alerts not fire for some LVMVolumeGroups?

`D8SdsNodeConfiguratorLVMVolumeGroupSpaceLow` and `D8SdsNodeConfiguratorLVMVolumeGroupSpaceCritical` skip an LVMVolumeGroup with the `storage.deckhouse.io/dedicated-volume-group: "true"` annotation. A module that allocates the whole Volume Group by design sets it: sds-elastic, for example, gives each OSD one thick volume of `100%FREE`. A full Volume Group of such a group is the intended state, not a lack of space. The thin pool alerts still apply to it.

The agent publishes `sds_node_configurator_lvg_dedicated` with the value `1` for every such group. Do not set the annotation on a group that holds ordinary volumes: its free space would then run out without an alert.

## What happens when one thin pool of an LVMVolumeGroup cannot be created?

The LVMVolumeGroup stays `Ready`, and its other thin pools keep receiving volumes. The `VGConfigurationApplied` condition is `False` with the reason `ThinPoolCreationFailed` (the Volume Group was being created) or `ThinPoolReconcileFailed` (a thin pool of an existing Volume Group could not be created, extended or removed), and its message names the thin pools that failed and the `lvcreate` error. A thin pool that was not created is absent from `status.thinPools`, and `status.thinPoolReady` shows how many of the declared thin pools exist. Volumes that ask for that thin pool are not scheduled to the node. The agent retries on every reconcile, so the thin pool appears once its cause is fixed, for example once there is enough free space in the Volume Group.

## Why is it not possible to create a Volume Group using the LVMVolumeGroup resource?

The resource does not pass controller validation (Kubernetes validation was successful). The reason can be seen in the `status.message` field of the resource or in the controller logs.

Most often the problem is related to incorrectly specified [BlockDevice](./cr.html#blockdevice) resources. Ensure that the selected resources meet the following requirements:

- The `status.consumable` field has the value `true`.
- For `Local` type Volume Groups, the specified [BlockDevice](./cr.html#blockdevice) resources belong to the same node.<!-- > - For `Shared` type Volume Groups, a single [BlockDevice](./cr.html#blockdevice) resource is specified. -->
- Current [BlockDevice](./cr.html#blockdevice) resource names are specified.

The complete list of expected values is available in the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource description.

## Why is an LVMVolumeGroup not created with `/dev/<vg>: already exists in filesystem`?

The `VGConfigurationApplied` condition of the LVMVolumeGroup is `False` with the reason `VGNameTakenOnNode`. `vgcreate` refuses to create a Volume Group while the path `/dev/<vg>` exists on the node, even if LVM knows no Volume Group of that name. Such a directory is left when a Volume Group is removed by hand, for example with `dmsetup remove` or by wiping the disks, and its entries (links to logical volumes, for example to old LINSTOR snapshots) now point nowhere. The condition message names the node and the path.

The agent does not remove `/dev/<vg>` itself: a Volume Group of that name can exist on devices that the module's filter hides from it.

To check, run on the node:

```shell
ls -l /dev/<vg>
vgs <vg>
```

If `vgs` reports `Volume group "<vg>" not found` and every entry in `/dev/<vg>` is a dangling link, remove the directory:

```shell
rm -r /dev/<vg>
```

The agent retries on its own, so the LVMVolumeGroup is created on the next reconcile and no other action is needed.

## Why is a BlockDevice not consumable with the reason `HasPartitionTable`?

The device carries a partition table, possibly one without any partitions in it. The kernel then shows no partitions, and `lsblk` shows the disk as empty, but LVM refuses to create a Physical Volume on it. Depending on the LVM version, the error is either `Cannot use /dev/<device>: device is partitioned` or `WARNING: gpt signature detected on /dev/<device> …` followed by `Aborted wiping of gpt.`. A disk that was partitioned before and cleaned only partially, or that came with a GPT header from the vendor, often looks like this.

The agent never wipes devices: whether the table is disposable is the owner's decision. Check what the device carries:

```shell
blkid /dev/<device>
wipefs /dev/<device>
```

If the device holds nothing you need, remove the signatures; the BlockDevice becomes consumable on the agent's next scan:

```shell
wipefs --all /dev/<device>
```

The command removes the partition table, after which the data in its partitions can no longer be reached.

## Why is a BlockDevice that is already a Physical Volume consumable with the reason `OrphanPhysicalVolume`?

The device is an LVM Physical Volume that belongs to no Volume Group: `pvs` shows it with an empty `VG` column. It is what an LVMVolumeGroup creation that failed after `pvcreate` leaves behind, or a Physical Volume created by hand and never added to a Volume Group. A Volume Group takes such a device as it is, so the agent offers it like an empty device: a new LVMVolumeGroup can use it, and the retry of the failed one succeeds.

A device that carries a Physical Volume of a Volume Group, any Volume Group, stays not consumable with the reason `HasFilesystem`. If an orphaned Physical Volume should not be used, remove it on the node with `pvremove /dev/<device>`.

## How do I give the module the free space on the system disk?

The disk the OS is installed on and its partitions in use are not available to the module (see [The system disk](./resources.html#the-system-disk) for why). The free space on it can be given to the module in one of the following ways, depending on where the space is:

- **Unpartitioned space on the disk.** Create a new partition in it. The controller creates a [BlockDevice](./cr.html#blockdevice) resource for the partition if the partition meets the [requirements](./resources.html#controller-requirements-for-devices): it has no file system, it is larger than 1 GB, and it has a PARTUUID (see [Creating a partition on a block device](./resources.html#creating-a-partition-on-a-block-device)). If `lsblk` does not show the partition after it is created (the kernel may not re-read the partition table of a disk that is in use), add the partition to the kernel with `partx --add --nr <partition number> /dev/<disk>`.
- **Free space in the LVM Volume Group that holds the root.** Hand the Volume Group over to the module with the LVM tag `storage.deckhouse.io/enabled=true` (see ["How do I transfer control of an existing LVM Volume Group to the controller?"](#how-do-i-transfer-control-of-an-existing-lvm-volume-group-to-the-controller)). The controller creates an [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource for it, and its Physical Volumes get BlockDevice resources that are not consumable, with the reason `HasFilesystem`. To take the Volume Group back from the module, remove the tag (see ["How do I stop the controller from tracking an LVM Volume Group?"](#how-do-i-stop-the-controller-from-tracking-an-lvm-volume-group)).
- **Free space in a file system.** Use file-backed devices (`spec.fileDevices`): the agent creates a file in the `fileDevicesDirectory` directory, attaches it as a loop device, and uses it as a Physical Volume (see [Creating an LVMVolumeGroup with file-backed devices](./resources.html#creating-an-lvmvolumegroup-with-file-backed-devices)). The default directory is on the same file system as `/var/lib/kubelet` and `/var/lib/containerd`, so only a small amount of space can be given this way; for the limitations, see ["How do file-backed devices (fileDevices) work?"](#how-do-file-backed-devices-filedevices-work).

## What happens if I disconnect one of the devices in a Volume Group? Will the corresponding LVMVolumeGroup resource be deleted?

The [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource exists as long as the corresponding Volume Group exists. As long as at least one device exists, the Volume Group is preserved but marked as non-functional. The current state is reflected in the `status` field of the resource.

After restoring the disconnected device on the node, the LVM Volume Group will restore functionality, and the corresponding [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource will display the current state.

## How do I take a disk out of a Volume Group?

Change `spec.blockDeviceSelector` of the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource, or the labels of the [BlockDevice](./cr.html#blockdevice), so that the device no longer matches. Then:

- If the Physical Volume of the disk is empty, set `spec.releaseEmptyBlockDevices: true` and the agent runs `vgreduce` and `pvremove` itself, or run them on the node by hand.
- If the Physical Volume holds data, run `pvmove <device>` on the node first. The agent never moves data. After `pvmove` the Physical Volume is empty and is handled as above.

Until the device is out of the Volume Group, the `VGConfigurationApplied` condition shows `ValidationFailed` with the name of the device, the amount of data on it, and the next step. The conditions under which the agent removes a Physical Volume are in [Extracting a BlockDevice resource from LVMVolumeGroup](./resources.html#extracting-a-blockdevice-resource-from-lvmvolumegroup).

## How do I transfer control of an existing LVM Volume Group to the controller?

Add the LVM tag `storage.deckhouse.io/enabled=true` to the LVM Volume Group on the node:

```shell
vgchange myvg-0 --addtag storage.deckhouse.io/enabled=true
```

## Can two LVMVolumeGroup resources describe the same Volume Group?

No. A Volume Group of a node is described by one LVMVolumeGroup. Creating a second resource with the same `spec.local.nodeName` and `spec.actualVGNameOnTheNode` is rejected by the module's webhook with a message that names the existing resource; edit that resource instead.

If a second resource gets into the cluster anyway, for example while the webhook was unavailable, the agent does not serve it: the resource gets `VGConfigurationApplied=False` with the reason `ValidationFailed` and a message that names the resource serving the Volume Group, and nothing is changed on the node for it. The Volume Group is served by the resource its `storage.deckhouse.io/lvmVolumeGroupName` tag names or, when the tag names neither, by the older resource. Delete the extra resource: the Volume Group stays, because it is not tagged for it.

## How do I stop the controller from tracking an LVM Volume Group?

Remove the LVM tag `storage.deckhouse.io/enabled=true` from the desired LVM Volume Group on the node:

```shell
vgchange myvg-0 --deltag storage.deckhouse.io/enabled=true
```

The agent then no longer changes the Volume Group, and the `VGReady` condition of its [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource says that the tag was removed. Wait for this message and delete the resource:

```shell
d8 k get lvg <name> -o jsonpath='{.status.conditions[?(@.type=="VGReady")].message}'
d8 k delete lvg <name>
```

The Volume Group and its Logical Volumes stay on the node. The agent does not delete the resource by itself, since it may describe volumes that are in use: while there are LVMLogicalVolume resources on it, its deletion waits for them.

To give the Volume Group back to the module instead, add the tag again.

A Volume Group with file-backed devices (`spec.fileDevices`) cannot be taken back this way: the deletion of the resource waits while the Volume Group uses the files.

## Why does `lvs` not show the module's volume groups on a node with an LVM devices file (RHEL 9, Rocky Linux 9, AlmaLinux 9)?

Starting with RHEL 9, the host's LVM uses only the devices listed in its devices file (`/etc/lvm/devices/system.devices`) by default. The agent runs LVM commands with `--devicesfile ""`: it neither reads nor changes this file and selects devices by its own filter. Disks the agent gives to LVMVolumeGroup resources are not added to the host's devices file, so `lvs`, `vgs` and LVM autoactivation at boot do not see them. The agent activates the module's volume groups itself after the node boots.

To see the module's volume groups on the node:

```shell
vgs --devicesfile ""
lvs --devicesfile ""
```

To make the host's LVM see a disk permanently, add it to the devices file:

```shell
lvmdevices --adddev /dev/sdX
```

## Why does the LVM tag `storage.deckhouse.io/enabled=true` appear automatically?

The LVM tag appears in the following cases:

- LVM Volume Group was created through the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource. In this case, the controller automatically adds the LVM tag `storage.deckhouse.io/enabled=true` to the created LVM Volume Group.
- The Volume Group or its thin pool had the `linstor` module LVM tag — `linstor-*`.

When migrating from the built-in `linstor` module to `sds-node-configurator` and `sds-replicated-volume` modules, `linstor-*` LVM tags are automatically replaced with `storage.deckhouse.io/enabled=true` in Volume Groups. Management of these Volume Groups is transferred to the `sds-node-configurator` module.

## Why is a Volume Group with the module's tags not imported, and how do I adopt it?

A Volume Group that carries `storage.deckhouse.io/enabled=true` is imported automatically — an [LVMVolumeGroup](./cr.html#lvmvolumegroup) is created for it — with one exception. When the Volume Group also carries `storage.deckhouse.io/lvmVolumeGroupName=<name>` and no LVMVolumeGroup named `<name>` exists in this cluster, the agent refuses the import.

The reason is where that tag comes from: the agent writes it when it creates a Volume Group, and nothing else does. A Volume Group tagged with a name nobody in this cluster knows was therefore created by another cluster's agent — typically a nested cluster running in a virtual machine whose disk this node can see (a SAN LUN mapped to several hosts, a LUN mapped by hand to both the hypervisor and the guest, a LUN whose volume was deleted but whose mapping was not). Importing it would make the Volume Group of a running cluster look like this node's storage, and deleting the resulting LVMVolumeGroup would run `vgremove` on it.

The refusal is reported once in the agent's log on the node (`not importing VG <vg>: its storage.deckhouse.io/lvmVolumeGroupName tag names the LVMVolumeGroup <name>, which does not exist in this cluster …`) and counted in the `sds_node_configurator_lvm_volume_group_import_refused_total` metric with `lvg_name=<name>` (empty when `<name>` is not a valid resource name: another cluster's string does not become a series of this cluster's metrics).

The same refusal meets a cluster bootstrapped anew on nodes that kept their disks — a reinstall, a recovery that did not restore etcd, a node moved with its data into another cluster: every Volume Group there carries the name of the previous cluster's resource, and none is imported until an operator acts as described below. Earlier versions of the module imported them silently.

If the Volume Group really is this node's — its LVMVolumeGroup was deleted here, for example around its finalizer — take it under management deliberately, in one of two ways:

- Create an LVMVolumeGroup with the name from the tag, pointing at the existing Volume Group. The agent finds the Volume Group on the node and adopts it instead of creating a new one:

  ```yaml
  apiVersion: storage.deckhouse.io/v1alpha1
  kind: LVMVolumeGroup
  metadata:
    name: <name from the tag>
  spec:
    type: Local
    local:
      nodeName: <node>
    actualVGNameOnTheNode: <vg>
    blockDeviceSelector:
      matchExpressions:
        - key: kubernetes.io/metadata.name
          operator: In
          values:
            - <BlockDevice of each Physical Volume of the Volume Group>
  ```

- Or remove the name tag on the node, after which the Volume Group is imported as a newly handed-over one under a generated name:

  ```shell
  vgchange --deltag storage.deckhouse.io/lvmVolumeGroupName=<name> <vg>
  ```

Do neither for a Volume Group that belongs to another cluster.

## How do I create LVMVolumeGroup using LVMVolumeGroupSet?

To create [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources using [LVMVolumeGroupSet](./cr.html#lvmvolumegroupset), specify node selectors and a template for the created [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources in the [LVMVolumeGroupSet](./cr.html#lvmvolumegroupset) specification.

Choose `PerNode` for one group per selected node or `PerBlockDevice` for one group per disk. The strategy is immutable.

### One group per disk

For Ceph OSDs, label the data disks `example.com/use: osd`. The following set creates a separate group for each matching disk on the selected nodes. The OSD set can select the groups by the `example.com/role: osd` label copied from the template at creation. No thin pool is needed.

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroupSet
metadata:
  name: osd-disks
spec:
  strategy: PerBlockDevice
  nodeSelector:
    matchLabels:
      example.com/storage: "true"
  lvmVolumeGroupTemplate:
    metadata:
      labels:
        example.com/role: osd
    type: Local
    actualVGNameOnTheNode: osd
    blockDeviceSelector:
      matchLabels:
        example.com/use: osd
```

Only devices with `status.consumable: true` get new groups. **`blockDeviceSelector: {}` selects all such devices on the selected nodes.** Use a dedicated label to avoid taking unrelated disks. `fileDevices` are not supported.

The VG name is `osd-` followed by the last eight characters of the BlockDevice name. The group selects that device by name. If the device disappears, moves or stops matching, the controller leaves the group unchanged and reports the reason in the set's `Ready` condition. Check `status.createdLVMVolumeGroups[].blockDeviceName` before resolving a conflict or a device rename. Deleting the set leaves the groups and their data in place.

If several nodes see a shared LUN with the same WWN, `PerBlockDevice` creates only one group and reports the conflicting nodes in `Ready` (for partitions, both WWN and PartUUID must match). A serial number alone does not identify a disk across nodes. After moving and wiping a disk, verify that its old LVMVolumeGroup is unused and delete it before reusing the disk on the new node.

If a disk disappears and a new device on the same node matches only its serial number, the set will not create a new group while the old one exists: restore the missing disk or verify that the old group and its data are no longer needed before deleting the group.

A set created again under the same name does not take over the groups of the deleted one: it creates nothing on their disks and reports the conflict in `Ready`. The groups and their data keep working. The new set creates groups only for other disks.

**Device selectors of different sets and groups must not overlap.** If two groups claim the same free disk, the first one the agent processes gets it. The second fails to apply. Creation time does not determine the order. The `PerBlockDevice` set reports the conflict in `Ready`. Check `status.lvmVolumeGroupName` on the BlockDevice, then narrow the other set's template selector or the manually created group's selector. If an unapplied group remains, verify that it has no VG or data before removing it. Deleting its set alone leaves the group in place.

### One group per node

Example [LVMVolumeGroupSet](./cr.html#lvmvolumegroupset) specification:

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroupSet
metadata:
  name: my-lvm-volume-group-set
  labels:
    my-label: my-value
spec:
  strategy: PerNode
  nodeSelector:
    matchLabels:
      node-role.kubernetes.io/worker: ""
  lvmVolumeGroupTemplate:
    metadata:
      labels:
        my-label-for-lvg: my-value-for-lvg
    type: Local
    blockDeviceSelector:
      matchLabels:
        status.blockdevice.storage.deckhouse.io/model: <model>
    actualVGNameOnTheNode: <actual-vg-name-on-the-node>
```

The controller keeps the `thinPools`, `blockDeviceSelector` and `fileDevices` fields of the created resources in line with the template, and recreates a resource of the set that is deleted while its node still matches the selector. Deleting the set leaves its LVMVolumeGroup resources in place. The set carries a finalizer of the controller and goes only once the controller has stopped working on it, so no LVMVolumeGroup is created for a set after it is gone.

`PerNode` can adopt an existing LVMVolumeGroup on the same node with the same `actualVGNameOnTheNode`. It skips groups created by `PerBlockDevice` and groups whose `storage.deckhouse.io/local-storage-class-uid` label differs from the template or is absent from the template. These groups may contain data even after their set or LocalStorageClass is deleted. `PerNode` creates nothing on that node and reports `NotCreated` with the group's name. Use a different VG name and disjoint device selectors.

The `CURRENT LVG COUNT`, `DESIRED LVG COUNT` and `READY LVG COUNT` columns of `d8 k get lvgset` show how many LVMVolumeGroup resources the set has, how many nodes match the selector, and how many of the resources are in the `Ready` phase.

## How do I make storage on a new node come up by itself?

Mark the node with a label of your own before it joins the cluster, and select nodes by that label in the module settings and in an [LVMVolumeGroupSet](./cr.html#lvmvolumegroupset). A node with the label then gets the agent and its LVMVolumeGroup without any action in the cluster.

1. On the node, before adding it to the cluster, put the label into a file under `/var/lib/node_labels`, one `key=value` per line. Deckhouse puts labels from these files on the node when the node is added to the cluster (see "How to automatically put custom labels on the node" in the Deckhouse documentation on node customization):

   ```shell
   mkdir -p /var/lib/node_labels
   echo "storage.example.com/local-nvme=true" > /var/lib/node_labels/storage
   ```

   System labels such as `kubernetes.io/hostname` or `node.deckhouse.io/group` cannot be set this way.

2. Select the same label in `spec.settings.dataNodes.nodeSelector` of `sds-node-configurator` to run the agent on the node. If the node also needs `sds-local-volume` or `sds-replicated-volume`, set the selector in that module instead: its label already places the agent on the node. The example assumes an empty selector. Adding a label to an existing selector requires nodes to match it as well.

   ```shell
   d8 k patch mc sds-node-configurator --type merge -p '{"spec":{"settings":{"dataNodes":{"nodeSelector":{"storage.example.com/local-nvme":"true"}}}}}'
   ```

3. Create an LVMVolumeGroupSet that selects the same label, as in [How do I create LVMVolumeGroup using LVMVolumeGroupSet?](#how-do-i-create-lvmvolumegroup-using-lvmvolumegroupset):

   ```yaml
   apiVersion: storage.deckhouse.io/v1alpha1
   kind: LVMVolumeGroupSet
   metadata:
     name: local-nvme
   spec:
     strategy: PerNode
     nodeSelector:
       matchLabels:
         storage.example.com/local-nvme: "true"
     lvmVolumeGroupTemplate:
       type: Local
       blockDeviceSelector:
         matchLabels:
           status.blockdevice.storage.deckhouse.io/model: <model>
       actualVGNameOnTheNode: local-nvme
   ```

When such a node joins the cluster, it gets the label, the agent starts on it and creates BlockDevice resources for its disks, and the controller creates an LVMVolumeGroup for the node from the template, which builds the Volume Group on the disks matching `blockDeviceSelector`. To add storage to a node that is already in the cluster, put the label on it with `d8 k label node`.

## How do I change the UUID of Volume Groups when cloning virtual machines?

UUID of Volume Groups can only be changed when there are no active Logical Volumes in the Volume Group.

If the Volume Group has active Logical Volumes, perform the following steps:

1. Unmount the Logical Volume by running the command:

   ```shell
   umount /mount/point
   ```

1. Deactivate the Logical Volume or Volume Group by running the command:

    - To deactivate a specific Logical Volume, run the command, changing `<LV_NAME>` to the Logical Volume name:

      ```shell
      lvchange -an <LV_NAME>
      ```

    - To deactivate all Logical Volumes in the group, run the command, changing `<VG_NAME>` to the Volume Group name:

      ```shell
      lvchange -an <VG_NAME>
      ```

1. After deactivating all Logical Volumes, change the UUID of Volume Groups by running the command:

   ```shell
   vgchange -u <VG_NAME>
   ```

   The command will generate new UUIDs for the specified Volume Group. To change UUIDs of all Volume Groups on the virtual machine, run:

   ```shell
   vgchange -u
   ```

If the Volume Group was created by the module, the clone also carries its tag `storage.deckhouse.io/lvmVolumeGroupName=<name>`, which names the LVMVolumeGroup of the source node. The agent on the clone does not import such a Volume Group: it logs `not importing VG <VG_NAME>: its storage.deckhouse.io/lvmVolumeGroupName tag names the LVMVolumeGroup <name>, which already exists for the same VG on node <source node> …` and counts the refusal in the `sds_node_configurator_lvm_volume_group_import_refused_total` metric. After changing the UUID, remove the tag on the clone:

```shell
vgchange --deltag storage.deckhouse.io/lvmVolumeGroupName=<name> <VG_NAME>
```

The Volume Group is then imported as a new one, under a generated LVMVolumeGroup name. Do not remove the tag on the source node. For more on this tag, see [Why is a Volume Group with the module's tags not imported, and how do I adopt it?](#why-is-a-volume-group-with-the-modules-tags-not-imported-and-how-do-i-adopt-it).

If necessary, the commands can be added to the `cloud-init` script for automatic execution when creating virtual machines.

When cloning, also check the disk serial numbers: if the template sets them explicitly, the clones end up sharing them — see ["How to configure serial numbers for virtual disks?"](#how-to-configure-serial-numbers-for-virtual-disks).

## How to configure serial numbers for virtual disks?

The controller identifies block devices by their serial numbers, so a virtual disk without a serial number never becomes a [BlockDevice](./cr.html#blockdevice) resource — and therefore never joins an LVM volume group.

### Why the serial number is required

The name of a [BlockDevice](./cr.html#blockdevice) resource is a hash of the node name, WWN, model, serial number, and PartUUID of the device. The serial number is required on its own: if the agent cannot resolve it, the device is skipped even when it has a WWN and a model. The log then contains a warning:

```text
WARNING [CreateCandidateName] Unable to obtain serial number or its equivalent; skipping device: /dev/vdc. Error: serial is empty
```

To find such devices on a node:

```shell
d8 k -n d8-sds-node-configurator logs <agent-pod-name> -c sds-node-configurator-agent | grep 'Unable to obtain serial number'
```

Partitions are the exception: for a partition the PartUUID is enough, and the serial number of the parent disk is not required.

Before upgrading in netlink mode, wait for LVMVolumeGroup creation on partitions to finish and for the PV and VG to appear in BlockDevice status.
Only free non-multipath partitions with a PARTUUID may change names once on a netlink upgrade; occupied partitions and the default `lsblk` mode are unaffected.
In `d8 k get blockdevices -o yaml`, find the new `metadata.name` by `status.nodeName` and `status.partUUID`, verify `status.path`, and replace the old name in the LVMVolumeGroup `spec.blockDeviceSelector`.

The serial number also becomes the `status.blockdevice.storage.deckhouse.io/serial` label, which lets you select the device in the `blockDeviceSelector` of [LVMVolumeGroup](./cr.html#lvmvolumegroup) and [BlockDeviceFilter](./cr.html#blockdevicefilter) resources.

### How to check whether the guest OS sees the serial number

Run the following on the node:

```shell
# the same fields the agent reads
lsblk -o NAME,TYPE,SIZE,SERIAL,WWN,MODEL

# where lsblk takes SERIAL from — the udev properties of the device
udevadm info --query=property --name=/dev/sda | grep -E 'ID_SERIAL|ID_SCSI_SERIAL|SCSI_IDENT'

# the fallback source the agent uses for virtio-blk and NVMe
cat /sys/block/sda/serial
```

`lsblk` fills the `SERIAL` field from udev in the following order: `SCSI_IDENT_SERIAL` → `ID_SCSI_SERIAL` → `ID_SERIAL_SHORT` → `ID_SERIAL`. If all of them are empty, the agent additionally reads `/sys/block/<device>/serial`, or `/sys/block/<device>/md/uuid` for mdraid. Multipath devices and partitions inherit the serial number from their parent device.

{{< alert level="info" >}}
The sysfs `serial` attribute exists for virtio-blk and NVMe devices, but not for SCSI disks. For a disk attached over a SCSI bus (including virtio-scsi), udev is the only source of the serial number, so empty output of `lsblk -o SERIAL` means the hypervisor does not expose the identifier.
{{< /alert >}}

### Configuration in virtualization systems

| Virtualization system | What to set | Notes |
| --- | --- | --- |
| Deckhouse Virtualization Platform | Nothing to configure | Every `VirtualDisk` resource is attached to the virtual machine over the virtio-scsi bus with a serial number already set. The serial number is the MD5 hash of the `.metadata.uid` of the `VirtualDisk` resource, so it can be used to find the disk in the DVP cluster (see below) |
| QEMU/KVM (libvirt) | The `<serial>` element inside `<disk>` in the domain XML | Allowed characters are Latin letters, digits, `_`, `.`, `+`, `-`, and space. The serial number is accepted by the virtio-blk, scsi-hd, ide-hd, and nvme device models; with full device passthrough (`scsi-block`) the serial number comes from the physical disk and cannot be set manually |
| Proxmox VE | The `serial=` sub-option of the disk option, for example `scsi0: local-lvm:vm-100-disk-0,serial=disk0` | The value is url-encoded and up to 20 bytes long; supported for `ide[n]`, `sata[n]`, `scsi[n]`, and `virtio[n]` disks |
| VMware vSphere | The `disk.EnableUUID = "TRUE"` parameter in the virtual machine configuration | The guest OS receives the disk identifier from VPD page 0x83; to check it inside the guest OS, run `/lib/udev/scsi_id --whitelisted --device=/dev/sda` |
| Hyper-V | The serial number cannot be set | A Hyper-V virtual disk has no serial number and the property is not configurable. Use the partition workaround (see below) |

To match a disk in the guest OS with a `VirtualDisk` resource in DVP:

```shell
# in the guest OS: the serial number of the disk
lsblk -o NAME,SERIAL /dev/sda

# in the DVP cluster: the same identifier for the VirtualDisk in question
d8 k -n <namespace> get virtualdisk <name> -o jsonpath='{.metadata.uid}' | tr -d '\n' | md5sum
```

### If the serial number cannot be set

Create a partition on the disk (see [Creating a partition on a block device](./resources.html#creating-a-partition-on-a-block-device)) and hand the partition to the controller: a partition only needs a PartUUID, so the [BlockDevice](./cr.html#blockdevice) resource is created even when the disk has no serial number.

Make sure the partition has a PARTUUID:

```shell
lsblk -o NAME,TYPE,PARTUUID /dev/sdb
```

After that, a [BlockDevice](./cr.html#blockdevice) resource appears for the `/dev/sdb1` partition, and it is that resource the `blockDeviceSelector` of the [LVMVolumeGroup](./cr.html#lvmvolumegroup) has to select — by the `kubernetes.io/metadata.name` label.

### Limitations to keep in mind

- **The serial number must be unique within a node.** The name of a [BlockDevice](./cr.html#blockdevice) resource is built from the node name, WWN, model, serial number, and PartUUID. Two disks on the same node that share a serial number and a model and have no WWN produce the same name, so a single resource appears instead of two. The usual cause is cloning virtual machines from a template that sets disk serial numbers explicitly.
- **The label value is transformed.** The value of the `status.blockdevice.storage.deckhouse.io/serial` label is converted into a label-safe form: letters are lowercased and the remaining characters are replaced with a hyphen. Use the already converted value in `blockDeviceSelector` — you can see it with `d8 k get blockdevices --show-labels`.

## What happens to multipath BlockDevice names during an upgrade?

Different LUNs can report the same SCSI serial number. For a new multipath map the agent hashes the node name and the WWID from `DM_UUID=mpath-<WWID>`. For a partition it also includes the PartUUID. If the WWID is unavailable, the agent logs the reason and retries discovery.

When upgrading from v0.12.1 or v0.13.0:

- If the full WWN, PV UUID or recorded WWID uniquely identifies a disk or partition, the existing BlockDevice keeps its name, user labels, annotations and owner references, whether free or in use. The agent records the WWID in `storage.deckhouse.io/multipath-wwid`. Keep clones offline until then: if the original LUN is absent, the agent can bind its name to the only visible LUN with the same full WWN or PV UUID.
- For an unidentified **free** device the agent deletes the old object before publishing the new `dev-mpath-…` names. A shared serial or a path alone cannot establish ownership. The agent logs the old name and metadata keys and copies nothing. If a previously identified free disk disappears and its object is deleted, it also gets a new WWID-based name on return.
- If an **in-use** device cannot be identified, or the WWID conflicts with the recorded value, the agent leaves the object unchanged. Check `d8 k describe blockdevice <name>` for `MultipathIdentityConflict`. While even one map on a node remains unidentified, the agent defers deletion of BlockDevices for all missing device-mapper (`dm`) devices on that node, logs their names and retries.

Save custom metadata before upgrading. Before changing selectors or restoring labels, verify the WWID with `multipath -ll`, partitions with `lsblk -o NAME,PARTUUID` and physical volumes with `pvs -o pv_name,pv_uuid,vg_uuid`. A VG cannot be created or extended using an unverified map.

For an intentional LUN replacement, compare the recorded WWID with the array inventory and the commands above. Confirm the old LUN is unmapped, no VG uses it, and no LVMVolumeGroup or other owner references the old object. Only then remove the stale record with `d8 k delete blockdevice <old-name>`. Wait for discovery, verify the new WWID and update selectors. **Do not remove the WWID annotation to resolve a conflict.** It protects the name against a different WWID. Removing it restores the first-scan risk.

Rolling back restores the old naming rules. Free devices can change names again; the old agent may reuse in-use objects, but LUNs with a shared serial can collide again. Do not roll back while such LUNs are visible on the same node. Verify selectors before resuming provisioning.

## How do file-backed devices (fileDevices) work?

File-backed devices allow you to allocate part of an existing filesystem for LVM without dedicated block devices. The agent creates a preallocated file in the specified directory, attaches it as a loop device via `losetup`, and uses it as an LVM Physical Volume.

### Limitations

- **Host tooling on the node**: unlike `lvm`, `nsenter` and `lsblk`, which the agent ships under `/var/lib/deckhouse/sds/bin`, the loop and file operations run the node's own `losetup`, `fallocate`, `stat`, `mkdir` and `rm` in PID 1's mount namespace. `losetup` must support `--nooverlap`, i.e. **util-linux 2.29 or newer** (2016; every currently supported distribution qualifies, RHEL/CentOS 7 does not). On an older host every provisioning attempt fails with `unrecognized option '--nooverlap'`, reported on the resource as `FileDeviceNotApplied`. `--direct-io` is not a requirement: when it is missing or the kernel refuses it, the agent logs a warning and continues with buffered I/O.
- **Confined to a base directory**: Each `directory` must be the `fileDevicesDirectory` module setting (default `/var/lib/deckhouse/sds/file-devices`) or a subdirectory of it. Paths outside this subtree are rejected so an arbitrary host path cannot be filled up, with one exception: the previous default, `/opt/deckhouse/sds/file-devices`, is still accepted so that entries created before it moved keep working (see [Backing files created before the base directory moved](#backing-files-created-before-the-base-directory-moved)). An entry whose backing file is already on the node is not affected by a later change of `fileDevicesDirectory`: it keeps its directory and keeps working, and growing, there. Only new entries have to be inside the new base directory.
- **The default shares a filesystem with kubelet and containerd**: On a standard node layout `/var/lib/deckhouse/sds/file-devices` sits on the same filesystem as `/var/lib/kubelet` and `/var/lib/containerd`, whose sizing DKP accounts for in full. Filling it up evicts Pods and breaks image pulls on the node, so for anything beyond a small entry mount a dedicated disk and point `fileDevicesDirectory` at it. The `fileDevicesMinFreeSpacePercent` reserve below is the guard, not a licence to skip this.
- **Directory auto-created**: The agent creates the backing directory automatically (`mkdir -p`) on the node if it does not exist. The path must be absolute and free of `..` segments — a relative path is rejected at admission, a `..` segment by the agent — and `directory` cannot be changed afterwards. Provisioning then fails only if the path is on a read-only filesystem or a non-directory component is in the way.
- **Growth**: `sizeLimit` (or the deprecated `size`) can be increased on an existing entry; a share of the filesystem (`sizeLimit: 40%`) also grows when the filesystem is enlarged — the backing file, the loop device and the Physical Volume grow in place, online, without unmounting anything. `directory` cannot be changed; to take capacity from a different filesystem, add a new entry under a new `name` (at most 32 entries).
- **No shrink**: `sizeLimit` and `size` cannot be lowered, and the edit is rejected at admission. Returning capacity means shrinking the Volume Group (`pvmove` + `vgreduce`), which can be impossible when the remaining Physical Volumes have no room and is destructive when it is not; for block devices the module only removes a Physical Volume that is already empty (see [Extracting a BlockDevice resource from LVMVolumeGroup](./resources.html#extracting-a-blockdevice-resource-from-lvmvolumegroup)). Space freed inside a volume stays with the backing file (see [Reclaiming space](#reclaiming-space-the-usual-answer-to-how-do-i-shrink-it)).
- **Removing an entry**: An entry that was never provisioned can be removed from the spec. Removing one that backs a live Physical Volume is reported as drift on the `VGConfigurationApplied` condition (reason `FileDeviceDrift`) and never acted upon. The Volume Group keeps working and stays `Ready` — the reason is treated as an acceptable state, so the report does not take the node's storage out of service. To resolve the drift, either restore the entry or remove the Physical Volume by hand: `pvmove` + `vgreduce` + `pvremove`.
- **Allocated, never sparse**: Files are created with `fallocate`, which preallocates space on the filesystem — all of `sizeLimit` at once, or, with `allocation: OnDemand`, as the thin pool fills (see [Growing on demand](#growing-on-demand-allocation-ondemand)). The agent refuses to create or grow a backing file that would leave the filesystem with less free space than the `fileDevicesMinFreeSpacePercent` module setting reserves (15% by default), so a too-large entry is reported on the resource instead of pushing the node into `DiskPressure`. Lower the setting only when `fileDevicesDirectory` points at a disk nothing else on the node depends on.
- **Minimum size**: Each file device must be at least 1Gi.
- **Performance overhead**: LVM on a loop device over a filesystem adds double indirection. Use file-backed devices only when dedicated disks are not available. The agent asks the loop driver for direct I/O to avoid caching every page twice; on a backing filesystem that does not support `O_DIRECT` (for example tmpfs) the kernel refuses, the agent logs a warning and continues with buffered I/O.
- **Host LVM filter**: NodeGroupConfiguration adds loop devices to the host-wide LVM `global_filter`, so `lvm`/`pvs` run on the node do not see them (the filter is in `lvm.conf` and applies regardless of privileges). The agent re-attaches managed backing files at startup and passes its own `--config` for managed Volume Groups.
- **No dmeventd monitoring of thin pools on file devices**: `dmeventd` reads the host's `lvm.conf`, so the filter above hides the loop-backed Physical Volumes from it. A thin pool on a file-backed Volume Group therefore gets neither the kernel-side autoextend nor the "pool is 80% full" warnings that a thin pool on a block device gets. This is not a regression in capacity management — the module sizes thin pools from `spec.thinPools` rather than from autoextend — but the usual `dmeventd` messages will not appear. Watch the module's own metrics instead (`sds_node_configurator_lvg_thin_pool_used_size_bytes` and the `..._file_devices_directory_*` gauges below).
- **A stray `losetup` on the node is left alone**: The agent recognises a loop-backed Volume Group as its own only when the backing file's basename matches `sds-<lvgName>.<entryName>.img`, and it will not activate, re-tag, adopt or reconcile one that does not. That matters for images that carry the module's own LVM tags — a backup of a node disk attached with `losetup -f` for a restore, or a nested cluster on a rawfile-backed volume: the tag alone would make such a Volume Group look managed, and one sharing a name with a live Volume Group would then be reported as a duplicate. Nothing on the host needs to be done about it, but the agent log names any Volume Group it skips for this reason.
- **Never `rm` a backing file while its loop device is attached**: The Physical Volume stays live on the unlinked inode — `losetup -a` shows the path as `(deleted)` — while the path itself resolves to nothing. The agent detects this and refuses to provision the entry, reporting `FileDeviceNotApplied` rather than creating a second file at the same path (which would add a second Physical Volume and double the Volume Group). Recover by restoring the file, or by moving the Physical Volume out with `pvmove` + `vgreduce` + `pvremove` and then removing the entry.
- **Never `losetup` a managed backing file yourself**: Two loop devices over one backing file are two Physical Volumes of the same size over the same blocks. The agent refuses to act on such a file at all — it will not provision, grow or clean it up, and deleting the LVMVolumeGroup stops with the loop devices named on the condition rather than detaching one of the two and removing the file the other is still reading from. Detach the extra device with `losetup -d` and the reconcile continues on its own.

### Growing on demand (`allocation: OnDemand`)

With `allocation: OnDemand` the backing file does not take its whole `sizeLimit` at once. It starts small and grows as the Volume Group's thin pool fills, up to `sizeLimit` and as far as the `fileDevicesMinFreeSpacePercent` reserve allows. Every size the file reaches is fully allocated, so there is still no sparse file under the thin pool; it never shrinks.

```yaml
spec:
  fileDevices:
    - name: data
      sizeLimit: 40%
      allocation: OnDemand
  thinPools:
    - name: data
      size: 100%
```

- **Shape of the Volume Group**: at most one `OnDemand` entry, and then exactly one thin pool, sized `100%`. Other entries and disks may be in the same Volume Group. Thick volumes are not created in it: the Volume Group's free extents are what the pool's metadata grows from. Use `Preallocated` for thick volumes or several thin pools.
- **Start**: the file is created at `fileDevicesOnDemand.initialSize` (4Gi by default), raised to what the thin pool needs at least — its metadata, sized for the whole `sizeLimit`, twice (LVM keeps a spare copy), and 1Gi of data. A `sizeLimit` too small for that is refused (`FileDeviceNotApplied`).
- **Growth**: the agent looks at the pool every `fileDevicesOnDemand.pollInterval` seconds (2 by default). When its data is `growThresholdPercent` full (70% by default) or its metadata is 50% full, the file grows by `growStepPercent` of its size (25%), at least `growStepMin` (2Gi): the new tail is allocated, then the loop device and the Physical Volume are resized, and the new extents go to the pool's metadata first, if it needs any, and then to its data. A write that overtakes the growth is queued by the pool (`--errorwhenfull n`, for up to 60 seconds) rather than failed.
- **Metadata**: the pool's chunk size and metadata are worked out for the whole `sizeLimit` when the pool is created, as LVM would size them for a pool that large, with double headroom; they are not grown along with the data. With a share (`40%`), metadata follows when the filesystem is enlarged.
- **Capacity for scheduling**: `status.thinPools[].potentialSize` is how large the pool's data can grow right now: what it has, what its volumes have already been promised, and its share of the free space above the reserve. The free space of a filesystem is divided between the `OnDemand` pools on it: what their volumes were promised comes first, then the rest is shared in proportion to how much each still lacks to reach its `sizeLimit`. `availableSpace` and the agent's own check when it creates a thin volume are computed from `potentialSize`, so a volume larger than the pool's current size is accepted when the file can grow to hold it. A thin volume with a size in percent is still a share of the pool's current size.
- **When it cannot grow**: `VGConfigurationApplied` reports `FileDeviceGrowthLimitReached` (the file is at `sizeLimit` and the pool above the threshold) or `FileDeviceGrowthBlocked` (no room left above the reserve, a growth step failed, or the metadata is half full and cannot grow — the one way to run the metadata out, which needs an offline repair). The Volume Group stays `Ready` either way.

### Backing files created before the base directory moved

The default base directory used to be `/opt/deckhouse/sds/file-devices`; it is now `/var/lib/deckhouse/sds/file-devices`, together with the rest of the module's node tree. Entries created under the old default keep working exactly as before, and nothing has to be done about them. Do not create new entries there: the agent does not stop you — it cannot tell a new entry from an old one by the path — but on an immutable node `/opt` is not writable, and each such entry keeps the compatibility path alive:

- `spec.fileDevices[].directory` is immutable, so an existing entry cannot be edited to the new path — the apiserver rejects the change;
- the agent therefore keeps accepting the old directory alongside the configured one. Such an entry is validated, grown, re-attached after a reboot and cleaned up on delete exactly as one under the new default;
- **do not move the backing file.** The entry would still name the old directory, so the next reconcile would create a second backing file there and add a second Physical Volume to the Volume Group.

The module reports what is left: the `sds_node_configurator_legacy_file_devices_directory_lvgs` metric counts the LVMVolumeGroups that still name the old directory, and the module's log names them.

Moving one to the new directory is optional, and is done the same way capacity is moved off any Physical Volume — online, with the volumes on top untouched:

1. Add a second entry under a new `name`, with `directory: /var/lib/deckhouse/sds/file-devices` and at least the `size` of the old one. Wait for its Physical Volume to appear in `status.nodes[].fileDevices`.
2. Move the data off the old Physical Volume: `pvmove <old loop device>`.
3. Take it out of the Volume Group: `vgreduce <vg> <old loop device>`, then `pvremove <old loop device>`.
4. Remove the old entry from `spec.fileDevices`. Nothing is torn down for a removed entry, so detach and delete its backing file by hand: `losetup -d <old loop device>` and `rm <old backing file>`.

Every LVM command above needs the filter override below, or it will not see the loop-backed Physical Volumes at all. Which loop device belongs to which entry is in `status.nodes[].fileDevices` and in `losetup -a`.

### Inspecting a file-backed Volume Group on the node

Because of the host-wide filter above, a plain `pvs` on the node shows a file-backed Volume Group as a VG with no Physical Volumes — which is the first thing that will be run while diagnosing one. Override the filter for a single invocation to see the real picture (this is the same filter the agent itself passes):

```bash
# Physical Volumes, including the loop-backed ones
lvm pvs --config 'devices/global_filter=["r|^/dev/rbd|","r|^/dev/drbd|","r|^/dev/nbd|"]'

# ... and the same for vgs / lvs
lvm vgs --config 'devices/global_filter=["r|^/dev/rbd|","r|^/dev/drbd|","r|^/dev/nbd|"]'

# which backing file each loop minor is attached to
losetup -a

# the backing files the module owns; the basename is sds-<lvgName>.<entryName>.img
ls -l /var/lib/deckhouse/sds/file-devices
```

Do not remove the loop entry from `lvm.conf`: the filter is what keeps the host's own `pvscan`/activation units from claiming these devices behind the agent's back.

### When an entry cannot be applied

An entry the node cannot bring up — no room left for the backing file, `losetup` refusing, a grow that did not go through — is reported on the `VGConfigurationApplied` condition with reason `FileDeviceNotApplied` and retried on every reconcile. The Volume Group itself is untouched: it keeps serving every volume on it and stays `Ready`, and the rest of the reconcile (the other entries, thin-pool growth, Physical Volume resize) goes ahead. Capacity that has not arrived is not the same thing as storage that has broken, so a single bad entry never takes the node's storage out of service.

The reasons the agent reports on this condition while the Volume Group keeps working are:

| Reason | Meaning | What to do |
|---|---|---|
| `ValidationFailed` | An entry is malformed (a directory outside the base path, a size below 1Gi). | Fix the entry. |
| `FileDeviceNotApplied` | The node could not bring an entry up. | Free space in `directory`, or check the agent log for the exact command that failed. |
| `FileDeviceGrowFailed` | Raising an entry's `size` did not go through. Every step of the growth sequence fails towards the smaller size, so the Volume Group is still the size it was. | Free space in `directory`; the round is retried. |
| `FileDeviceGrowthLimitReached` | The thin pool of an `OnDemand` entry is above the growth threshold and its backing file is at `sizeLimit`. | Raise `sizeLimit`, or free volumes. |
| `FileDeviceGrowthBlocked` | The thin pool of an `OnDemand` entry needs to grow and its backing file cannot: no room above the reserve, a growth step failed, or the metadata is half full and cannot grow. | Free space in `directory`, or check the agent log; treat the metadata case as urgent. |
| `AliasResolutionFailed` | The agent cannot canonicalize the PV paths LVM reported and so cannot tell whether a loop device is already in the Volume Group. New file devices will not join until it clears. | Check the agent's `nsenter` binary and the `/dev/disk/by-id` links on the node. |
| `FileDeviceDrift` | An entry backing a live Physical Volume was removed from the spec. | Restore the entry, or remove the Physical Volume by hand. |
| `CacheStale` | The node has a Volume Group the agent's LVM cache does not know about yet, so the reconcile has nothing to work from. Clears itself. | Nothing; it resolves on the next scan. |

One further reason, `VGCheckFailed`, is **not** in this list: it means the agent cannot read the node's Volume Groups at all, and an LVMVolumeGroup whose storage the agent has lost sight of is taken out of service on purpose. Check that `/var/lib/deckhouse/sds/bin/lvm` and `nsenter` work inside the agent pod.

#### Undoing a size that is too large

`size` can only be increased, so an entry raised past what the filesystem can hold cannot simply be lowered back — the LVMVolumeGroup would report `FileDeviceNotApplied` on every reconcile. There is a way back without recreating the resource, in two steps:

1. Remove the entry from `spec.fileDevices`. The apiserver accepts the removal. If the entry had already been provisioned, its Physical Volume and backing file are kept and the condition switches to `FileDeviceDrift`.
2. Add the entry back under the same `name` with the size it had before. The transition rule only compares against the entry as it is now, and there is none, so the smaller size is accepted. It matches the existing Physical Volume, nothing is grown, and the LVMVolumeGroup returns to `Ready`.

Between the two steps the Volume Group keeps working; nothing is deleted at any point.

### Reclaiming space (the usual answer to "how do I shrink it?")

Most requests to reduce a file device's size really mean "give me back the space I freed by deleting data". For a file device the answer is: the space stays with the backing file.

Backing files are allocated with `fallocate` when they are created and grown, and the agent keeps them fully allocated afterwards. That is what guarantees the space is there when a volume writes: a hole in a backing file needs a new block from the node's filesystem at the moment something writes into it, and if the filesystem is full by then, the loop device fails the write under the Volume Group — for a thin pool that can mean read-only or damaged pool metadata.

So discard is not passed down to the backing file:

- thin pools in a Volume Group with file devices are switched to `--discards nopassdown`: space freed inside a volume (`fstrim`, `-o discard`) goes back to the pool and is reused there. In a Volume Group that also has disks, this stops discard from reaching the disks as well;
- the agent sets `discard_max_bytes` of each file device's loop device to `0`. Whether the kernel honours it depends on the kernel (6.6 and 6.8 do, 5.15 does not; 6.12 and the RHEL 9 kernel do not take discard on a loop device at all);
- holes a backing file has anyway — from discard on a thick volume where the kernel ignores the setting above, or from an earlier version of the module that passed discard down — are allocated again on the next discovery pass, every hole on its own. The free-space reserve does not apply to this: the blocks were already promised to the Physical Volume. What could not be allocated is reported by `sds_node_configurator_file_device_unbacked_bytes` (see below). On a kernel that ignores the setting (5.15), the agent restores the reservation of thick volumes periodically, so there is no continuous guarantee for them: a hole punched by discard stays until the next successful pass, normally within about 30 seconds.

To actually give space back to the node, move the data off the file device: add a new, smaller entry, `pvmove` the old Physical Volume onto it, `vgreduce` and `pvremove` it, and remove the old entry — the same procedure as for [backing files created before the base directory moved](#backing-files-created-before-the-base-directory-moved).

### Monitoring

The agent exports these metrics per node for file-backed devices:

| Metric | Labels | Meaning |
|---|---|---|
| `sds_node_configurator_file_device_size_bytes` | `node`, `lvg_name`, `volume_group`, `file_device` | size of the Physical Volume created on one backing file |
| `sds_node_configurator_file_device_unbacked_bytes` | `node`, `lvg_name`, `volume_group`, `file_device` | bytes of the backing file not backed by the filesystem: holes the agent could not allocate again. Anything above zero means a write into that part can fail under the Volume Group; alert on it |
| `sds_node_configurator_file_device_size_limit_bytes` | `node`, `lvg_name`, `file_device` | `sizeLimit` of an `OnDemand` entry, in bytes |
| `sds_node_configurator_file_device_grow_total` | `node`, `lvg_name`, `result` | counter of passes in which an `OnDemand` thin pool needed to grow, by result: `ok`, `limit`, `blocked`, `error`. A rising `blocked` or `limit` is worth an alert |
| `sds_node_configurator_file_devices_directory_allocated_bytes` | `node`, `directory` | total size the module has preallocated in the directory |
| `sds_node_configurator_file_devices_directory_free_bytes` | `node`, `directory` | free space left on the filesystem holding the directory |
| `sds_node_configurator_file_devices_directory_total_bytes` | `node`, `directory` | size of that filesystem |

The free/total pair is worth an alert. Backing files are preallocated, so the module holds a fixed share of a filesystem it does not own — by default the node's root. The agent keeps `fileDevicesMinFreeSpacePercent` of it out of its own reach, but nothing stops anything else on the node from filling that filesystem afterwards, and running it out triggers kubelet `DiskPressure` eviction for the whole node. Alert on `free / total` falling below the reserve:

```promql
sds_node_configurator_file_devices_directory_free_bytes
  / sds_node_configurator_file_devices_directory_total_bytes < 0.15
```

If the free-space reading fails on a cycle, the previous value is kept rather than reported as zero, so a transient error does not look like a full disk.

One more gauge comes from the module's hooks rather than the agent, so it is cluster-wide and carries no labels:

| Metric | Labels | Meaning |
|---|---|---|
| `sds_node_configurator_legacy_file_devices_directory_lvgs` | — | LVMVolumeGroups whose entries still name the previous default base directory, see [Backing files created before the base directory moved](#backing-files-created-before-the-base-directory-moved) |

It is not an error condition — those entries keep working — but while it is above zero the old directory is still in use on some node. A listing failure leaves the previous value in place instead of reporting zero.

### Reboot recovery

After a node reboot, the agent automatically re-establishes loop device mappings before activating Volume Groups. The backing file path is stored in `status.nodes[].fileDevices[].filePath`.

### Deletion

When an LVMVolumeGroup with file-backed devices is deleted, the agent detaches the loop devices and removes the backing files.

## Why are there two BlockDevices for one disk, and when does the old one go away?

When the identity of a device changes, for example after a firmware update or a move to another controller, the agent may name its BlockDevice differently. A non-consumable device (one that already carries a Physical Volume, a filesystem or a partition table) is normally recognised and keeps its old resource, but if it is not, the old resource stays next to the new one.

Tell them apart with `kubectl get bd`: the `Missing` column of the old one is `Unknown` for the first 10 minutes without the device, then `True`, while the live one has it empty. Both show the same node and size, and `kubectl get bd -o wide` shows the same `LVMVolumeGroup`. The `Missing` condition of the old one gives the time since which the device is absent:

```shell
kubectl get bd <name> -o jsonpath='{.status.conditions[?(@.type=="Missing")]}'
```

The old resource needs no action. The agent deletes it after `missingBlockDeviceRetentionHours` (24 hours by default) from the moment `Missing` became `True`, provided the live BlockDevice of the same device (same Physical Volume UUID, partition UUID, or WWN with serial) exists and no LVMVolumeGroup lists the old one in `status.nodes`. A `Missing` BlockDevice with no such counterpart is kept as long as an LVMVolumeGroup it names exists: it is the trace of a lost Physical Volume.

## What labels are added by the controller to BlockDevice resources?

- `status.blockdevice.storage.deckhouse.io/type`: LVM type.
- `status.blockdevice.storage.deckhouse.io/fstype`: Filesystem type.
- `status.blockdevice.storage.deckhouse.io/pvuuid`: Physical Volume UUID.
- `status.blockdevice.storage.deckhouse.io/vguuid`: Volume Group UUID.
- `status.blockdevice.storage.deckhouse.io/partuuid`: Partition UUID.
- `status.blockdevice.storage.deckhouse.io/partlabel`: GPT name of the partition (PARTLABEL), as a label value; empty if the partition has no name. See [How do I select disks by the GPT partition name?](#how-do-i-select-disks-by-the-gpt-partition-name)
- `status.blockdevice.storage.deckhouse.io/lvmvolumegroupname`: Name of the [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource to which the device belongs.
- `status.blockdevice.storage.deckhouse.io/actualvgnameonthenode`: Volume Group name on the node.
- `status.blockdevice.storage.deckhouse.io/wwn`: WWN (World Wide Name) identifier for the device.
- `status.blockdevice.storage.deckhouse.io/serial`: Device serial number.
- `status.blockdevice.storage.deckhouse.io/size`: Device size.
- `status.blockdevice.storage.deckhouse.io/model`: Device model.
- `status.blockdevice.storage.deckhouse.io/rota`: Indicates whether the device is rotational.
- `status.blockdevice.storage.deckhouse.io/hotplug`: Indicates device hot-plug capability.
- `status.blockdevice.storage.deckhouse.io/machineid`: Identifier of the server where the block device is installed.
- `status.blockdevice.storage.deckhouse.io/scsitarget`: The iSCSI or Fibre Channel target the device is a LUN of; empty for any other device. See [How do CSI drivers hide their LUNs from the module?](#how-do-csi-drivers-hide-their-luns-from-the-module) for the value format.

The agent sets these labels from the resource's status, and `spec.blockDeviceSelector` of LVMVolumeGroup and LVMVolumeGroupSet selects devices by them. Changing, removing or adding a label with one of these keys (`kubernetes.io/hostname`, `kubernetes.io/metadata.name` or the `status.blockdevice.storage.deckhouse.io/` prefix) is rejected by the `d8-sds-node-configurator-blockdevice-label-guard` ValidatingAdmissionPolicy for everyone except the agent. Labels with other keys can be set and removed freely.

## How do I select disks by the GPT partition name?

The agent reads the GPT name of a partition (PARTLABEL) into the `status.partLabel` field of the [BlockDevice](./cr.html#blockdevice) resource and into the `status.blockdevice.storage.deckhouse.io/partlabel` label, so a `blockDeviceSelector` can pick partitions by a name you chose.

Set the name when you create the partition, or later:

```shell
sgdisk -c 1:lvg-data /dev/sdb
```

Select the partition in an [LVMVolumeGroup](./cr.html#lvmvolumegroup):

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: LVMVolumeGroup
metadata:
  name: vg-data
spec:
  type: Local
  local:
    nodeName: worker-0
  actualVGNameOnTheNode: vg-data
  blockDeviceSelector:
    matchLabels:
      status.blockdevice.storage.deckhouse.io/partlabel: lvg-data
```

Keep in mind:

- Only partitions of a GPT table have a name. MBR has no partition names, so a partition of an MBR disk and a whole disk have an empty `status.partLabel` and an empty label value.
- The label value is not the name itself but its slug: spaces and other characters that a label cannot hold become `-`, and non-Latin letters are transliterated, the letter case is kept. `My data` becomes `My-data`, and a Russian word for "data" is written as `Dannye`. Take the value from an existing BlockDevice rather than writing it by hand. The name itself is stored in `status.partLabel`.
- Partition names are not unique: two partitions with the same name get the same label value, and a selector matches both.
- Devices discovered before the update get the label on the next discovery pass of the agent. A name changed with `sgdisk -c` is seen once the kernel rereads the partition table; for a disk in use (a Physical Volume or a mounted partition), after `partprobe` or a node reboot.

## How do CSI drivers hide their LUNs from the module?

A LUN that a CSI driver hands out as a volume must never become a [BlockDevice](./cr.html#blockdevice): an [LVMVolumeGroup](./cr.html#lvmvolumegroup) whose `blockDeviceSelector` matches it would run `pvcreate` or `vgextend` on it and overwrite the data of the volume.

A driver hides its LUNs with a [BlockDeviceFilter](./cr.html#blockdevicefilter) resource. Its `blockDeviceSelector` selects the devices to keep, by the [labels of BlockDevice resources](#what-labels-are-added-by-the-controller-to-blockdevice-resources). The agent combines the selectors of all BlockDeviceFilter resources with a logical AND: a device becomes a BlockDevice only when every filter keeps it, and an existing BlockDevice that a filter no longer keeps is deleted. One driver's filter therefore cannot reveal a device another driver hides. A `matchExpressions` entry with `In` or `NotIn` and an empty `values` list is ignored.

Creating, changing or deleting a BlockDeviceFilter by hand needs the `ClusterAdmin` access level, or the superadmin role of the storage subsystem in the role model of DKP 1.78 and later: changing or deleting the filter of a driver can turn the LUNs of its volumes into BlockDevice resources that an LVMVolumeGroup may take. `ClusterEditor` and the manager of the storage subsystem only read filters.

The drivers of the Deckhouse storage modules use one of the following rules, or several of them at once:

- By WWN: `status.blockdevice.storage.deckhouse.io/wwn` `NotIn` the WWNs of the LUNs the driver has discovered. Partitions and multipath maps carry the WWN of the disk beneath them, so they are hidden too. A LUN that appeared on the node before the driver discovered it is not covered by this rule.
- By model: `status.blockdevice.storage.deckhouse.io/model` `NotIn` the model the storage system reports, for drivers that own every LUN of their storage system. The value keeps the letter case and has dots replaced with dashes (`TATLIN.UNIFIED` becomes `TATLIN-UNIFIED`); take it from an existing BlockDevice rather than writing it by hand.
- By target: `status.blockdevice.storage.deckhouse.io/scsitarget` `NotIn` the targets the driver owns (for example, every target declared in a `SCSITarget` resource of the `csi-scsi-generic` module). Every LUN of such a target is hidden from the moment it appears on the node, before the driver knows its WWN.

The agent reads the target from sysfs: the `targetname` of the iSCSI session (`/sys/class/iscsi_session/session*/targetname`) or the `port_name` of the Fibre Channel remote port (`/sys/class/fc_remote_ports/rport-*/port_name`) the disk came in by. Partitions, multipath maps and other mappings take it from the disks beneath them; when the paths of a map lead to more than one target, the label names the smallest of them. The value is built as follows:

- a WWPN becomes its 16 lower-case hex digits: `0x500A0981891B8DC5` and `50:0a:09:81:89:1b:8d:c5` both become `500a0981891b8dc5`;
- an iSCSI name is lower-cased and its colons become underscores: `iqn.2000-01.com.example:target` becomes `iqn.2000-01.com.example_target`;
- an iSCSI name that is still not a valid label value after that (longer than 63 characters, for example) keeps its first 46 characters, followed by a dash and the first 16 hex digits of the SHA-256 of the whole lower-cased name.

A driver written in Go computes the value with `SCSITargetLabelValue` from the module's API package, `github.com/deckhouse/sds-node-configurator/api/v1alpha1`. When the agent cannot read the target of a LUN, it does not create a BlockDevice for it until it can.

A `NotIn` requirement also keeps a device that has no label with that key at all, so a filter with the target rule changes nothing on nodes where an older agent does not set the label yet.

Limitations:

- The rule by target covers LUNs of iSCSI and Fibre Channel targets only; NVMe-oF namespaces carry no such label.
- When a LUN is reached through several targets, the label names the smallest of them, so a driver has to list every target port (for Fibre Channel, every WWPN of the storage system zoned to the node) to hide such LUNs reliably.
- The filters decide which BlockDevice resources exist, not what the node itself does: an LVM command run on the node by hand still sees every device. What the node's own LVM activates by itself is described in ["Which Volume Groups does the node activate on its own?"](#which-volume-groups-does-the-node-activate-on-its-own).

## Which Volume Groups does the node activate on its own?

The node's own LVM activates Logical Volumes by itself in two cases: when the devices of a Volume Group appear (udev runs `pvscan` or `vgchange` with `-aay`) and while the node boots (`vgchange -aay`; on Debian, Ubuntu and Astra Linux the initramfs activates the root with `-aay` too). This is autoactivation. A nested cluster keeps its own LVM on its disks, and when such a disk is visible on the node as a block device (an iSCSI or Fibre Channel LUN, a multipath map, an RBD or DRBD device), autoactivation used to activate the guest's Volume Group on the node: the guest's Logical Volumes appeared on the node as device-mapper devices that hold the disk open.

The module limits autoactivation with the `activation/auto_activation_volume_list` setting in `/etc/lvm/lvm.conf` of every node that has the distribution's lvm2 installed. The setting is written by the module's NodeGroupConfiguration `sds-node-configurator-host-lvm-autoactivation.sh` each time bashible applies it, and the list holds:

- `@storage.deckhouse.io/cluster=<cluster UUID>`: the Volume Groups of this cluster's [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources. The agent puts this tag on the Volume Group of every LVMVolumeGroup of its node; the UUID is the `cluster-uuid` key of the `kube-system/d8-cluster-uuid` ConfigMap.
- The Volume Groups the node boots from: those under the root file system, under every other mounted file system except the ones kubelet mounts under `/var/lib/kubelet`, under active swap, under the entries of `/etc/fstab`, under the `root=`, `resume=`, `rd.lvm.vg=` and `rd.lvm.lv=` kernel parameters and under `RESUME` in `/etc/initramfs-tools/conf.d/resume`.

A Volume Group that is in neither is no longer autoactivated. Activation by an explicit command (`vgchange -ay`, `lvchange -ay`) is not affected.

The module's own tag, `storage.deckhouse.io/enabled=true`, is not in the list: a nested cluster that runs sds-node-configurator puts the same tag on its Volume Groups, so the tag does not tell the node's Volume Groups from a guest's.

The agent activates Volume Groups by itself too, at its start and whenever it finds an inactive Logical Volume. It activates only the Volume Groups that an LVMVolumeGroup of its node names: `spec.local.nodeName` is the node, `spec.actualVGNameOnTheNode` is the name of the Volume Group, and, once the resource reports it, `status.vgUUID` is its UUID. A Volume Group with the module's tag but without such a resource — a nested cluster's Volume Group on a virtual machine's disk, a LUN visible both to the node and to a guest — is not activated, and the agent says so in its log (`not going to activate VG`). Neither is a Volume Group tagged `storage.deckhouse.io/cluster=` with another cluster's UUID, even if an LVMVolumeGroup of this cluster names it. While the agent cannot read LVMVolumeGroup resources from the API server, it activates only the Volume Groups with this cluster's tag, the same ones the node autoactivates.

To see the list on a node:

```shell
lvmconfig activation/auto_activation_volume_list
```

How the list is kept:

- The module adds entries and removes only the tags it wrote itself: `@storage.deckhouse.io/enabled=true`, written by earlier versions, and `@storage.deckhouse.io/cluster=` with a UUID other than this cluster's. Other entries stay, including those of a list the administrator set before; the module never removes a Volume Group from it.
- When the module cannot tell which device the root file system is on, it does not change `lvm.conf` and writes the reason to the bashible log of the node (`journalctl -u bashible`, lines starting with `lvm autoactivation:`).
- The initramfs gets a copy of `lvm.conf` the next time it is regenerated, for example when the kernel is updated; the module does not regenerate it. On Debian, Ubuntu and Astra Linux (initramfs-tools) the initramfs activates the root Logical Volume with `-aay`, which reads the list, and the Volume Group of the root is always in it. The initramfs of RHEL, Rocky Linux and RED OS (dracut) and of ALT Linux (make-initrd) activates the root with `-ay`, to which the list does not apply.
- A Volume Group is matched by name. A guest Volume Group with the same name as one in the list (for example, that of a guest installed from the same image as the node) matches the list just as the node's own does.

### Volume Groups created on the node by hand

A Volume Group created on the node outside the module, whose Logical Volumes are not mounted and not listed in `/etc/fstab` when bashible applies the configuration, is no longer activated at boot or when its devices appear. Its Logical Volumes stay inactive after a reboot (`lvs` shows no `a` in the fifth attribute character), and a file system on them listed in `/etc/fstab` without `nofail` that was added after bashible last applied the configuration stops the boot: systemd waits for the device, and when the wait times out, the node enters emergency mode.

Do one of the following before rebooting the node:

- Add the Volume Group to the list. Edit `/etc/lvm/lvm.conf` and add the name to `auto_activation_volume_list` in the `activation` section, for example `auto_activation_volume_list=["vg-system","@storage.deckhouse.io/cluster=<cluster UUID>","myvg"]`. The module keeps the entry.
- Hand the Volume Group over to the module with the tag `storage.deckhouse.io/enabled=true` (see ["How do I transfer control of an existing LVM Volume Group to the controller?"](#how-do-i-transfer-control-of-an-existing-lvm-volume-group-to-the-controller)). The module creates an [LVMVolumeGroup](./cr.html#lvmvolumegroup) for it, and the agent then adds this cluster's tag, which puts the Volume Group into the list; use it only for a Volume Group the module is meant to manage.

### A Volume Group of this cluster carries another cluster's tag

The agent neither activates nor retags a Volume Group tagged `storage.deckhouse.io/cluster=` with a UUID other than this cluster's, and logs `belongs to another cluster` for its LVMVolumeGroup. That happens when the cluster was installed anew over nodes whose disks were kept. If the Volume Group is really this cluster's, remove the old tag on the node, and the agent adds the current one:

```shell
vgchange --deltag storage.deckhouse.io/cluster=<old cluster UUID> <vg>
```

To bring up such a Volume Group now: `vgchange -ay <vg>`.

A guest's Volume Group that the node activated before the module was updated stays active until it is deactivated or the node reboots. To remove its mappings, see ["A nested cluster's Logical Volumes are still active on the hypervisor after the upgrade. What do I do with them?"](#a-nested-clusters-logical-volumes-are-still-active-on-the-hypervisor-after-the-upgrade-what-do-i-do-with-them).

## How do I disable the module?

Disabling the module removes its controller and agent, and nothing else. Volume Groups and Logical Volumes stay on the nodes with the data on them, and the module's resources ([BlockDevice](./cr.html#blockdevice), [LVMVolumeGroup](./cr.html#lvmvolumegroup), LVMVolumeGroupSet, LVMLogicalVolume, LVMLogicalVolumeSnapshot, BlockDeviceFilter) stay in the cluster; the module only removes their finalizers so that they can be deleted later.

The `sds-local-volume`, `sds-replicated-volume` and `sds-elastic` modules work on top of `sds-node-configurator`. Disable them first, following their documentation, and only then disable this module.

1. If the disks have to be freed, delete the module's LVM objects while the module is still running — after it is disabled, nobody removes them from the nodes:

   1. Delete the LVMVolumeGroupSet resources. While a set exists, the controller recreates every LVMVolumeGroup of it that is deleted:

      ```shell
      d8 k get lvmvolumegroupsets.storage.deckhouse.io
      d8 k delete lvmvolumegroupsets.storage.deckhouse.io <name>
      ```

   1. Delete the LVMVolumeGroup resources:

      ```shell
      d8 k get lvmvolumegroups.storage.deckhouse.io
      d8 k delete lvmvolumegroups.storage.deckhouse.io <name>
      ```

      The agent removes the Volume Group and its Physical Volumes from the node; for file-backed devices it also detaches the loop devices and removes the backing files. The deletion waits while the Volume Group has Logical Volumes or the resource has the `storage.deckhouse.io/deletion-protection` annotation, see [Why did the LVMVolumeGroup resource and Volume Group remain after deletion attempt?](#why-did-the-lvmvolumegroup-resource-and-volume-group-remain-after-deletion-attempt).

   1. Wait until the command returns `No resources found`:

      ```shell
      d8 k get lvmvolumegroups.storage.deckhouse.io
      ```

1. Disable the module:

   ```shell
   d8 k patch moduleconfig sds-node-configurator --type=merge -p '{"spec":{"enabled":false}}'
   ```

What remains after the module is disabled:

- BlockDevice resources. They are not deleted on disabling. While the module runs, a BlockDevice is deleted only after its device disappears from the node, or after its node is deleted or stops running the agent (see `missingBlockDeviceRetentionHours`); one deleted by hand for a device that is still there is created again.
- Volume Groups whose LVMVolumeGroup was not deleted before disabling. They keep working as plain LVM Volume Groups. If their LVMVolumeGroup resources are deleted while the module is disabled, the Volume Groups the module created are not imported again after the module is re-enabled, see [Why is a Volume Group with the module's tags not imported, and how do I adopt it?](#why-is-a-volume-group-with-the-modules-tags-not-imported-and-how-do-i-adopt-it).
- Volume Groups on file-backed devices are not activated after a node reboot: the agent that attached the loop devices is gone.
- The module's files under `/var/lib/deckhouse/sds`, and the loop device filter and the `activation/auto_activation_volume_list` setting in `/etc/lvm/lvm.conf` on the nodes. The list keeps limiting autoactivation to the Volume Groups in it and to those with this cluster's tag; remove the setting from `lvm.conf` to have the node autoactivate every Volume Group again (see ["Which Volume Groups does the node activate on its own?"](#which-volume-groups-does-the-node-activate-on-its-own)).
