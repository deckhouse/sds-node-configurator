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
| `BlockDeviceNotFound` | Some Physical Volumes were named, some were not. `status.nodes` was refreshed in that same pass, so `vgSize` and `vgFree` describe that discovery; only the entries for the unnamed devices are missing. For current thin-pool usage, also check [agent and pool readiness](#agent-ready). The Volume Group stays `Ready` and keeps receiving volumes. | Usually nothing: it clears within seconds, once the block-device discoverer registers the device. If it persists, find out why the device never becomes a `BlockDevice` — see below. |
| `NodeNotDescribed` | Not one Physical Volume could be named, so the agent declined to overwrite `status.nodes` at all. What the resource shows is an earlier pass's status, and its free space is as old as that pass. The LVMVolumeGroup leaves `Ready` on purpose, and the scheduler stops placing new volumes on it. | Find out why the node's devices produce no `BlockDevice` at all — see below — then check the agent's log on that node. |

A device never becomes a `BlockDevice`, and the condition stays until you act, when:

- it is smaller than the minimum size the controller accepts (see the [requirements](./resources.html#controller-requirements-for-devices));
- it is excluded by a [BlockDeviceFilter](./cr.html#blockdevicefilter);
- it is a virtual disk without a serial number (see ["How to configure serial numbers for virtual disks?"](#how-to-configure-serial-numbers-for-virtual-disks));
- it is a device kubelet has published to a pod as a block volume, a multipath map with no usable path, or a path of a multipath map (see ["Why are BlockDevice and LVMVolumeGroup resources not created in the cluster?"](#why-are-blockdevice-and-lvmvolumegroup-resources-not-created-in-the-cluster)).

The agent retries for a bounded number of discovery passes and then stops, logging that it has given up; the condition keeps reporting the state. Editing the `BlockDeviceFilter` to admit the device runs a discovery pass of its own, so the Volume Group recovers without an agent restart.

An LVMVolumeGroup that has never described its node stays in the `Pending` phase rather than `NotReady`, because the `AgentReady` condition is only ever set on a resource whose `status.nodes` names a node. Its aggregate `Ready` message carries the blocking reason, so `kubectl describe` shows the cause rather than a bare "waiting for the conditions AgentReady to be configured".

## Why did the LVMVolumeGroup resource and Volume Group remain after deletion attempt?

If `pvremove` fails, the agent retries it even after a restart. Check `VGConfigurationApplied` for the device and the reason deletion is waiting.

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

Roll back only when every resource in the list has been resolved. A volume with an empty `status.vgUUID` can stay in the list: check with `lvs` that its Logical Volume is on the node. The tags of the volumes that are served may stay.

#### Before rolling back to an agent that checks only the snapshot name

Stop automation and new requests. Finish snapshot creation and deletion, clones, restores and cleanup of rejected results **on the current agent**. An older agent can publish an unverified or rejected volume as `Created`. List unfinished requests, including those without a status (use `llv` instead of `llv,llvs` if the snapshot CRD is absent):

```shell
d8 k get llv,llvs -o json | jq -r '
  .items[] | select(.kind == "LVMLogicalVolumeSnapshot" or .spec.source != null)
  | select(.metadata.deletionTimestamp != null or .status.phase != "Created")
  | [.kind, .metadata.name, .metadata.uid, (.status.phase // "-"),
     (.status.actualVGNameOnTheNode // .spec.lvmVolumeGroupName // "-"),
     (if .kind == "LVMLogicalVolumeSnapshot" then
        (.spec.actualSnapshotNameOnTheNode | select(. != "")) // .metadata.name
      else .spec.actualLVNameOnTheNode end), (.status.reason // "")] | @tsv'
```

The fifth column shows the VG or, if unknown, the LVMVolumeGroup resource. On each relevant node run `lvs -a -o vg_name,vg_uuid,lv_name,lv_uuid,origin_uuid,lv_tags`. For `Failed` with `Unexpected origin_uuid`, verify that the rejected UUID in the reason is gone from the entire original VG. `Failed` persists after cleanup. Resolve failed requests on the current version to prevent a retry on rollback. Wait for all `storage.deckhouse.io/cloneUID` tags to disappear. If ownership, placement or cleanup is uncertain, stop and contact support.

**Risk of data loss:** the current agent holds deletion if the volume has the snapshot's name tag but a different UID. After rollback, the earlier agent checks `storage.deckhouse.io/enabled=true` and `storage.deckhouse.io/lvmLogicalVolumeSnapshotName` and ignores the UID. Once the module's finalizer is the only one left, it will delete the other snapshot's volume along with the resource.

Pause snapshot creation and deletion, including automation. While the current agent is running, list **all** deleting snapshots, even those waiting for another finalizer. The columns are resource name, UID, node, Volume Group, snapshot volume name, recorded LV UUID and reason:

```shell
d8 k get lvmlogicalvolumesnapshots -o json | jq -r '
  .items[] | select(.metadata.deletionTimestamp != null)
  | [.metadata.name, .metadata.uid, (.status.nodeName // "-"),
     (.status.actualVGNameOnTheNode // "-"),
     (if (.spec.actualSnapshotNameOnTheNode // "") == "" then .metadata.name else .spec.actualSnapshotNameOnTheNode end),
     (.status.lvUUID // "-"), (.status.reason // "")] | @tsv'
```

On the indicated node, run `lvs -o vg_name,vg_uuid,lv_name,lv_uuid,lv_tags <vg>/<lv>` using columns four and five. Compare the name and `storage.deckhouse.io/lvmLogicalVolumeSnapshotUID` tags with columns one and two and `lv_uuid` with column six. `status.actualLVNameOnTheNode` names the source volume. If placement or UUID is missing, [verify ownership](#verify-snapshot-ownership) before proceeding.

If the UID or `lv_uuid` differs, stop the rollback. Resolve other finalizers with their owners and [verify the snapshot volume](#verify-snapshot-ownership) on the current version. An older agent may ignore both identifiers. Resume only after every deletion has finished and you have verified that the volumes you need are intact.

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
- **The Logical Volume was renamed.** Verify its UUID and owner. Restore the name from `spec.actualLVNameOnTheNode` only after taking the volume out of service and confirming it is closed. Never rename an open LV or a working LVMLogicalVolume.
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

If a restored LVMLogicalVolumeSnapshot has no node in its status, the agent looks on the source LVMLogicalVolume's node and verifies the Volume Group UUID. If the source, its group or LVM is unavailable, the finalizer stays. Restore the source only in its original group: that is the only group the agent checks. If ownership is uncertain, [verify the snapshot tags](#verify-snapshot-ownership).

If LVM confirms that the volume is absent, the agent releases the resource. If the name is occupied and no node is recorded, the name tag must clearly identify another snapshot and the [checks for an occupied name](#verify-snapshot-ownership) must pass. The agent leaves the volume intact and records the node, Volume Group and Logical Volume in its log and a `ReleasedWithoutVolume` Warning Event. If the source was created again in another Volume Group, the snapshot volume may still be on its old disk:

```shell
d8 k -n default get events --field-selector reason=ReleasedWithoutVolume
```

<a id="verify-snapshot-ownership"></a>

### How do I verify snapshot ownership, including when no node is recorded?

Compare `status.lvUUID` with the snapshot volume's `lv_uuid`. The agent records this UUID once, independently of the Kubernetes UID, and checks that the API stored it before adding a missing UID tag or removing the volume. A different UUID blocks both operations across retries and restarts, even if the tags match. A `Pending` snapshot needs its own UID tag; a name alone does not establish ownership.

Before creating a snapshot, clone or restored volume, the agent saves the source LV UUID in `status.originUUID`. Until it verifies the new volume's `origin_uuid`, deletion of the source may wait. If the UUIDs differ, the request fails and the agent removes only the unpublished volume it created, selecting it by its own UUID and tags. If the origin is unknown, the agent waits. After `Created`, removing the source can legitimately clear `origin_uuid`.

If the source is being deleted, the agent checks for the result even when the pool has no space. Confirmed absence after the command finishes fails the request. If the verified clone still needs to grow, the agent records its UUID in `status.verifiedLVUUID` and releases the source. It can finish growing that same volume when space becomes available.

**Restoring resources without status.** The agent creates clones and restores with the temporary tag `storage.deckhouse.io/cloneUID` and removes it after `Created`. Before backing up resources, let operations finish and check that this tag has gone. With no `status.originUUID` and no `cloneUID`, the agent accepts a volume tagged with the LVMLogicalVolume name and logs this decision. It cannot verify a clone interrupted on an older agent. Check its data against the original before use.

If `cloneUID` names an earlier resource, the agent waits and preserves the volume. A snapshot retains its own UID tag permanently: restoring the object with a new UID cannot reclaim the old snapshot. Stop automation, save the original UIDs, UUIDs and tags, and restore the original control plane state if available. Otherwise, request a new clone or snapshot under a free name from a verified source. To recover the exact earlier data, contact support before changing anything. Do not remove or replace UID tags.

If `status.reason` mentions a missing UUID field in the CRD, finish updating the CRDs. The agent retries automatically. For a `Pending` snapshot with `status.lvUUID`, check all names in the group with `lvs -a -o vg_name,vg_uuid,vg_attr,lv_name,lv_uuid,origin_uuid <vg>`. If the volume has been renamed, the reason shows its current name. If the UUID is missing from the complete group identified by `status.vgUUID`, the request fails. Request a new snapshot; it will capture a later point in time.

**Before upgrading**, verify legacy `Created` snapshots with only a name tag. The agent cannot distinguish a replacement carrying the same name tag before the first UUID record, including after a restore that lost the status. Older agents do not check `lvUUID` on rollback.

Read `status.reason` and the `Ready` condition. For a snapshot with no recorded node, check the original source LVMLogicalVolume and its LVMVolumeGroup. A recorded `status.sourceRef.uid` must match the source UID. If the original placement is unknown, stop and contact support. On the verified node compare the Volume Group UUID with `status.vgUUID`:

```shell
d8 k get lvmlogicalvolumesnapshot <name> -o yaml
d8 k get lvmvolumegroup <group> -o yaml
lvs -o vg_name,vg_uuid,lv_name,lv_uuid,lv_attr,lv_tags,origin,origin_uuid <vg>/<lv>
```

Automatic removal requires `storage.deckhouse.io/enabled=true`, one `storage.deckhouse.io/lvmLogicalVolumeSnapshotName` matching the resource name, one `storage.deckhouse.io/lvmLogicalVolumeSnapshotUID` matching the current UID and the recorded LV UUID. Only a `Created` snapshot with recorded placement can migrate a missing UID tag. Never change tags to claim a volume. The agent checks absence again after removal.

#### How do I preserve a conflicting snapshot volume and finish deletion?

If creation failed because another volume already occupied the name, **leave that volume in place**. The agent can release the snapshot without `lvremove` and emits `ReleasedWithoutVolume`. The snapshot must have no `status.lvUUID` and must not be `Created`. The occupying volume must carry neither this snapshot's name tag nor its UID tag. The agent waits for outstanding LVM commands and checks all volumes in the complete group against the VG UUID recorded by the snapshot or its original source.

The agent records the known `status.vgUUID` when placing the request, even before a snapshot volume exists. A replacement group with the same name and a different UUID cannot stand in for the recorded group. Restore access to the original group.

**Older failed request without UUIDs.** Keep the source LLV in place. After an upgrade, the agent can record the VG UUID when it changes an old `Pending` request to `Failed` because the name is taken. If both `status.vgUUID` and `status.lvUUID` are still empty for a `Failed` request, the agent checks the current group when the source cannot confirm the UUID. This includes a missing `status.sourceRef`, a deleted or recreated source, a source without a VG UUID and a source in another group or on another node.

Run `d8 k get lvg -o yaml`. For this check, exactly one LVMVolumeGroup must match the recorded node and `spec.actualVGNameOnTheNode`, and its `status.vgUUID` must match LVM. If the source reports a different UUID for the same group on this node, deletion waits even if the source was recreated. Check the disks and restore consistent placement. API read errors also block release.

If no group matches, restore the original group's resource from its verified configuration. If several match, have the storage administrator resolve the duplicate definitions after checking their disks and users. Wait for discovery to publish the UUID. Never delete a working group to clear the conflict. If the original placement is uncertain, contact support. Check the old disks too: the release warning means the agent could only check the current group.

**A renamed volume still has a tag.** While another LV occupies the expected name, the agent checks **every** LV in the group for either this snapshot's name or its UID. A match holds deletion and the message in `Ready=False` (`Deleting`) names the LV. An unresolved creation attempt in `Pending` also holds deletion. Run `lvs -a -o vg_name,vg_uuid,vg_attr,lv_name,lv_uuid,lv_attr,lv_tags <vg>`.

Renaming the archive again will keep its tags. If the expected name belongs to a working LLV, leave it alone. For a `Failed` request without `status.lvUUID`, use the following procedure only for an independently identified, retired archive with **no UID tag**:

1. Stop automation and wait for LVM commands to finish. Verify the archive's origin from the owner's records, save its UUIDs and tags, and verify a backup. Confirm with the owner that no LLV, snapshot, mount or process uses it and that it is closed. If uncertain, stop and contact support.
1. Only if the archive has exactly the two tags shown below, remove its obsolete name tag. Substitute the verified identifiers; `<name>` is the LLVS resource name and `<archive>` is the renamed LV. Never remove a UID tag.

   ```shell
   lvchange --deltag 'storage.deckhouse.io/lvmLogicalVolumeSnapshotName=<name>' \
     -S 'vg_uuid="<vg-uuid>" && lv_name="<archive>" && lv_uuid="<lv-uuid>" && lv_tags=["storage.deckhouse.io/enabled=true" && "storage.deckhouse.io/lvmLogicalVolumeSnapshotName=<name>"]' <vg>
   lvs -a -o vg_uuid,lv_name,lv_uuid,lv_tags <vg>
   ```

1. Verify both LVs still have their original UUIDs, only the obsolete tag is gone, and no other LV carries the snapshot's name or UID. With the group confirmed, wait for `ReleasedWithoutVolume` and `NotFound` from `d8 k get llvs <name>`. Keep the archive in the owner's inventory. If any check fails, stop.

**The unused snapshot volume itself occupies the expected name.** Only in this case consider renaming it:

Deckhouse policy `deny-deckhouse-finalizers.deckhouse.io` forbids manual removal of the module finalizer, including by administrators. If the agent is holding a deletion because the name is occupied, it can release the resource once the old name is absent from the original group.

1. Confirm with the owner that this is an unused snapshot volume to keep and that the deleting resource can go. Save the original name, `lv_uuid` and tags. Check `d8 k get llv,llvs -o yaml`, mounts, device users and the sixth character of `lv_attr` (`o` means open). **Never rename an open LV, a working LVMLogicalVolume, a source volume or a volume another resource still needs.** Resolve other finalizers with their owners. If in doubt, stop.
1. Stop automation that could reuse the name, wait for outstanding LVM commands to finish and choose a free, unreferenced name in the same group. Recheck the UUID immediately before renaming. On the verified node run:

   ```shell
   lvrename <vg> <lv> <unused-name>
   lvs -o vg_name,lv_name,lv_uuid,lv_tags <vg>/<unused-name>
   ```

1. Verify the same UUID and tags and wait for `d8 k get llvs <name>` to return `NotFound`. The renamed volume remains on disk and occupies space. Record its new name and arrange its management with the owner. If the group or source cannot be verified, [diagnose the missing placement](#deleting-volumes-on-a-lost-node).

<a id="verify-llv-deletion"></a>

### Why is deletion of an LVMLogicalVolume waiting for a different LV UUID?

The `Ready` condition shows the expected and observed UUIDs. A clone can have a `status.verifiedLVUUID` even before it reaches `Created`. If the UUID differs or LVM returns no UUID, the agent holds deletion even when the name and tags match.

1. Stop automation that could reuse the name. On the original node, check the group UUID against the LVMVolumeGroup and any recorded `status.vgUUID`. Search **all names** in that group for `status.verifiedLVUUID`:

   ```shell
   d8 k get llv <name> -o yaml
   d8 k get lvg <group> -o yaml
   lvs -a -o vg_name,vg_uuid,vg_attr,lv_name,lv_uuid,lv_attr,lv_tags,origin_uuid <vg>
   ```

1. **Stop** if the group is incomplete, a UUID cannot be read, the expected UUID still exists, or ownership is uncertain. Restore access or contact support. Never change tags or remove the finalizer to force deletion.
1. Only if the verified UUID is absent and the owner confirms the replacement can be moved, check `d8 k get llv,llvs -o yaml`, mounts, device users and dependencies. Never rename an open LV (`o` in position six of `lv_attr`), a source or a volume in use. Wait for LVM commands to finish. Record the replacement's name, UUID and tags, recheck its UUID and move it to an unused name in the same group:

   ```shell
   lvrename <vg> <lv> <unused-name>
   lvs -o lv_name,lv_uuid,lv_tags <vg>/<unused-name>
   ```

1. Verify the replacement's UUID and tags are unchanged. The agent retries automatically and releases its finalizer once it confirms the old name is free. Check `d8 k get llv <name>` for `NotFound`. The renamed volume remains on disk; give its new name to the owner.

### What if an LVMLogicalVolume has lost its group?

If the LVMVolumeGroup exists but the agent has no record of the Logical Volume, it reads LVM on the node. If the whole Volume Group is absent, its disk may be disconnected. Restore access to the disk first.

When neither the LVMVolumeGroup nor the Volume Group on the node exists, the agent first looks for signs of a disconnected disk: multipath maps with no usable path, and BlockDevices of the node that still name this Volume Group in `status.actualVGNameOnTheNode`. While there are any, the resource stays. Connect the disk again or, if it will not come back, delete the BlockDevices named in the condition; the agent deletes them itself after `missingBlockDeviceRetentionHours` (24 hours by default).

With no such signs, the agent releases the resource without having removed the Logical Volume, and records it as a Warning Event with the reason `ReleasedWithoutVolumeGroup`: the node, the Volume Group, the Logical Volume and its size, and, if `volumeCleanup` was set, that the cleanup was not performed. The same text is written to the agent's log, which matters later, since Events are kept for a short time:

```shell
d8 k -n default get events --field-selector reason=ReleasedWithoutVolumeGroup
```

If such a disk comes back, see [A disk came back with a Volume Group whose resources were deleted](#a-disk-came-back-with-a-volume-group-whose-resources-were-deleted-what-do-i-do-with-it).

For an LVMLogicalVolume, a tag proving another owner lets the agent release the resource while preserving the volume, unless the [verified LV UUID differs](#verify-llv-deletion). If the owner of a legacy volume cannot be confirmed, check `Ready` and the original placement with the owner. Never rename a working volume or change tags to force deletion. For permanent loss see [deletion on a lost node or group](#deleting-volumes-on-a-lost-node).

## What does the D8SdsNodeConfiguratorLVMLogicalVolumeDeletionHeld alert mean?

An [LVMLogicalVolume](./cr.html#lvmlogicalvolume) has been in `Terminating` for more than 30 minutes. A PersistentVolume, a disk replacement or a node drain may be waiting for it. One alert covers all such volumes of an LVMVolumeGroup with the same reason:

- `Unconfirmed`: the agent cannot confirm that the Logical Volume is gone. Reconnect missing disks. For permanent loss, [check dependent snapshots and the conditions for release](#deleting-volumes-on-a-lost-node) before deleting the LVMVolumeGroup.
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

For a missing node the controller releases a snapshot only using its own recorded pair `status.nodeName` / `status.actualVGNameOnTheNode`, which must identify exactly one LVMVolumeGroup. The controller does not infer placement from the source volume, which may have moved or been deleted. With incomplete or ambiguous placement, including a missing LVMVolumeGroup, the snapshot keeps its finalizer and is counted in `sds_node_configurator_missing_node_resources_held` with reason `PlacementUnknown`; after 30 minutes, `D8SdsNodeConfiguratorResourcesOfMissingNodeStuck` fires. With a recorded node, the reason is reported only when that node is confirmed absent. With no recorded node, the metric has an empty `node` label: the node may still be in the cluster, and neither its absence nor a grace period can be established.

Previously reported `sds_node_configurator_missing_node_resources_held` series stay published while the controller waits for the next pass's API reads. If confirmation of snapshot absence fails, the LVMVolumeGroup remains counted with `VolumesLeft`. The controller publishes the new counts before deleting stale series; a slow confirmation read does not temporarily clear an existing signal or restart its 30-minute alert wait.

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

1. If a resource stays in `Terminating`, check `D8SdsNodeConfiguratorResourcesOfMissingNodeStuck` and [the conditions for release](#deleting-volumes-on-a-lost-node).

Controller release does not clean up disks. If the node returns, verify ownership before reusing its storage. The event says `nothing was cleaned up on the node`.

The agent tags an LVMLogicalVolume, including a clone or a volume restored from a snapshot, with `storage.deckhouse.io/lvmLogicalVolumeName=<name>`. Earlier versions could leave volumes untagged. A Volume Group tag (`vg_tags`) applies to the whole group. Neither the presence nor the absence of an LV tag (`lv_tags`) proves that a volume can be removed. Compare the node, Volume Group and volume name with the placement saved before deletion and with the resources that exist now.

The `AgentFinalizerReleased` Event does not give that address: its message names the node, the time and the removed finalizer, and it refers to the Kubernetes resource, whose name need not be the name of the volume, and does not name the Volume Group on the node. Save the placement while the resource still exists:

- LVMLogicalVolume: the node and the Volume Group on the node in `status.nodeName` and `status.actualVGNameOnTheNode`, which the agent writes, and the name of the volume on the node in `spec.actualLVNameOnTheNode`. This is enough even when the LVMVolumeGroup is already deleted. For an LVMLogicalVolume whose status has no such fields yet, save `spec.lvmVolumeGroupName` and, of that LVMVolumeGroup, its node and the name of its Volume Group on the node (`spec.local.nodeName`, `spec.actualVGNameOnTheNode`).
- LVMLogicalVolumeSnapshot: `status.nodeName`, `status.actualVGNameOnTheNode` and the name of its volume on the node, `spec.actualSnapshotNameOnTheNode`, or `metadata.name` when that field is empty; and, to compare the tags of its volume, its `metadata.name` and `metadata.uid`.
- LVMVolumeGroup: `spec.local.nodeName` and `spec.actualVGNameOnTheNode`.

For an LVMLogicalVolume, compare the `storage.deckhouse.io/lvmLogicalVolumeName` tag with `metadata.name` and check the volume type, pool and placement. For an LVMLogicalVolumeSnapshot, [verify the name and UID](#verify-snapshot-ownership). Remove a volume manually only if its resource reached `Created`, ownership is confirmed and the data is no longer needed.

The LVMLogicalVolume tag contains the resource name. If the name was reused after the finalizer was removed, also check the creation history and LVM volume UUID. Keep the volume if in doubt.

Once the resource is deleted, the Events tell the node, the time and the name of the resource, but not the volume.

If the server is later added to a cluster again, its disks still carry the Volume Groups and the data. Wipe them before reusing the disks, or let the agent import the Volume Group as described in [How do I transfer control of an existing LVM Volume Group to the controller?](#how-do-i-transfer-control-of-an-existing-lvm-volume-group-to-the-controller).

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

Existing volumes and snapshots remain on disk. A resource created again, for example from a backup, is checked like a new one.

While the webhook is unavailable, requests are let through.

### Which thin pool should I specify when restoring a snapshot?

Set `spec.thin.poolName` of the new LVMLogicalVolume to the snapshot's pool. Check the name in the LVMLogicalVolumeSnapshot status:

```shell
d8 k get llvs %llvs-name% -o jsonpath='{.status.actualThinPoolNameOnTheNode}'
```

If the snapshot's pool is known and differs from the requested pool, the validating webhook rejects creation and names both pools, even if both are in `spec.thinPools`. For PVC restores, choose a StorageClass that selects the snapshot's pool in its LVMVolumeGroup.

For older snapshots the field can be empty until the agent sees the snapshot volume. The webhook then uses the original volume's pool if it can determine it. Otherwise the agent checks the snapshot volume in LVM. If it finds a mismatch, it creates no volume, sets the LVMLogicalVolume to `Failed` and names both pools in `status.reason`. The pool name is immutable. Submit a new LVMLogicalVolume with the correct pool and verify that the pool is in `spec.thinPools`.

An older version may have restored a volume in a different pool from the one requested. On reconciliation the agent reports `Failed` and does not extend that volume. Its data remains on disk. Deleting the resource can still delete the tagged volume and its data.

The [D8SdsNodeConfiguratorThinPoolOutsideSpecHasVolumes](#what-does-the-d8sdsnodeconfiguratorthinpooloutsidespechasvolumes-alert-mean) alert reports volumes that got into such a thin pool.

## What does the D8SdsNodeConfiguratorThinPoolOutsideSpecHasVolumes alert mean?

A thin pool that is on the node but not in `spec.thinPools` of its [LVMVolumeGroup](./cr.html#lvmvolumegroup) holds volumes or snapshots of the module. This happens in two cases:

- the thin pool was removed from `spec.thinPools` while it still held volumes;
- the thin pool was created on the node by hand, or came with a Volume Group the module took over, and was never added to `spec.thinPools`. Volumes may have got there through a LocalStorageClass that names the thin pool. New volumes in such a thin pool are [rejected](#what-is-rejected-in-a-thin-pool-that-is-not-in-the-lvmvolumegroup-spec), but those created by an earlier version or while the module's webhook was unavailable stay there.

The module does not manage such a pool and does not extend it. If the pool runs out of data or metadata space, writes to its volumes fail.

To list the volumes, use the `sds_node_configurator_thin_pool_outside_spec_volume` metric: it has one series for each volume. A snapshot is counted in the thin pool from its `status.actualThinPoolNameOnTheNode`. A snapshot whose source volume has been deleted is not in the metric while this field is empty. For a restored volume the metric uses the snapshot's recorded pool when available and falls back to the volume's `spec.thin.poolName`. For older restores these names can differ. Check `lvs -o pool_lv <vg>/<lv>` on the node before acting on the alert.

New volumes in the pool, clones and restored volumes included, are [rejected](#what-is-rejected-in-a-thin-pool-that-is-not-in-the-lvmvolumegroup-spec). The next version of the module will also reject new snapshots of the volumes in it: their VolumeSnapshots, and the backups that rely on them, will stop being created.

To keep the thin pool, add it to `spec.thinPools` with a size not less than `status.thinPools[].actualSize`. To get rid of it, follow [How do I remove a thin pool?](#how-do-i-remove-a-thin-pool).

> **Warning.** Do not delete the volumes before deciding whether the thin pool is needed. The agent removes a thin pool that was in `spec.thinPools` before as soon as its last volume is deleted.

## How does allocationLimit of a thin pool work, and can I change it?

`allocationLimit` in `spec.thinPools[]` of an [LVMVolumeGroup](./cr.html#lvmvolumegroup) limits overprovisioning of the thin pool. A thin volume takes space in the pool only as data is written to it, so the total size of the volumes may exceed the size of the pool. The agent allows that up to the pool size multiplied by `allocationLimit` and reports what is left in `status.thinPools[].availableSpace`:

```text
availableSpace = actualSize × allocationLimit − allocatedSize
```

For an `OnDemand` pool with `potentialSize` set, substitute `potentialSize` for `actualSize` in this formula. The agent checks new requests against the exact capacity it calculated. The published estimate can lag behind.

`allocatedSize` is the total counted against the pool allocation budget. Any successfully measured active write-protected thin volume counts by its occupied size, rounded up, whether or not it is a snapshot; all other volumes count by declared size. See [snapshot accounting](#read-only-snapshots). `availableSpace` is therefore not the physical free space of the pool: how much of the pool is actually taken by data is shown by `usedSize`.

The default is `150%`: the calculated allocation budget is 1.5 times the pool data size. At `100%` that budget equals the pool data size. This does not prevent physical pool exhaustion: snapshots count by their occupied size at capture, and subsequent copy-on-write growth when the source is overwritten is not tracked by the budget. See [snapshot accounting](#read-only-snapshots). The limit counts data space only. The pool metadata can run out regardless of it, so monitor the thin pool with the `sds_node_configurator_lvm_thin_pool_used_percent` and `sds_node_configurator_lvm_thin_pool_metadata_used_percent` metrics. If the pool runs out of space, writes to its volumes fail and data may be lost.

When a request exceeds the allocation budget calculated by the agent:

- a new thin LVMLogicalVolume, or an expansion of an existing one, gets the `Failed` phase with `not enough space` in the reason, and the agent retries it;
- an LVMLogicalVolumeSnapshot is checked against a fresh measurement of its source's occupied size, rounded up, and the allocation budget and the metadata of its pool. Metadata `CriticalNotExtendable`, or short and not extendable, make it `Failed`; any other cause of this check — space short in the allocation budget of the pool, metadata the agent extends, a source or pool not measured yet — leaves it `Pending`, and the agent of its node retries it with no time limit. See [snapshot admission](#thin-pool-metadata);
- the scheduler extender does not place a new volume on a node whose thin pool lacks the space.

The agent checks a new volume, an expansion and a snapshot against what LVM reports at that moment rather than against `availableSpace`, which only the periodic Volume Group scan refreshes, and handles the requests to one thin pool one at a time. Volumes, expansions of volumes sized in percent and snapshots requested at the same time therefore cannot exceed the limit together.

The value can be changed at any time, for both a new and an existing thin pool. The agent applies it on its next pass, and `status.thinPools[].allocationLimit` and `availableSpace` show the result:

```shell
d8 k get lvg %lvg-name% -o jsonpath='{range .status.thinPools[*]}{.name}{"\t"}{.allocationLimit}{"\t"}{.allocatedSize}{"\t"}{.availableSpace}{"\n"}{end}'
```

Lowering the limit below what is already allocated deletes nothing: the existing volumes and snapshots stay as they are and keep working, `availableSpace` becomes negative, and new volumes, expansions and snapshots in the pool are refused until volumes are deleted or the limit is raised again.

A thin LVMLogicalVolume whose `size` is set in percent takes that share of the pool size multiplied by `allocationLimit`. Raising the limit therefore makes the agent extend such a volume if `availableSpace` allows it; lowering the limit does not shrink it.

The limit applies to the volumes of `sds-local-volume`. For the LINSTOR-managed LVMThin pools of `sds-replicated-volume`, LINSTOR controls overprovisioning.

## Why do the Volume Group space alerts not fire for some LVMVolumeGroups?

`D8SdsNodeConfiguratorLVMVolumeGroupSpaceLow` and `D8SdsNodeConfiguratorLVMVolumeGroupSpaceCritical` skip an LVMVolumeGroup with the `storage.deckhouse.io/dedicated-volume-group: "true"` annotation. A module that allocates the whole Volume Group by design sets it: sds-elastic, for example, gives each OSD one thick volume of `100%FREE`. A full Volume Group of such a group is the intended state, not a lack of space. The thin pool alerts still apply to it.

The agent publishes `sds_node_configurator_lvg_dedicated` with the value `1` for every such group. Do not set the annotation on a group that holds ordinary volumes: its free space would then run out without an alert.

## What happens when one thin pool of an LVMVolumeGroup cannot be created?

When `lvcreate` fails for a reason other than insufficient free extents, the LVMVolumeGroup stays `Ready`, and its other thin pools keep receiving volumes. The `VGConfigurationApplied` condition is `False` with the reason `ThinPoolCreationFailed` (the Volume Group was being created) or `ThinPoolReconcileFailed` (a thin pool of an existing Volume Group could not be created, extended or removed), and its message names the thin pools that failed and the `lvcreate` error. A thin pool that was not created is absent from `status.thinPools`, and `status.thinPoolReady` shows how many of the declared thin pools exist. Volumes that ask for that thin pool are not scheduled to the node. The agent retries on every reconcile, so the thin pool appears once its cause is fixed, for example once there is enough free space in the Volume Group.

A capacity shortfall alone keeps `VGConfigurationApplied=True`: when the pool's data do not fit, or LVM reports insufficient free extents for the pool with the metadata and the spare it sizes by itself, the pool is not created and the condition message names it. Give the Volume Group more room or request a smaller pool. A pool whose data fit is created even when the metadata its `allocationLimit` requires do not: its metadata grow as far as the Volume Group has room, and what they lack is reported as a metadata deficit of the pool. Right after a metadata step for the occupancy or for a snapshot in the Volume Group, until the agent reads the group again, a pool is not created either, and the condition message reads `thin pool <name> is not created yet: its creation waits until the free space of the Volume Group is read again after a command that changed it`; a later reconcile creates it.

If the group is short of space, the agent retries creation of missing pools at increasing intervals. It also retries if it cannot read the result of creation. An increase in `status.vgFree` triggers another attempt to create or grow pools below their target. Check `status.thinPools[].message` for a growth shortfall. For `size: 100%`, check the agent log for an LVM refusal: that pool takes the remaining space and has no fixed target.

While discovery waits for the first pool status rows, `Ready=False` with reason `WaitingForThinPoolStatus` does not generate a Warning event. Other errors during the wait still do.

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

A change of the template made right after the controller has created a resource of the set, or recreated a deleted one, may briefly put the set into the `NotCreated` phase, with `Ready=False` and `unable to read the LVMVolumeGroup <name> before bringing it to the template: … not found` in `status.reason`, although the resource exists: the controller does not see the resource it has just created yet. Nothing needs to be done: the controller retries on its own, brings the resource to the template once it sees it, and the set returns to the `Created` phase.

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
- **Capacity for scheduling**: `status.thinPools[].potentialSize` includes only growth the filesystem can fund above its reserve. The agent sets aside metadata and spare space first, covers existing allocations next and distributes the remainder in proportion to the space each pool lacks to reach `sizeLimit`. An active, measured read-only snapshot counts by rounded-up usage in both planning and admission. An unmeasured or writable volume counts in full. Percentage volume sizes still refer to the current pool size.
- **Status updates**: the agent keeps `potentialSize` until the calculated capacity drops below it or reaches at least 1 GiB above it. The agent rounds new values down to a multiple of 64 MiB and always reports at least `actualSize`. It calculates `availableSpace` from the published value. At the upper threshold, `availableSpace` can jump even after a snapshot: the status now includes capacity previously left out.
- **After a restart**: until the first calculation, the agent can reuse the last `potentialSize` for the same Volume Group UUID and pool name and recalculates `availableSpace` using current allocations. During this time the agent checks new requests against `actualSize`. Once the calculation succeeds it uses the exact capacity for admission.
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

The controller accepts the following reasons on a `False` condition without taking an otherwise healthy Volume Group out of `Ready`. Most belong to `VGConfigurationApplied`; `BlockDeviceNotFound` belongs to `VGReady` and is also explained in the [device-discovery answer](#why-does-an-lvmvolumegroup-report-blockdevicenotfound-or-nodenotdescribed). Other conditions, including `AgentReady`, must still allow readiness:

<!-- non-blocking-volume-group-reasons -->
| Reason | Meaning | What to do |
|---|---|---|
| `Updating` | The agent is applying the requested configuration. | Wait for the reconcile; check the agent log if it persists. |
| `ValidationFailed` | An entry is malformed (a directory outside the base path, a size below 1Gi), or a thin pool is requested larger than all the devices of the group. Until the entry is fixed, a new group is not created. In an existing group, a malformed entry stays unapplied while the rest of the configuration is applied; a thin pool larger than all the devices stops all of the group's changes: no devices are added and no thin pools grown or created. | Fix the entry. |
| `FileDeviceNotApplied` | The node could not bring an entry up. | Free space in `directory`, or check the agent log for the exact command that failed. |
| `FileDeviceGrowFailed` | Raising an entry's `size` did not go through. Every step of the growth sequence fails towards the smaller size, so the Volume Group is still the size it was. | Free space in `directory`; the round is retried. |
| `FileDeviceGrowthLimitReached` | The thin pool of an `OnDemand` entry is above the growth threshold and its backing file is at `sizeLimit`. | Raise `sizeLimit`, or free volumes. |
| `FileDeviceGrowthBlocked` | The thin pool of an `OnDemand` entry needs to grow and its backing file cannot: no room above the reserve, a growth step failed, or the metadata is half full and cannot grow. | Free space in `directory`, or check the agent log; treat the metadata case as urgent. |
| `AliasResolutionFailed` | The agent cannot canonicalize the PV paths LVM reported and so cannot tell whether a loop device is already in the Volume Group. New file devices will not join until it clears. | Check the agent's `nsenter` binary and the `/dev/disk/by-id` links on the node. |
| `FileDeviceDrift` | An entry backing a live Physical Volume was removed from the spec. | Restore the entry, or remove the Physical Volume by hand. |
| `CacheStale` | The node has a Volume Group the agent's LVM cache does not know about yet, so the reconcile has nothing to work from. Clears itself. | Nothing; it resolves on the next scan. |
| `ThinPoolAddressLimit` | The requested pool size exceeds the addressable maximum of its fixed chunk. | Create a new pool and move volumes; retrying the same growth cannot raise the boundary. |
| `BlockDeviceNotFound` | Some Physical Volumes have no BlockDevice resource; this reason belongs to `VGReady`. | Follow the [device-discovery answer](#why-does-an-lvmvolumegroup-report-blockdevicenotfound-or-nodenotdescribed). |

One further reason, `VGCheckFailed`, is **not** in this list: it means the agent cannot read the node's Volume Groups at all, and an LVMVolumeGroup whose storage the agent has lost sight of is taken out of service on purpose. Check that the module's `lvm` (`/var/lib/deckhouse/sds/bin/lvm`) and `nsenter` work inside the agent pod.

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

If the filesystem containing `directory` did not mount, the directory may look empty. Once `status.vgUUID` is recorded, the agent waits for that Volume Group. It does not create replacement files, a new group or empty pools, or adopt a group with the same name and a different UUID.

1. Check `d8 k describe lvg <name>` for the node, expected UUID and file paths. On that node, use `findmnt -T <directory>` to verify the mounted filesystem. If a different group has the same name, stop and contact support before changing either group.
1. Mount the original filesystem at the original path and verify that the backing files are there. The agent reattaches the files on its next attempt. After a short outage, the wait is usually less than a minute. By default, the retry interval doubles from 5 seconds up to 5 minutes.
1. To request an earlier retry for this group, run `d8 k label lvg <name> storage.deckhouse.io/update-trigger=true` once. The agent removes the label when it starts checking the group.
1. Wait for `Ready=True` and verify the original `status.vgUUID` and the volumes. A volume can stay `Created` while its group is missing.

**What if an older agent already recorded the replacement UUID?** The upgraded agent keeps the recorded UUID, even when the original file returns. Stop consumers and provisioning. Save the resource manifests with status and preserve **both** sets of files: new volumes may have been written to the replacement. Do not delete the LVMVolumeGroup or clear `status.vgUUID`.

With support, compare the pre-incident UUIDs in the volumes and snapshots with `vg_uuid`, `lv_uuid`, tags and the actual backing files on the node. Resolve any writes to the replacement separately. Once only the verified original group is visible, a cluster administrator can restore its UUID directly in the LVMVolumeGroup **status subresource**. Use a JSON Patch that tests the object's UID, resource version and current replacement UUID before replacing `/status/vgUUID` with the verified original value in the same request. Check the rediscovered devices, pools and data before resuming I/O. If the original cannot be identified, keep both copies and leave the group unavailable.

**If the files are permanently lost**, stop consumers and automatic recreation of resources, including by an LVMVolumeGroupSet. Account for all volumes and snapshots and verify your backups. Deleting the group can erase any remaining files. For a placed snapshot on a live node, [contact support before proceeding](#deleting-volumes-on-a-lost-node): removing the group cannot release the snapshot.

1. Delete the obsolete LVMVolumeGroup and wait for it to disappear. Remaining LVMLogicalVolume resources alone do not block this when the group and files are gone.
1. Delete the old volumes through their owner (for example, their PVCs). Wait for the LVMLogicalVolumes to disappear **before reusing the group name**. With the node and group name recorded, the agent can release them after a successful scan finds no group or signs of a disconnected disk. This skips `volumeCleanup`.
1. Verify the mount, create the LVMVolumeGroup again from its spec, recreate the volumes and restore data from backup. The new group has a new UUID.

### Deletion

When an LVMVolumeGroup with file-backed devices is deleted, the agent detaches the loop devices and removes the backing files.

<a id="agent-ready"></a>

## What does `AgentReady=False` mean on an LVMVolumeGroup?

On a quiet node the agent normally scans LVM about every 30 seconds; a slow scan or discovery delays the next one. Setting `THROTTLER_INTERVAL` to several minutes can make measurements expire between passes. A scan still running after ten command deadlines also makes the agent unready.

For `LVMLogicalVolume.status.usedSize`, an absent field means no measurement has been published; zero means measured empty. The agent rounds up using the volume size read from LVM, which can differ from `status.actualSize`. With the default API rate of five requests per second, the first writes for N volumes can take about N/5 seconds.

Pool usage no longer has a 1% change threshold. When measurements stop, `sds_node_configurator_lvg_thin_pool_used_size_bytes` retains the last published value. If the agent cannot list groups or calculate a pool status for metadata extension, it logs the error and increments `sds_node_configurator_thin_pool_pass_publisher_errors_total{publisher="metadata_extender"}`. The metadata budget metrics keep their last values; this error alone does not affect readiness.

`AgentReady` says whether the node's agent has completed initial discovery, including snapshot presence checks, and is publishing current measurements. `False` means that the published pool figures and thin-volume occupied sizes must not be treated as current: the agent may have just started, measurement publication may have stopped, or an LVM scan may be stuck. It does not turn old figures into zeros.

With `AgentReady=True`, figures for a measured pool are normally no more than about 5 minutes old, counted from the start of the full LVM scan of the node the pass that published them follows, including the propagation of pod readiness to the LVMVolumeGroup; the delay can be longer while the controller cannot update the LVMVolumeGroup. Check `status.thinPools[].ready` as well: an [unmeasured pool](#unreadable-thin-pool) has no current measurements even when the agent is ready. After a restart, readiness waits for discovery and a subsequent successful publication of figures from an LVM scan that started after discovery completed; the agent scans LVM once more right after the first discovery for that. The occupied sizes of thin volumes (`status.usedSize` of an LVMLogicalVolume) are written from the same measurements by a writer of their own, which the pass hands its measurement to and does not wait for, so that the number of volumes and a slow API server do not hold readiness: with many thin volumes or snapshots they can lag behind the pool figures. A write of `status.usedSize` that the API server refuses leaves the previous value in place, and one it does not answer may or may not have been applied, while `AgentReady` stays `True`, even for a single volume: the agent runs a new pass to try again, due 10 seconds after the end of the pass the failed write came from, or at once when the failure is reported after that moment; that is the time of an attempt, not of a successful write.

The agent's measurement pass writes the figures of a pool in `status.thinPools`, from the usage LVM reports for the pool in the LVM scans of the node and, after a command of the agent on a thin pool, in the read of its Volume Group; such a read can bring newer figures, and their age for `AgentReady` still counts from the start of the full scan the pass follows. A pass is requested when a full LVM scan of the node completes, when discovery runs, when `allocationLimit` changes and when snapshot admission asks the agent to extend the metadata of a pool for a snapshot; several requests can be served by one pass. The first request can start a pass at once. After a successful pass, the next request caused by an event waits until `THROTTLER_INTERVAL` (3 seconds by default) has passed since the end of that pass. After a failed pass, the retry is due 10 seconds after its end; if that moment comes earlier, the attempt can start sooner than `THROTTLER_INTERVAL` after the previous pass ended. A pool that LVM creates appears in the status with the first write of its group by a pass after the scan that finds it, and a removed pool leaves it with the first such write once the agent sees the Volume Group without it, unless its row is [retained because it is still requested in spec](#unreadable-thin-pool); while the agent does not find the Volume Group itself, every row of the group stays, that of a pool removed from spec among them. A write that fails leaves the rows as they were until a later pass writes the group, and no row of a group is written while the agent finds two Volume Groups of its name on the node. LVM reports the usage as a percentage with two decimals; the agent takes an upper bound, in whole chunks or whole 4 KiB blocks of metadata, of every occupancy LVM prints as that percentage, so a figure is never below the occupancy and above it by no more than 0.02% of the size (up to 0.42% of `metadataSize` for metadata above 16192 MiB). The bound itself does not always print as that percentage: LVM prints 2184 of 9984 chunks as 21.88% and 2185 as 21.89%, and the bound of 21.88% is 2185. `usedSize` and `metadataUsedSize` are published rounded up to a cell: 0.1% of `actualSize`, at least 64 MiB, for `usedSize`, and 0.1% of `metadataSize`, at least 128 KiB, for `metadataUsedSize`, never more than the size itself. The status is written when a figure moves into another cell or another field of the pool changes, not on every pass that measures a few bytes more. The occupancy metrics of the agent carry the occupancy without cells — the byte series that upper bound, the percentage series the percentage LVM prints — and the `metadataVerdict` of a measured pool, snapshot admission and the extension of the metadata are judged on it without cells as well. A reader of the status alone — the agent after a restart, before it measures the pool, and the controller — takes the `metadataVerdict` the agent published and does not judge the cells again: an `Unknown` or empty verdict stays one. The cells do count for the 90% threshold of `D8SdsNodeConfiguratorAgentUnavailableWithPoolsAtRisk`, which reads the occupancy from the status: the alert can fire while the metadata are below 90% by up to one cell plus the margin of the upper bound above (0.02% of `metadataSize`, up to 0.42% for metadata above 16192 MiB). With 4 GiB of metadata, 942618 of 1048576 blocks occupied, 89.895%, which LVM prints as 89.90%, are published at 90%, though they are 0.105% below it and the cell is 0.1%. A cell of 128 KiB is 6.25% of 2 MiB of metadata, the smallest LVM creates, and 3.1% of 4 MiB.

Look in the agent log on the affected node for `agent readiness condition:` and its explanation. The agent logs changes to the readiness failure reason, with rate limiting. A pod's failed HTTP readiness-probe event reports the response code; it does not carry the explanation from the response body.

## Which LVM does the agent run?

The agent sets `log/prefix`, `log/command_names` and `log/indent` to LVM defaults so that local logging settings in `lvm.conf` do not affect how it reads command output.

The agent runs the `lvm` that the module puts on the node in `/var/lib/deckhouse/sds/bin`, a statically linked build of LVM2, on every node, whether or not the node has LVM of its own; the node's `lvm` is not used. The version the agent runs is in the `sds_node_configurator_lvm_info` metric of the agent, with value `1` and the labels `node` and `version` (the word `lvm version` prints on its `LVM version:` line, for example `2.03.42(2)`), and in the agent's log when it starts (`the agent runs LVM version <version>`). Until the agent has read the version, the metric has no series for the node; a failed read is logged and retried every 30 seconds.

The module's `lvm` started under the name `lvm` hands over to the node's `/usr/sbin/lvm` whenever the node has one, unless the environment variable `LVM_DID_EXEC` is set; the agent sets it for every `lvm` command. To run the module's `lvm` by hand on the node as the agent runs it, set the variable as well:

```bash
sudo env LVM_DID_EXEC=1 /var/lib/deckhouse/sds/bin/lvm version
```

Without the variable, `/var/lib/deckhouse/sds/bin/lvm` runs the node's `/usr/sbin/lvm` on a node that has one.

<a id="unreadable-thin-pool"></a>

## Why does a thin pool have `ready=false` and a measurement message?

The agent did not measure the pool: LVM reports the pool suspended or needing a check, its data or metadata volume suspended, the pool partial because a physical volume of its Volume Group is missing, or a usage that cannot be interpreted. A device stays suspended after an LVM command on it was interrupted, until it is resumed. A thin pool whose own device is not active, with only its thin volumes active, is also not measured while one of those volumes is suspended: LVM reports a suspended pool and a volume suspended alone the same way in this state. Such a state remains after an interrupted LVM operation until the suspended device is resumed (`dmsetup resume`). The kernel does not change a pool that needs a check until it is repaired. A thin volume suspended alone in an active pool leaves only that volume without a measurement.

The pool's `message` explains why it is not measured, and `metadataVerdict` is `Unknown` unless the agent published `CriticalNotExtendable` for the pool: that verdict stays until a measurement judges the pool again. Do not treat the pool's published figures as current or as measured zeros: while the pool has no measurement, `usedSize` and `metadataUsedSize` keep the values published before, byte for byte, rather than dropping to 0. A removed thin volume does not leave its pool unmeasured. It has no measurement once the agent sees it removed: the agent removed it itself, or a later read of LVM by the agent, a scan or the read of the Volume Group after a command of the agent on one of its thin pools, no longer lists it. A thin volume removed by other means keeps its last measurement until such a read. When a node has at least one pool that LVM lists in one of the states above, which the agent therefore does not measure, for 5 minutes in a row, the `D8SdsNodeConfiguratorThinPoolsUnreadable` alert fires for that node; the `sds_node_configurator_thin_pools_unreadable` metric counts such pools of the node. An inactive pool, a failed pool and a pool missing from the node are not counted.

Restoring the metadata of a Volume Group (`vgcfgrestore --force`) while a thin pool in it is active can leave the kernel with a larger pool, or larger pool metadata, than LVM records; the data occupancy (`usedSize`) or the metadata occupancy (`metadataUsedSize`) can then be published lower than it is, with `ready=true`, until the pool is deactivated. LVM warns about this when restoring. The agent notices only some of these cases, and only for small metadata or a pool of few chunks: it marks the pool not measured when the percentage LVM prints is clearly inconsistent with the recorded size of the data or of the metadata; a percentage that is only slightly off is not detected. A pool that is not marked is not shown to have the data or metadata size LVM records.

If discovery no longer finds the Volume Group, all its published pool entries receive `ready=false`, an explanation in `message` and `metadataVerdict: Unknown`, unless they were `CriticalNotExtendable`, which stays, keeping their last published figures. The group keeps `VGReady=False` with reason `ScanFailed`; after the group returns, the usual measurement pass recomputes the pool status. If the group is present with the same UUID but a previously published pool still requested in `spec.thinPools` is missing from the node, its row in `status.thinPools` is also kept with `ready=false`, an explanation in `message`, `metadataVerdict: Unknown` or a `CriticalNotExtendable` published before, and its last published figures. The group stays in `ScanFailed`, and the agent does not recreate the pool automatically, including on timed retries for other pools. To create it again, remove it from `spec.thinPools`, wait until its status row disappears, then add it back.

A pool LVM lists with no active device is inactive; it has no current measurement, but inactivity alone does not set `ready=false`.

Check the agent log and the state LVM reports for the pool and its volumes (`lvs -a -o +lv_attr`). The agent runs LVM with options of its own, and the LVM of the node may not show the pool without them: add `--devicesfile ""` on a node with an LVM devices file, and for a file-backed Volume Group override the filter of the host as shown in "Inspecting a file-backed Volume Group on the node" above. Bring back the missing physical volume of a partial pool. Resume a device left suspended by an interrupted LVM command once no LVM command runs on the Volume Group; repair a pool that needs a check by deactivating it and its volumes and running `lvconvert --repair` with `global/thin_repair_executable` set to `/var/lib/deckhouse/sds/bin/thin_repair`, installed by the module.

### Can I still use a group with an unready pool?

The scheduler extender excludes a pool with `ready=false` from new Pod and replica placement, even if the group is `Ready` and `availableSpace` is sufficient. Thick volumes can still use the group. Check `message` for `Pool measurement unavailable: …` or `Thin pool has failed: …`.

The agent retries volume creation in `Pending` and expansion in the current phase. `status.reason` reads `thin pool <name> is not ready: <message>; waiting`. Deletion does not wait for readiness.

The allocation budget counts only volumes in this pool and Volume Group. If another group on the same node has a pool of the same name, or this pool has measured read-only volumes, `allocatedSize` can fall and `availableSpace` rise on upgrade without adding storage. The scheduler may then accept more requests.

### Where can a Pod use a replicated PVC cloned from a PVC or restored from a VolumeSnapshot?

`sds-common-scheduler-extender` looks for a ready replica snapshot or a diskful `UpToDate` replica of the source volume that is not being deleted, in a pool allowed by `ReplicatedStoragePool`.

| `volumeAccess` | Placement of a new PVC |
|---|---|
| `Local` | The Pod must run on a node with source data. The extender checks space in a pool holding that data. |
| `PreferablyLocal` | Prefer a node with source data. On other nodes the usual PVC checks apply. |
| `EventuallyLocal` | The same preference applies. On a node with source data the extender checks space in a pool holding it. |
| `Any` | The usual PVC checks apply regardless of the source. |

Except with `Any`, the Pod waits if the source cannot be resolved, for example if snapshot content is not bound yet. Look for `source data of PVC <namespace>/<name> is not resolved yet: <error>` in Pod events. `no ready source data` means no suitable replica is ready. The scheduler retries automatically. For a source in another namespace, events omit the cause and location of its data; check the extender log for the warning.

<a id="thin-pool-metadata"></a>

## How are thin-pool metadata sized, extended and reported?

Before upgrading, check `status.vgFree` even if you have no plans to grow the pool. Automatic extension of existing pools at 50% metadata occupancy consumes free space in the group and may briefly suspend pool I/O. For `size: 100%`, add capacity before reaching the threshold if the group has no free space. Allow for both the metadata and the repair spare (`pmspare`).

Thin-pool metadata map logical-volume chunks to the pool's data. The allocation requirement is 64 bytes for every chunk the pool may promise at its `allocationLimit` — LVM's own estimate for one mapped chunk — plus 32 bytes for every data chunk in the pool. The 32 bytes are a reserve rather than the size of a particular structure: they cover what does not depend on how much the pool promises — reference counts of chunks shared between snapshots and the maps of free space — and the part of the metadata the kernel keeps for itself and counts as occupied: a tenth of the metadata themselves, at most 16 MiB, so it grows with the metadata up to that cap. In our measurements (LVM 2.03.16, Linux 6.1, chunks of 64 to 512 KiB, up to eight snapshots overwritten at random) the requirement was more than four times what the volumes and snapshots added to the metadata. The reserve is deliberate: once the metadata run out, writes to the volumes of the pool fail wherever they need a new chunk or go to a chunk shared with a snapshot, and a pool that takes the whole Volume Group has no room to extend them. If existing volumes already exceed that budget, their allocation total is used instead of the lower configured limit. The agent rounds the result up, keeps at least 2 MiB and caps an actual metadata allocation at LVM's 16192 MiB limit. The uncapped requirement is still used to report a deficit. New pools therefore often need more metadata than LVM gives a pool by default: right after creating a pool, the agent extends its metadata towards the requirement, as far as the Volume Group has room; see [how the chunk of a thin pool is chosen](#thin-pool-chunk).

The agent extends the metadata of a pool of `spec.thinPools` that it measures, active and ready once the metadata are at least 50% occupied, whether or not they cover the allocation requirement. This threshold and the 80% of the verdict below compare the upper bound of the occupancy the agent takes from the percentage LVM prints, so metadata just below a threshold can count as reaching it. Below 50% it does not extend them, not even below the requirement — that shortfall is reported instead, with `reason="below_threshold"`, or with `reason="lvm_limit"` when the requirement is out of reach of whole extents below the LVM limit (see the table below) — unless a snapshot needs more metadata than are free: then the snapshot waits in `Pending` while the agent extends the metadata of its pool by at least what it needs, and it fails only when the metadata cannot be extended (see `CriticalNotExtendable` below) and the measurement shows them short of the least the snapshot needs; while the measurement cannot tell, it waits. A pool outside `spec.thinPools` is not extended at all. A step takes the metadata to twice their size and at least the requirement, never past the LVM limit. Once per measurement pass the agent divides the free space of the Volume Group among the pools whose step is due: the shares level the occupancy of their metadata, a snapshot's need counted in — the most occupied pools take room first, until their occupancy evens out with the next ones — so a pool gets as much as brings it to the common level, not more because it is more occupied; each pool gets no more than the step to its target and no more than the LVM limit leaves, rounded down to whole extents, and what is left goes one extent at a time, the most occupied first, to the pools that got no share. A pool may thus get less than its whole step; the next pass divides the room it finds again. Each pool takes its share in one `lvextend`, and the agent checks the size read back against that share. A metadata step of any pool makes LVM grow the metadata spare (`pmspare`), which it keeps beside the metadata for repairs, to the largest metadata of the thin pools of the group, or create it at that size; every step the agent sizes counts that growth. With room for the step but not for that growth, LVM takes the step and leaves the spare as it was, and the message of the pool says so until the spare covers the largest metadata of the group, or until the agent restarts: it keeps that message in memory. A step LVM refuses for want of free space is not a failure of the command: it sets no `metadataExtensionFailedAt`, and the next pass divides the room again. When growing a pool of any size — a percentage, `100%`, or an absolute size below, equal to or above the Volume Group size — the agent extends its metadata first: to what the allocation limit requires at the new data size and, when they are at least 50% occupied, to the target of their step above, whole: the growth takes that size or keeps its own. Only then does the data grow, and a pool with `size: 100%` takes all the space that is left. Less group space remains for data, so the pool may remain below the requested size and report the shortfall in `message`. When the Volume Group has no room for the metadata step and its spare, the pool keeps its size, data included, and reports the shortfall in `message`. LVM can also take a step and still print that it lacks free space, for the metadata spare for example, and the agent counts that as a refusal too: after such a metadata step the data do not grow on that attempt, although the metadata have grown, and after such a growth of its data a pool of an absolute size reports that LVM found no room for its growth until the agent sees it at the requested size. A pool of an absolute size, which grows its data only fully, also needs room for its new data after the metadata step: without it, it does not extend its metadata either — metadata never shrink, and a step for data that do not come would stay — and keeps its size, metadata included, reporting the shortfall in `message`. The only pool of the group whose size reaches the whole group is not such a pool: it takes all that is left. When the command extending the metadata exits without an error but the metadata are still below the target, the data do not grow: the pool keeps its data size and shows the shortfall in `message`, the LVMVolumeGroup stays applied, and the step is retried on a later attempt. A pool that is not measured, active and ready yet does not grow at all, neither its metadata nor its data, whether or not its metadata need a step: the growth waits for a later attempt; the pool shows why in `ready`, `metadataVerdict` and `message`, and the LVMVolumeGroup stays applied. In an LVMVolumeGroup with several thin pools, the pools share the free space in the order of `spec.thinPools`: each, in its turn, first extends its metadata to what its target needs and then grows its data — a pool of a percentage size fully or as far as the space left allows, a pool of an absolute size only fully, keeping its size otherwise, metadata included — and the next pool gets what is left. A pool that does not fit keeps its size and reports the shortfall in `message`; the pools after it may still grow. A pool requested larger than all the devices of the group fails validation (`ValidationFailed`); one requested within the devices but larger than the Volume Group, which LVM makes smaller than them by the metadata of its physical volumes, is created on the whole group when it is the only pool of the group; next to other pools it is created by its size or, when that does not fit, not created yet. No pool, growing or being created, takes the space the agent holds for the metadata of the other pools of the group: the steps their occupancy or a snapshot asks for now, those queued and not run yet, and the growth of the metadata spare under them. Only `lvcreate` itself may take from it, for the metadata and the spare it sizes by itself, which are not known before it runs; a step of another pool that then finds no room is refused by LVM and divided again on the next pass. Once that extension succeeds and the next measurement of the pool shows it, the agent reconciles the LVMVolumeGroup again, so a pool that waited for that space takes what is left of it without waiting for another change of the group. A pool not created yet takes its place in the same order: when the space left is not enough for its data, or LVM finds no room for the pool with the metadata and the spare it sizes by itself, it is not created, and the message of the `VGConfigurationApplied` condition names it and, when the agent sees the shortage before calling LVM, the space its data need. A pool that is created takes, before the next pool, the metadata its allocation limit requires at the chunk LVM chose, as far as the space left allows with the growth of the metadata spare to the largest metadata of the group; what does not fit is a metadata deficit of the pool, not a pool left uncreated. The only pool of the group whose size reaches the whole group is created leaving room for that step, takes it, and then takes the rest of the group with `lvextend -l 100%VG`; when the free space of the group has no room for that step, the pool is created on all of its free space instead, and what its metadata lack is a metadata deficit of the pool. A shortfall of any pool, including a refusal of LVM itself for lack of free extents, does not make the LVMVolumeGroup `NotReady`; once the Volume Group has more space, the pools grow and pending new pools are created, in the same order. A partial creation of a new Volume Group also schedules a retry, without requiring another discovery or spec change. A previously published pool missing from the same Volume Group is protected from automatic recreation as described [above](#unreadable-thin-pool).

A metadata step for the occupancy or for a snapshot leaves the agent not knowing the free space of the Volume Group until it reads the group again after the command, usually within seconds; the metadata steps of pool growth and of pool creation do not. Meanwhile no metadata verdict is judged on that free space (a pool at least 80% occupied is `Unknown`, or keeps a `CriticalNotExtendable` published before), no room is divided, no thin pool of the group grows or is created — the pool's `message` reads `… its growth waits until the free space of the Volume Group is read again after a command that changed it`, the condition of a pool not created yet `thin pool <name> is not created yet: its creation waits until …` — and snapshot admission waits for a snapshot that needs more metadata than are free, unless the metadata cannot be extended, and for one whose pool, at least 80% occupied, has no verdict. The window holds no other snapshot: one in a pool less than 80% occupied whose free metadata are enough for it is judged as at any other time, and a pool that keeps a published `CriticalNotExtendable` refuses it, as at any other time, unless the fresh `lvs` that measures the pool for admission still runs from an earlier call or does not answer within its deadline: then the snapshot waits in `Pending`, as at any other time. The deficit series of a pool and the message of its row keep `vg_free` meanwhile when that was their cause. While an LVM scan the agent gave up on holds `vgs` (`D8SdsNodeConfiguratorLVMScanAbandoned`), a group changed by such a step cannot be read again, and nothing in it is extended or created until the scan is released: no step runs, whatever the occupancy.

After reading back a successful metadata extension, the agent records a `Normal` event with reason `ThinPoolMetadataExtended` on the `LVMVolumeGroup`, both for a metadata step of the occupancy or of a snapshot and for the metadata step of pool growth or of pool creation. The message names the thin pool and Volume Group and gives metadata sizes before and after in bytes; the final size is read back from LVM and may exceed the requested target. The Events of cluster-scoped resources are in the `default` namespace. Inspect the event with:

```shell
d8 k describe lvg <name>
d8 k -n default get events --field-selector involvedObject.kind=LVMVolumeGroup,involvedObject.name=<name>,reason=ThinPoolMetadataExtended
```

Read `status.thinPools[].metadataSize`, `metadataUsedSize`, `metadataVerdict` and `message` together with `status.vgFree`:

- `Normal` means that the conditions for `CriticalNotExtendable` are absent; it does not promise that every snapshot will fit.
- `CriticalNotExtendable` means metadata are at least 80% occupied **and** cannot be extended by one extent: the Volume Group has no room for an extent of the metadata together with the growth of the metadata spare to the largest metadata of its thin pools, the metadata are less than an extent below the LVM limit, or a command extending the metadata failed and no extension has succeeded since. Snapshot admission refuses this verdict. A failed command is one that ran and returned a positive exit code for another reason than a lack of free space in the Volume Group, after which the metadata are not read back at the size of the step; LVM refusing the step for want of free space is no failure, since the next measurement divides the room again. An attempt that did not run to an exit, because it was killed by a signal or passed its deadline, for example, has an unknown outcome and neither sets nor clears the failure unless the metadata are read back at the size of the step, confirming success. The pool keeps the failure in `metadataExtensionFailedAt`, the time of the first failed command since the last successful extension, so it outlasts a restart of the agent. A successful extension clears the failure, and so does a pass that measured the metadata occupancy on an LVM scan started at least a second after the time `metadataExtensionFailedAt` records, which keeps whole seconds, so surely after the failure, and finds the metadata less than 50% occupied and not below the allocation requirement; a pass that did not measure the pool neither sets nor clears the failure. While a pool with the failure is below 50% occupied and its metadata are below the requirement, a snapshot that needs more metadata than are free is refused for good, rather than waiting for an extension, when the measurement tells so — while the least the snapshot can need still fits in the most that can be free, it waits in `Pending` — until a measurement finds the metadata no longer below the requirement: an extension that succeeds brings them there, and so does a lower requirement with the metadata as they are — `allocationLimit` lowered, or volumes deleted that had allocated more than it allows. When the Volume Group is recreated under the same name, the agent clears `metadataExtensionFailedAt` and the verdict of every pool in the same update that records the new `status.vgUUID`. The agent keeps a published `CriticalNotExtendable` while it cannot judge the pool again — the pool cannot be measured, or is measured at least 80% occupied before the Volume Group is read again after a metadata step for the occupancy or for a snapshot — until a measurement judges it; readers of the status, the controller among them, take the published verdict.
- `Unknown` means the agent could not judge the verdict: the occupancy could not be measured, or the pool, at least 80% occupied, was measured before the Volume Group was read again after a metadata step for the occupancy or for a snapshot. A `metadataUsedSize` shown with it is the last one measured, not the current one. An absent verdict means that the agent does not publish one. An absent `metadataUsedSize` is not a measured zero.

The scheduler extender excludes pools with `metadataVerdict: CriticalNotExtendable` when placing new volumes or replicas; Pods can still use existing volumes. Look for the reason in the Pod's `FailedScheduling` event when the Pod requires space on its node, or in the extender log when replicas are placed independently.

An extension that does not reach its size leaves the reason in the pool `message`: the error of the command, the metadata read back below the size of the step, or a metadata spare left below the largest metadata of the group (`Thin pool <name> metadata spare is <n> bytes, below the largest thin pool metadata in the Volume Group, <m> bytes; insufficient free space in the Volume Group`). The message of an extension made for the occupancy or for a snapshot goes when a later pass, which measured the pool, finds the metadata at the size of the step or needing no extension, with the metadata spare covering the largest metadata of the group. The message of the metadata step of a growth or of a creation stays as long as the reconcile wants its target: it goes when a pass, which measured the pool, finds the metadata at that target with the metadata spare covering the largest metadata of the group, or when the reconcile no longer wants the target, because the pool is at the target of its data or its target and `allocationLimit` ask for no metadata step. A message of such a step that brought the metadata to the size of the step and left the spare short does not go with the target, the spare being the group's: it goes as the message of an extension for the occupancy does, once the spare covers the largest metadata of the group. Either goes when the pool has left `spec.thinPools`. Both go when the Volume Group is recreated with a new UUID. The running agent holds both, so they also go with its restart, which `metadataExtensionFailedAt` outlasts.

A metadata deficit is a different signal: the current metadata are below the allocation requirement, and no step that covers them is coming. The `sds_node_configurator_thin_pool_metadata_deficit_bytes` metric names the cause in its `reason` label, and so does the message of a pool the agent finds on the node; a pool missing from the node is described below the table. The deficit is no alert of its own: `D8SdsNodeConfiguratorThinPoolMetadataFreeSpace` reads the occupancy (see below), and `D8SdsNodeConfiguratorThinPoolMetadataLVMSizeLimit` the requirement. Right after a metadata step for the occupancy or for a snapshot in the Volume Group, until the agent reads the group again, a pool keeps `vg_free` when that was its cause:

| Cause | Alert | What to do |
|---|---|---|
| The requirement is out of reach of whole extents below LVM's metadata limit of 16192 MiB (`reason="lvm_limit"`), whatever the room of the Volume Group and the occupancy of the metadata, below 50% too: beyond the limit, or within it but not reachable by whole extents of the group | `D8SdsNodeConfiguratorThinPoolMetadataLVMSizeLimit` when the requirement (`sds_node_configurator_thin_pool_metadata_required_bytes`) is beyond the limit | Extra group space cannot cover metadata beyond that limit. The requirement follows the larger of what `allocationLimit` lets the volumes and snapshots of the pool allocate and what they have already allocated. If the limit is the larger, lower `allocationLimit` as far as `100%`, checking whether the requirement fits at that limit. If the allocated total is the larger, lowering the limit does not reduce the requirement: delete volumes and snapshots the pool no longer needs or move volumes to another pool. The requirement may stay beyond the limit even at `100%` with what the pool has already allocated, and a pool large for its chunk may be so with no volumes at all, as at `100%` it needs 96 bytes of metadata per chunk. Then no `allocationLimit` and no group space brings it within the limit: move volumes to other thin pools, delete volumes the pool no longer needs, and place new volumes in pools whose metadata covers them. Once the metadata cannot be extended further, the message of a pool the agent finds on the node says so. |
| The metadata are less than 50% occupied (`reason="below_threshold"`): no step is due, and the requirement is within reach of whole extents below the LVM limit (otherwise the cause is `lvm_limit`) | None | Nothing has to be done, and no device has to be added for it: the agent extends the metadata once they are at least 50% occupied, or for a snapshot that needs more of them than are free, and growing the pool takes them to the requirement at its new size. A pool the agent does not measure gets no such cause: its occupancy is not known. |
| Insufficient Volume Group space for the step that is due or, for a pool the agent does not measure, for a step whose need is not known (`reason="vg_free"`) | None of its own; `D8SdsNodeConfiguratorThinPoolMetadataFreeSpace` fires when the metadata then stay at least 50% occupied for 10 minutes | Add a device to the LVMVolumeGroup or grow its LUN; the agent extends the metadata once the room is there. Deleting volumes and snapshots lowers the required metadata only when the volumes and snapshots of the pool have allocated more than `allocationLimit` allows: the requirement follows the larger of the two. |

The minimum `allocationLimit` is `100%`. Lowering it reduces the metadata requirement only while the configured allocation budget exceeds existing allocations. At `100%`, even an empty pool requires 96 bytes per data chunk (64 + 32), more than LVM's default sizing of about 64 bytes per chunk, except for small pools (about 1.3 GiB at a 64 KiB chunk) where LVM's 2 MiB minimum metadata size already covers it. A pool created before the upgrade with default metadata still below this minimum requirement shows a `below_threshold` deficit while its metadata are less than 50% occupied; lowering the limit or deleting volumes cannot remove that deficit. If the requirement of such a pool is out of reach of whole extents below the LVM limit, the deficit is `lvm_limit` instead, at any occupancy (see the table above). The agent extends such metadata once they are 50% occupied, so a pool occupying the whole Volume Group needs group space for it then (a new PV or a larger LUN); growing the pool also takes its metadata to the requirement at the new size. Small pools may already have enough metadata because of LVM's 2 MiB minimum and rounding to physical extents; compare the actual `metadataSize` with the requirement for the pool's size, chunk and allocations.

`D8SdsNodeConfiguratorThinPoolMetadataFreeSpace` and `D8SdsNodeConfiguratorThinPoolMetadataLVMSizeLimit` are early warnings (`severity_level` 8): neither tells whether the pool still takes writes. `D8SdsNodeConfiguratorThinPoolMetadataFreeSpace` fires when the metadata of a pool stay at least 50% occupied for 10 minutes. From 50% the agent extends them by a step, never past the LVM limit, which brings the occupancy down, so occupancy that stays this high means the steps did not come, fell short or reached the LVM limit; the alert reads the occupancy, not the outcome of a command, and fires with the requirement covered too. Its causes, and where to check each, are in its description: the step does not fit the free space of the Volume Group (compare `status.vgFree` with an extent and with the growth of the metadata and of the metadata spare); a command extending the metadata failed (`metadataExtensionFailedAt` and the `message` of the pool); the metadata reached the LVM limit (`metadataSize` against 16192 MiB); the agent does not measure the pool (`ready` and `message`); the pool is outside `spec.thinPools`; an LVM scan the agent gave up on keeps the Volume Group from being read again after a metadata step for the occupancy or for a snapshot. The deficit series is no sign of the lack of room or of the LVM limit there. `D8SdsNodeConfiguratorThinPoolMetadataLVMSizeLimit` fires on the requirement. The write-stop alerts below catch three states of a pool the agent reads: the pool read-only without `needs_check`, which the kernel sets when its metadata runs out and which a pool whose device-mapper table sets `read_only` also reports with its metadata not full, its metadata marked for a check (`needs_check`), and the pool LVM reports failed (`fail`: the kernel failed it, or the kernel status of the pool cannot be read). For a pool missing from the node, `D8SdsNodeConfiguratorThinPoolMetadataLVMSizeLimit`, like the verdict of `D8SdsNodeConfiguratorThinPoolMetadataCritical` below, is worked out from its row in `status.thinPools`, so such a pool may keep it; the occupancy series go with the pool, so `D8SdsNodeConfiguratorThinPoolMetadataFreeSpace` resolves 10 minutes after the last report:

- a pool still in `spec.thinPools` that is gone from the Volume Group of the same UUID keeps its row with its last published sizes, and its `message` reads `Unable to find ThinPool <name>`;
- when the agent does not find the Volume Group itself, every row of the group keeps its last published sizes, and its `message` reads `Unable to find VG <name> …`;
- a pool removed from `spec.thinPools` loses its row once the agent sees the Volume Group and does not find the pool in it, and its series go with the next pass of the agent; while the agent does not find the Volume Group, the row stays as in the previous case.

While the row of a missing pool stays, its message does not explain the requirement, and its figures are not current: find out why the pool or the Volume Group is missing, as described [above](#unreadable-thin-pool).

The alerts below follow the metadata as it fills up, from the most distant to the most urgent:

| State | Alert (`severity_level`) | What to do |
|---|---|---|
| Metadata at least 50% occupied for 10 minutes (`sds_node_configurator_lvm_thin_pool_metadata_used_percent`) | `D8SdsNodeConfiguratorThinPoolMetadataFreeSpace` (8) | Find the cause among those its description lists, each with where to check it, and remove it: give the Volume Group room, remove the cause of a failed `lvextend`, bring back a pool the agent cannot measure, or delete snapshots and volumes the pool no longer needs. |
| Metadata at least 80% occupied that cannot be extended by one extent (`sds_node_configurator_thin_pool_metadata_verdict_critical`, the `metadataVerdict: CriticalNotExtendable` the agent publishes) | `D8SdsNodeConfiguratorThinPoolMetadataCritical` (3) | Give the Volume Group room so the agent extends the metadata, or delete snapshots and volumes the pool no longer needs. When `metadataExtensionFailedAt` of the pool is set, the command extending the metadata fails: find the `lvextend` error in the agent log (`sds_node_configurator_thin_pool_metadata_extensions_total{result="command_error"}` counts the attempts whose command reported an error, a refusal for want of free space and a warning of LVM that the metadata spare has no room to grow included) and remove its cause; the agent retries on every measurement pass. After a restart of the agent, the pool `message` names that failure only while the agent measures the pool and the metadata have room to grow. A new snapshot in a pool the agent measures fails meanwhile once an admission pass that measured the source reaches the verdict; while the pool is reported with `ready=false` or the source is not measured yet, the snapshot waits in `Pending` instead. A pool the agent cannot measure keeps a `CriticalNotExtendable` published for it, and a new snapshot in it fails as well, unless the LVMVolumeGroup reports the pool with `ready=false`, as a pool the agent does not measure, or the agent does not find the pool on the node: then the snapshot waits in `Pending` for the pool. Whatever the verdict, the snapshot also waits in `Pending`, with `Waiting for pool measurement` in `status.reason`, while the fresh `lvs` that measures the pool for admission still runs from an earlier call or does not answer within its deadline. |
| Metadata at least 90% occupied (`sds_node_configurator_lvm_thin_pool_metadata_used_percent`) | `D8SdsNodeConfiguratorThinPoolMetadataUsage90` (2) | The same. |
| Metadata at least 95% occupied | `D8SdsNodeConfiguratorThinPoolMetadataUsage95` (1) | Act now: this is the last moment when deleting snapshots or volumes still frees metadata. |
| The pool is read-only without `needs_check` (`sds_node_configurator_thin_pool_write_stopped{cause="out_of_metadata_space"}`): the kernel puts a pool in this mode when its metadata runs out, but a pool whose device-mapper table sets `read_only` is in the same mode with its metadata not full | `D8SdsNodeConfiguratorThinPoolOutOfMetadataSpace` (1) | Deleting no longer helps: the kernel rejects every message to the pool, deletion of thin volumes and snapshots included. When the metadata is full, grow it — give the Volume Group room so the agent extends it, or run `lvextend --poolmetadatasize` — and the pool returns to writes; growing the metadata does not return a pool set `read_only` by its table to writes. |
| Metadata needs a repair (`cause="needs_check"`) or the kernel has failed the pool (`cause="fail"`, also when the kernel status of the pool cannot be read: LVM reports both the same way) | `D8SdsNodeConfiguratorThinPoolNeedsRepair` (1) | Neither growing the metadata nor deleting volumes helps. With `fail`, `dmsetup status --target thin-pool` on the node tells the two cases apart by the kernel status of the device of the pool: `<volume_group>-<thin_pool>-tpool`, or `<volume_group>-<thin_pool>` itself when no thin volume of the pool is active, with each `-` inside a name doubled. With the kernel status `Fail`, bring back the device of the Volume Group that went missing or returns errors, then deactivate and reactivate the group (`vgchange -an`, `vgchange -ay`), which may return the pool to service; it deactivates every volume of the group. With `needs_check`, with `fail` and the kernel status `Error`, or if reactivation did not help, repair the pool: `lvconvert --repair <volume_group>/<thin_pool>`, with the pool and all its volumes deactivated, which means downtime for every volume in the pool; the module installs `thin_repair` at `/var/lib/deckhouse/sds/bin/thin_repair`. When running the node's LVM manually, set `global/thin_repair_executable` to that path; the agent's LVM already uses it. The LVMVolumeGroup reports a failed pool with `ready=false`, and until it is ready again a volume of the pool waits to be created in `Pending`, and a volume waits to be extended in the phase it had, with the message of the pool in `status.reason`. |

The occupancy series `sds_node_configurator_lvm_thin_pool_used_bytes`, `sds_node_configurator_lvm_thin_pool_used_percent`, `sds_node_configurator_lvm_thin_pool_metadata_used_percent`, `sds_node_configurator_lvm_logical_volume_used_bytes` and `sds_node_configurator_lvm_logical_volume_used_percent` come from the same measurement pass as the pool figures. The percentages are the ones LVM prints, of a thin volume of its size rounded up to whole chunks of the pool; the bytes are the upper bound the agent takes from them, of a volume no more than its size. A pool that the pass does not measure, an inactive pool and a failed pool keep the values of their last measurement, and so do those of their volumes that LVM still lists in the pool: a pool near full that turns unmeasured stays near full in the series. A volume that LVM no longer lists loses its series, and a pool loses all of them once it is gone from LVM, or its Volume Group or LVMVolumeGroup is. The agent holds the last values in memory. After a restart, a pool it cannot measure takes the series of the pool from its LVMVolumeGroup status, which keeps `usedSize` and `metadataUsedSize` of the last measurement it recorded, rounded up to their [cells](#agent-ready), until the agent measures the pool; its volumes have no series until then, and a pool whose status has no `metadataUsedSize` has none either. The percentage series are then these sizes as shares of `actualSize` and of `metadataSize`, the latter taken at no more than 16192 MiB, rounded up to hundredths, at most 100%. While `actualSize` and `metadataSize` are the ones of the measurement the status recorded, the percentage series are not lower than the percentages LVM printed of that measurement, except for the data of a pool whose `actualSize` is not a whole number of its chunks: LVM prints the share of the whole chunks, which the kernel addresses, and the series, a share of all of `actualSize`, can then be lower. For a pool of 132 MiB in chunks of 64 MiB with one chunk occupied, LVM prints 50.00% before the restart, and the series is 48.49% after it. The agent publishes `actualSize` and `metadataSize` from its reads of LVM, whether it measures the pool or not. The restored series does not tell the present occupancy, which stays unknown until the agent measures the pool.

The six alerts of the last table read the last value the agent reported within the last 10 minutes. The window covers the scrapes a restart of the agent misses, so the missed scrapes neither resolve the alerts nor start their `for` anew, and an alert resolves on the next evaluation once the agent reports the pool out of its state, with the first report after the restart as well. When the agent stops reporting a pool — the pool or its LVMVolumeGroup is deleted, the agent is gone — its alerts resolve 10 minutes after the last report. The verdict of `D8SdsNodeConfiguratorThinPoolMetadataCritical` for a pool missing from the node is the one its row in `status.thinPools` keeps for as long as the row stays, as described above for the requirement. A pool that the agent does not measure, is inactive or has failed is still reported, each series by its own rule: `D8SdsNodeConfiguratorThinPoolMetadataFreeSpace`, `D8SdsNodeConfiguratorThinPoolMetadataUsage90` and `D8SdsNodeConfiguratorThinPoolMetadataUsage95` stay on the occupancy of its last measurement, and a pool the agent does not measure, unless it is inactive or LVM reports it failed, raises `D8SdsNodeConfiguratorThinPoolsUnreadable` next to them; its `metadataVerdict` keeps a `CriticalNotExtendable` published for it, and the series of the verdict follows the status, so `D8SdsNodeConfiguratorThinPoolMetadataCritical` stays as well. With any other verdict, `Unknown`, the pool has no series of the verdict, and the alert resolves 10 minutes after the last report. The write stops of a pool that the agent does not measure or that is inactive are not reported, so `D8SdsNodeConfiguratorThinPoolOutOfMetadataSpace` and `D8SdsNodeConfiguratorThinPoolNeedsRepair` resolve 10 minutes after the last report, except for a pool that needs a check: `D8SdsNodeConfiguratorThinPoolNeedsRepair` fires for it with `cause="needs_check"`; those of a failed pool are: `D8SdsNodeConfiguratorThinPoolNeedsRepair` fires for it with `cause="fail"`, and `D8SdsNodeConfiguratorThinPoolOutOfMetadataSpace` does not, or resolves on the next evaluation. When the agent restarts while it cannot measure the pool, the occupancy of the pool comes from the LVMVolumeGroup status: the metadata percentage is `metadataUsedSize` as a share of `metadataSize`, as described above. The verdict comes from the status too: a `CriticalNotExtendable` published before the restart stays, and so does `D8SdsNodeConfiguratorThinPoolMetadataCritical`, until the agent measures the pool; the agent does not judge the figures of the status again, and an `Unknown` verdict stays one, with no series.

Snapshot admission measures the source and its pool again. It compares the source's occupied size, rounded up, against the allocation budget of the pool, by the figures of the pool and again by the volumes LVM lists while the agent holds the lock of the pool, rejects `CriticalNotExtendable`, and requires free metadata for 64 bytes per occupied source chunk. Metadata short of that which the agent can extend are extended for the snapshot, which waits in `Pending` meanwhile, as [above](#thin-pool-metadata). A `CriticalNotExtendable` verdict, or metadata short of the need that the agent cannot extend, fails the snapshot even if the budget of the pool has room for its data, except while the fresh `lvs` that measures the pool for admission still runs from an earlier call or does not answer within its deadline: then the snapshot waits in `Pending`, whatever the verdict, with `Waiting for pool measurement` in `status.reason`. LVM prints both the occupancy of the metadata and that of the source as percentages, so the free metadata and the need are each known between two bounds: metadata the agent cannot extend fail the snapshot when the least it can need exceeds the most that can be free, and while the measurement cannot tell, it waits in `Pending` with `the measurement does not tell whether …` in `status.reason`. A `CriticalNotExtendable` verdict of the fresh measurement fails the snapshot before that comparison, whatever its source maps. A refused snapshot's phase becomes `Failed` with the cause in `status.reason`, as it does on the other final causes below: a source that is not a thin volume, a volume of the snapshot's name without the tags of this snapshot, and a name held by a historical logical volume. Every other cause is temporary: the snapshot stays `Pending` with the cause in `status.reason`, and the agent of its node checks it again, with no time limit, until the cause clears. Such causes are space short in the allocation budget of the pool, its `allocationLimit` (`Waiting for space in the thin pool (will be retried): …`), the source `LVMLogicalVolume` or its `LVMVolumeGroup` not found (for example `Source LLV <name> is not found`), a source that is not the object the snapshot was admitted for, or a source or its `LVMVolumeGroup` not at the address the status of the snapshot records (see below), the startup checks of the agent not complete (see below), a measurement that failed, a pool not discovered or not measured yet, a pool that the `LVMVolumeGroup` reports with `ready=false` in `status.thinPools` (then `status.reason` reads `thin pool <name> is not ready: <message of the pool>; waiting`, and nothing is run against the pool), a pool another operation of the agent holds (`thin pool <name> has an operation in progress; waiting`), an admitted snapshot of an earlier version whose status names no thin pool while the agent does not see the volume of its source (`Waiting for the volume <vg>/<lv> of the source in the cache of the agent: …`), and a command creating the snapshot that failed or that a stop of the agent cut short (`Error during snapshot creation (will be retried): …`). The first pass that reaches the admission writes the node and the Volume Group of the snapshot, and its source object in `status.sourceRef`, whether it admits the snapshot or leaves it waiting; from then on only the agent of that node handles the snapshot. A snapshot whose node is not written and cannot be told — its source or the group of its source is not found — is written `Pending` with the cause once by the agent of every node and is not retried, as in earlier versions: neither the source appearing nor a change of the snapshot brings it back. Only a restart of an agent checks it again, and the snapshot may then be created of the source as it is at that moment, so delete it and create a new one. An admitted snapshot is checked again under the lock of its pool before every run of the command creating it. When the check refuses it after a command that may have run, the agent asks LVM whether that command created its volume after all: the volume of this snapshot makes it `Created`, and no volume fails it; while LVM does not tell — `lvs` fails or does not find the Volume Group — the snapshot waits in `Pending` with `; the presence of the volume <vg>/<lv> is not confirmed: <error>; waiting` after the cause in `status.reason`, and no command runs for it. `status.sourceRef` names the kind, the name and the UID of the source `LVMLogicalVolume`, and is not changed afterwards. An `LVMLogicalVolume` recreated under the name of the source is another object: the snapshot is not taken of it, and waits for the one it was admitted for, with `Source LLV <name> is not the object status.sourceRef names: …` in `status.reason`. The `LVMVolumeGroup` of the source is checked against the node and the Volume Group the status records as well: a group deleted and created again under its name for another Volume Group or another node is not the one the snapshot was placed in, and the snapshot waits, with `LVMVolumeGroup <group> of source LLV <name> is not at the address the status of the snapshot records: …` in `status.reason`, until the group of that name is at that address again. A snapshot left by an earlier version records the node, the Volume Group and the volume name of its source and no `status.sourceRef`: the agent takes its source only at that address, and the snapshot waits with `Source LLV <name> is not at the address the status of the snapshot records: …` otherwise. A volume under the name of a snapshot counts as its volume only when it carries the tags of this snapshot (see [deletion](#deleting-volumes-on-a-lost-node)); a volume without them is someone else's, and the snapshot fails with `the logical volume <vg>/<lv> exists but is not tagged for this snapshot` in `status.reason` and is not retried. A command creating the snapshot that is refused because a volume of its name exists is run again on the next pass, and the agent decides the snapshot on the tags of the volume once it discovers the volume. A name held by a historical logical volume — the record of a removed thin volume, which LVM keeps when `metadata/record_lvs_history` is enabled on the node — fails the snapshot at once, with the cause and the way out in `status.reason`: remove the record with `lvremove <vg>/-<name>`, or create the snapshot under another name. A source that is not a thin volume fails the snapshot at once too. A failed snapshot is not retried, because a snapshot taken later would capture a different moment, and a new snapshot request is needed after the cause is resolved. Once the metadata are exhausted, writes to the volumes of the pool fail wherever they need a new chunk or go to a chunk shared with a snapshot, independently of data-space exhaustion.

While the agent on the node has not completed its startup checks (its Pod is not Ready), an unadmitted snapshot of its node — the node written in its status, or the node of the group of its source — stays `Pending` with `Waiting for the agent to finish startup checks: …` in `status.reason`. This startup wait has no time limit; once the checks complete, admission uses current observations. An admitted snapshot does not wait for them.

<a id="thin-pool-duplicate-names"></a>

## Why does `D8SdsNodeConfiguratorThinPoolDuplicateNames` fire?

User requests to add or change a non-empty pool list require the validating webhook to be available. This check excludes module service accounts and changes outside the list. When raising `allocationLimit`, the API checks the previous group status for the pool, even if you removed it and added it back, and warns if the metadata requirement exceeds the LVM limit.

An LVMVolumeGroup lists a thin pool name more than once in `spec.thinPools`, or an LVMVolumeGroupSet does so in `spec.lvmVolumeGroupTemplate.thinPools`. The metric `sds_node_configurator_thin_pool_duplicate_names{kind,name}` names the object. Such objects could be created before the webhook started to check pool names; they keep working and can still be edited: their entries can be changed, reordered and removed, but a repeated name cannot get more entries than it has, and a name that does not repeat yet cannot start to. For a repeated name, the `allocationLimit` of its last entry is the limit of the pool: the agent sizes the metadata of the pool by it when it creates or extends the pool, while the size of each entry still applies in its turn, and `status.thinPools` of the LVMVolumeGroup, standalone or created by an LVMVolumeGroupSet, reports it in the row of a pool the agent finds on the node. The row kept for a pool missing from the node keeps the limit it had (see [a thin pool with `ready=false`](#unreadable-thin-pool)). The limit of an earlier entry changes nothing, and reordering the entries can change the limit of the pool. The webhook refuses a user request to create an object with a repeated pool name, though, so if the object is deleted and created again, or restored from a backup, the request is refused. The webhook does not check the requests of the module's controller: an LVMVolumeGroupSet whose template repeats a pool name passes the repetition on to the LVMVolumeGroup it creates, for a new node or in place of a deleted one.

Remove the repeated name: keep one entry per thin pool. For an LVMVolumeGroup of an LVMVolumeGroupSet (the set lists it in `status.createdLVMVolumeGroups`), remove the repeated name in the template of the set, `spec.lvmVolumeGroupTemplate.thinPools`, first: while the node of such a resource matches the selector of the set, the controller keeps its thin pools in line with the template and would write the repeated name back. A resource of the set whose node no longer matches the selector does not follow the template: if the alert keeps firing for it once the template is fixed, remove the repeated name in that LVMVolumeGroup itself, or put its node back under the selector. The alert resolves once no pool name repeats or the object is deleted.

<a id="read-only-snapshots"></a>

## Are snapshots and volumes restored from them writable?

The agent creates the Logical Volume of an `LVMLogicalVolumeSnapshot` protected from writes. A volume restored or cloned from the snapshot is writable. A successfully measured active write-protected snapshot counts against the thin-pool allocation budget by its occupied size rounded up; an older writable snapshot, an inactive snapshot or an unmeasured snapshot still counts by declared size.

When the source is overwritten after a snapshot, separate copy-on-write data copies can consume more physical pool space. The allocation budget does not track that growth, so even `allocationLimit: 100%` does not guarantee that the pool has enough physical data space. See also [the chunk of a thin pool](#thin-pool-chunk).

Creation progress remains available through the snapshot's `Ready` condition and its existing phases. After creation, `VolumePresent` reports the last successful discovery of the snapshot's Logical Volume: `True`/`Present` when the name, UID tags and LV UUID match and `False`/`NotFound` when absence is confirmed in a complete group or an unaffected pool. It is `Unknown`/`VolumeGroupNotFound` when the group is absent, or `Unknown`/`VolumeGroupPartial` when the group is partial and the snapshot pool is affected by a missing disk or is unknown. A missing or mismatched LV UUID or uncertain ownership tags give `Unknown`/`OwnershipUnknown`. A failed discovery leaves the condition unchanged; presence does not change the phase or certify that data can be read.

The pool is recorded in `status.actualThinPoolNameOnTheNode`. For older snapshots, the agent fills the field while the snapshot's own Logical Volume is visible; if it is not visible, the field remains empty. Presence checks do not require the original source volume to remain in Kubernetes.

### How do I find the name of a snapshot's Logical Volume on the node?

On the `LVMLogicalVolumeSnapshot`, use `spec.actualSnapshotNameOnTheNode`. If it is omitted or empty, use `metadata.name`. The field `status.actualLVNameOnTheNode` names the source Logical Volume.

### What should I check when upgrading with existing snapshots?

- Before upgrading, [verify ownership](#verify-snapshot-ownership) of legacy `Created` snapshots, especially if names were reused. Older agents could adopt an existing volume by name. The module has tagged snapshot names since v0.4.5.
- A `Pending` snapshot without the agent finalizer goes through admission again. Check the recorded source address and `status.sourceRef` as described under [snapshot admission](#thin-pool-metadata). If creation was interrupted before `Created`, check `status.reason` and [verify ownership](#verify-snapshot-ownership) before requesting a new snapshot. The old volume can still occupy space.
- `spec.actualSnapshotNameOnTheNode` is fixed at creation. An omitted or empty value selects `metadata.name`; you cannot set a different name later. If an `LVMLogicalVolume` requests a snapshot's volume name, it gets a finalizer and `Failed` with `Specified LV <name> is already created and it is doesn't match the one on the node.` Choose another `actualLVNameOnTheNode`. Deleting the conflicting resource releases its finalizer without resizing or removing the snapshot volume.
- A restore waits in `Pending` for `Created`, the volume in LVM and its UID tag. A failed snapshot, a different owner or a volume in another thin pool makes the restore fail. Check `status.reason`.

<a id="deleting-volumes-on-a-lost-node"></a>

## Why do volumes and snapshots on a lost node or Volume Group stay in deletion?

The agent checks the `storage.deckhouse.io/lvmLogicalVolumeName` tag before deleting an LVMLogicalVolume. A volume belonging to someone else stays on the node. If ownership is ambiguous, check the `Ready` condition.

- **The node exists, but the VG is missing.** Reconnect the original disk or restore its paths. A missing group does not prove that the volume is gone. For a placed LVMLogicalVolumeSnapshot the agent needs the group to confirm absence. Deleting its LVMVolumeGroup does not release the snapshot. If the group is permanently lost on a live node, keep the snapshot resource and contact support. `lvrename` cannot help here.
- **An LVMLogicalVolume has lost its VG permanently.** Only after confirming the loss and accounting for every dependent volume and snapshot, retire the obsolete LVMVolumeGroup. Check `VGConfigurationApplied` and `Ready` for disconnected disks. With no LVMVolumeGroup, the agent needs a recorded node and group, a successful LVM scan and no evidence of a disconnected disk (BlockDevices or multipath maps without usable paths). If the VG is present, the LV must be absent. Release without a VG skips `volumeCleanup` and emits `ReleasedWithoutVolumeGroup`.
- **The Node object was deleted.** The controller waits for `missingNodeGracePeriodMinutes` and other finalizer owners. `0` disables release; a positive value affects all missing nodes. `NotReady` does not count as absent. Keep the LVMVolumeGroup until its volumes and snapshots are gone. For snapshot release the recorded node and VG must identify exactly one LVMVolumeGroup. If they do not, check `PlacementUnknown` and restore the original placement or contact support.
- **A snapshot has no recorded node.** Restore access to the original source and its LVMVolumeGroup. A new source with the same name cannot replace a recorded UID. Do not invent placement. If the original association cannot be restored, contact support.
- **A volume occupies the snapshot name.** Check [ownership and the safe rename procedure](#verify-snapshot-ownership). The agent leaves a conflicting LV intact and reports the tag or UUID mismatch. A restore from a foreign volume fails; a missing UID tag can leave a restore in `Pending`. A snapshot interrupted before `Created` with only a name tag can fail with `… carries the tag storage.deckhouse.io/lvmLogicalVolumeSnapshotName=<name> but not storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=<UID>, so it is not confirmed …`. Preserve the old volume before requesting a new snapshot.

<a id="restart-with-abandoned-scan"></a>

## Why can a rollout or restart leave a node without a ready agent during an abandoned LVM scan?

An abandoned scan is still running on the node: `sds_node_configurator_lvm_scans_outstanding` remains nonzero and `D8SdsNodeConfiguratorLVMScanAbandoned` identifies the node and command. The agent's liveness check avoids restarting it while an LVM command is unfinished. A module rollout, manual pod restart or OOM can still terminate the container, leaving the pod stuck in `Terminating` and the node without a ready agent until the blocked device is released.

First identify the process and the dead device using the alert's instructions. Restore the paths or, for the dead multipath map identified by the alert, stop queueing with `dmsetup message <map> 0 fail_if_no_path` and remove the dead map as instructed by `D8SdsNodeConfiguratorUnreadableMultipathMaps`. The operator changes the identified map's queueing policy; the agent leaves that map alone. Wait for the abandoned process to exit before restarting the agent. If the process is already stuck in uninterruptible `D` state, follow the alert's reboot guidance.

### How does the agent detect inaccessible multipath maps?

The agent checks at startup and once a minute, independently of LVM scans. `sds_node_configurator_lvm_scans_outstanding` counts only `pvs`, `vgs` and `lvs` scans past their deadline, until each process exits.

If `dmsetup status --target multipath` times out, the agent waits for the process to exit before starting another check. On timeout or error, known maps with no usable path remain excluded from LVM and counted in `sds_node_configurator_unreadable_multipath_maps` until a check finds a working path or the map disappears. Newly failed maps may go undetected meanwhile. On nodes without multipath-tools, follow the `dmsetup` steps in `D8SdsNodeConfiguratorUnreadableMultipathMaps`.

<a id="agent-unavailable-alerts"></a>

## Which alerts fire when the agent or the controller is unavailable?

Find these alerts in `D8SdsNodeConfiguratorMalfunctioning`. The controller identifies groups by the `node` and `lvm_volume_group` labels of `sds_node_configurator_lvg_expected`. Its metadata metrics also include `thin_pool`. The critical metric is `0` for `Normal`; a missing series can mean the verdict is unknown.

The agent of a node is the source of every alert about that node's LVM: thin pool occupancy, metadata, multipath maps, abandoned scans. When it stops answering, its metrics disappear, and the alerts built on them resolve instead of firing: at once, or, for the [alerts on the metadata occupancy and the write stop of a thin pool](#thin-pool-metadata), 10 minutes after the agent's last report. The controller therefore reports, from the LVMVolumeGroup resources, which nodes hold Volume Groups (`sds_node_configurator_lvg_expected`) and the last thin pool metadata figures the agent published in their status (`sds_node_configurator_lvg_thin_pool_metadata_used_ratio`, the occupancy from 0 to 1, of `metadataUsedSize` rounded up to its [cell](#agent-ready), and `sds_node_configurator_lvg_thin_pool_metadata_critical`, 1 for `metadataVerdict: CriticalNotExtendable`). The controller reads the published verdict and does not judge the figures of the status again: while the agent cannot measure a pool, the status keeps a `CriticalNotExtendable` the agent published for it, and the series stays 1, across a restart of the controller as well; a pool whose `metadataVerdict` is `Unknown` or empty has no `sds_node_configurator_lvg_thin_pool_metadata_critical` series. These series outlive the agent, so the alerts below do not run out with some window while the agent stays gone. An alert on an agent resolves when the agent is scraped successfully again (`up == 1`), when the LVMVolumeGroups of its node are deleted (except that deleting the last LVMVolumeGroup in the cluster keeps the agent alerts until the end of the 10-minute window after the controller last reported it), or when the controller has been unavailable for longer than 10 minutes, which `D8SdsNodeConfiguratorControllerTargetAbsent` reports:

| Condition | Alert (`severity_level`) | `for` |
|---|---|---|
| The agent of a node with LVMVolumeGroups is not scraped successfully, whether or not its pools were at risk when it was last heard from | `D8SdsNodeConfiguratorAgentUnavailable` (4) | 5m |
| The same, and the last metadata occupancy of a pool on the node was at least 90%, by `metadataUsedSize` rounded up to its cell, or its verdict was `CriticalNotExtendable`; it fires on top of the previous alert, which keeps firing for the node | `D8SdsNodeConfiguratorAgentUnavailableWithPoolsAtRisk` (1) | 1m |
| No controller is scraped successfully; the agents' own alerts keep working | `D8SdsNodeConfiguratorControllerTargetAbsent` (4) | 5m |
| Neither the controller nor the agent of a node is scraped successfully, and within the last day the agent's own metrics showed the metadata of a pool on the node at least 90% occupied or its verdict `CriticalNotExtendable` | `D8SdsNodeConfiguratorAgentAndControllerUnavailableWithPoolsAtRisk` (1) | 1m |

While the agent of a node is gone, nothing on that node is watched or managed: its alerts are silent (the alerts on the metadata occupancy and the write stop of its thin pools after 10 minutes), its LVMVolumeGroup and BlockDevice resources are not updated, volumes are not created, resized or deleted, and snapshots are not taken. The alerts give the diagnostic steps.

The agent's metrics are collected from every agent pod, ready or not. An agent that is `NotReady` still serves them: a scan stuck for longer than ten command deadlines, about 5 minutes with the default deadline of 30 seconds, takes readiness away on purpose (see [what `AgentReady=False` means](#agent-ready)), and that is when `D8SdsNodeConfiguratorLVMScanAbandoned` and the thin pool alerts of the node matter most. Collecting only ready pods would drop them all at that moment.

For an LVG carrying `storage.deckhouse.io/node-missing-since`, all three agent availability alerts above are suppressed, including the critical and daily fallback alerts. The Node was deleted, so its kubelet and agent are not expected. Every controller replica reports the explicit annotation as `sds_node_configurator_lvg_node_missing`; a recorded node flag bridges controller outages for up to one day. A current zero after the annotation is removed enables the alerts again. The existing `D8SdsNodeConfiguratorLVMVolumeGroupNodeMissing` alert remains after 6 hours.

<a id="thin-pool-chunk"></a>

## How is the chunk of a thin pool chosen?

LVM chooses the chunk size of a new thin pool: the agent runs `lvcreate` with neither a chunk nor a metadata size, so the choice follows what LVM takes into account then — `lvm.conf` of the node, the profile of the Volume Group and the hints of the device, such as its minimum I/O size. The module does not select it. Right after the creation the agent reads the chunk and extends the metadata of the pool towards what its `allocationLimit` requires at that chunk, as far as the Volume Group has room, as the [metadata rules](#thin-pool-metadata) describe. The chunk of a pool does not change after creation, and an adopted pool keeps the chunk it was created with.

The actual chunk is in `status.thinPools[].chunkSize`, and the largest pool size it can address is in `status.thinPools[].maxAddressableSize`. That boundary, not `allocationLimit`, limits the size of the pool: the agent grows the pool only up to it, says so in the `message` of the pool in `status.thinPools`, and reports `VGConfigurationApplied=False` with the reason `ThinPoolAddressLimit`. When file devices of the group cannot be applied at the same time, the condition takes their reason, and the address limit is in its `message`. Growing further takes a new pool and moving volumes to it. Raising `allocationLimit` later does not change the chunk either: if the requirement at the existing pool size exceeds the 16192 MiB LVM metadata ceiling, the API accepts the change with a warning. This limit warning is not emitted for new pools or the set template, which has no physical pool status.

A write after a snapshot can copy a whole chunk. The allocation budget counts an active write-protected snapshot with a successful measurement at its occupied size, rounded up, and any other snapshot at its declared size ([snapshot accounting](#read-only-snapshots)). It does not track the subsequent growth of separate data copies, so the physical pool data can fill before the budget does.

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
