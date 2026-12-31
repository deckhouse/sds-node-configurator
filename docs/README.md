---
title: "sds-node-configurator module"
description: "sds-node-configurator module: block device and LVM management"
weight: 1
---

{{< alert level="warning" >}}
Module functionality is guaranteed only when using stock kernels provided with [supported distributions](/products/kubernetes-platform/documentation/v1/reference/supported_versions.html#linux).

Module functionality when using other kernels or distributions is possible but not guaranteed.
{{< /alert >}}

{{< alert level="info" >}}
By default, the agent runs only on nodes labelled for [sds-replicated-volume](/modules/sds-replicated-volume/), [sds-local-volume](/modules/sds-local-volume/) or `sds-elastic`. To run it on additional nodes, set `dataNodes.nodeSelector` in the [module settings](./configuration.html).
{{< /alert >}}

The `sds-node-configurator` module manages block devices and LVM on Kubernetes cluster nodes through [Kubernetes custom resources](./cr.html). Main module capabilities:

- Automatic discovery of block devices and creation/update/deletion of corresponding [BlockDevice resources](./cr.html#blockdevice).

  > **Warning**. Manual creation and modification of BlockDevice resource is prohibited.

- Automatic discovery of LVM Volume Groups with LVM tag `storage.deckhouse.io/enabled=true` and thin pools on them on nodes, as well as management of corresponding [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources. The module automatically creates an [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource if it doesn't exist yet for the discovered LVM Volume Group, unless the Volume Group's `storage.deckhouse.io/lvmVolumeGroupName` tag names an LVMVolumeGroup this cluster does not have: such a Volume Group was created by another cluster's agent and is left alone (see the [FAQ](./faq.html#why-is-a-volume-group-with-the-modules-tags-not-imported-and-how-do-i-adopt-it)).

- Scanning LVM Physical Volumes on nodes that are part of managed LVM Volume Groups. When underlying block devices are expanded, corresponding LVM Physical Volumes are automatically increased (performs `pvresize`).

  > **Warning**. Reducing block device sizes is not supported.

- Creation/expansion/deletion of LVM Volume Groups on the node according to [LVMVolumeGroup](./cr.html#lvmvolumegroup) resource settings. To see examples, refer to [Working with LVMVolumeGroup resources](./resources.html#working-with-lvmvolumegroup-resources).

## Thin pool monitoring

Open **Storage → Thin Pool Capacity & Oversubscription** in Grafana. If the `observability` module is enabled, the dashboard is also available under **System → System management → Monitoring → Dashboards** in the Deckhouse web UI.

Use the **Node**, **Volume group**, and **Thin pool** filters to narrow the cluster totals, the capacity table, and the charts. **Used on disk** is data actually written; **Allocated** is space charged to thin volumes and snapshots. **Allocation headroom** is the remaining budget under the allocation limit at the current physical size. For an OnDemand pool, see `LVMVolumeGroup.status.thinPools[].potentialSize` for possible growth.

The totals include the reported figures only. **Pools without usage data** counts reported pools with no occupancy measurement; a pool with no series from the agent may be absent from the table. The agent can hold the last known occupancy if a pool becomes unreadable. **LVG readiness** is the readiness of the group; for an individual pool, check `LVMVolumeGroup.status.thinPools[].ready`.

## Documentation

- [Working with resources](./resources.html): Practical examples of creating, modifying and deleting [BlockDevice](./cr.html#blockdevice) and [LVMVolumeGroup](./cr.html#lvmvolumegroup) resources.
- [Custom Resources](./cr.html): Module CRD reference.
- [Configuration](./configuration.html): Module parameter configuration.
- [Configuration scenarios](./layouts.html): Typical disk subsystem configuration scenarios for various storage configurations.
- [FAQ](./faq.html): Frequently asked questions and answers.
