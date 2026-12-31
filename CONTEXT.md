# sds-node-configurator

Discovers the block devices on the nodes and manages LVM on them — volume groups, thin pools, logical volumes and their snapshots — for the storage modules that keep volumes there. This glossary fixes the words for the space of a thin pool, which turned out to be easy to confuse; it is not a specification, and it carries no implementation detail.

## Language

### Thin pool space

**Declared size**:
The virtual size a thin logical volume already created has now, which it promises to hold: a resize extends the same volume, and its declared size with it. On an LVMLogicalVolume it is `status.actualSize`.
_Avoid_: actual size, outside the field name — next to the occupied size, "actual" reads as what the volume holds.

**Occupied size**:
How much of its pool a thin logical volume occupies right now: the sum of the whole chunks the pool has mapped for it, capped at the size of the volume. The pool maps a chunk whole on the first write to any part of it. When the size of the volume is not a multiple of the pool's chunk, its last chunk lies partly past its end, so the pool spends less than a chunk more on a volume written in full than the volume occupies; that difference counts toward what the pool holds, not toward the volume. It changes while the volume is written to. On an LVMLogicalVolume it is `status.usedSize`: an upper bound for the pair it is computed from — not less than the sum of the whole chunks the pool mapped for the volume in the measurement that gave the value, capped at the size of the volume in the LVM read the agent computed it with. The agent takes that size from its reads of LVM, apart from the measurement of the mapping. The value may lag behind the volume — behind writes to it, its extension, the agent's reads of LVM and the write of the status — and has no freshness mark of its own; see **Current figures**. It is not capped at `status.actualSize`, which is written separately and may show another size. No value means the size is not known; `0` is a volume measured empty.
_Avoid_: bare "used size" — three fields carry the name `usedSize`. `status.thinPools[].usedSize` of an LVMVolumeGroup is what the whole pool holds; `status.usedSize` of an LVMLogicalVolume is the occupied size of a volume; `status.usedSize` of an LVMLogicalVolumeSnapshot is recorded when the snapshot is created and rounded down, so it is no upper bound.

**Occupied size at capture**:
The occupied size of a write-protected thin snapshot, measured when the snapshot is taken and rounded up. A write-protected volume can never hold more, so the figure bounds it for as long as it exists, and the snapshot can be counted against its pool at it. Only an active volume can be measured: LVM reports no occupancy for an inactive one. It is not `status.usedSize` of an LVMLogicalVolumeSnapshot, which is rounded down.
_Avoid_: maximum size — a volume that can be written to is bounded by another figure, its declared size, so "maximum" names two different sizes.

**Allocation budget**:
The amount of data space a thin pool may promise to its volumes: `status.thinPools[].actualSize` multiplied by `allocationLimit`, which can exceed physical data space. The pool's `allocatedSize` counts existing promises and its `availableSpace` is the remaining budget checked for a new volume; neither is physical free space, and the size each volume counts at is the agent's accounting rule.
_Avoid_: free space — the space a pool physically has left is another figure. And ceiling, charge, cost, reserved size: there is no common noun for what a volume is counted at, so say which size it is counted against its pool at — its declared size or its occupied size at capture.

**Thin pool metadata**:
The part of a thin pool that maps the blocks of its volumes onto its data, kept apart from the data itself; its required size is tied to the pool's allocation budget. Its size is `status.thinPools[].metadataSize` and its occupancy is `metadataUsedSize`; once it is exhausted, writes to the volumes of the pool fail wherever they need a new chunk or go to a chunk shared with a snapshot, independently of data-space exhaustion.
_Avoid_: bare "metadata" wherever the pool is not already the subject: in a Kubernetes text `metadata` means an object's own `metadata`.

**Thin pool metadata verdict**:
The judgement published on a thin pool in `status.thinPools[].metadataVerdict`: `CriticalNotExtendable` when its metadata is at least 80% occupied **and** cannot be extended by one extent — no room in the volume group for an extent with the growth of the metadata spare to the largest metadata of the group's thin pools, less than an extent left below the size LVM allows, or a command extending it failed for another reason than a lack of free space and no extension has succeeded since. A failed command ran and exited with an error, and the metadata was not read back at the size of the step after it; a refusal for want of free space is no failure, and an attempt that did not run to an exit, past its deadline for example, counts neither way. The failure is kept in `status.thinPools[].metadataExtensionFailedAt`, so it outlasts a restart of the agent. A published `CriticalNotExtendable` stays while the pool cannot be measured, until a measurement judges it again; readers of the status, the controller among them, take the published verdict and do not judge the figures again. A conjunction, not a level: `Normal` means there is no verdict, and neither a pool at 80% or more that can still grow nor a pool at half occupancy with nothing to extend from carries one. `Unknown` and an empty value are not `Normal`: the verdict could not be computed, or the agent does not compute it. The verdict keeps the 80% threshold; 50% is a different one, from which the agent extends the metadata by a step whether or not they cover what the allocations require.
_Avoid_: metadata pressure — the verdict is discrete, not a gradient.

**Current figures**:
The figures published on a thin pool and the occupied sizes of its volumes describe current measurements only while the `AgentReady` condition of their LVMVolumeGroup is `True` and the pool is readable. An unreadable pool has `ready=false` and no current figures even with `AgentReady=True`; otherwise published values are the last ones written, not measured zeros.

**Unreadable thin pool**:
A thin pool the agent does not measure because of what LVM reports of it: the pool suspended or needing a check, its data or metadata volume suspended, a thin volume suspended while the pool has no device of its own, the pool partial because a physical volume of its Volume Group is missing, any other state in `lv_attr` than active or no device of the pool, or a usage that cannot be interpreted. A partial pool is unreadable even when LVM prints its percentages: the partial mark hides the health the kernel reports, so the agent drops those figures. Reported with `status.thinPools[].ready=false`, a measurement failure in `message`, and `metadataVerdict=Unknown` unless a `CriticalNotExtendable` published before stays. An inactive pool and a failed pool are not unreadable.
_Avoid_: empty pool — unreadable occupancy is not measured absence of data.

**Maximum addressable size**:
The largest data size a thin pool's fixed chunk can address within LVM's metadata limit, published as `status.thinPools[].maxAddressableSize`. It bounds the pool's own size, distinct from its allocation budget.
_Avoid_: allocation limit — `allocationLimit` bounds promises to volumes, not the pool's addressable data size.

### Snapshot volume presence

**Snapshot volume presence**:
The last successful discovery's observation of a created snapshot's Logical Volume on its node, published as `VolumePresent`: `True` for a volume with matching snapshot name and UID tags or `False` for confirmed absence in a complete Volume Group or an unaffected thin pool. It is independent of creation readiness and does not certify data readability.
_Avoid_: snapshot health — presence alone is not a health verdict.

**Unknown snapshot presence**:
`VolumePresent=Unknown`: discovery cannot establish presence or absence because ownership is uncertain (`OwnershipUnknown`), the Volume Group is absent, or the group is partial and the snapshot's pool is affected by a missing disk or is unknown. An unknown pool includes a legacy snapshot with no recorded `status.actualThinPoolNameOnTheNode` whose Logical Volume is not visible to supply it.
_Avoid_: missing snapshot — unknown presence is not confirmed absence.
