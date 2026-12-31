/*
Copyright 2026 Flant JSC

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

package thinpoolusage

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// Snapshot is what the last full scan of the node read of LVM: its logical
// volumes, the hidden ones included, the Volume Groups the agent manages, and
// when the lvs of the scan started.
type Snapshot struct {
	LVs     []internal.LVData
	Managed map[string]struct{}
	Started time.Time
}

// LVSProvider reads the thin pools from what LVM reports of them: the passes
// from the snapshot of the last full scan, which the scanner keeps, and the
// measurement of one pool from lvs of its Volume Group, run then. Both lists
// carry data_percent and metadata_percent.
type LVSProvider struct {
	// Snapshot returns the snapshot of the last full scan. The provider does
	// not change it.
	Snapshot func() Snapshot
	// ReadGroup lists the logical volumes of a Volume Group, the hidden ones
	// included, as LVM reports them now. What it reads is not stored.
	ReadGroup func(ctx context.Context, vg string) ([]internal.LVData, error)
	// Unmeasured, when set, receives after every pass the number of thin
	// pools the pass did not measure.
	Unmeasured func(int)
}

var _ Provider = (*LVSProvider)(nil)

func (p *LVSProvider) ReadPools(_ context.Context, _ uint64) Reading {
	snapshot := p.Snapshot()
	pools := Classify(snapshot.LVs, snapshot.Managed, nil)
	if p.Unmeasured != nil {
		unmeasured := 0
		for _, pool := range pools {
			if pool.Error != "" {
				unmeasured++
			}
		}
		p.Unmeasured(unmeasured)
	}
	return Reading{Pools: pools, Started: snapshot.Started}
}

func (p *LVSProvider) ReadPool(ctx context.Context, _ uint64, key PoolKey) (map[PoolKey]Pool, error) {
	lvs, err := p.ReadGroup(ctx, key.VG)
	if err != nil {
		return nil, err
	}
	return Classify(lvs, map[string]struct{}{key.VG: {}}, &key), nil
}

// The kernel addresses the metadata of a thin pool in blocks of 4 KiB, at most
// metadataMaxBlocks of them; LVM crops the metadata of a pool it creates or
// converts to metadataCropBytes, so above that size either is what the kernel
// addresses.
const (
	metadataBlockBytes = 4096
	metadataMaxBlocks  = 4161600
	metadataCropBytes  = 16192 << 20
)

// MetadataCapacity is the metadata the kernel addresses of a pool whose
// metadata volume LVM records at size: whole blocks of 4 KiB, no more than the
// kernel takes. Above the size LVM crops metadata to, the kernel addresses
// either that or this, and this is the larger.
func MetadataCapacity(size uint64) uint64 {
	return min(size, metadataMaxBlocks*metadataBlockBytes) / metadataBlockBytes * metadataBlockBytes
}

// MetadataCroppedCapacity is the smaller of the two capacities the kernel may
// address of metadata of which it addresses at most capacity
// (MetadataCapacity): above the size LVM crops metadata to, that size.
func MetadataCroppedCapacity(capacity uint64) uint64 {
	return min(capacity, metadataCropBytes)
}

// Classify measures the thin pools of the managed Volume Groups among lvs, or
// the pool selected alone, from what LVM reports of them. The first rule that
// matches a pool decides:
//
//   - health F: the kernel failed the pool, which is measured in mode fail and
//     has no figures, nor have its volumes;
//   - the pool is not measured — it keeps what was published of it — while its
//     own device is suspended or needs a check (state s, c or C), while its data
//     or metadata volume is suspended, or, when only its thin volumes are
//     active and it has no device of its own (state -, with figures), while one
//     of those volumes is suspended: LVM reports a pool suspended under its
//     volumes and a volume suspended alone the same way then;
//   - a partial pool (health p), which a missing physical volume leaves, is
//     not measured: LVM prints p over the health the kernel reports, a
//     failure among them, which prints no figures — so a partial pool
//     without figures and without a device of its own, whose thin volumes
//     are active, is not measured either;
//   - any other pool without figures and without a device of its own is
//     inactive;
//   - otherwise the figures it prints are read, and a percentage no whole
//     number of its units prints leaves the pool not measured.
//
// The thin volumes in these rules are every volume of the pool, whatever type
// LVM prints of it: the open origin of a deferred merge and the snapshot
// merging into it hold a device of the pool as any other. The pass carries the
// thin volumes of type V. A thin volume that is not active, or prints no
// figures, is not measured; its pool is. The thin volumes of a pool are those
// of its own Volume Group, which vg_uuid tells from another of the same name
// on the node.
func Classify(lvs []internal.LVData, managed map[string]struct{}, selected *PoolKey) map[PoolKey]Pool {
	pools := map[PoolKey]Pool{}
	// A Volume Group is its name and its vg_uuid: two groups of one name may
	// be on the node, as when the disks of another group named alike are
	// attached to it.
	group := func(lv internal.LVData) [2]string { return [2]string{lv.VGName, lv.VGUuid} }
	byVG := map[string]map[string]internal.LVData{}
	for _, lv := range lvs {
		if byVG[lv.VGName] == nil {
			byVG[lv.VGName] = map[string]internal.LVData{}
		}
		byVG[lv.VGName][strings.Trim(lv.LVName, "[]")] = lv
	}
	// Stable order makes failures reproducible.
	sorted := slices.Clone(lvs)
	slices.SortFunc(sorted, func(a, b internal.LVData) int {
		return strings.Compare(a.VGName+"/"+a.LVName, b.VGName+"/"+b.LVName)
	})
	for _, lv := range sorted {
		if _, ok := managed[lv.VGName]; !ok || !strings.HasPrefix(lv.LVAttr, "t") {
			continue
		}
		key := PoolKey{VG: lv.VGName, Pool: lv.LVName}
		if selected != nil && key != *selected {
			continue
		}
		pool := Pool{LV: lv, Volumes: map[string]Volume{}}
		// LVM names a thin pool as the pool (pool_lv) of its thin volumes
		// alone, so thin is every volume that names the pool, whatever its
		// type: V, the open origin of a deferred merge (O), the snapshot
		// merging into it (S), the origin of a snapshot of the old kind (o).
		// Those of type V are the ones the pass carries.
		var thin []internal.LVData
		for _, v := range sorted {
			if group(v) != group(lv) || v.PoolName != lv.LVName {
				continue
			}
			thin = append(thin, v)
			if strings.HasPrefix(v.LVAttr, "V") {
				pool.Volumes[v.LVName] = Volume{LV: v}
			}
		}
		pools[key] = classifyPool(pool, thin, byVG[lv.VGName])
	}
	return pools
}

func attr(lv internal.LVData, i int) byte {
	if len(lv.LVAttr) <= i {
		return 0
	}
	return lv.LVAttr[i]
}

const (
	attrState  = 4
	attrHealth = 8
)

// classifyPool classifies pool by its own row, the rows of its hidden volumes
// in group, and thin, every thin volume of the pool whatever its type.
func classifyPool(pool Pool, thin []internal.LVData, group map[string]internal.LVData) Pool {
	lv := pool.LV
	state := attr(lv, attrState)
	if attr(lv, attrHealth) == 'F' {
		pool.Active = true
		pool.Status.Mode = ModeFail
		return pool
	}
	data, metadataName := lv.LVName+"_tdata", lv.LVName+"_tmeta"
	if lv.MetadataLv != "" {
		metadataName = strings.Trim(lv.MetadataLv, "[]")
	}
	tdata, hasData := group[data]
	tmeta, hasMetadata := group[metadataName]
	switch state {
	case 's':
		return unmeasured(pool, "the pool is suspended: an LVM command on it did not finish", false)
	case 'c', 'C':
		return unmeasured(pool, "the pool needs a check: the kernel does not change it until it is repaired", true)
	}
	if hasData && attr(tdata, attrState) == 's' || hasMetadata && attr(tmeta, attrState) == 's' {
		return unmeasured(pool, "a data or metadata volume of the pool is suspended: an LVM command on it did not finish", false)
	}
	switch {
	case state == '-' && lv.DataPercent == "" && attr(lv, attrHealth) == 'p' && anyVolumeActive(thin):
		// A partial pool prints p over a failure of the kernel, which
		// prints no figures; its active thin volumes keep a device of the
		// pool under them.
		return unmeasured(pool, "the pool is partial: a physical volume of its Volume Group is missing, and LVM does not tell its health", false)
	case state == '-' && lv.DataPercent == "":
		// No device of the pool is active.
		return pool
	case state == '-':
		// Only the thin volumes of the pool are active: the pool has no
		// device of its own, and LVM reports the figures of the one under
		// them. It reports a suspended pool and a volume suspended alone the
		// same way then.
		for _, v := range thin {
			if attr(v, attrState) == 's' {
				return unmeasured(pool, "a thin volume of the pool is suspended while the pool has no device of its own: LVM does not tell whether the pool is suspended", false)
			}
		}
	case state != 'a':
		return unmeasured(pool, fmt.Sprintf("LVM reports the pool in state %q", string(state)), false)
	}
	if attr(lv, attrHealth) == 'p' {
		// LVM marks a pool with a physical volume missing partial over
		// whatever health the kernel reports of it, a failure among them,
		// and may still print its figures.
		return unmeasured(pool, "the pool is partial: a physical volume of its Volume Group is missing, and LVM does not tell its health", false)
	}
	pool.Active = true
	switch attr(lv, attrHealth) {
	case 'M':
		pool.Status.Mode = ModeReadOnly
	case 'D':
		pool.Status.Mode = ModeOutOfDataSpace
	default:
		pool.Status.Mode = ModeWrite
	}
	dataPercent, okData, err := ParsePercent(lv.DataPercent)
	if err != nil {
		return unmeasured(pool, "data usage: "+err.Error(), false)
	}
	metadataPercent, okMetadata, err := ParsePercent(lv.MetadataPercent)
	if err != nil {
		return unmeasured(pool, "metadata usage: "+err.Error(), false)
	}
	if !okData || !okMetadata {
		return unmeasured(pool, "LVM reports no usage of the active pool", false)
	}
	chunk := uint64(max(lv.ChunkSize.Value(), 0))
	size := uint64(max(lv.LVSize.Value(), 0))
	if chunk == 0 || size < chunk {
		return unmeasured(pool, fmt.Sprintf("LVM reports a pool of %d bytes in chunks of %d bytes", size, chunk), false)
	}
	if !hasMetadata {
		return unmeasured(pool, fmt.Sprintf("LVM does not list the metadata volume %s of the pool", metadataName), false)
	}
	blocks := size / chunk
	lo, hi := Units(dataPercent, blocks)
	if lo > hi {
		return unmeasured(pool, fmt.Sprintf("the data usage LVM prints, %s%%, does not come from the %d chunks of the pool", dataPercent, blocks), false)
	}
	// The kernel addresses the metadata volume in whole blocks, up to its
	// limit, or, when LVM cropped the metadata, up to the crop: one of nLo and
	// nHi blocks. Each denominator bounds the occupancy and the free metadata
	// with its own units; one whose bounds are empty is not the one.
	metadata := uint64(max(tmeta.LVSize.Value(), 0))
	nHi := MetadataCapacity(metadata) / metadataBlockBytes
	nLo := min(metadata, metadataCropBytes) / metadataBlockBytes
	usedHi, freeLo, freeHi, found := uint64(0), uint64(0), uint64(0), false
	for _, n := range []uint64{nHi, nLo} {
		lo, hi := Units(metadataPercent, n)
		if lo > hi {
			continue
		}
		if !found {
			usedHi, freeLo, freeHi, found = hi, n-hi, n-lo, true
			continue
		}
		usedHi, freeLo, freeHi = max(usedHi, hi), min(freeLo, n-hi), max(freeHi, n-lo)
	}
	if !found {
		return unmeasured(pool, fmt.Sprintf("the metadata usage LVM prints, %s%%, does not come from the %d bytes LVM records for the metadata of the pool", metadataPercent, metadata), false)
	}
	pool.Status.DataBlockBytes = chunk
	pool.Status.DataTotalBytes = blocks * chunk
	pool.Status.DataUsedBytes = hi * chunk
	pool.Status.DataPercent = dataPercent
	pool.Status.MetadataLVBytes = metadata
	pool.Status.MetadataTotalBytes = nHi * metadataBlockBytes
	pool.Status.MetadataUsedBytes = usedHi * metadataBlockBytes
	pool.Status.MetadataFreeLowBytes = freeLo * metadataBlockBytes
	pool.Status.MetadataFreeHighBytes = freeHi * metadataBlockBytes
	pool.Status.MetadataPercent = metadataPercent
	for name, v := range pool.Volumes {
		pool.Volumes[name] = measureVolume(v, chunk)
	}
	return pool
}

// measureVolume reads the figures of an active thin volume of a measured pool
// in chunks of the pool: LVM prints the chunks it maps of its size rounded up
// to whole chunks.
func measureVolume(v Volume, chunk uint64) Volume {
	if attr(v.LV, attrState) != 'a' {
		return v
	}
	p, ok, err := ParsePercent(v.LV.DataPercent)
	if err != nil || !ok {
		return v
	}
	size := uint64(max(v.LV.LVSize.Value(), 0))
	n := (size + chunk - 1) / chunk
	lo, hi := Units(p, n)
	if lo > hi {
		return v
	}
	used := hi * chunk
	v.UsedBytes, v.UsedLowBytes, v.Percent = &used, lo*chunk, p
	return v
}

// anyVolumeActive tells whether a table of one of the thin volumes, of any
// type, may hold a device of the pool under it. LVM prints the state of a
// thin volume as a for a live table, s for a suspended device, i for an
// inactive table loaded, d for a device with no table at all, which holds
// nothing, - for no device, and X when it could not read the state, which it
// also prints of a suspended thin volume.
func anyVolumeActive(thin []internal.LVData) bool {
	for _, v := range thin {
		switch attr(v, attrState) {
		case 'a', 's', 'i', 'X':
			return true
		}
	}
	return false
}

// unmeasured leaves pool without figures for the reason given: it is active,
// its figures are not taken, and what was published of it stays.
func unmeasured(pool Pool, reason string, needsCheck bool) Pool {
	pool.Active = true
	pool.Error = reason
	pool.Status = PoolStatus{NeedsCheck: needsCheck}
	for name, v := range pool.Volumes {
		v.UsedBytes, v.UsedLowBytes, v.Percent = nil, 0, 0
		pool.Volumes[name] = v
	}
	return pool
}
