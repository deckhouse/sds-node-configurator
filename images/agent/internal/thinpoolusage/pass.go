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

// Package thinpoolusage takes the passes of the thin pool measurements of the
// node and keeps them for their readers. Where the figures of a pass are read
// from is up to the Provider it is given.
package thinpoolusage

import (
	"context"
	"sync"
	"time"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// Provider reads the figures of the thin pools for the passes of a Sampler.
// The Sampler calls it under its lock, one call at a time; id is the ID of
// the pass the read is for.
type Provider interface {
	// ReadPools reads every managed thin pool of the node, and when the read
	// of LVM they come from started: the Started of the pass. It reads what
	// a scan read, and does not fail: a scan that failed stored nothing.
	ReadPools(ctx context.Context, id uint64) Reading
	// ReadPool reads the managed thin pool key alone. The result holds no
	// pool when the node has no such pool.
	ReadPool(ctx context.Context, id uint64, key PoolKey) (map[PoolKey]Pool, error)
}

// Reading is what a Provider read for a pass: the pools, and when the read of
// LVM they come from started.
type Reading struct {
	Pools   map[PoolKey]Pool
	Started time.Time
}

// PoolStatus is what a pass measured of a thin pool. LVM prints the
// occupancy as percentages; the byte figures are the upper bounds of the
// whole units those percentages can come from (Units): DataUsedBytes of
// DataTotalBytes in blocks of DataBlockBytes, MetadataUsedBytes of
// MetadataTotalBytes in blocks of 4 KiB. A figure is never below the
// occupancy it stands for.
type PoolStatus struct {
	MetadataUsedBytes, MetadataTotalBytes uint64
	DataUsedBytes, DataTotalBytes         uint64
	DataBlockBytes                        uint64
	// MetadataFreeLowBytes and MetadataFreeHighBytes bound the free metadata:
	// the least and the most the printed percentage leaves free over any
	// metadata size the kernel can address, each counted with its own
	// denominator.
	MetadataFreeLowBytes, MetadataFreeHighBytes uint64
	// MetadataLVBytes is the size LVM records for the metadata volume of the
	// pool, which the commands on it change and are checked against.
	MetadataLVBytes uint64
	// DataPercent and MetadataPercent are the percentages LVM printed.
	DataPercent, MetadataPercent Percent
	Mode                         string
	NeedsCheck                   bool
}

// The modes of a thin pool, from the health LVM reports for it in lv_attr.
const (
	// ModeWrite is a pool that takes writes.
	ModeWrite = "rw"
	// ModeReadOnly is a pool whose metadata turned read-only (health M).
	ModeReadOnly = "ro"
	// ModeOutOfDataSpace is a pool out of data space (health D).
	ModeOutOfDataSpace = "out_of_data_space"
	// ModeFail is a pool the kernel has failed (health F): LVM reports so
	// both when the kernel status of the pool is "Fail" and when it cannot be
	// read ("Error"), and prints no figures for it. Such a pool is measured,
	// not unmeasured: what it says is that the pool needs a repair.
	ModeFail = "fail"
)

// Failed reports a pool the kernel has failed. It has no figures.
func (p PoolStatus) Failed() bool { return p.Mode == ModeFail }

type PoolKey struct{ VG, Pool string }

// Volume is a thin volume of a pool. UsedBytes, when set, is the upper bound
// of the chunks the volume maps, and Percent the percentage LVM printed for it,
// of its size rounded up to whole chunks; an unmeasured volume has no
// UsedBytes.
type Volume struct {
	LV        internal.LVData
	UsedBytes *uint64
	// UsedLowBytes is the lower bound of the chunks the volume maps, set with
	// UsedBytes.
	UsedLowBytes uint64
	Percent      Percent
}
type Pool struct {
	LV      internal.LVData
	Active  bool
	Status  PoolStatus
	Error   string
	Volumes map[string]Volume
}
type Pass struct {
	ID             uint64
	Started, Ended time.Time
	Pools          map[PoolKey]Pool
}

// Publisher is implemented by status writers. Every publisher receives every
// pass, whatever the others return, so one failing writer neither starves the
// others nor hides their errors. Completion, which readiness observes, is
// recorded only after every publisher that holds readiness has returned no
// error for the same pass: a writer whose work must not hold readiness either
// hands that work off and returns, or is a ReadinessNeutral publisher.
type Publisher interface {
	Publish(context.Context, Pass) error
}

// ReadinessNeutral is implemented by a Publisher that does not hold readiness:
// it acts on the figures of the pass rather than publishes them, so its failure
// leaves the published figures as complete as they were. Its error does not
// keep the pass from completing and is not returned by Measure; the Sampler
// hands it to OnNeutralError under the name ReadinessNeutral returns, for the
// log and the metrics. A Publisher that does not implement it holds readiness.
type ReadinessNeutral interface {
	ReadinessNeutral() string
}

// PassEndObserver is implemented by a Publisher that is told when each pass
// handed to it ended: the time the retry of the pass and the wake interval
// after it count from, once Store records the pass, later than Publish
// returned. The Sampler tells it before it takes another pass or a
// measurement of a pool, and before Measure returns: PassEnded must not wait
// for anything that may be held long, or the pass ends later than the time it
// is told, and the retry and the wake interval come early.
type PassEndObserver interface {
	PassEnded(id uint64, ended time.Time)
}

type Store struct {
	mu                sync.RWMutex
	latest, completed Pass
}

func clonePass(p Pass) Pass {
	out := p
	if p.Pools == nil {
		return out
	}
	out.Pools = make(map[PoolKey]Pool, len(p.Pools))
	for k, pool := range p.Pools {
		vols := make(map[string]Volume, len(pool.Volumes))
		for name, v := range pool.Volumes {
			v.LV.LVSize = v.LV.LVSize.DeepCopy()
			v.LV.ChunkSize = v.LV.ChunkSize.DeepCopy()
			if v.UsedBytes != nil {
				n := *v.UsedBytes
				v.UsedBytes = &n
			}
			vols[name] = v
		}
		pool.LV.LVSize = pool.LV.LVSize.DeepCopy()
		pool.LV.ChunkSize = pool.LV.ChunkSize.DeepCopy()
		pool.Volumes = vols
		out.Pools[k] = pool
	}
	return out
}

func (s *Store) Latest() Pass    { s.mu.RLock(); defer s.mu.RUnlock(); return clonePass(s.latest) }
func (s *Store) Completed() Pass { s.mu.RLock(); defer s.mu.RUnlock(); return clonePass(s.completed) }
func (s *Store) put(p Pass, completed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latest = clonePass(p)
	if completed {
		s.completed = clonePass(p)
	}
}
