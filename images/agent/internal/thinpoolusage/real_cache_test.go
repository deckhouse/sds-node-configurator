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
	"bytes"
	"context"
	"fmt"
	"maps"
	"runtime"
	"testing"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
)

// cacheProvider is the provider of the agent over the cache c, as the agent
// assembles it.
func cacheProvider(c *cache.Cache) *LVSProvider {
	return &LVSProvider{Snapshot: func() Snapshot {
		lvs, managed, started := c.MeasurementSnapshot()
		return Snapshot{LVs: lvs, Managed: managed, Started: started}
	}}
}

func TestRealCacheConcurrentSampling(t *testing.T) {
	c := cache.New()
	managed := map[string]struct{}{"vg": {}}
	c.StoreManagedVGs(maps.Keys(managed))
	x := newFixture(t)
	x.s.Provider = cacheProvider(c)

	type writerResult struct {
		pairs int
		err   error
	}
	started, stop := make(chan struct{}), make(chan struct{})
	done := make(chan writerResult, 1)
	go func() {
		result := writerResult{}
		defer func() { done <- result }()
		close(started)
		for {
			select {
			case <-stop:
				if result.pairs >= 5000 {
					return
				}
			default:
			}
			// Each pair inserts and then deletes a real map entry. Keep writing
			// until sampling ends, with at least 10000 StoreLVs updates.
			c.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "changing"}}, bytes.Buffer{})
			lvs, _ := c.GetLVs()
			if len(lvs) != 1 || lvs[0].LVName != "changing" {
				result.err = fmt.Errorf("inserted LV not visible: %v", lvs)
				return
			}
			c.StoreLVs(nil, bytes.Buffer{})
			lvs, _ = c.GetLVs()
			if len(lvs) != 0 {
				result.err = fmt.Errorf("deleted LV still visible: %v", lvs)
				return
			}
			c.StoreManagedVGs(maps.Keys(managed))
			result.pairs++
			runtime.Gosched()
		}
	}()
	t.Cleanup(func() {
		close(stop)
		result := <-done
		if result.err != nil {
			t.Error(result.err)
		}
		if result.pairs < 5000 {
			t.Errorf("only %d insert/delete pairs", result.pairs)
		}
		t.Logf("1000 real-cache sampler passes; %d StoreLVs insertions and %d deletions verified; writer joined", result.pairs, result.pairs)
	})
	<-started
	for i := 0; i < 1000; i++ {
		if err := x.s.Measure(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if got := x.s.Store.Completed(); got.ID != 1000 || len(got.Pools) != 0 {
		t.Fatalf("unexpected completed pass: %+v", got)
	}
}

// lvremove marks a volume removed in the cache, which keeps the entry until the
// next scan. A pass does not take such an entry for a volume of its pool, so it
// neither measures nor publishes a volume that no longer exists.
func TestRealCacheRemovedVolumeIsNotInPass(t *testing.T) {
	c := cache.New()
	c.StoreManagedVGs(maps.Keys(map[string]struct{}{"probeh1": {}}))
	c.StoreLVs(readInterrupted(t, "C-thin-after.txt"), bytes.Buffer{})
	c.MarkLVAsRemoved("probeh1", "s1")
	x := newFixture(t)
	x.s.Provider = cacheProvider(c)
	if err := x.s.Measure(context.Background()); err != nil {
		t.Fatal(err)
	}
	pool := x.s.Store.Latest().Pools[PoolKey{VG: "probeh1", Pool: "pool"}]
	if pool.Error != "" {
		t.Fatalf("pool unmeasured: %s", pool.Error)
	}
	if _, ok := pool.Volumes["s1"]; ok {
		t.Fatal("removed volume taken into the pass")
	}
	if _, ok := pool.Volumes["thin"]; !ok || len(pool.Volumes) != 6 {
		t.Fatalf("volumes of the pool: %+v", pool.Volumes)
	}
}

// The mark of a removed volume takes that volume alone out of the pass: the
// active volume next to it keeps its measurement. Here s2, not measured, is
// removed, and s1, active and measured, stays measured.
func TestRealCacheRemovedVolumeLeavesItsNeighboursMeasured(t *testing.T) {
	c := cache.New()
	c.StoreManagedVGs(maps.Keys(map[string]struct{}{"probeh1": {}}))
	c.StoreLVs(readInterrupted(t, "C-thin-after.txt"), bytes.Buffer{})
	c.MarkLVAsRemoved("probeh1", "s2")
	x := newFixture(t)
	x.s.Provider = cacheProvider(c)
	if err := x.s.Measure(context.Background()); err != nil {
		t.Fatal(err)
	}
	pool := x.s.Store.Latest().Pools[PoolKey{VG: "probeh1", Pool: "pool"}]
	if _, ok := pool.Volumes["s2"]; ok {
		t.Fatal("removed volume taken into the pass")
	}
	if s1 := pool.Volumes["s1"]; s1.UsedBytes == nil || *s1.UsedBytes == 0 {
		t.Fatalf("the active volume s1 next to the removed one lost its measurement: %+v", s1)
	}
}
