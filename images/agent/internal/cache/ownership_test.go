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

package cache

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// ownershipRounds is the number of iterations each side of a concurrent test
// runs. The tests rely on the race detector (go test -race) to flag an
// unsynchronized access; without it they still check the deterministic
// ownership assertions.
const ownershipRounds = 2000

// runConcurrently starts every function in its own goroutine, releases them
// together and waits until all of them return.
func runConcurrently(t *testing.T, fns ...func()) {
	t.Helper()
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	for _, fn := range fns {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			fn()
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
}

func TestFindLVExistFlagIsNotSharedWithMarkLVAsRemoved(t *testing.T) {
	c := New()
	c.AddLV("vg", "lv")

	runConcurrently(t,
		func() {
			for i := 0; i < ownershipRounds; i++ {
				c.MarkLVAsRemoved("vg", "lv")
			}
		},
		func() {
			// The callers of FindLV read Exist after the lookup returned, that is,
			// outside the cache lock.
			for i := 0; i < ownershipRounds; i++ {
				if lv := c.FindLV("vg", "lv"); lv != nil {
					_ = lv.Exist
				}
			}
		},
	)
}

func TestFindLVResultDoesNotChangeAfterLaterMark(t *testing.T) {
	c := New()
	c.AddLV("vg", "lv")

	held := c.FindLV("vg", "lv")
	if held == nil || !held.Exist {
		t.Fatal("expected a present entry")
	}
	c.MarkLVAsRemoved("vg", "lv")
	if !held.Exist {
		t.Fatal("an observation returned by FindLV changed when the entry was marked as removed later")
	}
	if now := c.FindLV("vg", "lv"); now == nil || now.Exist {
		t.Fatal("a new lookup must see the entry as removed")
	}
}

func TestFindLVResultIsOwnedByCaller(t *testing.T) {
	c := New()
	c.StoreLVs([]internal.LVData{{
		VGName: "vg", LVName: "lv", LVSize: *resource.NewQuantity(1<<30, resource.BinarySI),
	}}, bytes.Buffer{})

	held := c.FindLV("vg", "lv")
	if held == nil {
		t.Fatal("expected the stored entry")
	}
	held.Data.LVName = "changed by the caller"
	held.Data.LVSize.Add(*resource.NewQuantity(1, resource.BinarySI))
	held.Exist = false

	again := c.FindLV("vg", "lv")
	if again == nil || again.Data.LVName != "lv" || again.Data.LVSize.Value() != 1<<30 || !again.Exist {
		t.Fatalf("a caller changed the cache entry through the returned value: %+v", again)
	}
}

// Quantity.String caches its result in the receiver when the cached string is
// empty, so formatting a size is a write. Two callers formatting the size of the
// same entry must not write to the same memory.
func TestFindLVQuantityFormattingDoesNotRace(t *testing.T) {
	c := New()
	lvs := make([]internal.LVData, ownershipRounds)
	for i := range lvs {
		lvs[i] = internal.LVData{
			VGName: "vg", LVName: fmt.Sprintf("lv-%d", i), LVSize: *resource.NewQuantity(1<<30, resource.BinarySI),
		}
	}
	c.StoreLVs(lvs, bytes.Buffer{})

	format := func() {
		for i := range lvs {
			if lv := c.FindLV("vg", lvs[i].LVName); lv != nil {
				_ = lv.Data.LVSize.String()
			}
		}
	}
	runConcurrently(t, format, format)
}

func TestStoreAndGetDevicesAreSynchronized(t *testing.T) {
	c := New()
	device := func(i int) internal.Device {
		return internal.Device{Name: "/dev/sda", Size: *resource.NewQuantity(int64(i), resource.BinarySI)}
	}
	runConcurrently(t,
		func() {
			for i := 0; i < ownershipRounds; i++ {
				var stdErr bytes.Buffer
				stdErr.WriteString("device warning")
				c.StoreDevices([]internal.Device{device(i), device(i + 1)}, stdErr)
			}
		},
		func() {
			for i := 0; i < ownershipRounds; i++ {
				devices, stdErr := c.GetDevices()
				if n := len(devices); n != 0 && n != 2 {
					t.Errorf("got a torn device snapshot of %d entries", n)
					return
				}
				_ = stdErr.String()
			}
		},
	)
}

func TestStoreAndGetPVsAreSynchronized(t *testing.T) {
	c := New()
	pv := func(i int) internal.PVData {
		return internal.PVData{PVName: "/dev/sda", PVSize: *resource.NewQuantity(int64(i), resource.BinarySI)}
	}
	runConcurrently(t,
		func() {
			for i := 0; i < ownershipRounds; i++ {
				var stdErr bytes.Buffer
				stdErr.WriteString("pv warning")
				c.StorePVs([]internal.PVData{pv(i), pv(i + 1)}, stdErr)
			}
		},
		func() {
			for i := 0; i < ownershipRounds; i++ {
				pvs, stdErr := c.GetPVs()
				if n := len(pvs); n != 0 && n != 2 {
					t.Errorf("got a torn PV snapshot of %d entries", n)
					return
				}
				_ = stdErr.String()
			}
		},
	)
}

// The diagnostics dump runs in the scanner right after it fills the cache, while
// the discovery goroutines may be replacing the same snapshots.
func TestPrintTheCacheConcurrentWithDeviceAndPVUpdates(t *testing.T) {
	c := New()
	log := logger.NewNop()
	runConcurrently(t,
		func() {
			for i := 0; i < ownershipRounds; i++ {
				c.StoreDevices([]internal.Device{{Name: "/dev/sda"}}, *bytes.NewBufferString("device warning"))
				c.StorePVs([]internal.PVData{{PVName: "/dev/sda"}}, *bytes.NewBufferString("pv warning"))
			}
		},
		func() {
			for i := 0; i < ownershipRounds; i++ {
				c.PrintTheCache(log)
			}
		},
	)
}

// PrintTheCache formats the logical volumes it holds while readers copy the
// same entries. Quantity.String writes the formatted string into its receiver,
// so formatting a size held by an entry would race with those copies. Each
// round stores sizes whose string has not been formatted yet. Run with -race.
func TestPrintTheCacheConcurrentWithLVReaders(t *testing.T) {
	c := New()
	log := logger.NewNop()
	for i := 0; i < ownershipRounds; i++ {
		c.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "lv", LVSize: *resource.NewQuantity(int64(i+1)<<20, resource.BinarySI)}}, bytes.Buffer{})
		runConcurrently(t,
			func() { c.PrintTheCache(log) },
			func() { _ = c.FindLV("vg", "lv") },
			func() { _, _ = c.GetLVs() },
		)
	}
}

// The slices handed to Store* belong to the caller: replacing an element after
// the call must not change what the cache holds, and neither must a change to a
// snapshot returned by Get*.
func TestSnapshotsDoNotAliasCallerMemory(t *testing.T) {
	t.Run("devices", func(t *testing.T) {
		c := New()
		stored := []internal.Device{{Name: "/dev/sda"}}
		c.StoreDevices(stored, *bytes.NewBufferString("stored diagnostics"))
		stored[0].Name = "/dev/changed-after-store"

		got, diagnostics := c.GetDevices()
		got[0].Name = "/dev/changed-after-get"
		diagnostics.Reset()
		diagnostics.WriteString("overwritten")

		again, againDiagnostics := c.GetDevices()
		if again[0].Name != "/dev/sda" || againDiagnostics.String() != "stored diagnostics" {
			t.Fatalf("the cache shares memory with its callers: %q, %q", again[0].Name, againDiagnostics.String())
		}
	})
	t.Run("PVs", func(t *testing.T) {
		c := New()
		stored := []internal.PVData{{PVName: "/dev/sda"}}
		c.StorePVs(stored, *bytes.NewBufferString("stored diagnostics"))
		stored[0].PVName = "/dev/changed-after-store"

		got, diagnostics := c.GetPVs()
		got[0].PVName = "/dev/changed-after-get"
		diagnostics.Reset()
		diagnostics.WriteString("overwritten")

		again, againDiagnostics := c.GetPVs()
		if again[0].PVName != "/dev/sda" || againDiagnostics.String() != "stored diagnostics" {
			t.Fatalf("the cache shares memory with its callers: %q, %q", again[0].PVName, againDiagnostics.String())
		}
	})
}

// decimalQuantity is held as an inf.Dec, the representation a Quantity takes once
// a value has been parsed or computed outside int64. A Quantity copied by
// assignment keeps pointing at the same Dec, and Add changes that Dec in place,
// so only a quantity like this one shows whether a copy is deep: on the int64
// representation a shallow copy is indistinguishable from a deep one.
func decimalQuantity(s string) resource.Quantity {
	q := resource.MustParse(s)
	q.AsDec()
	return q
}

// Every way into and out of the cache copies the quantities too. Each case
// changes, through Add, every quantity it got from or gave to the cache, and
// then reads the cache again.
func TestCacheCopiesQuantitiesDeeply(t *testing.T) {
	const size, chunk, free, extent = "1Gi", "64Ki", "512Mi", "4Mi"
	bump := func(qs ...*resource.Quantity) {
		for _, q := range qs {
			q.Add(resource.MustParse("1"))
		}
	}
	vg := func() internal.VGData {
		return internal.VGData{VGName: "vg", VGSize: decimalQuantity(size), VGFree: decimalQuantity(free), VGExtentSize: decimalQuantity(extent)}
	}
	lv := func() internal.LVData {
		return internal.LVData{VGName: "vg", LVName: "lv", LVSize: decimalQuantity(size), ChunkSize: decimalQuantity(chunk)}
	}
	filled := func() *Cache {
		c := New()
		c.StoreDevices([]internal.Device{{Name: "/dev/sda", Size: decimalQuantity(size)}}, bytes.Buffer{})
		c.StorePVs([]internal.PVData{{PVName: "/dev/sda", PVSize: decimalQuantity(size)}}, bytes.Buffer{})
		c.StoreVGs([]internal.VGData{vg()}, bytes.Buffer{})
		c.StoreLVs([]internal.LVData{lv()}, bytes.Buffer{})
		return c
	}
	equal := func(t *testing.T, what string, got resource.Quantity, want string) {
		t.Helper()
		if got.Cmp(resource.MustParse(want)) != 0 {
			t.Fatalf("%s is %s, want %s: a caller changed the cache through a shared quantity", what, got.String(), want)
		}
	}
	unchanged := func(t *testing.T, c *Cache) {
		t.Helper()
		devices, _ := c.GetDevices()
		equal(t, "device size", devices[0].Size, size)
		pvs, _ := c.GetPVs()
		equal(t, "PV size", pvs[0].PVSize, size)
		vgs, _ := c.GetVGs()
		equal(t, "VG size", vgs[0].VGSize, size)
		equal(t, "VG free", vgs[0].VGFree, free)
		equal(t, "VG extent", vgs[0].VGExtentSize, extent)
		lvs, _ := c.GetLVs()
		equal(t, "LV size", lvs[0].LVSize, size)
		equal(t, "LV chunk", lvs[0].ChunkSize, chunk)
	}
	cases := map[string]func(*Cache){
		"StoreDevices": func(c *Cache) {
			stored := []internal.Device{{Name: "/dev/sda", Size: decimalQuantity(size)}}
			c.StoreDevices(stored, bytes.Buffer{})
			bump(&stored[0].Size)
		},
		"GetDevices": func(c *Cache) {
			got, _ := c.GetDevices()
			bump(&got[0].Size)
		},
		"StorePVs": func(c *Cache) {
			stored := []internal.PVData{{PVName: "/dev/sda", PVSize: decimalQuantity(size)}}
			c.StorePVs(stored, bytes.Buffer{})
			bump(&stored[0].PVSize)
		},
		"GetPVs": func(c *Cache) {
			got, _ := c.GetPVs()
			bump(&got[0].PVSize)
		},
		"StoreVGs": func(c *Cache) {
			stored := []internal.VGData{vg()}
			c.StoreVGs(stored, bytes.Buffer{})
			bump(&stored[0].VGSize, &stored[0].VGFree, &stored[0].VGExtentSize)
		},
		"GetVGs": func(c *Cache) {
			got, _ := c.GetVGs()
			bump(&got[0].VGSize, &got[0].VGFree, &got[0].VGExtentSize)
		},
		"FindVG": func(c *Cache) {
			got := c.FindVG("vg")
			bump(&got.VGSize, &got.VGFree, &got.VGExtentSize)
		},
		"StoreLVs": func(c *Cache) {
			stored := []internal.LVData{lv()}
			c.StoreLVs(stored, bytes.Buffer{})
			bump(&stored[0].LVSize, &stored[0].ChunkSize)
		},
		"StoreVGLogicalVolumes": func(c *Cache) {
			stored := []internal.LVData{lv()}
			c.StoreVGLogicalVolumes("vg", stored)
			bump(&stored[0].LVSize, &stored[0].ChunkSize)
		},
		"GetLVs": func(c *Cache) {
			got, _ := c.GetLVs()
			bump(&got[0].LVSize, &got[0].ChunkSize)
		},
		"FindLV": func(c *Cache) {
			got := c.FindLV("vg", "lv")
			bump(&got.Data.LVSize, &got.Data.ChunkSize)
		},
		"LVSnapshot": func(c *Cache) {
			got := c.LVSnapshot("vg", "lv")
			bump(&got.Data.LVSize, &got.Data.ChunkSize)
		},
		"PoolSnapshot": func(c *Cache) {
			lvs, vgs := c.PoolSnapshot()
			bump(&lvs[0].LVSize, &lvs[0].ChunkSize, &vgs[0].VGSize, &vgs[0].VGFree, &vgs[0].VGExtentSize)
		},
	}
	t.Logf("%d ways into and out of the cache", len(cases))
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			c := filled()
			change(c)
			unchanged(t, c)
		})
	}
}
