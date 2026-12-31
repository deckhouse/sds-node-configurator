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
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestPoolSnapshotDuringScan(t *testing.T) {
	c := New()
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for i := 0; i < 2000; i++ {
			c.StoreVGs([]internal.VGData{{VGName: "vg", VGFree: resource.MustParse("1Gi")}}, bytes.Buffer{})
			c.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "pool", LVSize: resource.MustParse("2Gi"), ChunkSize: resource.MustParse("128Ki")}}, bytes.Buffer{})
		}
	}()
	for i := 0; i < 2000; i++ {
		c.PoolSnapshot()
		c.GetVGs()
		c.FindVG("vg")
	}
	workers.Wait()
	lvs, vgs := c.PoolSnapshot()
	lvs[0].ChunkSize.Add(resource.MustParse("1Mi"))
	vgs[0].VGFree.Add(resource.MustParse("1Gi"))
	freshLVs, freshVGs := c.PoolSnapshot()
	if freshLVs[0].ChunkSize.Value() != 128<<10 || freshVGs[0].VGFree.Value() != 1<<30 {
		t.Fatal("snapshot aliases cached quantities")
	}
	t.Log("2000 scan updates and 2000 snapshots completed; returned quantities are independent")
}

func TestPoolSnapshotMatchesScanEnumeration(t *testing.T) {
	c := New()
	c.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "retained"}}, bytes.Buffer{})
	c.MarkLVAsRemoved("vg", "retained")
	scanned, _ := c.GetLVs()
	snapshot, _ := c.PoolSnapshot()
	if len(scanned) != 1 || len(snapshot) != len(scanned) || snapshot[0].LVName != scanned[0].LVName {
		t.Fatalf("snapshot changed scan enumeration: scan=%+v snapshot=%+v", scanned, snapshot)
	}
}

func TestPoolSnapshotOwnsEveryQuantity(t *testing.T) {
	// Decimal-backed quantities share storage when copied by assignment. Force
	// that representation for every Quantity in LVData and VGData.
	quantity := func() resource.Quantity {
		q := resource.MustParse("4Mi")
		q.AsDec()
		return q
	}
	c := New()
	c.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "pool", LVSize: quantity(), ChunkSize: quantity()}}, bytes.Buffer{})
	c.StoreVGs([]internal.VGData{{VGName: "vg", VGFree: quantity(), VGSize: quantity(), VGExtentSize: quantity()}}, bytes.Buffer{})
	lvs, vgs := c.PoolSnapshot()
	for _, q := range []*resource.Quantity{&lvs[0].LVSize, &lvs[0].ChunkSize, &vgs[0].VGFree, &vgs[0].VGSize, &vgs[0].VGExtentSize} {
		q.Add(resource.MustParse("4Mi"))
	}
	lvs, vgs = c.PoolSnapshot()
	for name, q := range map[string]resource.Quantity{"LVSize": lvs[0].LVSize, "ChunkSize": lvs[0].ChunkSize, "VGFree": vgs[0].VGFree, "VGSize": vgs[0].VGSize, "VGExtentSize": vgs[0].VGExtentSize} {
		if q.Cmp(resource.MustParse("4Mi")) != 0 {
			t.Errorf("snapshot aliases cached %s: %s bytes", name, q.AsDec())
		}
	}
	t.Log("all 5 LVData/VGData quantities keep independent decimal storage")
}
