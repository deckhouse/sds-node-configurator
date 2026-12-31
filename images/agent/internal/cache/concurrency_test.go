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
	"runtime"
	"testing"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestPrintCacheConcurrentLVUpdates(t *testing.T) {
	c := New()
	c.AddLV("vg", "changing")
	started, stop := make(chan struct{}), make(chan struct{})
	done := make(chan int, 1)
	go func() {
		writes := 0
		defer func() { done <- writes }()
		close(started)
		for {
			select {
			case <-stop:
				if writes >= 10000 {
					return
				}
			default:
			}
			c.MarkLVAsRemoved("vg", "changing")
			writes++
			runtime.Gosched()
		}
	}()
	t.Cleanup(func() {
		close(stop)
		writes := <-done
		t.Logf("1000 cache dumps concurrent with %d LV updates; writer joined", writes)
	})
	<-started
	log := logger.NewNop()
	for i := 0; i < 1000; i++ {
		c.PrintTheCache(log)
	}
}

func TestMarkLVAsRemovedAfterConcurrentPruning(t *testing.T) {
	for _, mutation := range []string{"scanner", "command readback"} {
		t.Run(mutation, func(t *testing.T) {
			c := New()
			c.StoreLVs([]internal.LVData{{VGName: "vg", LVName: "removed"}, {VGName: "other", LVName: "keep"}}, bytes.Buffer{})
			lookup, pruned := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(pruned)
				<-lookup
				if mutation == "scanner" {
					c.StoreLVs([]internal.LVData{{VGName: "other", LVName: "keep"}}, bytes.Buffer{})
				} else {
					c.StoreVGLogicalVolumes("vg", nil)
				}
			}()
			// Both deletion callers look up the entry before marking it. Force
			// real inventory pruning into the interval between those operations.
			found := c.FindLV("vg", "removed") != nil
			close(lookup)
			<-pruned
			if !found || c.LVSnapshot("vg", "removed") != nil {
				t.Fatal("expected a positive caller lookup followed by actual pruning")
			}
			defer func() {
				if failure := recover(); failure != nil {
					t.Errorf("marking the already pruned LV panicked: %v", failure)
				}
			}()
			c.MarkLVAsRemoved("vg", "removed")
			c.MarkLVAsRemoved("vg", "removed")
			if c.LVSnapshot("vg", "removed") != nil || c.LVSnapshot("other", "keep") == nil {
				t.Fatal("marking absence changed the cache topology")
			}
		})
	}
}

func TestMarkLVAsRemovedPresentAndAbsent(t *testing.T) {
	c := New()
	c.AddLV("vg", "lv")
	c.MarkLVAsRemoved("vg", "lv")
	c.MarkLVAsRemoved("vg", "lv")
	if entry := c.LVSnapshot("vg", "lv"); entry == nil || entry.Exist {
		t.Fatal("present entry must remain marked as removed")
	}
	c.MarkLVAsRemoved("vg", "absent")
	if c.LVSnapshot("vg", "absent") != nil {
		t.Fatal("marking absence created a placeholder")
	}
}
