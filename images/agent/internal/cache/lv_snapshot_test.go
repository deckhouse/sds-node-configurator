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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLVSnapshotIsStable(t *testing.T) {
	c := New()
	require.Nil(t, c.LVSnapshot("vg", "missing"))
	c.AddLV("vg", "lv")
	before := c.LVSnapshot("vg", "lv")
	require.True(t, before.Exist)
	c.MarkLVAsRemoved("vg", "lv")
	require.True(t, before.Exist, "a later deletion cannot mutate an observation outside the cache lock")
	require.False(t, c.LVSnapshot("vg", "lv").Exist)
	c.AddLV("vg", "lv")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			c.MarkLVAsRemoved("vg", "lv")
		}
	}()
	for i := 0; i < 1000; i++ {
		_ = c.LVSnapshot("vg", "lv").Exist
	}
	<-done
	t.Log("checked missing, placeholder, stable removal flag and concurrent observations")
}
