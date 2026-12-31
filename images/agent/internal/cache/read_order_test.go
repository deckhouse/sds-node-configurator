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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func readOrderGroup(free string) internal.VGData {
	return internal.VGData{VGName: "vg", VGUUID: "uuid", VGFree: resource.MustParse(free)}
}

func readOrderVolumes(metadata string) []internal.LVData {
	return []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: resource.MustParse(metadata)}}
}

func cachedFree(t *testing.T, c *Cache) (string, bool) {
	t.Helper()
	_, vgs := c.PoolSnapshot()
	require.Len(t, vgs, 1)
	return vgs[0].VGFree.String(), vgs[0].Outdated
}

func cachedMetadata(t *testing.T, c *Cache) string {
	t.Helper()
	lv := c.LVSnapshot("vg", "[pool_tmeta]")
	require.NotNil(t, lv)
	return lv.Data.LVSize.String()
}

// A scan stores what it read when it read it, and a read made after a command
// stores what the command left. Whichever is stored last, the cache keeps the
// later read of a group: a scan that read the group before a command and
// stores it after the read that followed the command does not bring back what
// the command changed, and a scan that read the group after that read
// replaces it. Between the command and the read after it the group is
// outdated: its free space and the sizes of its volumes are not known.
func TestCacheKeepsTheLaterReadOfAGroup(t *testing.T) {
	start := time.Now()
	at := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	t.Run("scan_read_before_the_command_stored_after_the_readback", func(t *testing.T) {
		c := New()
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("12Mi")}, bytes.Buffer{}, at(0))
		c.StoreLVsReadAt(readOrderVolumes("128Mi"), bytes.Buffer{}, at(0))
		// The scan reads at 1, the command ends at 2, its readback reads
		// at 3, and the scan stores last.
		c.MarkVGOutdated("vg", at(2))
		free, outdated := cachedFree(t, c)
		require.Equal(t, "12Mi", free)
		require.True(t, outdated, "between the command and the read after it the group is outdated")
		c.StoreVGLogicalVolumesReadAt("vg", readOrderVolumes("132Mi"), at(3))
		c.StoreVGReadAt(readOrderGroup("4Mi"), at(3))
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("12Mi")}, bytes.Buffer{}, at(1))
		c.StoreLVsReadAt(readOrderVolumes("128Mi"), bytes.Buffer{}, at(1))
		free, outdated = cachedFree(t, c)
		require.Equal(t, "4Mi", free, "a scan read before the command brought back the free space the command took")
		require.False(t, outdated)
		require.Equal(t, "132Mi", cachedMetadata(t, c), "a scan read before the command brought back the volume the command grew")
	})
	t.Run("scan_read_after_the_readback", func(t *testing.T) {
		c := New()
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("12Mi")}, bytes.Buffer{}, at(0))
		c.StoreLVsReadAt(readOrderVolumes("128Mi"), bytes.Buffer{}, at(0))
		c.MarkVGOutdated("vg", at(2))
		c.StoreVGLogicalVolumesReadAt("vg", readOrderVolumes("132Mi"), at(3))
		c.StoreVGReadAt(readOrderGroup("4Mi"), at(3))
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("8Mi")}, bytes.Buffer{}, at(4))
		c.StoreLVsReadAt(readOrderVolumes("136Mi"), bytes.Buffer{}, at(4))
		free, outdated := cachedFree(t, c)
		require.Equal(t, "8Mi", free)
		require.False(t, outdated)
		require.Equal(t, "136Mi", cachedMetadata(t, c))
	})
	t.Run("readback_failed_scan_read_before_the_command", func(t *testing.T) {
		c := New()
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("12Mi")}, bytes.Buffer{}, at(0))
		c.StoreLVsReadAt(readOrderVolumes("128Mi"), bytes.Buffer{}, at(0))
		c.MarkVGOutdated("vg", at(2))
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("12Mi")}, bytes.Buffer{}, at(1))
		c.StoreLVsReadAt(readOrderVolumes("128Mi"), bytes.Buffer{}, at(1))
		_, outdated := cachedFree(t, c)
		require.True(t, outdated, "a scan read before the command made the group current")
	})
	t.Run("only_the_row_read_after_the_command", func(t *testing.T) {
		c := New()
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("12Mi")}, bytes.Buffer{}, at(0))
		c.StoreLVsReadAt(readOrderVolumes("128Mi"), bytes.Buffer{}, at(0))
		c.MarkVGOutdated("vg", at(2))
		c.StoreVGReadAt(readOrderGroup("4Mi"), at(3))
		free, outdated := cachedFree(t, c)
		require.Equal(t, "4Mi", free)
		require.True(t, outdated, "the volumes of the group are still those from before the command")
		c.StoreVGLogicalVolumesReadAt("vg", readOrderVolumes("132Mi"), at(5))
		_, outdated = cachedFree(t, c)
		require.False(t, outdated)
	})
	t.Run("the_group_gone_from_a_later_scan", func(t *testing.T) {
		c := New()
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("12Mi")}, bytes.Buffer{}, at(0))
		c.MarkVGOutdated("vg", at(2))
		c.StoreVGsReadAt(nil, bytes.Buffer{}, at(4))
		_, vgs := c.PoolSnapshot()
		require.Empty(t, vgs)
		c.StoreVGsReadAt([]internal.VGData{readOrderGroup("16Mi")}, bytes.Buffer{}, at(5))
		c.StoreLVsReadAt(readOrderVolumes("128Mi"), bytes.Buffer{}, at(5))
		free, outdated := cachedFree(t, c)
		require.Equal(t, "16Mi", free)
		require.False(t, outdated, "a group created again under the name inherits no mark")
	})
}
