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
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestPoolReadbackPreservesOtherGroupsAndRemovalMarkers(t *testing.T) {
	c := New()
	c.StoreLVs([]internal.LVData{{VGName: "one", LVName: "old"}, {VGName: "one", LVName: "removed"}, {VGName: "two", LVName: "keep"}}, bytes.Buffer{})
	c.MarkLVAsRemoved("one", "removed")
	incoming := []internal.LVData{{VGName: "one", LVName: "new", LVSize: resource.MustParse("300Mi")}, {VGName: "one", LVName: "removed"}, {VGName: "two", LVName: "wrong"}}
	c.StoreVGLogicalVolumes("one", incoming)
	require.Nil(t, c.LVSnapshot("one", "old"))
	require.NotNil(t, c.LVSnapshot("two", "keep"))
	require.Nil(t, c.LVSnapshot("two", "wrong"))
	require.False(t, c.LVSnapshot("one", "removed").Exist)
	incoming[0].LVSize.Add(resource.MustParse("1Gi"))
	stored := c.LVSnapshot("one", "new")
	require.Equal(t, int64(300<<20), stored.Data.LVSize.Value())
}

// A list of volumes read under a group name is stored only as the volumes of
// the group the cache holds under that name: a group created again under the
// name after the cache read the old one must not leave the row of the old
// group with the volumes of the new one, nor with none, since the removal of
// a Volume Group decides by both. A list without a single volume proves
// nothing about whose it is. Without a row of the name the list is stored as
// it is: the group is not in the cache yet, and nothing decides by it.
func TestGroupVolumesAreStoredOnlyUnderTheRowOfTheirGroup(t *testing.T) {
	own := []internal.LVData{
		{VGName: "vg", VGUuid: "old", LVName: "pool", LVAttr: "twi-a-tz--"},
		{VGName: "vg", VGUuid: "old", LVName: "thin", LVAttr: "Vwi-a-tz--", PoolName: "pool"},
	}
	held := func(t *testing.T) *Cache {
		t.Helper()
		c := New()
		c.StoreVGs([]internal.VGData{{VGName: "vg", VGUUID: "old"}}, bytes.Buffer{})
		c.StoreLVs(own, bytes.Buffer{})
		return c
	}
	for _, tc := range []struct {
		name string
		lvs  []internal.LVData
	}{
		{"volumes_of_another_group", []internal.LVData{{VGName: "vg", VGUuid: "new", LVName: "foreign", LVAttr: "twi-a-tz--"}}},
		{"no_volumes", nil},
		{"one_volume_of_another_group_among_its_own", append(slices.Clone(own), internal.LVData{VGName: "vg", VGUuid: "new", LVName: "foreign"})},
		{"a_volume_without_the_uuid_of_its_group", []internal.LVData{{VGName: "vg", LVName: "pool", LVAttr: "twi-a-tz--"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := held(t)
			command := time.Now()
			c.MarkVGOutdated("vg", command)
			c.StoreVGLogicalVolumesReadAt("vg", tc.lvs, command.Add(time.Second))
			c.StoreVGReadAt(internal.VGData{VGName: "vg", VGUUID: "old"}, command.Add(time.Second))
			require.NotNil(t, c.LVSnapshot("vg", "pool"), "the volumes of the group the row describes are gone")
			require.NotNil(t, c.LVSnapshot("vg", "thin"), "the volumes of the group the row describes are gone")
			require.Nil(t, c.LVSnapshot("vg", "foreign"), "a volume of another group is stored under the row of the group")
			require.True(t, c.FindVG("vg").Outdated, "a list the cache did not take counts as a read of the volumes of the group")
		})
	}
	t.Run("volumes_of_its_group", func(t *testing.T) {
		c := held(t)
		command := time.Now()
		c.MarkVGOutdated("vg", command)
		c.StoreVGLogicalVolumesReadAt("vg", own[:1], command.Add(time.Second))
		c.StoreVGReadAt(internal.VGData{VGName: "vg", VGUUID: "old"}, command.Add(time.Second))
		require.NotNil(t, c.LVSnapshot("vg", "pool"))
		require.Nil(t, c.LVSnapshot("vg", "thin"), "a volume the read did not find stays in the cache")
		require.False(t, c.FindVG("vg").Outdated)
	})
	t.Run("no_row_of_the_name", func(t *testing.T) {
		c := New()
		c.StoreVGLogicalVolumes("vg", []internal.LVData{{VGName: "vg", VGUuid: "new", LVName: "pool"}})
		require.NotNil(t, c.LVSnapshot("vg", "pool"), "the volumes of a group the cache holds no row of are not stored")
	})
}
