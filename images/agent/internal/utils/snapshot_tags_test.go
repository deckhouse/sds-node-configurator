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

package utils

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The tags are spelled out as LVM lists them: a change of a constant the
// agent reads them by must turn these cases red.
const (
	testManaged = "storage.deckhouse.io/enabled=true"
	testName    = "storage.deckhouse.io/lvmLogicalVolumeSnapshotName=snap"
	testUID     = "storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=uid-1"
)

// The UID tag is read in four cases that ReadValueFromTags does not tell
// apart: the key absent, present once with a value, present with an empty
// value, present more than once. Only the second, with the UID of the
// snapshot, makes the volume its own; only the first, next to the tag of the
// module and the name tag of the snapshot, makes it a volume without UID.
func TestSnapshotVolumeOwnerOf(t *testing.T) {
	for _, tc := range []struct {
		name, tags string
		want       SnapshotVolumeOwner
	}{
		{name: "own", tags: testManaged + "," + testName + "," + testUID, want: SnapshotVolumeOwn},
		{name: "own in another order", tags: testUID + "," + testName + "," + testManaged, want: SnapshotVolumeOwn},
		{name: "no UID tag", tags: testManaged + "," + testName, want: SnapshotVolumeWithoutUID},
		{name: "another UID", tags: testManaged + "," + testName + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=uid-2", want: SnapshotVolumeForeign},
		{name: "empty UID", tags: testManaged + "," + testName + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=", want: SnapshotVolumeForeign},
		{name: "UID key without a value", tags: testManaged + "," + testName + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotUID", want: SnapshotVolumeForeign},
		{name: "own UID and another", tags: testManaged + "," + testName + "," + testUID + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=uid-2", want: SnapshotVolumeForeign},
		{name: "another UID first", tags: testManaged + "," + testName + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=uid-2," + testUID, want: SnapshotVolumeForeign},
		{name: "without the tag of the module", tags: testName + "," + testUID, want: SnapshotVolumeForeign},
		{name: "another name", tags: testManaged + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotName=other," + testUID, want: SnapshotVolumeForeign},
		{name: "two names", tags: testManaged + "," + testName + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotName=other," + testUID, want: SnapshotVolumeForeign},
		{name: "no name tag", tags: testManaged + "," + testUID, want: SnapshotVolumeForeign},
		{name: "a tag that only starts with the UID key", tags: testManaged + "," + testName + ",storage.deckhouse.io/lvmLogicalVolumeSnapshotUIDx=uid-1", want: SnapshotVolumeWithoutUID},
		{name: "no tags", tags: "", want: SnapshotVolumeForeign},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, SnapshotVolumeOwnerOf(tc.tags, "snap", "uid-1"))
			// The reason comes with the decision, from the same reading of
			// the tags: there is one for every volume that is not the
			// snapshot's own, and none for its own.
			owner, why := SnapshotVolumeOwnership(tc.tags, "snap", "uid-1")
			require.Equal(t, tc.want, owner)
			require.Equal(t, tc.want == SnapshotVolumeOwn, why == "", "why: %q", why)
		})
	}
	t.Run("a snapshot without a UID owns no volume", func(t *testing.T) {
		require.Equal(t, SnapshotVolumeForeign, SnapshotVolumeOwnerOf(testManaged+","+testName+",storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=", "snap", ""))
	})
}

// A volume is the volume of a snapshot by either tag of a snapshot, with or
// without a value, with or without the tag of the module; a tag that only
// starts with the name of one is not one.
func TestHasSnapshotTag(t *testing.T) {
	for _, tc := range []struct {
		tags string
		want bool
	}{
		{tags: testManaged + "," + testName, want: true},
		{tags: testName, want: true},
		{tags: testUID, want: true},
		{tags: "storage.deckhouse.io/lvmLogicalVolumeSnapshotName", want: true},
		{tags: "storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=", want: true},
		{tags: testManaged},
		{tags: ""},
		{tags: "storage.deckhouse.io/lvmLogicalVolumeSnapshotNamex=snap"},
		{tags: "x-storage.deckhouse.io/lvmLogicalVolumeSnapshotName=snap"},
	} {
		require.Equal(t, tc.want, HasSnapshotTag(tc.tags), tc.tags)
	}
}

// The creating command tags the volume with all three tags at once.
func TestSnapshotVolumeTags(t *testing.T) {
	require.Equal(t, []string{testManaged, testName, testUID}, SnapshotVolumeTags("snap", "uid-1"))
}
