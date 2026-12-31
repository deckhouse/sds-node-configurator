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
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/types"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// SnapshotVolumeTags are the tags the creating lvcreate puts on the volume of
// the snapshot name whose UID is uid: the tag of the module, the name tag and
// the UID tag, all in the one command, so that no volume of a snapshot exists
// with the name tag and without the UID tag.
func SnapshotVolumeTags(name string, uid types.UID) []string {
	return []string{internal.LVMTags[0], v1alpha1.LLVSNameTag + "=" + name, SnapshotUIDTag(uid)}
}

// SnapshotUIDTag is the UID tag of the volume of the snapshot whose UID is uid.
func SnapshotUIDTag(uid types.UID) string {
	return v1alpha1.LLVSUIDTag + "=" + string(uid)
}

// HasSnapshotTag reports whether tags, the comma-separated tags of a logical
// volume, carry a tag of the volume of an LVMLogicalVolumeSnapshot: the name
// tag or the UID tag, with any value or none. Only the name of the tag is
// read, whole: the tag of the module does not have to be there, unlike for
// ReadValueFromTags, and a value, even an empty one, does not matter. Such a
// volume is the volume of a snapshot whatever else it carries.
func HasSnapshotTag(tags string) bool {
	for _, tag := range strings.Split(tags, ",") {
		switch name, _, _ := strings.Cut(strings.TrimSpace(tag), "="); name {
		case v1alpha1.LLVSNameTag, v1alpha1.LLVSUIDTag:
			return true
		}
	}
	return false
}

// tagValues returns the values of the tags named key in tags, in their order,
// one for every such tag: none when the key is absent, an empty one for a tag
// with an empty value or with no "=" at all. Unlike ReadValueFromTags it tells
// an absent key from an empty value and a key present once from one present
// more than once.
func tagValues(tags, key string) []string {
	var values []string
	for _, tag := range strings.Split(tags, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(tag), "=")
		if name == key {
			values = append(values, value)
		}
	}
	return values
}

// SnapshotVolumeOwner is whose volume the tags of the volume under the name of
// a snapshot say it is.
type SnapshotVolumeOwner int

const (
	// SnapshotVolumeForeign is a volume that is not the snapshot's: it lacks
	// the tag of the module, its name tag is absent, another, empty or present
	// more than once, or its UID tag is another, empty or present more than
	// once.
	SnapshotVolumeForeign SnapshotVolumeOwner = iota
	// SnapshotVolumeOwn is the snapshot's own volume: the tag of the module,
	// the name tag of the snapshot and exactly one UID tag, with its UID.
	SnapshotVolumeOwn
	// SnapshotVolumeWithoutUID carries the tag of the module and the name tag
	// of the snapshot, and no UID tag at all: a volume the agent created before
	// it wrote the UID tag, for this snapshot or for an earlier one of the same
	// name. Its tags do not tell which.
	SnapshotVolumeWithoutUID
)

// SnapshotVolumeOwnerOf decides whose volume tags, the tags of the volume
// under the name of the snapshot name whose UID is uid, say it is. It is the
// one decision on the volume of a snapshot for every path that takes, removes
// or restores from it. A snapshot without a UID owns no volume.
func SnapshotVolumeOwnerOf(tags, name string, uid types.UID) SnapshotVolumeOwner {
	owner, _ := SnapshotVolumeOwnership(tags, name, uid)
	return owner
}

// SnapshotVolumeOwnership is SnapshotVolumeOwnerOf with why: for a volume
// that is not the snapshot's own, which of its tags decides so, as a clause
// that starts with "it" and names the tags; "" for the snapshot's own volume.
// The clause comes from the same reading of the tags as the decision, so a
// reason built on it says nothing the decision did not rest on: of a volume
// with the name tag twice it does not say whose the first one makes it.
func SnapshotVolumeOwnership(tags, name string, uid types.UID) (owner SnapshotVolumeOwner, why string) {
	untagged := func(lacks string) string {
		return fmt.Sprintf("it is not tagged as the volume of any LVMLogicalVolumeSnapshot: %s (the agent tags the volume of %s with %s)", lacks, name, spellTags(SnapshotVolumeTags(name, uid)))
	}
	if !HasManagedTag(tags) {
		return SnapshotVolumeForeign, untagged(fmt.Sprintf("it does not carry %s, without which no tag of a snapshot counts", internal.LVMTags[0]))
	}
	names := tagValues(tags, v1alpha1.LLVSNameTag)
	switch {
	case len(names) == 0:
		return SnapshotVolumeForeign, untagged("it carries no tag " + v1alpha1.LLVSNameTag)
	case len(names) > 1:
		return SnapshotVolumeForeign, fmt.Sprintf("it carries the tag %s more than once (%s), so its tags do not tell whose volume it is", v1alpha1.LLVSNameTag, spellValues(v1alpha1.LLVSNameTag, names))
	case names[0] != name && names[0] == "":
		return SnapshotVolumeForeign, untagged(fmt.Sprintf("its tag %s names none", v1alpha1.LLVSNameTag))
	case names[0] != name:
		return SnapshotVolumeForeign, fmt.Sprintf("it is the volume of LVMLogicalVolumeSnapshot %[1]s (tag %[2]s=%[1]s), not of %[3]s", names[0], v1alpha1.LLVSNameTag, name)
	}
	named := v1alpha1.LLVSNameTag + "=" + name
	uids := tagValues(tags, v1alpha1.LLVSUIDTag)
	switch {
	case len(uids) == 0:
		return SnapshotVolumeWithoutUID, fmt.Sprintf("it carries the tag %s but not %s, so it is not confirmed to be the volume of this LVMLogicalVolumeSnapshot rather than of an earlier one of the same name", named, SnapshotUIDTag(uid))
	case len(uids) > 1:
		return SnapshotVolumeForeign, fmt.Sprintf("it carries the tag %s, but the UID tag more than once (%s), not %s alone", named, spellValues(v1alpha1.LLVSUIDTag, uids), SnapshotUIDTag(uid))
	case uids[0] == "":
		return SnapshotVolumeForeign, fmt.Sprintf("it carries the tag %s, but its UID tag is empty (%s=), not %s", named, v1alpha1.LLVSUIDTag, SnapshotUIDTag(uid))
	case uids[0] != string(uid):
		return SnapshotVolumeForeign, fmt.Sprintf("it carries the tag %s, but its UID tag is %s=%s, not %s: it is the volume of another LVMLogicalVolumeSnapshot of the same name", named, v1alpha1.LLVSUIDTag, uids[0], SnapshotUIDTag(uid))
	}
	return SnapshotVolumeOwn, ""
}

// spellTags lists tags as a reason gives them: "a, b and c".
func spellTags(tags []string) string {
	if len(tags) < 2 {
		return strings.Join(tags, "")
	}
	return strings.Join(tags[:len(tags)-1], ", ") + " and " + tags[len(tags)-1]
}

// spellValues lists the tags of key with values, in their order: "key=a, key=b".
func spellValues(key string, values []string) string {
	tags := make([]string, len(values))
	for i, value := range values {
		tags[i] = key + "=" + value
	}
	return strings.Join(tags, ", ")
}

// SnapshotHasOtherName requires an unambiguous owner before releasing an unplaced snapshot.
func SnapshotHasOtherName(tags, name string) bool {
	names := tagValues(tags, v1alpha1.LLVSNameTag)
	return len(names) == 1 && names[0] != "" && names[0] != name
}
