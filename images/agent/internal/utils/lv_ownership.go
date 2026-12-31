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
	"reflect"
	"strings"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// LVOwnership says whether a Logical Volume found under the name an
// LVMLogicalVolume asks for is the one of that resource.
type LVOwnership struct {
	// Own allows the agent to serve, extend and remove the Logical Volume.
	Own bool
	// NeedsTag is set for an own Logical Volume created before the agent tagged
	// them.
	NeedsTag bool
	// Foreign is set when a tag names another owner. Without it, a Logical Volume
	// that is not Own is only not known to be.
	Foreign bool
	// Reason is why the Logical Volume is not Own.
	Reason string
}

// Tagged reports whether the Logical Volume is Own by its tag. Anything that changes
// or copies it needs that; NeedsTag alone is only good for adding the tag.
func (o LVOwnership) Tagged() bool {
	return o.Own && !o.NeedsTag
}

// LLVTag is the LVM tag of the Logical Volumes of the LVMLogicalVolume name.
func LLVTag(name string) string {
	return v1alpha1.LLVNameTag + "=" + name
}

// CheckLVOwnership compares lv with llv. claimants are the LVMLogicalVolumes that
// may name the same Logical Volume; llv itself among them is skipped.
//
// The tag decides. A Logical Volume without one is taken for the volume's own only
// when nothing speaks against it: the resource has been Created with a Logical
// Volume of this kind and of no greater size, and no other resource has been
// Created with the same one.
func CheckLVOwnership(llv *v1alpha1.LVMLogicalVolume, lv *internal.LVData, claimants []v1alpha1.LVMLogicalVolume) LVOwnership {
	// What the cache holds for a Logical Volume the agent has just created.
	if reflect.ValueOf(*lv).IsZero() {
		return LVOwnership{Own: true}
	}

	owners, snapshot := lvOwnerTags(lv.LvTags)
	name := fmt.Sprintf("LV %s of VG %s", lv.LVName, lv.VGName)
	switch {
	case len(owners) == 1 && owners[0] == llv.Name && !snapshot:
		return LVOwnership{Own: true}
	case len(owners) > 0:
		return LVOwnership{Foreign: true, Reason: fmt.Sprintf("%s is tagged as belonging to the LVMLogicalVolume %s", name, strings.Join(owners, ", "))}
	case snapshot:
		return LVOwnership{Foreign: true, Reason: fmt.Sprintf("%s is tagged as belonging to an LVMLogicalVolumeSnapshot", name)}
	}

	doubt := untaggedLVDoubt(llv, lv, claimants)
	if doubt == "" {
		return LVOwnership{Own: true, NeedsTag: true}
	}
	return LVOwnership{Reason: fmt.Sprintf("%s has no %s tag, and %s. If it is the volume of this resource, run on the node: lvchange --addtag %s %s/%s",
		name, v1alpha1.LLVNameTag, doubt, LLVTag(llv.Name), lv.VGName, lv.LVName)}
}

func untaggedLVDoubt(llv *v1alpha1.LVMLogicalVolume, lv *internal.LVData, claimants []v1alpha1.LVMLogicalVolume) string {
	if !WasLLVCreated(llv) {
		return "this resource did not create it"
	}
	if !LVMatchesLLV(llv, lv) {
		return "it does not match the volume: its type, thin pool or allocation is different"
	}
	if lv.LVSize.Cmp(llv.Status.ActualSize) < 0 {
		return fmt.Sprintf("it does not match the volume: its size %s is less than the recorded %s", lv.LVSize.String(), llv.Status.ActualSize.String())
	}
	for i := range claimants {
		other := &claimants[i]
		if other.Name != llv.Name &&
			other.Spec.LVMVolumeGroupName == llv.Spec.LVMVolumeGroupName &&
			other.Spec.ActualLVNameOnTheNode == llv.Spec.ActualLVNameOnTheNode &&
			WasLLVCreated(other) {
			return fmt.Sprintf("the LVMLogicalVolume %s claims it too", other.Name)
		}
	}
	return ""
}

// IsLVOfSnapshot reports whether lv is tagged as the one of the
// LVMLogicalVolumeSnapshot name.
func IsLVOfSnapshot(name string, lv *internal.LVData) bool {
	_, owner := ReadValueFromTags(lv.LvTags, v1alpha1.LLVSNameTag)
	return owner != "" && owner == name
}

// WasLLVCreated reports whether the resource has ever been recorded as Created:
// the size and the location are written together with that phase and stay.
func WasLLVCreated(llv *v1alpha1.LVMLogicalVolume) bool {
	return llv.Status != nil && (llv.Status.ActualVGNameOnTheNode != "" || !llv.Status.ActualSize.IsZero())
}

func lvOwnerTags(tags string) (llvs []string, snapshot bool) {
	for _, tag := range strings.Split(tags, ",") {
		key, value, _ := strings.Cut(strings.TrimSpace(tag), "=")
		switch key {
		case v1alpha1.LLVNameTag:
			llvs = append(llvs, value)
		case v1alpha1.LLVSNameTag, v1alpha1.LLVSUIDTag:
			snapshot = true
		}
	}
	return llvs, snapshot
}

// LVMatchesLLV reports whether lv is of the kind llv describes. It says nothing of
// whose lv is. Attributes that are not known are no evidence against it.
func LVMatchesLLV(llv *v1alpha1.LVMLogicalVolume, lv *internal.LVData) bool {
	if !IsLVAttrKnown(lv.LVAttr) {
		return true
	}

	switch llv.Spec.Type {
	case internal.Thin:
		return llv.Spec.Thin != nil && lv.PoolName == llv.Spec.Thin.PoolName
	case internal.Thick:
		return IsLVThick(lv.LVAttr) && IsLVContiguous(lv.LVAttr) == IsLLVContiguous(llv)
	}

	return true
}

// IsLLVContiguous reports whether llv asks for a contiguous thick volume.
func IsLLVContiguous(llv *v1alpha1.LVMLogicalVolume) bool {
	return llv.Spec.Thick != nil && llv.Spec.Thick.Contiguous != nil && *llv.Spec.Thick.Contiguous
}
