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

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestCheckLVOwnership(t *testing.T) {
	const otherTag = "example.com/team=db"
	size := resource.MustParse("1Gi")
	newLLV := func(name, lvgName string, created bool) v1alpha1.LVMLogicalVolume {
		llv := v1alpha1.LVMLogicalVolume{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       v1alpha1.LVMLogicalVolumeSpec{ActualLVNameOnTheNode: "lv", LVMVolumeGroupName: lvgName, Type: internal.Thick},
		}
		if created {
			llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseCreated, ActualSize: size}
		}
		return llv
	}
	thick := func(tags string) internal.LVData {
		return internal.LVData{LVName: "lv", VGName: "vg", LVAttr: "-wi-a-----", LVSize: size, LvTags: tags}
	}
	created, fresh := newLLV("mine", "lvg", true), newLLV("mine", "lvg", false)
	other, otherFresh, elsewhere := newLLV("other", "lvg", true), newLLV("other", "lvg", false), newLLV("other", "lvg-2", true)
	small, thin := thick(""), thick("")
	small.LVSize = resource.MustParse("512Mi")
	thin.LVAttr, thin.PoolName = "Vwi-a-tz--", "pool"
	converted := thin
	converted.LvTags = LLVTag("mine")

	for _, tc := range []struct {
		name       string
		llv        v1alpha1.LVMLogicalVolume
		lv         internal.LVData
		claimants  []v1alpha1.LVMLogicalVolume
		want       LVOwnership
		wantReason string
	}{
		{name: "just created by the agent", llv: fresh, want: LVOwnership{Own: true}},
		{name: "own tag", llv: created, lv: thick(LLVTag("mine")), want: LVOwnership{Own: true}},
		{name: "own tag, status lost", llv: fresh, lv: thick(otherTag + "," + LLVTag("mine")), want: LVOwnership{Own: true}},
		{name: "own tag, status lost, type changed", llv: fresh, lv: converted, want: LVOwnership{Own: true}},
		{name: "tag of a name that only starts alike", llv: created, lv: thick(LLVTag("mine-2")), want: LVOwnership{Foreign: true}, wantReason: "mine-2"},
		{name: "tag of another volume", llv: created, lv: thick(LLVTag("other")), want: LVOwnership{Foreign: true}, wantReason: "belonging to the LVMLogicalVolume other"},
		{name: "two owners", llv: created, lv: thick(LLVTag("mine") + "," + LLVTag("other")), want: LVOwnership{Foreign: true}, wantReason: "mine, other"},
		{name: "tag of a snapshot", llv: created, lv: thick(v1alpha1.LLVSNameTag + "=snap"), want: LVOwnership{Foreign: true}, wantReason: "LVMLogicalVolumeSnapshot"},
		{name: "served before the tags", llv: created, lv: thick(""), want: LVOwnership{Own: true, NeedsTag: true}},
		{name: "served before the tags, with a tag of the user", llv: created, lv: thick(otherTag), claimants: []v1alpha1.LVMLogicalVolume{created}, want: LVOwnership{Own: true, NeedsTag: true}},
		{name: "never created", llv: fresh, lv: thick(""), wantReason: "did not create it"},
		{name: "another type", llv: created, lv: thin, wantReason: "type, thin pool or allocation"},
		{name: "smaller than recorded", llv: created, lv: small, wantReason: "less than the recorded 1Gi"},
		{name: "claimed by two", llv: created, lv: thick(""), claimants: []v1alpha1.LVMLogicalVolume{created, other}, wantReason: "LVMLogicalVolume other claims it too"},
		{name: "a resource that never got it claims it", llv: created, lv: thick(""), claimants: []v1alpha1.LVMLogicalVolume{otherFresh}, want: LVOwnership{Own: true, NeedsTag: true}},
		{name: "the same name in another group", llv: created, lv: thick(""), claimants: []v1alpha1.LVMLogicalVolume{elsewhere}, want: LVOwnership{Own: true, NeedsTag: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := CheckLVOwnership(&tc.llv, &tc.lv, tc.claimants)
			assert.Contains(t, got.Reason, tc.wantReason)
			if !got.Own && !got.Foreign {
				assert.Contains(t, got.Reason, "lvchange --addtag "+LLVTag("mine")+" vg/lv")
			}
			assert.Equal(t, tc.want.Own, got.Reason == "")
			got.Reason = ""
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestVolumesAreCreatedWithTheirTag(t *testing.T) {
	tags := []string{LLVTag("mine")}
	for name, args := range map[string][]string{
		"thick": thickVolumeArgs("vg", "lv", 1<<20, true, tags),
		"thin":  thinVolumeArgs("vg", "pool", "lv", 1<<20, tags),
		"clone": thinSnapshotArgs("lv", "vg", "src", tags),
	} {
		assert.Equal(t, []string{"--addtag", LLVTag("mine")}, args[len(args)-2:], name)
	}
	assert.NotContains(t, thickVolumeArgs("vg", "lv", 1<<20, false, nil), "--addtag")
}
