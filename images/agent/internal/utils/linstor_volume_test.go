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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func linstorLLV(name, lvName, lvgName, thinPool string) v1alpha1.LVMLogicalVolume {
	llv := v1alpha1.LVMLogicalVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: "uid-1"},
		Spec:       v1alpha1.LVMLogicalVolumeSpec{ActualLVNameOnTheNode: lvName, LVMVolumeGroupName: lvgName, Type: internal.Thick, Size: "1Gi"},
	}
	if thinPool != "" {
		llv.Spec.Type, llv.Spec.Thin = internal.Thin, &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: thinPool}
	}
	return llv
}

// The accepted names are the output of the code of the migrator itself:
// computeLLVName and FormatReplicatedVolumeReplicaName of sds-replicated-volume,
// taken from the tags v0.9.5 and v0.10.1, which give the same. Do not compute them
// here: a volume that is being migrated has the name the released code gave it.
func TestIsNamedByLINSTORMigrator(t *testing.T) {
	const (
		pvc      = "pvc-6a1f3f0e-2c0b-4a53-9d0e-0d7b1c2f9a11"
		pvcLVG   = "vg-data-on-worker-0"
		poolHash = "4ced6dc8249179e4f37789edf4de2b58" // lvg-1, pool_1
	)
	long := strings.Repeat("a", 121) // 127 with the suffix, the most LVM allows

	for _, tc := range []struct {
		name, llv, lv, lvg, pool string
		want                     bool
	}{
		{"thin", pvc + "-0-6284b16ca021f47b754ed15d8dc8cc8d", pvc + "_00000", pvcLVG, "thin-data", true},
		{"thick", pvc + "-7-c1bfc9d5b53e2851717d54fd7fedc45d", pvc + "_00000", pvcLVG, "", true},
		{"hyphens and digits in the resource, the last node ID", "db-1-2-31-" + poolHash, "db-1-2_00000", "lvg-1", "pool_1", true},
		{"short resource, two digits in the node ID", "a-10-98a8e014cd3c64bf6ee9ac2e939e38e6", "a_00000", "lvg-1", "", true},
		{"the longest resource", long + "-31-" + poolHash, long + "_00000", "lvg-1", "pool_1", true},

		{"another resource", "db-1-2-31-" + poolHash, "db-1-3_00000", "lvg-1", "pool_1", false},
		{"a resource the name only starts with", "db-1-2-31-" + poolHash, "db-1_00000", "lvg-1", "pool_1", false},
		{"another LVMVolumeGroup", "db-0-" + poolHash, "db_00000", "lvg-2", "pool_1", false},
		{"another thin pool", "db-0-" + poolHash, "db_00000", "lvg-1", "pool_2", false},
		{"the hash of a thin volume on a thick one", "db-0-" + poolHash, "db_00000", "lvg-1", "", false},
		{"upper case hash", "db-0-" + strings.ToUpper(poolHash), "db_00000", "lvg-1", "pool_1", false},
		{"no hash", "db-0", "db_00000", "lvg-1", "pool_1", false},
		{"node ID out of range", "db-32-" + poolHash, "db_00000", "lvg-1", "pool_1", false},
		{"node ID with a leading zero", "db-01-" + poolHash, "db_00000", "lvg-1", "pool_1", false},
		{"node ID with a sign", "db-+1-" + poolHash, "db_00000", "lvg-1", "pool_1", false},
		{"no node ID", "db--" + poolHash, "db_00000", "lvg-1", "pool_1", false},
		{"node ID missing altogether", "db-" + poolHash, "db_00000", "lvg-1", "pool_1", false},
		// The migrator does not know of the other volumes of a resource.
		{"volume 1 of the resource", "db-0-" + poolHash, "db_00001", "lvg-1", "pool_1", false},
		{"no suffix", "db-0-" + poolHash, "db", "lvg-1", "pool_1", false},
		{"nothing but the suffix", "-0-" + poolHash, "_00000", "lvg-1", "pool_1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			llv := linstorLLV(tc.llv, tc.lv, tc.lvg, tc.pool)
			assert.Equal(t, tc.want, IsNamedByLINSTORMigrator(&llv))
		})
	}
}

func TestLINSTORVolumeDoubt(t *testing.T) {
	const name, twin = "db-0-4ced6dc8249179e4f37789edf4de2b58", "db-1-4ced6dc8249179e4f37789edf4de2b58"
	type llvT = v1alpha1.LVMLogicalVolume
	other := func(name, lvName, lvgName string) llvT { return linstorLLV(name, lvName, lvgName, "pool_1") }

	for _, tc := range []struct {
		name   string
		change func(llv *llvT, lv *internal.LVData)
		others []llvT
		absent bool
		want   string
	}{
		{name: "accepted"},
		{name: "accepted, LINSTOR made room for the metadata", change: func(_ *llvT, lv *internal.LVData) { lv.LVSize = resource.MustParse("1028Mi") }},
		{name: "accepted, failed before the upgrade", change: func(llv *llvT, _ *internal.LVData) {
			llv.Status = &v1alpha1.LVMLogicalVolumeStatus{Phase: v1alpha1.PhaseFailed}
		}},
		{name: "accepted, with a tag of the user", change: func(_ *llvT, lv *internal.LVData) { lv.LvTags = "example.com/team=db" }},
		{name: "accepted, the replica of another node", others: []llvT{other(twin, "db_00000", "lvg-2")}},
		{name: "accepted, another volume of the group", others: []llvT{other(twin, "db2_00000", "lvg-1")}},

		{name: "name of the resource", change: func(llv *llvT, _ *internal.LVData) { llv.Name = "db" }, want: "not named"},
		{name: "tagged for another volume", change: func(_ *llvT, lv *internal.LVData) { lv.LvTags = LLVTag(twin) }, want: "tagged"},
		{name: "tagged for a snapshot", change: func(_ *llvT, lv *internal.LVData) { lv.LvTags = v1alpha1.LLVSNameTag + "=snap" }, want: "tagged"},
		{name: "already created", change: func(llv *llvT, _ *internal.LVData) {
			llv.Status = &v1alpha1.LVMLogicalVolumeStatus{ActualSize: resource.MustParse("2Gi")}
		}, want: "already been Created"},
		{name: "another type", change: func(_ *llvT, lv *internal.LVData) { lv.LVAttr, lv.PoolName = "-wi-ao----", "" }, want: "type"},
		{name: "another thin pool", change: func(_ *llvT, lv *internal.LVData) { lv.PoolName = "pool_2" }, want: "thin pool"},
		{name: "attributes not known", change: func(_ *llvT, lv *internal.LVData) { lv.LVAttr = "" }, want: "type"},
		{name: "smaller than requested", change: func(_ *llvT, lv *internal.LVData) { lv.LVSize = resource.MustParse("1020Mi") }, want: "less than the requested"},
		{name: "relative size", change: func(llv *llvT, _ *internal.LVData) { llv.Spec.Size = "100%" }, want: "not an absolute"},
		{name: "claimed by another replica", others: []llvT{other(twin, "db_00000", "lvg-1")}, want: twin + " claims"},
		{name: "claimed under a name of another kind", others: []llvT{other("mine", "db_00000", "lvg-1")}, want: "mine claims"},
		{name: "deleted since", absent: true, want: "deleted"},
		{name: "deleted and created again since", absent: true, others: []llvT{func() llvT { l := other(name, "db_00000", "lvg-1"); l.UID = "uid-2"; return l }()}, want: "deleted"},
		{name: "being deleted", absent: true, others: []llvT{func() llvT {
			l := other(name, "db_00000", "lvg-1")
			l.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
			return l
		}()}, want: "deleted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			llv := linstorLLV(name, "db_00000", "lvg-1", "pool_1")
			lv := internal.LVData{VGName: "vg", LVName: "db_00000", LVAttr: "Vwi-aotz--", PoolName: "pool_1", LVSize: resource.MustParse("1Gi")}
			if tc.change != nil {
				tc.change(&llv, &lv)
			}
			all := tc.others
			if !tc.absent {
				all = append(all, llv)
			}

			got := LINSTORVolumeDoubt(&llv, &lv, all)
			if tc.want == "" {
				assert.Empty(t, got)
				return
			}
			assert.Contains(t, got, tc.want)
		})
	}
}
