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
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

const (
	// linstorLVSuffix ends the name of the Logical Volume LINSTOR creates for the
	// volume 0 of a resource, the only one the migrator moves.
	linstorLVSuffix = "_00000"
	// linstorMaxNodeID is the greatest number of a replica in DRBD.
	linstorMaxNodeID = 31
)

// IsNamedByLINSTORMigrator reports whether llv has the names that the LINSTOR
// migrator of sds-replicated-volume gives: <resource>_00000 to the Logical Volume and
// <resource>-<node ID>-<hash of the LVMVolumeGroup and the thin pool> to the
// LVMLogicalVolume. The migrators released so far do not tag the Logical Volume, and
// they compute the name the same way since v0.9.5.
func IsNamedByLINSTORMigrator(llv *v1alpha1.LVMLogicalVolume) bool {
	resourceName, ok := strings.CutSuffix(llv.Spec.ActualLVNameOnTheNode, linstorLVSuffix)
	if !ok || resourceName == "" {
		return false
	}
	nodeID, ok := strings.CutPrefix(llv.Name, resourceName+"-")
	if !ok {
		return false
	}

	thinPool := ""
	if llv.Spec.Thin != nil {
		thinPool = llv.Spec.Thin.PoolName
	}
	h := fnv.New128a()
	h.Write([]byte(llv.Spec.LVMVolumeGroupName + "\x00" + thinPool))
	nodeID, ok = strings.CutSuffix(nodeID, "-"+hex.EncodeToString(h.Sum(nil)))
	if !ok {
		return false
	}

	id, err := strconv.ParseUint(nodeID, 10, 8)
	return err == nil && id <= linstorMaxNodeID && strconv.FormatUint(id, 10) == nodeID
}

// LINSTORVolumeDoubt says what speaks against lv being the Logical Volume of LINSTOR
// that llv was created for, or returns an empty string. all are the
// LVMLogicalVolumes of the cluster; llv has to be among them.
//
// It is the only way for a volume that has never been Created to get a Logical
// Volume without a tag. Unlike LVMatchesLLV, it takes nothing unknown for granted.
func LINSTORVolumeDoubt(llv *v1alpha1.LVMLogicalVolume, lv *internal.LVData, all []v1alpha1.LVMLogicalVolume) string {
	if !IsNamedByLINSTORMigrator(llv) {
		return "it is not named by the LINSTOR migrator"
	}
	if owners, snapshot := lvOwnerTags(lv.LvTags); len(owners) > 0 || snapshot {
		return "the LV is tagged as belonging to another resource"
	}
	if WasLLVCreated(llv) {
		return "it has already been Created"
	}
	if !IsLVAttrKnown(lv.LVAttr) || !LVMatchesLLV(llv, lv) {
		return "the type, the thin pool or the allocation of the LV is different"
	}
	requested, err := resource.ParseQuantity(llv.Spec.Size)
	if err != nil || requested.Sign() <= 0 {
		return fmt.Sprintf("the requested size %q is not an absolute one", llv.Spec.Size)
	}
	if lv.LVSize.Cmp(requested) < 0 {
		return fmt.Sprintf("the size of the LV %s is less than the requested %s", lv.LVSize.String(), llv.Spec.Size)
	}

	if !slices.ContainsFunc(all, func(other v1alpha1.LVMLogicalVolume) bool {
		return other.Name == llv.Name && other.UID == llv.UID && other.DeletionTimestamp == nil
	}) {
		return "the resource has been deleted"
	}
	for i := range all {
		if other := &all[i]; other.Name != llv.Name &&
			other.Spec.LVMVolumeGroupName == llv.Spec.LVMVolumeGroupName &&
			other.Spec.ActualLVNameOnTheNode == llv.Spec.ActualLVNameOnTheNode {
			return fmt.Sprintf("the LVMLogicalVolume %s claims the LV too", other.Name)
		}
	}
	return ""
}
