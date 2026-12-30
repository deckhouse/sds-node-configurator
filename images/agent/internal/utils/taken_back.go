/*
Copyright 2025 Flant JSC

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
	"slices"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// VGTakenBack tells whether the tag that hands a Volume Group over to the module was
// removed from the one lvg has served. Discovery writes status.vgUUID only for
// tagged groups. vgRemovalAllowed separately checks UUIDs first recorded on deletion.
func VGTakenBack(lvg *v1alpha1.LVMVolumeGroup, vgs []internal.VGData) bool {
	return lvg.Status.VGUuid != "" && slices.ContainsFunc(vgs, func(vg internal.VGData) bool {
		return vg.VGName == lvg.Spec.ActualVGNameOnTheNode && vg.VGUUID == lvg.Status.VGUuid && !HasManagedTag(vg.VGTags)
	})
}

func VGTakenBackMessage(lvg *v1alpha1.LVMVolumeGroup) string {
	return fmt.Sprintf("the tag %[1]s was removed from VG %[2]s, so the module does not manage it. Delete the LVMVolumeGroup %[3]s, VG %[2]s stays on the node, or return the tag: `vgchange --addtag %[1]s %[2]s`",
		internal.LVMTags[0], lvg.Spec.ActualVGNameOnTheNode, lvg.Name)
}
