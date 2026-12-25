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

package repository

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

// VGOnNode is a Volume Group to look for. UUID and LVMVolumeGroup may be empty.
type VGOnNode struct {
	Node           string
	Name           string
	UUID           string
	LVMVolumeGroup string
}

// LostDiskSign says what points to a Volume Group that LVM does not find being on a
// disk the node has lost, rather than removed, or returns "". unreadableMaps is the
// number of multipath maps LVM is kept away from.
//
// The BlockDevice of a lost disk keeps the Volume Group it was last seen with. The
// cached reader is enough to hold a deletion, but it can lag behind, so only the API
// server can tell that there is none: readers are asked in turn, the API server last.
func LostDiskSign(ctx context.Context, log logger.Logger, vg VGOnNode, unreadableMaps int, readers ...client.Reader) string {
	if unreadableMaps > 0 {
		return fmt.Sprintf("VG %s is not found on the node %s, but the node has %d multipath maps with no usable path, and the Volume Group may be on one of them", vg.Name, vg.Node, unreadableMaps)
	}

	for _, reader := range readers {
		devices := &v1alpha1.BlockDeviceList{}
		if err := reader.List(ctx, devices); err != nil {
			log.Error("unable to list the BlockDevices", logger.Err(err))
			return fmt.Sprintf("VG %s is not found on the node %s, and the BlockDevices cannot be read to tell whether its disk is missing", vg.Name, vg.Node)
		}
		var names []string
		for i := range devices.Items {
			if vg.has(&devices.Items[i].Status) && !seenWithoutItsVG(&devices.Items[i], devices.Items) {
				names = append(names, devices.Items[i].Name)
			}
		}
		if len(names) > 0 {
			slices.Sort(names)
			return fmt.Sprintf("VG %s is not found on the node %s, but the BlockDevices %s were its Physical Volumes: the disk may be disconnected. Connect it again or, if it will not come back, delete these BlockDevices", vg.Name, vg.Node, strings.Join(names, ", "))
		}
	}
	return ""
}

// has tells whether the device was in vg. The name says so only when a UUID is
// missing and the device is not recorded for another LVMVolumeGroup.
func (vg VGOnNode) has(device *v1alpha1.BlockDeviceStatus) bool {
	if device.NodeName != vg.Node {
		return false
	}
	if vg.UUID != "" && device.VGUuid != "" {
		return device.VGUuid == vg.UUID
	}
	if vg.LVMVolumeGroup != "" && device.LVMVolumeGroupName != "" && device.LVMVolumeGroupName != vg.LVMVolumeGroup {
		return false
	}
	return device.ActualVGNameOnTheNode == vg.Name
}

// seenWithoutItsVG tells whether the node has the disk of device under another
// BlockDevice, free or in another Volume Group. A disk whose Volume Group was removed
// can get a new name, and the old BlockDevice then keeps the Volume Group for good.
func seenWithoutItsVG(device *v1alpha1.BlockDevice, devices []v1alpha1.BlockDevice) bool {
	return slices.ContainsFunc(devices, func(other v1alpha1.BlockDevice) bool {
		return other.Name != device.Name &&
			other.Status.NodeName == device.Status.NodeName &&
			conditions.Get(other.Status.Conditions, v1alpha1.BlockDeviceConditionMissing) == nil &&
			(other.Status.Consumable || (other.Status.VGUuid != "" && other.Status.VGUuid != device.Status.VGUuid)) &&
			SameDevice(device.Status, other.Status) &&
			// A cloned disk has the PartUUID and the Physical Volume UUID of the original.
			!differ(device.Status.Wwn, other.Status.Wwn) &&
			!differ(device.Status.Serial, other.Status.Serial) &&
			!differ(device.Status.PartUUID, other.Status.PartUUID)
	})
}

// differ tells whether both values are known and are not the same.
func differ(a, b string) bool {
	return a != "" && b != "" && a != b
}

// SameDevice tells whether two BlockDevices describe one device: by the Physical
// Volume UUID, the PartUUID, or WWN together with serial.
func SameDevice(a, b v1alpha1.BlockDeviceStatus) bool {
	return (a.PVUuid != "" && a.PVUuid == b.PVUuid) ||
		(a.PartUUID != "" && a.PartUUID == b.PartUUID) ||
		(a.Wwn != "" && a.Serial != "" && a.Wwn == b.Wwn && a.Serial == b.Serial)
}
