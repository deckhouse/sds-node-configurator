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

package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

const deviceIdentityAnnotation = "storage.deckhouse.io/lvmvolumegroupset-device-id"

// Keep a snapshot on the group: after a wipe the old BlockDevice may be gone.
type diskID struct {
	WWN, Serial, PartUUID, PVUUID string
	Partition                     *bool // nil for a PV claim without a BlockDevice or saved identity
}

func deviceIdentity(bd *v1alpha1.BlockDevice) diskID {
	d := bd.Status
	partition := d.Type == "part" || d.PartUUID != ""
	return diskID{d.Wwn, d.Serial, d.PartUUID, d.PVUuid, &partition}
}

type diskMatch int

const (
	differentDisks diskMatch = iota
	sameDisk
	uncertainDisk
	sharedSerial
)

// A partition can inherit its parent's WWN and serial. Only a WWN (plus
// the partition UUID for a partition) identifies a LUN across nodes.
func compareDisks(a, b diskID, sameNode bool) diskMatch {
	wwn := a.WWN != "" && a.WWN == b.WWN
	part := a.PartUUID != "" && a.PartUUID == b.PartUUID
	partition := (a.Partition != nil && *a.Partition) || (b.Partition != nil && *b.Partition)
	switch {
	case sameNode && a.PVUUID != "" && a.PVUUID == b.PVUUID:
		return sameDisk
	case a.Partition != nil && b.Partition != nil && *a.Partition != *b.Partition,
		a.PartUUID != "" && b.PartUUID != "" && !part,
		a.WWN != "" && b.WWN != "" && !wwn:
		return differentDisks
	case !sameNode && (!wwn || (partition && !part)):
		return differentDisks
	case part:
		return sameDisk
	case partition:
		return uncertainDisk
	case wwn:
		return sameDisk
	case a.Serial == "" || b.Serial == "":
		return uncertainDisk
	case a.Serial != b.Serial:
		return differentDisks
	default:
		return sharedSerial
	}
}

type deviceSetState struct {
	selector   labels.Selector
	nodes      map[string]*v1.Node
	devices    map[string]*v1alpha1.BlockDevice
	children   map[string]*v1alpha1.LVMVolumeGroup
	claims     map[string][]deviceClaim
	byWWN      map[string][]claimedDisk
	vgDevices  map[string]string
	setByGroup map[string]string
	perNode    []v1alpha1.LVMVolumeGroupSet
	problems   []string
	warnings   strings.Builder
}

type deviceClaim struct {
	group    *v1alpha1.LVMVolumeGroup
	selector labels.Selector
	devices  []claimedDisk
}

type claimedDisk struct {
	name    string
	id      diskID
	group   *v1alpha1.LVMVolumeGroup
	present bool
}

// Decisions to claim a disk must not depend on the order in which the four
// informers see a node, its devices, the sets and their groups.
func readDeviceSet(ctx context.Context, reader client.Reader, metrics monitoring.Metrics, set *v1alpha1.LVMVolumeGroupSet) (*deviceSetState, error) {
	template := set.Spec.LVGTemplate
	if template.BlockDeviceSelector == nil || len(template.FileDevices) != 0 || len(template.ActualVGNameOnTheNode) > 118 {
		return nil, fmt.Errorf("PerBlockDevice requires a blockDeviceSelector, no fileDevices and a VG name prefix of at most 118 characters")
	}
	selector, err := metav1.LabelSelectorAsSelector(template.BlockDeviceSelector)
	if err != nil {
		return nil, err
	}
	nodeSelector, err := metav1.LabelSelectorAsSelector(set.Spec.NodeSelector)
	if err != nil {
		return nil, err
	}
	var nodes v1.NodeList
	if err := reader.List(ctx, &nodes, client.MatchingLabelsSelector{Selector: nodeSelector}); err != nil {
		return nil, err
	}
	var devices v1alpha1.BlockDeviceList
	if err := reader.List(ctx, &devices); err != nil {
		return nil, err
	}
	var sets v1alpha1.LVMVolumeGroupSetList
	if err := reader.List(ctx, &sets); err != nil {
		return nil, err
	}
	groups, err := GetLVMVolumeGroups(ctx, reader, metrics)
	if err != nil {
		return nil, err
	}
	s := &deviceSetState{
		selector:   selector,
		nodes:      make(map[string]*v1.Node),
		devices:    make(map[string]*v1alpha1.BlockDevice),
		children:   make(map[string]*v1alpha1.LVMVolumeGroup),
		claims:     make(map[string][]deviceClaim),
		byWWN:      make(map[string][]claimedDisk),
		vgDevices:  make(map[string]string),
		setByGroup: make(map[string]string),
	}
	for i := range nodes.Items {
		s.nodes[nodes.Items[i].Name] = &nodes.Items[i]
	}
	for i := range devices.Items {
		bd := &devices.Items[i]
		s.devices[bd.Name] = bd
		if bd.Status.ActualVGNameOnTheNode != "" {
			s.vgDevices[bd.Status.NodeName+"/"+bd.Status.ActualVGNameOnTheNode] = bd.Name
		}
	}
	current := false
	setByUID := make(map[string]string)
	for _, other := range sets.Items {
		if other.Name == set.Name && set.UID != "" && other.UID == set.UID && other.Generation == set.Generation && other.DeletionTimestamp == nil {
			current = true
		}
		if other.Spec.Strategy == strategyPerNode && other.DeletionTimestamp == nil {
			s.perNode = append(s.perNode, other)
			for _, entry := range other.Status.CreatedLVGs {
				s.setByGroup[entry.LVMVolumeGroupName] = other.Name
			}
		}
		if other.UID != "" {
			setByUID[string(other.UID)] = other.Name
		}
	}
	if !current {
		return nil, nil
	}
	for _, name := range slices.Sorted(maps.Keys(groups)) {
		group := groups[name]
		if uid := group.Annotations[lvgSetUIDAnnotation]; uid != "" {
			s.setByGroup[name] = setByUID[uid]
		}
		s.indexGroup(&group)
		if group.Annotations[lvgSetUIDAnnotation] != string(set.UID) {
			continue
		}
		device := group.Labels[lvgSetBlockDeviceLabel]
		if device == "" || s.children[device] != nil {
			s.problems = append(s.problems, fmt.Sprintf("missing or duplicate BlockDevice label %q on LVMVolumeGroup %s", device, name))
			continue
		}
		s.children[device] = &group
		if _, found := s.devices[device]; !found {
			s.devices[device] = nil
		}
	}
	return s, nil
}

func (s *deviceSetState) indexGroup(group *v1alpha1.LVMVolumeGroup) {
	node := group.Spec.Local.NodeName
	claim := deviceClaim{group: group}
	names := make(map[string]string)
	if name := group.Labels[lvgSetBlockDeviceLabel]; name != "" {
		names[name] = ""
	}
	if spec := group.Spec.BlockDeviceSelector; spec != nil {
		if selector, err := metav1.LabelSelectorAsSelector(spec); err == nil {
			claim.selector = selector
		}
		if name := spec.MatchLabels[deviceNameLabel]; name != "" {
			names[name] = ""
		}
		for _, expr := range spec.MatchExpressions {
			if expr.Key == deviceNameLabel && expr.Operator == metav1.LabelSelectorOpIn {
				for _, name := range expr.Values {
					names[name] = ""
				}
			}
		}
	}
	for _, n := range group.Status.Nodes {
		if n.Name != "" && n.Name != node {
			continue
		}
		for _, pv := range n.Devices {
			if pv.BlockDevice != "" {
				names[pv.BlockDevice] = pv.PVUuid
			} else if pv.PVUuid != "" {
				claim.devices = append(claim.devices, claimedDisk{id: diskID{PVUUID: pv.PVUuid}})
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		var id diskID
		bd := s.devices[name]
		local := bd != nil && bd.Status.NodeName == node
		present := local && !deviceMissing(bd)
		if local {
			id = deviceIdentity(bd)
		}
		if saved := group.Annotations[deviceIdentityAnnotation]; !present && saved != "" && name == group.Labels[lvgSetBlockDeviceLabel] {
			if err := json.Unmarshal([]byte(saved), &id); err != nil {
				s.problems = append(s.problems, fmt.Sprintf("invalid identity for BlockDevice %s on LVMVolumeGroup %s", name, group.Name))
			}
			if local {
				// A Missing device can still carry identifiers learned after CREATE.
				id.WWN = cmp.Or(bd.Status.Wwn, id.WWN)
				id.PVUUID = cmp.Or(bd.Status.PVUuid, id.PVUUID)
			}
		}
		id.PVUUID = cmp.Or(names[name], id.PVUUID)
		disk := claimedDisk{name: name, id: id, group: group, present: present}
		claim.devices = append(claim.devices, disk)
		if id.WWN != "" {
			s.byWWN[id.WWN] = append(s.byWWN[id.WWN], disk)
		}
	}
	s.claims[node] = append(s.claims[node], claim)
}

func (s *deviceSetState) describeGroup(name string) string {
	description := "LVMVolumeGroup " + name
	if set := s.setByGroup[name]; set != "" {
		description += " (set " + set + ")"
	}
	return description
}

func (s *deviceSetState) conflict(bd *v1alpha1.BlockDevice, child, configured *v1alpha1.LVMVolumeGroup) error {
	node := bd.Status.NodeName
	id := deviceIdentity(bd)
	for _, old := range s.byWWN[id.WWN] {
		otherNode := old.group.Spec.Local.NodeName
		if otherNode == node || compareDisks(old.id, id, false) != sameDisk {
			continue
		}
		hint := ""
		if !old.present {
			hint = "; after verifying the disk was moved and wiped, delete the old LVMVolumeGroup before reusing it"
		}
		return fmt.Errorf("WWN %s already claimed by %s (BlockDevice %s on %s)%s", id.WWN, s.describeGroup(old.group.Name), old.name, otherNode, hint)
	}
	if bd.Status.LVMVolumeGroupName != "" && (child == nil || bd.Status.LVMVolumeGroupName != child.Name) {
		return fmt.Errorf("already belongs to %s", s.describeGroup(bd.Status.LVMVolumeGroupName))
	}
	for _, claim := range s.claims[node] {
		group := claim.group
		if group == child {
			continue
		}
		if sameVolumeGroup(group, configured) {
			return fmt.Errorf("VG %s is already claimed by %s", group.Spec.ActualVGNameOnTheNode, s.describeGroup(group.Name))
		}
		if bd.Status.ActualVGNameOnTheNode != "" && group.Spec.ActualVGNameOnTheNode == bd.Status.ActualVGNameOnTheNode {
			return fmt.Errorf("already belongs to %s", s.describeGroup(group.Name))
		}
		for _, old := range claim.devices {
			match := compareDisks(old.id, id, true)
			// A missing disk may have been renamed. Its serial alone cannot
			// invalidate a group already bound to another present device.
			possibleRename := match == sharedSerial && !old.present && child == nil
			if old.name == bd.Name || match == sameDisk || possibleRename {
				if old.name == "" {
					return fmt.Errorf("PV %s already claimed by %s", id.PVUUID, s.describeGroup(group.Name))
				}
				return fmt.Errorf("device already claimed by %s (BlockDevice %s)", s.describeGroup(group.Name), old.name)
			}
			if (match == uncertainDisk || match == sharedSerial) && old.name != "" {
				s.warnAmbiguous(old.name, bd.Name, match)
			}
		}
		if claim.selector != nil && claim.selector.Matches(labels.Set(bd.Labels)) {
			return fmt.Errorf("device already selected by %s", s.describeGroup(group.Name))
		}
	}
	if bd.Status.ActualVGNameOnTheNode != "" && (child == nil || bd.Status.ActualVGNameOnTheNode != child.Spec.ActualVGNameOnTheNode) {
		return fmt.Errorf("already belongs to VG %s", bd.Status.ActualVGNameOnTheNode)
	}
	vg := node + "/" + configured.Spec.ActualVGNameOnTheNode
	if other := s.vgDevices[vg]; child == nil && other != "" {
		return fmt.Errorf("VG %s already exists on BlockDevice %s", configured.Spec.ActualVGNameOnTheNode, other)
	}
	for _, other := range s.perNode {
		nodes, err := metav1.LabelSelectorAsSelector(other.Spec.NodeSelector)
		if err != nil || !nodes.Matches(labels.Set(s.nodes[bd.Status.NodeName].Labels)) {
			continue
		}
		template := other.Spec.LVGTemplate
		disks, err := metav1.LabelSelectorAsSelector(template.BlockDeviceSelector)
		if template.ActualVGNameOnTheNode == configured.Spec.ActualVGNameOnTheNode || (err == nil && disks.Matches(labels.Set(bd.Labels))) {
			return fmt.Errorf("device or VG %s reserved by PerNode set %s", configured.Spec.ActualVGNameOnTheNode, other.Name)
		}
	}
	return nil
}

func (s *deviceSetState) warnAmbiguous(old, current string, match diskMatch) {
	// Report a pair once if both devices are still being reconciled.
	if old > current && s.children[current] != nil && s.children[old] != nil && s.detached(s.devices[old], s.children[old]) == "" {
		return
	}
	if s.warnings.Len() >= conditions.MaxMessageLen {
		return
	}
	if s.warnings.Len() != 0 {
		s.warnings.WriteString("; ")
	}
	reason := "lack comparable identifiers"
	if match == sharedSerial {
		reason = "share only a serial number"
	}
	fmt.Fprintf(&s.warnings, "BlockDevices %s and %s %s; treated as separate devices", old, current, reason)
}
