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

package internal

import (
	"fmt"
	"math"
	"strconv"

	"k8s.io/apimachinery/pkg/api/resource"
)

type LVMVolumeGroupCandidate struct {
	LVMVGName             string
	Finalizers            []string
	ActualVGNameOnTheNode string
	BlockDevicesNames     []string
	SpecThinPools         map[string]resource.Quantity
	Type                  string
	AllocatedSize         resource.Quantity
	Health                string
	Partial               bool
	MissingPVUUIDs        []string
	Message               string
	StatusThinPools       []ThinPoolInput
	VGSize                resource.Quantity
	VGFree                resource.Quantity
	VGUUID                string
	ExtentSize            resource.Quantity
	Nodes                 map[string][]LVMVGDevice
	FileDeviceNodes       map[string][]LVMVGFileDevice
	// OwnerTag is the value of the Volume Group's storage.deckhouse.io/lvmVolumeGroupName
	// tag, empty when the Volume Group carries none. The agent writes that tag when it
	// creates a Volume Group and never otherwise, so a candidate with one was made by
	// an agent of this module — this cluster's, in which case an LVMVolumeGroup of
	// that name exists here, or another cluster's, in which case none does. The
	// discoverer refuses to import the second kind; see foreignOwnerRefusalReason.
	//
	// Kept raw, next to LVMVGName, because LVMVGName is replaced by a generated one
	// when the tag does not hold a usable resource name, and the refusal has to fire
	// on the tag's presence, not on its usability.
	OwnerTag string
	// LVMVGNameGenerated records that LVMVGName was minted rather than read back
	// from the Volume Group's storage.deckhouse.io/lvmVolumeGroupName tag. It is
	// normal for a Volume Group an administrator handed over, and disqualifying
	// for a file-backed one: its backing files are named after the owning
	// LVMVolumeGroup, so under a generated name the agent would not recognise
	// them and would provision a second set alongside.
	//
	// False is the safe default — "the name is the one the node recorded".
	LVMVGNameGenerated bool
	// FileDeviceStateUnknown records that at least one loop PV of this Volume
	// Group could not be classified, so FileDeviceNodes is known to be
	// incomplete. A candidate carrying it must not be written to an
	// LVMVolumeGroup: an entry missing from status.nodes[].fileDevices reads as
	// "never provisioned", which is a claim about the node this candidate cannot
	// make. False is the safe default — "the set is complete".
	FileDeviceStateUnknown bool
	// UnnamedPVs holds the paths of this Volume Group's block-device Physical
	// Volumes that no BlockDevice resource names, sorted. Nodes is therefore known
	// to be incomplete — and when such a PV is the VG's only one, empty.
	//
	// A candidate carrying any must be come back for, and must say so on the
	// resource: the reason it holds is almost always transient, but a PV below
	// BlockDeviceValidSize or excluded by a BlockDeviceFilter never gets a
	// BlockDevice, and the retry has to end somewhere.
	//
	// Unlike FileDeviceStateUnknown it does not by itself make the candidate
	// unpublishable — withholding vgSize, vgFree and thin-pool usage forever would
	// cost more than a missing device entry. What must not be published is a
	// candidate that names no device at all, because status.nodes is overwritten
	// wholesale and an empty one loses the node name itself, and with it the
	// AgentReady condition the controller only sets on an LVMVolumeGroup whose
	// status.nodes names a node.
	//
	// Empty is the safe default — "every PV was named".
	UnnamedPVs []string
}

// ThinPoolInput captures the scan topology and diagnostics consumed by both
// status writers. Derived capacity and measured figures are computed at publication.
type ThinPoolInput struct {
	Ready          bool
	Message        string
	LV             LVData
	VG             VGData
	Volumes        []LVData
	MetadataLVSize *resource.Quantity
	// SpareLVSize is the size of the largest spare metadata volume
	// (pmspare) of the Volume Group, nil when it has none.
	SpareLVSize *resource.Quantity
	// LargestMetadataLVSize is the size of the largest metadata volume of the
	// thin pools of the Volume Group, which LVM grows the spare to after a
	// metadata step of any of them; nil when it lists none.
	LargestMetadataLVSize *resource.Quantity
	Issue                 string
}

type LVMVGDevice struct {
	Path        string
	PVSize      resource.Quantity
	DevSize     resource.Quantity
	PVUUID      string
	BlockDevice string
}

type LVMVGFileDevice struct {
	FilePath   string
	LoopDevice string
	Size       resource.Quantity
	PVUUID     string
}

// LoopBackingFile is what `losetup --output BACK-FILE` says about one loop
// device.
type LoopBackingFile struct {
	// Path is the backing file with the " (deleted)" marker stripped, so
	// ownership matching by basename still works on an unlinked file.
	Path string
	// Deleted is that stripped marker. Keeping it apart from Path is the whole
	// point: cleanup needs the path to recognise the loop as ours, while
	// provisioning needs to know the file is gone so it does not create a
	// second one beside it.
	Deleted bool
}

// LoopDeviceEntry is one line of the node's loop-device table: the device and the
// file behind it. Enumerating both together is what lets the agent tell its own
// file-backed devices from a virtual machine's disk, which is the difference
// between a loop device LVM may read and one it must not touch.
type LoopDeviceEntry struct {
	Device  string
	Backing LoopBackingFile
}

// FileUsage is what one `stat` reports about a backing file: how long it is and
// how much of it is actually on disk.
type FileUsage struct {
	// Length is the apparent size (`%s`), the one losetup and the PV see.
	Length int64
	// AllocatedBytes is what the file occupies on its filesystem (`%b` × `%B`),
	// including blocks preallocated past EOF.
	AllocatedBytes int64
	// HasHoles is true when some part of [0, Length) is not backed by an
	// extent, or when that could not be established. AllocatedBytes alone
	// cannot tell: preallocation past EOF makes up for holes inside.
	HasHoles bool
}

// FilesystemInfo is what fstatfs reports about the filesystem holding a
// directory on the node.
type FilesystemInfo struct {
	// TotalBytes is the size of the filesystem.
	TotalBytes int64
	// AvailableBytes is what an unprivileged writer can still allocate.
	AvailableBytes int64
	// ID identifies the filesystem (the f_fsid of statfs), so that directories
	// on the same one can be told apart from directories on another.
	ID string
}

// ThinPoolUsage is a fresh reading of one thin pool.
type ThinPoolUsage struct {
	// DataBytes and MetadataBytes are the sizes of the pool's data and metadata.
	DataBytes, MetadataBytes int64
	// DataPercent and MetadataPercent are how full they are.
	DataPercent, MetadataPercent float64
	// ChunkBytes is the pool's chunk size.
	ChunkBytes int64
	// WhenFull is lv_when_full: "queue" or "error" (empty on old LVM: queue).
	WhenFull string
	// VGFreeBytes is the free space of the pool's Volume Group, and
	// ExtentBytes its extent size: LVM rounds every size up to it.
	VGFreeBytes, ExtentBytes int64
	// SpareBytes is the size of the Volume Group's spare metadata volume
	// (lvol0_pmspare), which `lvconvert --repair` writes into; zero when there
	// is none.
	SpareBytes int64
	// AllocatedBytes is the allocation charge of the pool's volumes and snapshots.
	AllocatedBytes int64
}

// HoleFill is what one pass of filling the holes of a backing file found and
// left behind.
type HoleFill struct {
	// UnbackedBefore is how many bytes of the file were not backed by an extent
	// when the pass started.
	UnbackedBefore int64
	// UnbackedAfter is how many are still not backed: zero unless allocation
	// failed, typically for want of space on the filesystem.
	UnbackedAfter int64
	// MoreThanListed is set when the file had more holes than one listing holds;
	// both figures then cover only the listed ones.
	MoreThanListed bool
	// Measured is set when UnbackedAfter comes from a listing that succeeded.
	// Without it UnbackedAfter is zero for want of an answer, not because the
	// file has no holes left.
	Measured bool
}

// FilesystemSpace is what one `stat -f` reports about the filesystem holding a
// directory the agent is about to allocate a backing file in.
type FilesystemSpace struct {
	// AvailableBytes is what can still be allocated without dipping into the
	// filesystem's own superuser reserve.
	AvailableBytes int64
	// TotalBytes is the size of the filesystem. It is what makes a reserve
	// expressible as a share rather than as an absolute number, which is the
	// only form that travels between a 30Gi node root and a 4Ti data disk.
	//
	// Zero means "unknown": callers skip the reserve rather than refuse
	// everything. A successful GetFilesystemSpace never returns it (see
	// parseStatfsSpace); it only appears when the measurement did not happen.
	TotalBytes int64
}

type Devices struct {
	BlockDevices []Device `json:"blockdevices"`
}

type Device struct {
	Name       string            `json:"name"`
	MountPoint string            `json:"mountpoint"`
	PartUUID   string            `json:"partuuid"`
	PartLabel  string            `json:"partlabel"`
	HotPlug    bool              `json:"hotPlug"`
	Model      string            `json:"model"`
	Serial     string            `json:"serial"`
	Size       resource.Quantity `json:"size"`
	Type       string            `json:"type"`
	Wwn        string            `json:"wwn"`
	KName      string            `json:"kname"`
	PkName     string            `json:"pkname"`
	FSType     string            `json:"fstype"`
	Rota       bool              `json:"rota"`
	// PartTableType is the partition table the device carries, empty when none.
	PartTableType string `json:"pttype"`
	// MajMin is the device number, "major:minor", the key the host's mountinfo
	// names the device by. Only lsblk discovery fills it.
	MajMin string `json:"maj:min"`
	DMUUID string `json:"-"`

	SerialInherited string
	WWNInherited    string
}

type PVReport struct {
	Report []PV `json:"report"`
}

type PV struct {
	PV []PVData `json:"pv"`
}

type PVData struct {
	PVName string            `json:"pv_name,omitempty"`
	VGName string            `json:"vg_name,omitempty"`
	PVSize resource.Quantity `json:"pv_size,omitempty"`
	PVUsed string            `json:"pv_used,omitempty"`
	PVUuid string            `json:"pv_uuid,omitempty"`
	VGTags string            `json:"vg_tags,omitempty"`
	VGUuid string            `json:"vg_uuid,omitempty"`

	VGSystemID string `json:"vg_systemid,omitempty"`
}

type VGReport struct {
	Report []VG `json:"report"`
}

type VG struct {
	VG []VGData `json:"vg"`
}

type VGData struct {
	VGAttr       string            `json:"vg_attr"`
	VGFree       resource.Quantity `json:"vg_free"`
	VGName       string            `json:"vg_name"`
	VGShared     string            `json:"vg_shared"`
	VGSize       resource.Quantity `json:"vg_size"`
	VGTags       string            `json:"vg_tags"`
	VGUUID       string            `json:"vg_uuid"`
	VGExtentSize resource.Quantity `json:"vg_extent_size"`
	// Outdated is the cache's, not LVM's: the row of the group and the sizes
	// of its volumes the cache holds were read before a command changed them,
	// and no read after the command has been stored yet (cache.Cache
	// MarkVGOutdated). Its free space and the sizes of its volumes are not
	// known until one is.
	Outdated bool `json:"-"`
}

type LVReport struct {
	Report []LV `json:"report"`
}

type LV struct {
	LV []LVData `json:"lv"`
}

type LVData struct {
	ChunkSize resource.Quantity `json:"chunk_size"`
	LVName    string            `json:"lv_name"`
	VGAttr    string            `json:"vg_attr,omitempty"`
	// LVUuid identifies the volume even if another LV takes its name.
	LVUuid          string            `json:"lv_uuid"`
	VGName          string            `json:"vg_name"`
	VGUuid          string            `json:"vg_uuid"`
	LVAttr          string            `json:"lv_attr"`
	LVSize          resource.Quantity `json:"lv_size"`
	PoolName        string            `json:"pool_lv"`
	Origin          string            `json:"origin"`
	OriginUUID      string            `json:"origin_uuid"`
	DataPercent     string            `json:"data_percent"`
	MetadataPercent string            `json:"metadata_percent"`
	MovePv          string            `json:"move_pv"`
	MirrorLog       string            `json:"mirror_log"`
	CopyPercent     string            `json:"copy_percent"`
	ConvertLv       string            `json:"convert_lv"`
	LvTags          string            `json:"lv_tags"`
	ThinID          string            `json:"thin_id"`
	DataLV          string            `json:"data_lv"`
	ParentLV        string            `json:"lv_parent"`
	MetadataLv      string            `json:"metadata_lv"`
	LVDmPath        string            `json:"lv_dm_path"`
	Discards        string            `json:"discards"`
}

// GetUsedSize returns nil without error when LVM supplied no measurement.
func (lv LVData) GetUsedSize() (*resource.Quantity, error) {
	if lv.DataPercent == "" {
		return nil, nil
	}
	dataPercent, err := strconv.ParseFloat(lv.DataPercent, 64)
	if err != nil {
		return nil, err
	}
	if math.IsNaN(dataPercent) || dataPercent < 0 || dataPercent > 100 {
		return nil, fmt.Errorf("invalid Data%% %q for %s/%s", lv.DataPercent, lv.VGName, lv.LVName)
	}

	aproxBytes := float64(lv.LVSize.Value()) * dataPercent * 0.01

	return resource.NewQuantity(int64(aproxBytes), resource.BinarySI), nil
}
