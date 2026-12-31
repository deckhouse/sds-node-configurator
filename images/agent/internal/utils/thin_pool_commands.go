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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"regexp"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// ErrInsufficientSpace marks an LVM command that refused, or did not finish,
// a thin pool allocation because the Volume Group has no room for it: the
// thin pool keeps the size it has, which is a shortage of capacity and not a
// failure of the group. Other refusals are not marked.
var ErrInsufficientSpace = errors.New("insufficient free space in the volume group")

// lvmNoSpace matches the lines LVM prints when an allocation does not fit the
// free extents of the Volume Group: "Insufficient free space: N extents needed,
// but only M available" from lvextend, "Volume group "vg" has insufficient free
// space (N extents): M required." from lvcreate, "Insufficient suitable
// [contiguous] allocatable extents for logical volume ..." from the allocator
// and the same words about the metadata spare. lvcreate of a thin pool sized
// as a share of the free space, -l 100%FREE, refuses with lines of its own:
// "Not enough space for thin pool creation." when the free extents are no
// more than twice the metadata it sizes for them, and "Calculated size of
// logical volume is 0 extents. Needs to be larger." when there are none. That
// is by the source of lvm2 2.03.42 (tools/lvcreate.c), where nothing else
// prints them; it has not been measured on LVM itself. Only the start of an
// error or warning line is matched, so a volume or group whose name holds
// these words does not turn another refusal into a shortage. LVM puts its log
// prefix there, which the agent fixes to two spaces (internal.LVMLogFormat).
var lvmNoSpace = regexp.MustCompile(`(?m)^[ \t]*(?:WARNING: )?(?:Insufficient free space\b|Insufficient suitable (?:contiguous )?allocatable extents\b|Insufficient allocatable extents\b|Volume group "[^"\n]*" has insufficient free space\b|Not enough space for thin pool creation\b|Calculated size of logical volume is 0 extents\b)`)

func insufficientSpace(stderr []byte) bool {
	return lvmNoSpace.Match(stderr)
}

// createThinPool runs lvcreate with args alone: neither the chunk nor the size
// of the metadata, so that LVM chooses them as it would for lvcreate run by
// hand, from lvm.conf of the node, the profile of the group and the hints of
// the device. Either flag changes what LVM picks: -c replaces its choice of the
// chunk, and --poolmetadatasize, unless lvm.conf or the profile sets the chunk,
// has LVM fit it to that size instead of following the chunk policy and the
// hints of the device. The caller reads what it chose from lvs after the
// command.
func (c commands) createThinPool(ctx context.Context, name, vg string, args []string) (string, error) {
	cmd := c.lvmCommand(args)
	_, stderr, err := c.runLVMCommand(ctx, "lvcreate:"+vg+"/"+name, cmd)
	if err != nil {
		return cmd.String(), ThinPoolCreationError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

// ThinPoolCreationError is the error of command, an lvcreate of a thin pool
// that failed with err and printed stderr: marked ErrInsufficientSpace when
// LVM refused the pool for want of room (lvmNoSpace), and not otherwise. The
// tests of the callers answer a refusal of lvcreate with the lines LVM prints
// through it, so that they see a refusal as the command reports it.
func ThinPoolCreationError(command string, err error, stderr bytes.Buffer) error {
	if insufficientSpace(stderr.Bytes()) {
		return fmt.Errorf("unable to create thin pool: %w: %w, stderr: %s", ErrInsufficientSpace, err, reportedStdErr(command, stderr))
	}
	return fmt.Errorf("unable to create thin pool: %w, stderr: %s", err, reportedStdErr(command, stderr))
}

func (c commands) ExtendThinPoolMetadata(ctx context.Context, vgName, poolName string, size uint64) (string, error) {
	metadataSize, err := thinPoolMetadataSizeArgument(size)
	if err != nil {
		return "", err
	}
	cmd := c.lvmCommand([]string{"lvextend", "--poolmetadatasize", metadataSize, filepath.Join("/dev", vgName, poolName)})
	_, stderr, err := c.runLVMCommand(ctx, "lvextend:"+vgName, cmd)
	if err != nil {
		if insufficientSpace(stderr.Bytes()) {
			return cmd.String(), fmt.Errorf("unable to extend thin pool metadata: %w: %w, stderr: %s", ErrInsufficientSpace, err, reportedStdErr(cmd.String(), stderr))
		}
		return cmd.String(), fmt.Errorf("unable to extend thin pool metadata: %w, stderr: %s", err, reportedStdErr(cmd.String(), stderr))
	}
	if insufficientSpace(stderr.Bytes()) {
		return cmd.String(), fmt.Errorf("thin pool metadata spare: %w: %s", ErrInsufficientSpace, reportedStdErr(cmd.String(), stderr))
	}
	return cmd.String(), nil
}

// LVM requires byte sizes to be multiples of 512. Round only the CLI argument
// upward so a fractional allocation limit's target remains fully covered.
func thinPoolMetadataSizeArgument(size uint64) (string, error) {
	const sectorSize = uint64(512)
	if size > math.MaxUint64-(sectorSize-1) {
		return "", fmt.Errorf("thin pool metadata size %d overflows when aligned to %d bytes", size, sectorSize)
	}
	return fmt.Sprintf("%db", (size+sectorSize-1)/sectorSize*sectorSize), nil
}

func (c commands) GrowThinPool(ctx context.Context, vgName, poolName string, size int64, full bool) (string, error) {
	args := []string{"lvextend", "-L", fmt.Sprintf("%dk", size/1024)}
	if full {
		args = []string{"lvextend", "-l", "100%VG"}
	}
	cmd := c.lvmCommand(append(args, filepath.Join("/dev", vgName, poolName)))
	_, stderr, err := c.runLVMCommand(ctx, "lvextend:"+vgName, cmd)
	if insufficientSpace(stderr.Bytes()) {
		return cmd.String(), fmt.Errorf("thin pool data growth: %w: %s", ErrInsufficientSpace, reportedStdErr(cmd.String(), stderr))
	}
	return cmd.String(), errIfNotBenign(cmd.String(), err, stderr, benignResizeStdErr, silentExitIsBenign)
}

// GetVGLogicalVolumes lists the logical volumes of the Volume Group vgName,
// the hidden ones included, with the columns of the lvs of a scan
// (GetAllLVs).
func (c commands) GetVGLogicalVolumes(ctx context.Context, vgName string) ([]internal.LVData, string, bytes.Buffer, error) {
	cmd := c.lvmCommand([]string{"lvs", "-a", "-o", "+lv_name,vg_name,lv_attr,lv_size,pool_lv,vg_uuid,tags,thin_id,metadata_lv,lv_dm_path,chunk_size,data_percent,metadata_percent,lv_uuid,vg_attr,data_lv,lv_parent,discards,origin_uuid", "--units", "B", "--nosuffix", "--reportformat", "json", vgName})
	out, stderr, err := c.runLVMCommand(ctx, "lvs:"+vgName, cmd)
	err = c.reportLog(ctx, "lvs", commandLog(out.Bytes()), err)
	if err != nil {
		return nil, cmd.String(), stderr, fmt.Errorf("unable to read volume group logical volumes: %w, stderr: %s", err, reportedStdErr(cmd.String(), stderr))
	}
	lvs, err := unmarshalLVs(out.Bytes())
	return lvs, cmd.String(), stderr, err
}

// thinPoolCreateArgs are the arguments of the lvcreate of a thin pool: of
// size, or of all the free space of the group when full. The pool is tagged
// with the LVMVolumeGroup lvmVolumeGroupName it is created for by the same
// command, so that it never exists without the tag: the removal of a pool
// dropped from spec.thinPools and the deletion of the LVMVolumeGroup remove
// only a pool the spec lists or one carrying that tag, and a pass stopped
// after lvcreate, by a read after it that timed out or by a command that
// outlives its deadline, runs nothing more on the pool.
func thinPoolCreateArgs(name, vg, lvmVolumeGroupName string, size int64, full bool) []string {
	sizeFlag, sizeArgument := "-L", fmt.Sprintf("%dk", size/1024)
	if full {
		sizeFlag, sizeArgument = "-l", "100%FREE"
	}
	return []string{"lvcreate", "-ay", sizeFlag, sizeArgument, "-T", vg + "/" + name,
		"--addtag", fmt.Sprintf("%s=%s", internal.LVMVolumeGroupTag, lvmVolumeGroupName)}
}
