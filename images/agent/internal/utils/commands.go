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

//go:generate go tool mockgen -copyright_file ../../../../hack/boilerplate.mockgen.txt -write_source_comment -destination=../mock_utils/$GOFILE -source=$GOFILE

package utils

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	golog "log"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

type Commands interface {
	LVMVersion(ctx context.Context) (string, string, error)
	GetBlockDevices(ctx context.Context) ([]internal.Device, string, bytes.Buffer, error)
	GetAllVGs(ctx context.Context) (data []internal.VGData, command string, stdErr bytes.Buffer, err error)
	GetVG(vgName string) (vgData internal.VGData, command string, stdErr bytes.Buffer, err error)
	GetAllLVs(ctx context.Context) (data []internal.LVData, command string, stdErr bytes.Buffer, err error)
	GetLV(ctx context.Context, vgName, lvName string) (lvData internal.LVData, command string, stdErr bytes.Buffer, err error)
	GetVGLVs(vgName string) (data []internal.LVData, command string, stdErr bytes.Buffer, err error)
	// ScanVGLVs is GetVGLVs that ctx abandons, as it does the scans of the whole node.
	ScanVGLVs(ctx context.Context, vgName string) (data []internal.LVData, command string, stdErr bytes.Buffer, err error)
	GetAllPVs(ctx context.Context) (data []internal.PVData, command string, stdErr bytes.Buffer, err error)
	GetPV(pvName string) (pvData internal.PVData, command string, stdErr bytes.Buffer, err error)
	CreatePV(ctx context.Context, vgName, path string) (string, error)
	CreateVGLocal(vgName, lvmVolumeGroupName string, pvNames []string) (string, error)
	CreateVGShared(vgName, lvmVolumeGroupName string, pvNames []string) (string, error)
	CreateThinPool(ctx context.Context, thinPoolName, vgName, lvmVolumeGroupName string, size int64) (string, error)
	CreateThinPoolFullVGSpace(ctx context.Context, thinPoolName, vgName, lvmVolumeGroupName string) (string, error)
	CreateThinLogicalVolumeFromSource(ctx context.Context, name string, sourceVgName string, sourceName string, tags []string) (string, error)
	CreateThinLogicalVolumeSnapshot(ctx context.Context, name string, sourceVgName string, sourceName string, tags []string) (string, error)
	CreateThinLogicalVolume(vgName, tpName, lvName string, size int64, tags []string) (string, error)
	CreateThickLogicalVolume(vgName, lvName string, size int64, contiguous bool, tags []string) (string, error)
	ExtendVG(vgName string, paths []string) (string, error)
	ExtendLV(size int64, vgName, lvName string) (string, error)
	ExtendThinPoolMetadata(ctx context.Context, vgName, poolName string, size uint64) (string, error)
	GrowThinPool(ctx context.Context, vgName, poolName string, size int64, full bool) (string, error)
	GetVGLogicalVolumes(ctx context.Context, vgName string) ([]internal.LVData, string, bytes.Buffer, error)
	ExtendLVFullVGSpace(vgName, lvName string) (string, error)
	ResizePV(ctx context.Context, vgName, pvName string) (string, error)
	RemoveVG(vgName string) (string, error)
	ReduceVG(ctx context.Context, vgName, pvName string) (string, error)
	RemovePV(vgName string, pvNames []string) (string, error)
	RemoveLV(ctx context.Context, vgName, lvName string) (string, error)
	RemoveLVIfUnchanged(ctx context.Context, lv internal.LVData) (string, error)
	VGChangeAddTag(ctx context.Context, vGName, tag string) (string, error)
	VGChangeReplaceTag(ctx context.Context, vGName, oldTag, newTag string) (string, error)
	LVChangeDelTag(ctx context.Context, lv internal.LVData, tag string) (string, error)
	LVChangeAddTag(ctx context.Context, vgName, lvName, tag string) (string, error)
	LVChangeAddTagIfUnchanged(ctx context.Context, lv internal.LVData, tag string) (string, error)
	RemoveEmptyThinPool(ctx context.Context, vgName, poolName string) (removed bool, command string, err error)
	VGActivate(ctx context.Context, vgName string, shared bool, before []internal.LVData) (string, error)
	LVActivate(ctx context.Context, vgName, lvName string) (string, error)
	VGScan(ctx context.Context) (string, error)
	PVScan(ctx context.Context) (string, error)
	UdevadmTrigger(ctx context.Context, paths []string) (string, error)
	UnmarshalDevices(out []byte) ([]internal.Device, error)
	ReTag(ctx context.Context, log logger.Logger, metrics *monitoring.Metrics, ctrlName string, owners VGOwnershipSource, cmdTimeout time.Duration) error

	CreateFileDevice(ctx context.Context, path string, sizeBytes int64) (string, error)
	AllocateFileRange(ctx context.Context, path string, offset, length int64) (string, error)
	GetFileAllocatedBytes(ctx context.Context, path string) (string, int64, error)
	GetFileUsage(ctx context.Context, path string) (string, internal.FileUsage, error)
	FillFileHoles(ctx context.Context, path string) (internal.HoleFill, error)
	DisableLoopDiscard(ctx context.Context, loopDev string) (changed bool, err error)
	SetThinPoolDiscards(ctx context.Context, vgName, poolName, mode string) (string, error)
	SetupLoopDevice(ctx context.Context, filePath string) (string, string, error)
	SetLoopDirectIO(ctx context.Context, loopDev string) (string, error)
	SetLoopCapacity(ctx context.Context, loopDev string) (string, error)
	DetachLoopDevice(ctx context.Context, loopDev string) (string, error)
	ListLoopDevices(ctx context.Context) (string, []internal.LoopDeviceEntry, error)
	FindLoopDeviceByFile(ctx context.Context, filePath string) (string, string, error)
	GetLoopBackingFile(ctx context.Context, loopDev string) (string, internal.LoopBackingFile, error)
	RemoveFileDevice(ctx context.Context, path string) (string, error)
	EnsureFileDeviceDirectory(ctx context.Context, directory string) (string, error)
	GetFilesystemSpace(ctx context.Context, directory string) (string, internal.FilesystemSpace, error)
	GetFilesystemInfo(ctx context.Context, directory string) (internal.FilesystemInfo, error)
	GetThinPoolUsage(ctx context.Context, vgName, poolName string) (internal.ThinPoolUsage, error)
	CreateOnDemandThinPool(ctx context.Context, vgName, poolName string, chunkBytes, metadataBytes int64, tag string) (string, error)
	AddThinPoolMetadata(ctx context.Context, vgName, poolName string, addBytes int64) (string, error)
	ExtendThinPoolToFreeSpace(ctx context.Context, vgName, poolName string) (string, error)
	SetThinPoolQueueWhenFull(ctx context.Context, vgName, poolName string) (string, error)
}

type commands struct {
	log        logger.Logger
	metrics    *monitoring.Metrics
	deadline   time.Duration
	newCommand func(string, ...string) *exec.Cmd
	warnings   *reportLogger
}

func NewCommands() Commands {
	return NewCommandsWithExecution(logger.NewNop(), nil, 30*time.Second)
}

// NewCommandsWithExecution configures the deadline and observations for detached
// logical-volume commands. Whole-node scans keep their caller's deadlines.
func NewCommandsWithExecution(log logger.Logger, metrics *monitoring.Metrics, deadline time.Duration) Commands {
	return &commands{log: log, metrics: metrics, deadline: deadline, warnings: &reportLogger{}}
}

// NewCommandsWithReportCommand substitutes the process used for LVM reports.
func NewCommandsWithReportCommand(build func(string, ...string) *exec.Cmd) Commands {
	return &commands{log: logger.NewNop(), deadline: defaultChangeDeadline, newCommand: build, warnings: &reportLogger{}}
}

// lvmDidExec is the variable every lvm the agent runs is started with. The
// agent's lvm (internal.LVMCmd) is the statically linked binary of LVM2, and on
// start a static lvm whose name is not lvm.static re-executes the node's own
// /usr/sbin/lvm when the node has one, unless LVM_DID_EXEC is set: the check is
// in lvm2_main of tools/lvmcmdline.c of LVM2 2.03.42, and LVM2 reads the
// variable nowhere else. Without it the agent ran the LVM the node had
// installed, of whatever version, on every node that had one. The static
// dmsetup the agent ships has no such check: it never hands over to the
// node's dmsetup, and gets no variable.
const lvmDidExec = "LVM_DID_EXEC=1"

// newLVMCommand builds every lvm command the agent runs: construct makes the
// process of nsenter with the arguments of lvmStaticExtendedArgs, and the
// environment the process got from construct — the agent's own when construct
// left it empty — is extended with lvmDidExec. nsenter passes that
// environment to lvm unchanged.
// TestLVMRunsOnlyThroughNewLVMCommand keeps the other ways to start lvm out of
// the agent.
func newLVMCommand(construct func(string, ...string) *exec.Cmd, args []string) *exec.Cmd {
	cmd := construct(internal.NSENTERCmd, lvmStaticExtendedArgs(args)...)
	if cmd.Env == nil {
		cmd.Env = os.Environ()
	}
	cmd.Env = append(cmd.Env, lvmDidExec)
	return cmd
}

// lvmCmd is the lvm command that no context kills: the one the detached
// executor runs (runCommandDetached), or one of a caller with no context.
func lvmCmd(args []string) *exec.Cmd {
	return newLVMCommand(exec.Command, args)
}

// lvmCmdContext is the lvm command that ctx kills when it ends.
func lvmCmdContext(ctx context.Context, args []string) *exec.Cmd {
	return newLVMCommand(func(name string, arg ...string) *exec.Cmd {
		return exec.CommandContext(ctx, name, arg...)
	}, args)
}

func (c commands) lvmCommand(args []string) *exec.Cmd {
	construct := exec.Command
	if c.newCommand != nil {
		construct = c.newCommand
	}
	return newLVMCommand(construct, args)
}

func (c commands) runLVMCommand(ctx context.Context, key string, cmd *exec.Cmd) (bytes.Buffer, bytes.Buffer, error) {
	if c.deadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.deadline)
		defer cancel()
	}
	for {
		out, stderr, err := runCommandDetached(ctx, key, cmd, c.log, c.metrics)
		if !strings.HasPrefix(key, "vgs:") || !errors.Is(err, ErrCommandStillRunning) {
			return out, stderr, err
		}
		// Discovery and metadata growth can read the same VG concurrently.
		// Each needs a fresh report; waiting and reading share one deadline.
		if done := CommandDone(key); done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return out, stderr, ctx.Err()
			}
		}
	}
}

func NewCommandsWithDeadline(deadline time.Duration) Commands {
	return NewCommandsWithExecution(logger.NewNop(), nil, deadline)
}

func (c *commands) GetBlockDevices(ctx context.Context) ([]internal.Device, string, bytes.Buffer, error) {
	return listBlockDevices(ctx, runLsblk, c.UnmarshalDevices, OwnedLoops())
}

// GetAllVGs lists the node's Volume Groups.
//
// Like the write commands, it goes through errIfNotBenign: lvm.static under
// nsenter prints a leaked file descriptor or a regex version mismatch and exits
// non-zero on an invocation that in fact produced a complete report, and taking
// that at face value is consequential for the callers that decide something on
// the answer — vgExistsOnNode reports VGCheckFailed, which takes an
// LVMVolumeGroup out of service, and ActivateAllManagedVGs refuses to activate
// anything. Silence is still a failure: `vgs` has no known no-op, so a non-zero
// exit with nothing on stderr means nobody knows what happened. An empty or
// truncated report is caught a line later by unmarshalVGs either way.
func (c commands) GetAllVGs(ctx context.Context) (data []internal.VGData, command string, stdErr bytes.Buffer, err error) {
	args := []string{"vgs", "-o", "+uuid,tags,shared,vg_attr,vg_extent_size", "--units", "B", "--nosuffix", "--reportformat", "json"}
	cmd := c.lvmCommand(args)

	// Filtered after the run, not before it: taken before, stdErr is still empty
	// and the returned buffer never carries anything.
	outs, stdErr, runErr := runScanDetached(ctx, "vgs", cmd)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	err = errIfNotBenignFiltered(cmd.String(), runErr, stdErr, filteredStdErr, silentExitIsFailure)
	if err = c.reportLog(ctx, "vgs", commandLog(outs.Bytes()), err); err != nil {
		return nil, cmd.String(), filteredStdErr, err
	}

	data, err = unmarshalVGs(outs.Bytes())
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to GetAllVGs, err: %w", err)
	}

	return data, cmd.String(), filteredStdErr, nil
}

func (c commands) GetVG(vgName string) (vgData internal.VGData, command string, stdErr bytes.Buffer, err error) {
	if c.deadline <= 0 {
		c.deadline = defaultChangeDeadline
	}
	args := []string{"vgs", "-o", "+uuid,tags,shared,vg_attr,vg_extent_size", "--units", "B", "--nosuffix", "--reportformat", "json", vgName}
	cmd := c.lvmCommand(args)
	outs, stdErr, err := c.runLVMCommand(context.Background(), "vgs:"+vgName, cmd)
	err = c.reportLog(context.Background(), "vgs", commandLog(outs.Bytes()), err)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	if err != nil {
		return vgData, cmd.String(), filteredStdErr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmd.String(), err, filteredStdErr.String())
	}

	data, err := unmarshalVGs(outs.Bytes())
	if err != nil {
		return vgData, cmd.String(), filteredStdErr, fmt.Errorf("unable to GetVG, err: %w", err)
	}
	vgData, err = theOnlyVG(data, vgName)
	if err != nil {
		return internal.VGData{}, cmd.String(), filteredStdErr, err
	}

	return vgData, cmd.String(), filteredStdErr, nil
}

func allLVsArgs() []string {
	return []string{"lvs", "-o", "+lv_name,vg_name,lv_attr,lv_size,pool_lv,vg_uuid,tags,thin_id,metadata_lv,lv_dm_path,chunk_size,data_percent,metadata_percent,discards,lv_uuid,vg_attr,data_lv,lv_parent,origin_uuid", "--units", "B", "--nosuffix", "--all", "--reportformat", "json"}
}

func (c commands) GetAllLVs(ctx context.Context) (data []internal.LVData, command string, stdErr bytes.Buffer, err error) {
	cmd := c.lvmCommand(allLVsArgs())

	var outs bytes.Buffer
	outs, stdErr, err = runScanDetached(ctx, "lvs", cmd)
	err = c.reportLog(ctx, "lvs", commandLog(outs.Bytes()), err)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmd.String(), err, filteredStdErr.String())
	}

	lvs, err := unmarshalLVs(outs.Bytes())
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to GetAllLVs, err: %w", err)
	}

	return lvs, cmd.String(), filteredStdErr, nil
}

func (c commands) GetLV(ctx context.Context, vgName, lvName string) (lvData internal.LVData, command string, stdErr bytes.Buffer, err error) {
	lvData = internal.LVData{}
	lvPath := filepath.Join("/dev", vgName, lvName)
	// Consumers use the same LV metadata as discovery, including the current
	// thin device ID needed to clean a volume before removing it.
	args := []string{"lvs", "-o", "+vg_uuid,tags,thin_id,metadata_lv,lv_dm_path,chunk_size,lv_uuid,vg_attr,origin_uuid", "--units", "B", "--nosuffix", "--reportformat", "json", lvPath}
	cmd := c.lvmCommand(args)
	outs, stdErr, err := c.runLVMCommand(ctx, "lvs:"+vgName+"/"+lvName, cmd)
	entries := commandLog(outs.Bytes())
	err = c.reportLog(ctx, "lvs", entries, err)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	if err != nil {
		// A report repaired by reportJSON can supply diagnostics, but only
		// valid JSON from lvs itself can establish absence for deletion.
		if len(entries) != 0 && !json.Valid(outs.Bytes()) {
			entries = nil
		}
		return lvData, cmd.String(), filteredStdErr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmd.String(), classifyGetLVError(vgName, lvName, err, filteredStdErr.String(), entries), filteredStdErr.String())
	}

	lv, err := unmarshalLVs(outs.Bytes())
	if err != nil {
		return lvData, cmd.String(), filteredStdErr, fmt.Errorf("unable to GetLV %s, err: %w", lvPath, err)
	}
	lvData, err = theOnlyLV(lv, lvPath, vgName)
	if err != nil {
		return internal.LVData{}, cmd.String(), filteredStdErr, err
	}

	return lvData, cmd.String(), filteredStdErr, nil
}

func vgLVsArgs(vgName string) []string {
	return []string{"lvs", "-o", "+vg_uuid,tags,vg_attr,lv_uuid,origin_uuid", "--units", "B", "--nosuffix", "--all", "--reportformat", "json", vgName}
}

func (c commands) ScanVGLVs(ctx context.Context, vgName string) (data []internal.LVData, command string, stdErr bytes.Buffer, err error) {
	cmd := c.lvmCommand(vgLVsArgs(vgName))

	var outs bytes.Buffer
	outs, stdErr, err = runScanDetached(ctx, "lvs "+vgName, cmd)
	err = c.reportLog(ctx, "lvs", commandLog(outs.Bytes()), err)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmd.String(), err, filteredStdErr.String())
	}

	lvs, err := unmarshalLVs(outs.Bytes())
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to ScanVGLVs %s, err: %w", vgName, err)
	}

	return lvs, cmd.String(), filteredStdErr, nil
}

func (c commands) GetVGLVs(vgName string) (data []internal.LVData, command string, stdErr bytes.Buffer, err error) {
	var outs bytes.Buffer
	cmd := c.lvmCommand(vgLVsArgs(vgName))
	cmd.Stdout = &outs
	cmd.Stderr = &stdErr

	err = cmd.Run()
	err = c.reportLog(context.Background(), "lvs", commandLog(outs.Bytes()), err)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmd.String(), err, filteredStdErr.String())
	}

	lvs, err := unmarshalLVs(outs.Bytes())
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to GetVGLVs %s, err: %w", vgName, err)
	}

	return lvs, cmd.String(), filteredStdErr, nil
}

// GetAllPVs lists the node's Physical Volumes.
//
// Filtered through errIfNotBenign for the same reason GetAllVGs is, and with
// more at stake: this listing is what gates every destructive file-device
// decision. A false failure makes cleanupFileDevices refuse to run and leaves
// the LVMVolumeGroup in Terminating with its finalizer, and makes
// rollbackProvisionedFileDevices and pvView fall back or do nothing. See
// silentExitPolicy for why silence still counts as a failure here.
func (c commands) GetAllPVs(ctx context.Context) (data []internal.PVData, command string, stdErr bytes.Buffer, err error) {
	args := []string{"pvs", "-o", "+pv_used,pv_uuid,vg_tags,vg_uuid,vg_systemid", "--units", "B", "--nosuffix", "--reportformat", "json"}
	cmd := c.lvmCommand(args)

	outs, stdErr, runErr := runScanDetached(ctx, "pvs", cmd)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	err = errIfNotBenignFiltered(cmd.String(), runErr, stdErr, filteredStdErr, silentExitIsFailure)
	if err = c.reportLog(ctx, "pvs", commandLog(outs.Bytes()), err); err != nil {
		return nil, cmd.String(), filteredStdErr, err
	}

	data, err = unmarshalPVs(outs.Bytes())
	if err != nil {
		return nil, cmd.String(), filteredStdErr, fmt.Errorf("unable to GetAllPVs, err: %w", err)
	}

	return data, cmd.String(), filteredStdErr, nil
}

func (c commands) GetPV(pvName string) (pvData internal.PVData, command string, stdErr bytes.Buffer, err error) {
	var outs bytes.Buffer
	pvData = internal.PVData{}
	args := []string{"pvs", "-o", "+pv_used,pv_uuid,vg_tags,vg_uuid,vg_systemid", "--units", "B", "--nosuffix", "--reportformat", "json", pvName}
	cmd := c.lvmCommand(args)
	cmd.Stdout = &outs
	cmd.Stderr = &stdErr

	err = cmd.Run()
	err = c.reportLog(context.Background(), "pvs", commandLog(outs.Bytes()), err)
	filteredStdErr := filterStdErr(cmd.String(), stdErr, benignAlwaysStdErr)
	if err != nil {
		return pvData, cmd.String(), filteredStdErr, fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmd.String(), err, filteredStdErr.String())
	}

	data, err := unmarshalPVs(outs.Bytes())
	if err != nil {
		return pvData, cmd.String(), filteredStdErr, fmt.Errorf("unable to GetPV, err: %w", err)
	}
	pvData, err = theOnlyPV(data, pvName)
	if err != nil {
		return internal.PVData{}, cmd.String(), filteredStdErr, err
	}

	return pvData, cmd.String(), filteredStdErr, nil
}

// silentExitPolicy says what a non-zero exit with an empty stderr means for a
// particular command. It is per-command because the honest answer differs:
//
//   - For a resize (`lvextend`), silence is tolerated. Some LVM versions report
//     a no-op `-l 100%VG` — which a thin pool sized 100% hits on every single
//     reconcile, since the pool always already fills the VG — without printing
//     anything, and calling that a failure makes a healthy pool flap
//     VGConfigurationApplied. This is the behaviour lvextend had before the
//     file-device work and it is deliberately preserved.
//
//   - For pvcreate and pvresize there is no such known no-op, so silence is an
//     unexplained failure and stays one. Accepting it would have CreatePV report
//     a PV label that was never written; the real error would then surface a
//     command later as a confusing vgcreate/vgextend failure, and — the reason
//     this matters here — a create rollback would run against a device whose
//     state nobody actually knows.
type silentExitPolicy bool

const (
	silentExitIsFailure silentExitPolicy = false
	silentExitIsBenign  silentExitPolicy = true
)

// deletedBackingFileMarker is what losetup (like
// /sys/block/<loop>/loop/backing_file) appends to a backing-file path whose
// inode has been unlinked while the loop device is still attached to it.
const deletedBackingFileMarker = "(deleted)"

// errIfNotBenign decides whether a finished lvm.static invocation actually
// failed. lvm.static run under nsenter routinely emits a benign line —
// "File descriptor N leaked on lvm invocation", a regex version mismatch, a
// no-op resize — and exits non-zero on an operation that in fact succeeded, so
// a bare non-zero exit cannot be taken at face value.
//
// stderr may only be given a vote when lvm itself chose the exit code, which is
// exactly one of the three ways a command can fail:
//
//   - it never started (binary missing, fork failure). There is no diagnostic to
//     filter and nothing ran, so this is always an error.
//   - it was killed by a signal — SIGKILL from the OOM killer, SIGTERM during
//     shutdown. lvm did not decide to fail and may have been cut off mid-write,
//     so whatever it had printed by then says nothing about the outcome. Always
//     an error, even though os/exec reports this as an *exec.ExitError too.
//   - it ran to completion and exited non-zero. Only here is stderr the
//     authority: if everything lvm printed was benign, the operation succeeded.
//
// The earlier `err != nil && filtered.Len() > 0` form collapsed all three, which
// silently turned every diagnostic-less failure into a success — a killed
// pvcreate would have had CreatePV claim a PV label that was never written.
//
// A non-zero exit with nothing at all on stderr is a fourth case, and it is the
// caller's to decide via silence: "everything lvm printed was benign" is a
// statement about output that exists, and an unexplained failure is not the same
// claim. See silentExitPolicy.
//
// allow says which lines count as benign for THIS command; see
// benignAlwaysStdErr for why that is not one global set.
func errIfNotBenign(cmdStr string, err error, stderr bytes.Buffer, allow []*regexp.Regexp, silence silentExitPolicy) error {
	if err == nil {
		return nil
	}
	return errIfNotBenignFiltered(cmdStr, err, stderr, filterStdErr(cmdStr, stderr, allow), silence)
}

// errIfNotBenignFiltered is errIfNotBenign for callers that already hold the
// filtered stderr because they return it as well. Filtering twice would work —
// a bytes.Buffer copy keeps its own read offset — but it would log every
// filtered line twice, which reads as two separate benign lines rather than one.
func errIfNotBenignFiltered(cmdStr string, err error, stderr, filtered bytes.Buffer, silence silentExitPolicy) error {
	if err == nil {
		return nil
	}

	failed := func() error {
		return lvmCommandError(cmdStr, err, stderr)
	}

	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return failed()
	}
	// ExitCode reports -1 when the process was terminated by a signal.
	if exitErr.ExitCode() < 0 {
		return failed()
	}
	if stderr.Len() == 0 && silence == silentExitIsFailure {
		return failed()
	}
	if filtered.Len() > 0 {
		return failed()
	}

	golog.Printf("WARNING: [errIfNotBenign] command '%s' exited with '%v' but printed only benign output; treating it as successful.", cmdStr, err)
	return nil
}

// ErrFileDeviceAbsent reports that a backing file is not there — the command ran,
// looked, and said so. It is deliberately NOT returned when the command never got
// to look, because the two answers lead to opposite decisions: "it is not there"
// permits the create-path rollback to remove the file it is about to create,
// while "I could not check" must not.
var ErrFileDeviceAbsent = errors.New("backing file does not exist")

// ranAndFailed reports whether the process actually ran to completion and chose a
// non-zero exit code, as opposed to never starting (binary missing, fork
// failure), being killed by a signal, or having its context cancelled or time out
// underneath it.
//
// It is the same distinction errIfNotBenign draws before it lets stderr vote,
// stated on its own because GetFileAllocatedBytes needs it for the opposite
// purpose: there, only a command that ran is allowed to conclude anything about
// the filesystem.
func reportedStdErr(command string, stderr bytes.Buffer) string {
	filtered := filterStdErr(command, stderr, benignAlwaysStdErr)
	return filtered.String()
}

func lvmCommandError(command string, err error, stderr bytes.Buffer) error {
	return fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", command, err, reportedStdErr(command, stderr))
}

func ranAndFailed(err error) bool {
	var exitErr *exec.ExitError
	// ExitCode reports -1 when the process was terminated by a signal, which is
	// how exec.CommandContext reports a deadline or a cancellation.
	return errors.As(err, &exitErr) && exitErr.ExitCode() > 0
}

// CreatePV writes an LVM Physical Volume label onto path.
//
// It takes a context because it is one of the two write commands the
// spec.fileDevices paths depend on (the other is ResizePV), and every other step
// of those sequences — fallocate, losetup, losetup -c — is already bounded by
// CMD_DEADLINE_DURATION. An unbounded pvcreate in the middle of a bounded
// sequence means the reconcile as a whole has no deadline, which is the one
// property the per-command budget exists to provide.
//
// vgName is the Volume Group the Physical Volume is made for: while pvcreate is left
// running, that group waits as well.
func (c commands) CreatePV(ctx context.Context, vgName, path string) (string, error) {
	args := []string{"pvcreate", path}
	cmd := lvmCmd(args)

	// A benign non-zero exit must not be reported as a failure: pvcreate has
	// already written the PV label by the time lvm.static complains about a
	// leaked file descriptor, and surfacing that as an error wrongly trips the
	// create/extend rollback against a device that is in fact a healthy PV.
	// A failure with nothing on stderr is not benign, though — pvcreate has no
	// known silent no-op, so silence means nobody knows what happened.
	_, stderr, runErr := c.runChange(ctx, cmd, vgName, path)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignAlwaysStdErr, silentExitIsFailure); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

// vgCreateArgs builds the vgcreate argv for a Volume Group of this module's.
//
// Shared by the local and shared variants rather than written out twice, because
// written out twice is how the shared one came to pass "--addtag" one time too
// many: vgcreate then read the second "--addtag" as the first one's value and the
// lvmVolumeGroupName tag as a positional device path, so a shared Volume Group was
// never tagged with its owning LVMVolumeGroup — the tag every ownership check in
// the agent, file devices included, reads. The tags are the part worth keeping in
// one place; the `--shared` flag is the only real difference.
func vgCreateArgs(vgName, lvmVolumeGroupName string, shared bool, pvNames []string) []string {
	args := []string{"vgcreate"}
	if shared {
		args = append(args, "--shared")
	}
	args = append(args, vgName)
	args = append(args, pvNames...)
	return append(args,
		"--addtag", internal.LVMTags[0],
		"--addtag", fmt.Sprintf("%s=%s", internal.LVMVolumeGroupTag, lvmVolumeGroupName),
	)
}

// CreateVGLocal assembles a Volume Group out of the given Physical Volumes and
// tags it as this module's.
//
// Filtered through errIfNotBenign for the same reason CreatePV is, and with the
// same stakes the create rollback already assumes: rollbackProvisionedFileDevices
// names "a pvcreate/vgcreate that materially succeeded but returned a non-zero
// status" as a state it has to defend against. Left unfiltered, a leaked file
// descriptor on an invocation that in fact wrote the VG metadata reaches
// reconcileLVGCreateFunc as VGCreationFailed and puts the LVMVolumeGroup in a
// failed state over a Volume Group that exists. Silence stays a failure: vgcreate
// has no known no-op.
func (c commands) CreateVGLocal(vgName, lvmVolumeGroupName string, pvNames []string) (string, error) {
	cmd := lvmCmd(vgCreateArgs(vgName, lvmVolumeGroupName, false, pvNames))

	_, stderr, runErr := c.runChange(context.Background(), cmd, append([]string{vgName}, pvNames...)...)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignAlwaysStdErr, silentExitIsFailure); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

// CreateVGShared is CreateVGLocal for a shared (clustered) Volume Group. Same
// benign-stderr treatment, for the same reason.
func (c commands) CreateVGShared(vgName, lvmVolumeGroupName string, pvNames []string) (string, error) {
	cmd := lvmCmd(vgCreateArgs(vgName, lvmVolumeGroupName, true, pvNames))

	_, stderr, runErr := c.runChange(context.Background(), cmd, append([]string{vgName}, pvNames...)...)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignAlwaysStdErr, silentExitIsFailure); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

// createThinPoolArgs has the tag set by lvcreate itself: a pool tagged by a
// separate command is left without an owner when the agent stops in between.
func createThinPoolArgs(vgName, poolName, tag string, options ...string) []string {
	args := append([]string{"lvcreate", "-ay", "--addtag", tag}, options...)
	return append(args, "-T", vgName+"/"+poolName)
}

func (c commands) CreateThinPool(ctx context.Context, thinPoolName, vgName, lvmVolumeGroupName string, size int64) (string, error) {
	return c.createThinPool(ctx, thinPoolName, vgName, thinPoolCreateArgs(thinPoolName, vgName, lvmVolumeGroupName, size, false))
}

func (c commands) CreateThinPoolFullVGSpace(ctx context.Context, thinPoolName, vgName, lvmVolumeGroupName string) (string, error) {
	return c.createThinPool(ctx, thinPoolName, vgName, thinPoolCreateArgs(thinPoolName, vgName, lvmVolumeGroupName, 0, true))
}

func (c commands) CreateThinLogicalVolumeFromSource(ctx context.Context, name string, sourceVgName string, sourceName string, tags []string) (string, error) {
	args := append(thinSnapshotArgs(name, sourceVgName, sourceName, tags), "--permission", "rw")
	return c.createSnapshotVolume(ctx, name, sourceVgName, args)
}

func (c commands) CreateThinLogicalVolumeSnapshot(ctx context.Context, name string, sourceVgName string, sourceName string, tags []string) (string, error) {
	args := append(thinSnapshotArgs(name, sourceVgName, sourceName, tags), "--permission", "r")
	return c.createSnapshotVolume(ctx, name, sourceVgName, args)
}

// thinSnapshotArgs builds the lvcreate argv for a thin snapshot of a thin LV.
//
// The segment type is given as `--type thin` rather than implied by `-s`, because
// `-s` makes lvcreate start from the COW "snapshot" segment type and check that
// the kernel has dm-snapshot before it opens the VG; it switches to thin only
// afterwards, once it sees a thin origin and no size. A node without dm_snapshot
// loaded then fails every snapshot, restore and clone with "snapshot: Required
// device-mapper target(s) not detected in your kernel", although a thin snapshot
// never uses that target. With `--type thin` and no size the free argument is
// still read as the snapshot origin, and the only target checked is thin.
func thinSnapshotArgs(name, sourceVgName, sourceName string, tags []string) []string {
	args := []string{"lvcreate", "--type", "thin", "-ay", "-kn", "-n", name, fmt.Sprintf("%s/%s", sourceVgName, sourceName), "-y"}
	return append(args, addTagArgs(tags)...)
}

// addTagArgs tags the volume in the lvcreate that creates it, so that there is no
// moment when it exists without its owner.
func addTagArgs(tags []string) []string {
	args := make([]string, 0, 2*len(tags))
	for _, tag := range tags {
		args = append(args, "--addtag", tag)
	}
	return args
}

func (c commands) createSnapshotVolume(ctx context.Context, name, vgName string, args []string) (string, error) {
	cmd := c.lvmCommand(args)
	_, stderr, err := c.runLVMCommand(ctx, "lvcreate:"+vgName+"/"+name, cmd)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

func thinVolumeArgs(vgName, tpName, lvName string, size int64, tags []string) []string {
	args := []string{"lvcreate", "-ay", "-T", fmt.Sprintf("%s/%s", vgName, tpName), "-n", lvName, "-V", fmt.Sprintf("%dk", size/1024), "-W", "y", "-y"}
	return append(args, addTagArgs(tags)...)
}

func (c commands) CreateThinLogicalVolume(vgName, tpName, lvName string, size int64, tags []string) (string, error) {
	cmd := c.lvmCommand(thinVolumeArgs(vgName, tpName, lvName, size, tags))

	_, stderr, err := c.runLVMCommand(context.Background(), "lvcreate:"+vgName+"/"+lvName, cmd)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}

	return cmd.String(), nil
}

func thickVolumeArgs(vgName, lvName string, size int64, contiguous bool, tags []string) []string {
	args := []string{"lvcreate", "-ay", "-n", fmt.Sprintf("%s/%s", vgName, lvName), "-L", fmt.Sprintf("%dk", size/1024), "-W", "y", "-y"}
	if contiguous {
		args = append(args, "--contiguous", "y")
	}
	return append(args, addTagArgs(tags)...)
}

func (c commands) CreateThickLogicalVolume(vgName, lvName string, size int64, contiguous bool, tags []string) (string, error) {
	cmd := lvmCmd(thickVolumeArgs(vgName, lvName, size, contiguous, tags))

	_, stderr, err := c.runChange(context.Background(), cmd, vgName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}

	return cmd.String(), nil
}

// ExtendVG adds devices to an existing Volume Group.
//
// Filtered through errIfNotBenign like CreatePV and CreateVGLocal, and this is
// the one where an unfiltered non-zero exit costs the most. Its error reaches
// reconcileLVGUpdateFunc, which writes VGConfigurationApplied=False with reason
// VGExtendFailed — a reason deliberately absent from the conditions watcher's
// acceptableReasons, so the aggregate Ready condition goes False and the
// scheduler stops placing volumes on a Volume Group that is serving every volume
// it has. A leaked file descriptor printed after vgextend had already written the
// metadata is not a reason to take storage out of service. Silence stays a
// failure: vgextend has no known no-op.
func (c commands) ExtendVG(vgName string, paths []string) (string, error) {
	args := []string{"vgextend", vgName}
	args = append(args, paths...)
	cmd := lvmCmd(args)

	_, stderr, runErr := c.runChange(context.Background(), cmd, append([]string{vgName}, paths...)...)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignAlwaysStdErr, silentExitIsFailure); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

func (c commands) ExtendLV(size int64, vgName, lvName string) (string, error) {
	args := []string{"lvextend", "-L", fmt.Sprintf("%dk", size/1024), filepath.Join("/dev", vgName, lvName)}
	cmd := lvmCmd(args)

	// A resize that changes nothing is the normal state of a thin pool sized as
	// a percentage of the VG, and not every LVM version explains itself when it
	// exits non-zero over one; see silentExitPolicy.
	_, stderr, runErr := c.runChange(context.Background(), cmd, vgName)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignResizeStdErr, silentExitIsBenign); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

func (c commands) ExtendLVFullVGSpace(vgName, lvName string) (string, error) {
	args := []string{"lvextend", "-l", "100%VG", filepath.Join("/dev", vgName, lvName)}
	cmd := lvmCmd(args)

	// The no-op case this tolerates is the rule rather than the exception here:
	// a 100% thin pool always already fills the VG. See silentExitPolicy.
	_, stderr, runErr := c.runChange(context.Background(), cmd, vgName)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignResizeStdErr, silentExitIsBenign); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

// GetThinPoolUsage reads vgName/poolName afresh — sizes, how full the data and
// the metadata are, the chunk size and lv_when_full — for the on-demand growth
// of file devices, which cannot wait for the next scan.
func (c commands) GetThinPoolUsage(ctx context.Context, vgName, poolName string) (internal.ThinPoolUsage, error) {
	args := []string{"lvs", "--reportformat", "json", "--units", "B", "--nosuffix",
		"-o", "lv_size,data_percent,lv_metadata_size,metadata_percent,chunk_size,lv_when_full,vg_free,vg_extent_size", vgName + "/" + poolName}
	out, err := c.runLVMOutput(ctx, args)
	if err != nil {
		return internal.ThinPoolUsage{}, err
	}
	u, err := parseThinPoolUsage(out)
	if err != nil {
		return u, err
	}
	// The volumes in the pool and the spare metadata volume: all LVs of the
	// Volume Group, hidden ones included.
	out, err = c.runLVMOutput(ctx, []string{"lvs", "-a", "--reportformat", "json", "--units", "B", "--nosuffix",
		"-o", "vg_name,vg_uuid,lv_name,lv_uuid,lv_size,pool_lv,lv_attr,data_percent,metadata_percent,metadata_lv,chunk_size", vgName})
	if err != nil {
		return u, err
	}
	u.AllocatedBytes, u.SpareBytes, err = parsePoolVolumes(out, poolName)
	return u, err
}

func (c commands) runLVMOutput(ctx context.Context, args []string) ([]byte, error) {
	cmd := lvmCmdContext(ctx, args)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err = c.reportLog(ctx, args[0], commandLog(stdout.Bytes()), err); err != nil {
		return nil, lvmCommandError(cmd.String(), err, stderr)
	}
	return stdout.Bytes(), nil
}

// Use the same lvs report for pool health, snapshot usage and allocation.
func parsePoolVolumes(out []byte, poolName string) (allocated, spare int64, err error) {
	lvs, err := unmarshalLVs(out)
	if err != nil {
		return 0, 0, err
	}
	if len(lvs) == 0 {
		return 0, 0, fmt.Errorf("missing lvs report for pool %s", poolName)
	}
	key := thinpoolusage.PoolKey{VG: lvs[0].VGName, Pool: poolName}
	pass := thinpoolusage.Pass{Pools: thinpoolusage.Classify(lvs, map[string]struct{}{key.VG: {}}, &key)}
	for _, lv := range lvs {
		if lv.VGUuid != lvs[0].VGUuid || lv.VGName != key.VG {
			return 0, 0, fmt.Errorf("ambiguous volume group for pool %s", poolName)
		}
		switch {
		case lv.PoolName == poolName:
			charge, err := ThinVolumeCharge(pass, lv)
			if err != nil {
				return 0, 0, err
			}
			if charge > uint64(math.MaxInt64-allocated) {
				return 0, 0, fmt.Errorf("allocation overflow in pool %s", poolName)
			}
			allocated += int64(charge)
		case strings.HasSuffix(strings.Trim(lv.LVName, "[]"), "_pmspare"):
			spare = lv.LVSize.Value()
		}
	}
	return allocated, spare, nil
}

func parseThinPoolUsage(out []byte) (internal.ThinPoolUsage, error) {
	var report struct {
		Report []struct {
			LV []map[string]string `json:"lv"`
		} `json:"report"`
	}
	if err := json.Unmarshal(out, &report); err != nil {
		return internal.ThinPoolUsage{}, fmt.Errorf("unable to parse lvs output: %w", err)
	}
	if len(report.Report) == 0 || len(report.Report[0].LV) != 1 {
		return internal.ThinPoolUsage{}, fmt.Errorf("lvs reported no single thin pool: %s", strings.TrimSpace(string(out)))
	}
	lv := report.Report[0].LV[0]
	num := func(key string) (int64, error) {
		v := strings.TrimSpace(lv[key])
		if v == "" {
			return 0, nil
		}
		return strconv.ParseInt(v, 10, 64)
	}
	pct := func(key string) (float64, error) {
		v := strings.TrimSpace(lv[key])
		if v == "" {
			return 0, nil
		}
		return strconv.ParseFloat(v, 64)
	}
	var u internal.ThinPoolUsage
	var err error
	if u.DataBytes, err = num("lv_size"); err != nil {
		return u, fmt.Errorf("lv_size: %w", err)
	}
	if u.MetadataBytes, err = num("lv_metadata_size"); err != nil {
		return u, fmt.Errorf("lv_metadata_size: %w", err)
	}
	if u.ChunkBytes, err = num("chunk_size"); err != nil {
		return u, fmt.Errorf("chunk_size: %w", err)
	}
	if u.VGFreeBytes, err = num("vg_free"); err != nil {
		return u, fmt.Errorf("vg_free: %w", err)
	}
	if u.ExtentBytes, err = num("vg_extent_size"); err != nil {
		return u, fmt.Errorf("vg_extent_size: %w", err)
	}
	if u.DataPercent, err = pct("data_percent"); err != nil {
		return u, fmt.Errorf("data_percent: %w", err)
	}
	if u.MetadataPercent, err = pct("metadata_percent"); err != nil {
		return u, fmt.Errorf("metadata_percent: %w", err)
	}
	u.WhenFull = strings.TrimSpace(lv["lv_when_full"])
	return u, nil
}

// CreateOnDemandThinPool creates the thin pool of a Volume Group with an OnDemand
// file device: on all the free space, with the chunk size and metadata size
// worked out for the size the pool will grow to rather than for the small file
// it starts on (LVM would size both for the latter, and metadata cannot be
// shrunk to fit a larger chunk later), and --errorwhenfull n so that a write
// that overtakes the growth queues instead of failing.
func (c commands) CreateOnDemandThinPool(ctx context.Context, vgName, poolName string, chunkBytes, metadataBytes int64, tag string) (string, error) {
	args := createThinPoolArgs(vgName, poolName, tag, "-l", "100%FREE",
		"--chunksize", fmt.Sprintf("%dk", chunkBytes/1024),
		"--poolmetadatasize", fmt.Sprintf("%dk", metadataBytes/1024),
		"--errorwhenfull", "n")
	return c.runLVM(ctx, vgName, args)
}

// AddThinPoolMetadata adds addBytes to the metadata of vgName/poolName (and
// to the pool's spare metadata volume, which LVM keeps the same size).
func (c commands) AddThinPoolMetadata(ctx context.Context, vgName, poolName string, addBytes int64) (string, error) {
	return c.runLVM(ctx, vgName, []string{"lvextend", "--poolmetadatasize", fmt.Sprintf("+%dk", addBytes/1024), vgName + "/" + poolName})
}

// ExtendThinPoolToFreeSpace gives all the free space of the Volume Group to the
// data of vgName/poolName. Nothing to give is not an error.
func (c commands) ExtendThinPoolToFreeSpace(ctx context.Context, vgName, poolName string) (string, error) {
	args := []string{"lvextend", "-l", "+100%FREE", vgName + "/" + poolName}
	cmd := lvmCmd(args)
	_, stderr, runErr := c.runChange(ctx, cmd, vgName)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignResizeStdErr, silentExitIsBenign); err != nil {
		return cmd.String(), err
	}
	return cmd.String(), nil
}

// SetThinPoolQueueWhenFull makes vgName/poolName queue writes when its data is
// full instead of failing them.
func (c commands) SetThinPoolQueueWhenFull(ctx context.Context, vgName, poolName string) (string, error) {
	return c.runLVM(ctx, vgName, []string{"lvchange", "--errorwhenfull", "n", vgName + "/" + poolName})
}

func (c commands) runLVM(ctx context.Context, vgName string, args []string) (string, error) {
	cmd := lvmCmd(args)
	_, stderr, err := c.runChange(ctx, cmd, vgName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

// ResizePV makes a Physical Volume take up the current size of its device. It
// is bounded by a context for the same reason CreatePV is: it is the last step
// of the in-place growth sequence, whose other two steps already are.
func (c commands) ResizePV(ctx context.Context, vgName, pvName string) (string, error) {
	args := []string{"pvresize", pvName}
	cmd := lvmCmd(args)

	// pvresize is filtered like CreatePV and ExtendLV: under nsenter lvm.static
	// prints "File descriptor N leaked on lvm.static invocation" and exits
	// non-zero on an operation that in fact succeeded, and treating that as a
	// failure is what once made the create rollback delete a live PV's backing
	// file and double the VG. Silence is still a failure, as for pvcreate: a
	// pvresize that did nothing and said nothing must not be reported as growth
	// that happened.
	_, stderr, runErr := c.runChange(ctx, cmd, vgName, pvName)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignAlwaysStdErr, silentExitIsFailure); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

func (c commands) RemoveVG(vgName string) (string, error) {
	args := []string{"vgremove", vgName}
	cmd := lvmCmd(args)

	_, stderr, err := c.runChange(context.Background(), cmd, vgName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}

	return cmd.String(), nil
}

func (c commands) ReduceVG(ctx context.Context, vgName, pvName string) (string, error) {
	args := []string{"vgreduce", vgName, pvName}
	cmd := lvmCmd(args)

	_, stderr, runErr := c.runChange(ctx, cmd, vgName, pvName)
	if err := errIfNotBenign(cmd.String(), runErr, stderr, benignAlwaysStdErr, silentExitIsFailure); err != nil {
		return cmd.String(), err
	}

	return cmd.String(), nil
}

// RemovePV wipes the labels of the Physical Volumes that were taken out of vgName. The
// group waits for it as well: LVM can name the same device differently next time.
func (c commands) RemovePV(vgName string, pvNames []string) (string, error) {
	args := []string{"pvremove"}
	args = append(args, pvNames...)
	cmd := lvmCmd(args)

	_, stderr, err := c.runChange(context.Background(), cmd, append([]string{vgName}, pvNames...)...)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

func (c commands) RemoveLVIfUnchanged(ctx context.Context, lv internal.LVData) (string, error) {
	if lv.VGName == "" || lv.LVName == "" || lv.LVUuid == "" {
		return "", fmt.Errorf("cannot remove LV without its VG, name and UUID")
	}
	// Select under the VG lock. As with RemoveEmptyThinPool, an empty
	// selection can exit successfully without removing anything.
	cmd := c.lvmCommand([]string{"lvremove", "-y", "-S", unchangedLVSelection(lv), lv.VGName})
	out, stderr, err := c.runLVMCommand(ctx, "lvremove:"+lv.VGName+"/"+lv.LVName, cmd)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	if !strings.Contains(out.String(), fmt.Sprintf("Logical volume %q successfully removed", lv.LVName)) {
		return cmd.String(), fmt.Errorf("lvremove did not confirm removal of %s/%s (UUID %s)", lv.VGName, lv.LVName, lv.LVUuid)
	}
	return cmd.String(), nil
}

func (c commands) RemoveLV(ctx context.Context, vgName, lvName string) (string, error) {
	args := []string{"lvremove", filepath.Join("/dev", vgName, lvName), "-y"}
	cmd := c.lvmCommand(args)

	_, stderr, err := c.runLVMCommand(ctx, "lvremove:"+vgName+"/"+lvName, cmd)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

func (c commands) VGChangeAddTag(ctx context.Context, vGName, tag string) (string, error) {
	args := []string{"vgchange", vGName, "--addtag", tag}
	cmd := lvmCmd(args)

	_, stdErr, err := c.runChange(ctx, cmd, vGName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stdErr)
	}
	return cmd.String(), nil
}

// VGChangeReplaceTag swaps the tags in one write of the metadata. With two commands the
// second one may never run, and the Volume Group is left with neither tag.
func (c commands) VGChangeReplaceTag(ctx context.Context, vGName, oldTag, newTag string) (string, error) {
	args := []string{"vgchange", vGName, "--deltag", oldTag, "--addtag", newTag}
	cmd := lvmCmd(args)

	_, stdErr, err := c.runChange(ctx, cmd, vGName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stdErr)
	}
	return cmd.String(), nil
}

func (c commands) LVChangeAddTag(ctx context.Context, vgName, lvName, tag string) (string, error) {
	args := []string{"lvchange", filepath.Join("/dev", vgName, lvName), "--addtag", tag}
	cmd := c.lvmCommand(args)
	_, stderr, err := c.runLVMCommand(ctx, "lvchange:"+vgName+"/"+lvName, cmd)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

func unchangedLVSelection(lv internal.LVData) string {
	// A string list has no regular expressions in a selection. ["a" && "b"] matches
	// exactly these tags, in any order, and "" matches none at all.
	tags := `""`
	if lv.LvTags != "" {
		tags = `["` + strings.Join(strings.Split(lv.LvTags, ","), `" && "`) + `"]`
	}
	return fmt.Sprintf(`lv_name="%s" && lv_uuid="%s" && lv_tags=%s`, lv.LVName, lv.LVUuid, tags)
}

func lvChangeAddTagIfUnchangedArgs(lv internal.LVData, tag string) []string {
	return []string{"lvchange", "--addtag", tag, "-S", unchangedLVSelection(lv), lv.VGName}
}

// LVChangeAddTagIfUnchanged adds the tag only if the Logical Volume still has the
// name, the UUID and the tags of lv. The check is a selection evaluated by lvchange
// itself, under the Volume Group's lock, so neither a tag of another owner nor
// another Logical Volume under the same name can slip in between. A selection that
// matches nothing is not an error for lvchange: the caller has to read the result.
func (c commands) LVChangeAddTagIfUnchanged(ctx context.Context, lv internal.LVData, tag string) (string, error) {
	if lv.VGName == "" || lv.LVName == "" || lv.LVUuid == "" {
		return "", fmt.Errorf("the tag %s is not added: the name or the UUID of LV %q of VG %q is not known", tag, lv.LVName, lv.VGName)
	}

	cmd := lvmCmd(lvChangeAddTagIfUnchangedArgs(lv, tag))

	_, stdErr, err := c.runChange(ctx, cmd, lv.VGName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stdErr)
	}
	return cmd.String(), nil
}

// RemoveEmptyThinPool removes the thin pool only if it holds no thin volumes,
// and reports whether it did. The check is a selection evaluated by lvremove
// itself, under the Volume Group's lock, so a volume created between a caller's
// check and this call keeps the pool: --yes on a plain lvremove would take the
// pool's volumes with it. A selection that matches nothing is not an error for
// lvremove, which is why the result is read from what it printed.
func (c commands) RemoveEmptyThinPool(ctx context.Context, vgName, poolName string) (bool, string, error) {
	args := []string{"lvremove", "-y", "-S", fmt.Sprintf("lv_name=%s && thin_count=0", poolName), vgName}
	cmd := c.lvmCommand(args)
	outs, stdErr, err := c.runLVMCommand(ctx, "lvremove:"+vgName+"/"+poolName, cmd)
	if err != nil {
		return false, cmd.String(), lvmCommandError(cmd.String(), err, stdErr)
	}
	return strings.Contains(outs.String(), fmt.Sprintf("Logical volume %q successfully removed", poolName)), cmd.String(), nil
}

func lvChangeDelTagArgs(lv internal.LVData, tag string) []string {
	if strings.HasPrefix(tag, cloneUID) {
		return []string{"lvchange", "--deltag", tag, "-S", unchangedLVSelection(lv), lv.VGName}
	}
	return []string{"lvchange", filepath.Join("/dev", lv.VGName, lv.LVName), "--deltag", tag}
}

func (c commands) LVChangeDelTag(ctx context.Context, lv internal.LVData, tag string) (string, error) {
	if strings.HasPrefix(tag, cloneUID) && (lv.LVUuid == "" || lv.VGName == "" || lv.LVName == "") {
		return "", fmt.Errorf("cannot clear cloneUID without the LV name, VG and LV UUID")
	}
	args := lvChangeDelTagArgs(lv, tag)
	cmd := lvmCmd(args)

	_, stdErr, err := c.runChange(ctx, cmd, lv.VGName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stdErr)
	}
	return cmd.String(), nil
}

func (c commands) VGActivate(ctx context.Context, vgName string, shared bool, before []internal.LVData) (string, error) {
	return c.vgActivate(ctx, vgName, shared, before, lvmCmd)
}

func (c commands) vgActivate(ctx context.Context, vgName string, shared bool, before []internal.LVData, build func([]string) *exec.Cmd) (string, error) {
	activateFlag := "-ay"
	if shared {
		activateFlag = "-asy"
	}
	args := []string{"vgchange", activateFlag, vgName}
	cmd := build(args)

	_, stderr, err := c.runChange(ctx, cmd, vgName)
	if err != nil {
		var exit *exec.ExitError
		if !shared && errors.As(err, &exit) && exit.ExitCode() == 5 && confirmPartialActivation(ctx, vgName, stderr.String(), before, build) {
			return cmd.String(), nil
		}
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

func (c commands) LVActivate(ctx context.Context, vgName, lvName string) (string, error) {
	lvPath := filepath.Join("/dev", vgName, lvName)
	args := []string{"lvchange", "-ay", lvPath}
	cmd := lvmCmd(args)

	_, stderr, err := c.runChange(ctx, cmd, vgName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

func (commands) VGScan(ctx context.Context) (string, error) {
	args := []string{"vgscan", "--cache"}
	cmd := lvmCmdContext(ctx, args)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

func (commands) PVScan(ctx context.Context) (string, error) {
	args := []string{"pvscan", "--cache"}
	cmd := lvmCmdContext(ctx, args)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	return cmd.String(), nil
}

// UdevadmTrigger sends a "change" uevent for the given device paths so that
// the host udev re-probes them and updates its database. This is necessary
// because lvm.static is built without udev integration: after pvcreate/vgcreate
// the udev DB stays stale and lsblk never reports LVM2_member as fstype.
//
// Defensive contract:
//   - When paths is empty the function returns ("", nil) without invoking
//     udevadm. Running `udevadm trigger --action=change` with no positional
//     arguments would otherwise trigger ALL matching devices on the host,
//     producing a burst of uevents that can disturb other udev consumers
//     (multipathd, sds-replicated-volume, etc.).
//   - "--" end-of-options is inserted before the path list so that any path
//     starting with '-' (an unexpected but cheap-to-defend case) is treated
//     as a positional argument rather than as an udevadm flag.
func (commands) UdevadmTrigger(ctx context.Context, paths []string) (string, error) {
	if len(paths) == 0 {
		return "", nil
	}

	extendedArgs := udevadmTriggerExtendedArgs(paths)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, extendedArgs...)
	// Cancellation kills nsenter, but its child can keep stderr open and
	// block both LVG finalization and the retry worker in cmd.Wait.
	cmd.WaitDelay = time.Second

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to run cmd: %s, err: %w, stderr: %s", cmd.String(), err, stderr.String())
	}
	return cmd.String(), nil
}

// udevadmTriggerExtendedArgs builds the argv passed to nsenter+udevadm for
// the change-uevent trigger after pvcreate/vgcreate. It is split out from
// UdevadmTrigger so that argv construction can be unit-tested without
// invoking exec.
//
// The first three argv slots are fixed (`udevadm`, `trigger`,
// `--action=change`); a literal `--` end-of-options separator is appended
// before the path list to guarantee that any path beginning with '-' is
// treated as a positional argument rather than an udevadm flag. Callers
// MUST guarantee len(paths) > 0; passing an empty slice would otherwise
// trigger ALL block devices on the host (udevadm-trigger(8) default).
func udevadmTriggerExtendedArgs(paths []string) []string {
	args := []string{"udevadm", "trigger", "--action=change", "--"}
	args = append(args, paths...)
	return nsentrerExpendedArgs(args[0], args[1:]...)
}

func (commands) UnmarshalDevices(out []byte) ([]internal.Device, error) {
	var devices internal.Devices
	if err := json.Unmarshal(out, &devices); err != nil {
		return nil, err
	}

	// lsblk reports PTTYPE on a partition too, naming the table of its parent
	// disk; Device.PartTableType is the table the device itself carries.
	for i := range devices.BlockDevices {
		if devices.BlockDevices[i].Type == internal.PartType {
			devices.BlockDevices[i].PartTableType = ""
		}
	}

	return devices.BlockDevices, nil
}

// ReTag walks managed LVs/VGs and replaces the legacy linstor tag with the
// current LVMTag. Each underlying LVM command is executed with its own
// timeout (derived from CMD_DEADLINE_DURATION) and the caller's context, so a
// stuck nsenter-backed command cannot block the agent indefinitely and a
// SIGTERM from kubelet propagates immediately to the child process.
//
// Volume Groups that live entirely on loop devices the agent does not own are
// skipped. This function WRITES LVM metadata — and worse than that, its write
// makes a Volume Group the module's own, since it replaces the legacy tag with
// storage.deckhouse.io/enabled=true, after which the discoverer will adopt it.
// Its only gate is the legacy tag, which a guest running LINSTOR inside a
// file-backed disk carries too; until spec.fileDevices removed `loop` from
// LVMGlobalFilter such a Volume Group was invisible to lvm.static and the
// question never arose. See utils/loopvg.go.
func (c *commands) ReTag(ctx context.Context, log logger.Logger, metrics *monitoring.Metrics, ctrlName string, owners VGOwnershipSource, cmdTimeout time.Duration) error {
	return reTag(ctx, c, log, metrics, ctrlName, owners, cmdTimeout)
}

// reTag is ReTag's body, taking the command set as a parameter so the ownership
// gate below can be tested. The method reads through the same interface it
// implements, which is otherwise impossible to stand in for.
func reTag(ctx context.Context, c Commands, log logger.Logger, metrics *monitoring.Metrics, ctrlName string, owners VGOwnershipSource, cmdTimeout time.Duration) error {
	log.Debug("start establishing which VGs are the module's own")
	start := time.Now()
	type vgsResult struct {
		data   []internal.VGData
		cmdStr string
	}
	vgsRes, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (vgsResult, error) {
		data, cmdStr, _, err := c.GetAllVGs(ctx)
		return vgsResult{data: data, cmdStr: cmdStr}, err
	})
	metrics.UtilsCommandsDuration(ctrlName, "vgs").Observe(metrics.GetEstimatedTimeInSeconds(start))
	metrics.UtilsCommandsExecutionCount(ctrlName, "vgs").Inc()
	log.Debug(fmt.Sprintf("exec cmd: %s", vgsRes.cmdStr))
	if err != nil {
		metrics.UtilsCommandsErrorsCount(ctrlName, "vgs").Inc()
		log.Error("unable to GetAllVGs", logger.Err(err))
		return err
	}

	start = time.Now()
	type pvsResult struct {
		data   []internal.PVData
		cmdStr string
	}
	pvsRes, pvsErr := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (pvsResult, error) {
		data, cmdStr, _, err := c.GetAllPVs(ctx)
		return pvsResult{data: data, cmdStr: cmdStr}, err
	})
	pvs, pvsCmd := pvsRes.data, pvsRes.cmdStr
	metrics.UtilsCommandsDuration(ctrlName, "pvs").Observe(metrics.GetEstimatedTimeInSeconds(start))
	metrics.UtilsCommandsExecutionCount(ctrlName, "pvs").Inc()
	log.Debug(fmt.Sprintf("exec cmd: %s", pvsCmd))
	if pvsErr != nil {
		// Retagging is a one-off migration of a legacy tag; not doing it costs
		// nothing until the next restart. Doing it to the wrong Volume Group cannot
		// be undone, because the tag it replaces is gone afterwards.
		metrics.UtilsCommandsErrorsCount(ctrlName, "pvs").Inc()
		log.Error("unable to GetAllPVs to establish which VGs are the module's own", logger.Err(pvsErr))
		return pvsErr
	}

	verdicts := ClassifyLoopVGs(ctx, log, c, cmdTimeout, vgsRes.data, pvs)
	loopOwnedVGs := SkipUnownedLoopVGs(log, "re-tag", vgsRes.data, verdicts)

	// thin pool
	log.Debug("start re-tagging LV")
	start = time.Now()
	type lvsResult struct {
		data   []internal.LVData
		cmdStr string
	}
	lvsRes, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (lvsResult, error) {
		data, cmdStr, _, err := c.GetAllLVs(ctx)
		return lvsResult{data: data, cmdStr: cmdStr}, err
	})
	metrics.UtilsCommandsDuration(ctrlName, "lvs").Observe(metrics.GetEstimatedTimeInSeconds(start))
	metrics.UtilsCommandsExecutionCount(ctrlName, "lvs").Inc()
	log.Debug(fmt.Sprintf("exec cmd: %s", lvsRes.cmdStr))
	if err != nil {
		metrics.UtilsCommandsErrorsCount(ctrlName, "lvs").Inc()
		log.Error("unable to GetAllLVs", logger.Err(err))
		return err
	}

	if !hasLegacyTag(loopOwnedVGs, lvsRes.data) {
		log.Debug("no VG or LV carries the legacy tag, nothing to re-tag")
		return nil
	}

	// An LV names its Volume Group but not its UUID, so LVs are matched by name.
	// A name shared by an owned and a foreign Volume Group therefore skips both,
	// which is the harmless direction: the legacy tag simply stays until the
	// duplicate is resolved.
	ownVGs, ownVGNames := ownVGsByUniqueName(vgsRes.data,
		FilterOwnedVGs(log, "re-tag", loopOwnedVGs, ownership(ctx, owners), func(msg string) { log.Info(msg) }))

	for _, lv := range lvsRes.data {
		if _, own := ownVGNames[lv.VGName]; !own {
			continue
		}
		tags := strings.Split(lv.LvTags, ",")
		for _, tag := range tags {
			if strings.Contains(tag, internal.LVMTags[0]) {
				continue
			}

			if strings.Contains(tag, internal.LVMTags[1]) {
				// The new tag goes first: without the old one nothing would tell that it is still to be added.
				start = time.Now()
				cmdStr, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
					return c.VGChangeAddTag(ctx, lv.VGName, internal.LVMTags[0])
				})
				metrics.UtilsCommandsDuration(ctrlName, "vgchange").Observe(metrics.GetEstimatedTimeInSeconds(start))
				metrics.UtilsCommandsExecutionCount(ctrlName, "vgchange").Inc()
				log.Debug(fmt.Sprintf("exec cmd: %s", cmdStr))
				if err != nil {
					metrics.UtilsCommandsErrorsCount(ctrlName, "vgchange").Inc()
					log.Error("unable to VGChangeAddTag", logger.Err(err))
					return err
				}

				start = time.Now()
				cmdStr, err = RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
					return c.LVChangeDelTag(ctx, lv, tag)
				})
				metrics.UtilsCommandsDuration(ctrlName, "lvchange").Observe(metrics.GetEstimatedTimeInSeconds(start))
				metrics.UtilsCommandsExecutionCount(ctrlName, "lvchange").Inc()
				log.Debug(fmt.Sprintf("exec cmd: %s", cmdStr))
				if err != nil {
					metrics.UtilsCommandsErrorsCount(ctrlName, "lvchange").Inc()
					log.Error("unable to LVChangeDelTag", logger.Err(err))
					return err
				}
			}
		}
	}
	log.Debug("end re-tagging LV")

	log.Debug("start re-tagging LVM")
	for _, vg := range ownVGs {
		tags := strings.Split(vg.VGTags, ",")
		for _, tag := range tags {
			if strings.Contains(tag, internal.LVMTags[0]) {
				continue
			}

			if strings.Contains(tag, internal.LVMTags[1]) {
				start = time.Now()
				cmdStr, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
					return c.VGChangeReplaceTag(ctx, vg.VGName, tag, internal.LVMTags[0])
				})
				metrics.UtilsCommandsDuration(ctrlName, "vgchange").Observe(metrics.GetEstimatedTimeInSeconds(start))
				metrics.UtilsCommandsExecutionCount(ctrlName, "vgchange").Inc()
				log.Debug(fmt.Sprintf("exec cmd: %s", cmdStr))
				if err != nil {
					metrics.UtilsCommandsErrorsCount(ctrlName, "vgchange").Inc()
					log.Error("unable to VGChangeReplaceTag", logger.Err(err))
					return err
				}
			}
		}
	}
	log.Debug("stop re-tagging LVM")

	return nil
}

func (commands) CreateFileDevice(ctx context.Context, path string, sizeBytes int64) (string, error) {
	args := nsentrerExpendedArgs(internal.FallocateCmd, "-l", strconv.FormatInt(sizeBytes, 10), path)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to create file device %s: %w, stderr: %s", path, err, stderr.String())
	}
	return cmd.String(), nil
}

// AllocateFileRange allocates length bytes of path starting at offset, extending
// the file if the range ends past it: `fallocate -o <offset> -l <length>`.
//
// It exists for growth. `fallocate -l <new size>` over a file that is already
// allocated up to its old size looks like a no-op for the existing part, but xfs
// reserves space for every stretch it walks — up to the maximum extent length,
// 8GiB with 4KiB blocks — before finding out that the stretch is already
// allocated. On an xfs filesystem with less free space than that, growing a
// backing file fails with ENOSPC even when the increment fits easily. Asking for
// the tail only makes xfs reserve what is actually being added. ext4 and btrfs
// behave the same either way.
func (commands) AllocateFileRange(ctx context.Context, path string, offset, length int64) (string, error) {
	args := nsentrerExpendedArgs(internal.FallocateCmd,
		"-o", strconv.FormatInt(offset, 10), "-l", strconv.FormatInt(length, 10), path)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to allocate %d bytes at offset %d of %s: %w, stderr: %s", length, offset, path, err, stderr.String())
	}
	return cmd.String(), nil
}

// FillFileHoles allocates every hole of the backing file at path on the node
// without changing its length; see fillHostFileHoles.
func (commands) FillFileHoles(ctx context.Context, path string) (internal.HoleFill, error) {
	return fillHostFileHoles(ctx, path)
}

// DisableLoopDiscard sets discard_max_bytes of loopDev to 0, so that discard
// from the volumes above stops punching holes into its backing file, and reports
// whether it had to change anything.
//
// It is best effort and the kernel decides how much it means: on 6.6 and 6.8 the
// device stops accepting discard; on 5.15 the value is accepted and discard keeps
// working; on 6.12 and the RHEL 9 kernel a loop device does not take discard in
// the first place. Thin pools on file devices are kept at --discards nopassdown
// for that reason, and holes that get punched anyway are filled again by
// FillFileHoles.
func (commands) DisableLoopDiscard(_ context.Context, loopDev string) (bool, error) {
	name := filepath.Base(loopDev)
	if !strings.HasPrefix(name, "loop") {
		return false, fmt.Errorf("%s is not a loop device", loopDev)
	}
	knob := filepath.Join("/sys/block", name, "queue", "discard_max_bytes")

	cur, err := os.ReadFile(knob)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", knob, err)
	}
	if strings.TrimSpace(string(cur)) == "0" {
		return false, nil
	}
	if err := os.WriteFile(knob, []byte("0"), 0); err != nil {
		return false, fmt.Errorf("write %s: %w", knob, err)
	}
	return true, nil
}

// SetThinPoolDiscards switches how the thin pool vgName/poolName handles discard:
// `lvchange --discards <mode>`. Switching between passdown and nopassdown works
// on an active pool with volumes in use.
func (c commands) SetThinPoolDiscards(ctx context.Context, vgName, poolName, mode string) (string, error) {
	args := []string{"lvchange", "--discards", mode, vgName + "/" + poolName}
	cmd := lvmCmd(args)

	_, stdErr, err := c.runChange(ctx, cmd, vgName)
	if err != nil {
		return cmd.String(), lvmCommandError(cmd.String(), err, stdErr)
	}
	return cmd.String(), nil
}

// GetFileUsage returns the apparent length of path, how many bytes it occupies on
// its filesystem (one `stat -c "%s %b %B"`), and whether [0, length) has holes
// (FIEMAP through the node's root, see fileHasHoles). A file whose extents could
// not be listed is reported as having holes. Failures of stat come back the same
// two ways as from GetFileAllocatedBytes.
func (commands) GetFileUsage(ctx context.Context, path string) (string, internal.FileUsage, error) {
	args := nsentrerExpendedArgs(internal.StatCmd, "-c", "%s %b %B", path)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		if ranAndFailed(err) {
			return cmd.String(), internal.FileUsage{}, fmt.Errorf("%w: %q: %w, stderr: %s", ErrFileDeviceAbsent, path, err, stderr.String())
		}
		return cmd.String(), internal.FileUsage{}, fmt.Errorf("unable to stat %q: %w, stderr: %s", path, err, stderr.String())
	}

	usage, err := parseStatFileUsage(stdout.String())
	if err != nil {
		return cmd.String(), internal.FileUsage{}, fmt.Errorf("unable to parse the size of %q: %w", path, err)
	}

	holes, err := hostFileHasHoles(ctx, path, usage.Length)
	usage.HasHoles = holes || err != nil || usage.AllocatedBytes < usage.Length
	return cmd.String(), usage, nil
}

// parseStatFileUsage parses the "<length> <blocks> <block-size>" output of
// `stat -c "%s %b %B"`.
func parseStatFileUsage(out string) (internal.FileUsage, error) {
	fields := strings.Fields(out)
	if len(fields) != 3 {
		return internal.FileUsage{}, fmt.Errorf("expected 3 fields, got %q", strings.TrimSpace(out))
	}
	length, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return internal.FileUsage{}, fmt.Errorf("invalid length %q: %w", fields[0], err)
	}
	if length < 0 {
		return internal.FileUsage{}, fmt.Errorf("negative length %d", length)
	}
	allocated, err := parseStatAllocatedBytes(fields[1] + " " + fields[2])
	if err != nil {
		return internal.FileUsage{}, err
	}
	return internal.FileUsage{Length: length, AllocatedBytes: allocated}, nil
}

// GetFileAllocatedBytes returns how many bytes path actually occupies on its
// filesystem: `%b` blocks of `%B` bytes each.
//
// Allocated, not apparent (`%s`), because the only caller asks this in order to
// work out how much more `fallocate` still has to reserve. For a file the agent
// itself created the two agree — `fallocate -l` allocates everything it
// declares. They part company for a sparse file that turns up under a managed
// path (restored with `cp --sparse`, pre-created with `truncate`, copied by
// hand), where the apparent size is the full one while nothing is on disk:
// trusting it would compute "nothing left to allocate", skip the free-space
// guard entirely, and let fallocate fill the node's filesystem — the DiskPressure
// eviction that guard exists to prevent.
//
// Failure comes back in two flavours, and the difference decides whether a
// rollback is later allowed to `rm` the file:
//
//   - ErrFileDeviceAbsent — stat ran, looked, and exited non-zero. For a path the
//     agent is about to create this is ENOENT in all but pathological cases, and
//     the pathological ones (EACCES, EIO, ESTALE) make the fallocate that follows
//     fail too, so nothing is ever removed on their account.
//   - any other error — stat never got to look: it could not be started, was
//     killed, or the per-command deadline expired. Nothing at all is known about
//     the path.
//
// Collapsing the two is what let a transient timeout be read as "the file is not
// there", after which the create-path rollback removed a backing file that
// carried a live PV. Distinguishing them by exit status rather than by parsing
// stderr keeps the check out of locale-dependent strerror text.
func (commands) GetFileAllocatedBytes(ctx context.Context, path string) (string, int64, error) {
	args := nsentrerExpendedArgs(internal.StatCmd, "-c", "%b %B", path)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		if ranAndFailed(err) {
			return cmd.String(), 0, fmt.Errorf("%w: %q: %w, stderr: %s", ErrFileDeviceAbsent, path, err, stderr.String())
		}
		return cmd.String(), 0, fmt.Errorf("unable to stat %q: %w, stderr: %s", path, err, stderr.String())
	}

	size, err := parseStatAllocatedBytes(stdout.String())
	if err != nil {
		return cmd.String(), 0, fmt.Errorf("unable to parse the allocated size of %q: %w", path, err)
	}
	return cmd.String(), size, nil
}

// parseStatAllocatedBytes parses the "<blocks> <block-size>" output of
// `stat -c "%b %B"` into the number of bytes the file occupies.
func parseStatAllocatedBytes(out string) (int64, error) {
	fields := strings.Fields(out)
	if len(fields) != 2 {
		return 0, fmt.Errorf("expected 2 fields, got %q", strings.TrimSpace(out))
	}
	blocks, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid block count %q: %w", fields[0], err)
	}
	blockSize, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid block size %q: %w", fields[1], err)
	}
	if blocks < 0 || blockSize < 0 {
		return 0, fmt.Errorf("negative block count %d or block size %d", blocks, blockSize)
	}
	return blocks * blockSize, nil
}

func (commands) SetupLoopDevice(ctx context.Context, filePath string) (string, string, error) {
	// --nooverlap makes losetup reuse an already-attached loop for this
	// backing file (printing it via --show) instead of binding a second
	// minor to the same file. Without it, a race between the startup
	// reattach and the reconciler's provision step — or an existing
	// attachment that FindLoopDeviceByFile reported only under an alias —
	// would leak an extra loop device that nothing ever reaps.
	//
	// Direct I/O is deliberately NOT requested here; see SetLoopDirectIO for
	// why it has to be a separate, best-effort call.
	args := nsentrerExpendedArgs(internal.LosetupCmd, "--find", "--nooverlap", "--show", filePath)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), "", fmt.Errorf("unable to setup loop device for %s: %w, stderr: %s", filePath, err, stderr.String())
	}

	loopDev := strings.TrimSpace(stdout.String())
	// Registered here rather than at the call sites, because the very next thing
	// every caller does is run an LVM command against this device — pvcreate,
	// vgcreate, vgextend — and internal.LVMGlobalFilter rejects /dev/loop* until
	// the device is known to be ours. A call site that forgot to register would
	// hand lvm a device it has just been told to ignore, and the failure would read
	// as "pvcreate refused the device" with nothing pointing at the filter.
	RememberLoopIfManaged(filePath, loopDev)

	return cmd.String(), loopDev, nil
}

// SetLoopDirectIO asks the loop driver to open the backing file with O_DIRECT so
// reads and writes bypass the backing filesystem's page cache. Our stack layers
// a filesystem on top of LVM on top of the loop on top of the node's
// filesystem; without direct I/O every page is cached twice (once for the
// volume's filesystem, once for the backing file), doubling the RAM footprint
// and throttling throughput.
//
// It is a separate command, and its failure must be treated as a warning rather
// than an error, because `LOOP_SET_DIRECT_IO` is not best-effort in the kernel:
// loop_set_dio() returns -EINVAL when direct I/O could not be enabled — which is
// the case for any backing filesystem without an ->direct_IO implementation
// (tmpfs is the obvious one) or with an incompatible alignment. losetup applies
// --direct-io AFTER attaching the device, so folding it into SetupLoopDevice
// produced a non-zero exit with the loop already bound and nothing printed on
// stdout: the caller saw a failure, removed the backing file it had just
// created, and left the minor stranded on a deleted inode holding disk space
// that the filesystem could never reclaim — once per reconcile, forever.
//
// Buffered I/O is a performance regression. It is not a reason to refuse to
// provision storage.
func (commands) SetLoopDirectIO(ctx context.Context, loopDev string) (string, error) {
	args := nsentrerExpendedArgs(internal.LosetupCmd, "--direct-io=on", loopDev)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to enable direct I/O on loop device %s: %w, stderr: %s", loopDev, err, stderr.String())
	}
	return cmd.String(), nil
}

// SetLoopCapacity makes the loop driver re-read the size of its backing file
// (the LOOP_SET_CAPACITY ioctl). It is what turns a grown backing file into a
// grown block device, and it works on a live device: the filesystems and
// logical volumes stacked on top stay mounted and in use throughout.
//
// Shrinking is not the mirror image of this and is not supported anywhere in the
// growth path. Note that `fallocate -l` cannot shrink a file — with mode 0 it
// only ever allocates and, if needed, extends — so a smaller requested size is a
// no-op rather than a truncation. The reason shrinking is refused is not the
// file: it is that giving capacity back requires shrinking the Volume Group
// (pvmove + vgreduce), which the module does not do for block devices either.
func (commands) SetLoopCapacity(ctx context.Context, loopDev string) (string, error) {
	args := nsentrerExpendedArgs(internal.LosetupCmd, "-c", loopDev)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to refresh capacity of loop device %s: %w, stderr: %s", loopDev, err, stderr.String())
	}
	return cmd.String(), nil
}

func (commands) DetachLoopDevice(ctx context.Context, loopDev string) (string, error) {
	// An abandoned pvcreate or vgcreate can still be writing to it.
	if err := LVMChangePending(loopDev); err != nil {
		return "", err
	}

	args := nsentrerExpendedArgs(internal.LosetupCmd, "-d", loopDev)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to detach loop device %s: %w, stderr: %s", loopDev, err, stderr.String())
	}

	// The minor goes back to the kernel's pool the moment this succeeds, and what
	// it is handed to next may well be a virtual machine's disk. An exemption left
	// behind here is an exemption for somebody else's storage.
	ForgetOwnedLoop(loopDev)

	return cmd.String(), nil
}

// ListLoopDevices enumerates the node's loop devices together with the files
// behind them.
//
// One command for the whole table rather than GetLoopBackingFile per device: this
// runs on every cache fill (utils.RefreshOwnedLoops) and a hypervisor carries a
// loop device per block-mode volume of every virtual machine on it — a hundred and
// fifty of them is ordinary, and that many nsenter calls per scan is not.
func (commands) ListLoopDevices(ctx context.Context) (string, []internal.LoopDeviceEntry, error) {
	args := nsentrerExpendedArgs(internal.LosetupCmd, "--noheadings", "--output", "NAME,BACK-FILE")
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), nil, fmt.Errorf("unable to list loop devices: %w, stderr: %s", err, stderr.String())
	}

	return cmd.String(), parseLoopDeviceTable(stdout.String()), nil
}

// parseLoopDeviceTable reads `losetup --noheadings --output NAME,BACK-FILE`.
//
// The device is the first field and the backing file is everything after it: a
// path may contain spaces, and the " (deleted)" marker losetup appends is itself
// separated by one. Splitting on all whitespace would silently truncate both, and
// a truncated path fails the ownership check — which would hide the agent's own
// file-backed device from lvm rather than admit somebody else's.
func parseLoopDeviceTable(out string) []internal.LoopDeviceEntry {
	lines := strings.Split(out, "\n")
	entries := make([]internal.LoopDeviceEntry, 0, len(lines))

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		device, backing, found := strings.Cut(trimmed, " ")
		if !found {
			// A loop device with no backing file at all: losetup lists it while it is
			// being torn down. Nothing to own.
			continue
		}
		entries = append(entries, internal.LoopDeviceEntry{
			Device:  device,
			Backing: parseBackingFile(backing),
		})
	}

	return entries
}

func (commands) FindLoopDeviceByFile(ctx context.Context, filePath string) (string, string, error) {
	args := nsentrerExpendedArgs(internal.LosetupCmd, "-j", filePath)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), "", fmt.Errorf("unable to find loop device for %s: %w, stderr: %s", filePath, err, stderr.String())
	}

	devices := parseLoopDeviceListing(stdout.String())
	switch len(devices) {
	case 0:
		return cmd.String(), "", nil
	case 1:
		// Already attached, so nothing registered it: this is the startup path after
		// a restart, where the loops of a file-backed Volume Group survived and the
		// in-process registry did not. Without this the LVM filter would hide the
		// node's own Volume Group until the first cache fill refreshed the set.
		RememberLoopIfManaged(filePath, devices[0])
		return cmd.String(), devices[0], nil
	default:
		// Two loop devices over one backing file are two Physical Volumes of the
		// same size over the same blocks — the state in which a file-backed Volume
		// Group silently doubled on a real cluster, with half of it on a loop whose
		// file had been unlinked. Returning the first device and moving on would let
		// every caller act on half the picture: provisioning would report "already
		// attached", cleanup would detach one of the two and `rm` the file the other
		// is still reading. So it is reported instead. The first device is still
		// returned, for the callers that only log it.
		return cmd.String(), devices[0], fmt.Errorf("%s is attached to %d loop devices (%s); refusing to act on one of them",
			filePath, len(devices), strings.Join(devices, ", "))
	}
}

// parseLoopDeviceListing extracts the loop device names from `losetup -j <file>`
// output, which prints one `/dev/loopN: <offset> <backing-file>` line per loop
// device bound to the file and nothing at all when there is none.
//
// Blank lines are dropped rather than turned into an empty device name: an empty
// name would be indistinguishable from "not attached" for a caller counting the
// result, which is what decides whether provisioning creates a second file.
func parseLoopDeviceListing(out string) []string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	devices := make([]string, 0, len(lines))
	for _, line := range lines {
		dev, _, _ := strings.Cut(line, ":")
		if dev = strings.TrimSpace(dev); dev != "" {
			devices = append(devices, dev)
		}
	}
	return devices
}

// GetLoopBackingFile returns the backing file loopDev is currently attached to.
// An empty Path means the device is not attached.
//
// Implemented via `losetup --noheadings --output BACK-FILE <loopDev>` so
// the agent does not have to spawn `cat /sys/block/<loop>/loop/backing_file`
// in the host PID namespace just to read a single value. Goes through the
// same nsenter wrapper as every other host command in this package so the
// argv stays unit-testable.
//
// The result carries the Deleted flag separately from the path rather than
// collapsing the two, because the two callers need opposite things from it:
// cleanup has to recognise an unlinked file as ours in order to detach the
// minor, while provisioning has to know the file is gone in order NOT to create
// a second one at the same path.
func (commands) GetLoopBackingFile(ctx context.Context, loopDev string) (string, internal.LoopBackingFile, error) {
	args := nsentrerExpendedArgs(internal.LosetupCmd, "--noheadings", "--output", "BACK-FILE", loopDev)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), internal.LoopBackingFile{}, fmt.Errorf("unable to read backing file for %s: %w, stderr: %s", loopDev, err, stderr.String())
	}
	return cmd.String(), parseBackingFile(stdout.String()), nil
}

// parseBackingFile splits the backing-file path losetup reports from the
// " (deleted)" marker it appends when the file has been unlinked while the loop
// is still attached, e.g. "/data/sds-vg-a.d0.img (deleted)".
//
// The marker has to come off the path: leaving it in makes
// IsManagedFileDevicePath miss the basename, cleanup refuse to detach the loop
// and the minor stay on the node forever. It also has to be reported, because a
// loop reading from a file nobody can open again is not a healthy file device
// and must not be published as one.
func parseBackingFile(out string) internal.LoopBackingFile {
	trimmed := strings.TrimSpace(out)
	path := strings.TrimSuffix(trimmed, deletedBackingFileMarker)
	return internal.LoopBackingFile{
		Path:    strings.TrimSpace(path),
		Deleted: len(path) != len(trimmed),
	}
}

func (commands) RemoveFileDevice(ctx context.Context, path string) (string, error) {
	args := nsentrerExpendedArgs(internal.RmCmd, "-f", path)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to remove file device %s: %w, stderr: %s", path, err, stderr.String())
	}
	return cmd.String(), nil
}

// EnsureFileDeviceDirectory creates directory (and any missing parents) on the
// host so the backing file can be allocated into it. The agent runs in PID 1's
// mount namespace, so this is `mkdir -p` against the node's root filesystem.
// `mkdir -p` is idempotent (no error if the directory already exists) and fails
// only when the path is genuinely unusable — a read-only filesystem, or a
// non-directory component along the way.
func (commands) EnsureFileDeviceDirectory(ctx context.Context, directory string) (string, error) {
	args := nsentrerExpendedArgs(internal.MkdirCmd, "-p", directory)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), fmt.Errorf("unable to create directory %q on the node: %w, stderr: %s", directory, err, stderr.String())
	}
	return cmd.String(), nil
}

// GetFilesystemSpace measures the filesystem holding directory: how many bytes
// can still be allocated in it, and how large it is in total.
//
// The available figure lets the caller refuse an oversized backing file before
// `fallocate` fails halfway. The total is what turns that into a guard against a
// node-level outage rather than merely against ENOSPC: the caller keeps a share
// of the filesystem free (see ReconcilerConfig.FileDevicesMinFreeSpacePercent),
// because kubelet starts evicting at `nodefs.available<10%` by default, long
// before the filesystem is actually full.
//
// It reads both with one `stat -f` in PID 1's mount namespace (the agent itself
// does not share the host mount namespace, so a Go syscall.Statfs would measure
// the wrong filesystem): %S is the fundamental block size, %b the total block
// count and %a the count of blocks available to a non-superuser. Using %a rather
// than %f deliberately leaves the filesystem's own superuser reserve untouched
// on top of the configured share.
func (commands) GetFilesystemSpace(ctx context.Context, directory string) (string, internal.FilesystemSpace, error) {
	args := nsentrerExpendedArgs(internal.StatCmd, "-f", "-c", "%S %b %a", directory)
	cmd := exec.CommandContext(ctx, internal.NSENTERCmd, args...)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return cmd.String(), internal.FilesystemSpace{}, fmt.Errorf("unable to stat filesystem for %q: %w, stderr: %s", directory, err, stderr.String())
	}

	space, err := parseStatfsSpace(stdout.String())
	if err != nil {
		return cmd.String(), internal.FilesystemSpace{}, fmt.Errorf("unable to parse free space for %q: %w", directory, err)
	}
	return cmd.String(), space, nil
}

// parseStatfsSpace parses the "<block-size> <total-blocks> <available-blocks>"
// output of `stat -f -c "%S %b %a"` into a FilesystemSpace.
//
// A non-positive block size or total block count is rejected rather than passed
// on: no real filesystem reports one, and the caller reads TotalBytes <= 0 as
// "size unknown, skip the reserve" — a value that must never be reachable from a
// successful stat.
func parseStatfsSpace(out string) (internal.FilesystemSpace, error) {
	fields := strings.Fields(out)
	if len(fields) != 3 {
		return internal.FilesystemSpace{}, fmt.Errorf("expected 3 fields, got %q", strings.TrimSpace(out))
	}
	blockSize, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return internal.FilesystemSpace{}, fmt.Errorf("invalid block size %q: %w", fields[0], err)
	}
	totalBlocks, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return internal.FilesystemSpace{}, fmt.Errorf("invalid total block count %q: %w", fields[1], err)
	}
	availBlocks, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		return internal.FilesystemSpace{}, fmt.Errorf("invalid available block count %q: %w", fields[2], err)
	}
	if blockSize <= 0 || totalBlocks <= 0 {
		return internal.FilesystemSpace{}, fmt.Errorf("non-positive block size %d or total block count %d", blockSize, totalBlocks)
	}
	if availBlocks < 0 {
		return internal.FilesystemSpace{}, fmt.Errorf("negative available block count %d", availBlocks)
	}
	return internal.FilesystemSpace{
		AvailableBytes: blockSize * availBlocks,
		TotalBytes:     blockSize * totalBlocks,
	}, nil
}

// lvmAdvisoryLine matches a line lvm prints on STDOUT instead of stderr — one of
// its log_print/log_warn advisories, e.g.
//
//	Consider pruning vg-1 VG archive with more then 1032 MiB in 11272 files (check archiving is needed in lvm.conf).
//
// Under --reportformat json these land wherever lvm happened to emit them, which
// is in the MIDDLE of the report and not only in front of it, so skipping a
// prefix is not enough — the line has to be dropped wherever it appears.
//
// Keying on "starts with a letter" is safe for an lvm report and only for an lvm
// report: every line of one begins with a structural character or a quoted key,
// never with a bare word.
//
// (?m) is what lets the same pattern answer both questions asked of it: "does
// this buffer contain such a line at all" (the cheap pre-check over the whole
// report) and "is this line one" (per line, after the scanner has stripped the
// newline). Without it `^` would only ever match at byte zero and the pre-check
// would miss every advisory that is not the very first thing lvm printed — which
// is all of them, since the report opens with `{`. The character class is spelled
// out rather than [[:space:]] so that it cannot span a line break.
var lvmAdvisoryLine = regexp.MustCompile(`(?m)^[ \t]*[A-Za-z]`)

// maxReportLine caps one line of an lvm JSON report. lvm puts a whole object on
// a single line, so the longest line grows with the number of columns, not with
// the number of Volume Groups or Logical Volumes.
const maxReportLine = 1 << 20

// reportJSON returns out without the advisory lines lvm mixes into its JSON
// report on stdout.
//
// One such line is enough to take a node out of service: unmarshalVGs fails,
// scanner.fillTheCache returns an error on every pass, and neither the
// BlockDevice nor the LVMVolumeGroup discoverer runs on that node again — while
// the report itself is complete and correct both before and after the advisory.
// That is what happened on four nodes of a 20-node cluster once /etc/lvm/archive
// had grown past lvm's pruning threshold.
func reportJSON(out []byte) []byte {
	if !lvmAdvisoryLine.Match(out) {
		return out
	}

	var kept bytes.Buffer
	kept.Grow(len(out))
	scanner := bufio.NewScanner(bytes.NewReader(out))
	scanner.Buffer(make([]byte, 0, 64*1024), maxReportLine)
	for scanner.Scan() {
		line := scanner.Bytes()
		if lvmAdvisoryLine.Match(line) {
			golog.Printf("WARNING: [reportJSON] dropping a non-JSON line lvm printed on stdout inside its report. Line: '%s'.", bytes.TrimSpace(line))
			continue
		}
		kept.Write(line)
		kept.WriteByte('\n')
	}
	if err := scanner.Err(); err != nil {
		// The filtered copy is truncated and would fail to parse for a second,
		// unrelated reason. Hand back the raw bytes so the error the caller reports
		// describes what lvm actually printed.
		golog.Printf("WARNING: [reportJSON] unable to scan the report, using it verbatim: %v.", err)
		return out
	}

	return kept.Bytes()
}

// reportParseError explains a failed report parse in terms of what lvm printed.
//
// Without the head of stdout the log says only `invalid character 'C' looking
// for beginning of value` and drops the buffer that named byte came from, so the
// only way to learn what lvm said is to reproduce the command on the node by
// hand — which is not something the error's reader can do a day later.
func reportParseError(err error, raw []byte) error {
	const headLen = 240

	head := bytes.TrimSpace(raw)
	truncated := ""
	if len(head) > headLen {
		head, truncated = head[:headLen], "..."
	}

	return fmt.Errorf("%w; lvm printed on stdout: %q%s", err, head, truncated)
}

// theOnlyVG, theOnlyLV and theOnlyPV turn a targeted lvm report into the one row
// the caller asked for, or into an error saying why there is no such row.
//
// Separated from the commands so the three decisions can be tested — the commands
// themselves shell out through nsenter and cannot be — and because they encode the
// same rule from three angles: an object's NAME is not its identity.
//
// Neither an empty nor a multi-row report may be indexed into. Zero rows used to be
// an index-out-of-range panic, and lvm exits 0 with an empty report often enough
// (the object went away between two commands, or devices/global_filter hid it) that
// the agent must not die on it. More than one row means the name the caller used
// does not identify one object, and picking a row hands them somebody else's
// storage under their own name.
func theOnlyVG(rows []internal.VGData, vgName string) (internal.VGData, error) {
	// Two Volume Groups may share a name — that is what lvm's "VG name %s is used by
	// VGs %s and %s" warning is about, and on a hypervisor it takes nothing more than
	// a guest creating a `vg-1` of its own inside a disk this node can see. Neither
	// answer is this function's to pick, so the caller is told to resolve it by UUID.
	switch len(rows) {
	case 1:
		return rows[0], nil
	case 0:
		return internal.VGData{}, fmt.Errorf("unable to GetVG %s: lvm reported no such VG", vgName)
	default:
		uuids := make([]string, 0, len(rows))
		for _, vg := range rows {
			uuids = append(uuids, vg.VGUUID)
		}
		return internal.VGData{}, fmt.Errorf("unable to GetVG %s: the name is used by %d VGs (UUIDs: %s), so it does not identify one", vgName, len(rows), strings.Join(uuids, ", "))
	}
}

func theOnlyLV(rows []internal.LVData, lvPath, vgName string) (internal.LVData, error) {
	// Here the path itself is ambiguous: /dev/<vg>/<lv> names a Volume Group by name,
	// so a duplicate VG name makes lvm report an LV per candidate. Every caller treats
	// an error as "warn and retry", which is the right outcome — picking a row would
	// report a foreign LV's size as our volume's.
	switch len(rows) {
	case 1:
		return rows[0], nil
	case 0:
		return internal.LVData{}, fmt.Errorf("unable to GetLV %s: lvm reported no such LV", lvPath)
	default:
		vgUUIDs := make([]string, 0, len(rows))
		for _, lv := range rows {
			vgUUIDs = append(vgUUIDs, lv.VGUuid)
		}
		return internal.LVData{}, fmt.Errorf("unable to GetLV %s: the path matches %d LVs across VGs sharing the name %s (VG UUIDs: %s)", lvPath, len(rows), vgName, strings.Join(vgUUIDs, ", "))
	}
}

func theOnlyPV(rows []internal.PVData, pvName string) (internal.PVData, error) {
	// A device path does identify one PV, so the multi-row case is not a thing here —
	// but the empty one is: this is the only listing that runs against a device the
	// agent may have just detached.
	if len(rows) == 0 {
		return internal.PVData{}, fmt.Errorf("unable to GetPV %s: lvm reported no such PV", pvName)
	}
	return rows[0], nil
}

func unmarshalPVs(out []byte) ([]internal.PVData, error) {
	var pvR internal.PVReport

	if err := json.Unmarshal(reportJSON(out), &pvR); err != nil {
		return nil, reportParseError(err, out)
	}

	pvs := make([]internal.PVData, 0, len(pvR.Report))
	for _, rep := range pvR.Report {
		pvs = append(pvs, rep.PV...)
	}

	return pvs, nil
}

func unmarshalVGs(out []byte) ([]internal.VGData, error) {
	var vgR internal.VGReport

	if err := json.Unmarshal(reportJSON(out), &vgR); err != nil {
		return nil, reportParseError(err, out)
	}

	vgs := make([]internal.VGData, 0, len(vgR.Report))
	for _, rep := range vgR.Report {
		vgs = append(vgs, rep.VG...)
	}

	return vgs, nil
}

func unmarshalLVs(out []byte) ([]internal.LVData, error) {
	var lvR internal.LVReport

	if err := json.Unmarshal(reportJSON(out), &lvR); err != nil {
		return nil, reportParseError(err, out)
	}

	// thin_id and chunk_size are segment fields, and asking for a segment field
	// makes lvs print a row per segment, with the fields of the logical volume
	// repeated in each: a linear volume extended past a neighbour, or the
	// metadata of a thin pool and its spare after they grew, come out in several
	// rows. A row is kept per logical volume — its name within the Volume Group
	// of that UUID — so that no reader counts a volume twice and a targeted read
	// does not take the segments of one volume for volumes of Volume Groups that
	// share a name. The first row stands for the volume: the segment fields asked
	// for describe thin pools and thin volumes, which have a single segment.
	lvs := make([]internal.LVData, 0, len(lvR.Report))
	seen := map[string]struct{}{}
	for _, rep := range lvR.Report {
		for _, lv := range rep.LV {
			key := lv.VGUuid + "/" + lv.LVName
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			lvs = append(lvs, lv)
		}
	}

	return lvs, nil
}

func nsentrerExpendedArgs(cmd string, args ...string) []string {
	nsenterArgs := []string{"-t", "1", "-m", "-u", "-i", "-n", "-p"}
	cmdArgs := []string{"--", cmd}
	nsenterArgs = append(nsenterArgs, cmdArgs...)
	return append(nsenterArgs, args...)
}

// lvmStaticExtendedArgs builds the argv passed to nsenter+lvm for
// every LVM subcommand the agent runs.
//
// In addition to plumbing args through nsentrerExpendedArgs, it injects a
// --config override immediately after the LVM subcommand name (`vgs`,
// `pvs`, `lvs`, `vgchange`, ...). The override does two things:
//
//   - rejects foreign-storage canonical paths from LVM's device scan
//     (devices/global_filter, see internal.LVMGlobalFilter), together with
//     multipath maps that have no path left and the devices this cluster
//     published to workloads as block volumes (utils.LVMGlobalFilterForOwnedLoops);
//   - keeps lvm from scanning Logical Volumes for Physical Volumes
//     (devices/scan_lvs, see internal.LVMScanLVs);
//   - caps the size of /etc/lvm/archive on new metadata operations
//     (backup/retain_min, backup/retain_days; see
//     internal.LVMArchiveRetention);
//   - points thin_check, thin_dump and thin_repair at the copies the module
//     installs on the node (global/thin_*_executable, see
//     internal.LVMThinTools).
//
// The --config flag must come AFTER the subcommand in lvm >=
// 2.03.41; placing it before the subcommand makes lvm refuse to parse
// the command line with "Specify options after a command".
//
// If args is empty (e.g. `lvm version`) the override is skipped
// to keep the no-arg form working.
func lvmStaticExtendedArgs(args []string) []string {
	if len(args) == 0 {
		return nsentrerExpendedArgs(internal.LVMCmd, args...)
	}

	configValue := LVMGlobalFilterForOwnedLoops() + " " + internal.LVMScanLVs + " " + internal.LVMArchiveRetention + " " + internal.LVMThinTools + " " + internal.LVMLogFormat
	withConfig := make([]string, 0, len(args)+4)
	withConfig = append(withConfig, args[0], "--config", configValue, "--devicesfile", "")
	withConfig = append(withConfig, args[1:]...)

	return nsentrerExpendedArgs(internal.LVMCmd, withConfig...)
}

// The benign-stderr allowlists. A line matched here is one lvm.static prints
// that says nothing about whether the operation succeeded, so it must not make
// the caller treat a non-zero exit as a failure (see errIfNotBenign).
//
// They are deliberately SPLIT PER COMMAND rather than kept as one global set.
// What counts as "says nothing about the outcome" is a property of the
// subcommand, not of lvm: a resize that changed nothing is a normal state for
// `lvextend -l 100%VG`, and is not a thing `pvs` or `pvcreate` can report at
// all. Keeping one set meant that adding a benign pattern for a write command
// silently widened what counts as success for the LISTING commands too — and
// the PV listing is the sole gate in front of every destructive file-device
// decision (cleanupFileDevices unlinks backing files on the strength of it,
// rollbackProvisionedFileDevices tears loops down). A `pvs` that exits non-zero
// after emitting a partial report must stay a failure, whatever patterns a
// future resize needs.
var (
	// Artefacts of running a statically linked lvm.static under nsenter. They
	// appear on any subcommand, read or write, and never carry information about
	// the outcome: the regex version mismatch comes from the SELinux check inside
	// the static binary, and the leaked descriptor is reported after the operation
	// has already been applied.
	reRegexVersionMismatch = regexp.MustCompile(`Regex version mismatch, expected: .+ actual: .+`)
	reLeakedFileDescriptor = regexp.MustCompile(`File descriptor .+ leaked on lvm(\.static)? invocation\. Parent PID .+: /var/lib/deckhouse/sds/bin/nsenter`)

	// A resize that changed nothing. This is the normal state of a thin pool sized
	// as a percentage of the VG: the pool always already fills it, up to thin-pool
	// metadata, so the controller re-requests a size the LV already has on every
	// reconcile. Different LVM versions word it differently — older ones print
	// "No size change.", newer ones (2.03.x) "New size (<n> extents) matches
	// existing size (<n> extents)." — and both mean the same no-op.
	//
	// Anchored, unlike the two above: this one is specific enough that a line
	// merely quoting it (an error message embedding another command's output)
	// should not be swallowed.
	reNoSizeChange = regexp.MustCompile(`^\s*(No size change\..*|New size \(.+\) matches existing size \(.+\)\.)$`)

	// Two Volume Groups on the node share a name. lvm prints this pair on EVERY
	// invocation, whatever object the command asked about, because it is a property
	// of the node's device scan and not of the argument: `vgs vg-1`, `pvs
	// /dev/nvme0n1` and `lvs /dev/vg-1/pvc-...` all print it.
	//
	// That makes it the one thing a per-object diagnostic must never keep. The
	// discoverer asks lvm about one Volume Group at a time and records whatever
	// stderr comes back as that Volume Group's health; with these lines in it, a
	// `data` inside some guest's disk colliding with another guest's `data` marked
	// this node's own vg-1 NonOperational and took its LVMVolumeGroup to NotReady.
	// The condition it deserves is set elsewhere, by name, with the UUIDs of the
	// actual duplicates in the message (see the discoverer's duplicate handling).
	reDuplicateVGName     = regexp.MustCompile(`^\s*WARNING: VG name .+ is used by VGs .+\.$`)
	reDuplicateVGNameHint = regexp.MustCompile(`^\s*Fix duplicate VG names with vgrename uuid, a device filter, or system IDs\.$`)

	// benignAlwaysStdErr is the set every lvm invocation may ignore.
	benignAlwaysStdErr = []*regexp.Regexp{reRegexVersionMismatch, reLeakedFileDescriptor}
	// benignResizeStdErr additionally tolerates the no-op resize. Only lvextend
	// and its full-VG-space variant may use it.
	benignResizeStdErr = []*regexp.Regexp{reRegexVersionMismatch, reLeakedFileDescriptor, reNoSizeChange}
	// notAboutTheQueriedObject is what ObjectDiagnostics drops. It is NOT a
	// benign-stderr set: these lines do report a real problem with the node, they
	// just do not report one with the object that was asked about, and only the
	// former is a reason to keep them.
	notAboutTheQueriedObject = []*regexp.Regexp{reDuplicateVGName, reDuplicateVGNameHint}
)

// ObjectDiagnostics returns the part of stdErr that says something about the
// specific VG, PV or LV the command asked about.
//
// Use it wherever lvm's stderr is about to be attributed to one object —
// recorded as its health, written into its condition, shown next to its name.
// Everything lvm prints about the node as a whole belongs in the log and in the
// conditions that describe the node, not pinned on whichever object happened to
// be the argument.
func ObjectDiagnostics(command string, stdErr bytes.Buffer) bytes.Buffer {
	return filterStdErr(command, stdErr, notAboutTheQueriedObject)
}

// filterStdErr returns the lines of stdErr that actually say something about the
// outcome of command, dropping the ones matched by allow.
//
// An empty result means "everything lvm printed was benign", which is what lets
// errIfNotBenign turn a non-zero exit into a success. A non-empty one is a real
// diagnostic and is reported verbatim.
//
// allow must be one of benignAlwaysStdErr / benignResizeStdErr — see their doc
// comment for why the choice belongs to the call site.
func filterStdErr(command string, stdErr bytes.Buffer, allow []*regexp.Regexp) bytes.Buffer {
	var filteredStdErr bytes.Buffer
	stdErrScanner := bufio.NewScanner(&stdErr)

	for stdErrScanner.Scan() {
		line := stdErrScanner.Text()
		benign := false
		for _, re := range allow {
			if re.MatchString(line) {
				benign = true
				break
			}
		}
		if benign {
			golog.Printf("WARNING: [filterStdErr] Line filtered from stderr due to matching exclusion pattern. Line: '%s'. Triggered by command: '%s'.", line, command)
		} else {
			filteredStdErr.WriteString(line + "\n")
		}
	}

	return filteredStdErr
}
