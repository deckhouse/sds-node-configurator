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
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
)

const (
	lvAttrMinLen           = 5
	lvAttrActiveIndex      = 4
	lvAttrAllocPolicyIndex = 2
	lvAttrActiveChar       = 'a'
	lvAttrAllocContiguous  = 'c'
	lvAttrTypeThinPool     = 't'
	lvAttrTypeThick        = '-'
	lvAttrTypeThinVolume   = 'V'
	lvAttrSkipIndex        = 9
	lvAttrSkipChar         = 'k'

	activationControllerName = "Activation"
)

func IsVGPartial(attr string) bool {
	return len(attr) >= 6 && attr[3] == 'p'
}

var (
	missingDeviceWarning = regexp.MustCompile(`^WARNING: Couldn't find device with uuid ([A-Za-z0-9-]+)\.$`)
	missingPVWarning     = regexp.MustCompile(`^WARNING: VG ([^ ]+) is missing PV ([A-Za-z0-9-]+)( \(last written to [^)]+\))?\.$`)
	partialLVRefusal     = regexp.MustCompile(`^Refusing activation of partial LV ([^/]+)/([^/ ]+)\. +(Use '--activationmode partial' to override|Try '--activationmode degraded')\.$`)
)

func missingDiskWarning(vgName, line string) bool {
	m := missingPVWarning.FindStringSubmatch(line)
	return line == "" || missingDeviceWarning.MatchString(line) || (m != nil && m[1] == vgName)
}

// OnlyMissingDiskWarnings leaves unrelated diagnostics and command failures
// visible even when LVM also warns about missing PVs on every LV query.
func OnlyMissingDiskWarnings(vgName, diagnostic string) bool {
	for line := range strings.SplitSeq(diagnostic, "\n") {
		if !missingDiskWarning(vgName, strings.TrimSpace(line)) {
			return false
		}
	}
	return true
}

// vgchange continues after refusing a partial LV. Exit 5 also covers unrelated
// failures, so require both the exact refusals and a fresh report.
func confirmPartialActivation(ctx context.Context, vgName, diagnostic string, before []internal.LVData, build func([]string) *exec.Cmd) bool {
	refused := make(map[string]bool)
	for line := range strings.SplitSeq(diagnostic, "\n") {
		line = strings.TrimSpace(line)
		if missingDiskWarning(vgName, line) {
			continue
		}
		m := partialLVRefusal.FindStringSubmatch(line)
		if m == nil || m[1] != vgName {
			return false
		}
		refused[m[2]] = true
	}
	if len(refused) == 0 || ctx.Err() != nil {
		return false
	}
	args := []string{"lvs", "--reportformat", "json", "-o", "vg_name,vg_uuid,vg_attr,lv_name,lv_uuid,lv_attr"}
	// Startup has no LV inventory. The periodic scan includes hidden LVs.
	if before != nil {
		args = append(args, "--all")
	}
	cmd := build(append(args, vgName))
	out, stderr, err := runScanDetached(ctx, "lvs "+vgName, cmd)
	if err != nil {
		return false
	}
	if !OnlyMissingDiskWarnings(vgName, stderr.String()) {
		return false
	}
	lvs, err := unmarshalLVs(out.Bytes())
	if err != nil || len(lvs) == 0 {
		return false
	}
	// Only surviving activation candidates have to become active. A concurrent
	// create or delete changes the inventory, and a name can be reused.
	candidates := make(map[string]bool)
	for _, lv := range before {
		if lv.VGName != vgName || lv.VGUuid != lvs[0].VGUuid || lv.LVUuid == "" || len(lv.LVAttr) != 10 {
			return false
		}
		if needsActivation(lv) && lv.LVAttr[8] == '-' {
			candidates[lv.LVUuid] = true
		}
	}
	active := false
	for _, lv := range lvs {
		if lv.VGName != vgName || lv.VGUuid == "" || lv.VGUuid != lvs[0].VGUuid ||
			!IsVGPartial(lv.VGAttr) || lv.LVName == "" || lv.LVUuid == "" || len(lv.LVAttr) != 10 {
			return false
		}
		if lv.LVAttr[8] == 'p' {
			delete(refused, lv.LVName)
		}
		if before == nil {
			if lv.LVAttr[8] == 'p' || strings.HasPrefix(lv.LVName, "[") || IsLVActivationSkip(lv.LVAttr) {
				continue
			}
		} else if !candidates[lv.LVUuid] {
			continue
		}
		if !IsLVActive(lv.LVAttr) || lv.LVAttr[8] != '-' {
			return false
		}
		active = true
	}
	return active && len(refused) == 0
}

func needsActivation(lv internal.LVData) bool {
	attr := lv.LVAttr
	// A partial LV cannot be activated by -ay. The next complete scan
	// clears the flag when its disk returns.
	if len(attr) == 10 && attr[8] == 'p' {
		return false
	}
	return (IsLVThinPool(attr) || IsLVThick(attr) || IsLVThinVolume(attr)) &&
		!strings.HasPrefix(lv.LVName, "[") && !IsLVActivationSkip(attr) && !IsLVActive(attr)
}

func IsLVActive(attr string) bool {
	return len(attr) > lvAttrActiveIndex && attr[lvAttrActiveIndex] == lvAttrActiveChar
}

// IsLVWriteProtected reports the exact read-only permission attribute of an LV.
func IsLVWriteProtected(attr string) bool {
	return len(attr) > 1 && attr[1] == 'r'
}

func IsLVThinPool(attr string) bool {
	return len(attr) > 0 && attr[0] == lvAttrTypeThinPool
}

func IsLVThick(attr string) bool {
	return len(attr) > 0 && attr[0] == lvAttrTypeThick
}

func IsLVThinVolume(attr string) bool {
	return len(attr) > 0 && attr[0] == lvAttrTypeThinVolume
}

// IsLVActivationSkip reports whether the LV carries the activation skip flag
// (`lvcreate -ky` / `lvchange -ky`), which makes `vgchange -ay` pass it over.
func IsLVActivationSkip(attr string) bool {
	return len(attr) > lvAttrSkipIndex && attr[lvAttrSkipIndex] == lvAttrSkipChar
}

// IsLVAttrKnown reports whether attr carries the LVM attribute fields the agent
// reads from it. `lvs` always reports the full 10-character string, but the cache
// holds a zero-valued LVData for an LV added right after `lvcreate` (see
// cache.AddLV) until the next scan fills it in, so callers have to tell a real
// attribute string from a placeholder before indexing into it.
func IsLVAttrKnown(attr string) bool {
	return len(attr) >= lvAttrMinLen
}

// IsLVContiguous reports whether the LV was allocated with the contiguous
// allocation policy (`lvcreate --contiguous y`).
func IsLVContiguous(attr string) bool {
	return len(attr) > lvAttrAllocPolicyIndex && attr[lvAttrAllocPolicyIndex] == lvAttrAllocContiguous
}

func FilterVGsByTag(vgs []internal.VGData, tags []string) []internal.VGData {
	filtered := make([]internal.VGData, 0, len(vgs))
	for _, vg := range vgs {
		for _, tag := range tags {
			// The current tag is matched as a whole, like everywhere else.
			if HasManagedTag(vg.VGTags) || (tag != internal.LVMTags[0] && strings.Contains(vg.VGTags, tag)) {
				filtered = append(filtered, vg)
				break
			}
		}
	}
	return filtered
}

// RunWithTimeout invokes fn under a child context with the given timeout, so a
// stuck nsenter-backed LVM command does not block the caller indefinitely.
// A non-positive timeout disables the deadline and is treated as "no timeout".
func RunWithTimeout[T any](ctx context.Context, timeout time.Duration, fn func(context.Context) (T, error)) (T, error) {
	if timeout <= 0 {
		return fn(ctx)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return fn(ctx)
}

// ReattachFileDevices re-establishes loop device mappings for file-backed
// PVs after a node reboot. It iterates status.nodes[].fileDevices of every
// LVMVolumeGroup belonging to this node and runs `losetup --find --show`
// for files whose loop device is not attached yet. Must be called BEFORE
// ActivateAllManagedVGs so that LVM can see the PVs.
//
// On any partial failure the function still tries every remaining entry
// (best-effort) and returns a non-nil error joining all per-device
// failures so the caller can log/surface it. A non-nil return is NOT
// fatal: the startup caller deliberately continues to
// ActivateAllManagedVGs anyway, because holding every healthy VG on the
// node (including pure block-device ones) hostage to one unrelated file
// device would be worse. The LVG reconciler re-attaches idempotently via
// provisionFileDevices on its next pass, so a transient losetup failure
// recovers without a pod restart.
func ReattachFileDevices(ctx context.Context, log logger.Logger, commands Commands, cmdTimeout time.Duration, lvgs []LVGWithFileDevices) error {
	_, err := ReattachFileDevicesWithReport(ctx, log, commands, cmdTimeout, lvgs)
	return err
}

// ReattachFileDevicesWithReport also returns paths for which no loop was
// found and setup failed. A failed lookup alone tells us nothing about the loop.
func ReattachFileDevicesWithReport(ctx context.Context, log logger.Logger, commands Commands, cmdTimeout time.Duration, lvgs []LVGWithFileDevices) ([]string, error) {
	var unattached []string
	var failures []error
	for _, item := range lvgs {
		for _, fd := range item.FileDevices {
			if fd.FilePath == "" {
				continue
			}
			if err := ctx.Err(); err != nil {
				return unattached, errors.Join(append(failures, fmt.Errorf("aborted: %w", err))...)
			}

			type findResult struct {
				cmd     string
				loopDev string
			}
			findRes, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (findResult, error) {
				cmd, existing, err := commands.FindLoopDeviceByFile(ctx, fd.FilePath)
				return findResult{cmd: cmd, loopDev: existing}, err
			})
			log.Debug(findRes.cmd)
			if err != nil {
				failures = append(failures, fmt.Errorf("LVG %s: query loop for %s: %w", item.LVGName, fd.FilePath, err))
				log.Warn(fmt.Sprintf("unable to query loop for %s: %v", fd.FilePath, err))
				continue
			}
			if findRes.loopDev != "" {
				log.Debug(fmt.Sprintf("%s already attached to %s", fd.FilePath, findRes.loopDev))
				continue
			}

			type setupResult struct {
				cmd     string
				loopDev string
			}
			setupRes, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (setupResult, error) {
				cmd, loopDev, err := commands.SetupLoopDevice(ctx, fd.FilePath)
				return setupResult{cmd: cmd, loopDev: loopDev}, err
			})
			log.Debug(setupRes.cmd)
			if err != nil {
				unattached = append(unattached, fd.FilePath)
				failures = append(failures, fmt.Errorf("LVG %s: setup loop for %s: %w", item.LVGName, fd.FilePath, err))
				log.Error(fmt.Sprintf("unable to reattach %s", fd.FilePath), logger.Err(err))
				continue
			}
			EnableLoopDirectIO(ctx, log, commands, cmdTimeout, setupRes.loopDev)
			log.Info(fmt.Sprintf("reattached %s → %s (LVG %s)", fd.FilePath, setupRes.loopDev, item.LVGName))
		}
	}
	return unattached, errors.Join(failures...)
}

// EnableLoopDirectIO turns direct I/O on for a freshly attached loop device and
// never fails the caller for it.
//
// Direct I/O halves the page-cache footprint of a file-backed volume (see
// Commands.SetLoopDirectIO), so it is always worth asking for. But the kernel
// refuses it outright — LOOP_SET_DIRECT_IO returns -EINVAL — on a backing
// filesystem that has no ->direct_IO implementation or whose alignment does not
// fit, and buffered I/O is a performance regression, not a reason to leave a
// Volume Group unprovisioned. Every caller must ignore the outcome, which is
// exactly what this helper enforces by not returning it.
func EnableLoopDirectIO(ctx context.Context, log logger.Logger, commands Commands, cmdTimeout time.Duration, loopDev string) {
	if loopDev == "" {
		return
	}
	cmd, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
		return commands.SetLoopDirectIO(ctx, loopDev)
	})
	log.Debug(cmd)
	if err != nil {
		log.Warn(fmt.Sprintf("direct I/O is unavailable for %s, continuing with buffered I/O (expect a higher page-cache footprint): %v", loopDev, err))
	}
}

// LVGWithFileDevices carries the minimal data needed by ReattachFileDevices.
type LVGWithFileDevices struct {
	LVGName     string
	FileDevices []FileDeviceStatus
}

// FileDeviceStatus is the status-level record of a single file device.
type FileDeviceStatus struct {
	FilePath   string
	LoopDevice string
}

func ActivateAllManagedVGs(ctx context.Context, log logger.Logger, commands Commands, metrics *monitoring.Metrics, owners VGOwnershipSource, cmdTimeout time.Duration) error {
	log.Info("refreshing LVM metadata cache")
	if cmd, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
		return commands.PVScan(ctx)
	}); err != nil {
		log.Warn(fmt.Sprintf("pvscan --cache failed (cmd: %s): %v", cmd, err))
	}
	if cmd, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
		return commands.VGScan(ctx)
	}); err != nil {
		log.Warn(fmt.Sprintf("vgscan --cache failed (cmd: %s): %v", cmd, err))
	}

	type vgsResult struct {
		data   []internal.VGData
		cmdStr string
	}
	res, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (vgsResult, error) {
		data, cmdStr, _, err := commands.GetAllVGs(ctx)
		return vgsResult{data: data, cmdStr: cmdStr}, err
	})
	log.Debug(fmt.Sprintf("exec cmd: %s", res.cmdStr))
	if err != nil {
		return fmt.Errorf("unable to get VGs: %w", err)
	}

	// The tag is not an ownership proof for a loop-backed Volume Group, and this
	// function is the one that turns a wrong answer into a running guest's volumes
	// appearing on the host. An image of a node disk this module used to manage —
	// attached with `losetup` for a restore, or serving a nested cluster on a
	// rawfile-backed PersistentVolume — carries
	// storage.deckhouse.io/enabled=true, and `vgchange -ay` over it while the
	// guest is live gives the same extents two writers. Before spec.fileDevices
	// removed `loop` from LVMGlobalFilter this could not happen, because the agent's lvm
	// could not see such a Volume Group at all; ClassifyLoopVGs is what restores
	// that guarantee. See utils/loopvg.go.
	type pvsResult struct {
		data   []internal.PVData
		cmdStr string
	}
	pvsRes, pvsErr := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (pvsResult, error) {
		data, cmdStr, _, err := commands.GetAllPVs(ctx)
		return pvsResult{data: data, cmdStr: cmdStr}, err
	})
	log.Debug(fmt.Sprintf("exec cmd: %s", pvsRes.cmdStr))
	if pvsErr != nil {
		// Without the PV list every loop-only Volume Group is unclassifiable, so
		// activating anything risks activating somebody else's. Volumes not coming
		// up is an outage the scanner heals (EnsureVGActivation retries on every
		// cache fill); two writers on one Volume Group is not healable at all.
		return fmt.Errorf("unable to get PVs to establish which VGs are the module's own: %w", pvsErr)
	}

	verdicts := ClassifyLoopVGs(ctx, log, commands, cmdTimeout, res.data, pvsRes.data)
	managedVGs := SkipUnownedLoopVGs(log, "activate", FilterVGsByTag(res.data, internal.LVMTags), verdicts)
	if len(managedVGs) == 0 {
		log.Info("no managed VGs found, nothing to activate")
		return nil
	}

	managedVGs = FilterOwnedVGs(log, "activate", managedVGs, ownership(ctx, owners), func(msg string) { log.Info(msg) })
	if len(managedVGs) == 0 {
		log.Info("no VGs of this node found, nothing to activate")
		return nil
	}

	log.Info(fmt.Sprintf("found %d managed VGs to activate", len(managedVGs)))

	var activationErrors []error
	for _, vg := range managedVGs {
		shared := vg.VGShared != ""
		cmd, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
			return commands.VGActivate(ctx, vg.VGName, shared, nil)
		})
		if err != nil {
			log.Error(fmt.Sprintf("failed to activate VG %s (shared=%t, cmd: %s)", vg.VGName, shared, cmd), logger.Err(err))
			metrics.UtilsCommandsErrorsCount(activationControllerName, "vgchange").Inc()
			metrics.LVMActivationTotal(vg.VGName, "error").Inc()
			activationErrors = append(activationErrors, fmt.Errorf("VG %s: %w", vg.VGName, err))
			continue
		}
		metrics.UtilsCommandsExecutionCount(activationControllerName, "vgchange").Inc()
		metrics.LVMActivationTotal(vg.VGName, "success").Inc()
		log.Info(fmt.Sprintf("activated VG %s (shared=%t)", vg.VGName, shared))
	}

	if len(activationErrors) > 0 {
		return fmt.Errorf("failed to activate %d VGs", len(activationErrors))
	}
	return nil
}

// EnsureVGActivation activates the managed Volume Groups owners attributes to
// this node that have inactive thick, thin-pool or thin logical volumes.
//
// A thin LV can be inactive while its pool is up (`lvchange -an` on the LV
// alone), and an inactive thin LV reads as empty, so it has to trigger the
// activation as well; `vgchange -ay` brings it up.
//
// An LV with the activation skip flag is left out. The module never sets it:
// thin snapshots, the only LVs lvm flags by default, are created with `-kn`. So
// the flag was set outside of the module, on purpose, and `vgchange -ay` passes
// such an LV over anyway — counting it would repeat the activation on every
// cache fill without ever changing anything.
//
// verdicts must come from ClassifyLoopVGs over the same vgs/pvs the caller is
// about to cache: this function issues `vgchange -ay`, and a loop-backed Volume
// Group that merely carries the managed tag is not necessarily the module's —
// see ActivateAllManagedVGs and utils/loopvg.go for what goes wrong when it is
// assumed to be.
func EnsureVGActivation(
	ctx context.Context,
	log logger.Logger,
	commands Commands,
	metrics *monitoring.Metrics,
	vgs []internal.VGData,
	lvs []internal.LVData,
	verdicts LoopVGVerdicts,
	owners VGOwnershipSource,
	cmdTimeout time.Duration,
) bool {
	managedVGs := SkipUnownedLoopVGs(log, "activate", FilterVGsByTag(vgs, internal.LVMTags), verdicts)
	if len(managedVGs) == 0 {
		return false
	}

	managedVGSet := make(map[string][]internal.VGData, len(managedVGs))
	for _, vg := range managedVGs {
		managedVGSet[vg.VGName] = append(managedVGSet[vg.VGName], vg)
	}

	inactiveLVs := make(map[string][]internal.LVData)
	for _, lv := range lvs {
		if _, managed := managedVGSet[lv.VGName]; !managed {
			continue
		}

		if needsActivation(lv) {
			inactiveLVs[lv.VGName] = append(inactiveLVs[lv.VGName], lv)
		}
	}

	if len(inactiveLVs) == 0 {
		return false
	}

	o := ownership(ctx, owners)
	vgsToActivate := make(map[string]internal.VGData)
	for name, inactive := range inactiveLVs {
		owned := FilterOwnedVGs(log, "activate", managedVGSet[name], o, nil)
		if len(owned) == 0 {
			continue
		}
		for _, lv := range inactive {
			log.Warn(fmt.Sprintf("detected inactive LV %s/%s (attr=%s)", lv.VGName, lv.LVName, lv.LVAttr))
		}
		vgsToActivate[name] = owned[0]
	}

	if len(vgsToActivate) == 0 {
		return false
	}

	log.Info(fmt.Sprintf("activating %d VGs with inactive LVs", len(vgsToActivate)))
	groupLVs := make(map[string][]internal.LVData, len(vgsToActivate))
	for _, lv := range lvs {
		if _, ok := vgsToActivate[lv.VGName]; ok {
			groupLVs[lv.VGName] = append(groupLVs[lv.VGName], lv)
		}
	}
	rescan := false
	for _, vg := range vgsToActivate {
		shared := vg.VGShared != ""
		cmd, err := RunWithTimeout(ctx, cmdTimeout, func(ctx context.Context) (string, error) {
			return commands.VGActivate(ctx, vg.VGName, shared, groupLVs[vg.VGName])
		})
		if err != nil {
			log.Error(fmt.Sprintf("failed to activate VG %s (cmd: %s)", vg.VGName, cmd), logger.Err(err))
			metrics.UtilsCommandsErrorsCount(activationControllerName, "vgchange").Inc()
			metrics.LVMActivationTotal(vg.VGName, "error").Inc()
			// Even an unconfirmed exit 5 may have brought some LVs up.
			var exit *exec.ExitError
			if !shared && IsVGPartial(vg.VGAttr) && errors.As(err, &exit) && exit.ExitCode() == 5 {
				rescan = true
			}
			continue
		}
		metrics.UtilsCommandsExecutionCount(activationControllerName, "vgchange").Inc()
		metrics.LVMActivationTotal(vg.VGName, "success").Inc()
		log.Info(fmt.Sprintf("activated VG %s (shared=%t)", vg.VGName, shared))
		rescan = true
	}

	return rescan
}

func ownership(ctx context.Context, owners VGOwnershipSource) VGOwnership {
	if owners == nil {
		return NewVGOwnershipFromClusterTag("")
	}
	return owners(ctx)
}
