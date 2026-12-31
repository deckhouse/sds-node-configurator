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
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// LVNotFoundError means LVM read the requested Volume Group and reported that
// the specific Logical Volume was absent. A missing or unreadable group does
// not establish absence.
type LVNotFoundError struct {
	VGName string
	LVName string
	cause  error
}

func (e *LVNotFoundError) Error() string {
	return fmt.Sprintf("logical volume %s/%s not found", e.VGName, e.LVName)
}

func (e *LVNotFoundError) Unwrap() error { return e.cause }

// VGNotFoundError reports that lvs, asked about one Logical Volume, said that
// its Volume Group was not found. It is not the absence of the volume: a group
// can be invisible for a while — a device that is late or gone, a filter, a
// node that is still starting — and its volumes return with it.
type VGNotFoundError struct {
	VGName string
	cause  error
}

func (e *VGNotFoundError) Error() string {
	return fmt.Sprintf("volume group %s not found", e.VGName)
}

func (e *VGNotFoundError) Unwrap() error { return e.cause }

// AbsenceNotConfirmed is why the deletion of a resource whose logical volume
// lvName is in a group LVM did not find on nodeName waits: a missing group is
// not a missing volume, and the finalizer stays. It says how to release the
// resource when the group is lost for good. LVMLogicalVolume and
// LVMLogicalVolumeSnapshot report it in status.reason.
func AbsenceNotConfirmed(lvName, nodeName string, noGroup *VGNotFoundError) error {
	return fmt.Errorf("the absence of logical volume %s is not confirmed: %w on node %s; the finalizer %s stays until the group returns. Restore access to the original group. For permanent loss see https://deckhouse.io/modules/sds-node-configurator/stable/faq.html#deleting-volumes-on-a-lost-node",
		lvName, noGroup, nodeName, internal.SdsNodeConfiguratorFinalizer)
}

// classifyGetLVError turns the failure of lvs asked about one Logical Volume
// into LVNotFoundError when lvm exited with 5 and said that exactly this volume
// was not found. Where lvm says it depends on the output format: with the
// default format the message is a line of stderr; with `--reportformat json`
// stderr stays empty and the message is an entry of type "error" in the "log"
// section of the report on stdout. Both are read; report is the stdout of the
// command, and anything in it that is not such a report is ignored.
func classifyGetLVError(vgName, lvName string, err error, stderr string, report []byte) error {
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 5 || vgName == "" || lvName == "" {
		return err
	}
	want := fmt.Sprintf(`Failed to find logical volume "%s/%s"`, vgName, lvName)
	noGroup := fmt.Sprintf(`Volume group "%s" not found`, vgName)
	for _, line := range strings.Split(stderr, "\n") {
		switch strings.TrimSpace(line) {
		case want:
			return &LVNotFoundError{VGName: vgName, LVName: lvName, cause: err}
		case noGroup:
			return &VGNotFoundError{VGName: vgName, cause: err}
		}
	}
	var parsed struct {
		Log []struct {
			Type    string `json:"log_type"`
			Message string `json:"log_message"`
		} `json:"log"`
	}
	if json.Unmarshal(report, &parsed) != nil {
		return err
	}
	for _, entry := range parsed.Log {
		if entry.Type != "error" {
			continue
		}
		switch strings.TrimSpace(entry.Message) {
		case want:
			return &LVNotFoundError{VGName: vgName, LVName: lvName, cause: err}
		case noGroup:
			return &VGNotFoundError{VGName: vgName, cause: err}
		}
	}
	return err
}
