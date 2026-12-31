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
	"bufio"
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
)

// lvmVersionLine starts the line of `lvm version` that names the version of
// LVM: "  LVM version:     2.03.42(2) (2025-07-07)", printed by version() in
// tools/lvmcmdline.c of LVM2.
const lvmVersionLine = "LVM version:"

// LVMVersion runs `lvm version` the way every other lvm command of the agent
// runs (lvmCommand), so the version it reports is the version of the lvm those
// commands run, and returns it as ParseLVMVersion reads it.
func (c commands) LVMVersion(ctx context.Context) (string, string, error) {
	cmd := c.lvmCommand([]string{"version"})
	stdout, stderr, err := c.runLVMCommand(ctx, "version:lvm", cmd)
	if err != nil {
		return "", cmd.String(), lvmCommandError(cmd.String(), err, stderr)
	}
	version, err := ParseLVMVersion(stdout.Bytes())
	if err != nil {
		return "", cmd.String(), fmt.Errorf("%s: %w", cmd.String(), err)
	}
	return version, cmd.String(), nil
}

// ParseLVMVersion returns the version `lvm version` printed on its
// "LVM version:" line: the first word after the colon, as LVM prints it, with
// the release of its library API in parentheses and the suffix a distribution
// adds ("2.03.42(2)", "2.03.14(2)-RHEL8"). The date after the word is left out.
func ParseLVMVersion(out []byte) (string, error) {
	scanner := bufio.NewScanner(bytes.NewReader(out))
	for scanner.Scan() {
		rest, found := strings.CutPrefix(strings.TrimSpace(scanner.Text()), lvmVersionLine)
		if !found {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			return "", fmt.Errorf("no version on the %q line of lvm version", lvmVersionLine)
		}
		return fields[0], nil
	}
	if err := scanner.Err(); err != nil {
		return "", err
	}
	return "", fmt.Errorf("no %q line in the output of lvm version: %q", lvmVersionLine, out)
}

// PublishLVMVersion reads the version of the lvm the agent runs with
// cmds.LVMVersion, logs it and hands it to publish. A failed read is logged and
// retried every retry until a read succeeds or ctx ends: the lvm the agent runs
// does not change while the agent runs, so one read is enough.
func PublishLVMVersion(ctx context.Context, log logger.Logger, cmds interface {
	LVMVersion(ctx context.Context) (string, string, error)
}, publish func(version string), retry time.Duration) {
	for {
		version, command, err := cmds.LVMVersion(ctx)
		if err == nil {
			log.Info(fmt.Sprintf("the agent runs LVM version %s (%s)", version, command))
			publish(version)
			return
		}
		log.Warn(fmt.Sprintf("unable to read the version of LVM the agent runs; retrying in %s", retry), logger.Err(err))
		timer := time.NewTimer(retry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
