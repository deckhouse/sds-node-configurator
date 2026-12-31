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
	"fmt"
	"strings"
)

// NewLVNameProblem checks the names lvcreate will write and activate.
func NewLVNameProblem(vg, lv string, thinPool bool) string {
	// With the default LVM2 2.03.42 settings (full metadata validation),
	// vg_validate requires strlen(VG) + strlen(LV) + 3 < NAME_LEN (128).
	const maxLVM = 124
	// dm_build_dm_name doubles only embedded hyphens; DM_NAME_LEN includes the NUL.
	const maxDM = 127
	raw := len(vg) + len(lv)
	kind, suffix := "LV", ""
	if thinPool {
		// _tdata and _tmeta are LVs. The -tpool layer has the same length:
		// its separator is not doubled. The metadata spare has its own name.
		raw += len("_tdata")
		kind, suffix = "thin pool", " (including the 6-byte pool suffix)"
	}
	dm := raw + 1 + strings.Count(vg, "-") + strings.Count(lv, "-")
	if raw <= maxLVM && dm <= maxDM {
		return ""
	}

	var problems []string
	if raw > maxLVM {
		problems = append(problems, fmt.Sprintf("the combined VG and LV names are %d bytes, exceeding the LVM limit of %d by %d", raw, maxLVM, raw-maxLVM))
	}
	if dm > maxDM {
		problems = append(problems, fmt.Sprintf("the device-mapper name is %d bytes, exceeding the limit of %d by %d", dm, maxDM, dm-maxDM))
	}
	message := fmt.Sprintf("Cannot create %s %q in VG %q: %s%s. Each hyphen in either name counts twice for device-mapper.",
		kind, lv, vg, strings.Join(problems, "; "), suffix)
	if thinPool {
		message += " Replace the rejected entry in spec.thinPools with a new entry that has a shorter name."
	}
	return message
}

// CheckNewLVName confirms a cache miss before reporting a permanent failure:
// a volume being imported or a snapshot created before a restart may already
// exist. In that case the caller waits for the cache to catch up.
func CheckNewLVName(ctx context.Context, commands Commands, vg, lv string) (problem string, retry bool, err error) {
	problem = NewLVNameProblem(vg, lv, false)
	if problem == "" {
		return "", false, nil
	}
	lvs, _, _, err := commands.GetVGLogicalVolumes(ctx, vg)
	if err != nil {
		return "", true, err
	}
	for _, existing := range lvs {
		if existing.LVName == lv {
			return "", true, nil
		}
	}
	return problem, false, nil
}
