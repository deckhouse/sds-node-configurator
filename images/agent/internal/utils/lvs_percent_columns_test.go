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
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
)

// The thin pools are measured from what the two lvs the agent runs report of
// them: the one of a scan and the one of a Volume Group, which the measurement
// of a pool for snapshot admission and the readback after a command run. Each
// asks by name in -o for every column the measurement reads
// (thinpoolusage.Classify): the name, Volume Group, attributes and size of
// each logical volume, the pool of a thin volume, the chunk and metadata
// volume of a pool, and data_percent and metadata_percent, so that lvm.conf of
// the node, which sets the default columns, cannot leave one out. The list
// follows -o with a +, which adds the columns to the default ones rather than
// replacing them: the other readers of the lvs of a scan take the default
// columns. The columns of the arguments each command is built with must follow
// -o, not another option such as -O, which sorts by them. The lvs of a scan
// runs through the process the scans share and cannot be watched running; its
// arguments are those of the command it reports, built and not started on a
// context already cancelled.
func TestLVsAskForTheColumnsOfTheMeasurement(t *testing.T) {
	measured := []string{"lv_name", "vg_name", "lv_attr", "lv_size", "pool_lv", "chunk_size", "metadata_lv", "data_percent", "metadata_percent"}
	columns := func(t *testing.T, name string, args []string) []string {
		t.Helper()
		at := slices.Index(args, "-o")
		if at < 0 || at+1 >= len(args) {
			t.Fatalf("%s: no -o in %v", name, args)
		}
		list, added := strings.CutPrefix(args[at+1], "+")
		if !added {
			t.Errorf("%s replaces the default columns: -o %s", name, args[at+1])
		}
		return strings.Split(list, ",")
	}
	c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
	var group []string
	c.newCommand = func(_ string, args ...string) *exec.Cmd {
		group = args
		return exec.Command("true")
	}
	if _, cmd, _, err := c.GetVGLogicalVolumes(context.Background(), "vg"); err != nil {
		t.Logf("%s: %v", cmd, err)
	}
	c.newCommand = nil
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, scan, _, err := c.GetAllLVs(cancelled)
	if err == nil {
		t.Fatalf("the lvs of a scan ran on a cancelled context: %s", scan)
	}
	for name, args := range map[string][]string{"lvs of a scan": strings.Fields(scan), "lvs of a Volume Group": group} {
		got := columns(t, name, args)
		for _, want := range measured {
			if !slices.Contains(got, want) {
				t.Errorf("%s does not ask for %s: -o %v", name, want, got)
			}
		}
	}
}
