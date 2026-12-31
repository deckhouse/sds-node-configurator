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
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// A thin pool is created as lvcreate creates it with neither a chunk nor a
// metadata size: the chunk LVM picks follows lvm.conf of the node, the
// profile of the group and the hints of the device, and either flag on the
// command changes it — -c replaces it, and --poolmetadatasize, unless lvm.conf
// or the profile sets the chunk, has LVM fit it to that size instead of
// following the chunk policy and the hints of the device. Every command the
// executor is asked to run is kept, not only the last, so a dry run before the
// creation shows as a second command.
//
// The same lvcreate tags the pool with the LVMVolumeGroup it is created for,
// the tag the removal of a pool dropped from the spec and the deletion of the
// group look for: a pool never exists untagged, whatever stops the pass after
// the command, a read after it that times out or a command that outlives it.
func TestThinPoolCreationLeavesTheChunkAndTheMetadataToLVM(t *testing.T) {
	for _, full := range []bool{false, true} {
		t.Run(fmt.Sprintf("full=%v", full), func(t *testing.T) {
			var calls [][]string
			c := commands{log: logger.NewNop(), deadline: time.Second, newCommand: func(_ string, args ...string) *exec.Cmd {
				calls = append(calls, args)
				return exec.Command("sh", "-c", "exit 0")
			}}
			var err error
			if full {
				_, err = c.CreateThinPoolFullVGSpace(context.Background(), "pool", "vg", "group")
			} else {
				_, err = c.CreateThinPool(context.Background(), "pool", "vg", "group", 1<<40)
			}
			require.NoError(t, err)
			flag, size := "-L", "1073741824k"
			if full {
				flag, size = "-l", "100%FREE"
			}
			require.Equal(t, [][]string{lvmStaticExtendedArgs([]string{"lvcreate", "-ay", flag, size, "-T", "vg/pool", "--addtag", internal.LVMVolumeGroupTag + "=group"})}, calls, "one lvcreate, with neither -c nor --poolmetadatasize, tagged with its LVMVolumeGroup")
		})
	}
}
