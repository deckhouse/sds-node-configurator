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

package scanner

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
)

// A pass stores what it read with when it read it, the start of each command:
// a readback after a command, stored while the pass was reading, is later
// than the list of the pass, and the pass does not bring back what the
// command changed. The readback comes while the pass lists the Volume Groups,
// after it listed the volumes, or while it lists the volumes: a volume read
// back during lvs is later than the start of lvs, though not than its end.
func TestFillTheCacheKeepsAReadbackStoredDuringThePass(t *testing.T) {
	before := internal.VGData{VGName: "vg", VGUUID: "uuid", VGFree: resource.MustParse("12Mi")}
	after := before
	after.VGFree = resource.MustParse("4Mi")
	metadata := func(size string) []internal.LVData {
		return []internal.LVData{{VGName: "vg", VGUuid: "uuid", LVName: "[pool_tmeta]", LVSize: resource.MustParse(size)}}
	}
	for _, during := range []string{"vgs", "lvs"} {
		t.Run("readback_during_"+during, func(t *testing.T) {
			c := cache.New()
			c.StoreVGsReadAt([]internal.VGData{before}, bytes.Buffer{}, time.Now().Add(-time.Hour))
			readback := func() {
				c.StoreVGLogicalVolumesReadAt("vg", metadata("132Mi"), time.Now())
				c.StoreVGReadAt(after, time.Now())
			}
			commands := mock_utils.NewMockCommands(gomock.NewController(t))
			commands.EXPECT().ListLoopDevices(gomock.Any()).AnyTimes().Return("losetup", nil, nil)
			commands.EXPECT().GetAllLVs(gomock.Any()).DoAndReturn(func(context.Context) ([]internal.LVData, string, bytes.Buffer, error) {
				if during == "lvs" {
					readback()
				}
				return metadata("128Mi"), "lvs", bytes.Buffer{}, nil
			})
			commands.EXPECT().GetAllVGs(gomock.Any()).DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
				if during == "vgs" {
					readback()
					return []internal.VGData{before}, "vgs", bytes.Buffer{}, nil
				}
				// vgs starts after the readback: it lists the group as the
				// command left it.
				return []internal.VGData{after}, "vgs", bytes.Buffer{}, nil
			})
			commands.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, nil)
			commands.EXPECT().GetBlockDevices(gomock.Any()).Return(nil, "lsblk", bytes.Buffer{}, nil)
			mountInfo := filepath.Join(t.TempDir(), "mountinfo")
			require.NoError(t, os.WriteFile(mountInfo, []byte(hostMountInfo), 0o600))
			s := &scanner{commands: commands, clock: clock.RealClock{}, hostMountInfo: mountInfo}
			require.NoError(t, s.fillTheCache(context.Background(), logger.NewNop(), c, config.Config{CmdDeadlineDuration: time.Second}, monitoring.GetMetrics("read-order-node")))
			vg := c.FindVG("vg")
			require.NotNil(t, vg)
			require.Equal(t, "4Mi", vg.VGFree.String(), "the pass brought back the free space from before the command")
			lv := c.LVSnapshot("vg", "[pool_tmeta]")
			require.NotNil(t, lv)
			require.Equal(t, "132Mi", lv.Data.LVSize.String(), "the pass brought back the volume from before the command")
		})
	}
}
