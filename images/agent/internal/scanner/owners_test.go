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

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// The owners NewScanner is given are the owners a fill of the cache activates
// by: a managed Volume Group of an LVMVolumeGroup of the node is activated,
// and a managed Volume Group of none — a guest's — is not.
func TestFillTheCacheActivatesByTheOwnersOfTheScanner(t *testing.T) {
	commands := mock_utils.NewMockCommands(gomock.NewController(t))
	owners := func(context.Context) utils.VGOwnership {
		return utils.NewVGOwnershipFromLVGs([]v1alpha1.LVMVolumeGroup{{
			Spec: v1alpha1.LVMVolumeGroupSpec{ActualVGNameOnTheNode: "data", Local: v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"}},
		}}, "node", "")
	}
	vgs := []internal.VGData{
		{VGName: "data", VGUUID: "data-id", VGTags: internal.LVMTags[0]},
		{VGName: "guest", VGUUID: "guest-id", VGTags: internal.LVMTags[0]},
	}
	lvs := []internal.LVData{
		{VGName: "data", VGUuid: "data-id", LVName: "pool", LVAttr: "twi---tz--"},
		{VGName: "guest", VGUuid: "guest-id", LVName: "pool", LVAttr: "twi---tz--"},
	}
	commands.EXPECT().ListLoopDevices(gomock.Any()).AnyTimes().Return("losetup", nil, nil)
	commands.EXPECT().GetAllLVs(gomock.Any()).AnyTimes().Return(lvs, "lvs", bytes.Buffer{}, nil)
	commands.EXPECT().GetAllVGs(gomock.Any()).AnyTimes().Return(vgs, "vgs", bytes.Buffer{}, nil)
	commands.EXPECT().GetAllPVs(gomock.Any()).Return(nil, "pvs", bytes.Buffer{}, nil)
	commands.EXPECT().GetBlockDevices(gomock.Any()).Return(nil, "lsblk", bytes.Buffer{}, nil)
	// No call for guest: the mock fails the test on one.
	commands.EXPECT().VGActivate(gomock.Any(), "data", false, gomock.Any()).Return("vgchange", nil)
	mountInfo := filepath.Join(t.TempDir(), "mountinfo")
	require.NoError(t, os.WriteFile(mountInfo, []byte(hostMountInfo), 0o600))
	s := NewScanner(commands, owners, nil).(*scanner)
	s.hostMountInfo = mountInfo
	require.NoError(t, s.fillTheCache(context.Background(), logger.NewNop(), cache.New(), config.Config{CmdDeadlineDuration: time.Second}, monitoring.GetMetrics("owners-node")))
}
