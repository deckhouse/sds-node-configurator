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

package utils_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func managedLoops(devices ...string) []internal.LoopDeviceEntry {
	entries := make([]internal.LoopDeviceEntry, 0, len(devices))
	for _, dev := range devices {
		entries = append(entries, internal.LoopDeviceEntry{
			Device:  dev,
			Backing: internal.LoopBackingFile{Path: "/var/lib/deckhouse/sds/file-devices/sds-lvg-a.d0.img"},
		})
	}
	return entries
}

// refreshWith runs RefreshOwnedLoops and calls during after the loops were read
// and before the result is stored.
func refreshWith(t *testing.T, entries []internal.LoopDeviceEntry, listErr error, during func()) error {
	t.Helper()
	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	mc.EXPECT().ListLoopDevices(gomock.Any()).DoAndReturn(func(context.Context) (string, []internal.LoopDeviceEntry, error) {
		during()
		return "losetup", entries, listErr
	})
	return utils.RefreshOwnedLoops(context.Background(), logger.NewNop(), mc, time.Minute)
}

func TestRefreshOwnedLoopsKeepsWhatChangedDuringTheListing(t *testing.T) {
	nothing := func() {}

	t.Run("a loop attached during the listing stays", func(t *testing.T) {
		withEmptyLoopRegistry(t)
		require.NoError(t, refreshWith(t, managedLoops("/dev/loop1"), nil, func() { utils.RememberOwnedLoop("/dev/loop2") }))
		assert.Equal(t, []string{"/dev/loop1", "/dev/loop2"}, utils.OwnedLoops())

		require.NoError(t, refreshWith(t, managedLoops("/dev/loop1"), nil, nothing))
		assert.Equal(t, []string{"/dev/loop1"}, utils.OwnedLoops(), "the change is older than this listing and must not outlive it")
	})

	t.Run("a loop detached during the listing does not come back", func(t *testing.T) {
		withEmptyLoopRegistry(t)
		utils.RememberOwnedLoop("/dev/loop1")
		require.NoError(t, refreshWith(t, managedLoops("/dev/loop1", "/dev/loop2"), nil, func() { utils.ForgetOwnedLoop("/dev/loop1") }))
		assert.Equal(t, []string{"/dev/loop2"}, utils.OwnedLoops())

		require.NoError(t, refreshWith(t, managedLoops("/dev/loop1", "/dev/loop2"), nil, nothing))
		assert.Equal(t, []string{"/dev/loop1", "/dev/loop2"}, utils.OwnedLoops())
	})

	t.Run("the last change of a loop wins", func(t *testing.T) {
		withEmptyLoopRegistry(t)
		require.NoError(t, refreshWith(t, managedLoops("/dev/loop1"), nil, func() {
			utils.ForgetOwnedLoop("/dev/loop1")
			utils.RememberOwnedLoop("/dev/loop1")
			utils.RememberOwnedLoop("/dev/loop2")
			utils.ForgetOwnedLoop("/dev/loop2")
		}))
		assert.Equal(t, []string{"/dev/loop1"}, utils.OwnedLoops())
	})

	t.Run("a failed listing keeps the changes and leaves nothing for the next one", func(t *testing.T) {
		withEmptyLoopRegistry(t)
		require.Error(t, refreshWith(t, nil, errors.New("losetup failed"), func() { utils.RememberOwnedLoop("/dev/loop2") }))
		assert.Equal(t, []string{"/dev/loop2"}, utils.OwnedLoops())

		require.NoError(t, refreshWith(t, nil, nil, nothing))
		assert.Empty(t, utils.OwnedLoops())
	})

	t.Run("a listing overtaken by a newer one is dropped when nothing else changed", func(t *testing.T) {
		withEmptyLoopRegistry(t)
		require.NoError(t, refreshWith(t, managedLoops("/dev/loop1", "/dev/loop7"), nil, func() {
			require.NoError(t, refreshWith(t, managedLoops("/dev/loop1"), nil, nothing))
		}))
		assert.Equal(t, []string{"/dev/loop1"}, utils.OwnedLoops())
	})

	t.Run("a listing overtaken by a newer one is dropped", func(t *testing.T) {
		withEmptyLoopRegistry(t)
		require.NoError(t, refreshWith(t, managedLoops("/dev/loop1"), nil, func() {
			utils.RememberOwnedLoop("/dev/loop2")
			require.NoError(t, refreshWith(t, managedLoops("/dev/loop2", "/dev/loop3"), nil, nothing))
		}))
		assert.Equal(t, []string{"/dev/loop2", "/dev/loop3"}, utils.OwnedLoops())
	})
}

func TestRefreshOwnedLoopsIsSafeWithConcurrentChanges(t *testing.T) {
	withEmptyLoopRegistry(t)

	mc := mock_utils.NewMockCommands(gomock.NewController(t))
	mc.EXPECT().ListLoopDevices(gomock.Any()).Return("losetup", managedLoops("/dev/loop0"), nil).AnyTimes()

	stop := make(chan struct{})
	var refreshers, workers sync.WaitGroup
	for range 2 {
		refreshers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					assert.NoError(t, utils.RefreshOwnedLoops(context.Background(), logger.NewNop(), mc, time.Minute))
				}
			}
		})
	}
	for w := range 4 {
		workers.Go(func() {
			dev := fmt.Sprintf("/dev/loop%d", w+1)
			for range 500 {
				utils.RememberOwnedLoop(dev)
				utils.ForgetOwnedLoop(dev)
			}
		})
	}
	workers.Wait()
	close(stop)
	refreshers.Wait()

	assert.Equal(t, []string{"/dev/loop0"}, utils.OwnedLoops(), "every other loop was detached")
}
