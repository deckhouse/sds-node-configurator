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

package crawler

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBlockDevices(t *testing.T) {
	class := t.TempDir()
	for name, content := range map[string]string{
		"sda":  "MAJOR=8\nMINOR=0\nDEVNAME=sda\n",
		"sda1": "MAJOR=8\nMINOR=1\nDEVNAME=sda1\nPARTNAME=data=1\n",
		"sdb":  "malformed\n",
	} {
		path := filepath.Join(class, name)
		require.NoError(t, os.Mkdir(path, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(path, "uevent"), []byte(content), 0o644))
	}
	devices, err := BlockDevices(t.Context(), class)
	require.NoError(t, err)
	require.Len(t, devices, 3)
	require.Equal(t, "sda", devices[0].Env["DEVNAME"])
	require.Equal(t, "data=1", devices[1].Env["PARTNAME"])
	require.ErrorContains(t, devices[2].Err, "malformed")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = BlockDevices(ctx, class)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBlockDevicesUsesKernelHiddenFlag(t *testing.T) {
	class := t.TempDir()
	disk := filepath.Join(class, "sda")
	require.NoError(t, os.Mkdir(disk, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(disk, "uevent"), []byte("MAJOR=8\nMINOR=0\nDEVNAME=sda\n"), 0o644))
	hidden := filepath.Join(disk, "hidden")
	require.NoError(t, os.WriteFile(hidden, []byte("1\n"), 0o644))
	devices, err := BlockDevices(t.Context(), class)
	require.NoError(t, err)
	assert.Empty(t, devices)

	require.NoError(t, os.WriteFile(hidden, []byte("invalid\n"), 0o644))
	devices, err = BlockDevices(t.Context(), class)
	require.NoError(t, err)
	require.Len(t, devices, 1)
	require.ErrorContains(t, devices[0].Err, "hidden")

	require.NoError(t, os.Remove(hidden))
	require.NoError(t, os.Mkdir(hidden, 0o755))
	devices, err = BlockDevices(t.Context(), class)
	require.NoError(t, err)
	require.Len(t, devices, 1)
	require.ErrorContains(t, devices[0].Err, "hidden")
}
