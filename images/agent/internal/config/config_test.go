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

package config

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/monitoring"
)

func TestNewConfig(t *testing.T) {
	t.Run("AllValuesSet_ReturnsNoError", func(t *testing.T) {
		expNodeName := "test-node"
		expMetricsBindAddress := ":0000"
		expMachineID := "test-id"

		err := os.Setenv(NodeName, expNodeName)
		if err != nil {
			t.Error(err)
		}
		err = os.Setenv(monitoring.EnvMetricsBindAddress, expMetricsBindAddress)
		if err != nil {
			t.Error(err)
		}
		err = os.Setenv(MachineID, expMachineID)
		if err != nil {
			t.Error(err)
		}
		defer os.Clearenv()

		opts, err := NewConfig()

		if assert.NoError(t, err) {
			assert.Equal(t, expNodeName, opts.NodeName)
			assert.Equal(t, expMetricsBindAddress, opts.MetricsBindAddress)
			assert.Equal(t, expMachineID, opts.MachineID)
			assert.Equal(t, DefaultRescanInterval, opts.RescanInterval)
		}
	})

	t.Run("NodeNameNotSet_ReturnsError", func(t *testing.T) {
		machineIDFile := "./host-root/etc/machine-id"
		expMetricsBindAddress := ":0000"
		expErrorMsg := fmt.Sprintf("[NewConfig] required %s env variable is not specified", NodeName)

		err := os.Setenv(monitoring.EnvMetricsBindAddress, expMetricsBindAddress)
		if err != nil {
			t.Error(err)
		}
		defer os.Clearenv()

		err = os.MkdirAll("./host-root/etc", 0750)
		if err != nil {
			t.Error(err)
		}

		file, err := os.Create(machineIDFile)
		if err != nil {
			t.Error(err)
		}
		defer func() {
			err = file.Close()
			if err != nil {
				t.Error(err)
			}

			err = os.RemoveAll("./host-root")
			if err != nil {
				t.Error(err)
			}
		}()

		_, err = NewConfig()
		assert.EqualError(t, err, expErrorMsg)
	})

	t.Run("MachineIDNotSet_ReturnsError", func(t *testing.T) {
		expMetricsBindAddress := ":0000"
		expNodeName := "test-node"
		expErrorMsg := fmt.Sprintf("[NewConfig] unable to get %s, error: %s",
			MachineID, "fork/exec /var/lib/deckhouse/sds/bin/nsenter: no such file or directory")

		err := os.Setenv(monitoring.EnvMetricsBindAddress, expMetricsBindAddress)
		if err != nil {
			t.Error(err)
		}
		err = os.Setenv(NodeName, expNodeName)
		if err != nil {
			t.Error(err)
		}
		defer os.Clearenv()

		_, err = NewConfig()
		assert.EqualError(t, err, expErrorMsg)
	})

	t.Run("FileDevicesDirectoryNotSet_ReturnsDefault", func(t *testing.T) {
		err := os.Setenv(NodeName, "test-node")
		assert.NoError(t, err)
		err = os.Setenv(MachineID, "test-id")
		assert.NoError(t, err)
		defer os.Clearenv()

		opts, err := NewConfig()
		if assert.NoError(t, err) {
			assert.Equal(t, DefaultFileDevicesDirectory, opts.FileDevicesDirectory)
		}
	})

	t.Run("FileDevicesDirectorySet_IsHonoured", func(t *testing.T) {
		err := os.Setenv(NodeName, "test-node")
		assert.NoError(t, err)
		err = os.Setenv(MachineID, "test-id")
		assert.NoError(t, err)
		err = os.Setenv(FileDevicesDirectory, "/mnt/data/file-devices")
		assert.NoError(t, err)
		defer os.Clearenv()

		opts, err := NewConfig()
		if assert.NoError(t, err) {
			assert.Equal(t, "/mnt/data/file-devices", opts.FileDevicesDirectory)
		}
	})

	t.Run("MetricsBindAddressNotSet_ReturnsDefaultAddress", func(t *testing.T) {
		expNodeName := "test-node"
		expMetricsBindAddress := DefaultMetricsBindAddress
		expMachineID := "test-id"

		err := os.Setenv(NodeName, expNodeName)
		if err != nil {
			t.Error(err)
		}
		err = os.Setenv(MachineID, expMachineID)
		if err != nil {
			t.Error(err)
		}

		defer os.Clearenv()

		opts, err := NewConfig()

		if assert.NoError(t, err) {
			assert.Equal(t, expNodeName, opts.NodeName)
			assert.Equal(t, expMetricsBindAddress, opts.MetricsBindAddress)
			assert.Equal(t, expMachineID, opts.MachineID)
		}
	})

	t.Run("NetlinkBlockDeviceDiscoveryNotSet_ReturnsDefaultFalse", func(t *testing.T) {
		require.NoError(t, os.Setenv(NodeName, "test-node"))
		require.NoError(t, os.Setenv(MachineID, "test-id"))
		defer os.Clearenv()

		cfg, err := NewConfig()

		if assert.NoError(t, err) {
			assert.False(t, cfg.Features.NetlinkBlockDeviceDiscovery)
		}
	})

	t.Run("NetlinkBlockDeviceDiscoveryTrue_ReturnsTrue", func(t *testing.T) {
		require.NoError(t, os.Setenv(NodeName, "test-node"))
		require.NoError(t, os.Setenv(MachineID, "test-id"))
		require.NoError(t, os.Setenv(NetlinkBlockDeviceDiscovery, "true"))
		defer os.Clearenv()

		cfg, err := NewConfig()

		if assert.NoError(t, err) {
			assert.True(t, cfg.Features.NetlinkBlockDeviceDiscovery)
		}
	})

	t.Run("NetlinkBlockDeviceDiscoveryInvalid_ReturnsError", func(t *testing.T) {
		require.NoError(t, os.Setenv(NodeName, "test-node"))
		require.NoError(t, os.Setenv(MachineID, "test-id"))
		require.NoError(t, os.Setenv(NetlinkBlockDeviceDiscovery, "not-a-bool"))
		defer os.Clearenv()

		_, err := NewConfig()

		assert.EqualError(t, err, fmt.Sprintf("[NewConfig] invalid value for %s: %q", NetlinkBlockDeviceDiscovery, "not-a-bool"))
	})
}

// The reserve is what stands between a mistyped `size` and a node evicting its
// pods, so a value the module chart should never produce must not silently turn
// into "no reserve". Every rejected input has to fail loudly at startup instead.
func TestNewConfig_FileDevicesMinFreeSpacePercent(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		want    int
		wantErr bool
	}{
		{"unset falls back to the default", "", DefaultFileDevicesMinFreeSpacePercent, false},
		{"explicit value is honoured", "25", 25, false},
		{"zero disables the reserve", "0", 0, false},
		{"upper bound is inclusive", "90", MaxFileDevicesMinFreeSpacePercent, false},
		{"above the bound is rejected", "91", 0, true},
		{"negative is rejected", "-1", 0, true},
		{"non-numeric is rejected", "15%", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(NodeName, "test-node")
			t.Setenv(MachineID, "test-id")
			if tt.env != "" {
				t.Setenv(FileDevicesMinFreeSpacePercent, tt.env)
			}

			cfg, err := NewConfig()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.FileDevicesMinFreeSpacePercent)
		})
	}
}

func TestNewConfig_MissingBlockDeviceRetention(t *testing.T) {
	tests := []struct {
		name    string
		env     string
		want    time.Duration
		wantErr bool
	}{
		{"unset falls back to the default", "", DefaultMissingBlockDeviceRetentionHours * time.Hour, false},
		{"explicit value is honoured", "48", 48 * time.Hour, false},
		{"zero disables the deletion", "0", 0, false},
		{"upper bound is inclusive", "8760", MaxMissingBlockDeviceRetentionHours * time.Hour, false},
		{"above the bound is rejected", "8761", 0, true},
		{"negative is rejected", "-1", 0, true},
		{"a duration string is rejected", "24h", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(NodeName, "test-node")
			t.Setenv(MachineID, "test-id")
			if tt.env != "" {
				t.Setenv(MissingBlockDeviceRetentionHours, tt.env)
			}

			cfg, err := NewConfig()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.MissingBlockDeviceRetention)
		})
	}
}

// The module config schema refuses a relative path and the filesystem root, but
// it cannot refuse a `..` component — a config pattern is an RE2 regexp and RE2
// has no lookahead. The gap matters because the boundary is enforced lexically
// (isWithinBaseDir does filepath.Clean and a prefix compare, deliberately without
// resolving symlinks), so `/opt/../etc` would silently confine every backing file
// to `/etc` while the module config still read as the default. Startup is the
// only place left to say so.
func TestValidateFileDevicesDirectory(t *testing.T) {
	tests := map[string]struct {
		dir     string
		wantErr string
	}{
		"default":                  {DefaultFileDevicesDirectory, ""},
		"dedicated_disk":           {"/mnt/data/sds-file-devices", ""},
		"dot_component_is_no_op":   {"/opt/./sds-file-devices", ""},
		"relative":                 {"var/lib/deckhouse/sds/file-devices", "absolute path"},
		"parent_escape":            {"/opt/../etc", "'..' segments"},
		"parent_escape_mid_path":   {"/var/lib/deckhouse/../../etc/sds", "'..' segments"},
		"trailing_parent":          {"/var/lib/deckhouse/sds/..", "'..' segments"},
		"filesystem_root":          {"/", "filesystem root"},
		"filesystem_root_via_dots": {"/opt/..", "'..' segments"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateFileDevicesDirectory(tt.dir)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestNewConfig_ThrottleInterval(t *testing.T) {
	tests := []struct {
		name     string
		throttle string
		scan     string
		want     time.Duration
		wantErr  bool
	}{
		{"unset falls back to the default", "", "", 3 * time.Second, false},
		{"explicit value is honoured", "7", "", 7 * time.Second, false},
		{"scan interval does not leak into the throttle", "7", "11", 7 * time.Second, false},
		{"scan interval alone keeps the default throttle", "", "11", 3 * time.Second, false},
		{"non-numeric is rejected", "7s", "11", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(NodeName, "test-node")
			t.Setenv(MachineID, "test-id")
			if tt.throttle != "" {
				t.Setenv(ThrottleInterval, tt.throttle)
			}
			if tt.scan != "" {
				t.Setenv(ScanInterval, tt.scan)
			}

			cfg, err := NewConfig()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.ThrottleInterval)
			if tt.scan != "" {
				assert.Equal(t, 11*time.Second, cfg.VolumeGroupScanInterval)
			}
		})
	}
}

func TestNewConfig_FileDevicesOnDemand(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		t.Setenv(NodeName, "test-node")
		t.Setenv(MachineID, "test-id")
		cfg, err := NewConfig()
		require.NoError(t, err)
		assert.Equal(t, FileDevicesOnDemandConfig{
			PollInterval:         2 * time.Second,
			InitialSizeBytes:     4 << 30,
			GrowThresholdPercent: 70,
			GrowStepPercent:      25,
			GrowStepMinBytes:     2 << 30,
		}, cfg.FileDevicesOnDemand)
	})

	for _, tc := range []struct {
		name, env, value string
		ok               bool
	}{
		{"poll interval in range", FileDevicesOnDemandPollInterval, "10", true},
		{"poll interval above the bound", FileDevicesOnDemandPollInterval, "11", false},
		{"poll interval zero", FileDevicesOnDemandPollInterval, "0", false},
		{"initial size", FileDevicesOnDemandInitialSize, "8Gi", true},
		{"initial size not a size", FileDevicesOnDemandInitialSize, "lots", false},
		{"initial size below a mebibyte", FileDevicesOnDemandInitialSize, "1Ki", false},
		{"threshold below the bound", FileDevicesOnDemandGrowThresholdPercent, "49", false},
		{"threshold above the bound", FileDevicesOnDemandGrowThresholdPercent, "96", false},
		{"step percent", FileDevicesOnDemandGrowStepPercent, "100", true},
		{"step percent below the bound", FileDevicesOnDemandGrowStepPercent, "4", false},
		{"step min", FileDevicesOnDemandGrowStepMin, "512Mi", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(NodeName, "test-node")
			t.Setenv(MachineID, "test-id")
			t.Setenv(tc.env, tc.value)
			_, err := NewConfig()
			if tc.ok {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
