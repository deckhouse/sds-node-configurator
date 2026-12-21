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
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestBuildFileDevicePath_DeterministicAndDistinguishesEntries(t *testing.T) {
	dir := "/data"
	lvg := "vg-a"

	p1 := BuildFileDevicePath(dir, lvg, "data-1")
	p2 := BuildFileDevicePath(dir, lvg, "data-1")
	p3 := BuildFileDevicePath(dir, lvg, "data-2")
	p4 := BuildFileDevicePath("/other", lvg, "data-1")

	assert.Equal(t, p1, p2, "same inputs must produce the same path")
	assert.NotEqual(t, p1, p3, "a different entry name must produce a different basename")
	assert.NotEqual(t, p1, p4, "a different directory must produce a different path")

	assert.True(t, IsManagedFileDevicePath(p1, lvg))
	assert.True(t, IsManagedFileDevicePath(p3, lvg))
	assert.True(t, IsManagedFileDevicePath(p4, lvg))
}

// The size is deliberately absent from the path: an in-place grow
// (fallocate + losetup -c + pvresize) must not move the file out from under
// the loop device that is already attached to it.
func TestBuildFileDevicePath_IndependentOfSize(t *testing.T) {
	before := BuildFileDevicePath("/data", "vg-a", "data-1")
	assert.Equal(t, before, BuildFileDevicePath("/data", "vg-a", "data-1"),
		"the path must depend only on (directory, lvg, entry name)")
}

func TestParseFileDevicePath(t *testing.T) {
	tests := []struct {
		name      string
		path      string
		wantLVG   string
		wantEntry string
		wantOK    bool
	}{
		{"plain", "/data/sds-vg-a.data-1.img", "vg-a", "data-1", true},
		{"lvg name with dots", "/data/sds-my.vg.a.data-1.img", "my.vg.a", "data-1", true},
		{"lvg name with dashes", "/data/sds-long-name-with-dashes.d1.img", "long-name-with-dashes", "d1", true},
		{"empty", "", "", "", false},
		{"no prefix", "/data/random.img", "", "", false},
		{"no suffix", "/data/sds-vg-a.data-1", "", "", false},
		{"no separator", "/data/sds-vga.img", "", "", false},
		{"empty entry name", "/data/sds-vg-a..img", "", "", false},
		{"entry name with uppercase", "/data/sds-vg-a.Data1.img", "", "", false},
		{"entry name with underscore", "/data/sds-vg-a.data_1.img", "", "", false},
		{"libvirt qcow2", "/var/lib/libvirt/images/disk0.qcow2", "", "", false},
		{"snap image", "/var/lib/snapd/snaps/core22.snap", "", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			lvg, entry, ok := ParseFileDevicePath(tc.path)
			assert.Equal(t, tc.wantOK, ok)
			assert.Equal(t, tc.wantLVG, lvg)
			assert.Equal(t, tc.wantEntry, entry)
		})
	}
}

// Invertibility is what lets a file-backed Volume Group be re-imported after
// its LVMVolumeGroup resource is lost: the files on the node must be enough to
// say which LVG and which spec entry each one belongs to.
func TestBuildFileDevicePath_IsInvertible(t *testing.T) {
	for _, lvg := range []string{"vg-a", "data-vg", "long-name-with-dashes", "my.vg.with.dots"} {
		for _, entry := range []string{"d1", "data-1", "a", strings.Repeat("x", 63)} {
			p := BuildFileDevicePath("/data", lvg, entry)
			gotLVG, gotEntry, ok := ParseFileDevicePath(p)
			assert.True(t, ok, "%s must parse", p)
			assert.Equal(t, lvg, gotLVG, "%s", p)
			assert.Equal(t, entry, gotEntry, "%s", p)
		}
	}
}

func TestIsManagedFileDevicePath(t *testing.T) {
	tests := []struct {
		name string
		path string
		lvg  string
		want bool
	}{
		{"empty path", "", "vg-a", false},
		{"no prefix", "/data/random.img", "vg-a", false},
		{"no suffix", "/data/sds-vg-a.data-1", "vg-a", false},
		{"wrong lvg", "/data/sds-vg-b.data-1.img", "vg-a", false},
		{"matching lvg", "/data/sds-vg-a.data-1.img", "vg-a", true},
		{"any-lvg ok", "/data/sds-vg-a.data-1.img", "", true},
		{"any-lvg rejects bogus", "/etc/passwd", "", false},
		{"libvirt qcow2 looks nothing like ours", "/var/lib/libvirt/images/disk0.qcow2", "vg-a", false},
		{"snap loop image", "/var/lib/snapd/snaps/core22.snap", "vg-a", false},
		// A prefix match must not be enough: `vg-a` must not claim `vg-a-2`'s files.
		{"lvg name is a prefix of another", "/data/sds-vg-a-2.data-1.img", "vg-a", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsManagedFileDevicePath(tc.path, tc.lvg))
		})
	}
}

func TestIsManagedFileDevicePath_RoundTripWithBuildFileDevicePath(t *testing.T) {
	for _, dir := range []string{"/data", "/var/lib/sds", "/mnt/x"} {
		for _, entry := range []string{"d1", "data-1", "pool-0"} {
			for _, lvg := range []string{"vg-a", "data-vg", "long-name-with-dashes"} {
				p := BuildFileDevicePath(dir, lvg, entry)
				assert.True(t, IsManagedFileDevicePath(p, lvg), "%s should match lvg %s", p, lvg)
				assert.False(t, IsManagedFileDevicePath(p, "other-lvg"), "%s must NOT match foreign lvg", p)
			}
		}
	}
}

func TestFileDeviceBasenameTooLong(t *testing.T) {
	// `sds-` + lvg + `.` + entry + `.img` must fit into NAME_MAX (255). Both
	// operands are separately valid for the apiserver — 253 and 63 — so only
	// their sum can be judged here.
	assert.False(t, FileDeviceBasenameTooLong("vg-a", "data-1"))
	assert.False(t, FileDeviceBasenameTooLong(strings.Repeat("a", 245), "d"))
	assert.True(t, FileDeviceBasenameTooLong(strings.Repeat("a", 246), "d"))
	assert.True(t, FileDeviceBasenameTooLong(strings.Repeat("a", 253), strings.Repeat("x", 63)))
}

func TestIsWithinBaseDir(t *testing.T) {
	tests := []struct {
		name string
		dir  string
		base string
		want bool
	}{
		{"the base itself", "/var/lib/deckhouse/sds/file-devices", "/var/lib/deckhouse/sds/file-devices", true},
		{"a subdirectory", "/var/lib/deckhouse/sds/file-devices/a/b", "/var/lib/deckhouse/sds/file-devices", true},
		{"trailing slash on the base", "/data/x", "/data/", true},
		{"a sibling sharing the prefix", "/var/lib/deckhouse/sds/file-devices-2", "/var/lib/deckhouse/sds/file-devices", false},
		{"the parent", "/var/lib/deckhouse/sds", "/var/lib/deckhouse/sds/file-devices", false},
		{"an unrelated path", "/etc", "/var/lib/deckhouse/sds/file-devices", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsWithinBaseDir(tc.dir, tc.base))
		})
	}
}

// The legacy subtree is accepted because spec.fileDevices[].directory is
// immutable at admission: an entry created before the node tree moved to
// /var/lib/deckhouse/sds keeps naming the old default forever, and rejecting it
// would park VGConfigurationApplied on ValidationFailed and stop the entry from
// ever growing again.
func TestIsFileDeviceDirectoryAllowed(t *testing.T) {
	const configured = "/var/lib/deckhouse/sds/file-devices"

	tests := []struct {
		name string
		dir  string
		base string
		want bool
	}{
		{"the configured base", configured, configured, true},
		{"under the configured base", configured + "/pool-0", configured, true},
		{"the legacy base", internal.LegacyFileDevicesDirectory, configured, true},
		{"under the legacy base", internal.LegacyFileDevicesDirectory + "/pool-0", configured, true},
		{"the legacy base's parent", "/opt/deckhouse/sds", configured, false},
		{"a sibling of the legacy base", "/opt/deckhouse/sds/file-devices-2", configured, false},
		{"an arbitrary host path", "/var/lib/kubelet", configured, false},
		{"the filesystem root", "/", configured, false},
		// A base the admin pointed at a dedicated disk does not lose the legacy
		// subtree: a cluster can hold entries from both eras at once.
		{"a custom base, entry under it", "/mnt/disk/sds", "/mnt/disk/sds", true},
		{"a custom base, legacy entry", internal.LegacyFileDevicesDirectory, "/mnt/disk/sds", true},
		{"a custom base, new default entry", configured, "/mnt/disk/sds", false},
		// An empty base is how the unit tests that do not exercise the allowlist
		// switch the confinement off entirely.
		{"no base configured", "/anywhere/at/all", "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsFileDeviceDirectoryAllowed(tc.dir, tc.base))
		})
	}
}

func TestFileDeviceSizeBytes(t *testing.T) {
	const gib = int64(1) << 30
	fsTotal := func(n int64, err error) func(string) (int64, error) {
		return func(string) (int64, error) { return n, err }
	}
	noCall := func(string) (int64, error) {
		t.Fatal("the filesystem must not be measured for an absolute size")
		return 0, nil
	}
	entry := func(size, sizeLimit string) v1alpha1.LVMVolumeGroupFileDeviceSpec {
		fd := v1alpha1.LVMVolumeGroupFileDeviceSpec{Name: "d1", Directory: "/var/lib/deckhouse/sds/file-devices", SizeLimit: sizeLimit}
		if size != "" {
			fd.Size = resource.MustParse(size)
		}
		return fd
	}

	for _, tc := range []struct {
		name    string
		fd      v1alpha1.LVMVolumeGroupFileDeviceSpec
		fs      func(string) (int64, error)
		want    int64
		wantErr bool
	}{
		{"deprecated size", entry("4Gi", ""), noCall, 4 * gib, false},
		{"absolute sizeLimit", entry("", "200Gi"), noCall, 200 * gib, false},
		{"share of 100Gi", entry("", "40%"), fsTotal(100*gib, nil), 40 * gib, false},
		// 10% of 1000MiB+123 bytes is not a whole number of MiB: rounded down.
		{"share rounded down to MiB", entry("", "10%"), fsTotal(1000<<20+123, nil), 100 << 20, false},
		// Exact before rounding: dividing the total by 100 first lost a few
		// bytes, and rounding down to MiB turned them into a whole MiB.
		{"25% of 4Gi is 1Gi", entry("", "25%"), fsTotal(4*gib, nil), gib, false},
		{"10% of 40Gi is 4Gi", entry("", "10%"), fsTotal(40*gib, nil), 4 * gib, false},
		{"no overflow on the largest total", entry("", "90%"), fsTotal(math.MaxInt64, nil), (math.MaxInt64/100*90 + math.MaxInt64%100*90/100) / (1 << 20) * (1 << 20), false},
		{"filesystem cannot be measured", entry("", "40%"), fsTotal(0, errors.New("stat -f failed")), 0, true},
		{"filesystem size unknown", entry("", "40%"), fsTotal(0, nil), 0, true},
		{"share without a directory", v1alpha1.LVMVolumeGroupFileDeviceSpec{Name: "d1", SizeLimit: "40%"}, noCall, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := FileDeviceSizeBytes(tc.fd, tc.fs)
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
