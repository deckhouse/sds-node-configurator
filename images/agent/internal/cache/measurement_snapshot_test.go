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

package cache

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// The snapshot the measurement of the thin pools reads carries when the lvs of
// the latest full scan stored started. A readback after a command replaces the
// volumes of its group in the snapshot, not that time: the figures it brings
// are counted as old as the scan. A scan stored late, read before the latest
// one, does not move it back. Every full scan stored is told to the one
// waiting for it (NotifyLVsScanned), a readback is not.
func TestMeasurementSnapshotKeepsTheStartOfTheScan(t *testing.T) {
	c := New()
	c.StoreManagedVGs(slices.Values([]string{"vg"}))
	scans := 0
	c.NotifyLVsScanned(func() { scans++ })
	scan := time.Unix(1000, 0)
	c.StoreLVsReadAt([]internal.LVData{{VGName: "vg", LVName: "pool", DataPercent: "10.00"}}, bytes.Buffer{}, scan)
	lvs, managed, started := c.MeasurementSnapshot()
	require.True(t, started.Equal(scan), "started %s, want the scan, %s", started, scan)
	require.Equal(t, map[string]struct{}{"vg": {}}, managed)
	require.Len(t, lvs, 1)
	require.Equal(t, 1, scans)

	c.StoreVGLogicalVolumesReadAt("vg", []internal.LVData{{VGName: "vg", LVName: "pool", DataPercent: "20.00"}}, scan.Add(5*time.Second))
	lvs, _, started = c.MeasurementSnapshot()
	require.True(t, started.Equal(scan), "a readback moved the start of the scan to %s", started)
	require.Equal(t, "20.00", lvs[0].DataPercent, "the readback is in the snapshot")
	require.Equal(t, 1, scans, "a readback was told as a scan")

	c.StoreLVsReadAt(nil, bytes.Buffer{}, scan.Add(-time.Second))
	_, _, started = c.MeasurementSnapshot()
	require.True(t, started.Equal(scan), "a scan read before the latest moved the start back to %s", started)
	require.Equal(t, 2, scans)
}
