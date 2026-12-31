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
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/mock_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
)

// lvmScansOutstanding reads the gauge of abandoned scans for the node and the
// command from the registry the agent serves.
func lvmScansOutstanding(t *testing.T, node, command string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if !strings.HasSuffix(family.GetName(), "_lvm_scans_outstanding") {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["node"] == node && labels["command"] == command {
				return metric.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("no lvm_scans_outstanding series for %s/%s", node, command)
	return 0
}

// The gauge of an abandoned scan is set by the executor, under its lock, as the
// scan is abandoned and as it exits. A pass of the scanner does not set it as
// well: what it would set comes from a snapshot of the abandoned scans taken
// without that lock, and an abandonment reported between the snapshot and the
// write would be overwritten with 0 until the next pass. Here the gauge stands
// at 1 while the registry of the executor holds no abandoned scan, which is
// what such a pass sees.
func TestFillTheCacheLeavesTheAbandonedScanGaugeToTheExecutor(t *testing.T) {
	const node = "abandoned-gauge-node"
	commands := mock_utils.NewMockCommands(gomock.NewController(t))
	commands.EXPECT().ListLoopDevices(gomock.Any()).AnyTimes().Return("losetup", nil, nil)
	stop := errors.New("the pass stops at its first lvm scan")
	commands.EXPECT().GetAllLVs(gomock.Any()).Return(nil, "lvs", bytes.Buffer{}, stop)
	m := monitoring.GetMetrics(node)
	m.SetLVMScanOutstanding("lvs", true)

	s := NewScanner(commands, nil, nil).(*scanner)
	err := s.fillTheCache(context.Background(), logger.NewNop(), cache.New(), config.Config{CmdDeadlineDuration: time.Second}, m)
	require.ErrorIs(t, err, stop)
	require.Equal(t, 1.0, lvmScansOutstanding(t, node, "lvs"), "the pass leaves the gauge as the executor set it")
}
