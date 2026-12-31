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

func unreadableMultipathMaps(t *testing.T, node string) float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if !strings.HasSuffix(family.GetName(), "_unreadable_multipath_maps") {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "node" && label.GetValue() == node {
					return metric.GetGauge().GetValue()
				}
			}
		}
	}
	t.Fatalf("no unreadable_multipath_maps series for %s", node)
	return 0
}

// The gauge of unreadable multipath maps is set by the rebuild of the set,
// under the lock of the set (utils.SetUnreadableMultipathMapsObserver), which
// a periodic refresh runs as well as the pass. A pass that set it too would
// write a count it read after that lock was released, and could overwrite a
// newer one. Here no observer is installed for the node, so a pass that left
// the gauge alone leaves it at the value set before it.
func TestFillTheCacheLeavesTheUnreadableMultipathGaugeToTheSet(t *testing.T) {
	const node = "unreadable-maps-gauge-node"
	commands := mock_utils.NewMockCommands(gomock.NewController(t))
	commands.EXPECT().ListLoopDevices(gomock.Any()).AnyTimes().Return("losetup", nil, nil)
	stop := errors.New("the pass stops at its first lvm scan")
	commands.EXPECT().GetAllLVs(gomock.Any()).Return(nil, "lvs", bytes.Buffer{}, stop)
	m := monitoring.GetMetrics(node)
	m.SetUnreadableMultipathMaps(7)

	s := NewScanner(commands, nil, nil).(*scanner)
	err := s.fillTheCache(context.Background(), logger.NewNop(), cache.New(), config.Config{CmdDeadlineDuration: time.Second}, m)
	require.ErrorIs(t, err, stop)
	require.Equal(t, 7.0, unreadableMultipathMaps(t, node), "the pass leaves the gauge as the rebuild of the set set it")
}
