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

package lvg

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// RecordedOccupancy reads the occupancy of thin pools that the statuses of the
// node's LVMVolumeGroups keep, for the occupancy series of a pool the agent
// cannot measure and holds no figures for in this process, after a restart
// above all (monitoring.PassPublisher.Recorded). A status keeps usedSize and
// metadataUsedSize of a pool without a measurement at their last published
// values, so they are of the last measurement the status recorded: the last
// one whose write the API server applied, which a write that returned an error
// may have been. actualSize and metadataSize the agent publishes from its
// reads of LVM, whether it measures the pool or not (thinPoolJudgements).
// Each occupancy is the upper bound the measurement takes of the units
// the percentage LVM printed comes from — chunks of the data, blocks of the
// metadata — rounded up to the cells the status publishes it in
// (roundOccupancyToCells): such a series is that much above the exact occupancy
// until the pool is measured. The metadata verdict series of such a pool is not read
// here: MetadataExtender.Publish publishes the verdict of the row of the pool on
// every pass — while the pool is not measured, a CriticalNotExtendable the
// status kept or Unknown, and for a pool the cache does not know yet the
// verdict as the status keeps it (thinpoolstatus.Verdict). Nothing judges it
// again from the figures the status keeps.
type RecordedOccupancy struct {
	Client client.Reader
	Node   string
	Log    logger.Logger
}

// Read returns the occupancy the statuses record, keyed by the Volume Group on
// the node and the pool. A pool without metadataUsedSize or metadataSize in the
// status — one never measured — is left out, and so are the pools of a Volume
// Group name two LVMVolumeGroups of the node claim, which a name-keyed figure
// cannot tell apart. The list comes from the client's cache; a failed list
// returns none and is reported to the sampler of the pass ctx is for, which
// takes the pass again (thinpoolusage.FailureReporter), and that pass reads
// again.
func (r RecordedOccupancy) Read(ctx context.Context) map[thinpoolusage.PoolKey]monitoring.PoolOccupancy {
	var groups v1alpha1.LVMVolumeGroupList
	if err := r.Client.List(ctx, &groups); err != nil {
		r.Log.Warn("unable to list the LVMVolumeGroups for the thin pool occupancy their status records", logger.Err(err))
		thinpoolusage.FailureReporter(ctx)()
		return nil
	}
	claims := map[string]int{}
	for _, group := range groups.Items {
		if group.Spec.Local.NodeName == r.Node {
			claims[group.Spec.ActualVGNameOnTheNode]++
		}
	}
	out := map[thinpoolusage.PoolKey]monitoring.PoolOccupancy{}
	for _, group := range groups.Items {
		vg := group.Spec.ActualVGNameOnTheNode
		if group.Spec.Local.NodeName != r.Node || claims[vg] > 1 {
			continue
		}
		for _, tp := range group.Status.ThinPools {
			if tp.MetadataUsedSize == nil || tp.MetadataSize == nil {
				continue
			}
			var occupancy monitoring.PoolOccupancy
			var err error
			for _, field := range []struct {
				to *uint64
				q  resource.Quantity
			}{
				{&occupancy.UsedBytes, tp.UsedSize},
				{&occupancy.SizeBytes, tp.ActualSize},
				{&occupancy.MetadataUsedBytes, *tp.MetadataUsedSize},
				{&occupancy.MetadataSizeBytes, *tp.MetadataSize},
			} {
				if *field.to, err = quantityBytes(field.q); err != nil {
					break
				}
			}
			if err != nil {
				r.Log.Warn(fmt.Sprintf("unable to read the occupancy of thin pool %s the status of LVMVolumeGroup %s records", tp.Name, group.Name), logger.Err(err))
				continue
			}
			out[thinpoolusage.PoolKey{VG: vg, Pool: tp.Name}] = occupancy
		}
	}
	return out
}
