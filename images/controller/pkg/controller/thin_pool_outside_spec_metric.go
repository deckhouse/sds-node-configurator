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

package controller

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

type lvgThinPool struct {
	lvg, pool string
}

func RunThinPoolOutsideSpecMetric(mgr manager.Manager, log logger.Logger) error {
	return monitoring.RegisterThinPoolOutsideSpecVolumes(ctrlmetrics.Registry, thinPoolOutsideSpecSource(mgr.GetClient(), mgr.Elected(), log.Named("thin-pool-outside-spec-metric")))
}

// thinPoolOutsideSpecSource lists the volumes only when some LVMVolumeGroup has
// a thin pool outside its spec: the first list through the cached client starts
// an informer, which the other clusters do not need.
func thinPoolOutsideSpecSource(cl client.Reader, elected <-chan struct{}, log logger.Logger) func() []monitoring.ThinPoolOutsideSpecVolume {
	return func() []monitoring.ThinPoolOutsideSpecVolume {
		select {
		case <-elected:
		default:
			return nil
		}

		ctx, cancel := context.WithTimeout(context.Background(), lvgReadyListTimeout)
		defer cancel()

		lvgs := &v1alpha1.LVMVolumeGroupList{}
		if err := cl.List(ctx, lvgs, client.UnsafeDisableDeepCopy); err != nil {
			log.Error("unable to list the LVMVolumeGroups", logger.Err(err))
			return nil
		}
		pools := thinPoolsOutsideSpec(lvgs.Items)
		if len(pools) == 0 {
			return nil
		}

		llvs := &v1alpha1.LVMLogicalVolumeList{}
		if err := cl.List(ctx, llvs, client.UnsafeDisableDeepCopy); err != nil {
			log.Error("unable to list the LVMLogicalVolumes", logger.Err(err))
			return nil
		}
		snapshots := &v1alpha1.LVMLogicalVolumeSnapshotList{}
		if err := cl.List(ctx, snapshots, client.UnsafeDisableDeepCopy); err != nil && !meta.IsNoMatchError(err) {
			log.Error("unable to list the LVMLogicalVolumeSnapshots", logger.Err(err))
		}

		return volumesOutsideSpec(pools, llvs.Items, snapshots.Items)
	}
}

// thinPoolsOutsideSpec returns the thin pools found on the nodes that the spec
// of their LVMVolumeGroup does not list, with the node of each. A group being
// deleted is left out: its pools go with it.
func thinPoolsOutsideSpec(lvgs []v1alpha1.LVMVolumeGroup) map[lvgThinPool]string {
	pools := make(map[lvgThinPool]string)
	for i := range lvgs {
		lvg := &lvgs[i]
		if lvg.DeletionTimestamp != nil {
			continue
		}
		for _, pool := range lvg.Status.ThinPools {
			pools[lvgThinPool{lvg.Name, pool.Name}] = lvg.Spec.Local.NodeName
		}
		for _, pool := range lvg.Spec.ThinPools {
			delete(pools, lvgThinPool{lvg.Name, pool.Name})
		}
	}
	return pools
}

// volumesOutsideSpec returns the volumes and snapshots in pools. A snapshot is
// in the pool of the volume it was taken from; once that volume is gone, nothing
// in the API says which pool holds the snapshot, and it is not reported.
func volumesOutsideSpec(pools map[lvgThinPool]string, llvs []v1alpha1.LVMLogicalVolume, snapshots []v1alpha1.LVMLogicalVolumeSnapshot) []monitoring.ThinPoolOutsideSpecVolume {
	var result []monitoring.ThinPoolOutsideSpecVolume
	report := func(key lvgThinPool, kind, name string) {
		result = append(result, monitoring.ThinPoolOutsideSpecVolume{
			LVG: key.lvg, Node: pools[key], ThinPool: key.pool, Resource: strings.ToLower(kind), Volume: name,
		})
	}

	sources := make(map[string]lvgThinPool)
	for i := range llvs {
		llv := &llvs[i]
		if llv.Spec.Thin == nil {
			continue
		}
		key := lvgThinPool{llv.Spec.LVMVolumeGroupName, llv.Spec.Thin.PoolName}
		if _, outside := pools[key]; !outside {
			continue
		}
		sources[llv.Name] = key
		report(key, kindLVMLogicalVolume, llv.Name)
	}
	for i := range snapshots {
		if key, outside := sources[snapshots[i].Spec.LVMLogicalVolumeName]; outside {
			report(key, kindLVMLogicalVolumeSnapshot, snapshots[i].Name)
		}
	}
	return result
}
