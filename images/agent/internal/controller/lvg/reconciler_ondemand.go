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

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/ondemand"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// onDemandEntry is lvg's OnDemand file device entry, or nil. CEL allows at most
// one, and then exactly one thin pool, sized 100%.
func onDemandEntry(lvg *v1alpha1.LVMVolumeGroup) *v1alpha1.LVMVolumeGroupFileDeviceSpec {
	for i := range lvg.Spec.FileDevices {
		if lvg.Spec.FileDevices[i].Allocation == ondemand.AllocationOnDemand {
			return &lvg.Spec.FileDevices[i]
		}
	}
	return nil
}

// createOnDemandThinPool creates the thin pool of a Volume Group with an
// OnDemand file device on all of its free space, with the chunk size and the
// metadata worked out for the entry's sizeLimit (ondemand.PoolGeometry) and
// queueing writes when full.
func (r *Reconciler) createOnDemandThinPool(ctx context.Context, lvg *v1alpha1.LVMVolumeGroup, poolName string) (string, error) {
	fd := onDemandEntry(lvg)
	limitBytes, err := r.fileDeviceSize(ctx, *fd)
	if err != nil {
		return "", fmt.Errorf("unable to work out the sizeLimit of the OnDemand fileDevices entry %q: %w", fd.Name, err)
	}
	chunkBytes, metadataBytes := ondemand.PoolGeometry(limitBytes)
	r.log.Info(fmt.Sprintf("creating the thin pool %s of the LVMVolumeGroup %s for an OnDemand file device: chunk %d bytes, metadata %d bytes, for a sizeLimit of %d bytes",
		poolName, lvg.Name, chunkBytes, metadataBytes, limitBytes))
	return utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
		return r.commands.CreateOnDemandThinPool(ctx, lvg.Spec.ActualVGNameOnTheNode, poolName, chunkBytes, metadataBytes, declaredThinPoolTag(lvg.Name))
	})
}
