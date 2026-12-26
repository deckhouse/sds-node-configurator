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

package handlers

import (
	"context"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	cn "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

// thinPoolProblem says why no new volume may be created in a thin pool, or
// returns "". The module extends only the pools in spec.thinPools; any other pool
// can run out of data or metadata space.
//
// An LVMVolumeGroup that cannot be read lets the request through: a volume may be
// created before its group, for example when both are restored from a backup.
// What gets into a pool outside the spec that way is reported by the
// D8SdsNodeConfiguratorThinPoolOutsideSpecHasVolumes alert.
func thinPoolProblem(ctx context.Context, cl client.Reader, log logger.Logger, lvgName, pool string) string {
	lvg := &cn.LVMVolumeGroup{}
	if err := cl.Get(ctx, client.ObjectKey{Name: lvgName}, lvg); err != nil {
		if !apierrors.IsNotFound(err) {
			log.Warn("unable to read the LVMVolumeGroup, its thin pools are not checked", "lvg", lvgName, "error", err.Error())
		}
		return ""
	}
	if slices.ContainsFunc(lvg.Spec.ThinPools, func(tp cn.LVMVolumeGroupThinPoolSpec) bool { return tp.Name == pool }) {
		return ""
	}
	return fmt.Sprintf("the thin pool %s is not in spec.thinPools of the LVMVolumeGroup %s: the module does not extend such a pool, so new volumes are not created in it; "+
		"if the pool exists on the node, add it to spec.thinPools with a size not less than the current one", pool, lvgName)
}

// volumeThinPoolProblem is thinPoolProblem for the thin pool of an existing
// volume, which is also the pool of its snapshots.
func volumeThinPoolProblem(ctx context.Context, cl client.Reader, log logger.Logger, llvName string) string {
	llv := &cn.LVMLogicalVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: llvName}, llv); err != nil {
		if !apierrors.IsNotFound(err) {
			log.Warn("unable to read the LVMLogicalVolume, its thin pool is not checked", "llv", llvName, "error", err.Error())
		}
		return ""
	}
	if llv.Spec.Thin == nil {
		return ""
	}
	if problem := thinPoolProblem(ctx, cl, log, llv.Spec.LVMVolumeGroupName, llv.Spec.Thin.PoolName); problem != "" {
		return fmt.Sprintf("the source LVMLogicalVolume %s: %s", llvName, problem)
	}
	return ""
}
