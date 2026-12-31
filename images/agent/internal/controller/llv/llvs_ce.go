//go:build ce

/*
Copyright 2025 Flant JSC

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

package llv

import (
	"context"
	"errors"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func (*Reconciler) checkPendingSnapshots(context.Context, client.Reader, internal.LVData) error {
	return nil
}

func (r *Reconciler) snapshotSource(_ context.Context, _ *v1alpha1.LVMLogicalVolume, _ *v1alpha1.LVMVolumeGroup) (cloneSource, bool, error) {
	return cloneSource{}, false, errors.New("LVMLocalVolumeSnapshot as a source is not supported in your edition")
}

// checkSnapshotVolume is not reached in this edition: snapshotSource returns
// no snapshot.
func checkSnapshotVolume(_ []internal.LVData, _ *v1alpha1.LVMLogicalVolume, _ *v1alpha1.LVMVolumeGroup, _ cloneSource) (string, error) {
	return "", errors.New("LVMLocalVolumeSnapshot as a source is not supported in your edition")
}
