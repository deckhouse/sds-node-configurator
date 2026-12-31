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

package scheduler

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

// IndexFieldRVRVolumeName is the field index of ReplicatedVolumeReplica by the volume it belongs to.
const IndexFieldRVRVolumeName = "spec.replicatedVolumeName"

// volumeReplicaReader reads the ReplicatedVolumeReplicas of one volume through a field index.
//
// The extender reads this kind only when it places a clone of a volume of sds-replicated-volume,
// so neither the index nor the informer is set up at startup: the kind may not be served then, an
// informer of a kind that is not served never syncs, and the extender waits for its cache to sync
// before it serves. The index is registered on the first read instead, before anything else reads
// the kind, so the informer is created with it. listVolumeReplicas is the only code of the extender that names the kind; a test parses the
// sources to keep it that way.
type volumeReplicaReader struct {
	indexer client.FieldIndexer
	mu      sync.Mutex
	indexed atomic.Bool
}

func newVolumeReplicaReader(indexer client.FieldIndexer) *volumeReplicaReader {
	return &volumeReplicaReader{indexer: indexer}
}

// listVolumeReplicas returns the replicas of the volume. Once the index is registered it lists by
// the index without locking. Until then the first caller registers it under the mutex, and only
// when the API server serves the kind: when it does not, nothing is marked, so a later request
// registers the index once the kind appears. Registering the same index twice fails, which is why
// the flag is checked again under the mutex. In practice the kind is always served here: the only
// caller resolves the source volume of a clone, and the ReplicatedVolume it reads first is of the
// same API.
func (r *volumeReplicaReader) listVolumeReplicas(ctx context.Context, cl client.Client, volumeName string) ([]srv.ReplicatedVolumeReplica, error) {
	if !r.indexed.Load() {
		if err := func() error {
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.indexed.Load() {
				return nil
			}
			gvk, err := apiutil.GVKForObject(&srv.ReplicatedVolumeReplica{}, cl.Scheme())
			if err != nil {
				return err
			}
			if _, err := cl.RESTMapper().RESTMapping(gvk.GroupKind(), gvk.Version); err != nil {
				return fmt.Errorf("kind %s is not served: %w", gvk.Kind, err)
			}
			if err := r.indexer.IndexField(ctx, &srv.ReplicatedVolumeReplica{}, IndexFieldRVRVolumeName, func(obj client.Object) []string {
				replica, ok := obj.(*srv.ReplicatedVolumeReplica)
				if !ok {
					return nil
				}
				return []string{replica.Spec.ReplicatedVolumeName}
			}); err != nil {
				return fmt.Errorf("unable to index %s by %s: %w", gvk.Kind, IndexFieldRVRVolumeName, err)
			}
			r.indexed.Store(true)
			return nil
		}(); err != nil {
			return nil, err
		}
	}

	replicas := &srv.ReplicatedVolumeReplicaList{}
	if err := cl.List(ctx, replicas, client.MatchingFields{IndexFieldRVRVolumeName: volumeName}); err != nil {
		return nil, err
	}
	return replicas.Items, nil
}
