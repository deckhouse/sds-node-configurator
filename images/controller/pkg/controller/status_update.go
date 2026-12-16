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
	"fmt"
	"reflect"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
)

// updateStatus is conditions.UpdateStatus with the read taken from apiReader
// instead of the client that writes.
//
// The update skips the write when the mutation leaves the object as it was read.
// Read from the informer cache, that comparison is made against a copy that can
// be an event behind the server, so a write that would undo the server's newer
// state is skipped as a no-op, and a verdict computed in the mutation is drawn
// from conditions that are no longer there. The agents on the nodes write into
// the same LVMVolumeGroup status, which makes such a lag routine. apiReader must
// therefore not go through the cache (mgr.GetAPIReader() in production).
//
// Each read decodes into a new zero object: decoding into a copy of obj would
// keep the fields the server has since dropped.
func updateStatus[T client.Object](
	ctx context.Context,
	apiReader client.Reader,
	cl client.Client,
	obj T,
	mutate func(T),
	opts ...conditions.UpdateOption[T],
) error {
	key := client.ObjectKeyFromObject(obj)

	read := func(ctx context.Context) (T, error) {
		var zero T
		fresh, ok := reflect.New(reflect.TypeOf(obj).Elem()).Interface().(T)
		if !ok {
			return zero, fmt.Errorf("unable to allocate a new %T", obj)
		}
		if err := apiReader.Get(ctx, key, fresh); err != nil {
			return zero, err
		}
		return fresh, nil
	}

	write := func(ctx context.Context, fresh T) error {
		return cl.Status().Update(ctx, fresh)
	}

	return conditions.UpdateStatusVia(ctx, read, write, mutate, opts...)
}
