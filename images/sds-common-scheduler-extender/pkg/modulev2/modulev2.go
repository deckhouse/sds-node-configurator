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

package modulev2

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	d8commonapi "github.com/deckhouse/sds-common-lib/api/v1alpha1"
)

// ReadNewControlPlane reads the setting from Module v2 or the legacy
// ModuleConfig, depending on moduleV2. A missing resource means false.
func ReadNewControlPlane(ctx context.Context, reader client.Reader, moduleV2 bool, moduleName string) (bool, error) {
	if moduleV2 {
		module := &unstructured.Unstructured{}
		module.SetGroupVersionKind(schema.GroupVersionKind{
			Group: "deckhouse.io", Version: "v1beta1", Kind: "Module",
		})
		if err := reader.Get(ctx, client.ObjectKey{Name: moduleName}, module); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, fmt.Errorf("getting Module %q: %w", moduleName, err)
		}
		value, found, err := unstructured.NestedBool(module.Object, "spec", "settings", "newControlPlane")
		if err != nil {
			return false, fmt.Errorf("reading Module %q newControlPlane: %w", moduleName, err)
		}
		return found && value, nil
	}

	moduleConfig := &d8commonapi.ModuleConfig{}
	if err := reader.Get(ctx, client.ObjectKey{Name: moduleName}, moduleConfig); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("getting ModuleConfig %q: %w", moduleName, err)
	}
	value, exists := moduleConfig.Spec.Settings["newControlPlane"]
	return exists && value == true, nil
}
