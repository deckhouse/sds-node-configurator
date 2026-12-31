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

package main

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
)

// poolPublicationDiscoveryWakeup runs the shared discovery pass when pool rows arrive.
// The caller supplies the same retry wrapper used by the scanner and reconciler.
func poolPublicationDiscoveryWakeup(log logger.Logger, discoveryWakeups <-chan struct{}, discover func(context.Context) (controller.Result, error)) manager.RunnableFunc {
	return manager.RunnableFunc(func(ctx context.Context) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-discoveryWakeups:
				if _, err := discover(ctx); err != nil {
					log.Error("unable to rediscover after thin pool status publication", logger.Err(err))
				}
			}
		}
	})
}
