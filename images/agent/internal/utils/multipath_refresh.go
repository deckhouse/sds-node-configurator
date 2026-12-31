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

package utils

import (
	"context"
	"time"

	"k8s.io/utils/clock"

	"github.com/deckhouse/sds-common-lib/logger"
)

// RefreshUnreadableMultipathDevicesEvery rebuilds the set of unreadable
// multipath maps at once and then every period, until ctx ends, and each
// rebuild announces the set (RefreshUnreadableMultipathDevices) and tells the
// observer its size (SetUnreadableMultipathMapsObserver).
//
// A pass of the scanner rebuilds the set too, after a block uevent and after
// 30 seconds without one; the uevent of a map that lost its last path may never
// come, since a udev worker that opened the map to probe it blocks there with
// it. This loop rebuilds the set on its own period, apart from the passes, so
// that a pass held up by a slow LVM command or by discovery does not hold up
// the announcement and the gauge with it.
//
// The first rebuild is not put off by a period: the set is announced as soon as
// the agent starts, whether or not the first pass of the scanner gets as far as
// the multipath maps.
func RefreshUnreadableMultipathDevicesEvery(ctx context.Context, log logger.Logger, clk clock.WithTicker, period time.Duration) {
	ticker := clk.NewTicker(period)
	defer ticker.Stop()

	for {
		RefreshUnreadableMultipathDevices(log)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		}
	}
}
