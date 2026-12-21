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
	"time"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// fileDeviceSize is the size in bytes a fileDevices entry asks for on this node:
// utils.FileDeviceSizeBytes, with a share of the filesystem resolved by
// measuring the filesystem here.
func (r *Reconciler) fileDeviceSize(ctx context.Context, fd v1alpha1.LVMVolumeGroupFileDeviceSpec) (int64, error) {
	return utils.FileDeviceSizeBytes(fd, func(dir string) (int64, error) {
		return filesystemTotal(ctx, r.commands, r.cfg.CmdDeadlineDuration, dir)
	})
}

// fileDeviceSize is Reconciler.fileDeviceSize for the discoverer.
func (d *Discoverer) fileDeviceSize(ctx context.Context, fd v1alpha1.LVMVolumeGroupFileDeviceSpec) (int64, error) {
	return utils.FileDeviceSizeBytes(fd, func(dir string) (int64, error) {
		return filesystemTotal(ctx, d.commands, d.cfg.CmdDeadlineDuration, dir)
	})
}

// filesystemTotal is the size of the filesystem holding dir; see
// utils.FilesystemOf.
func filesystemTotal(ctx context.Context, commands utils.Commands, timeout time.Duration, dir string) (int64, error) {
	info, err := utils.FilesystemOf(ctx, commands, timeout, dir)
	return info.TotalBytes, err
}
