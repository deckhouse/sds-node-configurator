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
	"fmt"
	"slices"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// ReadLVFromNode looks for a Logical Volume with LVM itself, past the cache. A nil
// data with a nil error means that LVM has answered and has no such volume; whether
// it has the Volume Group is told apart.
//
// The Volume Groups are read on both sides of the Logical Volumes: a disk that
// comes back or goes away in between would pass for a Volume Group without the
// volume. vgUUID, when given, tells the Volume Group from another one of the same
// name; two of them on the node at once are an error, because the LVM commands that
// change a volume take the name.
func ReadLVFromNode(ctx context.Context, log logger.Logger, commands Commands, timeout time.Duration, vgName, vgUUID, lvName string) (vgFound bool, data *internal.LVData, err error) {
	before, err := vgIsOnNode(ctx, log, commands, timeout, vgName, vgUUID)
	if err != nil {
		return false, nil, err
	}

	lvs, err := RunWithTimeout(ctx, timeout, func(ctx context.Context) ([]internal.LVData, error) {
		lvs, cmd, _, err := commands.GetAllLVs(ctx)
		log.Debug(cmd)
		return lvs, err
	})
	if err != nil {
		return false, nil, fmt.Errorf("unable to list the Logical Volumes: %w", err)
	}
	for i := range lvs {
		if (vgUUID == "" || lvs[i].VGUuid == vgUUID) && lvs[i].VGName == vgName && lvs[i].LVName == lvName {
			return true, &lvs[i], nil
		}
	}

	after, err := vgIsOnNode(ctx, log, commands, timeout, vgName, vgUUID)
	if err != nil {
		return false, nil, err
	}
	if before != after {
		return false, nil, fmt.Errorf("VG %s appeared or disappeared during the read", vgName)
	}
	return after, nil, nil
}

func vgIsOnNode(ctx context.Context, log logger.Logger, commands Commands, timeout time.Duration, vgName, vgUUID string) (bool, error) {
	vgs, err := RunWithTimeout(ctx, timeout, func(ctx context.Context) ([]internal.VGData, error) {
		vgs, cmd, _, err := commands.GetAllVGs(ctx)
		log.Debug(cmd)
		return vgs, err
	})
	if err != nil {
		return false, fmt.Errorf("unable to list the Volume Groups: %w", err)
	}
	vgs = slices.DeleteFunc(vgs, func(vg internal.VGData) bool { return vg.VGName != vgName })
	if vgUUID == "" {
		return len(vgs) > 0, nil
	}
	found := slices.ContainsFunc(vgs, func(vg internal.VGData) bool { return vg.VGUUID == vgUUID })
	if found && len(vgs) > 1 {
		return false, fmt.Errorf("the node has %d Volume Groups named %s", len(vgs), vgName)
	}
	return found, nil
}
