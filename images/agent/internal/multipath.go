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

package internal

import (
	"crypto/sha1"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

func MayBeMultipath(bd v1alpha1.BlockDevice) bool {
	s := bd.Status
	return s.Type == MultiPathType || s.Type == "dm" || bd.Annotations[MultipathWWIDAnnotation] != "" ||
		strings.HasPrefix(bd.Name, MultipathNamePrefix) ||
		(s.Type == PartType && (strings.HasPrefix(s.Path, "/dev/mapper/") || strings.HasPrefix(s.Path, "/dev/dm-")))
}

func MultipathName(node, wwid, part string) string {
	return fmt.Sprintf("%s%x", MultipathNamePrefix, sha1.Sum([]byte(node+"\x00"+wwid+"\x00"+part)))
}

func dmUUID(dev Device, sysBlockPath string) (string, error) {
	if uuid := strings.TrimSpace(dev.DMUUID); uuid != "" {
		return uuid, nil
	}
	name := filepath.Base(dev.KName)
	if !strings.HasPrefix(name, "dm-") {
		return "", fmt.Errorf("invalid DM_UUID source: kernel name %q", dev.KName)
	}
	if sysBlockPath == "" {
		sysBlockPath = "/sys/block"
	}
	data, err := os.ReadFile(filepath.Join(sysBlockPath, name, "dm", "uuid"))
	if err != nil {
		return "", fmt.Errorf("cannot read DM_UUID: %w", err)
	}
	return strings.TrimSpace(string(data)), nil
}

// MultipathWWID returns ("", nil) for ordinary devices. Discovery and VG
// validation must agree even before udev has populated the map's properties.
func MultipathWWID(dev Device, devices []Device, sysBlockPath string) (string, error) {
	if dev.Type != "dm" && dev.Type != MultiPathType && dev.Type != PartType {
		return "", nil
	}
	var uuid string
	if dev.Type != PartType || strings.HasPrefix(filepath.Base(dev.KName), "dm-") {
		var err error
		uuid, err = dmUUID(dev, sysBlockPath)
		if err != nil && dev.Type != PartType {
			return "", err
		}
	}
	prefix, suffix, _ := strings.Cut(uuid, "-")
	partMap := strings.HasPrefix(prefix, "part") && strings.HasPrefix(strings.ToLower(suffix), "mpath-")
	if dev.Type == PartType || partMap || (dev.Type == "dm" && strings.HasPrefix(filepath.Base(dev.PkName), "dm-")) {
		var parent Device
		for _, p := range devices {
			if p.KName == dev.PkName && dev.PkName != "" {
				parent = p
				break
			}
		}
		if parent.Type != MultiPathType && parent.Type != "dm" {
			if partMap || (parent.KName == "" && (uuid == "" || dev.Type == "dm") &&
				(strings.HasPrefix(filepath.Base(dev.PkName), "dm-") || strings.HasPrefix(filepath.Base(dev.KName), "dm-"))) {
				return "", fmt.Errorf("cannot verify DM_UUID: missing multipath parent %q", dev.PkName)
			}
		} else {
			parentUUID, err := dmUUID(parent, sysBlockPath)
			if err != nil {
				return "", err
			}
			if parent.Type == MultiPathType && (!strings.HasPrefix(strings.ToLower(parentUUID), "mpath-") || len(parentUUID) == len("mpath-")) {
				return "", fmt.Errorf("invalid multipath DM_UUID for %s", parent.KName)
			}
			if dev.Type == PartType || partMap {
				if strings.HasPrefix(prefix, "part") && suffix != parentUUID {
					return "", fmt.Errorf("partition DM_UUID %q disagrees with parent DM_UUID %q", uuid, parentUUID)
				}
				uuid, dev.Type = parentUUID, PartType
			}
		}
	}
	prefix, wwid, ok := strings.Cut(uuid, "-")
	if !strings.EqualFold(prefix, "mpath") && dev.Type != MultiPathType {
		return "", nil
	}
	if !strings.EqualFold(prefix, "mpath") || !ok || wwid == "" || strings.TrimSpace(wwid) != wwid {
		return "", fmt.Errorf("missing multipath WWID in DM_UUID %q", uuid)
	}
	if dev.Type == PartType && dev.PartUUID == "" {
		return "", fmt.Errorf("missing PartUUID on multipath WWID %s", wwid)
	}
	return wwid, nil
}
