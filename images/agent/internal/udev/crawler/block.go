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

package crawler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

type Device struct {
	KObj string
	Env  map[string]string
	Err  error
}

// The block class lists disks and partitions independently of whether
// their attributes can be read. Only a failed listing invalidates the set.
func BlockDevices(ctx context.Context, classPath string) ([]Device, error) {
	entries, err := os.ReadDir(classPath)
	if err != nil {
		return nil, err
	}
	devices := make([]Device, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path := filepath.Join(classPath, entry.Name())
		// GENHD_FL_HIDDEN paths (e.g. native NVMe multipath) have no
		// device number. Missing MAJOR alone does not establish that.
		hidden, err := readHidden(filepath.Join(path, "hidden"))
		if err != nil {
			devices = append(devices, Device{KObj: path, Err: err})
			continue
		}
		if hidden {
			continue
		}
		env, err := readUevent(filepath.Join(path, "uevent"))
		if errors.Is(err, os.ErrNotExist) {
			if _, statErr := os.Lstat(path); errors.Is(statErr, os.ErrNotExist) {
				continue
			}
		}
		devices = append(devices, Device{KObj: path, Env: env, Err: err})
	}
	return devices, ctx.Err()
}

func readHidden(path string) (bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	switch strings.TrimSpace(string(data)) {
	case "0":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("invalid hidden flag in %s", path)
	}
}

func readUevent(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	env := make(map[string]string)
	for line := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("malformed uevent in %s", path)
		}
		env[key] = value
	}
	return env, nil
}
