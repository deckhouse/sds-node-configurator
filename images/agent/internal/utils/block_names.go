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

import "strings"

// SysfsBlockName maps a DEVNAME or /dev path to one sysfs component:
// /dev/etherd/e0.0 appears as etherd!e0.0 in the block class.
func SysfsBlockName(devName string) string {
	return strings.ReplaceAll(strings.TrimPrefix(devName, "/dev/"), "/", "!")
}

// BlockNameFromSysfs returns the relative DEVNAME of a block class entry.
func BlockNameFromSysfs(name string) string {
	return strings.ReplaceAll(name, "!", "/")
}
