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
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// LVM propagates partial health up the dependency tree. Check the component
// rows as well: RAID legs point to their parent, while cache and VDO refer to
// backing pools. A thin volume using the pool is not a dependency of the pool.
func setPartialPoolHealth(candidate *internal.LVMVolumeGroupCandidate, lvs []internal.LVData) {
	group := make(map[string]internal.LVData)
	children := make(map[string][]string)
	for _, lv := range lvs {
		if lv.VGName != candidate.ActualVGNameOnTheNode || lv.VGUuid != candidate.VGUUID {
			continue
		}
		name := strings.Trim(lv.LVName, "[]")
		if _, duplicate := group[name]; duplicate {
			group[name] = internal.LVData{}
			continue
		}
		group[name] = lv
		if parent := strings.Trim(lv.ParentLV, "[]"); parent != "" {
			children[parent] = append(children[parent], name)
		}
	}
	for _, names := range children {
		slices.Sort(names)
	}

	for i := range candidate.StatusThinPools {
		tp := &candidate.StatusThinPools[i]
		if !utils.OnlyMissingDiskWarnings(candidate.ActualVGNameOnTheNode, tp.Message) {
			tp.Ready = false
			continue
		}
		tp.Message = partialPoolIssue(tp.LV.LVName, group, children)
		tp.Ready = tp.Message == ""
	}
}

func partialPoolIssue(pool string, group map[string]internal.LVData, children map[string][]string) string {
	const (
		unknown = "Cannot verify all components of the thin pool in this partial Volume Group."
		missing = "The thin pool depends on a missing Physical Volume. Restore access to the disk."
	)
	// A map entry is false during the visit and true once every dependency
	// has been checked. The same edge may be reported in both directions.
	visited := make(map[string]bool)
	var visit func(string, bool) string
	visit = func(name string, backingPool bool) string {
		if done, seen := visited[name]; seen {
			if !done {
				return unknown
			}
			return ""
		}
		visited[name] = false
		lv := group[name]
		if len(lv.LVAttr) != 10 || !utils.IsVGPartial(lv.VGAttr) {
			return unknown
		}
		if lv.LVAttr[8] == 'p' {
			return missing
		}
		// A used cache pool has no device of its own. The same can be true
		// for a VDO pool. Only the pool_lv edge grants this exception: the
		// cache consumer and cache data can also have type C.
		cachePool := backingPool && lv.LVAttr[0] == 'C' && lv.LVAttr[6] == 'C'
		vdoPool := backingPool && lv.LVAttr[0] == 'd'
		implicit := lv.LVAttr[4] == '-' && (cachePool || vdoPool || (name == pool && lv.DataPercent != ""))
		if lv.LVAttr[8] != '-' || (!utils.IsLVActive(lv.LVAttr) && !implicit) {
			return unknown
		}
		if !backingPool && lv.LVAttr[0] == 'C' && lv.LVAttr[6] == 'C' && (lv.PoolName == "" || lv.Origin == "") {
			return unknown
		}
		if lv.LVAttr[0] == 'v' && lv.PoolName == "" {
			return unknown
		}
		if (name == pool && !isThinPool(lv)) || (vdoPool && lv.DataLV == "") {
			return unknown
		}
		if (name == pool || cachePool) && (lv.DataLV == "" || lv.MetadataLv == "" ||
			strings.Trim(lv.DataLV, "[]") == strings.Trim(lv.MetadataLv, "[]")) {
			return unknown
		}
		if lv.MetadataPercent != "" {
			used, err := strconv.ParseFloat(lv.MetadataPercent, 64)
			if err != nil || used < 0 || used >= 100 || math.IsNaN(used) {
				return unknown
			}
		}
		if lv.PoolName != "" {
			if issue := visit(strings.Trim(lv.PoolName, "[]"), true); issue != "" {
				return issue
			}
		}
		for _, dep := range []string{lv.DataLV, lv.MetadataLv, lv.Origin, lv.MirrorLog} {
			if dep != "" {
				if issue := visit(strings.Trim(dep, "[]"), false); issue != "" {
					return issue
				}
			}
		}
		for _, child := range children[name] {
			if issue := visit(child, false); issue != "" {
				return issue
			}
		}
		visited[name] = true
		return ""
	}
	return visit(pool, false)
}
