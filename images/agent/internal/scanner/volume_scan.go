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

package scanner

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"time"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

type volumeScan struct {
	generation  uint64
	vgs         []internal.VGData
	lvs         []internal.LVData
	pvs         []internal.PVData
	diagnostics []bytes.Buffer
	reportLog   []string
	changes     *utils.LVMChangeSnapshot
	busy        map[string]bool
}

func (r *VolumeReporter) newScan(vgs []internal.VGData, lvs []internal.LVData) volumeScan {
	changes, busy := utils.SnapshotLVMChanges()
	r.generation++
	return volumeScan{generation: r.generation, vgs: vgs, lvs: lvs, changes: changes, busy: busy}
}

// Only the scanner sends. If the worker is waiting on the API, replace the
// queued scan instead of holding up discovery or retaining a backlog.
func (r *VolumeReporter) submit(scan volumeScan) {
	select {
	case <-r.scans:
	default:
	}
	r.scans <- scan
}

func (r *VolumeReporter) run(ctx context.Context, log logger.Logger, timeout time.Duration) {
	// Failed fills send nothing. A one-shot timer covers those as well as a
	// stream of successful commands with diagnostics we cannot attribute.
	stale := r.clock.NewTimer(time.Hour)
	defer stale.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-stale.C():
			log.Warn("no completed check for unreferenced logical volumes for an hour; metrics may be stale")
		case scan := <-r.scans:
			if ctx.Err() != nil {
				return
			}
			if scan.generation <= r.processed {
				continue
			}
			reliable := scan.checkDiagnostics()
			if !reliable {
				// No new candidates or evidence of removal. The informer can
				// still resolve a previously reported volume by its owner.
				scan.vgs, scan.lvs = nil, nil
				for id := range r.previous {
					scan.busy[id.vg] = true
				}
			}
			checkCtx, cancel := context.WithTimeout(ctx, timeout)
			err := r.observeScan(checkCtx, scan)
			cancel()
			if reliable && err == nil {
				stale.Reset(time.Hour)
			}
			if err != nil && ctx.Err() == nil {
				log.Warn("unable to check for logical volumes without a resource", logger.Err(err))
			}
		}
	}
}

var diagnosticVG = regexp.MustCompile(`(?i)\b(?:VG|volume group)\s+["']?([a-z0-9_+.-]+)["']?(?:\s|:|$)`)
var diagnosticLV = regexp.MustCompile(`(?i)\b(?:LV|logical volume|thin pool)\s+["']?(?:/dev/)?([a-z0-9_+.-]+)/[a-z0-9_+.-]+`)

func (s *volumeScan) checkDiagnostics() bool {
	// LVM's JSON log includes routine scan messages. Only a duplicate
	// or missing PV can defer reporting, and only for its own VG.
	for _, line := range s.reportLog {
		uuid, vg := utils.ReportPV(line)
		if uuid == "" {
			continue
		}
		if vg != "" {
			s.busy[vg] = true
		}
		for _, pv := range s.pvs {
			if pv.PVUuid == uuid && pv.VGName != "" {
				s.busy[pv.VGName] = true
			}
		}
	}
	// An unattributed line on real stderr still invalidates the scan.
	for _, stderr := range s.diagnostics {
		if stderr.Len() == 0 {
			continue
		}
		filtered := utils.ObjectDiagnostics("volume scan", stderr)
		for line := range strings.SplitSeq(filtered.String(), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			found := false
			names := diagnosticVG.FindAllStringSubmatch(line, -1)
			names = append(names, diagnosticLV.FindAllStringSubmatch(line, -1)...)
			for _, match := range names {
				for _, vg := range s.vgs {
					if vg.VGName == match[1] {
						s.busy[vg.VGName] = true
						found = true
					}
				}
			}
			for _, field := range strings.Fields(line) {
				device := strings.Trim(field, `"'.,:`)
				if !strings.HasPrefix(device, "/dev/") {
					continue
				}
				for _, pv := range s.pvs {
					if pv.PVName == device && pv.VGName != "" {
						s.busy[pv.VGName] = true
						found = true
					}
				}
			}
			if !found {
				return false
			}
		}
	}
	return true
}
