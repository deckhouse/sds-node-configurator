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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/cache"
)

type commandLogEntry struct {
	Type    string `json:"log_type"`
	Message string `json:"log_message"`
}

func commandLog(out []byte) []commandLogEntry {
	var report struct {
		Log []commandLogEntry `json:"log"`
	}
	if !bytes.Contains(out, []byte(`"log"`)) || json.Unmarshal(reportJSON(out), &report) != nil {
		return nil
	}
	return report.Log
}

type reportLogKey struct{}

// WithReportLog subscribes to JSON diagnostics of a listing. The callback
// runs synchronously in the caller, never in the detached process waiter.
// The returned stderr remains separate: discovery uses it for VG health.
func WithReportLog(ctx context.Context, receive func(string)) context.Context {
	return context.WithValue(ctx, reportLogKey{}, receive)
}

type reportLogger struct {
	mu   sync.Mutex
	seen *cache.LRUExpireCache
}

func (l *reportLogger) first(line string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen == nil {
		l.seen = cache.NewLRUExpireCache(1024)
	}
	if _, ok := l.seen.Get(line); ok {
		return false
	}
	l.seen.Add(line, true, time.Hour)
	return true
}

func (c commands) reportLog(ctx context.Context, tool string, entries []commandLogEntry, err error) error {
	receive, _ := ctx.Value(reportLogKey{}).(func(string))
	var detail []string
	for _, entry := range entries {
		if entry.Type != "warn" && entry.Type != "error" {
			continue
		}
		for raw := range strings.Lines(entry.Message) {
			line := strings.TrimSpace(raw)
			if line == "" || reRegexVersionMismatch.MatchString(line) || reLeakedFileDescriptor.MatchString(line) {
				continue
			}
			if receive != nil {
				receive(line)
			}
			if err != nil {
				detail = append(detail, line)
			} else if c.warnings == nil || c.warnings.first(line) {
				log.Printf("LVM %s %s: %s", tool, entry.Type, line)
			}
		}
	}
	if len(detail) != 0 {
		return fmt.Errorf("%w; LVM log: %s", err, strings.Join(detail, "\n"))
	}
	return err
}

var (
	unusedPV    = regexp.MustCompile(`^WARNING: Not using device .+ for PV ([A-Za-z0-9-]+)\.$`)
	preferredPV = regexp.MustCompile(`^WARNING: PV ([A-Za-z0-9-]+) prefers device .+ because .+\.$`)
)

// ReportPV identifies duplicate or missing PVs. The path in a warning
// may be the unused path or the last known path of a missing disk.
func ReportPV(line string) (uuid, vg string) {
	if m := missingPVWarning.FindStringSubmatch(line); m != nil {
		return m[2], m[1]
	}
	for _, re := range []*regexp.Regexp{unusedPV, preferredPV, missingDeviceWarning} {
		if m := re.FindStringSubmatch(line); m != nil {
			return m[1], ""
		}
	}
	return "", ""
}
