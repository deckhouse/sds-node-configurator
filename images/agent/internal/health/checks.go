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

package health

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/healthz"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal/config"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

// FiguresMaxAge is the age, counted from the start of the LVM scan they come
// from, past which the published thin pool figures keep the agent from being
// ready: ten periods of the scan of a quiet node. It does not depend on the
// deadline of LVM commands.
const FiguresMaxAge = 10 * config.DefaultRescanInterval

// Readiness observes process-local completion records, never the health of an
// individual pool: an unreadable pool is reported by that pool's status.
type Readiness struct {
	Clock            clock.PassiveClock
	FirstDiscovery   func() time.Time
	CompletedFigures func() thinpoolusage.Pass
	OutstandingScans func() map[string]time.Time
	CommandDeadline  time.Duration
	Log              func(string)
	changes          reasonLog
}

func (r *Readiness) Check(_ *http.Request) error {
	now := r.Clock.Now()
	reason := "ready"
	first := r.FirstDiscovery()
	pass := r.CompletedFigures()
	switch {
	case first.IsZero():
		reason = "initial discovery and its post-discovery hooks have not completed"
	case !pass.Started.After(first):
		reason = "no published figures pass started after initial discovery completed"
	case pass.Ended.IsZero() || now.Sub(pass.Started) > FiguresMaxAge:
		reason = fmt.Sprintf("published thin pool figures are older than %s, counted from the start of the LVM scan they come from", ageText(FiguresMaxAge))
	default:
		// Scan keys are the three whole-node commands; volume commands belong only
		// to the liveness exception, even when their waiting deadline has passed.
		scans := r.OutstandingScans()
		for _, key := range []string{"pvs", "vgs", "lvs"} {
			if started, ok := scans[key]; ok && now.Sub(started) > 10*r.CommandDeadline {
				reason = fmt.Sprintf("LVM scan %s has been unfinished for more than %s", key, 10*r.CommandDeadline)
				break
			}
		}
	}
	r.changes.changed(now, reason, r.Log)
	if reason != "ready" {
		return fmt.Errorf("%s", reason)
	}
	return nil
}

// Liveness preserves the inner check except while an LVM command is unfinished.
// Killing the container then can strand the process in uninterruptible I/O.
// The inner check is still asked, so that the suppression is logged only when
// a restart is actually suppressed.
func Liveness(c clock.PassiveClock, outstanding func() map[string]time.Time, inner healthz.Checker, log func(string)) healthz.Checker {
	var messages reasonLog
	return func(req *http.Request) error {
		err := inner(req)
		if len(outstanding()) != 0 {
			if err != nil {
				messages.periodic(c.Now(), "liveness restart suppressed while an LVM command is unfinished", log)
			}
			return nil
		}
		return err
	}
}

// maxSuppressedReasons bounds the readiness reasons kept between two log lines.
const maxSuppressedReasons = 8

type reasonLog struct {
	mu     sync.Mutex
	last   time.Time
	reason string // the reason last observed, logged or not
	// suppressed holds the changes observed but not logged since the last line.
	suppressed []string
}

// changed logs a change of the readiness reason at most once a minute. A change
// that comes within the minute is kept and named in the next line, so that a
// reason which came and went is not lost.
func (l *reasonLog) changed(now time.Time, reason string, log func(string)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	throttled := !l.last.IsZero() && now.Sub(l.last) < time.Minute
	if reason != l.reason {
		l.reason = reason
		if throttled {
			if len(l.suppressed) < maxSuppressedReasons {
				l.suppressed = append(l.suppressed, reason)
			}
			return
		}
	} else if len(l.suppressed) == 0 || throttled {
		return
	}
	msg := "agent readiness condition: " + reason
	if n := len(l.suppressed); n > 0 && l.suppressed[n-1] == reason {
		l.suppressed = l.suppressed[:n-1]
	}
	if len(l.suppressed) > 0 {
		msg += " (within the last minute it also was: " + strings.Join(l.suppressed, "; ") + ")"
	}
	log(msg)
	l.last, l.suppressed = now, nil
}

func (l *reasonLog) periodic(now time.Time, reason string, log func(string)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.last.IsZero() && now.Sub(l.last) < time.Minute {
		return
	}
	log(reason)
	l.last = now
}

// ageText names a whole number of minutes or seconds.
func ageText(d time.Duration) string {
	if d%time.Minute == 0 {
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
	return fmt.Sprintf("%d seconds", d/time.Second)
}
