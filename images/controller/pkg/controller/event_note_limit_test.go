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

package controller

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

// noteRecorder keeps the note of each Event as the client-go recorder builds
// it before sending: the format applied to the arguments.
type noteRecorder struct{ notes []string }

func (r *noteRecorder) Eventf(_, _ runtime.Object, _, _, _, note string, args ...any) {
	r.notes = append(r.notes, fmt.Sprintf(note, args...))
}

// The manager's recorder sends Events through events.k8s.io/v1, and the
// apiserver rejects a note over 1024 bytes; the fake recorders of the tests do
// not. Both recorders this controller builds over the manager's — the one of
// the condition watchers and the one of the missing node release — cut the
// note to the limit without splitting a rune and mark the cut, and leave a
// note that fits as it is, a % in it included.
func TestEventRecordersKeepTheNoteWithinTheAPILimit(t *testing.T) {
	// The cut for the ellipsis falls on the second byte of a two-byte rune.
	long := strings.Repeat("a", 1020) + strings.Repeat("\u0436", 100)
	exact := strings.Repeat("b", 1024)

	for _, recorder := range []struct {
		name string
		over func(conditions.EventRecorder) conditions.EventRecorder
	}{
		{"condition watchers", eventRecorderOver},
		{"missing node release", missingNodeReleaseRecorderOver},
	} {
		for _, tc := range []struct {
			name, note, want string
		}{
			{name: "a long note is cut on a rune boundary", note: long, want: long[:1020] + "..."},
			{name: "a note of exactly the limit is kept", note: exact, want: exact},
			{name: "a % in the note is not read as a verb", note: "node a-100% is not in the cluster", want: "node a-100% is not in the cluster"},
		} {
			t.Run(recorder.name+"/"+tc.name, func(t *testing.T) {
				rec := &noteRecorder{}
				recorder.over(rec).Eventf(&v1alpha1.LVMVolumeGroup{}, nil, corev1.EventTypeWarning, "NodeMissing", "ReleaseMissingNode", "%s", tc.note)
				require.Len(t, rec.notes, 1)
				got := rec.notes[0]
				assert.LessOrEqual(t, len(got), 1024, "the apiserver rejects a longer note")
				assert.True(t, utf8.ValidString(got), "the cut split a rune")
				assert.Equal(t, tc.want, got)
			})
		}
	}
}
