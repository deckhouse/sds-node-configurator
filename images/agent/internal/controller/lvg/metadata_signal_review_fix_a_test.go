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
	"fmt"
	"os/exec"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

func TestSignaledMetadataExtensionHasUnknownOutcome(t *testing.T) {
	for _, signal := range []string{"KILL", "TERM"} {
		t.Run(signal, func(t *testing.T) {
			err := exec.Command("sh", "-c", "kill -"+signal+" $$").Run()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, -1, exit.ExitCode(), "the real command must terminate by signal")
			state, ok := exit.Sys().(syscall.WaitStatus)
			require.True(t, ok)
			require.True(t, state.Signaled())
			expected := syscall.SIGKILL
			if signal == "TERM" {
				expected = syscall.SIGTERM
			}
			require.Equal(t, expected, state.Signal())
			commandErr := fmt.Errorf("unable to extend thin pool metadata: %w", err)
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			e, commands, pass, lvs := extensionFixture(t)
			refusalPool(pass, key)
			attempt(t, e, commands, lvs, key, commandErr, "128Mi")
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict, "a signal does not establish a refusal")
			require.Nil(t, failedAt(t, e))

			attempt(t, e, commands, lvs, key, exitError(t), "128Mi")
			first := failedAt(t, e)
			require.NotNil(t, first)
			attempt(t, e, commands, lvs, key, commandErr, "128Mi")
			require.Equal(t, first, failedAt(t, e), "an unknown outcome must keep an earlier refusal")
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable, verdict(t, e, pass, "pool").MetadataVerdict)

			attempt(t, e, commands, lvs, key, commandErr, "256Mi")
			require.Nil(t, failedAt(t, e), "readback at the target establishes success even after a signal")
			require.Equal(t, v1alpha1.ThinPoolMetadataVerdictNormal, verdict(t, e, pass, "pool").MetadataVerdict)
		})
	}
}
