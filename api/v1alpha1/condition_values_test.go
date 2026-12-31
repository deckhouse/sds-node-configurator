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

package v1alpha1_test

import (
	"testing"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

// Consumers also read conditions as strings without importing this Go module.
// Keep the published spellings independent of the constants under test.
func TestPublishedConditionValues(t *testing.T) {
	for _, tt := range []struct {
		name string
		got  string
		want string
	}{
		{"snapshot volume condition", v1alpha1.LVMLogicalVolumeSnapshotConditionVolumePresent, "VolumePresent"},
		{"volume present reason", v1alpha1.ReasonVolumePresent, "Present"},
		{"volume absent reason", v1alpha1.ReasonVolumeNotFound, "NotFound"},
		{"volume group absent reason", v1alpha1.ReasonVolumeGroupNotFound, "VolumeGroupNotFound"},
		{"volume group partial reason", v1alpha1.ReasonVolumeGroupPartial, "VolumeGroupPartial"},
		{"agent readiness condition", v1alpha1.LVMVolumeGroupConditionAgentReady, "AgentReady"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("published value = %q, want %q", tt.got, tt.want)
			}
		})
	}
	t.Log("checked 6 published condition values")
}
