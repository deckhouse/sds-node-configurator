/*
Copyright 2025 Flant JSC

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

package utils_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func TestLLVLocationMismatch(t *testing.T) {
	lvg := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{
		ActualVGNameOnTheNode: "vg",
		Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node"},
	}}

	for _, tc := range []struct {
		name     string
		status   *v1alpha1.LVMLogicalVolumeStatus
		deleting bool
		want     bool
	}{
		{name: "no status", deleting: true},
		{name: "a status without the location", status: &v1alpha1.LVMLogicalVolumeStatus{}, deleting: true},
		{name: "its own location", status: &v1alpha1.LVMLogicalVolumeStatus{NodeName: "node", ActualVGNameOnTheNode: "vg"}, deleting: true},
		{name: "another node", status: &v1alpha1.LVMLogicalVolumeStatus{NodeName: "other", ActualVGNameOnTheNode: "vg"}, want: true},
		{name: "another node, deleting", status: &v1alpha1.LVMLogicalVolumeStatus{NodeName: "other", ActualVGNameOnTheNode: "vg"}, deleting: true, want: true},
		{name: "a renamed Volume Group", status: &v1alpha1.LVMLogicalVolumeStatus{NodeName: "node", ActualVGNameOnTheNode: "old"}},
		{name: "another Volume Group, deleting", status: &v1alpha1.LVMLogicalVolumeStatus{NodeName: "node", ActualVGNameOnTheNode: "old"}, deleting: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			llv := &v1alpha1.LVMLogicalVolume{Status: tc.status}
			if tc.deleting {
				now := metav1.Now()
				llv.DeletionTimestamp = &now
			}
			assert.Equal(t, tc.want, utils.LLVLocationMismatch(llv, lvg) != "")
		})
	}
}
