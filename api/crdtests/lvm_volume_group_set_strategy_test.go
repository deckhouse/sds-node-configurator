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

package crdtests

import (
	"context"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

func TestPerBlockDeviceAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, strategy string
		files          bool
		prefix         int
		wantErr        string
	}{
		{name: "devices", strategy: "PerBlockDevice", prefix: 118},
		{name: "nodes-empty-selector", strategy: "PerNode", prefix: 127},
		{name: "unsupported", strategy: "PerDevice", prefix: 4, wantErr: "Unsupported value"},
		{name: "devices-files", strategy: "PerBlockDevice", files: true, prefix: 4, wantErr: "fileDevices are forbidden"},
		{name: "nodes-files", strategy: "PerNode", files: true, prefix: 127},
		{name: "devices-long", strategy: "PerBlockDevice", prefix: 119, wantErr: "at most 118"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := &v1alpha1.LVMVolumeGroupSet{ObjectMeta: metav1.ObjectMeta{Name: tc.name}, Spec: v1alpha1.LVMVolumeGroupSetSpec{
				Strategy: tc.strategy, NodeSelector: &metav1.LabelSelector{}, LVGTemplate: v1alpha1.LVMVolumeGroupTemplate{
					Type: "Local", ActualVGNameOnTheNode: strings.Repeat("v", tc.prefix), BlockDeviceSelector: &metav1.LabelSelector{},
				},
			}}
			if tc.files {
				set.Spec.LVGTemplate.FileDevices = []v1alpha1.LVMVolumeGroupFileDeviceSpec{{Name: "file", Directory: "/data", Size: resource.MustParse("1Gi")}}
			}
			expectCreate(t, set, tc.wantErr)
			if tc.wantErr == "" && !tc.files && tc.prefix <= 118 {
				set.Spec.Strategy = "PerNode"
				err := k8sClient.Update(context.Background(), set)
				if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "strategy field is immutable") {
					t.Fatalf("expected the strategy change to be rejected, got: %v", err)
				}
			}
		})
	}
}
