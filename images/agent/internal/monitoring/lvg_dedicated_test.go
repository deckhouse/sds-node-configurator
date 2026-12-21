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
package monitoring

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

func lvgWithAnnotations(name, vg string, annotations map[string]string) v1alpha1.LVMVolumeGroup {
	lvg := v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annotations}}
	lvg.Spec.ActualVGNameOnTheNode = vg
	lvg.Status.VGSize = resource.MustParse("10Gi")
	lvg.Status.VGFree = resource.MustParse("0")
	return lvg
}

func dedicatedAnnotation(value string) map[string]string {
	return map[string]string{v1alpha1.DedicatedVolumeGroupAnnotation: value}
}

func TestUpdateLVGStatusMetrics_PublishesDedicatedOnlyForAnnotatedGroups(t *testing.T) {
	lvgDedicated.Reset()
	m := GetMetrics(testNode)

	m.UpdateLVGStatusMetrics(map[string]v1alpha1.LVMVolumeGroup{
		"osd":   lvgWithAnnotations("osd", "vg-osd", dedicatedAnnotation("true")),
		"plain": lvgWithAnnotations("plain", "vg-plain", nil),
		"other": lvgWithAnnotations("other", "vg-other", dedicatedAnnotation("false")),
	})

	assert.Equal(t, 1, testutil.CollectAndCount(lvgDedicated))
	assert.Equal(t, 1.0, testutil.ToFloat64(lvgDedicated.WithLabelValues(testNode, "osd", "vg-osd")))
}

func TestUpdateLVGStatusMetrics_DropsDedicatedWhenAnnotationRemoved(t *testing.T) {
	lvgDedicated.Reset()
	m := GetMetrics(testNode)

	m.UpdateLVGStatusMetrics(map[string]v1alpha1.LVMVolumeGroup{
		"osd": lvgWithAnnotations("osd", "vg-osd", dedicatedAnnotation("true")),
	})
	assert.Equal(t, 1, testutil.CollectAndCount(lvgDedicated))

	m.UpdateLVGStatusMetrics(map[string]v1alpha1.LVMVolumeGroup{
		"osd": lvgWithAnnotations("osd", "vg-osd", nil),
	})
	assert.Equal(t, 0, testutil.CollectAndCount(lvgDedicated), "a group no longer annotated is alerted on again")
}

func TestUpdateLVGStatusMetrics_DropsDedicatedOfDeletedGroup(t *testing.T) {
	lvgDedicated.Reset()
	m := GetMetrics(testNode)

	m.UpdateLVGStatusMetrics(map[string]v1alpha1.LVMVolumeGroup{
		"osd": lvgWithAnnotations("osd", "vg-osd", dedicatedAnnotation("true")),
	})
	m.UpdateLVGStatusMetrics(map[string]v1alpha1.LVMVolumeGroup{})

	assert.Equal(t, 0, testutil.CollectAndCount(lvgDedicated))
}
