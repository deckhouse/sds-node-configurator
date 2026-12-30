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

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/internal"
)

func TestBlockDeviceGrowthWakesGroupWithoutLabelChange(t *testing.T) {
	cl := NewFakeClient()
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "pending"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			BlockDeviceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"disk": "data"}},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{Conditions: []metav1.Condition{{
			Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionFalse, Reason: internal.ReasonValidationFailed,
		}}},
	}
	require.NoError(t, cl.Create(t.Context(), lvg))
	bd := &v1alpha1.BlockDevice{
		ObjectMeta: metav1.ObjectMeta{Name: "disk", Labels: map[string]string{"disk": "data"}},
		Status:     v1alpha1.BlockDeviceStatus{Size: resource.MustParse("10Gi")},
	}
	next := bd.DeepCopy()
	require.False(t, blockDeviceSelectionChanged(bd, next))
	next.Status.Size = resource.MustParse("30Gi")
	require.True(t, blockDeviceSelectionChanged(bd, next))
	retry, err := reconcileBlockDeviceLabels(t.Context(), cl, logger.NewNop(), next)
	require.NoError(t, err)
	require.False(t, retry)
	require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(lvg), lvg))
	require.Equal(t, "true", lvg.Labels[LVGUpdateTriggerLabel])
}

func TestBlockDeviceWakesUncreatedInvalidGroupWithoutPolling(t *testing.T) {
	cl := NewFakeClient()
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "pending"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			BlockDeviceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"disk": "data"}},
		},
		Status: v1alpha1.LVMVolumeGroupStatus{Conditions: []metav1.Condition{{
			Type: internal.TypeVGConfigurationApplied, Status: metav1.ConditionFalse, Reason: internal.ReasonValidationFailed,
		}}},
	}
	require.NoError(t, cl.Create(t.Context(), lvg))
	bd := &v1alpha1.BlockDevice{ObjectMeta: metav1.ObjectMeta{Name: "bd"}}
	for _, matches := range []bool{false, true} {
		if matches {
			bd.Labels = map[string]string{"disk": "data"}
		}
		retry, err := reconcileBlockDeviceLabels(t.Context(), cl, logger.NewNop(), bd)
		require.NoError(t, err)
		assert.False(t, retry)
		require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(lvg), lvg))
		_, triggered := lvg.Labels[LVGUpdateTriggerLabel]
		assert.Equal(t, matches, triggered)
	}
}

func TestRunBlockDeviceLabelsWatcher(t *testing.T) {
	ctx := context.Background()
	cl := NewFakeClient()
	log := logger.NewNop()

	t.Run("ReconcileBlockDeviceLabels_matches_selector_and_in_status_not_label_lvg", func(t *testing.T) {
		const (
			labelKey   = "test-key"
			labelValue = "test-value"

			bdName = "test-bd"
		)
		bd := &v1alpha1.BlockDevice{
			ObjectMeta: metav1.ObjectMeta{
				Name: bdName,
				Labels: map[string]string{
					labelKey: labelValue,
				},
			},
		}

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: "first-lvg",
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{
				BlockDeviceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelKey: labelValue,
					},
				},
			},
			Status: v1alpha1.LVMVolumeGroupStatus{
				Nodes: []v1alpha1.LVMVolumeGroupNode{
					{
						Devices: []v1alpha1.LVMVolumeGroupDevice{
							{
								BlockDevice: bdName,
							},
						},
					},
				},
			},
		}

		err := cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		defer func() {
			err = cl.Delete(ctx, lvg)
			if err != nil {
				t.Error(err)
			}
		}()

		shouldRetry, err := reconcileBlockDeviceLabels(ctx, cl, log, bd)
		if assert.NoError(t, err) {
			assert.False(t, shouldRetry)

			newLvg := &v1alpha1.LVMVolumeGroup{}
			err = cl.Get(ctx, client.ObjectKey{
				Name: "first-lvg",
			}, newLvg)
			if err != nil {
				t.Error(err)
			}

			_, ok := newLvg.Labels[LVGUpdateTriggerLabel]
			assert.False(t, ok)
		}
	})

	t.Run("ReconcileBlockDeviceLabels_lvg_empty_status_not_label_lvg", func(t *testing.T) {
		const (
			labelKey   = "test-key"
			labelValue = "test-value"

			bdName = "test-bd"
		)
		bd := &v1alpha1.BlockDevice{
			ObjectMeta: metav1.ObjectMeta{
				Name: bdName,
				Labels: map[string]string{
					labelKey: labelValue,
				},
			},
		}

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: "first-lvg",
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{
				BlockDeviceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelKey: labelValue,
					},
				},
			},
		}

		err := cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		defer func() {
			err = cl.Delete(ctx, lvg)
			if err != nil {
				t.Error(err)
			}
		}()

		shouldRetry, err := reconcileBlockDeviceLabels(ctx, cl, log, bd)
		if assert.NoError(t, err) {
			assert.True(t, shouldRetry)
			newLvg := &v1alpha1.LVMVolumeGroup{}
			err = cl.Get(ctx, client.ObjectKey{
				Name: "first-lvg",
			}, newLvg)
			if err != nil {
				t.Error(err)
			}

			_, ok := newLvg.Labels[LVGUpdateTriggerLabel]
			assert.False(t, ok)
		}
	})

	t.Run("ReconcileBlockDeviceLabels_matches_selector_and_in_status_condition_false_label_lvg", func(t *testing.T) {
		const (
			labelKey   = "test-key"
			labelValue = "test-value"

			bdName = "test-bd"
		)
		bd := &v1alpha1.BlockDevice{
			ObjectMeta: metav1.ObjectMeta{
				Name: bdName,
				Labels: map[string]string{
					labelKey: labelValue,
				},
			},
		}

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: "first-lvg",
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{
				BlockDeviceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelKey: labelValue,
					},
				},
			},
			Status: v1alpha1.LVMVolumeGroupStatus{
				Nodes: []v1alpha1.LVMVolumeGroupNode{
					{
						Devices: []v1alpha1.LVMVolumeGroupDevice{
							{
								BlockDevice: bdName,
							},
						},
					},
				},
				Conditions: []metav1.Condition{
					{
						Type:   internal.TypeVGConfigurationApplied,
						Status: metav1.ConditionFalse,
					},
				},
			},
		}

		err := cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		defer func() {
			err = cl.Delete(ctx, lvg)
			if err != nil {
				t.Error(err)
			}
		}()

		shouldRetry, err := reconcileBlockDeviceLabels(ctx, cl, log, bd)
		if assert.NoError(t, err) {
			assert.False(t, shouldRetry)
			newLvg := &v1alpha1.LVMVolumeGroup{}
			err = cl.Get(ctx, client.ObjectKey{
				Name: "first-lvg",
			}, newLvg)
			if err != nil {
				t.Error(err)
			}

			_, ok := newLvg.Labels[LVGUpdateTriggerLabel]
			assert.True(t, ok)
		}
	})

	t.Run("ReconcileBlockDeviceLabels_does_not_match_selector_and_not_in_status_not_label_lvg", func(t *testing.T) {
		const (
			labelKey   = "test-key"
			labelValue = "test-value"

			bdName = "test-bd"
		)
		bd := &v1alpha1.BlockDevice{
			ObjectMeta: metav1.ObjectMeta{
				Name: bdName,
				Labels: map[string]string{
					"other": "value",
				},
			},
		}

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: "first-lvg",
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{
				BlockDeviceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelKey: labelValue,
					},
				},
			},
			Status: v1alpha1.LVMVolumeGroupStatus{
				Nodes: []v1alpha1.LVMVolumeGroupNode{
					{
						Devices: []v1alpha1.LVMVolumeGroupDevice{
							{
								BlockDevice: "other-bd",
							},
						},
					},
				},
			},
		}

		err := cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		defer func() {
			err = cl.Delete(ctx, lvg)
			if err != nil {
				t.Error(err)
			}
		}()

		shouldRetry, err := reconcileBlockDeviceLabels(ctx, cl, log, bd)
		if assert.NoError(t, err) {
			assert.False(t, shouldRetry)
			newLvg := &v1alpha1.LVMVolumeGroup{}
			err = cl.Get(ctx, client.ObjectKey{
				Name: "first-lvg",
			}, newLvg)
			if err != nil {
				t.Error(err)
			}

			_, ok := newLvg.Labels[LVGUpdateTriggerLabel]
			assert.False(t, ok)
		}
	})

	t.Run("ReconcileBlockDeviceLabels_matches_selector_but_not_in_status_label_lvg", func(t *testing.T) {
		const (
			labelKey   = "test-key"
			labelValue = "test-value"

			bdName = "test-bd"
		)
		bd := &v1alpha1.BlockDevice{
			ObjectMeta: metav1.ObjectMeta{
				Name: bdName,
				Labels: map[string]string{
					labelKey: labelValue,
				},
			},
		}

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: "first-lvg",
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{
				BlockDeviceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelKey: labelValue,
					},
				},
			},
			Status: v1alpha1.LVMVolumeGroupStatus{
				Nodes: []v1alpha1.LVMVolumeGroupNode{
					{
						Devices: []v1alpha1.LVMVolumeGroupDevice{
							{
								BlockDevice: "other-bd",
							},
						},
					},
				},
			},
		}

		err := cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		defer func() {
			err = cl.Delete(ctx, lvg)
			if err != nil {
				t.Error(err)
			}
		}()

		shouldRetry, err := reconcileBlockDeviceLabels(ctx, cl, log, bd)
		if assert.NoError(t, err) {
			assert.False(t, shouldRetry)
			newLvg := &v1alpha1.LVMVolumeGroup{}
			err = cl.Get(ctx, client.ObjectKey{
				Name: "first-lvg",
			}, newLvg)
			if err != nil {
				t.Error(err)
			}

			_, ok := newLvg.Labels[LVGUpdateTriggerLabel]
			assert.True(t, ok)
		}
	})

	t.Run("ReconcileBlockDeviceLabels_does_not_match_selector_but_in_status_label_lvg", func(t *testing.T) {
		const (
			labelKey   = "test-key"
			labelValue = "test-value"

			bdName = "test-bd"
		)
		bd := &v1alpha1.BlockDevice{
			ObjectMeta: metav1.ObjectMeta{
				Name: bdName,
				Labels: map[string]string{
					"other-key": "other-value",
				},
			},
		}

		lvg := &v1alpha1.LVMVolumeGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: "first-lvg",
			},
			Spec: v1alpha1.LVMVolumeGroupSpec{
				BlockDeviceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelKey: labelValue,
					},
				},
			},
			Status: v1alpha1.LVMVolumeGroupStatus{
				Nodes: []v1alpha1.LVMVolumeGroupNode{
					{
						Devices: []v1alpha1.LVMVolumeGroupDevice{
							{
								BlockDevice: bdName,
							},
						},
					},
				},
			},
		}

		err := cl.Create(ctx, lvg)
		if err != nil {
			t.Error(err)
		}

		defer func() {
			err = cl.Delete(ctx, lvg)
			if err != nil {
				t.Error(err)
			}
		}()

		shouldRetry, err := reconcileBlockDeviceLabels(ctx, cl, log, bd)
		if assert.NoError(t, err) {
			assert.False(t, shouldRetry)
			newLvg := &v1alpha1.LVMVolumeGroup{}
			err = cl.Get(ctx, client.ObjectKey{
				Name: "first-lvg",
			}, newLvg)
			if err != nil {
				t.Error(err)
			}

			_, ok := newLvg.Labels[LVGUpdateTriggerLabel]
			assert.True(t, ok)
		}
	})
}
