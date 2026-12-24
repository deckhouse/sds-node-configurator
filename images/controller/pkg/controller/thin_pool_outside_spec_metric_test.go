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
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

func outsideSpecLVG(name string, specPools, statusPools []string) *v1alpha1.LVMVolumeGroup {
	lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: name}}
	lvg.Spec.Local.NodeName = "node-of-" + name
	for _, pool := range specPools {
		lvg.Spec.ThinPools = append(lvg.Spec.ThinPools, v1alpha1.LVMVolumeGroupThinPoolSpec{Name: pool})
	}
	for _, pool := range statusPools {
		lvg.Status.ThinPools = append(lvg.Status.ThinPools, v1alpha1.LVMVolumeGroupThinPoolStatus{Name: pool})
	}
	return lvg
}

func outsideSpecLLV(name, lvg, pool string) *v1alpha1.LVMLogicalVolume {
	llv := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: name}}
	llv.Spec.LVMVolumeGroupName = lvg
	if pool != "" {
		llv.Spec.Thin = &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: pool}
	}
	return llv
}

func outsideSpecSnapshot(name, source string) *v1alpha1.LVMLogicalVolumeSnapshot {
	return &v1alpha1.LVMLogicalVolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.LVMLogicalVolumeSnapshotSpec{LVMLogicalVolumeName: source},
	}
}

func TestThinPoolOutsideSpecSource(t *testing.T) {
	elected := make(chan struct{})
	close(elected)

	deleted := outsideSpecLVG("vg-a", nil, []string{"tp"})
	deleted.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
	deleted.Finalizers = []string{"e2e.example.com/hold"}

	volume := monitoring.ThinPoolOutsideSpecVolume{LVG: "vg-a", Node: "node-of-vg-a", ThinPool: "tp", Resource: "lvmlogicalvolume", Volume: "llv"}
	snapshot := volume
	snapshot.Resource, snapshot.Volume = "lvmlogicalvolumesnapshot", "snap"

	for _, tc := range []struct {
		name    string
		objects []client.Object
		want    []monitoring.ThinPoolOutsideSpecVolume
	}{
		{
			name:    "a pool dropped from the spec with a volume and its snapshot",
			objects: []client.Object{outsideSpecLVG("vg-a", []string{"kept"}, []string{"kept", "tp"}), outsideSpecLLV("llv", "vg-a", "tp"), outsideSpecSnapshot("snap", "llv")},
			want:    []monitoring.ThinPoolOutsideSpecVolume{volume, snapshot},
		},
		{
			name:    "a pool in the spec",
			objects: []client.Object{outsideSpecLVG("vg-a", []string{"tp"}, []string{"tp"}), outsideSpecLLV("llv", "vg-a", "tp"), outsideSpecSnapshot("snap", "llv")},
		},
		{
			name:    "a pool outside the spec without volumes",
			objects: []client.Object{outsideSpecLVG("vg-a", nil, []string{"tp"})},
		},
		{
			name: "the same pool name in another group and a thick volume",
			objects: []client.Object{
				outsideSpecLVG("vg-a", nil, []string{"tp"}), outsideSpecLVG("vg-b", []string{"tp"}, []string{"tp"}),
				outsideSpecLLV("llv", "vg-b", "tp"), outsideSpecLLV("thick", "vg-a", ""),
			},
		},
		{
			name:    "a pool that is not on the node",
			objects: []client.Object{outsideSpecLVG("vg-a", nil, nil), outsideSpecLLV("llv", "vg-a", "tp")},
		},
		{
			name:    "a group being deleted",
			objects: []client.Object{deleted, outsideSpecLLV("llv", "vg-a", "tp")},
		},
		{
			name:    "a snapshot whose source is gone",
			objects: []client.Object{outsideSpecLVG("vg-a", nil, []string{"tp"}), outsideSpecSnapshot("snap", "llv")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := fake.NewClientBuilder().WithScheme(lvgReadinessScheme(t)).WithObjects(tc.objects...).Build()
			assert.ElementsMatch(t, tc.want, thinPoolOutsideSpecSource(cl, elected, logger.NewNop())())
		})
	}
}

func TestThinPoolOutsideSpecSourceReportsNothingUntilElected(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(lvgReadinessScheme(t)).
		WithObjects(outsideSpecLVG("vg-a", nil, []string{"tp"}), outsideSpecLLV("llv", "vg-a", "tp")).
		Build()
	elected := make(chan struct{})
	source := thinPoolOutsideSpecSource(cl, elected, logger.NewNop())

	assert.Empty(t, source())
	close(elected)
	assert.Len(t, source(), 1)
}

func TestThinPoolOutsideSpecSourceListsVolumesOnlyWhenNeeded(t *testing.T) {
	elected := make(chan struct{})
	close(elected)
	cl := fake.NewClientBuilder().WithScheme(lvgReadinessScheme(t)).
		WithObjects(outsideSpecLVG("vg-a", []string{"tp"}, []string{"tp"})).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*v1alpha1.LVMVolumeGroupList); !ok {
					t.Errorf("unexpected list of %T", list)
				}
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()

	assert.Empty(t, thinPoolOutsideSpecSource(cl, elected, logger.NewNop())())
}

func TestThinPoolOutsideSpecSourceKeepsVolumesWhenSnapshotsCannotBeListed(t *testing.T) {
	elected := make(chan struct{})
	close(elected)
	cl := fake.NewClientBuilder().WithScheme(lvgReadinessScheme(t)).
		WithObjects(outsideSpecLVG("vg-a", nil, []string{"tp"}), outsideSpecLLV("llv", "vg-a", "tp")).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*v1alpha1.LVMLogicalVolumeSnapshotList); ok {
					return errors.New("boom")
				}
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()

	assert.Len(t, thinPoolOutsideSpecSource(cl, elected, logger.NewNop())(), 1)
}
