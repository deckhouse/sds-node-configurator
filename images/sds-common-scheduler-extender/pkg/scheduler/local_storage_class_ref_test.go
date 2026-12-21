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

package scheduler

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
)

func localStorageClass(name string, status map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": name}}}
	u.SetGroupVersionKind(localStorageClassGVK)
	if status != nil {
		u.Object["status"] = status
	}
	return u
}

func TestExtractLVGsFromSCRefersToTheLocalStorageClass(t *testing.T) {
	ctx := context.Background()
	cl := fake.NewClientBuilder().WithScheme(runtime.NewScheme()).WithObjects(
		localStorageClass("files", map[string]any{"lvmVolumeGroups": []any{
			map[string]any{"name": "lsc-3fa9c0d27e-0", "thin": map[string]any{"poolName": "data"}},
			map[string]any{"name": "lsc-3fa9c0d27e-1", "thin": map[string]any{"poolName": "data"}},
		}}),
		localStorageClass("fresh", nil),
	).Build()

	sc := func(params map[string]string) *storagev1.StorageClass {
		return &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "sc"}, Provisioner: consts.SdsLocalVolumeProvisioner, Parameters: params}
	}

	t.Run("the list comes from the class status", func(t *testing.T) {
		got, err := ExtractLVGsFromSC(ctx, cl, sc(map[string]string{consts.LocalStorageClassParamKey: "files"}))
		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, "lsc-3fa9c0d27e-1", got[1].Name)
		assert.Equal(t, "data", got[1].Thin.PoolName)
	})

	t.Run("the reference wins over a list in the parameters", func(t *testing.T) {
		got, err := ExtractLVGsFromSC(ctx, cl, sc(map[string]string{
			consts.LocalStorageClassParamKey: "files",
			consts.LVMVolumeGroupsParamKey:   "- name: other\n",
		}))
		require.NoError(t, err)
		assert.Len(t, got, 2)
		assert.NotEqual(t, "other", got[0].Name)
	})

	t.Run("a class with no Volume Groups yet places nothing", func(t *testing.T) {
		got, err := ExtractLVGsFromSC(ctx, cl, sc(map[string]string{consts.LocalStorageClassParamKey: "fresh"}))
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("a missing class is an error", func(t *testing.T) {
		_, err := ExtractLVGsFromSC(ctx, cl, sc(map[string]string{consts.LocalStorageClassParamKey: "gone"}))
		assert.Error(t, err)
	})

	t.Run("without a reference, the parameters as before", func(t *testing.T) {
		got, err := ExtractLVGsFromSC(ctx, cl, sc(map[string]string{consts.LVMVolumeGroupsParamKey: "- name: lvg-a\n  thin:\n    poolName: tp\n"}))
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "lvg-a", got[0].Name)
		assert.Equal(t, "tp", got[0].Thin.PoolName)
	})

	t.Run("by StorageClass", func(t *testing.T) {
		got, err := GetLVGsFromStorageClasses(ctx, cl, map[string]*storagev1.StorageClass{"sc": sc(map[string]string{consts.LocalStorageClassParamKey: "files"})})
		require.NoError(t, err)
		assert.Len(t, got["sc"], 2)
	})
}

// countingClient counts the reads of LocalStorageClasses that reach it.
type countingClient struct {
	client.Client
	lscGets int
}

func (c *countingClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == localStorageClassGVK {
		c.lscGets++
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func classRefFixture(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	sch := runtime.NewScheme()
	require.NoError(t, snc.AddToScheme(sch))
	require.NoError(t, corev1.AddToScheme(sch))
	return fake.NewClientBuilder().WithScheme(sch).WithObjects(append(objs,
		localStorageClass("files", map[string]any{"lvmVolumeGroups": []any{
			map[string]any{"name": "lvg-b", "thin": map[string]any{"poolName": "data"}},
		}}))...).Build()
}

func classRefSC() *storagev1.StorageClass {
	return &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "sc"}, Provisioner: consts.SdsLocalVolumeProvisioner,
		Parameters: map[string]string{consts.LocalStorageClassParamKey: "files"}}
}

func pvcOf(name, volume string) *corev1.PersistentVolumeClaim {
	scName := "sc"
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
		Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: &scName, VolumeName: volume}}
}

// The class's list names where new volumes go. A volume on a group that has
// since dropped out of it stays where it is, and its Pod has to be placed there.
func TestBoundPVCOfAClassKeepsToTheGroupOfItsVolume(t *testing.T) {
	ctx := context.Background()
	cl := classRefFixture(t, append(boundVolume("pvc-1111", "pvc-1111"), boundVolume("restored-pv", "pvc-old")...)...)
	scs := map[string]*storagev1.StorageClass{"sc": classRefSC()}
	got, err := LVGsForLocalPVCs(ctx, cl, map[string]*corev1.PersistentVolumeClaim{
		"bound": pvcOf("bound", "pvc-1111"),
		"new":   pvcOf("new", ""),
	}, scs)
	require.NoError(t, err)
	assert.Equal(t, "lvg-a", got["bound"][0].Name, "the group of its volume, not the class's list")
	assert.Equal(t, "data", got["bound"][0].Thin.PoolName)
	assert.Equal(t, "lvg-b", got["new"][0].Name)

	one, err := LVGsForLocalPVC(ctx, cl, pvcOf("bound", "pvc-1111"), classRefSC())
	require.NoError(t, err)
	assert.Equal(t, "lvg-a", one[0].Name)

	// A PV made by hand for an existing volume: the handle names the volume.
	one, err = LVGsForLocalPVC(ctx, cl, pvcOf("restored", "restored-pv"), classRefSC())
	require.NoError(t, err)
	assert.Equal(t, "lvg-a", one[0].Name)
}

// boundVolume is a PV of the local CSI driver with the handle llvName and the
// LVMLogicalVolume it names, on lvg-a.
func boundVolume(pvName, llvName string) []client.Object {
	return []client.Object{
		&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: pvName}, Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: consts.SdsLocalVolumeProvisioner, VolumeHandle: llvName}},
		}},
		&snc.LVMLogicalVolume{
			ObjectMeta: metav1.ObjectMeta{Name: llvName},
			Spec:       snc.LVMLogicalVolumeSpec{LVMVolumeGroupName: "lvg-a", Thin: &snc.LVMLogicalVolumeThinSpec{PoolName: "data"}},
		},
	}
}

// The bound PVCs of a Pod do not need the class at all: a class that cannot
// be read does not keep their Pod off the node its volumes are on.
func TestBoundPVCsDoNotNeedTheClass(t *testing.T) {
	ctx := context.Background()
	cl := classRefFixture(t, boundVolume("pvc-1111", "pvc-1111")...)
	sc := classRefSC()
	sc.Parameters[consts.LocalStorageClassParamKey] = "gone"

	got, err := LVGsForLocalPVCs(ctx, cl, map[string]*corev1.PersistentVolumeClaim{"bound": pvcOf("bound", "pvc-1111")}, map[string]*storagev1.StorageClass{"sc": sc})
	require.NoError(t, err)
	assert.Equal(t, "lvg-a", got["bound"][0].Name)

	_, err = LVGsForLocalPVCs(ctx, cl, map[string]*corev1.PersistentVolumeClaim{"new": pvcOf("new", "")}, map[string]*storagev1.StorageClass{"sc": sc})
	assert.Error(t, err, "a new volume does need it")
}

func TestOneRequestReadsALocalStorageClassOnce(t *testing.T) {
	ctx := context.Background()
	counting := &countingClient{Client: classRefFixture(t)}
	cl := withLocalStorageClassSnapshot(counting)

	pvcs := make(map[string]*corev1.PersistentVolumeClaim)
	for i := range 30 {
		name := "pvc-" + string(rune('a'+i%26)) + string(rune('a'+i/26))
		pvcs[name] = pvcOf(name, "")
	}
	scs := map[string]*storagev1.StorageClass{"sc": classRefSC()}
	_, err := LVGsForLocalPVCs(ctx, cl, pvcs, scs)
	require.NoError(t, err)
	for _, pvc := range pvcs {
		got, err := LVGsForLocalPVC(ctx, cl, pvc, scs["sc"])
		require.NoError(t, err)
		assert.Equal(t, "lvg-b", got[0].Name)
	}
	assert.Equal(t, 1, counting.lscGets)

	// A class that is not there is asked for once as well.
	scs["sc"].Parameters[consts.LocalStorageClassParamKey] = "gone"
	_, err = LVGsForLocalPVC(ctx, cl, pvcOf("x", ""), scs["sc"])
	assert.Error(t, err)
	_, err = LVGsForLocalPVC(ctx, cl, pvcOf("y", ""), scs["sc"])
	assert.Error(t, err)
	assert.Equal(t, 2, counting.lscGets)
}
