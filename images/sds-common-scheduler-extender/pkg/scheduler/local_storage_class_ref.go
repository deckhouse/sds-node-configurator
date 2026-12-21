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
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snc "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
)

// LVGsForLocalPVCs returns, by PVC name, the LVMVolumeGroups each local PVC may
// use (see LVGsForLocalPVC). A StorageClass's list is read only for the PVCs
// that need it, and once per StorageClass.
func LVGsForLocalPVCs(ctx context.Context, cl client.Reader, pvcs map[string]*corev1.PersistentVolumeClaim, scs map[string]*storagev1.StorageClass) (map[string]SCLVMVolumeGroups, error) {
	bySC := make(map[string]SCLVMVolumeGroups)
	out := make(map[string]SCLVMVolumeGroups, len(pvcs))
	for name, pvc := range pvcs {
		if pvc.Spec.StorageClassName == nil {
			continue
		}
		sc, ok := scs[*pvc.Spec.StorageClassName]
		if !ok {
			continue
		}
		own, found, err := volumeLVG(ctx, cl, pvc, sc)
		if err != nil {
			return nil, err
		}
		if found {
			out[name] = own
			continue
		}
		list, read := bySC[sc.Name]
		if !read {
			if list, err = ExtractLVGsFromSC(ctx, cl, sc); err != nil {
				return nil, err
			}
			bySC[sc.Name] = list
		}
		out[name] = list
	}
	return out, nil
}

// LVGsForLocalPVC returns the LVMVolumeGroups a local PVC may use. For a bound
// PVC of a StorageClass that refers to a LocalStorageClass that is the group its
// volume is on: the class's list names where new volumes go, and a group whose
// node has left the class's selector drops out of it while its volumes stay
// and their Pods still have to be placed there. Otherwise — and for a bound PVC
// whose volume cannot be found, which nothing could place anyway — it is the
// StorageClass's list.
func LVGsForLocalPVC(ctx context.Context, cl client.Reader, pvc *corev1.PersistentVolumeClaim, sc *storagev1.StorageClass) (SCLVMVolumeGroups, error) {
	own, found, err := volumeLVG(ctx, cl, pvc, sc)
	if err != nil || found {
		return own, err
	}
	return ExtractLVGsFromSC(ctx, cl, sc)
}

// volumeLVG finds the LVMVolumeGroup of the volume of a bound PVC whose
// StorageClass refers to a LocalStorageClass: through its PV, whose CSI volume
// handle is the name of the LVMLogicalVolume. The PV's own name is usually the
// same, but not for a PV created by hand for an existing volume (a Retain volume
// attached again). found is false when there is no such PV or LVMLogicalVolume.
func volumeLVG(ctx context.Context, cl client.Reader, pvc *corev1.PersistentVolumeClaim, sc *storagev1.StorageClass) (SCLVMVolumeGroups, bool, error) {
	if pvc.Spec.VolumeName == "" || sc.Parameters[consts.LocalStorageClassParamKey] == "" {
		return nil, false, nil
	}
	pv := &corev1.PersistentVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, pv); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("unable to get the PV %s of the PVC %s/%s: %w", pvc.Spec.VolumeName, pvc.Namespace, pvc.Name, err)
	}
	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != consts.SdsLocalVolumeProvisioner || pv.Spec.CSI.VolumeHandle == "" {
		return nil, false, nil
	}
	llv := &snc.LVMLogicalVolume{}
	if err := cl.Get(ctx, client.ObjectKey{Name: pv.Spec.CSI.VolumeHandle}, llv); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("unable to get the LVMLogicalVolume %s of the PVC %s/%s: %w", pv.Spec.CSI.VolumeHandle, pvc.Namespace, pvc.Name, err)
	}
	var lvg SCLVMVolumeGroup
	lvg.Name = llv.Spec.LVMVolumeGroupName
	if llv.Spec.Thin != nil {
		lvg.Thin.PoolName = llv.Spec.Thin.PoolName
	}
	return SCLVMVolumeGroups{lvg}, true, nil
}

// withLocalStorageClassSnapshot wraps cl for one request to the extender: a
// LocalStorageClass is read from the API server once, the first time it is
// asked for, and every later read in the request gets the same object.
func withLocalStorageClassSnapshot(cl client.Client) client.Client {
	return &localStorageClassSnapshot{Client: cl, got: make(map[string]snapshotEntry)}
}

type snapshotEntry struct {
	obj *unstructured.Unstructured
	err error
}

type localStorageClassSnapshot struct {
	client.Client
	mu  sync.Mutex
	got map[string]snapshotEntry
}

func (c *localStorageClassSnapshot) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u.GroupVersionKind() != localStorageClassGVK {
		return c.Client.Get(ctx, key, obj, opts...)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, seen := c.got[key.Name]
	if !seen {
		fresh := &unstructured.Unstructured{}
		fresh.SetGroupVersionKind(localStorageClassGVK)
		e.err = c.Client.Get(ctx, key, fresh, opts...)
		if e.err == nil {
			e.obj = fresh
		}
		c.got[key.Name] = e
	}
	if e.err != nil {
		return e.err
	}
	e.obj.DeepCopyInto(u)
	return nil
}
