//go:build integration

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

package integration

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

// The thin pool metadata fields of an LVMVolumeGroup and the occupied size of an
// LVMLogicalVolume are new optional status fields. A missing key means that the
// figure is not known, which is also what every object written before the fields
// existed says, and "0" is a measured value. These specs check that the API server
// and a typed writer keep both apart: no default fills a missing key, and a typed
// read-modify-write turns neither a missing key into "0" nor "0" into a missing key.
//
// Writes that stand for a writer which does not know the new fields go through
// unstructured, so they carry exactly the keys written here; every check reads the
// stored object back through unstructured, so it sees the keys the API server keeps.

var (
	lvgGVK = v1alpha1.SchemeGroupVersion.WithKind("LVMVolumeGroup")
	llvGVK = v1alpha1.SchemeGroupVersion.WithKind("LVMLogicalVolume")
)

var metadataKeys = []string{"metadataSize", "metadataUsedSize", "metadataVerdict"}

func createLVG(ctx context.Context) *v1alpha1.LVMVolumeGroup {
	lvg := &v1alpha1.LVMVolumeGroup{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "lvg-"},
		Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg-data",
			Type:                  "Local",
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-0"},
			BlockDeviceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"kubernetes.io/hostname": "node-0"},
			},
			ThinPools: []v1alpha1.LVMVolumeGroupThinPoolSpec{
				{Name: "thin-data", Size: "100%", AllocationLimit: "150%"},
			},
		},
	}
	Expect(k8sClient.Create(ctx, lvg)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, lvg))).To(Succeed())
	})
	return lvg
}

func createLLV(ctx context.Context) *v1alpha1.LVMLogicalVolume {
	llv := &v1alpha1.LVMLogicalVolume{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "llv-"},
		Spec: v1alpha1.LVMLogicalVolumeSpec{
			ActualLVNameOnTheNode: "lv-data",
			Type:                  "Thin",
			Size:                  "1Gi",
			LVMVolumeGroupName:    "lvg-data",
			Thin:                  &v1alpha1.LVMLogicalVolumeThinSpec{PoolName: "thin-data"},
		},
	}
	Expect(k8sClient.Create(ctx, llv)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, llv))).To(Succeed())
	})
	return llv
}

func getRaw(ctx context.Context, gvk schema.GroupVersionKind, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, u)).To(Succeed())
	return u
}

// writeStatusRaw replaces the status of the object with exactly the given keys.
func writeStatusRaw(ctx context.Context, gvk schema.GroupVersionKind, name string, status map[string]any) error {
	u := getRaw(ctx, gvk, name)
	u.Object["status"] = status
	return k8sClient.Status().Update(ctx, u)
}

// thinPoolStatus is a status.thinPools[] element as a writer that does not know the
// metadata fields writes it; extra adds keys to it.
func thinPoolStatus(extra map[string]any) map[string]any {
	pool := map[string]any{
		"name":       "thin-data",
		"actualSize": "1Ti",
		"usedSize":   "10Gi",
	}
	for k, v := range extra {
		pool[k] = v
	}
	return pool
}

func lvgStatusWithPool(pool map[string]any) map[string]any {
	return map[string]any{"thinPools": []any{pool}}
}

func storedThinPool(ctx context.Context, name string) map[string]any {
	pools, found, err := unstructured.NestedSlice(getRaw(ctx, lvgGVK, name).Object, "status", "thinPools")
	Expect(err).NotTo(HaveOccurred())
	Expect(found).To(BeTrue(), "status.thinPools is not stored")
	Expect(pools).To(HaveLen(1))
	pool, ok := pools[0].(map[string]any)
	Expect(ok).To(BeTrue(), "status.thinPools[0] is %T, not an object", pools[0])
	return pool
}

func storedLLVStatus(ctx context.Context, name string) map[string]any {
	status, found, err := unstructured.NestedMap(getRaw(ctx, llvGVK, name).Object, "status")
	Expect(err).NotTo(HaveOccurred())
	Expect(found).To(BeTrue(), "status is not stored")
	return status
}

// rewriteLVGStatusTyped reads the LVMVolumeGroup with the Go types of the API,
// changes a field that is not under test and writes the status back, as every
// typed writer of the status does.
func rewriteLVGStatusTyped(ctx context.Context, name string) {
	lvg := &v1alpha1.LVMVolumeGroup{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, lvg)).To(Succeed())
	lvg.Status.ThinPoolReady = "1/1"
	Expect(k8sClient.Status().Update(ctx, lvg)).To(Succeed())
}

// rewriteLLVStatusTyped is rewriteLVGStatusTyped for an LVMLogicalVolume.
func rewriteLLVStatusTyped(ctx context.Context, name string) {
	llv := &v1alpha1.LVMLogicalVolume{}
	Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, llv)).To(Succeed())
	Expect(llv.Status).NotTo(BeNil())
	llv.Status.Reason = "rewritten by a typed client"
	Expect(k8sClient.Status().Update(ctx, llv)).To(Succeed())
}

var _ = Describe("Thin pool metadata in LVMVolumeGroup status", func() {
	It("reads back a thin pool written without the metadata fields without them", func(ctx SpecContext) {
		lvg := createLVG(ctx)

		Expect(writeStatusRaw(ctx, lvgGVK, lvg.Name, lvgStatusWithPool(thinPoolStatus(nil)))).To(Succeed())

		pool := storedThinPool(ctx, lvg.Name)
		for _, key := range metadataKeys {
			Expect(pool).NotTo(HaveKey(key), "the API server filled in %s for a thin pool written without it", key)
		}
	})

	DescribeTable("accepts every value of metadataVerdict the API names",
		func(ctx SpecContext, verdict *string) {
			lvg := createLVG(ctx)
			extra := map[string]any{}
			if verdict != nil {
				extra["metadataVerdict"] = *verdict
			}

			Expect(writeStatusRaw(ctx, lvgGVK, lvg.Name, lvgStatusWithPool(thinPoolStatus(extra)))).To(Succeed())

			pool := storedThinPool(ctx, lvg.Name)
			if verdict == nil {
				Expect(pool).NotTo(HaveKey("metadataVerdict"))
			} else {
				Expect(pool).To(HaveKeyWithValue("metadataVerdict", *verdict))
			}
		},
		Entry("Unknown", ptrTo(v1alpha1.ThinPoolMetadataVerdictUnknown)),
		Entry("Normal", ptrTo(v1alpha1.ThinPoolMetadataVerdictNormal)),
		Entry("CriticalNotExtendable", ptrTo(v1alpha1.ThinPoolMetadataVerdictCriticalNotExtendable)),
		Entry("an empty string, which an agent that does not compute the verdict may write", ptrTo("")),
		Entry("no value", nil),
	)

	It("rejects a metadataVerdict the API does not name", func(ctx SpecContext) {
		lvg := createLVG(ctx)

		err := writeStatusRaw(ctx, lvgGVK, lvg.Name,
			lvgStatusWithPool(thinPoolStatus(map[string]any{"metadataVerdict": "Critical"})))

		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "want an Invalid error, got %v", err)
		Expect(err.Error()).To(ContainSubstring("status.thinPools[0].metadataVerdict"))
		Expect(err.Error()).To(ContainSubstring("Unsupported value"))
	})

	It("keeps absent metadata fields absent through a typed read-modify-write of the status", func(ctx SpecContext) {
		lvg := createLVG(ctx)
		Expect(writeStatusRaw(ctx, lvgGVK, lvg.Name, lvgStatusWithPool(thinPoolStatus(nil)))).To(Succeed())

		rewriteLVGStatusTyped(ctx, lvg.Name)

		pool := storedThinPool(ctx, lvg.Name)
		for _, key := range metadataKeys {
			Expect(pool).NotTo(HaveKey(key), "a typed writer turned a missing %s into a value", key)
		}
	})

	It("keeps zero metadata sizes as \"0\" through a typed read-modify-write of the status", func(ctx SpecContext) {
		lvg := createLVG(ctx)
		Expect(writeStatusRaw(ctx, lvgGVK, lvg.Name, lvgStatusWithPool(thinPoolStatus(map[string]any{
			"metadataSize":     "0",
			"metadataUsedSize": "0",
		})))).To(Succeed())

		rewriteLVGStatusTyped(ctx, lvg.Name)

		pool := storedThinPool(ctx, lvg.Name)
		Expect(pool).To(HaveKeyWithValue("metadataSize", "0"))
		Expect(pool).To(HaveKeyWithValue("metadataUsedSize", "0"))
	})
})

var _ = Describe("Occupied size in LVMLogicalVolume status", func() {
	llvStatus := func(extra map[string]any) map[string]any {
		status := map[string]any{"phase": v1alpha1.PhaseCreated, "actualSize": "1Gi"}
		for k, v := range extra {
			status[k] = v
		}
		return status
	}

	It("reads back a status written without usedSize without it", func(ctx SpecContext) {
		llv := createLLV(ctx)

		Expect(writeStatusRaw(ctx, llvGVK, llv.Name, llvStatus(nil))).To(Succeed())

		Expect(storedLLVStatus(ctx, llv.Name)).NotTo(HaveKey("usedSize"),
			"the API server filled in usedSize for a status written without it")
	})

	It("keeps an absent usedSize absent through a typed read-modify-write of the status", func(ctx SpecContext) {
		llv := createLLV(ctx)
		Expect(writeStatusRaw(ctx, llvGVK, llv.Name, llvStatus(nil))).To(Succeed())

		rewriteLLVStatusTyped(ctx, llv.Name)

		Expect(storedLLVStatus(ctx, llv.Name)).NotTo(HaveKey("usedSize"),
			"a typed writer turned a missing usedSize into a value")
	})

	It("keeps a zero usedSize as \"0\" through a typed read-modify-write of the status", func(ctx SpecContext) {
		llv := createLLV(ctx)
		Expect(writeStatusRaw(ctx, llvGVK, llv.Name, llvStatus(map[string]any{"usedSize": "0"}))).To(Succeed())

		rewriteLLVStatusTyped(ctx, llv.Name)

		Expect(storedLLVStatus(ctx, llv.Name)).To(HaveKeyWithValue("usedSize", "0"))
	})
})

func ptrTo[T any](v T) *T { return &v }
