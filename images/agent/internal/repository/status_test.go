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

package repository_test

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
)

// laggingCache stands for the informer cache of a manager client one event
// behind the server: reads return the object as it was when the snapshot was
// taken, writes go to the server.
type laggingCache struct {
	client.Client
	stale client.Object
}

func (c laggingCache) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	Expect(key).To(Equal(client.ObjectKeyFromObject(c.stale)))
	switch o := obj.(type) {
	case *v1alpha1.LVMVolumeGroup:
		*o = *c.stale.DeepCopyObject().(*v1alpha1.LVMVolumeGroup)
	case *v1alpha1.LVMLogicalVolume:
		*o = *c.stale.DeepCopyObject().(*v1alpha1.LVMLogicalVolume)
	default:
		Fail("unexpected type")
	}
	return nil
}

// A status write decides whether there is anything to write by comparing the
// object before and after the mutation. Made against a cache an event behind, the
// comparison can find the condition already in place while the server holds the
// one written just before, and the write is skipped: the agent believes it set
// Applied while the group stays Updating, and Updating is the state in which the
// agent ignores the group's update events, so nothing brings it out.
var _ = Describe("status writes against a lagging cache", func() {
	var ctx context.Context

	BeforeEach(func() {
		ctx = context.Background()
	})

	lvgApplied := func(cl client.Client, reader client.Reader, lvg *v1alpha1.LVMVolumeGroup) error {
		lvgCl := repository.NewLVGClient(cl, reader, logger.NewNop(), monitoring.GetMetrics(""), "node-1", "test", nil)
		return lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, metav1.ConditionTrue, internal.TypeVGConfigurationApplied, internal.ReasonApplied, "configuration has been applied")
	}

	// The group as the server and the cache see it: Applied, then Updating on the
	// server while the cache still holds Applied.
	prepareLVG := func() (client.Client, laggingCache, *v1alpha1.LVMVolumeGroup) {
		GinkgoHelper()
		api := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
		lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "test-lvg"}}
		Expect(api.Create(ctx, lvg)).To(Succeed())
		Expect(lvgApplied(api, api, lvg)).To(Succeed())

		cache := laggingCache{Client: api, stale: lvg.DeepCopy()}

		lvgCl := repository.NewLVGClient(api, api, logger.NewNop(), monitoring.GetMetrics(""), "node-1", "test", nil)
		Expect(lvgCl.UpdateLVGConditionIfNeeded(ctx, lvg, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonUpdating, "trying to apply the configuration")).To(Succeed())
		return api, cache, lvg
	}

	appliedReason := func(api client.Client) string {
		GinkgoHelper()
		got := &v1alpha1.LVMVolumeGroup{}
		Expect(api.Get(ctx, client.ObjectKey{Name: "test-lvg"}, got)).To(Succeed())
		c := conditions.Get(got.Status.Conditions, internal.TypeVGConfigurationApplied)
		Expect(c).NotTo(BeNil())
		return c.Reason
	}

	It("loses the write when the object is read from the cache", func() {
		// Guards the fixture: without this the test below would pass whether or
		// not the read goes to the server.
		api, cache, lvg := prepareLVG()
		Expect(lvgApplied(cache, cache, lvg)).To(Succeed())
		Expect(appliedReason(api)).To(Equal(internal.ReasonUpdating))
	})

	It("writes Applied over Updating although the cache still shows Applied", func() {
		api, cache, lvg := prepareLVG()
		Expect(lvgApplied(cache, api, lvg)).To(Succeed())
		Expect(appliedReason(api)).To(Equal(internal.ReasonApplied))
		Expect(lvg.Status.Conditions).To(HaveLen(1))
		Expect(lvg.Status.Conditions[0].Reason).To(Equal(internal.ReasonApplied))
	})

	It("stamps the verdict with the generation the caller applied, not a newer one", func() {
		api := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
		lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "test-lvg"}}
		Expect(api.Create(ctx, lvg)).To(Succeed())

		// The spec moves on while the agent applies the one it read.
		applying := lvg.DeepCopy()
		applying.Generation = 3
		onServer := lvg.DeepCopy()
		onServer.Generation = 4
		Expect(api.Update(ctx, onServer)).To(Succeed())

		Expect(lvgApplied(api, api, applying)).To(Succeed())

		got := &v1alpha1.LVMVolumeGroup{}
		Expect(api.Get(ctx, client.ObjectKey{Name: "test-lvg"}, got)).To(Succeed())
		c := conditions.Get(got.Status.Conditions, internal.TypeVGConfigurationApplied)
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal(internal.ReasonApplied))
		Expect(c.ObservedGeneration).To(Equal(int64(3)))
	})

	It("keeps a verdict on a newer spec over a late one on an older spec", func() {
		api := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
		lvg := &v1alpha1.LVMVolumeGroup{ObjectMeta: metav1.ObjectMeta{Name: "test-lvg"}}
		Expect(api.Create(ctx, lvg)).To(Succeed())

		newer := lvg.DeepCopy()
		newer.Generation = 4
		Expect(lvgApplied(api, api, newer)).To(Succeed())

		older := lvg.DeepCopy()
		older.Generation = 3
		lvgCl := repository.NewLVGClient(api, api, logger.NewNop(), monitoring.GetMetrics(""), "node-1", "test", nil)
		Expect(lvgCl.UpdateLVGConditionIfNeeded(ctx, older, metav1.ConditionFalse, internal.TypeVGConfigurationApplied, internal.ReasonUpdating, "trying to apply the configuration")).To(Succeed())

		got := &v1alpha1.LVMVolumeGroup{}
		Expect(api.Get(ctx, client.ObjectKey{Name: "test-lvg"}, got)).To(Succeed())
		c := conditions.Get(got.Status.Conditions, internal.TypeVGConfigurationApplied)
		Expect(c).NotTo(BeNil())
		Expect(c.Reason).To(Equal(internal.ReasonApplied))
		Expect(c.ObservedGeneration).To(Equal(int64(4)))
	})

	It("writes the Created phase over Pending although the cache still shows Created", func() {
		api := test_utils.NewFakeClient(&v1alpha1.LVMLogicalVolume{})
		llvCl := repository.NewLLVClient(api, api, logger.NewNop(), nil)
		lvg := &v1alpha1.LVMVolumeGroup{Spec: v1alpha1.LVMVolumeGroupSpec{
			ActualVGNameOnTheNode: "vg-1",
			Local:                 v1alpha1.LVMVolumeGroupLocalSpec{NodeName: "node-1"},
		}}
		size := resource.MustParse("1Gi")

		llv := &v1alpha1.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: "test-llv"}}
		Expect(api.Create(ctx, llv)).To(Succeed())
		Expect(llvCl.UpdatePhaseToCreatedIfNeeded(ctx, llv, lvg, size, "")).To(Succeed())
		cache := laggingCache{Client: api, stale: llv.DeepCopy()}
		Expect(llvCl.UpdatePhaseIfNeeded(ctx, llv, v1alpha1.PhasePending, "resizing")).To(Succeed())

		Expect(repository.NewLLVClient(cache, api, logger.NewNop(), nil).UpdatePhaseToCreatedIfNeeded(ctx, llv, lvg, size, "")).To(Succeed())

		got := &v1alpha1.LVMLogicalVolume{}
		Expect(api.Get(ctx, client.ObjectKey{Name: "test-llv"}, got)).To(Succeed())
		Expect(got.Status.Phase).To(Equal(v1alpha1.PhaseCreated))
	})
})
