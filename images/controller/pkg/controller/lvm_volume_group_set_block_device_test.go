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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/controller/pkg/monitoring"
)

func deviceFixture(t *testing.T) (client.Client, *v1alpha1.LVMVolumeGroupSet) {
	t.Helper()
	cl := newFakeClientWithLVGSetStatus()
	set := blockLVGSet("disks", "data")
	set.UID = types.UID("set-uid")
	set.Spec.Strategy = strategyPerBlockDevice
	set.Spec.LVGTemplate.Metadata.Labels = map[string]string{"application": "storage"}
	require.NoError(t, cl.Create(context.Background(), set))
	require.NoError(t, cl.Create(context.Background(), &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1", Labels: map[string]string{"set": "disks"}}}))
	return cl, set
}

func freeDevice(name string) *v1alpha1.BlockDevice {
	return &v1alpha1.BlockDevice{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"disk": "data", "kubernetes.io/metadata.name": name}}, Status: v1alpha1.BlockDeviceStatus{NodeName: "node-1", Serial: name, Consumable: true}}
}

func reconcileDeviceSet(t *testing.T, cl client.Client, set *v1alpha1.LVMVolumeGroupSet) {
	t.Helper()
	requeue, err := reconcileLVMVolumeGroupSet(context.Background(), cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.NoError(t, err)
	if requeue {
		require.Equal(t, phaseNotCreated, set.Status.Phase)
	}
}

func deviceChildren(t *testing.T, cl client.Client) []v1alpha1.LVMVolumeGroup {
	t.Helper()
	list := &v1alpha1.LVMVolumeGroupList{}
	require.NoError(t, cl.List(context.Background(), list))
	return list.Items
}

func TestPerBlockDeviceTwoDisksAndPerNode(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	for _, name := range []string{"dev-11111111", "dev-22222222"} {
		require.NoError(t, cl.Create(ctx, freeDevice(name)))
	}
	reconcileDeviceSet(t, cl, set)
	children := deviceChildren(t, cl)
	require.Len(t, children, 2)
	assert.NotEqual(t, children[0].Spec.ActualVGNameOnTheNode, children[1].Spec.ActualVGNameOnTheNode)
	for _, child := range children {
		bd := child.Labels[lvgSetBlockDeviceLabel]
		require.Empty(t, child.OwnerReferences)
		assert.Equal(t, string(set.UID), child.Annotations[lvgSetUIDAnnotation])
		assert.Equal(t, "data-"+bd[len(bd)-8:], child.Spec.ActualVGNameOnTheNode)
		assert.Equal(t, "storage", child.Labels["application"])
		assert.Equal(t, "node-1", child.Spec.Local.NodeName)
		assert.Equal(t, &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "kubernetes.io/metadata.name", Operator: metav1.LabelSelectorOpIn, Values: []string{bd}}}}, child.Spec.BlockDeviceSelector)
		child.Status.Phase = v1alpha1.PhaseReady
		require.NoError(t, cl.Update(ctx, &child))
		assert.Equal(t, []reconcile.Request{{NamespacedName: types.NamespacedName{Name: set.Name}}}, lvgSetRequestsForLVG(ctx, cl, logger.NewNop(), &child))
	}
	reconcileDeviceSet(t, cl, set)
	assert.Equal(t, 2, set.Status.DesiredLVMVolumeGroupsCount)
	assert.Equal(t, 2, set.Status.CurrentLVMVolumeGroupsCount)
	assert.Equal(t, 2, set.Status.ReadyLVMVolumeGroupsCount)
	require.Len(t, set.Status.CreatedLVGs, 2)
	assert.ElementsMatch(t, []string{"dev-11111111", "dev-22222222"}, []string{set.Status.CreatedLVGs[0].BlockDeviceName, set.Status.CreatedLVGs[1].BlockDeviceName})
	perNode := blockLVGSet("nodes", "legacy")
	perNode.Spec.LVGTemplate.BlockDeviceSelector.MatchLabels["disk"] = "legacy"
	perNode.Spec.NodeSelector = set.Spec.NodeSelector.DeepCopy()
	require.NoError(t, cl.Create(ctx, perNode))
	reconcileDeviceSet(t, cl, perNode)
	require.Len(t, perNode.Status.CreatedLVGs, 1)
	assert.Equal(t, "nodes-0", perNode.Status.CreatedLVGs[0].LVMVolumeGroupName)
	assert.Empty(t, perNode.Status.CreatedLVGs[0].BlockDeviceName)
	child := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "nodes-0"}, child))
	assert.Equal(t, configureLVGBySet(perNode, v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}).Spec, child.Spec)
	assert.Equal(t, 1, perNode.Status.DesiredLVMVolumeGroupsCount)
	assert.Equal(t, 1, perNode.Status.CurrentLVMVolumeGroupsCount)
	assert.Equal(t, 0, perNode.Status.ReadyLVMVolumeGroupsCount)
	require.Len(t, deviceChildren(t, cl), 3)
}

func TestPerBlockDeviceConsumedDiskStillReceivesTemplate(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	bd := freeDevice("dev-12345678")
	require.NoError(t, cl.Create(ctx, bd))
	reconcileDeviceSet(t, cl, set)
	initial := append([]v1alpha1.LVMVolumeGroupSetStatusLVG(nil), set.Status.CreatedLVGs...)
	bd.Status.Consumable = false
	bd.Status.LVMVolumeGroupName = initial[0].LVMVolumeGroupName
	require.NoError(t, cl.Update(ctx, bd))
	reconcileDeviceSet(t, cl, set)
	assert.Equal(t, initial, set.Status.CreatedLVGs)
	set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%", AllocationLimit: "150%"}}
	require.NoError(t, cl.Update(ctx, set))
	reconcileDeviceSet(t, cl, set)
	children := deviceChildren(t, cl)
	require.Len(t, children, 1)
	assert.Equal(t, initial, set.Status.CreatedLVGs)
	assert.Equal(t, set.Spec.LVGTemplate.ThinPools, children[0].Spec.ThinPools)
	assert.Equal(t, 1, set.Status.DesiredLVMVolumeGroupsCount)
}

func TestPerBlockDeviceRetainsMissingOrUnselectedDisk(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		t.Run(map[bool]string{false: "unselected", true: "deleted"}[deleted], func(t *testing.T) {
			ctx := context.Background()
			cl, set := deviceFixture(t)
			bd := freeDevice("dev-12345678")
			require.NoError(t, cl.Create(ctx, bd))
			reconcileDeviceSet(t, cl, set)
			initial := append([]v1alpha1.LVMVolumeGroupSetStatusLVG(nil), set.Status.CreatedLVGs...)
			if deleted {
				require.NoError(t, cl.Delete(ctx, bd))
			} else {
				bd.Labels["disk"] = "other"
				require.NoError(t, cl.Update(ctx, bd))
			}
			reconcileDeviceSet(t, cl, set)
			assert.Equal(t, initial, set.Status.CreatedLVGs)
			require.Len(t, deviceChildren(t, cl), 1)
			assert.Equal(t, 0, set.Status.DesiredLVMVolumeGroupsCount)
			assert.Contains(t, set.Status.Reason, "retained")
			assert.Contains(t, set.Status.Conditions[0].Message, bd.Name)
			assert.Equal(t, metav1.ConditionFalse, set.Status.Conditions[0].Status)
		})
	}
}

// Exercise the registered source and its informer handler, not only the mapper.
// Embedding the unused interfaces makes an unexpected call fail immediately.
type deviceEventCache struct {
	cache.Cache
	informer *deviceEventInformer
}

func (c *deviceEventCache) GetInformer(_ context.Context, obj client.Object, _ ...cache.InformerGetOption) (cache.Informer, error) {
	if _, ok := obj.(*v1alpha1.BlockDevice); !ok {
		return &deviceEventInformer{}, nil
	}
	return c.informer, nil
}
func (*deviceEventCache) WaitForCacheSync(context.Context) bool { return true }

type deviceEventInformer struct {
	cache.Informer
	handler toolscache.ResourceEventHandler
}

func (*deviceEventInformer) HasSynced() bool { return true }

func (i *deviceEventInformer) AddEventHandlerWithOptions(h toolscache.ResourceEventHandler, _ toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	i.handler = h
	return i, nil
}

type deviceSourceWatcher struct{ sources []source.Source }

func (w *deviceSourceWatcher) Watch(s source.Source) error {
	w.sources = append(w.sources, s)
	return nil
}

func startDeviceWatch(ctx context.Context, t *testing.T, cl client.Client) (*deviceEventInformer, workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	t.Helper()
	informer := &deviceEventInformer{}
	watcher := &deviceSourceWatcher{}
	require.NoError(t, watchLVGSetResources(watcher, &deviceEventCache{informer: informer}, cl, logger.NewNop()))
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(queue.ShutDown)
	for _, src := range watcher.sources {
		require.NoError(t, src.Start(ctx, queue))
		require.NoError(t, src.(source.SyncingSource).WaitForSync(ctx))
	}
	require.NotNil(t, informer.handler, "a BlockDevice watch must be registered")
	return informer, queue
}

func TestPerBlockDeviceWatchCreatesNewChild(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cl, set := deviceFixture(t)
	reconcileDeviceSet(t, cl, set)
	require.Empty(t, set.Status.CreatedLVGs)
	informer, queue := startDeviceWatch(ctx, t, cl)
	bd := freeDevice("dev-12345678")
	require.NoError(t, cl.Create(ctx, bd))
	informer.handler.OnAdd(bd, false)
	require.Equal(t, 1, queue.Len())
	request, shutdown := queue.Get()
	require.False(t, shutdown)
	require.Equal(t, set.Name, request.Name)
	queue.Done(request)
	reconcileDeviceSet(t, cl, set)
	require.Len(t, set.Status.CreatedLVGs, 1)
	require.Len(t, deviceChildren(t, cl), 1)
	old := bd.DeepCopy()
	bd.Status.Consumable = false
	informer.handler.OnUpdate(old, bd)
	require.Equal(t, 1, queue.Len())
	request, _ = queue.Get()
	queue.Done(request)
	bd.Labels["disk"] = "other"
	informer.handler.OnUpdate(old, bd)
	require.Equal(t, 1, queue.Len())
	request, _ = queue.Get()
	queue.Done(request)
	informer.handler.OnDelete(bd)
	require.Equal(t, 1, queue.Len())
}

func TestPerBlockDeviceWatchUpdates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*v1alpha1.BlockDevice)
		want   int
	}{
		{"conditions", func(bd *v1alpha1.BlockDevice) {
			bd.Status.Conditions = []metav1.Condition{{Type: "Consumable", Status: metav1.ConditionTrue, Reason: "Changed"}}
		}, 0},
		{"other status", func(bd *v1alpha1.BlockDevice) { bd.Status.Path = "/dev/vdb" }, 0},
		{"group", func(bd *v1alpha1.BlockDevice) { bd.Status.LVMVolumeGroupName = "another" }, 1},
		{"missing", func(bd *v1alpha1.BlockDevice) {
			bd.Status.Conditions = []metav1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Status: metav1.ConditionUnknown}}
		}, 1},
		{"consumable", func(bd *v1alpha1.BlockDevice) { bd.Status.Consumable = false }, 1},
		{"node name", func(bd *v1alpha1.BlockDevice) { bd.Status.NodeName = "node-2" }, 1},
		{"labels", func(bd *v1alpha1.BlockDevice) { bd.Labels["disk"] = "other" }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cl, set := deviceFixture(t)
			informer, queue := startDeviceWatch(ctx, t, cl)
			old := freeDevice("dev-12345678")
			updated := old.DeepCopy()
			tc.change(updated)
			informer.handler.OnUpdate(old, updated)
			require.Equal(t, tc.want, queue.Len())
			if tc.want != 0 {
				request, shutdown := queue.Get()
				require.False(t, shutdown)
				assert.Equal(t, set.Name, request.Name)
				queue.Done(request)
			}
		})
	}
}

func TestPerBlockDeviceSetDeletionLeavesGroups(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	require.NoError(t, cl.Create(ctx, freeDevice("dev-12345678")))
	reconcileDeviceSet(t, cl, set)
	before := deviceChildren(t, cl)
	require.Len(t, before, 1)
	require.Empty(t, before[0].OwnerReferences)
	require.NoError(t, cl.Delete(ctx, set))
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(set), set))
	require.NoError(t, cl.Create(ctx, freeDevice("dev-87654321")))
	reconcileDeviceSet(t, cl, set)
	require.True(t, apierrors.IsNotFound(cl.Get(ctx, client.ObjectKeyFromObject(set), set)))
	require.Empty(t, set.Finalizers)
	assert.Equal(t, before, deviceChildren(t, cl))
	replacement := blockLVGSet(set.Name, "data")
	replacement.UID = "new-uid"
	replacement.Spec.Strategy = strategyPerBlockDevice
	require.NoError(t, cl.Create(ctx, replacement))
	reconcileDeviceSet(t, cl, replacement)
	assert.Contains(t, replacement.Status.Reason, before[0].Name)
	require.Len(t, replacement.Status.CreatedLVGs, 1)
	assert.Equal(t, "dev-87654321", replacement.Status.CreatedLVGs[0].BlockDeviceName)
}

func TestPerBlockDeviceKeepsDetachedGroupUnchanged(t *testing.T) {
	for _, tc := range []struct {
		reason string
		change func(*v1alpha1.BlockDevice)
	}{
		{"moved", func(bd *v1alpha1.BlockDevice) { bd.Status.NodeName = "node-2" }},
		{"missing", func(bd *v1alpha1.BlockDevice) {
			bd.Status.Conditions = []metav1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Status: metav1.ConditionTrue}}
		}},
		{"no longer matches", func(bd *v1alpha1.BlockDevice) { delete(bd.Labels, "disk") }},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			ctx := context.Background()
			cl, set := deviceFixture(t)
			bd := freeDevice("dev-1")
			require.NoError(t, cl.Create(ctx, bd))
			reconcileDeviceSet(t, cl, set)
			before := deviceChildren(t, cl)
			require.Len(t, before, 1)
			tc.change(bd)
			require.NoError(t, cl.Update(ctx, bd))
			set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%"}}
			require.NoError(t, cl.Update(ctx, set))
			reconcileDeviceSet(t, cl, set)
			assert.Equal(t, before, deviceChildren(t, cl))
			assert.Contains(t, set.Status.Reason, tc.reason)
			assert.Zero(t, set.Status.DesiredLVMVolumeGroupsCount)
		})
	}
}

func TestPerBlockDeviceRenamedAfterWipe(t *testing.T) {
	for _, field := range []string{"serial", "WWN", "partition"} {
		t.Run(field, func(t *testing.T) {
			ctx := context.Background()
			cl, set := deviceFixture(t)
			old, next := freeDevice("dev-old"), freeDevice("dev-new")
			switch field {
			case "serial":
				next.Status.Serial = old.Status.Serial
			case "WWN":
				old.Status.Wwn, next.Status.Wwn = "wwn", "wwn"
			case "partition":
				old.Status.PartUUID, next.Status.PartUUID = "part", "part"
			}
			require.NoError(t, cl.Create(ctx, old))
			reconcileDeviceSet(t, cl, set)
			before := deviceChildren(t, cl)
			require.Len(t, before, 1)
			require.NoError(t, cl.Delete(ctx, old))
			require.NoError(t, cl.Create(ctx, next))
			reconcileDeviceSet(t, cl, set)
			assert.Equal(t, before, deviceChildren(t, cl))
			assert.Contains(t, set.Status.Reason, "dev-new")
			assert.Contains(t, set.Status.Reason, "already claimed")
		})
	}
}

func TestPerBlockDeviceConflictsAreIsolated(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	for _, name := range []string{"dev-a12345678", "dev-b12345678", strings.Repeat("c", 64), "dev-d", "dev-e", "dev-f"} {
		require.NoError(t, cl.Create(ctx, freeDevice(name)))
	}
	wrapped := interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetLabels()[lvgSetBlockDeviceLabel] == "dev-d" {
				return errors.New("denied by webhook")
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	manual := lvgOnNode("manual", "node-1", "other", "")
	manual.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{deviceNameLabel: "dev-e"}}
	require.NoError(t, cl.Create(ctx, &manual))
	reconcileDeviceSet(t, wrapped, set)
	for _, fragment := range []string{"VG data-12345678", "at most 63", "dev-d", "denied by webhook", "manual"} {
		assert.Contains(t, set.Status.Conditions[0].Message, fragment)
	}
	assert.Equal(t, 6, set.Status.DesiredLVMVolumeGroupsCount)
	require.Len(t, set.Status.CreatedLVGs, 2)
	assert.Equal(t, "dev-f", set.Status.CreatedLVGs[1].BlockDeviceName)
}

func TestPerBlockDeviceOverlappingSets(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	bd := freeDevice("dev-disk")
	require.NoError(t, cl.Create(ctx, bd))
	other := blockLVGSet("other", "other")
	other.UID = "other-uid"
	other.Spec.NodeSelector = set.Spec.NodeSelector.DeepCopy()
	require.NoError(t, cl.Create(ctx, other))
	reconcileDeviceSet(t, cl, set)
	assert.Empty(t, deviceChildren(t, cl))
	assert.Contains(t, set.Status.Reason, "PerNode set other")
	require.NoError(t, cl.Delete(ctx, other))
	require.Equal(t, []reconcile.Request{{NamespacedName: types.NamespacedName{Name: set.Name}}}, setsWaitingForPerNode(ctx, cl, logger.NewNop(), other.Name))
	reconcileDeviceSet(t, cl, set)
	require.Len(t, deviceChildren(t, cl), 1)
	other.Spec.Strategy = strategyPerBlockDevice
	other.ResourceVersion = ""
	require.NoError(t, cl.Create(ctx, other))
	require.Equal(t, configureLVGForBlockDevice(set, bd).Name, configureLVGForBlockDevice(other, bd).Name)
	reconcileDeviceSet(t, cl, other)
	assert.Empty(t, other.Status.CreatedLVGs)
	assert.Contains(t, other.Status.Reason, "already claimed")
	require.Len(t, deviceChildren(t, cl), 1)
}

func TestPerBlockDeviceEmptySelectorAndTemplateLabels(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	set.Spec.LVGTemplate.BlockDeviceSelector = &metav1.LabelSelector{}
	require.NoError(t, cl.Update(ctx, set))
	system := freeDevice("system")
	system.Status.Consumable = false
	require.NoError(t, cl.Create(ctx, system))
	bd := freeDevice(strings.Repeat("a", 63))
	delete(bd.Labels, "disk")
	require.NoError(t, cl.Create(ctx, bd))
	reconcileDeviceSet(t, cl, set)
	before := deviceChildren(t, cl)
	require.Len(t, before, 1)
	assert.Equal(t, bd.Name, before[0].Labels[lvgSetBlockDeviceLabel])
	set.Spec.LVGTemplate.Metadata.Labels = map[string]string{"other": "value"}
	require.NoError(t, cl.Update(ctx, set))
	reconcileDeviceSet(t, cl, set)
	assert.Equal(t, before, deviceChildren(t, cl))
}

func TestPerBlockDeviceReadsClaimsAndConsumableDirectly(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	busy := freeDevice("dev-busy")
	busy.Status.Consumable = false
	require.NoError(t, cl.Create(ctx, busy))
	require.NoError(t, cl.Create(ctx, freeDevice("dev-claimed")))
	manual := lvgOnNode("manual", "node-1", "other", "")
	manual.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{deviceNameLabel: "dev-claimed"}}
	require.NoError(t, cl.Create(ctx, &manual))
	cached := interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch items := list.(type) {
			case *v1alpha1.BlockDeviceList:
				items.Items = []v1alpha1.BlockDevice{*freeDevice("dev-busy"), *freeDevice("dev-claimed")}
				return nil
			case *v1alpha1.LVMVolumeGroupList:
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})
	_, err := reconcileLVMVolumeGroupSet(ctx, cached, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
	require.NoError(t, err)
	assert.Contains(t, set.Status.Reason, manual.Name)
	assert.Empty(t, set.Status.CreatedLVGs)
	assert.Len(t, deviceChildren(t, cl), 1)
}

func TestPerBlockDeviceReportsLaterManualClaim(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	bd := freeDevice("dev-first")
	require.NoError(t, cl.Create(ctx, bd))
	reconcileDeviceSet(t, cl, set)
	manual := lvgOnNode("manual", "node-1", "manual-vg", "")
	manual.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"disk": "data"}}
	require.NoError(t, cl.Create(ctx, &manual))
	require.Len(t, lvgSetRequestsForLVG(ctx, cl, logger.NewNop(), &manual), 1)
	before := deviceChildren(t, cl)
	reconcileDeviceSet(t, cl, set)
	assert.Contains(t, set.Status.Conditions[0].Message, manual.Name)
	assert.Equal(t, before, deviceChildren(t, cl))
}

func TestPerBlockDeviceBadGroupDoesNotBlockAnotherDisk(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	bad := configureLVGForBlockDevice(set, freeDevice("dev-bad"))
	delete(bad.Labels, lvgSetBlockDeviceLabel)
	require.NoError(t, cl.Create(ctx, bad))
	require.NoError(t, cl.Create(ctx, freeDevice("dev-bad")))
	require.NoError(t, cl.Create(ctx, freeDevice("dev-good")))
	reconcileDeviceSet(t, cl, set)
	assert.Contains(t, set.Status.Reason, bad.Name)
	require.Len(t, set.Status.CreatedLVGs, 1)
	assert.Equal(t, "dev-good", set.Status.CreatedLVGs[0].BlockDeviceName)
}

func TestPerBlockDeviceVGExistsWithoutGroup(t *testing.T) {
	ctx := context.Background()
	cl, set := deviceFixture(t)
	existing := freeDevice("dev-other")
	existing.Status.Consumable = false
	existing.Status.ActualVGNameOnTheNode = "data-12345678"
	require.NoError(t, cl.Create(ctx, existing))
	require.NoError(t, cl.Create(ctx, freeDevice("dev-12345678")))
	reconcileDeviceSet(t, cl, set)
	assert.Empty(t, deviceChildren(t, cl))
	assert.Contains(t, set.Status.Reason, "VG data-12345678 already exists on BlockDevice dev-other")
}

func TestPerNodeCannotAdoptDeviceGroup(t *testing.T) {
	ctx := t.Context()
	cl, set := deviceFixture(t)
	require.NoError(t, cl.Create(ctx, freeDevice("dev-11111111")))
	reconcileDeviceSet(t, cl, set)
	before := deviceChildren(t, cl)
	require.Len(t, before, 1)
	perNode := blockLVGSet("nodes", "data-11111111")
	perNode.Spec.NodeSelector = set.Spec.NodeSelector.DeepCopy()
	perNode.Spec.LVGTemplate.BlockDeviceSelector.MatchLabels["disk"] = "other"
	perNode.Status.CreatedLVGs = set.Status.CreatedLVGs
	require.NoError(t, cl.Create(ctx, perNode))
	reconcileDeviceSet(t, cl, perNode)
	assert.Equal(t, phaseNotCreated, perNode.Status.Phase)
	assert.Empty(t, perNode.Status.CreatedLVGs)
	assert.Contains(t, perNode.Status.Conditions[0].Message, before[0].Name)
	assert.Contains(t, perNode.Status.Reason, "PerBlockDevice")
	after := deviceChildren(t, cl)
	require.Len(t, after, 1)
	assert.Equal(t, before[0].ResourceVersion, after[0].ResourceVersion)
	assert.Equal(t, before[0].Spec.BlockDeviceSelector, after[0].Spec.BlockDeviceSelector)
}

func TestPerBlockDeviceIdentity(t *testing.T) {
	type disk = v1alpha1.BlockDeviceStatus
	for _, tc := range []struct {
		name string
		a, b disk
		same bool
	}{
		{"distinct LUNs", disk{Wwn: "a", Serial: "array"}, disk{Wwn: "b", Serial: "array"}, false},
		{"VMs on different nodes", disk{Serial: "clone"}, disk{Serial: "clone", NodeName: "node-2"}, false},
		{"partition versus whole disk", disk{PartUUID: "p", Wwn: "w", Serial: "s"}, disk{Type: "disk", Wwn: "w", Serial: "s"}, false},
		{"whole disk versus partition", disk{Type: "disk", Serial: "s"}, disk{Type: "part", Serial: "s"}, false},
		{"different partitions", disk{PartUUID: "a", Wwn: "w"}, disk{PartUUID: "b", Wwn: "w"}, false},
		{"same partition", disk{PartUUID: "p"}, disk{PartUUID: "p"}, true},
		{"partition cloned to another WWN", disk{PartUUID: "p", Wwn: "a"}, disk{PartUUID: "p", Wwn: "b"}, false},
		{"partition with missing UUID", disk{PartUUID: "p", Wwn: "a"}, disk{Type: "part", Wwn: "a"}, false},
		{"matching PV", disk{PVUuid: "pv"}, disk{PVUuid: "pv"}, true},
		{"PV overrides WWN", disk{PVUuid: "pv", Wwn: "a"}, disk{PVUuid: "pv", Wwn: "b"}, true},
		{"PV overrides type", disk{PVUuid: "pv", Type: "disk"}, disk{PVUuid: "pv", PartUUID: "p"}, true},
		{"PV overrides partition UUID", disk{PVUuid: "pv", PartUUID: "p"}, disk{PVUuid: "pv", PartUUID: "q"}, true},
		{"PV alone across nodes", disk{PVUuid: "pv"}, disk{PVUuid: "pv", NodeName: "node-2"}, false},
		{"shared partition", disk{Wwn: "w", PartUUID: "p"}, disk{Wwn: "w", PartUUID: "p", NodeName: "node-2"}, true},
		{"partition UUID alone across nodes", disk{PartUUID: "p"}, disk{PartUUID: "p", NodeName: "node-2"}, false},
		{"siblings across nodes", disk{Wwn: "w", PartUUID: "p"}, disk{Wwn: "w", PartUUID: "q", NodeName: "node-2"}, false},
		{"partition and parent across nodes", disk{Wwn: "w", PartUUID: "p"}, disk{Type: "disk", Wwn: "w", NodeName: "node-2"}, false},
		{"partition without UUID across nodes", disk{Type: "part", Wwn: "w"}, disk{Type: "part", Wwn: "w", NodeName: "node-2"}, false},
		{"WWN", disk{Wwn: "w", Serial: "a"}, disk{Wwn: "w", Serial: "b"}, true},
		{"serial fallback", disk{Wwn: "w", Serial: "s"}, disk{Serial: "s"}, true},
		{"no identifiers", disk{}, disk{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, set := deviceFixture(t)
			ctx := t.Context()
			a, b := freeDevice("dev-old"), freeDevice("dev-new")
			a.Status, b.Status = tc.a, tc.b
			a.Status.NodeName = "node-1"
			if b.Status.NodeName == "" {
				b.Status.NodeName = "node-1"
			} else {
				require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: b.Status.NodeName, Labels: map[string]string{"set": "disks"}}}))
			}
			a.Status.Consumable, b.Status.Consumable = true, true
			require.NoError(t, cl.Create(ctx, a))
			reconcileDeviceSet(t, cl, set)
			require.Len(t, deviceChildren(t, cl), 1)
			require.NoError(t, cl.Delete(ctx, a))
			require.NoError(t, cl.Create(ctx, b))
			reconcileDeviceSet(t, cl, set)
			reconcileDeviceSet(t, cl, set)
			if tc.name == "no identifiers" || tc.name == "partition with missing UUID" {
				assert.Contains(t, set.Status.Conditions[0].Message, "dev-old")
				assert.Contains(t, set.Status.Conditions[0].Message, "dev-new")
			}
			if tc.same {
				assert.Len(t, set.Status.CreatedLVGs, 1)
				assert.Contains(t, set.Status.Reason, "dev-old")
				assert.Contains(t, set.Status.Reason, "dev-new")
			} else {
				assert.Len(t, set.Status.CreatedLVGs, 2, set.Status.Reason)
			}
		})
	}
}

func TestReviewSameSerialWithoutWWNDoesNotBlockDistinctDisks(t *testing.T) {
	for _, state := range []string{"present", "missing", "deleted"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			cl, set := deviceFixture(t)
			old, next := freeDevice("dev-a"), freeDevice("dev-b")
			old.Status.Serial, next.Status.Serial = "array", "array"
			require.NoError(t, cl.Create(ctx, old))
			reconcileDeviceSet(t, cl, set)
			switch state {
			case "missing":
				old.Status.Conditions = []metav1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Status: metav1.ConditionTrue}}
				require.NoError(t, cl.Update(ctx, old))
			case "deleted":
				require.NoError(t, cl.Delete(ctx, old))
			}
			require.NoError(t, cl.Create(ctx, next))
			for range 2 {
				reconcileDeviceSet(t, cl, set)
				require.Len(t, set.Status.Conditions, 1)
				ready := set.Status.Conditions[0]
				if state == "present" {
					require.Len(t, deviceChildren(t, cl), 2)
					assert.Equal(t, metav1.ConditionTrue, ready.Status)
					assert.Contains(t, ready.Message, "serial")
				} else {
					require.Len(t, deviceChildren(t, cl), 1)
					assert.Equal(t, metav1.ConditionFalse, ready.Status)
				}
				assert.Contains(t, ready.Message, old.Name)
				assert.Contains(t, ready.Message, next.Name)
			}
		})
	}
}

func TestReviewPVOnlyClaimProtectsPartition(t *testing.T) {
	for _, name := range []string{"", "dev-gone"} {
		t.Run("BlockDevice="+name, func(t *testing.T) {
			ctx := t.Context()
			cl, set := deviceFixture(t)
			group := lvgOnNode("manual", "node-1", "other", "")
			group.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: "node-1", Devices: []v1alpha1.LVMVolumeGroupDevice{{BlockDevice: name, PVUuid: "pv"}}}}
			require.NoError(t, cl.Create(ctx, &group))
			next := freeDevice("dev-part")
			next.Status.Type, next.Status.PartUUID, next.Status.PVUuid = "part", "part-uuid", "pv"
			require.NoError(t, cl.Create(ctx, next))
			reconcileDeviceSet(t, cl, set)
			assert.Empty(t, set.Status.CreatedLVGs)
			assert.Len(t, deviceChildren(t, cl), 1)
			require.Len(t, set.Status.Conditions, 1)
			assert.Equal(t, metav1.ConditionFalse, set.Status.Conditions[0].Status)
			assert.Contains(t, set.Status.Conditions[0].Message, group.Name)
			assert.Contains(t, set.Status.Conditions[0].Message, next.Name)
		})
	}
}

func TestReviewMovedStrongIdentityAfterWipe(t *testing.T) {
	ctx := t.Context()
	cl, set := deviceFixture(t)
	require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-2", Labels: map[string]string{"set": "disks"}}}))
	old, next := freeDevice("dev-old"), freeDevice("dev-new")
	old.Status.Wwn, next.Status.Wwn = "lun", "lun"
	next.Status.NodeName = "node-2"
	require.NoError(t, cl.Create(ctx, old))
	reconcileDeviceSet(t, cl, set)
	before := deviceChildren(t, cl)
	require.Len(t, before, 1)
	require.NoError(t, cl.Delete(ctx, old))
	require.NoError(t, cl.Create(ctx, next))
	for range 2 {
		reconcileDeviceSet(t, cl, set)
		require.Equal(t, before, deviceChildren(t, cl))
		require.Len(t, set.Status.Conditions, 1)
		ready := set.Status.Conditions[0]
		assert.Equal(t, metav1.ConditionFalse, ready.Status)
		for _, part := range []string{old.Name, next.Name, "node-1", "node-2", before[0].Name, "delete"} {
			assert.Contains(t, ready.Message, part)
		}
	}
	require.NoError(t, cl.Delete(ctx, &before[0]))
	reconcileDeviceSet(t, cl, set)
	require.Len(t, set.Status.CreatedLVGs, 1)
	assert.Equal(t, next.Name, set.Status.CreatedLVGs[0].BlockDeviceName)
}

func TestPerBlockDeviceSharedLUN(t *testing.T) {
	for _, nodes := range [][]string{{"node-1", "node-2"}, {"node-1", "node-2", "node-3"}} {
		t.Run(strings.Join(nodes, "_"), func(t *testing.T) {
			ctx := t.Context()
			cl, set := deviceFixture(t)
			// Reverse lexical order: the first device inserted must not win by accident.
			for i, node := range nodes {
				if i != 0 {
					require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: node, Labels: map[string]string{"set": "disks"}}}))
				}
				bd := freeDevice("dev-" + nodes[len(nodes)-1-i])
				bd.Status.NodeName, bd.Status.Wwn = node, "shared-lun"
				require.NoError(t, cl.Create(ctx, bd))
			}
			var first []v1alpha1.LVMVolumeGroup
			var message string
			for pass := range 4 {
				reconcileDeviceSet(t, cl, set)
				groups := deviceChildren(t, cl)
				require.Len(t, groups, 1)
				require.Len(t, set.Status.CreatedLVGs, 1)
				require.Equal(t, "dev-node-1", set.Status.CreatedLVGs[0].BlockDeviceName)
				require.Equal(t, nodes[len(nodes)-1], groups[0].Spec.Local.NodeName)
				require.Len(t, set.Status.Conditions, 1)
				ready := set.Status.Conditions[0]
				require.Equal(t, metav1.ConditionFalse, ready.Status)
				if pass == 0 {
					first, message = groups, ready.Message
				}
				assert.Equal(t, first, groups)
				assert.Equal(t, message, ready.Message)
				for _, node := range nodes {
					assert.Contains(t, ready.Message, "on "+node)
				}
				assert.Contains(t, ready.Message, groups[0].Name)
			}
		})
	}
}

func TestPerBlockDeviceSharedLUNCreateError(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		persisted     bool
	}{
		{"timeout after write", "lost reply", true},
		{"AlreadyExists", "already exists", true},
		{"rejected before write", "denied by webhook", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cl, set := deviceFixture(t)
			require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-2", Labels: map[string]string{"set": "disks"}}}))
			a, b := freeDevice("dev-a"), freeDevice("dev-b")
			a.Status.Wwn, b.Status.Wwn = "shared-lun", "shared-lun"
			b.Status.NodeName = "node-2"
			for _, bd := range []*v1alpha1.BlockDevice{a, b, freeDevice("dev-c")} {
				require.NoError(t, cl.Create(ctx, bd))
			}

			var attempts []string
			cached := interceptor.NewClient(cl.(client.WithWatch), interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*v1alpha1.LVMVolumeGroupList); ok {
						return errors.New("must read claims through the API reader")
					}
					return c.List(ctx, list, opts...)
				},
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					name := obj.GetLabels()[lvgSetBlockDeviceLabel]
					attempts = append(attempts, name)
					if name == a.Name && len(attempts) == 1 {
						if !tc.persisted {
							return errors.New(tc.message)
						}
						require.NoError(t, c.Create(ctx, obj.(*v1alpha1.LVMVolumeGroup).DeepCopy()))
						if tc.name == "timeout after write" {
							return apierrors.NewTimeoutError(tc.message, 0)
						}
						// Another writer won the race. Let the fake API reject our CREATE.
					}
					return c.Create(ctx, obj, opts...)
				},
			})
			reconcile := func() {
				t.Helper()
				retry, err := reconcileLVMVolumeGroupSet(ctx, cached, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
				require.NoError(t, err)
				require.True(t, retry)
				require.Len(t, set.Status.Conditions, 1)
				assert.Equal(t, metav1.ConditionFalse, set.Status.Conditions[0].Status)
			}
			reconcile()
			assert.Equal(t, []string{a.Name, "dev-c"}, attempts)
			assert.Contains(t, set.Status.Reason, tc.message)
			assert.Contains(t, set.Status.Reason, b.Name)
			require.Len(t, set.Status.CreatedLVGs, 1)
			assert.Equal(t, "dev-c", set.Status.CreatedLVGs[0].BlockDeviceName)
			if tc.persisted {
				assert.Len(t, deviceChildren(t, cl), 2)
			} else {
				assert.Len(t, deviceChildren(t, cl), 1)
			}

			reconcile()
			want := []string{a.Name, "dev-c"}
			if !tc.persisted {
				want = append(want, a.Name)
			}
			assert.Equal(t, want, attempts)
			assert.Len(t, deviceChildren(t, cl), 2)
			require.Len(t, set.Status.CreatedLVGs, 2)
			assert.Equal(t, a.Name, set.Status.CreatedLVGs[0].BlockDeviceName)
			assert.NotContains(t, set.Status.Reason, tc.message)
			assert.Contains(t, set.Status.Reason, b.Name)
		})
	}
}

func TestPerBlockDeviceUpdateBesideMissingDisk(t *testing.T) {
	for _, tc := range []struct {
		reason, match string
		status        metav1.ConditionStatus
	}{
		{v1alpha1.ReasonDeviceNotFound, "serial", metav1.ConditionTrue},
		{v1alpha1.ReasonAgentNotRunning, "serial", metav1.ConditionUnknown},
		{v1alpha1.ReasonDeviceNotFound, "WWN", metav1.ConditionTrue},
		{v1alpha1.ReasonAgentNotRunning, "PV UUID", metav1.ConditionTrue},
		{v1alpha1.ReasonDeviceNotFound, "PV UUID on BlockDevice only", metav1.ConditionTrue},
	} {
		t.Run(tc.reason+"/"+tc.match, func(t *testing.T) {
			ctx := t.Context()
			cl, set := deviceFixture(t)
			a, b := freeDevice("dev-a"), freeDevice("dev-b")
			a.Status.Serial, b.Status.Serial = "array", "array"
			if tc.match == "WWN" {
				a.Status.Wwn = "lun"
			}
			require.NoError(t, cl.Create(ctx, a))
			require.NoError(t, cl.Create(ctx, b))
			reconcileDeviceSet(t, cl, set)
			require.Len(t, set.Status.CreatedLVGs, 2)
			for i, bd := range []*v1alpha1.BlockDevice{a, b} {
				var group v1alpha1.LVMVolumeGroup
				require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: set.Status.CreatedLVGs[i].LVMVolumeGroupName}, &group))
				bd.Status.Consumable = false
				bd.Status.LVMVolumeGroupName = group.Name
				bd.Status.PVUuid = "pv-" + bd.Name
				group.Status.Phase = v1alpha1.PhaseReady
				if tc.match != "PV UUID on BlockDevice only" {
					group.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{
						Name: bd.Status.NodeName, Devices: []v1alpha1.LVMVolumeGroupDevice{{BlockDevice: bd.Name, PVUuid: bd.Status.PVUuid}},
					}}
				}
				require.NoError(t, cl.Update(ctx, &group))
				require.NoError(t, cl.Update(ctx, bd))
			}
			reconcileDeviceSet(t, cl, set)
			require.Equal(t, 2, set.Status.ReadyLVMVolumeGroupsCount)
			a.Status.Conditions = []metav1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Reason: tc.reason, Status: tc.status}}
			require.NoError(t, cl.Update(ctx, a))
			switch tc.match {
			case "WWN":
				b.Status.Wwn = a.Status.Wwn
			case "PV UUID", "PV UUID on BlockDevice only":
				b.Status.PVUuid = a.Status.PVUuid
			}
			require.NoError(t, cl.Update(ctx, b))
			set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%"}}
			require.NoError(t, cl.Update(ctx, set))
			reconcileDeviceSet(t, cl, set)
			groups := deviceChildren(t, cl)
			require.Len(t, groups, 2)
			assert.Contains(t, set.Status.Reason, "is missing")
			for _, group := range groups {
				if group.Name == b.Status.LVMVolumeGroupName && tc.match == "serial" {
					assert.Equal(t, set.Spec.LVGTemplate.ThinPools, group.Spec.ThinPools)
				} else {
					assert.Empty(t, group.Spec.ThinPools)
				}
			}
			if tc.match != "serial" {
				assert.Contains(t, set.Status.Reason, "already claimed")
			}
		})
	}
}

func TestPerBlockDeviceBothClaimOrders(t *testing.T) {
	for _, order := range []string{"PerNode already owns disk", "PerNode won race", "PerBlockDevice won race", "both pending"} {
		t.Run(order, func(t *testing.T) {
			ctx := t.Context()
			cl, set := deviceFixture(t)
			bd := freeDevice("dev-disk")
			require.NoError(t, cl.Create(ctx, bd))
			if order != "PerNode already owns disk" {
				reconcileDeviceSet(t, cl, set)
			}
			nodes := blockLVGSet("workers", "node-vg")
			nodes.UID = "workers-uid"
			nodes.Spec.NodeSelector = set.Spec.NodeSelector.DeepCopy()
			require.NoError(t, cl.Create(ctx, nodes))
			reconcileDeviceSet(t, cl, nodes)
			require.Len(t, nodes.Status.CreatedLVGs, 1)
			other := nodes.Status.CreatedLVGs[0].LVMVolumeGroupName
			if order != "both pending" {
				bd.Status.Consumable = false
				bd.Status.LVMVolumeGroupName = other
				if order == "PerBlockDevice won race" {
					bd.Status.LVMVolumeGroupName = set.Status.CreatedLVGs[0].LVMVolumeGroupName
				}
				require.NoError(t, cl.Update(ctx, bd))
			}
			before := deviceChildren(t, cl)
			set.Spec.LVGTemplate.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "pool", Size: "80%"}}
			require.NoError(t, cl.Update(ctx, set))
			reconcileDeviceSet(t, cl, set)
			assert.Equal(t, before, deviceChildren(t, cl))
			require.Len(t, set.Status.Conditions, 1)
			cond := set.Status.Conditions[0]
			assert.Equal(t, metav1.ConditionFalse, cond.Status)
			for _, text := range []string{bd.Name, other, "set workers"} {
				assert.Contains(t, cond.Message, text)
			}
		})
	}
}

func TestPerBlockDeviceClaimsUseOldBlockDevice(t *testing.T) {
	for _, source := range []string{"matchLabels", "matchExpressions", "status", "PerNode status"} {
		t.Run(source, func(t *testing.T) {
			ctx := t.Context()
			cl, set := deviceFixture(t)
			old, next := freeDevice("dev-old"), freeDevice("dev-new")
			old.Status.Consumable = false
			old.Status.Wwn, next.Status.Wwn = "disk-id", "disk-id"
			old.Labels["disk"] = "old"
			require.NoError(t, cl.Create(ctx, old))
			require.NoError(t, cl.Create(ctx, next))
			group := lvgOnNode("manual", "node-1", "other", "")
			switch source {
			case "matchLabels":
				group.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{deviceNameLabel: old.Name}}
			case "matchExpressions":
				group.Spec.BlockDeviceSelector = configureLVGForBlockDevice(set, old).Spec.BlockDeviceSelector
			default:
				group.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"disk": "old"}}
				group.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: "node-1", Devices: []v1alpha1.LVMVolumeGroupDevice{{BlockDevice: old.Name}}}}
			}
			if source == "PerNode status" {
				nodes := blockLVGSet("workers", "other")
				nodes.Spec.NodeSelector = set.Spec.NodeSelector.DeepCopy()
				nodes.Spec.LVGTemplate.BlockDeviceSelector = group.Spec.BlockDeviceSelector
				require.NoError(t, cl.Create(ctx, nodes))
				require.NoError(t, cl.Create(ctx, &group))
				reconcileDeviceSet(t, cl, nodes)
			} else {
				require.NoError(t, cl.Create(ctx, &group))
			}
			reconcileDeviceSet(t, cl, set)
			assert.Empty(t, set.Status.CreatedLVGs)
			for _, text := range []string{old.Name, next.Name, group.Name} {
				assert.Contains(t, set.Status.Reason, text)
			}
		})
	}
}

func TestPerBlockDeviceMapperSkipsOnlyKnownNonMatchingNode(t *testing.T) {
	cl, set := deviceFixture(t)
	ctx := t.Context()
	bd := freeDevice("dev-1")
	bd.Status.NodeName = "node-2"
	require.Len(t, lvgSetRequestsForBlockDevice(ctx, cl, logger.NewNop(), bd), 1)
	require.NoError(t, cl.Create(ctx, &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-2"}}))
	assert.Empty(t, lvgSetRequestsForBlockDevice(ctx, cl, logger.NewNop(), bd))
	manual := lvgOnNode("manual", "node-1", "other", "")
	set.Status.Phase = phaseNotCreated
	set.Status.Reason = "BlockDevice dev-1 already claimed by LVMVolumeGroup manual"
	require.NoError(t, cl.Status().Update(ctx, set))
	assert.Len(t, lvgSetRequestsForLVG(ctx, cl, logger.NewNop(), &manual), 1)
}

func TestPerBlockDeviceAmbiguousIdentityIsVisible(t *testing.T) {
	for _, partitions := range []bool{false, true} {
		cl, set := deviceFixture(t)
		ctx := t.Context()
		old, next := freeDevice("dev-a"), freeDevice("dev-b")
		old.Status.Serial, next.Status.Serial = "", ""
		if partitions {
			old.Status.PartUUID = "p"
			next.Status.Type = "part"
			old.Status.Wwn, next.Status.Wwn = "parent", "parent"
		}
		require.NoError(t, cl.Create(ctx, old))
		require.NoError(t, cl.Create(ctx, next))
		for range 2 {
			reconcileDeviceSet(t, cl, set)
			require.Len(t, set.Status.CreatedLVGs, 2)
			require.Len(t, set.Status.Conditions, 1)
			assert.Equal(t, metav1.ConditionTrue, set.Status.Conditions[0].Status)
			assert.Contains(t, set.Status.Conditions[0].Message, old.Name)
			assert.Contains(t, set.Status.Conditions[0].Message, next.Name)
		}
	}
}

func TestPerBlockDeviceConflictBackoff(t *testing.T) {
	const base = 5 * time.Second
	retries := workqueue.NewTypedItemExponentialFailureRateLimiter[string](base, 5*time.Minute)
	cl, set := deviceFixture(t)
	ctx := t.Context()
	bd := freeDevice("dev-busy")
	require.NoError(t, cl.Create(ctx, bd))
	manual := lvgOnNode("manual", "node-1", "other", "")
	manual.Spec.BlockDeviceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{deviceNameLabel: bd.Name}}
	require.NoError(t, cl.Create(ctx, &manual))
	retry := func() time.Duration {
		t.Helper()
		previous := set.Status.Reason
		again, err := reconcileLVMVolumeGroupSet(ctx, cl, cl, nil, logger.NewNop(), monitoring.GetMetrics(""), set)
		require.NoError(t, err)
		return lvgSetRetryAfter(retries, set, previous, again, base)
	}
	for _, seconds := range []int{5, 10, 20, 40, 80, 160, 300, 300} {
		require.Equal(t, time.Duration(seconds)*time.Second, retry())
	}
	require.NoError(t, cl.Delete(ctx, &manual))
	require.Len(t, lvgSetRequestsForLVG(ctx, cl, logger.NewNop(), &manual), 1)
	require.Zero(t, retry())
	require.Len(t, set.Status.CreatedLVGs, 1)
	assert.Zero(t, retries.NumRequeues(set.Name))
}
