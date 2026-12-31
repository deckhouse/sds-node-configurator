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

package lvg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

type deletePVsFixture struct {
	*deleteThinPoolsFixture
	vgs        []internal.VGData
	pvs        []internal.PVData
	pvsErr     error
	pvsWarning func() string
}

func newDeletePVsFixture(t *testing.T) *deletePVsFixture {
	t.Helper()
	f := &deletePVsFixture{deleteThinPoolsFixture: newDeleteThinPoolsFixture(t)}
	f.vgs = []internal.VGData{{VGName: thinPoolTestVG, VGUUID: "vg-uuid", VGTags: internal.LVMTags[0]}}
	f.pvs = []internal.PVData{
		{PVName: "/dev/sdb", PVUuid: "b", VGUuid: "vg-uuid", VGName: thinPoolTestVG},
		{PVName: "/dev/sdc", PVUuid: "foreign"},
	}
	f.r.sdsCache.StoreVGs(f.vgs, bytes.Buffer{})
	f.r.sdsCache.StorePVs(f.pvs, bytes.Buffer{})
	bd := &v1alpha1.BlockDevice{}
	bd.Name = "bd-b"
	bd.Status.NodeName, bd.Status.Path, bd.Status.PVUuid, bd.Status.FsType = "test_node", "/dev/sdb", "b", internal.LVMFSType
	require.NoError(t, f.r.cl.Create(t.Context(), bd))
	f.lvg.Status.VGUuid = "vg-uuid"
	f.lvg.Status.Nodes = []v1alpha1.LVMVolumeGroupNode{{Name: "test_node", Devices: []v1alpha1.LVMVolumeGroupDevice{{PVUuid: "b", Path: "/dev/sdb", BlockDevice: bd.Name}}}}
	require.NoError(t, f.r.cl.Status().Update(t.Context(), f.lvg))
	f.mc.EXPECT().GetAllVGs(gomock.Any()).DoAndReturn(func(context.Context) ([]internal.VGData, string, bytes.Buffer, error) {
		return f.vgs, "vgs", bytes.Buffer{}, nil
	}).AnyTimes()
	f.mc.EXPECT().GetAllPVs(gomock.Any()).DoAndReturn(func(context.Context) ([]internal.PVData, string, bytes.Buffer, error) {
		var stderr bytes.Buffer
		if f.pvsWarning != nil {
			stderr.WriteString(f.pvsWarning())
		}
		return f.pvs, "pvs", stderr, f.pvsErr
	}).AnyTimes()
	return f
}

func (f *deletePVsFixture) removeVG() {
	f.vgs = nil
	f.pvs = []internal.PVData{{PVName: "/dev/sdb", PVUuid: "b"}, {PVName: "/dev/sdc", PVUuid: "foreign"}}
}

func (f *deletePVsFixture) reconcile(t *testing.T) controller.Result {
	t.Helper()
	lvg := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, f.r.cl.Get(t.Context(), client.ObjectKeyFromObject(f.lvg), lvg))
	result, err := f.r.Reconcile(t.Context(), controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: lvg})
	require.NoError(t, err)
	return result
}

func TestDeleteRetriesUdevAfterFinalization(t *testing.T) {
	for _, tc := range []struct {
		name        string
		persistent  bool
		wantSeconds []int
	}{
		{"transient", false, []int{0, 5}},
		{"persistent", true, []int{0, 5, 15, 35, 75, 155}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newDeletePVsFixture(t)
				f.mc.EXPECT().RemoveVG(thinPoolTestVG).DoAndReturn(func(string) (string, error) {
					f.removeVG()
					return "vgremove", nil
				})
				f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", nil)
				var calls []int
				start := time.Now()
				f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).DoAndReturn(func(context.Context, []string) (string, error) {
					calls = append(calls, int(time.Since(start)/time.Second))
					if tc.persistent || len(calls) == 1 {
						return "udevadm", errors.New("udevadm failed")
					}
					return "udevadm", nil
				}).AnyTimes()

				startUdevRetries(t, f.r)
				f.reconcile(t)
				f.expectDeleted(t)
				require.Len(t, calls, 1)
				synctest.Wait()
				time.Sleep(10 * time.Minute)
				synctest.Wait()
				require.Equal(t, tc.wantSeconds, calls)
				require.Empty(t, f.r.udevRetries.pending)
			})
		})
	}
}

func TestDeleteRetriesPVRemove(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "pvremove failed"
		if restart {
			name = "restart after vgremove"
		}
		t.Run(name, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			f.mc.EXPECT().RemoveVG(thinPoolTestVG).DoAndReturn(func(string) (string, error) {
				assert.Equal(t, []releasingPV{{PVUuid: "b", BlockDevice: "bd-b", VGRemoval: vgRemovalPending}}, f.stored(t).Status.ReleasingPhysicalVolumes)
				assert.Contains(t, f.condition(t).Message, "Physical Volume")
				f.removeVG()
				if restart {
					panic("agent stopped")
				}
				return "vgremove", nil
			})
			if restart {
				require.PanicsWithValue(t, "agent stopped", func() { f.reconcile(t) })
				newCache := cache.New()
				f.r = NewReconciler(f.r.cl, UncachedReader{Reader: f.r.cl}, f.r.log, f.r.metrics, newCache, f.mc, f.rec, f.r.cfg, NewPoolStatusSource(newCache, &thinpoolusage.Store{}))
			} else {
				f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", errors.New("device busy"))
				f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
				assert.Positive(t, f.reconcile(t).RequeueAfter)
				assert.Contains(t, f.condition(t).Message, "device busy")
			}
			got := &v1alpha1.LVMVolumeGroup{}
			key := client.ObjectKeyFromObject(f.lvg)
			require.NoError(t, f.r.cl.Get(t.Context(), key, got))
			assert.Contains(t, got.Finalizers, internal.SdsNodeConfiguratorFinalizer)
			require.Len(t, got.Status.ReleasingPhysicalVolumes, 1)
			assert.False(t, got.Status.ReleasingPhysicalVolumes[0].RemovedFromVG)
			if restart {
				f.updateBD(t, func(bd *v1alpha1.BlockDevice) { bd.Status.VGUuid = "vg-uuid" })
			} else {
				assert.Equal(t, vgRemoved, got.Status.ReleasingPhysicalVolumes[0].VGRemoval)
			}
			f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", nil)
			f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
			f.reconcile(t)
			assert.True(t, apierrors.IsNotFound(f.r.cl.Get(t.Context(), key, got)))
		})
	}
}

func (f *deletePVsFixture) stored(t *testing.T) *v1alpha1.LVMVolumeGroup {
	t.Helper()
	got := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, f.r.cl.Get(t.Context(), client.ObjectKeyFromObject(f.lvg), got))
	return got
}

func (f *deletePVsFixture) expectDeleted(t *testing.T) {
	t.Helper()
	assert.True(t, apierrors.IsNotFound(f.r.cl.Get(t.Context(), client.ObjectKeyFromObject(f.lvg), &v1alpha1.LVMVolumeGroup{})))
}

func (f *deletePVsFixture) expectGivenUp(t *testing.T, reason string) {
	t.Helper()
	f.expectDeleted(t)
	events := drainEvents(f.rec)
	require.Len(t, events, 1)
	assert.Contains(t, events[0], eventReasonReleaseGivenUp)
	assert.Contains(t, events[0], "Physical Volume b of the BlockDevice bd-b")
	assert.Contains(t, events[0], reason)
}

func (f *deletePVsFixture) expectWipe(path string) {
	f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{path}).Return("pvremove", nil)
	f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{path}).Return("udevadm", nil)
}

func (f *deletePVsFixture) startWithoutVGUUID(t *testing.T, tags string) {
	t.Helper()
	f.lvg.Status.VGUuid = ""
	require.NoError(t, f.r.cl.Status().Update(t.Context(), f.lvg))
	f.vgs[0].VGTags = tags
	f.r.sdsCache.StoreVGs(f.vgs, bytes.Buffer{})
}

func TestDeleteRetriesVGRemoveWithoutInitialUUID(t *testing.T) {
	for _, tags := range []string{"", internal.LVMTags[0]} {
		t.Run("tags="+tags, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			f.startWithoutVGUUID(t, tags)
			f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) {
				got := f.stored(t)
				assert.Equal(t, "vg-uuid", got.Status.VGUuid)
				assert.Equal(t, []releasingPV{{PVUuid: "b", BlockDevice: "bd-b", VGRemoval: vgRemovalPending}}, got.Status.ReleasingPhysicalVolumes)
			}).Return("vgremove", errors.New("temporary vgremove failure"))
			require.Positive(t, f.reconcile(t).RequeueAfter)
			require.Contains(t, f.condition(t).Message, "temporary vgremove failure")

			d := NewDiscoverer(f.r.cl, UncachedReader{Reader: f.r.cl}, f.r.log, f.r.metrics, f.r.sdsCache, f.mc, nil, DiscovererConfig{NodeName: f.r.cfg.NodeName}, NewPoolStatusSource(f.r.sdsCache, &thinpoolusage.Store{}))
			current := f.stored(t)
			lvgs := map[string]v1alpha1.LVMVolumeGroup{thinPoolTestVG: *current}
			candidates, err := d.ReconcileUnhealthyLVMVolumeGroups(t.Context(), nil, lvgs)
			require.NoError(t, err)
			assert.Empty(t, candidates)
			require.NoError(t, d.lvgCl.UpdateLVGConditionIfNeeded(t.Context(), current, v1.ConditionFalse, internal.TypeVGReady, "NoBlockDevices", "late scan"))

			newCache := cache.New()
			f.r = NewReconciler(f.r.cl, UncachedReader{Reader: f.r.cl}, f.r.log, f.r.metrics, newCache, f.mc, f.rec, f.r.cfg, NewPoolStatusSource(newCache, &thinpoolusage.Store{}))
			f.r.sdsCache.StoreVGs(f.vgs, bytes.Buffer{})
			f.r.sdsCache.StorePVs(f.pvs, bytes.Buffer{})
			f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) { f.removeVG() }).Return("vgremove", nil)
			f.expectWipe("/dev/sdb")
			if f.reconcile(t).RequeueAfter > 0 {
				t.Fatalf("retry held: %s", f.condition(t).Message)
			}
			f.expectDeleted(t)
		})
	}
}

func TestDeletePinsVGIdentityAcrossDiscovery(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.startWithoutVGUUID(t, "")
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Return("vgremove", errors.New("temporary failure"))
	require.Positive(t, f.reconcile(t).RequeueAfter)
	f.updateBD(t, func(bd *v1alpha1.BlockDevice) {
		bd.Status.VGUuid = "vg-uuid"
		bd.Status.ActualVGNameOnTheNode = ""
	})
	assert.Contains(t, f.r.lostDiskSign(t.Context(), f.stored(t)), "disconnected")

	d := NewDiscoverer(f.r.cl, UncachedReader{Reader: f.r.cl}, f.r.log, f.r.metrics, f.r.sdsCache, f.mc, nil, DiscovererConfig{NodeName: f.r.cfg.NodeName}, NewPoolStatusSource(f.r.sdsCache, &thinpoolusage.Store{}))
	lvgs := map[string]v1alpha1.LVMVolumeGroup{thinPoolTestVG: *f.stored(t)}
	replacement := internal.LVMVolumeGroupCandidate{ActualVGNameOnTheNode: thinPoolTestVG, VGUUID: "replacement"}
	candidates, err := d.ReconcileUnhealthyLVMVolumeGroups(t.Context(), []internal.LVMVolumeGroupCandidate{replacement}, lvgs)
	require.NoError(t, err)
	assert.Empty(t, candidates, "the discoverer must not publish the replacement under the old name")
	assert.Equal(t, "vg-uuid", f.stored(t).Status.VGUuid)
}

func TestDeleteStillRefusesVGWhoseTagWasRemovedAfterPending(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.startWithoutVGUUID(t, internal.LVMTags[0])
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Return("vgremove", errors.New("temporary failure"))
	require.Positive(t, f.reconcile(t).RequeueAfter)
	f.vgs[0].VGTags = ""
	require.ErrorContains(t, f.r.confirmVGOnNode(t.Context(), f.stored(t), &f.vgs[0]), "taken back")
}

func TestDeleteRequiresStoredVGUUID(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.startWithoutVGUUID(t, "")
	f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			pruned := obj.(*v1alpha1.LVMVolumeGroup).DeepCopy()
			require.Equal(t, "vg-uuid", pruned.Status.VGUuid)
			require.Equal(t, vgRemovalPending, pruned.Status.ReleasingPhysicalVolumes[0].VGRemoval)
			pruned.Status.VGUuid = ""
			return c.SubResource(sub).Update(ctx, pruned, opts...)
		},
	})
	require.Positive(t, f.reconcile(t).RequeueAfter)
	assert.Contains(t, f.condition(t).Message, "did not store")
	assert.Contains(t, f.stored(t).Finalizers, internal.SdsNodeConfiguratorFinalizer)
}

func TestDeleteNeverOverwritesVGUUID(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.lvg.Status.VGUuid = "another"
	require.NoError(t, f.r.cl.Status().Update(t.Context(), f.lvg))
	require.ErrorContains(t, f.r.recordVGRemoval(t.Context(), f.lvg, &f.vgs[0]), "UUID")
	assert.Equal(t, "another", f.stored(t).Status.VGUuid)
}

func TestPendingVGRemovalWithReusedName(t *testing.T) {
	for _, uuid := range []string{"vg-uuid", ""} {
		t.Run("recorded UUID="+uuid, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			require.NoError(t, f.r.recordVGRemoval(t.Context(), f.lvg, &f.vgs[0]))
			f.removeVG()
			f.vgs = []internal.VGData{{VGName: thinPoolTestVG, VGUUID: "replacement"}}
			f.pvs[1].VGName, f.pvs[1].VGUuid = thinPoolTestVG, "replacement"
			f.r.sdsCache.StoreVGs(f.vgs, bytes.Buffer{})
			f.r.sdsCache.StorePVs(f.pvs, bytes.Buffer{})
			if uuid == "" {
				f.lvg.Status.VGUuid = ""
				require.NoError(t, f.r.cl.Status().Update(t.Context(), f.lvg))
				assert.Positive(t, f.reconcile(t).RequeueAfter)
				assert.Contains(t, f.condition(t).Message, "UUID")
				assert.Contains(t, f.stored(t).Finalizers, internal.SdsNodeConfiguratorFinalizer)
				return
			}
			f.expectWipe("/dev/sdb")
			f.reconcile(t)
			f.expectDeleted(t)
		})
	}
}

func TestDeleteKeepsFinalizerOnFirstUpdateWithUnfinishedPV(t *testing.T) {
	f := newDeletePVsFixture(t)
	require.NoError(t, f.r.recordVGRemoval(t.Context(), f.lvg, &f.vgs[0]))
	removed, err := f.r.removeLVGFinalizerIfExist(t.Context(), f.lvg)
	require.Error(t, err)
	assert.False(t, removed)
	assert.Contains(t, f.stored(t).Finalizers, internal.SdsNodeConfiguratorFinalizer)
}

func TestDeleteResolvesDeviceAliases(t *testing.T) {
	for _, tc := range []struct{ bd, pv, target string }{
		{"/dev/dm-3", "/dev/mapper/mpatha", "/dev/dm-3"},
		{"/dev/disk/by-id/disk", "/dev/dm-3", "/dev/dm-3"},
		{"/dev/dm-3", "/dev/mapper/unreadable", ""},
		{"/dev/dm-3", "/dev/mapper/other", "/dev/dm-4"},
	} {
		t.Run(tc.pv, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			f.updateBD(t, func(bd *v1alpha1.BlockDevice) { bd.Status.Path = tc.bd })
			f.pvs[0].PVName = tc.pv
			f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) {
				f.removeVG()
				f.pvs[0].PVName = tc.pv
			}).Return("vgremove", nil)
			f.r.resolver = func(_ context.Context, path string) (string, error) {
				if path == "/dev/dm-3" {
					return path, nil
				}
				if tc.target == "" {
					return "", errors.New("unavailable")
				}
				return tc.target, nil
			}
			switch tc.target {
			case "":
				assert.Positive(t, f.reconcile(t).RequeueAfter)
				assert.Contains(t, f.condition(t).Message, "resolve")
				assert.Contains(t, f.stored(t).Finalizers, internal.SdsNodeConfiguratorFinalizer)
			case "/dev/dm-4":
				f.reconcile(t)
				f.expectGivenUp(t, "different")
			default:
				f.expectWipe(tc.pv)
				f.reconcile(t)
				f.expectDeleted(t)
			}
		})
	}
}

func TestDeleteDuplicatePVWarning(t *testing.T) {
	for _, tc := range []struct {
		name, warning string
		read          int
	}{
		{"before vgremove", "  WARNING: Not using device /dev/sdc for PV b.\n", 1},
		{"after vgremove", "  WARNING: PV b prefers device /dev/sdb because device was seen first.\n", 2},
		{"last read", "  WARNING: Not using device /dev/sdc for PV b.\n", 3},
		{"unrelated", "  WARNING: Not using device /dev/sdc for PV bb.\n  WARNING: PV bb prefers device /dev/sdd because device was seen first.\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			reads := 0
			f.pvsWarning = func() string {
				reads++
				if tc.read == 0 || tc.read == reads {
					return tc.warning
				}
				return ""
			}
			f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) { f.removeVG() }).Return("vgremove", nil)
			if tc.read == 0 {
				f.expectWipe("/dev/sdb")
				f.reconcile(t)
				f.expectDeleted(t)
				return
			}
			f.reconcile(t)
			f.expectGivenUp(t, "duplicate")
		})
	}
}

func TestDuplicateCannotProveRemovalOfDisconnectedVG(t *testing.T) {
	f := newDeletePVsFixture(t)
	require.NoError(t, f.r.recordVGRemoval(t.Context(), f.lvg, &f.vgs[0]))
	f.removeVG()
	f.updateBD(t, func(bd *v1alpha1.BlockDevice) { bd.Status.VGUuid = "vg-uuid" })
	f.pvsWarning = func() string { return "WARNING: Not using device /dev/sdc for PV b.\n" }
	require.Positive(t, f.reconcile(t).RequeueAfter)
	assert.Contains(t, f.condition(t).Message, "disconnected")
	f.pvsWarning = nil
	f.updateBD(t, func(bd *v1alpha1.BlockDevice) { bd.Status.VGUuid = "" })
	f.reconcile(t)
	f.expectGivenUp(t, "duplicate")
}

func TestDeleteAfterOldControllerDropsVGRemoval(t *testing.T) {
	for _, phase := range []string{vgRemovalPending, vgRemoved} {
		t.Run(phase, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) {
				f.removeVG()
				if phase == vgRemovalPending {
					panic("agent stopped")
				}
			}).Return("vgremove", nil)
			if phase == vgRemovalPending {
				require.PanicsWithValue(t, "agent stopped", func() { f.reconcile(t) })
			} else {
				f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", errPVRemove)
				f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
				require.Positive(t, f.reconcile(t).RequeueAfter)
			}
			old := f.stored(t)
			require.Len(t, old.Status.ReleasingPhysicalVolumes, 1)
			require.Equal(t, phase, old.Status.ReleasingPhysicalVolumes[0].VGRemoval)
			old.Status.ReleasingPhysicalVolumes[0].VGRemoval = ""
			require.NoError(t, f.r.cl.Status().Update(t.Context(), old))
			newCache := cache.New()
			f.r = NewReconciler(f.r.cl, UncachedReader{Reader: f.r.cl}, f.r.log, f.r.metrics, newCache, f.mc, f.rec, f.r.cfg, NewPoolStatusSource(newCache, &thinpoolusage.Store{}))
			f.mc.EXPECT().GetAllLVs(gomock.Any()).Return(nil, "lvs", bytes.Buffer{}, nil)
			f.reconcile(t)
			f.expectGivenUp(t, "leaves its label")
		})
	}
}

func (f *deletePVsFixture) updateBD(t *testing.T, change func(*v1alpha1.BlockDevice)) {
	t.Helper()
	bd := &v1alpha1.BlockDevice{}
	require.NoError(t, f.r.cl.Get(t.Context(), client.ObjectKey{Name: "bd-b"}, bd))
	change(bd)
	require.NoError(t, f.r.cl.Update(t.Context(), bd))
}

func TestDeleteRequiresStoredPVRecords(t *testing.T) {
	for _, mode := range []string{"write failed", "old CRD pruned field", "PV has no UUID", "VG UUID changed"} {
		t.Run(mode, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			switch mode {
			case "PV has no UUID":
				f.pvs[0].PVUuid = ""
			case "VG UUID changed":
				f.pvs[0].VGUuid = "another"
			default:
				f.r.cl = interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{
					SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
						if mode == "write failed" {
							return errors.New("API unavailable")
						}
						pruned := obj.(*v1alpha1.LVMVolumeGroup).DeepCopy()
						pruned.Status.ReleasingPhysicalVolumes[0].VGRemoval = ""
						return c.SubResource(sub).Update(ctx, pruned, opts...)
					},
				})
			}
			assert.Positive(t, f.reconcile(t).RequeueAfter)
			assert.Contains(t, f.condition(t).Message, "before vgremove")
			assert.Contains(t, f.stored(t).Finalizers, internal.SdsNodeConfiguratorFinalizer)
		})
	}
}

func TestFailedVGRemoveNeverAuthorizesAWipeWhileTheVGExists(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Return("vgremove", errors.New("vgremove failed"))
	assert.Positive(t, f.reconcile(t).RequeueAfter)
	assert.Contains(t, f.condition(t).Message, "vgremove failed")
	require.Len(t, f.stored(t).Status.ReleasingPhysicalVolumes, 1)
	// Someone else took the PV out. Even though the cache still has it in
	// this VG, neither command may now run.
	f.pvs[0].VGName, f.pvs[0].VGUuid = "", ""
	assert.Positive(t, f.reconcile(t).RequeueAfter)
	assert.Contains(t, f.condition(t).Message, "no Physical Volumes")
}

func TestDeleteWaitsForLivePVsAndIgnoresAStaleUID(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) {
		f.removeVG()
		f.pvsErr = errors.New("pvs failed")
	}).Return("vgremove", nil)
	for range 2 {
		assert.Positive(t, f.reconcile(t).RequeueAfter)
		assert.Contains(t, f.condition(t).Message, "pvs failed")
		assert.Contains(t, f.stored(t).Finalizers, internal.SdsNodeConfiguratorFinalizer)
	}
	f.pvsErr = nil
	stale := f.stored(t)
	stale.UID = "other"
	_, err := f.r.Reconcile(t.Context(), controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: stale})
	require.NoError(t, err)
	assert.Len(t, f.stored(t).Status.ReleasingPhysicalVolumes, 1)
	f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", nil)
	f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
	assert.Zero(t, f.reconcile(t).RequeueAfter)
}

func TestDeleteDoesNotMistakeALostVGForASuccessfulVGRemove(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Return("vgremove", errors.New("vgremove failed"))
	assert.Positive(t, f.reconcile(t).RequeueAfter)
	f.vgs, f.pvs = nil, nil
	f.updateBD(t, func(bd *v1alpha1.BlockDevice) { bd.Status.VGUuid = "vg-uuid" })
	assert.Positive(t, f.reconcile(t).RequeueAfter)
	assert.Contains(t, f.condition(t).Message, "disconnected")
	assert.Contains(t, f.stored(t).Finalizers, internal.SdsNodeConfiguratorFinalizer)
}

func TestDeleteGivesUpChangedOrMissingPVs(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *deletePVsFixture){
		"another VG":                    func(_ *testing.T, f *deletePVsFixture) { f.pvs[0].VGName = "another" },
		"VG UUID only":                  func(_ *testing.T, f *deletePVsFixture) { f.pvs[0].VGUuid = "other" },
		"another UUID at the same path": func(_ *testing.T, f *deletePVsFixture) { f.pvs[0].PVUuid = "new" },
		"duplicate UUID":                func(_ *testing.T, f *deletePVsFixture) { f.pvs[1].PVUuid = "b" },
		"missing disk": func(t *testing.T, f *deletePVsFixture) {
			f.pvs = nil
			f.updateBD(t, func(bd *v1alpha1.BlockDevice) {
				bd.Status.VGUuid = "vg-uuid"
				bd.Status.Conditions = []v1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Status: v1.ConditionTrue}}
			})
		},
		"missing BlockDevice": func(t *testing.T, f *deletePVsFixture) {
			require.NoError(t, f.r.cl.Delete(t.Context(), &v1alpha1.BlockDevice{ObjectMeta: v1.ObjectMeta{Name: "bd-b"}}))
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newDeletePVsFixture(t)
			stale := f.lvg.DeepCopy()
			f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) { f.removeVG() }).Return("vgremove", nil)
			f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", errPVRemove)
			f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
			assert.Positive(t, f.reconcile(t).RequeueAfter)
			change(t, f)
			_, err := f.r.Reconcile(t.Context(), controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: stale})
			require.NoError(t, err)
			assert.True(t, apierrors.IsNotFound(f.r.cl.Get(t.Context(), client.ObjectKeyFromObject(f.lvg), f.lvg)))
			events := drainEvents(f.rec)
			require.Len(t, events, 1)
			assert.Contains(t, events[0], eventReasonReleaseGivenUp)
		})
	}
}

func TestDeletePartialVG(t *testing.T) {
	f := newDeletePVsFixture(t)
	f.pvs = append(f.pvs, internal.PVData{PVName: "[unknown]", PVUuid: "lost", VGName: thinPoolTestVG, VGUuid: "vg-uuid"})
	f.mc.EXPECT().RemoveVG(thinPoolTestVG).Do(func(string) {
		assert.Len(t, f.stored(t).Status.ReleasingPhysicalVolumes, 2)
		f.removeVG()
	}).Return("vgremove", nil)
	f.mc.EXPECT().RemovePV(thinPoolTestVG, []string{"/dev/sdb"}).Return("pvremove", nil)
	f.mc.EXPECT().UdevadmTrigger(gomock.Any(), []string{"/dev/sdb"}).Return("udevadm", nil)
	assert.Zero(t, f.reconcile(t).RequeueAfter)
	events := drainEvents(f.rec)
	require.Len(t, events, 1)
	assert.Contains(t, events[0], "lost")
}

// v0.13.0 drops vgRemoval on decoding. Its vgreduce permission must stay false.
func TestVGRemovalRecordsOnRollback(t *testing.T) {
	for _, phase := range []string{vgRemovalPending, vgRemoved} {
		f := newReleaseFixture(t, true)
		f.takeOut()
		raw, err := json.Marshal(releasingPV{PVUuid: "pv-2", BlockDevice: "bd-2", VGRemoval: phase})
		require.NoError(t, err)
		var legacy struct {
			PVUuid        string `json:"pvUUID"`
			BlockDevice   string `json:"blockDevice"`
			RemovedFromVG bool   `json:"removedFromVG"`
		}
		require.NoError(t, json.Unmarshal(raw, &legacy))
		assert.False(t, legacy.RemovedFromVG)
		f.lvg.Status.ReleasingPhysicalVolumes = []releasingPV{{PVUuid: legacy.PVUuid, BlockDevice: legacy.BlockDevice, RemovedFromVG: legacy.RemovedFromVG}}
		require.NoError(t, f.r.cl.Status().Update(t.Context(), f.lvg))
		rec := f.restart()
		assert.False(t, f.r.finishReleases(t.Context(), f.lvg))
		assert.Empty(t, f.releasing(t))
		events := drainEvents(rec)
		require.Len(t, events, 1)
		assert.Contains(t, events[0], "vgreduce of the agent is not known to have succeeded")
	}
}
