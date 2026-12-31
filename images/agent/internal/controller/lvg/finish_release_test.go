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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/repository"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

var errPVRemove = errors.New("Can't open /dev/sdb exclusively. Mounted filesystem?")

// releasing reads the entries from the API server, as an agent just started does.
func (f *releaseFixture) releasing(t *testing.T) []releasingPV {
	t.Helper()
	got := &v1alpha1.LVMVolumeGroup{}
	require.NoError(t, f.r.cl.Get(context.Background(), client.ObjectKeyFromObject(f.lvg), got))
	f.lvg = got
	return got.Status.ReleasingPhysicalVolumes
}

// takeOut is what vgreduce does to the second disk.
func (f *releaseFixture) takeOut() {
	f.pvs[1].VGName, f.pvs[1].VGUuid, f.pvs[1].VGTags = "", "", ""
}

// restart makes a new agent that knows only what the API server and the node have.
func (f *releaseFixture) restart() *events.FakeRecorder {
	recorder := events.NewFakeRecorder(10)
	f.r = NewReconciler(f.r.cl, f.r.apiReader.(UncachedReader), logger.NewNop(), monitoring.GetMetrics(""), f.r.sdsCache, f.mc, recorder, f.r.cfg, NewPoolStatusSource(f.r.sdsCache, &thinpoolusage.Store{}))
	return recorder
}

func failedRelease(t *testing.T) *releaseFixture {
	t.Helper()
	f := newReleaseFixture(t, true)
	f.pass()
	f.later()
	gomock.InOrder(
		f.mc.EXPECT().ReduceVG(gomock.Any(), releaseVGName, "/dev/sdb").DoAndReturn(func(context.Context, string, string) (string, error) {
			assert.Equal(t, []releasingPV{{PVUuid: "pv-2", BlockDevice: "bd-2"}}, f.releasing(t), "recorded before vgreduce")
			f.takeOut()
			return "vgreduce", nil
		}),
		f.mc.EXPECT().RemovePV(releaseVGName, []string{"/dev/sdb"}).DoAndReturn(func(string, []string) (string, error) {
			assert.Equal(t, []releasingPV{{PVUuid: "pv-2", BlockDevice: "bd-2", RemovedFromVG: true}}, f.releasing(t), "recorded before pvremove")
			return "pvremove", errPVRemove
		}),
	)
	message, _ := f.pass()
	assert.Contains(t, message, "the agent retries")
	require.Len(t, f.releasing(t), 1)
	return f
}

func TestAFailedPVRemoveIsRetriedAfterARestart(t *testing.T) {
	ctx := context.Background()
	f := failedRelease(t)
	recorder := f.restart()

	f.mc.EXPECT().RemovePV(releaseVGName, []string{"/dev/sdb"}).Return("pvremove", errPVRemove)
	assert.True(t, f.r.finishReleases(ctx, f.lvg))
	assert.Equal(t, []releasingPV{{PVUuid: "pv-2", BlockDevice: "bd-2", RemovedFromVG: true, Message: errPVRemove.Error()}}, f.releasing(t))

	// The kernel may name the disk differently by then: the agent waits for the BlockDevice.
	f.pvs[1].PVName = "/dev/sdx"
	assert.True(t, f.r.finishReleases(ctx, f.lvg))
	assert.Contains(t, f.releasing(t)[0].Message, "/dev/sdx")
	f.updateLostBD(t, func(b *v1alpha1.BlockDevice) { b.Status.Path = "/dev/sdx" })
	f.mc.EXPECT().RemovePV(releaseVGName, []string{"/dev/sdx"}).Return("pvremove", nil)
	assert.False(t, f.r.finishReleases(ctx, f.lvg))
	assert.Empty(t, f.releasing(t))
	assert.Empty(t, recorder.Events)
}

func TestReconcileComesBackForAFailedPVRemove(t *testing.T) {
	ctx := context.Background()
	f := failedRelease(t)
	bd1 := f.bds["bd-1"]
	f.addBD(bd1)
	f.r.sdsCache.StorePVs(f.pvs, bytes.Buffer{})
	f.r.sdsCache.StoreVGs(f.vgs, bytes.Buffer{})
	f.lvg.Status.Nodes[0].Devices = f.lvg.Status.Nodes[0].Devices[:1]
	require.NoError(t, f.r.cl.Status().Update(ctx, f.lvg))

	f.mc.EXPECT().RemovePV(releaseVGName, []string{"/dev/sdb"}).Return("pvremove", errPVRemove)
	res, err := f.r.Reconcile(ctx, controller.ReconcileRequest[*v1alpha1.LVMVolumeGroup]{Object: f.lvg})
	require.NoError(t, err)
	assert.Positive(t, res.RequeueAfter)
	assert.LessOrEqual(t, res.RequeueAfter, releaseConfirmWindow)
}

// None of these may run pvremove: the mock fails the test on it.
func TestADiskThatIsNotAsTheAgentLeftItIsNotWiped(t *testing.T) {
	bd := func(mutate func(*v1alpha1.BlockDevice)) func(*testing.T, *releaseFixture) {
		return func(t *testing.T, f *releaseFixture) { f.updateLostBD(t, mutate) }
	}
	for name, tc := range map[string]struct {
		change func(*testing.T, *releaseFixture)
		// event is a part of the reason given; without it the disk needs no wiping.
		event string
		kept  bool
	}{
		"another Volume Group": {change: func(_ *testing.T, f *releaseFixture) { f.pvs[1].VGName, f.pvs[1].VGUuid = "other", "other-uuid" }, event: "it is in VG other"},
		"back in its Volume Group": {change: func(_ *testing.T, f *releaseFixture) {
			f.pvs[1].VGName, f.pvs[1].VGUuid = releaseVGName, releaseVGUuid
		}},
		"a new Physical Volume":       {change: func(_ *testing.T, f *releaseFixture) { f.pvs[1].PVUuid = "pv-new" }},
		"no Physical Volume":          {change: func(_ *testing.T, f *releaseFixture) { f.pvs = f.pvs[:1] }},
		"two with the UUID":           {change: func(_ *testing.T, f *releaseFixture) { f.pvs = append(f.pvs, f.pvs[1]) }, event: "several Physical Volumes"},
		"another UUID in BlockDevice": {change: bd(func(b *v1alpha1.BlockDevice) { b.Status.PVUuid = "pv-new" }), event: "Physical Volume pv-new"},
		"another signature":           {change: bd(func(b *v1alpha1.BlockDevice) { b.Status.FsType = "ext4" }), event: "ext4 signature"},
		"an unknown signature":        {change: bd(func(b *v1alpha1.BlockDevice) { b.Status.FsType = "" }), kept: true},
		"another node":                {change: bd(func(b *v1alpha1.BlockDevice) { b.Status.NodeName = "other" }), event: "on the node other"},
		"a selected BlockDevice":      {change: bd(func(b *v1alpha1.BlockDevice) { b.Labels["pool"] = "a" }), event: "matches the blockDeviceSelector"},
		"a missing disk": {change: bd(func(b *v1alpha1.BlockDevice) {
			b.Status.Conditions = []v1.Condition{{Type: v1alpha1.BlockDeviceConditionMissing, Status: v1.ConditionTrue}}
		}), event: "gone from the node"},
		"a deleted BlockDevice": {change: func(t *testing.T, f *releaseFixture) {
			require.NoError(t, f.api.Delete(context.Background(), &v1alpha1.BlockDevice{ObjectMeta: v1.ObjectMeta{Name: "bd-2"}}))
		}, event: "does not exist"},
		"a second path": {change: func(_ *testing.T, f *releaseFixture) {
			f.addBD(v1alpha1.BlockDevice{ObjectMeta: v1.ObjectMeta{Name: "bd-3"}, Status: v1alpha1.BlockDeviceStatus{NodeName: "test_node", PVUuid: "pv-2"}})
		}, event: "bd-3"},
		"the option turned off": {change: func(t *testing.T, f *releaseFixture) {
			// Turned off right now: the object the pass has got does not know it.
			got := f.lvg.DeepCopy()
			got.Spec.ReleaseEmptyBlockDevices = false
			require.NoError(t, f.r.cl.Update(context.Background(), got))
		}, event: "is off"},
		"no tag on the Volume Group": {change: func(_ *testing.T, f *releaseFixture) { f.vgs[0].VGTags = "" }, event: "with the tag"},
		"no Volume Group":            {change: func(_ *testing.T, f *releaseFixture) { f.vgs = nil }, event: "with the tag"},
		"an unreadable LVM":          {change: func(_ *testing.T, f *releaseFixture) { f.pvsErr = errors.New("pvs: exit status 5") }, kept: true},
	} {
		t.Run(name, func(t *testing.T) {
			f := failedRelease(t)
			recorder := f.restart()
			tc.change(t, f)

			assert.Equal(t, tc.kept, f.r.finishReleases(context.Background(), f.lvg))
			assert.Equal(t, tc.kept, len(f.releasing(t)) == 1)
			select {
			case event := <-recorder.Events:
				require.NotEmpty(t, tc.event, event)
				assert.Contains(t, event, tc.event)
			default:
				assert.Empty(t, tc.event)
			}
		})
	}
}

func TestAFailedVGReduceLeavesNoRecord(t *testing.T) {
	f := newReleaseFixture(t, true)
	f.pass()
	f.later()
	f.mc.EXPECT().ReduceVG(gomock.Any(), releaseVGName, "/dev/sdb").Return("vgreduce", errors.New("vgreduce: exit status 5"))
	f.pass()
	assert.Empty(t, f.releasing(t))
}

type endedLater struct{ succeeded bool }

func (e endedLater) Error() string   { return utils.ErrLVMChangePending.Error() }
func (e endedLater) Unwrap() error   { return utils.ErrLVMChangePending }
func (e endedLater) Succeeded() bool { return e.succeeded }

// The disk is out of the Volume Group once the command has ended, but only the outcome
// of the command tells whether it was the one to take it out.
func TestAVGReduceLeftRunningCountsOnlyIfItSucceeded(t *testing.T) {
	for name, succeeded := range map[string]bool{"succeeded": true, "failed": false} {
		t.Run(name, func(t *testing.T) {
			f := newReleaseFixture(t, true)
			recorder := events.NewFakeRecorder(10)
			f.r.recorder = recorder
			f.pass()
			f.later()
			f.mc.EXPECT().ReduceVG(gomock.Any(), releaseVGName, "/dev/sdb").Return("vgreduce", endedLater{succeeded})
			f.pass()
			require.Len(t, f.releasing(t), 1)

			f.takeOut()
			if succeeded {
				f.mc.EXPECT().RemovePV(releaseVGName, []string{"/dev/sdb"}).Return("pvremove", nil)
			}
			assert.False(t, f.r.finishReleases(context.Background(), f.lvg))
			assert.Empty(t, f.releasing(t))
			if !succeeded {
				assert.Contains(t, <-recorder.Events, "not known to have succeeded")
			}
			assert.Empty(t, recorder.Events)
		})
	}
}

// The last look before pvremove finds the disk in another Volume Group.
func TestADiskTakenRightBeforePVRemoveIsGivenUp(t *testing.T) {
	ctx := context.Background()
	f := failedRelease(t)
	recorder := f.restart()
	reads := 0
	f.beforePVs = func() {
		if reads++; reads == 2 {
			f.pvs[1].VGName, f.pvs[1].VGUuid = "other", "other-uuid"
		}
	}
	assert.False(t, f.r.finishReleases(ctx, f.lvg))
	assert.Equal(t, 2, reads)
	assert.Empty(t, f.releasing(t))
	assert.Contains(t, <-recorder.Events, "without a Volume Group any more")
}

func TestNothingIsRemovedWithoutARecord(t *testing.T) {
	f := newReleaseFixture(t, true)
	f.pass()
	f.later()
	require.NoError(t, f.r.cl.Delete(context.Background(), f.lvg.DeepCopy()))

	message, _ := f.pass()
	assert.Contains(t, message, "nothing is removed")
}

// refuseStatus makes the API server refuse the next writes of the status.
func (f *releaseFixture) refuseStatus(refuse *bool) {
	f.r.lvgCl = repository.NewLVGClient(
		interceptor.NewClient(f.r.cl.(client.WithWatch), interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if *refuse {
					return errors.New("the API server does not answer")
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			},
		}), f.r.apiReader, logger.NewNop(), monitoring.GetMetrics(""), "test_node", ReconcilerName, nil)
}

func TestADiskGivenUpStaysSoWhenTheStatusCannotBeWritten(t *testing.T) {
	ctx := context.Background()
	f := failedRelease(t)
	recorder := f.restart()
	refuse := true
	f.refuseStatus(&refuse)

	f.pvs[1].VGName, f.pvs[1].VGUuid = "other", "other-uuid"
	assert.True(t, f.r.finishReleases(ctx, f.lvg))
	assert.Empty(t, recorder.Events, "not said until it is so")

	// The other Volume Group has let the disk go, which gives no right to wipe it.
	f.takeOut()
	refuse = false
	assert.False(t, f.r.finishReleases(ctx, f.lvg))
	assert.Empty(t, f.releasing(t))
	assert.Contains(t, <-recorder.Events, "it is in VG other")
}

func TestARecordTheAPIServerDoesNotHaveIsNoPermission(t *testing.T) {
	f := failedRelease(t)
	f.restart()
	stale := f.lvg.DeepCopy()
	f.lvg.Status.ReleasingPhysicalVolumes = nil
	require.NoError(t, f.r.cl.Status().Update(context.Background(), f.lvg))

	assert.False(t, f.r.finishReleases(context.Background(), stale))
}

func TestADiskSomebodyElseCouldHaveTakenOutIsNotWiped(t *testing.T) {
	ctx := context.Background()
	f := newReleaseFixture(t, true)
	require.NoError(t, f.r.rememberRelease(ctx, f.lvg, "bd-2", "pv-2"))
	recorder := f.restart()
	f.takeOut()

	assert.False(t, f.r.finishReleases(ctx, f.lvg))
	assert.Empty(t, f.releasing(t))
	assert.Contains(t, <-recorder.Events, "not known to have succeeded")
}

func TestADiskReplacedRightBeforePVRemoveIsNotWiped(t *testing.T) {
	want := internal.PVData{PVName: "/dev/sdb", PVUuid: "pv-2"}
	for name, change := range map[string]func(*releaseFixture){
		"another Physical Volume": func(f *releaseFixture) { f.pvs[1].PVUuid = "pv-new" },
		"another Volume Group":    func(f *releaseFixture) { f.pvs[1].VGName = "other" },
		"another path":            func(f *releaseFixture) { f.pvs[1].PVName = "/dev/sdx" },
		"no Physical Volume":      func(f *releaseFixture) { f.pvs = f.pvs[:1] },
		"an unreadable LVM":       func(f *releaseFixture) { f.pvsErr = errors.New("pvs: exit status 5") },
	} {
		t.Run(name, func(t *testing.T) {
			f := newReleaseFixture(t, true)
			f.takeOut()
			change(f)
			require.Error(t, f.r.wipeReleasedPV(context.Background(), releaseVGName, want))
		})
	}
}
