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

package bd

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	errors2 "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/conditions"
	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

//go:embed testdata/lsblk_output.json
var testLsblkOutput []byte

func setupDiscoverer() *Discoverer {
	opts := DiscovererConfig{
		NodeName:  "test-node",
		MachineID: "test-id",
	}
	cl := test_utils.NewFakeClient()
	metrics := monitoring.GetMetrics(opts.NodeName)
	log, _ := logger.NewLogger("1")
	sdsCache := cache.New()

	d := NewDiscoverer(cl, log, metrics, sdsCache, opts)
	// The machine running the tests may have LUNs of its own.
	d.scsiTargetOf = func(string) (string, error) { return "", nil }
	return d
}

func TestBlockDeviceCtrl(t *testing.T) {
	ctx := context.Background()

	t.Run("GetAPIBlockDevices", func(t *testing.T) {
		t.Run("bds_exist_match_labels_and_expressions_return_bds", func(t *testing.T) {
			const (
				name1    = "name1"
				name2    = "name2"
				name3    = "name3"
				hostName = "test-host"
			)

			d := setupDiscoverer()

			bds := []v1alpha1.BlockDevice{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name1,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name1,
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name2,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name2,
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name3,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name3,
						},
					},
				},
			}

			for _, bd := range bds {
				err := d.cl.Create(ctx, &bd)
				if err != nil {
					t.Error(err)
				}
			}

			defer func() {
				for _, bd := range bds {
					err := d.cl.Delete(ctx, &bd)
					if err != nil {
						t.Error(err)
					}
				}
			}()

			lvg := &v1alpha1.LVMVolumeGroup{
				Spec: v1alpha1.LVMVolumeGroupSpec{
					BlockDeviceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{
							"kubernetes.io/hostname": hostName,
						},
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{
								Key:      "kubernetes.io/metadata.name",
								Operator: metav1.LabelSelectorOpIn,
								Values:   []string{name1, name2},
							},
						},
					},
				},
			}

			actualBd, err := d.bdCl.GetAPIBlockDevices(ctx, DiscovererName, lvg.Spec.BlockDeviceSelector)
			if assert.NoError(t, err) {
				assert.Equal(t, 2, len(actualBd))

				_, ok := actualBd[name1]
				assert.True(t, ok)
				_, ok = actualBd[name2]
				assert.True(t, ok)
				_, ok = actualBd[name3]
				assert.False(t, ok)
			}
		})

		t.Run("bds_exist_only_match_labels_return_bds", func(t *testing.T) {
			const (
				name1    = "name11"
				name2    = "name22"
				name3    = "name33"
				hostName = "test-host"
			)

			d := setupDiscoverer()

			bds := []v1alpha1.BlockDevice{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name1,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name1,
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name2,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name2,
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name3,
						Labels: map[string]string{
							"kubernetes.io/hostname":      "other-host",
							"kubernetes.io/metadata.name": name3,
						},
					},
				},
			}

			for _, bd := range bds {
				err := d.cl.Create(ctx, &bd)
				if err != nil {
					t.Error(err)
				}
			}

			defer func() {
				for _, bd := range bds {
					err := d.cl.Delete(ctx, &bd)
					if err != nil {
						t.Error(err)
					}
				}
			}()

			lvg := &v1alpha1.LVMVolumeGroup{
				Spec: v1alpha1.LVMVolumeGroupSpec{
					BlockDeviceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"kubernetes.io/hostname": hostName},
					},
				},
			}

			actualBd, err := d.bdCl.GetAPIBlockDevices(ctx, DiscovererName, lvg.Spec.BlockDeviceSelector)
			if assert.NoError(t, err) {
				assert.Equal(t, 2, len(actualBd))

				_, ok := actualBd[name1]
				assert.True(t, ok)
				_, ok = actualBd[name2]
				assert.True(t, ok)
				_, ok = actualBd[name3]
				assert.False(t, ok)
			}
		})

		t.Run("bds_exist_only_match_expressions_return_bds", func(t *testing.T) {
			const (
				name1    = "name111"
				name2    = "name222"
				name3    = "name333"
				hostName = "test-host"
			)

			d := setupDiscoverer()

			bds := []v1alpha1.BlockDevice{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name1,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name1,
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name2,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name2,
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name: name3,
						Labels: map[string]string{
							"kubernetes.io/hostname":      hostName,
							"kubernetes.io/metadata.name": name3,
						},
					},
				},
			}

			for _, bd := range bds {
				err := d.cl.Create(ctx, &bd)
				if err != nil {
					t.Error(err)
				}
			}

			defer func() {
				for _, bd := range bds {
					err := d.cl.Delete(ctx, &bd)
					if err != nil {
						t.Error(err)
					}
				}
			}()

			lvg := &v1alpha1.LVMVolumeGroup{
				Spec: v1alpha1.LVMVolumeGroupSpec{
					BlockDeviceSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{
								Key:      "kubernetes.io/metadata.name",
								Operator: metav1.LabelSelectorOpIn,
								Values:   []string{name1, name2},
							},
						},
					},
				},
			}

			actualBd, err := d.bdCl.GetAPIBlockDevices(ctx, DiscovererName, lvg.Spec.BlockDeviceSelector)
			if assert.NoError(t, err) {
				assert.Equal(t, 2, len(actualBd))
				_, ok := actualBd[name1]
				assert.True(t, ok)
				_, ok = actualBd[name2]
				assert.True(t, ok)
				_, ok = actualBd[name3]
				assert.False(t, ok)
			}
		})
	})

	t.Run("shouldDeleteBlockDevice", func(t *testing.T) {
		t.Run("returns_true", func(t *testing.T) {
			bd := v1alpha1.BlockDevice{
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: true,
				},
			}
			actual := map[string]struct{}{}

			assert.True(t, shouldDeleteBlockDevice(bd, actual, "node"))
		})

		t.Run("returns_false_cause_of_dif_node", func(t *testing.T) {
			bd := v1alpha1.BlockDevice{
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: true,
				},
			}
			actual := map[string]struct{}{}

			assert.False(t, shouldDeleteBlockDevice(bd, actual, "dif-node"))
		})

		t.Run("returns_false_cause_of_not_consumable", func(t *testing.T) {
			bd := v1alpha1.BlockDevice{
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: false,
				},
			}
			actual := map[string]struct{}{}

			assert.False(t, shouldDeleteBlockDevice(bd, actual, "node"))
		})

		t.Run("returns_false_cause_of_not_deprecated", func(t *testing.T) {
			const name = "test"
			bd := v1alpha1.BlockDevice{
				ObjectMeta: metav1.ObjectMeta{
					Name: name,
				},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: true,
				},
			}
			actual := map[string]struct{}{
				name: {},
			}

			assert.False(t, shouldDeleteBlockDevice(bd, actual, "node"))
		})
	})

	t.Run("isMissingBlockDeviceCandidate", func(t *testing.T) {
		t.Run("returns_true", func(t *testing.T) {
			bd := v1alpha1.BlockDevice{
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: false,
				},
			}
			actual := map[string]struct{}{}

			assert.True(t, isMissingBlockDeviceCandidate(bd, actual, "node"))
		})

		t.Run("returns_false_cause_of_dif_node", func(t *testing.T) {
			bd := v1alpha1.BlockDevice{
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: false,
				},
			}
			actual := map[string]struct{}{}

			assert.False(t, isMissingBlockDeviceCandidate(bd, actual, "dif-node"))
		})

		t.Run("returns_false_cause_of_consumable", func(t *testing.T) {
			// A consumable device that vanishes is shouldDeleteBlockDevice's
			// job, not markBlockDeviceMissing's -- the two are mutually
			// exclusive by construction in removeDeprecatedAPIDevices.
			bd := v1alpha1.BlockDevice{
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: true,
				},
			}
			actual := map[string]struct{}{}

			assert.False(t, isMissingBlockDeviceCandidate(bd, actual, "node"))
		})

		t.Run("returns_false_cause_of_not_deprecated", func(t *testing.T) {
			const name = "test"
			bd := v1alpha1.BlockDevice{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName:   "node",
					Consumable: false,
				},
			}
			actual := map[string]struct{}{name: {}}

			assert.False(t, isMissingBlockDeviceCandidate(bd, actual, "node"))
		})
	})

	t.Run("markBlockDeviceMissing", func(t *testing.T) {
		newBlockDevice := func(name string) v1alpha1.BlockDevice {
			return v1alpha1.BlockDevice{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Status: v1alpha1.BlockDeviceStatus{
					NodeName: "test-node",
					Path:     "/dev/sdx",
				},
			}
		}

		t.Run("publishes_unknown_on_first_pass", func(t *testing.T) {
			d := setupDiscoverer()
			bd := newBlockDevice("first-pass")
			require.NoError(t, d.cl.Create(ctx, &bd))

			require.NoError(t, d.markBlockDeviceMissing(ctx, bd))

			var fetched v1alpha1.BlockDevice
			require.NoError(t, d.cl.Get(ctx, client.ObjectKey{Name: bd.Name}, &fetched))
			cond := conditions.Get(fetched.Status.Conditions, v1alpha1.BlockDeviceConditionMissing)
			if assert.NotNil(t, cond) {
				assert.Equal(t, metav1.ConditionUnknown, cond.Status)
				assert.Equal(t, v1alpha1.ReasonDeviceNotFound, cond.Reason)
			}
		})

		t.Run("stays_unknown_within_the_grace_period", func(t *testing.T) {
			d := setupDiscoverer()
			bd := newBlockDevice("within-grace-period")
			bd.Status.Conditions = []metav1.Condition{{
				Type:               v1alpha1.BlockDeviceConditionMissing,
				Status:             metav1.ConditionUnknown,
				Reason:             v1alpha1.ReasonDeviceNotFound,
				LastTransitionTime: metav1.NewTime(time.Now().Add(-missingGracePeriod / 2)),
			}}
			require.NoError(t, d.cl.Create(ctx, &bd))

			require.NoError(t, d.markBlockDeviceMissing(ctx, bd))

			var fetched v1alpha1.BlockDevice
			require.NoError(t, d.cl.Get(ctx, client.ObjectKey{Name: bd.Name}, &fetched))
			cond := conditions.Get(fetched.Status.Conditions, v1alpha1.BlockDeviceConditionMissing)
			if assert.NotNil(t, cond) {
				assert.Equal(t, metav1.ConditionUnknown, cond.Status)
			}
		})

		t.Run("escalates_to_true_past_the_grace_period", func(t *testing.T) {
			d := setupDiscoverer()
			bd := newBlockDevice("past-grace-period")
			bd.Status.Conditions = []metav1.Condition{{
				Type:               v1alpha1.BlockDeviceConditionMissing,
				Status:             metav1.ConditionUnknown,
				Reason:             v1alpha1.ReasonDeviceNotFound,
				LastTransitionTime: metav1.NewTime(time.Now().Add(-2 * missingGracePeriod)),
			}}
			require.NoError(t, d.cl.Create(ctx, &bd))

			require.NoError(t, d.markBlockDeviceMissing(ctx, bd))

			var fetched v1alpha1.BlockDevice
			require.NoError(t, d.cl.Get(ctx, client.ObjectKey{Name: bd.Name}, &fetched))
			cond := conditions.Get(fetched.Status.Conditions, v1alpha1.BlockDeviceConditionMissing)
			if assert.NotNil(t, cond) {
				assert.Equal(t, metav1.ConditionTrue, cond.Status)
			}
		})

		t.Run("leaves_an_already_true_condition_alone", func(t *testing.T) {
			d := setupDiscoverer()
			bd := newBlockDevice("already-true")
			bd.Status.Conditions = []metav1.Condition{{
				Type:               v1alpha1.BlockDeviceConditionMissing,
				Status:             metav1.ConditionTrue,
				Reason:             v1alpha1.ReasonDeviceNotFound,
				LastTransitionTime: metav1.NewTime(time.Now().Add(-3 * missingGracePeriod)),
			}}
			require.NoError(t, d.cl.Create(ctx, &bd))

			// Read back what Create actually persisted (a real API server
			// truncates metav1.Time to whole seconds on the wire) before
			// calling markBlockDeviceMissing, so the comparison below isn't
			// comparing against an in-memory value with sub-second precision
			// the round trip never had a chance to preserve either way.
			var before v1alpha1.BlockDevice
			require.NoError(t, d.cl.Get(ctx, client.ObjectKey{Name: bd.Name}, &before))
			persistedTransition := conditions.Get(before.Status.Conditions, v1alpha1.BlockDeviceConditionMissing).LastTransitionTime

			require.NoError(t, d.markBlockDeviceMissing(ctx, bd))

			var fetched v1alpha1.BlockDevice
			require.NoError(t, d.cl.Get(ctx, client.ObjectKey{Name: bd.Name}, &fetched))
			cond := conditions.Get(fetched.Status.Conditions, v1alpha1.BlockDeviceConditionMissing)
			if assert.NotNil(t, cond) {
				// meta.SetStatusCondition leaves LastTransitionTime untouched
				// when the status doesn't change -- confirms markBlockDeviceMissing
				// made no write at all, not just that the status still reads True.
				assert.True(t, cond.LastTransitionTime.Equal(&persistedTransition))
			}
		})
	})

	t.Run("RemoveDeprecatedAPIDevices", func(t *testing.T) {
		const (
			goodName    = "test-candidate1"
			badName     = "test-candidate2"
			missingName = "test-candidate3"
		)

		d := setupDiscoverer()

		candidates := []internal.BlockDeviceCandidate{
			{
				NodeName:              d.cfg.NodeName,
				Consumable:            false,
				PVUuid:                "142412421",
				VGUuid:                "123123123",
				LVMVolumeGroupName:    "test-lvg",
				ActualVGNameOnTheNode: "test-vg",
				Wwn:                   "12414212",
				Serial:                "1412412412412",
				Path:                  "/dev/vdb",
				Size:                  resource.MustParse("1G"),
				Rota:                  false,
				Model:                 "124124-adf",
				Name:                  goodName,
				HotPlug:               false,
				MachineID:             "1245151241241",
			},
		}

		bds := map[string]v1alpha1.BlockDevice{
			goodName: {
				ObjectMeta: metav1.ObjectMeta{
					Name: goodName,
				},
			},
			badName: {
				ObjectMeta: metav1.ObjectMeta{
					Name: badName,
				},
				Status: v1alpha1.BlockDeviceStatus{
					Consumable: true,
					NodeName:   d.cfg.NodeName,
				},
			},
			// Deprecated and on this node, same as badName, but not
			// Consumable -- shouldDeleteBlockDevice exempts it, so it should
			// end up marked Missing instead of deleted.
			missingName: {
				ObjectMeta: metav1.ObjectMeta{
					Name: missingName,
				},
				Status: v1alpha1.BlockDeviceStatus{
					Consumable: false,
					NodeName:   d.cfg.NodeName,
					Path:       "/dev/sdz",
				},
			},
		}

		for _, bd := range bds {
			err := d.cl.Create(ctx, &bd)
			if err != nil {
				t.Error(err)
			}
		}

		defer func() {
			for _, bd := range bds {
				_ = d.cl.Delete(ctx, &bd)
			}
		}()

		for name := range bds {
			createdBd := &v1alpha1.BlockDevice{}
			err := d.cl.Get(ctx, client.ObjectKey{
				Name: name,
			}, createdBd)
			if err != nil {
				t.Error(err)
			}
			assert.Equal(t, name, createdBd.Name)
			// The Create loop above ran on a range-local copy, so bds itself
			// never picked up the server-assigned resourceVersion. Only
			// deleteAPIBlockDevice tolerated that; markBlockDeviceMissing's
			// Update does not.
			bds[name] = *createdBd
		}

		d.removeDeprecatedAPIDevices(ctx, candidates, bds)

		_, ok := bds[badName]
		assert.False(t, ok)

		deleted := &v1alpha1.BlockDevice{}
		err := d.cl.Get(ctx, client.ObjectKey{
			Name: badName,
		}, deleted)
		if assert.True(t, errors2.IsNotFound(err)) {
			assert.Equal(t, "", deleted.Name)
		}

		stillThere := &v1alpha1.BlockDevice{}
		require.NoError(t, d.cl.Get(ctx, client.ObjectKey{Name: missingName}, stillThere))
		cond := conditions.Get(stillThere.Status.Conditions, v1alpha1.BlockDeviceConditionMissing)
		if assert.NotNil(t, cond) {
			assert.Equal(t, metav1.ConditionUnknown, cond.Status)
			assert.Equal(t, v1alpha1.ReasonDeviceNotFound, cond.Reason)
		}
	})

	t.Run("GetBlockDeviceCandidates", func(t *testing.T) {
		devices := []internal.Device{
			{
				Name:   "valid1",
				KName:  "/dev/kname1",
				Size:   resource.MustParse("1G"),
				Serial: "131412",
			},
			{
				Name:   "valid2",
				KName:  "/dev/kname2",
				Size:   resource.MustParse("1G"),
				Serial: "12412412",
			},
			{
				Name:   "valid3",
				KName:  "/dev/kname3",
				Size:   resource.MustParse("1G"),
				Serial: "4214215",
			},
			{
				Name:   "invalid",
				KName:  "/dev/kname4",
				FSType: "ext4",
				Size:   resource.MustParse("1G"),
			},
		}

		d := setupDiscoverer()

		d.sdsCache.StoreDevices(devices, bytes.Buffer{})

		candidates, _, err := d.getBlockDeviceCandidates()
		assert.Equal(t, nil, err)
		assert.Equal(t, 3, len(candidates))
		for i := range candidates {
			assert.Equal(t, devices[i].Name, candidates[i].Path)
			assert.Equal(t, d.cfg.MachineID, candidates[i].MachineID)
			assert.Equal(t, d.cfg.NodeName, candidates[i].NodeName)
		}
	})

	t.Run("GetBlockDeviceCandidates_OffersAPhysicalVolumeOfNoVolumeGroup", func(t *testing.T) {
		devices := []internal.Device{
			{Name: "/dev/orphan", KName: "/dev/orphan", FSType: internal.LVMFSType, Size: resource.MustParse("1G"), Serial: "orphan"},
			{Name: "/dev/ours", KName: "/dev/ours", FSType: internal.LVMFSType, Size: resource.MustParse("1G"), Serial: "ours"},
		}
		pvs := []internal.PVData{
			{PVName: "/dev/orphan", PVUuid: "pv-orphan"},
			{PVName: "/dev/ours", PVUuid: "pv-ours", VGName: "vg-ours", VGUuid: "vg-ours-uuid", VGTags: internal.LVMTags[0] + "," + internal.LVMVolumeGroupTag + "=lvg-ours"},
		}

		d := setupDiscoverer()
		d.sdsCache.StoreDevices(devices, bytes.Buffer{})
		d.sdsCache.StorePVs(pvs, bytes.Buffer{})

		candidates, _, err := d.getBlockDeviceCandidates()
		assert.NoError(t, err)
		byPath := make(map[string]internal.BlockDeviceCandidate, len(candidates))
		for _, c := range candidates {
			byPath[c.Path] = c
		}

		orphan, ok := byPath["/dev/orphan"]
		if assert.True(t, ok) {
			assert.True(t, orphan.Consumable, "a Physical Volume of no Volume Group is free to take")
			assert.Equal(t, v1alpha1.ReasonDeviceOrphanPhysicalVolume, orphan.ConsumableReason)
			assert.Equal(t, "pv-orphan", orphan.PVUuid)
		}

		ours, ok := byPath["/dev/ours"]
		if assert.True(t, ok) {
			assert.False(t, ours.Consumable, "a Physical Volume of a Volume Group is in use")
			assert.Equal(t, v1alpha1.ReasonDeviceHasFilesystem, ours.ConsumableReason)
			assert.Equal(t, "lvg-ours", ours.LVMVolumeGroupName)
		}
	})

	t.Run("BlockDeviceReconcile", func(t *testing.T) {
		t.Run("updates_existing_non_consumable_block_device_when_new_hash_name_differs", func(t *testing.T) {
			ctx := context.Background()
			d := setupDiscoverer()

			oldCandidate := internal.BlockDeviceCandidate{
				NodeName:   d.cfg.NodeName,
				MachineID:  d.cfg.MachineID,
				Consumable: false,
				Path:       "/dev/sdz",
				KName:      "/dev/sdz",
				Type:       "disk",
				Serial:     "stable-serial",
				Wwn:        "stable-wwn",
				Model:      "legacy-model",
				HotPlug:    true,
				Size:       resource.MustParse("2G"),
			}
			oldCandidate.Name = createUniqDeviceName(oldCandidate)
			oldBlockDevice := oldCandidate.AsAPIBlockDevice()
			assert.NoError(t, d.cl.Create(ctx, &oldBlockDevice))

			currentDevice := internal.Device{
				Name:    oldCandidate.Path,
				KName:   oldCandidate.KName,
				Type:    oldCandidate.Type,
				Serial:  oldCandidate.Serial,
				Wwn:     oldCandidate.Wwn,
				Model:   "current-model",
				HotPlug: true,
				Size:    oldCandidate.Size,
			}
			currentCandidate := internal.NewBlockDeviceCandidateByDevice(&currentDevice, d.cfg.NodeName, d.cfg.MachineID)
			currentName := createUniqDeviceName(currentCandidate)
			assert.NotEqual(t, oldCandidate.Name, currentName)

			d.sdsCache.StoreDevices([]internal.Device{currentDevice}, bytes.Buffer{})

			_, err := d.blockDeviceReconcile(ctx)
			assert.NoError(t, err)

			var list v1alpha1.BlockDeviceList
			assert.NoError(t, d.cl.List(ctx, &list))
			if assert.Len(t, list.Items, 1) {
				assert.Equal(t, oldCandidate.Name, list.Items[0].Name)
				assert.Equal(t, currentDevice.Model, list.Items[0].Status.Model)
				assert.Equal(t, currentDevice.Name, list.Items[0].Status.Path)
				assert.False(t, list.Items[0].Status.Consumable)
			}
		})
	})

	t.Run("CreateUniqDeviceName", func(t *testing.T) {
		nodeName := "testNode"
		can := internal.BlockDeviceCandidate{
			NodeName: nodeName,
			Wwn:      "ZX128ZX128ZX128",
			Path:     "/dev/sda",
			Size:     resource.Quantity{},
			Model:    "HARD-DRIVE",
		}

		deviceName := createUniqDeviceName(can)
		assert.Equal(t, "dev-", deviceName[0:4], "device name does not start with dev-")
		assert.Equal(t, len(deviceName[4:]), 40, "device name does not contains sha1 sum")
	})

	t.Run("CreateUniqDeviceNameIgnoresPartLabel", func(t *testing.T) {
		can := internal.BlockDeviceCandidate{
			NodeName: "testNode",
			Wwn:      "ZX128ZX128ZX128",
			Model:    "HARD-DRIVE",
			Serial:   "serial",
			PartUUID: "ec0944f8-90a5-4e74-9453-d4d8d03bd53d",
		}
		unnamed := createUniqDeviceName(can)
		can.PartLabel = "My data"
		assert.Equal(t, unnamed, createUniqDeviceName(can))
	})

	t.Run("FindLegacyNonConsumableBlockDevice", func(t *testing.T) {
		t.Run("matches_only_non_consumable_block_device_on_same_node", func(t *testing.T) {
			candidate := internal.BlockDeviceCandidate{
				NodeName:   "node-a",
				Consumable: false,
				Path:       "/dev/sdz",
				Type:       "disk",
				Size:       resource.MustParse("2G"),
			}
			apiBlockDevices := map[string]v1alpha1.BlockDevice{
				"same-node": {
					ObjectMeta: metav1.ObjectMeta{Name: "same-node"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       candidate.Path,
						Type:       candidate.Type,
						Size:       candidate.Size,
					},
				},
				"other-node": {
					ObjectMeta: metav1.ObjectMeta{Name: "other-node"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   "node-b",
						Consumable: false,
						Path:       candidate.Path,
						Type:       candidate.Type,
						Size:       candidate.Size,
					},
				},
				"consumable": {
					ObjectMeta: metav1.ObjectMeta{Name: "consumable"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: true,
						Path:       candidate.Path,
						Type:       candidate.Type,
						Size:       candidate.Size,
					},
				},
			}

			blockDevice, ok := findLegacyNonConsumableBlockDevice(candidate, apiBlockDevices)
			if assert.True(t, ok) {
				assert.Equal(t, "same-node", blockDevice.Name)
			}
		})

		t.Run("returns_false_for_consumable_candidate", func(t *testing.T) {
			candidate := internal.BlockDeviceCandidate{
				NodeName:   "node-a",
				Consumable: true,
				Path:       "/dev/sdz",
				Size:       resource.MustParse("2G"),
			}
			apiBlockDevices := map[string]v1alpha1.BlockDevice{
				"same-node": {
					ObjectMeta: metav1.ObjectMeta{Name: "same-node"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       candidate.Path,
						Size:       candidate.Size,
					},
				},
			}

			_, ok := findLegacyNonConsumableBlockDevice(candidate, apiBlockDevices)
			assert.False(t, ok)
		})

		t.Run("returns_false_for_path_size_match_with_different_type", func(t *testing.T) {
			candidate := internal.BlockDeviceCandidate{
				NodeName:   "node-a",
				Consumable: false,
				Path:       "/dev/sdz",
				Type:       "raid1",
				Size:       resource.MustParse("2G"),
			}
			apiBlockDevices := map[string]v1alpha1.BlockDevice{
				"same-node": {
					ObjectMeta: metav1.ObjectMeta{Name: "same-node"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       candidate.Path,
						Type:       "disk",
						Size:       candidate.Size,
					},
				},
			}

			_, ok := findLegacyNonConsumableBlockDevice(candidate, apiBlockDevices)
			assert.False(t, ok)
		})

		t.Run("matches_by_serial_when_model_change_generates_new_name", func(t *testing.T) {
			candidate := internal.BlockDeviceCandidate{
				NodeName:   "node-a",
				Consumable: false,
				Path:       "/dev/sdz",
				Type:       "disk",
				Serial:     "stable-serial",
				Model:      "new-model",
				Size:       resource.MustParse("2G"),
			}
			apiBlockDevices := map[string]v1alpha1.BlockDevice{
				"same-device": {
					ObjectMeta: metav1.ObjectMeta{Name: "same-device"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       "/dev/legacy-path",
						Type:       candidate.Type,
						Serial:     candidate.Serial,
						Model:      "legacy-model",
						Size:       candidate.Size,
					},
				},
			}

			blockDevice, ok := findLegacyNonConsumableBlockDevice(candidate, apiBlockDevices)
			if assert.True(t, ok) {
				assert.Equal(t, "same-device", blockDevice.Name)
			}
		})

		t.Run("returns_false_for_same_vg_uuid_with_different_pv_uuid", func(t *testing.T) {
			candidate := internal.BlockDeviceCandidate{
				NodeName:   "node-a",
				Consumable: false,
				Path:       "/dev/sdz",
				Type:       "disk",
				PVUuid:     "pv-a",
				VGUuid:     "shared-vg",
				Size:       resource.MustParse("2G"),
			}
			apiBlockDevices := map[string]v1alpha1.BlockDevice{
				"different-pv": {
					ObjectMeta: metav1.ObjectMeta{Name: "different-pv"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       "/dev/sdy",
						Type:       candidate.Type,
						PVUuid:     "pv-b",
						VGUuid:     candidate.VGUuid,
						Size:       candidate.Size,
					},
				},
			}

			_, ok := findLegacyNonConsumableBlockDevice(candidate, apiBlockDevices)
			assert.False(t, ok)
		})

		t.Run("returns_false_for_path_type_size_match_with_different_serial", func(t *testing.T) {
			candidate := internal.BlockDeviceCandidate{
				NodeName:   "node-a",
				Consumable: false,
				Path:       "/dev/sdz",
				Type:       "disk",
				Serial:     "candidate-serial",
				Size:       resource.MustParse("2G"),
			}
			apiBlockDevices := map[string]v1alpha1.BlockDevice{
				"different-device": {
					ObjectMeta: metav1.ObjectMeta{Name: "different-device"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       candidate.Path,
						Type:       candidate.Type,
						Serial:     "legacy-serial",
						Size:       candidate.Size,
					},
				},
			}

			_, ok := findLegacyNonConsumableBlockDevice(candidate, apiBlockDevices)
			assert.False(t, ok)
		})

		t.Run("returns_false_for_ambiguous_matches", func(t *testing.T) {
			candidate := internal.BlockDeviceCandidate{
				NodeName:   "node-a",
				Consumable: false,
				Path:       "/dev/sdz",
				Size:       resource.MustParse("2G"),
			}
			apiBlockDevices := map[string]v1alpha1.BlockDevice{
				"first": {
					ObjectMeta: metav1.ObjectMeta{Name: "first"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       candidate.Path,
						Size:       candidate.Size,
					},
				},
				"second": {
					ObjectMeta: metav1.ObjectMeta{Name: "second"},
					Status: v1alpha1.BlockDeviceStatus{
						NodeName:   candidate.NodeName,
						Consumable: false,
						Path:       candidate.Path,
						Size:       candidate.Size,
					},
				},
			}

			_, ok := findLegacyNonConsumableBlockDevice(candidate, apiBlockDevices)
			assert.False(t, ok)
		})
	})

	t.Run("CheckTag", func(t *testing.T) {
		t.Run("Have tag_Returns true and tag", func(t *testing.T) {
			expectedName := "testName"
			tags := fmt.Sprintf("storage.deckhouse.io/enabled=true,storage.deckhouse.io/lvmVolumeGroupName=%s", expectedName)

			shouldBeTrue, actualName := utils.ReadValueFromTags(tags, internal.LVMVolumeGroupTag)
			if assert.True(t, shouldBeTrue) {
				assert.Equal(t, expectedName, actualName)
			}
		})

		t.Run("Haven't tag_Returns false and empty", func(t *testing.T) {
			tags := "someWeirdTags=oMGwtFIsThis"

			shouldBeFalse, actualName := utils.ReadValueFromTags(tags, internal.LVMVolumeGroupTag)
			if assert.False(t, shouldBeFalse) {
				assert.Equal(t, "", actualName)
			}
		})
	})

	t.Run("hasValidSize", func(t *testing.T) {
		sizes := []string{"2G", "1G", "1.5G", "0.9G", "100M"}
		expected := []bool{true, true, true, false, false}

		for i, size := range sizes {
			s, err := resource.ParseQuantity(size)
			if assert.NoError(t, err) {
				valid, err := hasValidSize(s)
				if assert.NoError(t, err) {
					assert.Equal(t, expected[i], valid)
				}
			}
		}
	})

	t.Run("validateTestLSBLKOutput", func(t *testing.T) {
		d := setupDiscoverer()
		devices, err := utils.NewCommands().UnmarshalDevices(testLsblkOutput)
		if assert.NoError(t, err) {
			assert.Equal(t, 31, len(devices))
		}
		devicesClone := slices.Clone(devices)
		filteredDevices, err := d.filterDevices(devices)
		assert.True(t, slices.Equal(devicesClone, devices), "filterDevices should not change original device list")

		for i, device := range filteredDevices {
			println("Filtered device: ", device.Name)
			candidate := internal.NewBlockDeviceCandidateByDevice(&device, "test-node", "test-machine")
			switch i {
			case 0:
				assert.Equal(t, "/dev/md1", device.Name)
				assert.False(t, candidate.Consumable)
			case 1:
				assert.Equal(t, "/dev/md127", device.Name)
				assert.False(t, candidate.Consumable)
			case 2:
				assert.Equal(t, "/dev/nvme4n1", device.Name)
				assert.True(t, candidate.Consumable)
				candidateName := d.createCandidateName(candidate)
				assert.Equal(t, "dev-794d93d177d16bc9a85e2dd2ccbdc7325c287374", candidateName, "generated device name unstable with previous release. Don't fix the test. Fix the code.")
			case 3:
				assert.Equal(t, "/dev/nvme5n1", device.Name)
				assert.True(t, candidate.Consumable)
				candidateName := d.createCandidateName(candidate)
				assert.Equal(t, "dev-3306e773ab3cde6d519ce8d7c3686bf17a124dcb", candidateName, "generated device name unstable with previous release. Don't fix the test. Fix the code.")
			case 4:
				assert.Equal(t, "/dev/sdb4", device.Name)
				assert.False(t, candidate.Consumable)
				candidateName := d.createCandidateName(candidate)
				assert.Equal(t, "dev-377bc6adf33d84eb5932f5c89798bb6c5949ae2d", candidateName, "generated device name unstable with previous release. Don't fix the test. Fix the code.")
			case 5:
				assert.Equal(t, "/dev/vdc1", device.Name)
				assert.True(t, candidate.Consumable)
				candidateName := d.createCandidateName(candidate)
				assert.Equal(t, "dev-a9d768213aaead8b42465ec859189de8779f96b7", candidateName, "generated device name unstable with previous release. Don't fix the test. Fix the code.")
			case 6:
				assert.Equal(t, "/dev/mapper/mpatha", device.Name)
				assert.True(t, candidate.Consumable)
				candidateName := legacyMultipathName(candidate)
				assert.Equal(t, "dev-98ca88ddaaddec43b1c4894756f4856244985511", candidateName, "generated device name unstable with previous release. Don't fix the test. Fix the code.")
			}
		}

		if assert.NoError(t, err) {
			assert.Equal(t, 7, len(filteredDevices))
		}
	})

	t.Run("filterDevices_drops_devices_published_to_workloads", func(t *testing.T) {
		d := setupDiscoverer()
		// The map kubelet published to a VM and the kpartx partition of it that the
		// guest's installer created; the node's own map next to them.
		d.publishedDevices = func() utils.PublishedBlockDevices {
			return utils.NewPublishedBlockDevices("dm-5", "dm-9")
		}

		size := resource.MustParse("10G")
		devices := []internal.Device{
			{Name: "/dev/mapper/mpatha", KName: "dm-5", Type: "mpath", FSType: "", Size: size, Serial: "s1", Wwn: "w1"},
			{Name: "/dev/mapper/mpatha-part1", KName: "dm-9", PkName: "dm-5", Type: "part", FSType: internal.LVMFSType, Size: size, Serial: "s1", Wwn: "w1"},
			{Name: "/dev/mapper/mpathb", KName: "dm-6", Type: "mpath", FSType: internal.LVMFSType, Size: size, Serial: "s2", Wwn: "w2"},
		}

		got, err := d.filterDevices(devices)
		assert.NoError(t, err)

		names := make([]string, 0, len(got))
		for _, dev := range got {
			names = append(names, dev.Name)
		}
		assert.Equal(t, []string{"/dev/mapper/mpathb"}, names,
			"a device this cluster handed to a workload, and whatever the guest stacked on it, is nobody's candidate; the node's own map stays")
	})

	t.Run("filterDevices_drops_foreign_storage_prefixes", func(t *testing.T) {
		d := setupDiscoverer()

		// All five inputs have valid type/fstype/size so the only reason
		// for the three foreign entries to disappear must be the prefix
		// check we added (drbd/rbd/nbd). nvme4n1p1 and sdb are kept as
		// the positive control.
		size := resource.MustParse("10G")
		devices := []internal.Device{
			{Name: "/dev/nvme4n1p1", KName: "nvme4n1p1", Type: "part", FSType: internal.LVMFSType, Size: size, Serial: "n1p1", Wwn: "w1"},
			{Name: "/dev/sdb", KName: "sdb", Type: "disk", FSType: internal.LVMFSType, Size: size, Serial: "sdb", Wwn: "w2"},
			{Name: "/dev/drbd0", KName: "drbd0", Type: "disk", FSType: internal.LVMFSType, Size: size, Serial: "drbd", Wwn: "w3"},
			{Name: "/dev/rbd9", KName: "rbd9", Type: "disk", FSType: internal.LVMFSType, Size: size, Serial: "rbd", Wwn: "w4"},
			{Name: "/dev/nbd5", KName: "nbd5", Type: "disk", FSType: internal.LVMFSType, Size: size, Serial: "nbd", Wwn: "w5"},
		}

		got, err := d.filterDevices(devices)
		assert.NoError(t, err)

		names := make([]string, 0, len(got))
		for _, dev := range got {
			names = append(names, dev.Name)
		}
		assert.ElementsMatch(t, []string{"/dev/nvme4n1p1", "/dev/sdb"}, names,
			"drbd/rbd/nbd devices must be filtered out at the BD discoverer level")
	})

	t.Run("createCandidateName_uses_inherited_serial_for_crypt", func(t *testing.T) {
		d := setupDiscoverer()
		candidate := internal.BlockDeviceCandidate{
			NodeName:        "test-node",
			Path:            "/dev/mapper/e2e-luks",
			Type:            "crypt",
			SerialInherited: "parent-serial-xyz",
			WWNInherited:    "0xdeadbeef",
			Model:           "TestModel",
		}
		name := d.createCandidateName(candidate)
		assert.Equal(t, "dev-e53f91bb54ed880f2b056344b67ed11b2c86ec43", name)
		assert.NotEmpty(t, name, "crypt with SerialInherited must get a BD name")
		// WWNInherited must not enter the name hash (stability with prior releases).
		assert.Equal(t, createUniqDeviceName(internal.BlockDeviceCandidate{
			NodeName: "test-node",
			Serial:   "parent-serial-xyz",
			Model:    "TestModel",
		}), name)
	})
}
