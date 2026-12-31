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

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
)

func TestPublisherPreservesMissingRequestedPoolAcrossDiscovery(t *testing.T) {
	d, p, cl, pass, _ := writerFixture(t)
	dataShortageFixture(t, cl)
	ctx := context.Background()
	require.NoError(t, p.Publish(ctx, pass))
	published := groupStatus(t, cl).ThinPools
	require.Len(t, published, 1)
	p.Source.Cache.StoreLVs(nil, bytes.Buffer{})
	candidate := candidateOf(t, p, "1")
	for round := range 2 {
		group := mustGroup(t, cl)
		accepted, err := d.ReconcileUnhealthyLVMVolumeGroups(ctx, []internal.LVMVolumeGroupCandidate{candidate}, map[string]v1alpha1.LVMVolumeGroup{"one": group})
		require.NoError(t, err)
		require.Empty(t, accepted, "discovery round %d must reject the VG with a missing created pool", round+1)
		if round == 0 {
			require.NoError(t, p.Publish(ctx, thinpoolusage.Pass{}))
		}
	}
	group := mustGroup(t, cl)
	require.Len(t, group.Status.ThinPools, 1, "a missing created pool must not become a never-created pool")
	row := group.Status.ThinPools[0]
	require.False(t, row.Ready)
	require.Contains(t, row.Message, "Unable to find ThinPool pool")
	require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, row.MetadataVerdict)
	expected := *published[0].DeepCopy()
	expected.Ready, expected.Message, expected.MetadataVerdict = row.Ready, row.Message, row.MetadataVerdict
	require.Equal(t, expected, row, "all last published figures must survive")
	var checked bool
	for _, condition := range group.Status.Conditions {
		if condition.Type == internal.TypeVGReady {
			checked = true
			require.Equal(t, metav1.ConditionFalse, condition.Status)
			require.Equal(t, internal.ReasonScanFailed, condition.Reason)
		}
	}
	require.True(t, checked, "discovery must publish VGReady")
}

func TestPublisherMissingPoolRetentionBoundaries(t *testing.T) {
	for _, change := range []string{"still_requested", "removed_from_spec", "replaced_vg", "never_published"} {
		t.Run(change, func(t *testing.T) {
			p, cl, pass, _ := newPublication(t)
			dataShortageFixture(t, cl)
			if change != "never_published" {
				require.NoError(t, p.Publish(context.Background(), pass))
			}
			if change == "removed_from_spec" {
				group := mustGroup(t, cl)
				group.Spec.ThinPools = nil
				require.NoError(t, cl.Update(context.Background(), &group))
			}
			if change == "replaced_vg" {
				vg := *p.Source.Cache.FindVG("one")
				vg.VGUUID = "replacement"
				p.Source.Cache.StoreVGs([]internal.VGData{vg}, bytes.Buffer{})
			}
			p.Source.Cache.StoreLVs(nil, bytes.Buffer{})
			require.NoError(t, p.Publish(context.Background(), thinpoolusage.Pass{}))
			rows := groupStatus(t, cl).ThinPools
			if change == "still_requested" {
				require.Len(t, rows, 1)
				require.False(t, rows[0].Ready)
				require.Contains(t, rows[0].Message, "Unable to find ThinPool pool")
				require.Equal(t, v1alpha1.ThinPoolMetadataVerdictUnknown, rows[0].MetadataVerdict)
			} else {
				require.Empty(t, rows)
			}
		})
	}
}

type publicationHookClient struct {
	client.Client
	afterRead   func(*v1alpha1.LVMVolumeGroup)
	afterUpdate func(error)
}

func (c *publicationHookClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if group, ok := obj.(*v1alpha1.LVMVolumeGroup); ok && c.afterRead != nil {
		callback := c.afterRead
		c.afterRead = nil
		callback(group)
	}
	return nil
}

func (c *publicationHookClient) Status() client.SubResourceWriter {
	return &publicationHookStatus{SubResourceWriter: c.Client.Status(), owner: c}
}

type publicationHookStatus struct {
	client.SubResourceWriter
	owner *publicationHookClient
}

func (s *publicationHookStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	err := s.SubResourceWriter.Update(ctx, obj, opts...)
	if s.owner.afterUpdate != nil {
		s.owner.afterUpdate(err)
	}
	return err
}

func TestPublisherConflictKeepsNewGenerationShortage(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	stale := dataShortageFixture(t, cl)
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	var conflicts int
	p.Client = &publicationHookClient{Client: cl, afterRead: func(old *v1alpha1.LVMVolumeGroup) {
		newer := old.DeepCopy()
		newer.Generation++
		newer.Spec.ThinPools[0].Size = "3Ti"
		require.NoError(t, cl.Update(context.Background(), newer))
		vg := p.Source.Cache.FindVG("one")
		p.Source.SetDataShortage(newer, newer.Spec.ThinPools[0], *vg, resource.MustParse("3Ti"), "new generation lacks extents")
	}, afterUpdate: func(err error) {
		if apierrors.IsConflict(err) {
			conflicts++
			require.Len(t, p.Source.options(pass, p.Log).DataShortages[key], 1, "a rejected status write must not delete the new generation's record")
		}
	}}
	require.NoError(t, p.Publish(context.Background(), pass))
	require.Equal(t, 1, conflicts, "the stale write must conflict and retry")
	require.Greater(t, mustGroup(t, cl).Generation, stale.Generation)
	records := p.Source.options(pass, p.Log).DataShortages[key]
	require.Len(t, records, 1)
	require.Equal(t, "new generation lacks extents", records[0].message)
	require.Contains(t, groupStatus(t, cl).ThinPools[0].Message, records[0].message)
}

func TestPublisherRetiresShortagesOnlyAfterSuccessfulStatus(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	group := dataShortageFixture(t, cl)
	vg := p.Source.Cache.FindVG("one")
	p.Source.SetDataShortage(group, group.Spec.ThinPools[0], *vg, resource.MustParse("2Ti"), "old request lacks extents")
	group.Generation++
	require.NoError(t, cl.Update(context.Background(), group))
	key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
	cl.fail = errors.New("status unavailable")
	require.ErrorContains(t, p.Publish(context.Background(), pass), "status unavailable")
	require.Len(t, p.Source.options(pass, p.Log).DataShortages[key], 1, "a failed write cannot retire even an obsolete record")
	cl.fail = nil
	require.NoError(t, p.Publish(context.Background(), pass))
	require.Empty(t, p.Source.options(pass, p.Log).DataShortages[key], "a successful publication retires the obsolete record")
}

func TestPublisherCleanupKeepsShortageRecordedAfterStatusWrite(t *testing.T) {
	for _, replacement := range []string{"new_generation", "new_uid"} {
		t.Run(replacement, func(t *testing.T) {
			p, cl, pass, _ := newPublication(t)
			group := dataShortageFixture(t, cl)
			p.Client = &publicationHookClient{Client: cl, afterUpdate: func(err error) {
				require.NoError(t, err)
				newer := group.DeepCopy()
				if replacement == "new_generation" {
					newer.Generation++
				} else {
					newer.UID = "replacement"
				}
				p.Source.SetDataShortage(newer, newer.Spec.ThinPools[0], *p.Source.Cache.FindVG("one"), resource.MustParse("2Ti"), "concurrent shortage")
			}}
			require.NoError(t, p.Publish(context.Background(), pass))
			key := thinpoolusage.PoolKey{VG: "one", Pool: "pool"}
			require.Len(t, p.Source.options(pass, p.Log).DataShortages[key], 1, "publication cannot retire a record from a newer observation")
		})
	}
}

func TestPublisherPreservesMissingPoolFiguresWithoutRounding(t *testing.T) {
	p, cl, pass, _ := newPublication(t)
	dataShortageFixture(t, cl)
	ctx := context.Background()
	require.NoError(t, p.Publish(ctx, pass))
	group := mustGroup(t, cl)
	// An earlier agent may have published figures without cell rounding.
	row := &group.Status.ThinPools[0]
	row.UsedSize = resource.MustParse("7")
	occupied := resource.MustParse("9")
	row.MetadataUsedSize = &occupied
	failed := metav1.Now()
	row.MetadataExtensionFailedAt = &failed
	require.NoError(t, cl.Status().Update(ctx, &group))
	group = mustGroup(t, cl)
	expected := *group.Status.ThinPools[0].DeepCopy()
	expected.Ready = false
	expected.Message = "Unable to find ThinPool pool"
	expected.MetadataVerdict = v1alpha1.ThinPoolMetadataVerdictUnknown
	p.Source.Cache.StoreLVs(nil, bytes.Buffer{})
	require.NoError(t, p.Publish(ctx, thinpoolusage.Pass{}))
	rows := groupStatus(t, cl).ThinPools
	require.Len(t, rows, 1)
	require.Equal(t, expected, rows[0], "absence cannot change any last known figure or the recorded refusal")
}
