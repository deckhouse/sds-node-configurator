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
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	d8commonapi "github.com/deckhouse/sds-common-lib/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/sds-common-scheduler-extender/pkg/consts"
	srv "github.com/deckhouse/sds-replicated-volume/api/v1alpha1"
)

//go:embed testdata/ordinary_answers.json
var ordinaryAnswersJSON []byte

type ordinaryAnswerCase struct {
	name   string
	local  bool
	thin   bool
	bound  bool
	access srv.ReplicatedStorageClassVolumeAccess
	source string
}

// waitsForSource reports a new replicated PVC with a data source under a volumeAccess other than
// Any. Its answers are not those of an ordinary PVC: while its source is not resolved, it is
// refused on every node (TestDerivedUnresolvedSourceWaits).
func waitsForSource(tc ordinaryAnswerCase) bool {
	return !tc.local && !tc.bound && tc.source != "ordinary" && tc.access != srv.VolumeAccessAny
}

// ordinaryAnswerCases are the cases recorded in testdata/ordinary_answers.json.
func ordinaryAnswerCases() []ordinaryAnswerCase {
	var cases []ordinaryAnswerCase
	for _, tc := range claimAnswerCases() {
		if !waitsForSource(tc) {
			cases = append(cases, tc)
		}
	}
	return cases
}

func claimAnswerCases() []ordinaryAnswerCase {
	var cases []ordinaryAnswerCase
	for _, bound := range []bool{false, true} {
		for _, thin := range []bool{false, true} {
			cases = append(cases, ordinaryAnswerCase{
				name:  fmt.Sprintf("local/thin=%t/bound=%t", thin, bound),
				local: true, thin: thin, bound: bound,
			})
		}
		for _, access := range []srv.ReplicatedStorageClassVolumeAccess{
			srv.VolumeAccessLocal, srv.VolumeAccessEventuallyLocal,
			srv.VolumeAccessPreferablyLocal, srv.VolumeAccessAny, "",
		} {
			for _, source := range []string{"ordinary", "snapshot", "clone"} {
				cases = append(cases, ordinaryAnswerCase{
					name:  fmt.Sprintf("replicated/access=%s/bound=%t/source=%s", access, bound, source),
					bound: bound, access: access, source: source,
				})
			}
		}
	}
	return cases
}

func ordinaryAnswerObjects(tc ordinaryAnswerCase) []client.Object {
	pvc := pendingPVCWithSize("claim", "default", "class", tenGiB)
	if tc.bound {
		pvc = testBoundPVC("claim", "default", "class", "volume")
	}
	switch tc.source {
	case "snapshot":
		group := "snapshot.storage.k8s.io"
		pvc.Spec.DataSource = &corev1.TypedLocalObjectReference{
			APIGroup: &group, Kind: "VolumeSnapshot", Name: "source-snapshot",
		}
	case "clone":
		pvc.Spec.DataSource = &corev1.TypedLocalObjectReference{
			Kind: "PersistentVolumeClaim", Name: "source-claim",
		}
	}
	var objects []client.Object
	if tc.local {
		if tc.thin {
			objects = append(objects,
				testLocalThinSC("class", "lvg-a", "tp0"),
				readyLVGOnNodeWithThinPool("lvg-a", "node-a"),
				readyLVGOnNodeWithThinPool("lvg-b", "node-b"),
			)
		} else {
			objects = append(objects,
				testLocalSC("class", "lvg-a"),
				readyLVGOnNode("lvg-a", "node-a", hundredGiB, hundredGiB),
				readyLVGOnNode("lvg-b", "node-b", hundredGiB, hundredGiB),
			)
		}
	} else {
		objects = append(objects,
			testSC("class", consts.SdsReplicatedVolumeProvisioner),
			testRSC("class", tc.access, "pool"),
			testRSP("pool", srv.ReplicatedStoragePoolTypeLVM, "lvg-a"),
			readyLVGOnNode("lvg-a", "node-a", hundredGiB, hundredGiB),
			testNode("node-a", true), testNode("node-b", false),
			&d8commonapi.ModuleConfig{
				ObjectMeta: metav1.ObjectMeta{Name: "sds-replicated-volume"},
				Spec: d8commonapi.ModuleConfigSpec{
					Settings: d8commonapi.SettingsValues{"newControlPlane": true},
				},
			},
		)
		if tc.bound {
			objects = append(objects, testRV("volume", []srv.DatameshMember{diskfulMember("node-a")}))
		}
	}
	if tc.bound {
		pv := testPV("volume", "volume")
		if tc.local {
			pv.Spec.CSI.Driver = consts.SdsLocalVolumeProvisioner
		}
		objects = append(objects, pv)
	}
	return append(objects, pvc)
}

func rawOrdinaryAnswer(t *testing.T, s *scheduler, route string, nodes []string) []byte {
	t.Helper()
	args := ExtenderArgs{Pod: podWithPVCs("", "claim"), NodeNames: &nodes}
	body, err := json.Marshal(args)
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodPost, "/scheduler/"+route, bytes.NewReader(body))
	response := httptest.NewRecorder()
	switch route {
	case "filter":
		s.filter(response, request)
	case "prioritize":
		s.prioritize(response, request)
	default:
		t.Fatalf("unknown route %q", route)
	}
	require.Equal(t, http.StatusOK, response.Code, "%s", response.Body.String())
	return response.Body.Bytes()
}

// unavailableSnapshotKindsClient models a cache that cannot resolve the optional kinds.
// Ordinary and already bound claims must not read them, and no answer recorded in
// testdata/ordinary_answers.json may depend on their availability.
type unavailableSnapshotKindsClient struct {
	client.Client
	calls atomic.Int32
}

func (c *unavailableSnapshotKindsClient) unavailable(obj any) error {
	name := reflect.TypeOf(obj).Elem().Name()
	if o, ok := obj.(client.Object); ok && o.GetObjectKind().GroupVersionKind().Kind != "" {
		name = o.GetObjectKind().GroupVersionKind().Kind
	}
	switch name {
	case "VolumeSnapshot", "VolumeSnapshotList", "VolumeSnapshotContent", "VolumeSnapshotContentList",
		"ReplicatedVolumeSnapshot", "ReplicatedVolumeSnapshotList", "ReplicatedVolumeReplica", "ReplicatedVolumeReplicaList":
		c.calls.Add(1)
		return fmt.Errorf("no such kind: %s", name)
	}
	return nil
}

func (c *unavailableSnapshotKindsClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.unavailable(obj); err != nil {
		return err
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *unavailableSnapshotKindsClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.unavailable(list); err != nil {
		return err
	}
	return c.Client.List(ctx, list, opts...)
}

func TestOrdinaryClaimAnswers(t *testing.T) {
	var expected map[string]map[string]string
	require.NoError(t, json.Unmarshal(ordinaryAnswersJSON, &expected))
	cases := ordinaryAnswerCases()
	require.Len(t, expected, len(cases))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, exists := expected[tc.name]
			require.True(t, exists, "missing recorded answers")
			for _, missingKinds := range []bool{false, true} {
				t.Run(fmt.Sprintf("missing-kinds=%t", missingKinds), func(t *testing.T) {
					cl := newFakeClient(ordinaryAnswerObjects(tc)...)
					unavailable := &unavailableSnapshotKindsClient{Client: cl}
					if missingKinds {
						cl = unavailable
					}
					s := newTestScheduler(cl, newTestCache())
					s.targetProvisioners = []string{consts.SdsLocalVolumeProvisioner, consts.SdsReplicatedVolumeProvisioner}
					// Each filter has one surviving node. Prioritize is called per node because
					// concurrent workers do not promise an order for a multi-node response.
					got := map[string]string{
						"filter":              string(rawOrdinaryAnswer(t, s, "filter", []string{"node-a", "node-b"})),
						"prioritize-allowed":  string(rawOrdinaryAnswer(t, s, "prioritize", []string{"node-a"})),
						"prioritize-excluded": string(rawOrdinaryAnswer(t, s, "prioritize", []string{"node-b"})),
					}
					require.Equal(t, want, got, "HTTP response bytes changed")
					// A new PVC with a data source reads the source at any volumeAccess, to place
					// it next to the source data. The only such PVC recorded here is one under
					// Any: when its source cannot be read, it is placed as an ordinary PVC, and the
					// answers above stay the same.
					if tc.bound || tc.source == "ordinary" {
						require.Zero(t, unavailable.calls.Load(), "must not read an optional kind")
					}
				})
			}
		})
	}
}
