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

package handlers

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/slok/kubewebhook/v2/pkg/model"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/deckhouse/sds-common-lib/logger"
	cn "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

func testLLV(name, pool, sourceKind, source string) *cn.LVMLogicalVolume {
	llv := &cn.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: cn.LVMLogicalVolumeSpec{LVMVolumeGroupName: "vg"}}
	if pool != "" {
		llv.Spec.Thin = &cn.LVMLogicalVolumeThinSpec{PoolName: pool}
	}
	if source != "" {
		llv.Spec.Source = &cn.LVMLogicalVolumeSource{Kind: sourceKind, Name: source}
	}
	return llv
}

// thinPoolObjects are an LVMVolumeGroup with pool-a and pool-b in its spec and
// "manual" only on the node, and a volume with a snapshot in pool-a and in manual.
func thinPoolObjects() []client.Object {
	lvg := testLVG("vg", "worker-1", "vg-data")
	lvg.Spec.ThinPools = []cn.LVMVolumeGroupThinPoolSpec{{Name: "pool-a"}, {Name: "pool-b"}}
	lvg.Status.ThinPools = []cn.LVMVolumeGroupThinPoolStatus{{Name: "pool-a"}, {Name: "pool-b"}, {Name: "manual"}}
	thin := testLLV("thin", "pool-a", "", "")
	thin.UID = "current-volume"
	staleSource := placedLLVS("stale-source-snap", "thin", "")
	staleSource.Status.SourceRef = &cn.LVMLogicalVolumeSnapshotSourceRef{Kind: llvSourceKindLLV, Name: "thin", UID: "original-volume"}
	differentAddress := placedLLVS("different-address-snap", "thin", "")
	differentAddress.Status.ActualLVNameOnTheNode = "original-lv"
	return []client.Object{
		lvg,
		thin, testLLV("thick", "", "", ""), testLLV("outside", "manual", "", ""),
		testLLV("legacy-restore", "pool-a", llvSourceKindLLVS, "older-snap"),
		testLLVS("legacy-restore-snap", "legacy-restore"), staleSource, differentAddress,
		testLLVS("thin-snap", "thin"), testLLVS("outside-snap", "outside"), testLLVS("sourceless-snap", "absent"),
		placedLLVS("placed-snap", "absent", "pool-a"), placedLLVS("placed-outside-snap", "absent", "manual"),
		placedLLVS("moved-snap", "outside", "pool-a"), placedLLVS("moved-outside-snap", "thin", "manual"),
	}
}

func testLLVS(name, source string) *cn.LVMLogicalVolumeSnapshot {
	return &cn.LVMLogicalVolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       cn.LVMLogicalVolumeSnapshotSpec{LVMLogicalVolumeName: source},
	}
}

// placedLLVS has the thin pool in the status.
func placedLLVS(name, source, pool string) *cn.LVMLogicalVolumeSnapshot {
	llvs := testLLVS(name, source)
	llvs.Status = &cn.LVMLogicalVolumeSnapshotStatus{ActualThinPoolNameOnTheNode: pool}
	return llvs
}

func failingGets() *interceptor.Funcs {
	return &interceptor.Funcs{Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return errors.New("the API server does not answer")
	}}
}

func TestLLVValidate(t *testing.T) {
	const (
		llvKind, llvsKind = "LVMLogicalVolume", "LVMLogicalVolumeSnapshot"
		outsideSpec       = "the thin pool manual is not in spec.thinPools of the LVMVolumeGroup vg"
		poolMismatch      = "set spec.thin.poolName to pool-a"
	)
	otherGroup := testLLV("plain", "manual", "", "")
	otherGroup.Spec.LVMVolumeGroupName = "absent"

	tests := []struct {
		name        string
		op          model.AdmissionReviewOp
		llv         *cn.LVMLogicalVolume
		getFails    bool
		wantMessage string
	}{
		{name: "a clone in the pool of its source", op: model.OperationCreate, llv: testLLV("clone", "pool-a", llvKind, "thin")},
		{name: "a clone in another pool", op: model.OperationCreate, llv: testLLV("clone", "pool-b", llvKind, "thin"), wantMessage: "the source LVMLogicalVolume thin is in the thin pool pool-a"},
		{name: "a clone of a thick volume", op: model.OperationCreate, llv: testLLV("clone", "pool-a", llvKind, "thick"), wantMessage: "is not thin"},
		{name: "a clone of a volume outside the spec", op: model.OperationCreate, llv: testLLV("clone", "manual", llvKind, "outside"), wantMessage: outsideSpec},
		{name: "a source that does not exist", op: model.OperationCreate, llv: testLLV("clone", "pool-b", llvKind, "absent")},
		{name: "a volume restored from a snapshot", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "thin-snap")},
		{name: "a snapshot with the pool known from its source volume", op: model.OperationCreate, llv: testLLV("restored", "pool-b", llvsKind, "thin-snap"), wantMessage: poolMismatch},
		{name: "a volume restored from a snapshot outside the spec", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "outside-snap"), wantMessage: outsideSpec},
		{name: "a volume restored from a snapshot without its volume", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "sourceless-snap")},
		{name: "a source volume reused under the same name", op: model.OperationCreate, llv: testLLV("restored", "pool-b", llvsKind, "stale-source-snap")},
		{name: "a source volume under a different LVM name", op: model.OperationCreate, llv: testLLV("restored", "pool-b", llvsKind, "different-address-snap")},
		{name: "a legacy restored source volume whose spec may name the wrong pool", op: model.OperationCreate, llv: testLLV("restored", "pool-b", llvsKind, "legacy-restore-snap")},
		{name: "a snapshot without its volume, in a recorded pool of the spec", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "placed-snap")},
		{name: "a snapshot in another pool of the spec than the restored volume names", op: model.OperationCreate, llv: testLLV("restored", "pool-b", llvsKind, "placed-snap"), wantMessage: poolMismatch},
		{name: "a snapshot without its volume, in a recorded pool outside the spec", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "placed-outside-snap"), wantMessage: outsideSpec},
		{name: "the recorded pool is believed over the spec of the source", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "moved-snap")},
		{name: "the recorded pool outside the spec is believed over the spec of the source", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "moved-outside-snap"), wantMessage: outsideSpec},
		{name: "a snapshot that does not exist", op: model.OperationCreate, llv: testLLV("restored", "pool-a", llvsKind, "absent")},
		{name: "a volume in a pool of the spec", op: model.OperationCreate, llv: testLLV("plain", "pool-b", "", "")},
		{name: "a volume in a pool outside the spec", op: model.OperationCreate, llv: testLLV("plain", "manual", "", ""), wantMessage: outsideSpec},
		{name: "a thick volume", op: model.OperationCreate, llv: testLLV("plain", "", "", "")},
		{name: "an LVMVolumeGroup that does not exist", op: model.OperationCreate, llv: otherGroup},
		{name: "an API server that does not answer", op: model.OperationCreate, llv: testLLV("plain", "manual", "", ""), getFails: true},
		{name: "an update of an existing clone", op: model.OperationUpdate, llv: testLLV("clone", "pool-b", llvKind, "thin")},
		{name: "an update of an existing volume outside the spec", op: model.OperationUpdate, llv: testLLV("outside", "manual", "", "")},
		{name: "an update of an existing restore in another pool", op: model.OperationUpdate, llv: testLLV("restored", "pool-b", llvsKind, "placed-snap")},
		{name: "deletion of an existing restore in another pool", op: model.OperationDelete, llv: testLLV("restored", "pool-b", llvsKind, "placed-snap")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var funcs *interceptor.Funcs
			if tt.getFails {
				funcs = failingGets()
			}
			cl := newLVGFakeClient(t, funcs, thinPoolObjects()...)

			got, err := LLVValidate(cl, logger.NewNop())(context.Background(), &model.AdmissionReview{Operation: tt.op}, tt.llv)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Valid != (tt.wantMessage == "") || !strings.Contains(got.Message, tt.wantMessage) {
				t.Fatalf("want a message with %q, got valid=%t message=%q", tt.wantMessage, got.Valid, got.Message)
			}
			if tt.wantMessage == poolMismatch && (!strings.Contains(got.Message, "spec.thin.poolName is pool-b") || !strings.Contains(got.Message, tt.llv.Spec.Source.Name)) {
				t.Fatalf("the refusal must name the requested pool and source snapshot: %q", got.Message)
			}
		})
	}
}
