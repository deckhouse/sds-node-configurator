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
	"strings"
	"testing"

	"github.com/slok/kubewebhook/v2/pkg/model"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/deckhouse/sds-common-lib/logger"
	cn "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

func testLLV(name, pool, sourceKind, source string) *cn.LVMLogicalVolume {
	llv := &cn.LVMLogicalVolume{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if pool != "" {
		llv.Spec.Thin = &cn.LVMLogicalVolumeThinSpec{PoolName: pool}
	}
	if source != "" {
		llv.Spec.Source = &cn.LVMLogicalVolumeSource{Kind: sourceKind, Name: source}
	}
	return llv
}

func TestLLVValidate(t *testing.T) {
	const llvKind, llvsKind = "LVMLogicalVolume", "LVMLogicalVolumeSnapshot"

	tests := []struct {
		name        string
		op          model.AdmissionReviewOp
		llv         *cn.LVMLogicalVolume
		wantMessage string
	}{
		{name: "a clone in the pool of its source", op: model.OperationCreate, llv: testLLV("clone", "pool-a", llvKind, "thin")},
		{name: "a clone in another pool", op: model.OperationCreate, llv: testLLV("clone", "pool-b", llvKind, "thin"), wantMessage: "the source LVMLogicalVolume thin is in the thin pool pool-a"},
		{name: "a clone of a thick volume", op: model.OperationCreate, llv: testLLV("clone", "pool-a", llvKind, "thick"), wantMessage: "is not thin"},
		{name: "a source that does not exist", op: model.OperationCreate, llv: testLLV("clone", "pool-b", llvKind, "absent")},
		{name: "a restored volume", op: model.OperationCreate, llv: testLLV("restored", "pool-b", llvsKind, "thin")},
		{name: "a volume without a source", op: model.OperationCreate, llv: testLLV("plain", "pool-b", "", "")},
		{name: "an update of an existing clone", op: model.OperationUpdate, llv: testLLV("clone", "pool-b", llvKind, "thin")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cl := newLVGFakeClient(t, nil, testLLV("thin", "pool-a", "", ""), testLLV("thick", "", "", ""))

			got, err := LLVValidate(cl, logger.NewNop())(context.Background(), &model.AdmissionReview{Operation: tt.op}, tt.llv)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Valid != (tt.wantMessage == "") || !strings.Contains(got.Message, tt.wantMessage) {
				t.Fatalf("want a message with %q, got valid=%t message=%q", tt.wantMessage, got.Valid, got.Message)
			}
		})
	}
}
