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

package crdtests

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

const sdsNodeConfiguratorFinalizer = "storage.deckhouse.io/sds-node-configurator"

func TestLLVSCreateWithoutActualSnapshotName(t *testing.T) {
	llvs := createLLVS(t, "llvs-create-omit-actual", v1alpha1.LVMLogicalVolumeSnapshotSpec{
		LVMLogicalVolumeName: "src-llv",
	})
	t.Logf("Create without actualSnapshotNameOnTheNode: Accepted")
	t.Logf("spec JSON (omitempty): %s", mustJSON(t, llvs.Spec))
}

func TestLLVSUpdateAddFinalizerWithEmptyActual(t *testing.T) {
	ctx := context.Background()
	name := "llvs-update-finalizer-empty-actual"
	_ = createLLVS(t, name, v1alpha1.LVMLogicalVolumeSnapshotSpec{
		LVMLogicalVolumeName: "src-llv",
	})
	t.Logf("Create without actual: Accepted")

	got := getLLVS(t, name)
	got.Finalizers = append(got.Finalizers, sdsNodeConfiguratorFinalizer)
	got.Spec.ActualSnapshotNameOnTheNode = ""
	t.Logf("before Update: finalizers=%v spec JSON=%s", got.Finalizers, mustJSON(t, got.Spec))

	if err := k8sClient.Update(ctx, got); err != nil {
		t.Fatalf("Update with finalizer and empty actual (regression for minLength reject): %v", err)
	}
	t.Logf("Update (finalizer + empty actual): Accepted — omitempty/minLength contract OK")

	after := getLLVS(t, name)
	if len(after.Finalizers) == 0 || after.Finalizers[0] != sdsNodeConfiguratorFinalizer {
		t.Fatalf("finalizer not persisted: %#v", after.Finalizers)
	}
	t.Logf("after Get: finalizers=%v actual=%q", after.Finalizers, after.Spec.ActualSnapshotNameOnTheNode)
}

func TestLLVSActualSnapshotNameImmutable(t *testing.T) {
	ctx := context.Background()
	name := "llvs-actual-immutable"
	_ = createLLVS(t, name, v1alpha1.LVMLogicalVolumeSnapshotSpec{
		LVMLogicalVolumeName:        "src-llv",
		ActualSnapshotNameOnTheNode: "snap-a",
	})
	t.Logf("Create with actual=snap-a: Accepted")

	got := getLLVS(t, name)
	got.Spec.ActualSnapshotNameOnTheNode = "snap-b"
	t.Logf("trying Update actual snap-a -> snap-b")

	err := k8sClient.Update(ctx, got)
	if err == nil {
		t.Fatal("expected Reject when changing actualSnapshotNameOnTheNode, got success")
	}
	if !apierrors.IsInvalid(err) && !apierrors.IsBadRequest(err) {
		t.Fatalf("expected Invalid/BadRequest, got %T: %v", err, err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "immutable") &&
		!strings.Contains(err.Error(), "actualSnapshotNameOnTheNode") {
		t.Fatalf("error should mention immutable / field name, got: %v", err)
	}
	t.Logf("Update rename: Rejected as expected: %v", err)
}

// Use unstructured objects so omitempty cannot erase the explicit empty value.
func TestLLVSExplicitEmptyActual(t *testing.T) {
	for _, initialEmpty := range []bool{false, true} {
		name := "llvs-raw-omitted"
		if initialEmpty {
			name = "llvs-raw-empty"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			obj := &unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": v1alpha1.SchemeGroupVersion.String(), "kind": "LVMLogicalVolumeSnapshot",
				"metadata": map[string]interface{}{"name": name},
				"spec":     map[string]interface{}{"lvmLogicalVolumeName": "source"},
			}}
			t.Cleanup(func() { deleteLLVS(t, name) })
			setEmpty := func(empty bool) {
				if empty {
					if err := unstructured.SetNestedField(obj.Object, "", "spec", "actualSnapshotNameOnTheNode"); err != nil {
						t.Fatal(err)
					}
				} else {
					unstructured.RemoveNestedField(obj.Object, "spec", "actualSnapshotNameOnTheNode")
				}
			}
			check := func(empty bool) {
				t.Helper()
				if err := k8sClient.Get(ctx, client.ObjectKey{Name: name}, obj); err != nil {
					t.Fatal(err)
				}
				value, found, err := unstructured.NestedString(obj.Object, "spec", "actualSnapshotNameOnTheNode")
				if err != nil || found != empty || value != "" {
					t.Fatalf("explicit empty persisted=%t, want %t: value=%q err=%v", found, empty, value, err)
				}
			}
			setEmpty(initialEmpty)
			if err := k8sClient.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
			check(initialEmpty)
			// Both directions and preservation of an explicit empty value must work.
			for _, empty := range []bool{!initialEmpty, true, true, false} {
				setEmpty(empty)
				if err := k8sClient.Update(ctx, obj); err != nil {
					t.Fatalf("empty=%t rejected: %v", empty, err)
				}
				check(empty)
			}
		})
	}
}

func TestLLVSCreateWithExplicitEmptyActual(t *testing.T) {
	llvs := createLLVS(t, "llvs-create-empty-actual", v1alpha1.LVMLogicalVolumeSnapshotSpec{
		LVMLogicalVolumeName:        "src-llv",
		ActualSnapshotNameOnTheNode: "",
	})
	t.Logf("Create with explicit actual=\"\": Accepted")
	t.Logf("spec JSON (empty string omitted by omitempty): %s", mustJSON(t, llvs.Spec))
}

func createLLVS(t *testing.T, name string, spec v1alpha1.LVMLogicalVolumeSnapshotSpec) *v1alpha1.LVMLogicalVolumeSnapshot {
	t.Helper()
	llvs := &v1alpha1.LVMLogicalVolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       spec,
	}
	t.Cleanup(func() { deleteLLVS(t, name) })

	if err := k8sClient.Create(context.Background(), llvs); err != nil {
		t.Fatalf("Create LLVS %q: %v", name, err)
	}
	return llvs
}

func getLLVS(t *testing.T, name string) *v1alpha1.LVMLogicalVolumeSnapshot {
	t.Helper()
	got := &v1alpha1.LVMLogicalVolumeSnapshot{}
	if err := k8sClient.Get(context.Background(), client.ObjectKey{Name: name}, got); err != nil {
		t.Fatalf("Get LLVS %q: %v", name, err)
	}
	return got
}

func deleteLLVS(t *testing.T, name string) {
	t.Helper()
	ctx := context.Background()
	cur := &v1alpha1.LVMLogicalVolumeSnapshot{}
	key := client.ObjectKey{Name: name}
	if err := k8sClient.Get(ctx, key, cur); err != nil {
		return
	}
	if len(cur.Finalizers) > 0 {
		cur.Finalizers = nil
		_ = k8sClient.Update(ctx, cur)
	}
	_ = k8sClient.Delete(ctx, cur)
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return string(b)
}

// A name chosen at creation must survive every update, including omission of
// the optional field. The API must reject the first step of a remove/rename.
func TestLLVSNameFixedAtCreate(t *testing.T) {
	for _, tc := range []struct {
		name, initial, next string
		allowed             bool
	}{
		{name: "omitted-to-name", next: "other"},
		{name: "name-to-omitted", initial: "physical"},
		{name: "omitted-to-omitted", allowed: true},
		{name: "name-to-same", initial: "physical", next: "physical", allowed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj := createLLVS(t, "fixed-"+tc.name, v1alpha1.LVMLogicalVolumeSnapshotSpec{LVMLogicalVolumeName: "source", ActualSnapshotNameOnTheNode: tc.initial})
			obj.Spec.ActualSnapshotNameOnTheNode = tc.next
			err := k8sClient.Update(context.Background(), obj)
			if tc.allowed {
				if err != nil {
					t.Fatalf("unchanged effective name rejected: %v", err)
				}
				return
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("expected immutable-name rejection, got %v", err)
			}
			saved := getLLVS(t, obj.Name)
			if saved.Spec.ActualSnapshotNameOnTheNode != tc.initial {
				t.Fatalf("name changed: %+v", saved.Spec)
			}
			// A rejected omission cannot open a route to a second name.
			if tc.initial != "" && tc.next == "" {
				saved.Spec.ActualSnapshotNameOnTheNode = "another"
				if err := k8sClient.Update(context.Background(), saved); !apierrors.IsInvalid(err) {
					t.Fatalf("remove/rename accepted: %v", err)
				}
			}
		})
	}
}

// The messages of the rules on the placement of a snapshot in its status.
const (
	sourceRefFixed  = "status.sourceRef cannot be changed or removed once set"
	nodeFixed       = "status.nodeName cannot be changed or removed once set"
	groupFixed      = "status.actualVGNameOnTheNode cannot be changed or removed once set"
	volumeNameAlone = "status.actualLVNameOnTheNode can be set only together with status.nodeName and status.actualVGNameOnTheNode"
	sourceRefAlone  = "status.sourceRef can be set only together with status.nodeName"
)

// statusWrite is one write of the status subresource of a snapshot: the status
// it sends, nil for an object without the key status, which the API server
// takes as the removal of the whole status.
type statusWrite *v1alpha1.LVMLogicalVolumeSnapshotStatus

// writeStatus sends status as the status of the snapshot name through the
// status subresource and returns the error of the write.
func writeStatus(t *testing.T, name string, status statusWrite) error {
	t.Helper()
	cur := getLLVS(t, name)
	cur.Status = (*v1alpha1.LVMLogicalVolumeSnapshotStatus)(status).DeepCopy()
	return k8sClient.Status().Update(context.Background(), cur)
}

// The placement of a snapshot in its status — the node, the Volume Group and
// the source object (sourceRef) — once written is neither changed nor
// erased, by any write of the status, the removal of the whole status among
// them; the volume name of the source comes only with the node and the
// Volume Group, and sourceRef only with the node. Every write the agent makes
// passes: a wait of admission with the node, the group and sourceRef and no
// volume name, write 1 over it with the pool, write 2 with the same sourceRef
// and the volume name for the first time, Created and Failed over write 2
// with the same sourceRef, a wait without a node, a wait with a group of an
// empty name, sourceRef written into the status of an earlier version, and a
// refusal with the node, the group and the volume name. Each rule holds on a
// write without the status by itself: the removal of a status with the group
// and no node is rejected by the rule on the group, the only one that applies.
func TestLLVSStatusPlacementAndSourceRef(t *testing.T) {
	ref := &v1alpha1.LVMLogicalVolumeSnapshotSourceRef{Kind: "LVMLogicalVolume", Name: "source", UID: "uid-1"}
	other := &v1alpha1.LVMLogicalVolumeSnapshotSourceRef{Kind: "LVMLogicalVolume", Name: "source", UID: "uid-2"}
	status := func(mutate func(*v1alpha1.LVMLogicalVolumeSnapshotStatus)) statusWrite {
		s := &v1alpha1.LVMLogicalVolumeSnapshotStatus{Phase: "Pending", Reason: "waiting"}
		mutate(s)
		return s
	}
	wait := func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
		s.NodeName, s.ActualVGNameOnTheNode, s.SourceRef = "node-a", "vg", ref.DeepCopy()
	}
	placed := func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) { s.NodeName, s.ActualVGNameOnTheNode = "node-a", "vg" }
	// groupOnly is a status no agent writes, which a write of the status
	// subresource can: the group without the node.
	groupOnly := func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) { s.ActualVGNameOnTheNode = "vg" }
	write1 := func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
		wait(s)
		s.ActualThinPoolNameOnTheNode, s.Reason = "pool", "Snapshot admitted"
	}
	write2 := func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
		write1(s)
		s.ActualLVNameOnTheNode, s.Reason = "source", "Creating volume"
	}
	earlier := func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
		placed(s)
		s.ActualLVNameOnTheNode, s.Reason = "source", "Creating volume"
	}
	for _, tc := range []struct {
		name   string
		before []statusWrite
		write  statusWrite
		// rule is a part of the message of the rule that rejects the write,
		// "" for a write that passes.
		rule string
	}{
		// What the agent writes.
		{name: "a wait with the node, the group and sourceRef", write: status(wait)},
		{name: "write 1 over the wait", before: []statusWrite{status(wait)}, write: status(write1)},
		{name: "write 2 with the same sourceRef", before: []statusWrite{status(wait), status(write1)}, write: status(write2)},
		{name: "Created over write 2 with the same sourceRef", before: []statusWrite{status(wait), status(write1), status(write2)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			write2(s)
			s.Phase, s.Reason = "Created", ""
		})},
		{name: "Failed over write 2 with the same sourceRef", before: []statusWrite{status(wait), status(write1), status(write2)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			write2(s)
			s.Phase, s.Reason = "Failed", "refused"
		})},
		{name: "a wait without a node", write: status(func(*v1alpha1.LVMLogicalVolumeSnapshotStatus) {})},
		{name: "a wait with a group of an empty name", write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			wait(s)
			s.ActualVGNameOnTheNode = ""
		})},
		{name: "sourceRef into the status of an earlier version", before: []statusWrite{status(earlier)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			earlier(s)
			s.SourceRef = ref.DeepCopy()
		})},
		{name: "a refusal with the node, the group and the volume name", write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			placed(s)
			s.Phase, s.ActualLVNameOnTheNode, s.Reason = "Failed", "source", "refused"
		})},
		// sourceRef once written.
		{name: "sourceRef changed", before: []statusWrite{status(wait)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			wait(s)
			s.SourceRef = other.DeepCopy()
		}), rule: sourceRefFixed},
		{name: "sourceRef removed", before: []statusWrite{status(wait)}, write: status(placed), rule: sourceRefFixed},
		// The rule on the node rejects this write too; the rule on sourceRef
		// must as well, or it would not hold on a write without the status.
		{name: "the status removed after sourceRef", before: []statusWrite{status(wait)}, write: nil, rule: sourceRefFixed},
		// The node and the group once written.
		{name: "the node changed", before: []statusWrite{status(placed)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			placed(s)
			s.NodeName = "node-b"
		}), rule: nodeFixed},
		{name: "the node erased", before: []statusWrite{status(placed)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			placed(s)
			s.NodeName = ""
		}), rule: nodeFixed},
		{name: "the group changed", before: []statusWrite{status(placed)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			placed(s)
			s.ActualVGNameOnTheNode = "vg2"
		}), rule: groupFixed},
		{name: "the group erased", before: []statusWrite{status(placed)}, write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			placed(s)
			s.ActualVGNameOnTheNode = ""
		}), rule: groupFixed},
		{name: "the status removed after the node", before: []statusWrite{status(placed)}, write: nil, rule: nodeFixed},
		// With the group and no node only the rule on the group applies: it
		// must hold on a write without the status by itself.
		{name: "the status removed after the group", before: []statusWrite{status(groupOnly)}, write: nil, rule: groupFixed},
		// A first write of an incomplete placement.
		{name: "the volume name without the group", write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			s.NodeName, s.ActualLVNameOnTheNode = "node-a", "source"
		}), rule: volumeNameAlone},
		{name: "the volume name without the node", write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			s.ActualVGNameOnTheNode, s.ActualLVNameOnTheNode = "vg", "source"
		}), rule: volumeNameAlone},
		{name: "sourceRef without the node", write: status(func(s *v1alpha1.LVMLogicalVolumeSnapshotStatus) {
			s.SourceRef = ref.DeepCopy()
		}), rule: sourceRefAlone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := "placement-" + strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(tc.name, " ", "-"), ",", ""))
			createLLVS(t, name, v1alpha1.LVMLogicalVolumeSnapshotSpec{LVMLogicalVolumeName: "source"})
			for i, before := range tc.before {
				if err := writeStatus(t, name, before); err != nil {
					t.Fatalf("write %d before the case rejected: %v", i+1, err)
				}
			}
			was := getLLVS(t, name).Status
			err := writeStatus(t, name, tc.write)
			if tc.rule == "" {
				if err != nil {
					t.Fatalf("a write the agent makes is rejected: %v", err)
				}
				return
			}
			if !apierrors.IsInvalid(err) {
				t.Fatalf("expected a rejection, got %v", err)
			}
			if !strings.Contains(err.Error(), tc.rule) {
				t.Fatalf("expected a rejection by the rule %q, got %v", tc.rule, err)
			}
			if got := getLLVS(t, name).Status; mustJSON(t, got) != mustJSON(t, was) {
				t.Fatalf("the status changed: %s, was %s", mustJSON(t, got), mustJSON(t, was))
			}
		})
	}
}
