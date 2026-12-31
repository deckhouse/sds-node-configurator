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

package utils

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

const (
	cloneUID       = "storage.deckhouse.io/cloneUID="
	OriginMismatch = "Unexpected origin_uuid for LV "
	SourceDeleting = "Source volume is being deleted"
)

func CloneUIDTag(uid types.UID) string { return cloneUID + string(uid) }

func HasCloneUID(tags string) bool {
	for _, tag := range strings.Split(tags, ",") {
		if strings.HasPrefix(strings.TrimSpace(tag), cloneUID) {
			return true
		}
	}
	return false
}

func CloneOwnedBy(tags string, uid types.UID) bool {
	if uid == "" {
		return false
	}
	count := 0
	for _, tag := range strings.Split(tags, ",") {
		if strings.HasPrefix(tag, cloneUID) {
			if tag != CloneUIDTag(uid) {
				return false
			}
			count++
		}
	}
	return count == 1
}

func CloneRejected(llv *v1alpha1.LVMLogicalVolume) bool {
	return llv.Status != nil && llv.Status.Phase == v1alpha1.PhaseFailed &&
		(strings.HasPrefix(llv.Status.Reason, OriginMismatch) || llv.Status.Reason == SourceDeleting)
}

func OriginFailure(lv internal.LVData, expected string) string {
	return fmt.Sprintf("%s%s/%s (UUID %s): expected %s, got %s", OriginMismatch, lv.VGName, lv.LVName, lv.LVUuid, expected, lv.OriginUUID)
}

// Retry a cleanup interrupted after the rejection was committed. Re-read
// both identities: the failed request or its LV may have been replaced.
func RetryOriginCleanup(ctx context.Context, commands Commands, reader client.Reader, obj client.Object, vg, name, expected, failure string) error {
	lv, _, _, err := commands.GetLV(ctx, vg, name)
	var absent *LVNotFoundError
	if errors.As(err, &absent) {
		return nil
	}
	if err != nil {
		return err
	}
	if expected == "" || lv.LVUuid == "" || lv.OriginUUID == "" || lv.OriginUUID == expected || OriginFailure(lv, expected) != failure {
		return nil
	}
	var current client.Object
	switch s := obj.(type) {
	case *v1alpha1.LVMLogicalVolume:
		if WasLLVCreated(s) || !CloneOwnedBy(lv.LvTags, s.UID) || !CheckLVOwnership(s, &lv, nil).Tagged() {
			return nil
		}
		current = &v1alpha1.LVMLogicalVolume{}
	case *v1alpha1.LVMLogicalVolumeSnapshot:
		if s.Status.LVUUID != lv.LVUuid || s.Status.VGUUID != lv.VGUuid || SnapshotVolumeOwnerOf(lv.LvTags, s.Name, s.UID) != SnapshotVolumeOwn {
			return nil
		}
		current = &v1alpha1.LVMLogicalVolumeSnapshot{}
	default:
		return nil
	}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
		return client.IgnoreNotFound(err)
	}
	if current.GetUID() != obj.GetUID() || current.GetResourceVersion() != obj.GetResourceVersion() {
		return nil
	}
	_, err = commands.RemoveLVIfUnchanged(ctx, lv)
	return err
}

// LVM clears origin_uuid when the origin is removed. Before lvcreate the
// child records its origin in the API, then re-reads the source to rule out
// deletion. Deletion reads the children after its timestamp is set, so at
// least one of the two operations observes the other, even across restarts.
func CheckPendingClones(ctx context.Context, reader client.Reader, commands Commands, lv internal.LVData) error {
	if lv.LVUuid == "" {
		return nil
	}
	var volumes v1alpha1.LVMLogicalVolumeList
	if err := reader.List(ctx, &volumes, client.UnsafeDisableDeepCopy); err != nil {
		return fmt.Errorf("cannot check pending clones: %w", err)
	}
	for i := range volumes.Items {
		child := &volumes.Items[i]
		if child.Spec.Source == nil || child.DeletionTimestamp != nil || WasLLVCreated(child) || child.Status == nil ||
			child.Status.OriginUUID != lv.LVUuid || child.Status.VerifiedLVUUID != "" || CloneRejected(child) {
			continue
		}
		// A transient error (including a command deadline) can leave an
		// unpublished child Failed. Release only if no result needs checking.
		if child.Status.Phase == v1alpha1.PhaseFailed {
			result, _, _, err := commands.GetLV(ctx, lv.VGName, child.Spec.ActualLVNameOnTheNode)
			var absent *LVNotFoundError
			if errors.As(err, &absent) || err == nil && !CloneOwnedBy(result.LvTags, child.UID) {
				continue
			}
		}
		return fmt.Errorf("waiting for clone %s to verify its origin_uuid", child.Name)
	}
	return nil
}
