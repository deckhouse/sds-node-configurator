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

package llv

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/cache"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// eventReasonAdoptedFromLINSTOR is the Event of a Logical Volume without a tag that
// was accepted by the names the LINSTOR migrator gives.
const eventReasonAdoptedFromLINSTOR = "AdoptedFromLINSTOR"

// erasedVolume identifies a finished cleanup in Reconciler.erased. The tag says
// whose a Logical Volume is, not that it is the one that was erased, so its UUID
// and size are a part of it.
type erasedVolume struct {
	uid            types.UID
	lvUUID, method string
	size           int64
}

// ensureLVIsOwn reports whether the LVMLogicalVolume may go on to be served: there
// is no Logical Volume under its name yet, or there is one and it is its own. One
// created before the tags were introduced is tagged here. One that is not the
// volume's own fails the resource and is left alone. The exception is a volume
// migrated from LINSTOR, see isLINSTORVolume.
func (r *Reconciler) ensureLVIsOwn(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, vgName string) (bool, error) {
	lvName := llv.Spec.ActualLVNameOnTheNode
	lv := r.sdsCache.FindLV(vgName, lvName)
	if lv == nil || !lv.Exist {
		return true, nil
	}

	ownership, err := r.llvCl.LVOwnership(ctx, llv, &lv.Data)
	if err != nil {
		return false, err
	}

	// A refusal is confirmed as well: the size in the cache can lag behind the one
	// recorded after an extension.
	if ownership.NeedsTag || !ownership.Own {
		var data internal.LVData
		data, ownership, err = r.readLVOwnership(ctx, llv, vgName)
		if err != nil {
			return false, err
		}
		if ownership.NeedsTag {
			if err := r.tagLV(ctx, llv, data); err != nil {
				return false, err
			}
		}
		accept := false
		if !ownership.Own && !ownership.Foreign {
			if accept, err = r.isLINSTORVolume(ctx, llv, data); err != nil {
				return false, err
			}
		}
		if accept {
			// The tag goes first: whatever happens next, the Logical Volume is known
			// by it, and nothing but this place takes one without a tag.
			if err := r.tagLV(ctx, llv, data); err != nil {
				return false, err
			}
			r.reportAdoptedFromLINSTOR(llv, data)
			ownership = utils.LVOwnership{Own: true}
		}
	}

	if !ownership.Own {
		r.log.Warn(fmt.Sprintf("the LVMLogicalVolume %s is not served: %s", llv.Name, ownership.Reason))
		return false, r.llvCl.UpdatePhaseIfNeeded(ctx, llv, v1alpha1.PhaseFailed, ownership.Reason)
	}
	return true, nil
}

// isLINSTORVolume reports whether lv is the Logical Volume of LINSTOR that the
// migrator of sds-replicated-volume created llv for. A failure to find out is a no.
// The LVMLogicalVolumes are read from the API server: another claimant may not be in
// the cache yet, and llv itself may be behind. An llv that has changed since is an
// error: neither its size nor its status is good for the decision.
func (r *Reconciler) isLINSTORVolume(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, lv internal.LVData) (bool, error) {
	if !utils.IsNamedByLINSTORMigrator(llv) {
		return false, nil
	}

	list := &v1alpha1.LVMLogicalVolumeList{}
	if err := r.apiReader.List(ctx, list); err != nil {
		r.log.Error(fmt.Sprintf("LV %s of VG %s is not accepted from LINSTOR for the LVMLogicalVolume %s: unable to list the LVMLogicalVolumes", lv.LVName, lv.VGName, llv.Name), logger.Err(err))
		return false, nil
	}
	for i := range list.Items {
		if current := &list.Items[i]; current.Name == llv.Name && current.ResourceVersion != llv.ResourceVersion {
			return false, fmt.Errorf("the LVMLogicalVolume %s has changed since it was read, LV %s of VG %s is not accepted from LINSTOR on this pass", llv.Name, lv.LVName, lv.VGName)
		}
	}
	if doubt := utils.LINSTORVolumeDoubt(llv, &lv, list.Items); doubt != "" {
		r.log.Warn(fmt.Sprintf("LV %s of VG %s is not accepted from LINSTOR for the LVMLogicalVolume %s: %s", lv.LVName, lv.VGName, llv.Name, doubt))
		return false, nil
	}
	return true, nil
}

func (r *Reconciler) reportAdoptedFromLINSTOR(llv *v1alpha1.LVMLogicalVolume, lv internal.LVData) {
	message := fmt.Sprintf("LV %s of VG %s (UUID %s, size %s) was created by LINSTOR and is accepted as the volume of this resource by the names the migrator gave them. The LV is tagged %s",
		lv.LVName, lv.VGName, lv.LVUuid, lv.LVSize.String(), utils.LLVTag(llv.Name))
	r.log.Info(fmt.Sprintf("LVMLogicalVolume %s: %s", llv.Name, message))
	if r.recorder != nil {
		r.recorder.Eventf(llv, nil, corev1.EventTypeNormal, eventReasonAdoptedFromLINSTOR, "AdoptVolume", "%s", message)
	}
}

// tagLV tags the Logical Volume lv describes, provided it has not changed since it
// was read, and makes sure that it is the volume's own by the tag now.
func (r *Reconciler) tagLV(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, lv internal.LVData) error {
	tag := utils.LLVTag(llv.Name)
	cmd, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) (string, error) {
		return r.commands.LVChangeAddTagIfUnchanged(ctx, lv, tag)
	})
	r.log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
	if err != nil {
		return fmt.Errorf("unable to add the tag %s to LV %s of VG %s: %w", tag, lv.LVName, lv.VGName, err)
	}

	tagged, cmd, _, err := r.commands.GetLV(lv.VGName, lv.LVName)
	r.log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
	if err != nil {
		return fmt.Errorf("unable to read LV %s of VG %s after adding the tag %s: %w", lv.LVName, lv.VGName, tag, err)
	}
	if tagged.LVUuid != lv.LVUuid || !utils.CheckLVOwnership(llv, &tagged, nil).Tagged() {
		return fmt.Errorf("LV %s of VG %s has changed since it was read, the tag %s is not added", lv.LVName, lv.VGName, tag)
	}

	r.log.Info(fmt.Sprintf("tagged LV %s of VG %s as belonging to the LVMLogicalVolume %s", lv.LVName, lv.VGName, llv.Name))
	r.sdsCache.SetLVTags(lv.VGName, lv.LVName, tagged.LvTags)
	return nil
}

// readLVOwnership decides on what LVM reports now. The cache is as old as the last
// scan, and the name may have been given to another Logical Volume since.
func (r *Reconciler) readLVOwnership(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, vgName string) (internal.LVData, utils.LVOwnership, error) {
	data, cmd, _, err := r.commands.GetLV(vgName, llv.Spec.ActualLVNameOnTheNode)
	r.log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
	if err != nil {
		return internal.LVData{}, utils.LVOwnership{}, fmt.Errorf("unable to read LV %s of VG %s: %w", llv.Spec.ActualLVNameOnTheNode, vgName, err)
	}
	ownership, err := r.llvCl.LVOwnership(ctx, llv, &data)
	return data, ownership, err
}

func (r *Reconciler) checkOwnLVOnNode(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, vgName string) error {
	_, ownership, err := r.readLVOwnership(ctx, llv, vgName)
	if err != nil {
		return err
	}
	if !ownership.Own {
		return errors.New(ownership.Reason)
	}
	if !ownership.Tagged() {
		return fmt.Errorf("LV %s of VG %s has lost its tag %s", llv.Spec.ActualLVNameOnTheNode, vgName, utils.LLVTag(llv.Name))
	}
	return nil
}

// checkSourceLV makes sure that the Logical Volume a new one is about to be created
// from is the one of the source resource. lvcreate addresses it by name, and
// whatever has the name would be copied without a word.
func (r *Reconciler) checkSourceLV(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, vgName, sourceLVName string) error {
	source := llv.Spec.Source
	lv, cmd, _, err := r.commands.GetLV(vgName, sourceLVName)
	r.log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
	if err != nil {
		return fmt.Errorf("unable to read the source LV %s of VG %s: %w", sourceLVName, vgName, err)
	}

	if source.Kind == "LVMLogicalVolumeSnapshot" {
		if !utils.IsLVOfSnapshot(source.Name, &lv) {
			return fmt.Errorf("the source LV %s of VG %s is not tagged as belonging to the LVMLogicalVolumeSnapshot %s, so its data may be of another volume", sourceLVName, vgName, source.Name)
		}
		return nil
	}

	sourceLLV := &v1alpha1.LVMLogicalVolume{}
	if err := r.cl.Get(ctx, client.ObjectKey{Name: source.Name}, sourceLLV); err != nil {
		return fmt.Errorf("unable to get the source LVMLogicalVolume %s: %w", source.Name, err)
	}
	ownership, err := r.llvCl.LVOwnership(ctx, sourceLLV, &lv)
	if err != nil {
		return err
	}
	if !ownership.Own {
		return fmt.Errorf("the source is not the volume of the LVMLogicalVolume %s: %s", source.Name, ownership.Reason)
	}
	if !ownership.Tagged() {
		return fmt.Errorf("the source LV %s of VG %s has not been tagged for the LVMLogicalVolume %s yet", sourceLVName, vgName, source.Name)
	}
	return nil
}

func (r *Reconciler) deleteLVIfNeeded(ctx context.Context, vgName string, llv *v1alpha1.LVMLogicalVolume) (bool, error) {
	log := r.log
	lvName := llv.Spec.ActualLVNameOnTheNode

	cached := r.sdsCache.FindLV(vgName, lvName)
	var lv *internal.LVData
	if cached != nil && cached.Exist {
		data, cmd, _, err := r.commands.GetLV(vgName, lvName)
		log.Debug(fmt.Sprintf("ran cmd: %s", cmd))
		if err == nil {
			lv = &data
		} else {
			log.Warn(fmt.Sprintf("unable to read LV %s of VG %s, looking for it among all the Logical Volumes", lvName, vgName), logger.Err(err))
		}
	}
	if lv == nil {
		// The cache may be empty or behind, and the finalizer is what keeps the
		// Logical Volume from being forgotten on the node.
		vgFound, data, err := r.readLVFromNode(ctx, vgName, "", lvName)
		if err != nil {
			return true, r.unreadableLVM(err)
		}
		if !vgFound {
			return true, holdDeletion("VG %s is not found on the node %s, so nothing confirms that LV %s is gone: its disk may be missing. If the Volume Group is lost for good, delete its LVMVolumeGroup", vgName, r.cfg.NodeName, lvName)
		}
		if data == nil {
			log.Info(fmt.Sprintf("LV %s is not in VG %s", lvName, vgName))
			r.sdsCache.MarkLVAsRemoved(vgName, lvName)
			return false, nil
		}
		lv = data
	}

	ownership, err := r.llvCl.LVOwnership(ctx, llv, lv)
	if err != nil {
		return true, holdDeletion("unable to tell whether LV %s of VG %s belongs to the volume: the LVMLogicalVolumes cannot be read", lvName, vgName)
	}
	if !ownership.Own {
		// A tag of another owner is proof, and so is a resource that has never had
		// a Logical Volume: the agent tags the ones it creates. Without either, this
		// may well be the volume's own one, changed since.
		if !ownership.Foreign && utils.WasLLVCreated(llv) {
			return true, holdDeletion("%s. Otherwise remove or rename the LV to finish the deletion", ownership.Reason)
		}
		log.Warn(fmt.Sprintf("LV %s of VG %s is left in place while deleting the LVMLogicalVolume %s: %s", lvName, vgName, llv.Name, ownership.Reason))
		return false, nil
	}

	if ownership.NeedsTag {
		// The volume was served before the tags were introduced, and its deletion came
		// first. Nothing is erased or removed without the tag.
		if err := r.tagLV(ctx, llv, *lv); err != nil {
			return true, holdDeletion("LV %s of VG %s is not removed without its tag: %s", lvName, vgName, err.Error())
		}
	}

	if method := llv.Spec.VolumeCleanup; method != nil {
		// A volume erased by the previous pass, which could not go on to the removal,
		// is not erased again. Its ownership has just been read.
		erased := erasedVolume{uid: llv.UID, lvUUID: lv.LVUuid, method: *method, size: lv.LVSize.Value()}
		if _, done := r.erased.LoadAndDelete(erased); !done || lv.LVUuid == "" {
			// The cleanup finds the thin pool of the volume through the cache.
			if cached == nil || !cached.Exist || cached.Data.LVName == "" {
				return true, holdDeletion("LV %s of VG %s cannot be cleaned up yet: the agent has not scanned it", lvName, vgName)
			}
			if shouldRequeue, err := r.cleanup(ctx, llv, &cache.LVData{Data: cached.Data, Exist: true}, vgName, *method); err != nil {
				return shouldRequeue, err
			}
			// Erasing takes long enough for the name to pass to another Logical Volume.
			if err := r.checkOwnLVOnNode(ctx, llv, vgName); err != nil {
				r.erased.Store(erased, struct{}{})
				return true, holdDeletion("LV %s of VG %s is not removed after the cleanup: %s", lvName, vgName, err.Error())
			}
		}
	}

	cmd, err := r.commands.RemoveLV(vgName, lvName)
	log.Debug(fmt.Sprintf("runs cmd: %s", cmd))
	if errors.Is(err, utils.ErrLVMChangePending) {
		return true, holdDeletion("LV %s of VG %s is not removed yet: %s", lvName, vgName, utils.ErrLVMChangePending)
	}
	if err != nil {
		log.Error(fmt.Sprintf("unable to remove LV %s from VG %s", lvName, vgName), logger.Err(err))
		return true, err
	}

	log.Debug(fmt.Sprintf("mark LV %s in the cache as removed", lvName))
	r.sdsCache.MarkLVAsRemoved(vgName, lvName)

	return false, nil
}
