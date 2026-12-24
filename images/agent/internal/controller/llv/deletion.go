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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/controller"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// eventReasonReleasedWithoutVG is the Event of a volume let go because LVM does not
// find its Volume Group, and not because its Logical Volume was removed.
const eventReasonReleasedWithoutVG = "ReleasedWithoutVolumeGroup"

// heldDeletionError is why the agent's finalizer stays on an LVMLogicalVolume
// being deleted: nothing has confirmed that its Logical Volume is gone. It is not
// a failure of the volume, so it is reported without the Failed phase.
type heldDeletionError struct {
	reason string
}

func (e *heldDeletionError) Error() string { return e.reason }

func holdDeletion(format string, args ...any) error {
	return &heldDeletionError{reason: fmt.Sprintf(format, args...)}
}

// unreadableLVM keeps the age of a running scan out of the message: a text
// that changes on every pass would write the status, and so start a pass, forever.
func (r *Reconciler) unreadableLVM(err error) error {
	if errors.Is(err, utils.ErrScanStillRunning) {
		return holdDeletion("unable to read LVM on the node %s: the previous scan is still running", r.cfg.NodeName)
	}
	return holdDeletion("unable to read LVM on the node %s: %s", r.cfg.NodeName, err.Error())
}

func (r *Reconciler) reportHeldDeletion(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, held error) {
	changed, err := r.llvCl.SetDeletingIfNeeded(ctx, llv, held.Error())
	if err != nil {
		r.log.Error(fmt.Sprintf("unable to report the pending deletion of the LVMLogicalVolume %s", llv.Name), logger.Err(err))
	}
	if changed {
		r.log.Warn(fmt.Sprintf("the deletion of the LVMLogicalVolume %s is held: %s", llv.Name, held.Error()))
	}
}

// waitForForeignFinalizers reports whether another controller still holds llv.
// The Logical Volume stays until every one of them has let go of the resource: a
// finalizer of its consumer means the volume may still be in use. The wait is
// published on the resource, since a deletion that holds with nothing but a debug
// line looks like one that is stuck for no reason.
func (r *Reconciler) waitForForeignFinalizers(ctx context.Context, llv *v1alpha1.LVMLogicalVolume) (waiting, shouldRequeue bool) {
	foreign := foreignFinalizers(llv)
	if len(foreign) == 0 {
		return false, false
	}

	names := strings.Join(foreign, ", ")
	changed, err := r.llvCl.SetDeletingIfNeeded(ctx, llv, fmt.Sprintf("waiting for the finalizers %s to be removed by their owners before deleting the Logical Volume", names))
	if err != nil {
		// Not returned: Reconcile would turn it into the Failed phase, and
		// nothing has failed on the Logical Volume, which is in place.
		r.log.Error(fmt.Sprintf("unable to report the pending deletion of the LVMLogicalVolume %s", llv.Name), logger.Err(err))
		return true, true
	}
	if changed {
		r.log.Info(fmt.Sprintf("the deletion of the LVMLogicalVolume %s waits for the finalizers %s", llv.Name, names))
	}
	return true, false
}

// reconcileDeletionWithoutLVG finishes the deletion of a volume whose
// LVMVolumeGroup is gone. There is no group left to tell the node by, so the one
// recorded in the status decides, and the agents of the others stay out of it.
// Nothing is removed from the node here: without the group, nothing says that the
// agent may.
func (r *Reconciler) reconcileDeletionWithoutLVG(ctx context.Context, llv *v1alpha1.LVMLogicalVolume) (controller.Result, error) {
	var nodeName, vgName string
	if llv.Status != nil {
		nodeName, vgName = llv.Status.NodeName, llv.Status.ActualVGNameOnTheNode
	}
	if nodeName != "" && nodeName != r.cfg.NodeName {
		return controller.Result{}, nil
	}
	if !slices.Contains(llv.Finalizers, internal.SdsNodeConfiguratorFinalizer) {
		return controller.Result{}, nil
	}

	retry := controller.Result{RequeueAfter: r.cfg.VolumeGroupScanInterval}
	if waiting, shouldRequeue := r.waitForForeignFinalizers(ctx, llv); waiting {
		if shouldRequeue {
			return retry, nil
		}
		return controller.Result{}, nil
	}

	vgFound, err := r.confirmLVIsGone(ctx, llv, nodeName, vgName)
	if err != nil {
		r.reportHeldDeletion(ctx, llv, err)
		return retry, nil
	}

	if err := r.removeLLVFinalizersIfExist(ctx, llv); err != nil {
		r.log.Error(fmt.Sprintf("unable to remove finalizers from the LVMLogicalVolume %s", llv.Name), logger.Err(err))
		return controller.Result{}, err
	}
	if !vgFound {
		r.reportReleaseWithoutVG(llv, nodeName, vgName)
		return controller.Result{}, nil
	}
	r.log.Info(fmt.Sprintf("the LVMVolumeGroup %s of the LVMLogicalVolume %s is gone, and so is LV %s of VG %s: the finalizer is removed", llv.Spec.LVMVolumeGroupName, llv.Name, llv.Spec.ActualLVNameOnTheNode, vgName))
	return controller.Result{}, nil
}

// reportReleaseWithoutVG leaves a trace of a volume let go because its Volume Group
// is not on the node. The Logical Volume has not been seen removed: should the disk
// come back with it, this is what tells where it is from.
func (r *Reconciler) reportReleaseWithoutVG(llv *v1alpha1.LVMLogicalVolume, nodeName, vgName string) {
	size := llv.Spec.Size
	if !llv.Status.ActualSize.IsZero() {
		size = llv.Status.ActualSize.String()
	}
	message := fmt.Sprintf("VG %s is not found on the node %s, and the LVMVolumeGroup %s does not exist: the resource is released without removing LV %s (size %s). If a disk with this VG comes back, the LV is still on it",
		vgName, nodeName, llv.Spec.LVMVolumeGroupName, llv.Spec.ActualLVNameOnTheNode, size)
	if llv.Spec.VolumeCleanup != nil {
		message += fmt.Sprintf(". The volume cleanup %s was NOT performed, the data has not been erased", *llv.Spec.VolumeCleanup)
	}

	r.log.Warn(fmt.Sprintf("LVMLogicalVolume %s: %s", llv.Name, message))
	if r.recorder != nil {
		r.recorder.Eventf(llv, nil, corev1.EventTypeWarning, eventReasonReleasedWithoutVG, "ReleaseVolume", "%s", message)
	}
}

func (r *Reconciler) confirmLVIsGone(ctx context.Context, llv *v1alpha1.LVMLogicalVolume, nodeName, vgName string) (vgFound bool, err error) {
	lvgName, lvName := llv.Spec.LVMVolumeGroupName, llv.Spec.ActualLVNameOnTheNode
	if nodeName == "" || vgName == "" {
		return false, holdDeletion("the LVMVolumeGroup %s does not exist, and the status does not say on which node and in which Volume Group LV %s was, so nothing can confirm that it is gone. Create the LVMVolumeGroup for its Volume Group again to finish the deletion", lvgName, lvName)
	}

	vgFound, data, err := r.readLVFromNode(ctx, vgName, lvName)
	if err != nil {
		return false, r.unreadableLVM(err)
	}
	if data != nil {
		return true, holdDeletion("the LVMVolumeGroup %s does not exist, but LV %s is still in VG %s on the node %s. Create the LVMVolumeGroup for this Volume Group again to have the LV removed, or remove the LV by hand", lvgName, lvName, vgName, nodeName)
	}
	if vgFound {
		return true, nil
	}
	return false, r.checkVGIsNotDisconnected(ctx, nodeName, vgName)
}

// checkVGIsNotDisconnected looks for signs that a Volume Group LVM does not find is
// on a disk the node has lost, rather than removed.
func (r *Reconciler) checkVGIsNotDisconnected(ctx context.Context, nodeName, vgName string) error {
	// LVM is kept away from such maps.
	if maps := utils.CountUnreadableMultipathMaps(utils.UnreadableMultipathDevices()); maps > 0 {
		return holdDeletion("VG %s is not found on the node %s, but the node has %d multipath maps with no usable path, and the Volume Group may be on one of them", vgName, nodeName, maps)
	}

	// The BlockDevice of a lost disk keeps the Volume Group it was last seen with,
	// and one whose Volume Group was removed drops it on the next scan.
	// The cache is enough to hold the deletion, but it can lag behind, so only the
	// API server can tell that there is none.
	for _, reader := range []client.Reader{r.cl, r.apiReader} {
		devices := &v1alpha1.BlockDeviceList{}
		if err := reader.List(ctx, devices); err != nil {
			r.log.Error("unable to list the BlockDevices", logger.Err(err))
			return holdDeletion("VG %s is not found on the node %s, and the BlockDevices cannot be read to tell whether its disk is missing", vgName, nodeName)
		}
		var names []string
		for _, bd := range devices.Items {
			if bd.Status.NodeName == nodeName && bd.Status.ActualVGNameOnTheNode == vgName {
				names = append(names, bd.Name)
			}
		}
		if len(names) > 0 {
			slices.Sort(names)
			return holdDeletion("VG %s is not found on the node %s, but the BlockDevices %s were its Physical Volumes: the disk may be disconnected. Connect it again or, if it will not come back, delete these BlockDevices", vgName, nodeName, strings.Join(names, ", "))
		}
	}
	return nil
}

// wasCreated reports whether the Logical Volume of llv has ever been in place: the
// size and the location are recorded together with the Created phase.
func wasCreated(llv *v1alpha1.LVMLogicalVolume) bool {
	return llv.Status != nil && (llv.Status.ActualVGNameOnTheNode != "" || !llv.Status.ActualSize.IsZero())
}

// readLVFromNode looks for a Logical Volume with LVM itself, past the cache. A nil
// data with a nil error means that LVM has answered and has no such volume; whether
// it has the Volume Group is told apart.
//
// The Volume Groups are read on both sides of the Logical Volumes: a disk that
// comes back or goes away in between would pass for a Volume Group without the
// volume.
func (r *Reconciler) readLVFromNode(ctx context.Context, vgName, lvName string) (vgFound bool, data *internal.LVData, err error) {
	before, err := r.vgIsOnNode(ctx, vgName)
	if err != nil {
		return false, nil, err
	}

	lvs, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) ([]internal.LVData, error) {
		lvs, cmd, _, err := r.commands.GetAllLVs(ctx)
		r.log.Debug(cmd)
		return lvs, err
	})
	if err != nil {
		return false, nil, fmt.Errorf("unable to list the Logical Volumes: %w", err)
	}
	for i := range lvs {
		if lvs[i].VGName == vgName && lvs[i].LVName == lvName {
			return true, &lvs[i], nil
		}
	}

	after, err := r.vgIsOnNode(ctx, vgName)
	if err != nil {
		return false, nil, err
	}
	if before != after {
		return false, nil, fmt.Errorf("VG %s appeared or disappeared during the read", vgName)
	}
	return after, nil, nil
}

func (r *Reconciler) vgIsOnNode(ctx context.Context, vgName string) (bool, error) {
	vgs, err := utils.RunWithTimeout(ctx, r.cfg.CmdDeadlineDuration, func(ctx context.Context) ([]internal.VGData, error) {
		vgs, cmd, _, err := r.commands.GetAllVGs(ctx)
		r.log.Debug(cmd)
		return vgs, err
	})
	if err != nil {
		return false, fmt.Errorf("unable to list the Volume Groups: %w", err)
	}
	return slices.ContainsFunc(vgs, func(vg internal.VGData) bool { return vg.VGName == vgName }), nil
}
