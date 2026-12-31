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
	"fmt"
	"net/http"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-common-lib/logger/kwhlogger"
	cn "github.com/deckhouse/sds-node-configurator/api/v1alpha1"
)

const (
	LLVSValidatorID = "LLVSValidator"
	LLVValidatorID  = "LLVValidator"
	LVGValidatorID  = "LVGValidator"
	LVGMutatorID    = "LVGMutator"

	// FileDevicesDirectoryEnv carries the module setting fileDevicesDirectory,
	// the directory an LVMVolumeGroup fileDevices entry without one gets.
	FileDevicesDirectoryEnv = "FILE_DEVICES_DIRECTORY"
	LVGThinPoolsValidatorID = "LVGThinPoolsValidator"
	LVGSetValidatorID       = "LVGSetValidator"
)

// Handlers builds the admission handlers. fileDevicesDirectory is the module
// setting of the same name; empty leaves fileDevices entries without a directory
// as they are, for the agent to report.
func Handlers(log logger.Logger, cl client.Reader, fileDevicesDirectory string) (map[string]http.Handler, error) {
	kwhLog := kwhlogger.New(log)

	llvs, err := GetValidatingWebhookHandler(LLVSValidate, LLVSValidatorID, &cn.LVMLogicalVolumeSnapshot{}, kwhLog)
	if err != nil {
		return nil, fmt.Errorf("creating the LVMLogicalVolumeSnapshot validator: %w", err)
	}
	llv, err := GetValidatingWebhookHandler(LLVValidate(cl, log.Named("llv-validate")), LLVValidatorID, &cn.LVMLogicalVolume{}, kwhLog)
	if err != nil {
		return nil, fmt.Errorf("creating the LVMLogicalVolume validator: %w", err)
	}
	lvg, err := GetValidatingWebhookHandler(LVGValidate(cl, log.Named("lvg-validate")), LVGValidatorID, &cn.LVMVolumeGroup{}, kwhLog)
	if err != nil {
		return nil, fmt.Errorf("creating the LVMVolumeGroup validator: %w", err)
	}
	lvgThinPools, err := GetValidatingWebhookHandler(LVGThinPoolsValidate, LVGThinPoolsValidatorID, &cn.LVMVolumeGroup{}, kwhLog)
	if err != nil {
		return nil, fmt.Errorf("creating the LVMVolumeGroup thin pool validator: %w", err)
	}
	lvgSet, err := GetValidatingWebhookHandler(LVGSetValidate, LVGSetValidatorID, &cn.LVMVolumeGroupSet{}, kwhLog)
	if err != nil {
		return nil, fmt.Errorf("creating the LVMVolumeGroupSet validator: %w", err)
	}
	// Unstructured, not the typed object: see LVGDefaultFileDeviceDirectory.
	lvgMutate, err := GetMutatingWebhookHandler(LVGDefaultFileDeviceDirectory(fileDevicesDirectory, log.Named("lvg-mutate")), LVGMutatorID, &unstructured.Unstructured{}, kwhLog)
	if err != nil {
		return nil, fmt.Errorf("creating the LVMVolumeGroup mutator: %w", err)
	}
	return map[string]http.Handler{
		// Kept for one transition release: during a Helm upgrade the webhook
		// Deployment updates before the old ValidatingWebhookConfiguration (which
		// defaults failurePolicy to Fail) is deleted, so in-flight requests would
		// 404 and be denied without this route. The VWC is now replaced by a
		// ValidatingAdmissionPolicy; this route can be dropped in a later release.
		"/llvs-validate":           llvs,
		"/llv-validate":            llv,
		"/lvg-validate":            lvg,
		"/lvg-mutate":              lvgMutate,
		"/lvg-thin-pools-validate": lvgThinPools,
		"/lvgset-validate":         lvgSet,
	}, nil
}
