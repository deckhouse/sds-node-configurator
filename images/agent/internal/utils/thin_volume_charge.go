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
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolusage"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpool"
	"github.com/deckhouse/sds-node-configurator/lib/go/common/pkg/thinpoolstatus"
)

func MeasuredVolume(pass thinpoolusage.Pass, lv internal.LVData) *uint64 {
	pool, ok := pass.Pools[thinpoolusage.PoolKey{VG: lv.VGName, Pool: lv.PoolName}]
	if !ok || !pool.Active || pool.Error != "" || !IsLVActive(lv.LVAttr) {
		return nil
	}
	v := pool.Volumes[lv.LVName]
	if v.LV.LVUuid == "" || v.LV.LVUuid != lv.LVUuid || v.LV.VGUuid != lv.VGUuid {
		return nil
	}
	return v.UsedBytes
}

// SnapshotCharge also applies to the prospective snapshot of a writable source.
// Admission must wait for a measurement, whereas an existing unmeasured
// volume must still be charged in full.
func SnapshotCharge(pass thinpoolusage.Pass, lv internal.LVData) (uint64, *uint64, error) {
	declared, err := thinpoolstatus.Bytes(lv.LVSize)
	if err != nil {
		return 0, nil, err
	}
	if used := MeasuredVolume(pass, lv); used != nil {
		return thinpool.CellUpperBound(*used, declared), used, nil
	}
	return declared, nil, nil
}

func ThinVolumeCharge(pass thinpoolusage.Pass, lv internal.LVData) (uint64, error) {
	if !IsLVWriteProtected(lv.LVAttr) {
		return thinpoolstatus.Bytes(lv.LVSize)
	}
	charge, _, err := SnapshotCharge(pass, lv)
	return charge, err
}
