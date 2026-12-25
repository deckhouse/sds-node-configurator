/*
Copyright 2025 Flant JSC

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

package cache

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

func TestRemoveVG(t *testing.T) {
	vgs := []internal.VGData{{VGName: "vg", VGUUID: "a"}, {VGName: "vg", VGUUID: "b"}, {VGName: "no-uuid"}}
	pvs := []internal.PVData{{PVName: "/dev/sda", VGUuid: "a"}, {PVName: "/dev/sdb", VGUuid: "b"}, {PVName: "/dev/sdc"}}
	c := New()
	c.StoreVGs(vgs, bytes.Buffer{})
	c.StorePVs(pvs, bytes.Buffer{})

	c.RemoveVG("")
	got, _ := c.GetVGs()
	assert.Len(t, got, 3, "an unknown UUID matches nothing, not the groups without one")

	c.RemoveVG("a")
	got, _ = c.GetVGs()
	assert.Equal(t, []internal.VGData{{VGName: "vg", VGUUID: "b"}, {VGName: "no-uuid"}}, got)
	gotPVs, _ := c.GetPVs()
	assert.Equal(t, []internal.PVData{{PVName: "/dev/sdb", VGUuid: "b"}, {PVName: "/dev/sdc"}}, gotPVs)
	assert.Equal(t, "a", vgs[0].VGUUID, "the slice of the scan is not changed in place")
}
