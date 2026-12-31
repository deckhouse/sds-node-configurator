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

package lvg

import (
	"bytes"
	"fmt"
	"os/exec"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/deckhouse/sds-node-configurator/api/v1alpha1"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/test_utils"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/thinpoolalloc"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

func TestReportWarningsKeepVGReady(t *testing.T) {
	for _, warning := range []string{
		"Failed to set up async io, using sync io.",
		"WARNING: PV /dev/sdc in VG vg-thin-data is using an old PV header, modify the VG to update.",
		"See vgck --updatemetadata to correct inconsistency.",
		"WARNING: Found LVs active in VG guest with foreign system ID host.  Possible data corruption.",
		"WARNING: Fix duplicate VGID abc-123 for VGs guest-a and guest-b (see vgchange -u).",
	} {
		t.Run(warning, func(t *testing.T) {
			rows := map[string]string{
				"vgs": `"vg":[{"vg_name":"vg-thin-data","vg_uuid":"vg-uuid-thin-data","vg_tags":"storage.deckhouse.io/enabled=true,` + internal.LVMVolumeGroupTag + `=vg-data-worker-1-sdc","vg_attr":"wz--n-","vg_size":"10737418240","vg_free":"8589934592","vg_extent_size":"4194304"}]`,
				"pvs": `"pv":[{"pv_name":"/dev/sdc","pv_uuid":"pv-uuid-sdc","vg_name":"vg-thin-data","vg_uuid":"vg-uuid-thin-data","pv_size":"10737418240"}]`,
				"lvs": `"lv":[{"lv_name":"tp","vg_name":"vg-thin-data","vg_uuid":"vg-uuid-thin-data","lv_attr":"twi-aotz--","lv_size":"2147483648","data_percent":"0.00"}]`,
			}
			cmd := utils.NewCommandsWithReportCommand(func(_ string, args ...string) *exec.Cmd {
				tool := args[slices.Index(args, internal.LVMCmd)+1]
				out := fmt.Sprintf(`{"report":[{%s}],"log":[{"log_type":"warn","log_message":%q}]}`, rows[tool], warning)
				return exec.Command("printf", "%s", out)
			})
			ctx := t.Context()
			cl := test_utils.NewFakeClient(&v1alpha1.LVMVolumeGroup{})
			lvg := bdRaceLVG()
			lvg.Spec.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolSpec{{Name: "tp", Size: "2Gi", AllocationLimit: "100%"}}
			lvg.Status.ThinPools = []v1alpha1.LVMVolumeGroupThinPoolStatus{{Name: "tp", ActualSize: resource.MustParse("2Gi"), AllocationLimit: "100%", Ready: true}}
			require.NoError(t, cl.Create(ctx, lvg))
			require.NoError(t, cl.Status().Update(ctx, lvg))
			require.NoError(t, cl.Create(ctx, bdRaceBlockDevice(true)))
			c := bdRaceCache(t)
			d := bdRaceDiscoverer(t, cl, UncachedReader{Reader: cl}, c)
			d.commands = cmd
			vgs, _, vgErr, err := cmd.GetAllVGs(ctx)
			require.NoError(t, err)
			pvs, _, pvErr, err := cmd.GetAllPVs(ctx)
			require.NoError(t, err)
			lvs, _, lvErr, err := cmd.GetAllLVs(ctx)
			require.NoError(t, err)
			// Exercise targeted reads too, even when the real scan is silent.
			for _, forceQuery := range []bool{false, true} {
				if forceQuery {
					trigger := *bytes.NewBufferString("scan requires targeted checks\n")
					vgErr, pvErr, lvErr = trigger, trigger, trigger
				}
				c.StoreVGs(vgs, vgErr)
				c.StorePVs(pvs, pvErr)
				c.StoreLVs(lvs, lvErr)
				d.LVMVolumeGroupDiscoverReconcile(ctx)
				var got v1alpha1.LVMVolumeGroup
				require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(lvg), &got))
				ready := bdRaceVGReadyCondition(t, got)
				require.NotNil(t, ready)
				require.Equal(t, metav1.ConditionTrue, ready.Status, "%s: %s", ready.Reason, ready.Message)
				require.NoError(t, thinpoolalloc.CheckSpace(ctx, d.log, cmd, &got, "tp", "new", "", resource.MustParse("1Mi"), nil, nil))
			}
		})
	}
}
