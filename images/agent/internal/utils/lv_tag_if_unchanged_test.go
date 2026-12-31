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
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

// The selections were checked against LVM 2.03.31: they match these tags exactly,
// while a comma between the tags matches nothing and a regular expression is an error.
func TestLVChangeAddTagIfUnchangedArgs(t *testing.T) {
	for tags, want := range map[string]string{
		"":             `lv_name="lv" && lv_uuid="uuid" && lv_tags=""`,
		"team=db":      `lv_name="lv" && lv_uuid="uuid" && lv_tags=["team=db"]`,
		"a,team=db,zz": `lv_name="lv" && lv_uuid="uuid" && lv_tags=["a" && "team=db" && "zz"]`,
	} {
		args := lvChangeAddTagIfUnchangedArgs(internal.LVData{VGName: "vg", LVName: "lv", LVUuid: "uuid", LvTags: tags}, "own=x")
		assert.Equal(t, []string{"lvchange", "--addtag", "own=x", "-S", want, "vg"}, args)
	}
}

// Without the UUID, nothing says which Logical Volume was read.
func TestLVChangeAddTagIfUnchanged_NeedsTheUUID(t *testing.T) {
	cmd, err := NewCommands().LVChangeAddTagIfUnchanged(context.Background(), internal.LVData{VGName: "vg", LVName: "lv"}, "own=x")
	require.ErrorContains(t, err, "UUID")
	assert.Empty(t, cmd)
}

// A deletion with an empty cache takes the Logical Volume from this listing and may
// have to tag it.
func TestAllLVsArgs_AskForTheUUID(t *testing.T) {
	args := allLVsArgs()
	assert.Contains(t, strings.Split(args[2], ","), "lv_uuid")
}

func TestRemoveLVRequiresMatchingIdentity(t *testing.T) {
	lv := internal.LVData{VGName: "vg", LVName: "snap", LVUuid: "original", LvTags: "managed,uid=own"}
	for _, match := range []bool{false, true} {
		c := commands{newCommand: func(_ string, args ...string) *exec.Cmd {
			i := slices.Index(args, "lvremove")
			require.GreaterOrEqual(t, i, 0)
			require.Equal(t, []string{"-y", "-S", `lv_name="snap" && lv_uuid="original" && lv_tags=["managed" && "uid=own"]`, "vg"}, args[len(args)-4:])
			if match {
				return exec.Command("echo", `Logical volume "snap" successfully removed`)
			}
			return exec.Command("true")
		}}
		_, err := c.RemoveLVIfUnchanged(t.Context(), lv)
		if match {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	}
	lv.LVUuid = ""
	_, err := NewCommands().RemoveLVIfUnchanged(t.Context(), lv)
	require.ErrorContains(t, err, "UUID")
}
