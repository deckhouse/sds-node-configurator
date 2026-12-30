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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNewLVNameProblem(t *testing.T) {
	for _, tc := range []struct {
		name, vg, lv string
		pool         bool
		want         string
	}{
		{"124 bytes before escaping", "vg", strings.Repeat("x", 122), false, ""},
		{"125 bytes before escaping", "vg", strings.Repeat("x", 123), false, "125 bytes, exceeding the LVM limit of 124 by 1"},
		{"127 bytes after escaping", "v-g", "x-" + strings.Repeat("x", 119), false, ""},
		{"128 bytes after escaping", "v-g", "x--" + strings.Repeat("x", 118), false, "128 bytes, exceeding the limit of 127 by 1"},
		{"underscores are literal", "v_g", "x" + strings.Repeat("_", 119) + "x", false, ""},
		{"pool at both limits", "v-g", "x-" + strings.Repeat("x", 113), true, ""},
		{"pool metadata LV too long", "vg", strings.Repeat("p", 117), true, "125 bytes, exceeding the LVM limit of 124 by 1"},
		{"pool device too long", "v-g", "x--" + strings.Repeat("p", 112), true, "128 bytes, exceeding the limit of 127 by 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := NewLVNameProblem(tc.vg, tc.lv, tc.pool)
			if tc.want == "" {
				assert.Empty(t, got)
				return
			}
			assert.Contains(t, got, tc.want)
			assert.Contains(t, got, tc.vg)
			assert.Contains(t, got, tc.lv)
			if tc.pool {
				assert.Contains(t, got, "6-byte pool suffix")
			}
		})
	}
}
