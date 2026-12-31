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

package thinpoollock

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestUnlockAfterWaitsForTheCommand(t *testing.T) {
	done := make(chan struct{})
	unlocked := make(chan struct{})
	UnlockAfter(func(key string) <-chan struct{} {
		assert.Equal(t, "lvcreate:vg/lv", key)
		return done
	}, "lvcreate:vg/lv", func() { close(unlocked) })

	select {
	case <-unlocked:
		t.Fatal("unlocked while the command still runs")
	case <-time.After(50 * time.Millisecond):
	}
	close(done)
	select {
	case <-unlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("not unlocked after the command exited")
	}

	now := false
	UnlockAfter(func(string) <-chan struct{} { return nil }, "lvcreate:vg/lv", func() { now = true })
	assert.True(t, now)
}
