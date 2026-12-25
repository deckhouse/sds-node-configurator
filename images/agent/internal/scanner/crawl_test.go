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

package scanner

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/pilebones/go-udev/netlink"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func crawlerGoroutines() int {
	buf := make([]byte, 4<<20)
	stacks := string(buf[:runtime.Stack(buf, true)])
	count := 0
	for _, stack := range strings.Split(stacks, "\n\n") {
		if strings.Contains(stack, "go-udev/crawler.ExistingDevices") {
			count++
		}
	}
	return count
}

func brokenMatcher() netlink.Matcher {
	return &netlink.RuleDefinitions{Rules: []netlink.RuleDefinition{{Env: map[string]string{"SUBSYSTEM": "("}}}}
}

func TestCollectCrawlerDevicesLeavesNoGoroutineWhenCancelled(t *testing.T) {
	for name, matcher := range map[string]func() netlink.Matcher{
		"in the middle of the walk": func() netlink.Matcher { return nil },
		"with a wrong matcher":      brokenMatcher,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			// Which of the ready channels is read first is random, hence the repeats.
			for range 50 {
				_, _ = (&scanner{}).collectCrawlerDevices(ctx, matcher())
			}

			assert.Eventually(t, func() bool { return crawlerGoroutines() == 0 }, 10*time.Second, 20*time.Millisecond,
				"the crawl goroutines must end with the scan that started them")
		})
	}
}

func TestCollectCrawlerDevicesReportsAWrongMatcher(t *testing.T) {
	for range 50 {
		devices, err := (&scanner{}).collectCrawlerDevices(context.Background(), brokenMatcher())
		require.ErrorContains(t, err, "wrong matcher")
		assert.Empty(t, devices)
	}
}
