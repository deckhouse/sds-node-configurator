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
	"time"
)

const deviceCrawlInterval = 5 * time.Minute

type crawlResult struct {
	changed bool
	err     error
}

type deviceCrawls struct {
	done  <-chan crawlResult
	retry bool
}

func (c *deviceCrawls) start(ctx context.Context, s *scanner, timeout time.Duration) {
	done := make(chan crawlResult, 1)
	c.done = done
	go func() {
		if timeout > 0 {
			bounded, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			ctx = bounded
		}
		changed, err := s.deviceMap.FillFromCrawler(ctx, s.crawl)
		done <- crawlResult{changed, err}
	}()
}
