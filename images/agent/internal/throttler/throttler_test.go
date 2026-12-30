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

package throttler

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDoRunsOnlyTheFirstCallInEachInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval = time.Second
		th := New(interval)
		var calls []int
		call := func(id int) {
			th.Do(func() { calls = append(calls, id) })
		}

		call(0)
		require.Equal(t, []int{0}, calls)
		for i := 1; i < 100; i++ {
			call(i)
		}
		<-time.After(interval - time.Nanosecond)
		call(100)
		require.Equal(t, []int{0}, calls)

		<-time.After(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, []int{0}, calls, "the throttler does not replay the last dropped call")
		call(101)
		call(102)
		<-time.After(interval)
		synctest.Wait()
		require.Equal(t, []int{0, 101}, calls)
	})
}

func TestDoAdmitsOneConcurrentCallerPerInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		th := New(time.Second)
		var calls atomic.Int32
		for round := int32(1); round <= 3; round++ {
			start := make(chan struct{})
			for range 64 {
				go func() {
					<-start
					th.Do(func() { calls.Add(1) })
				}()
			}
			close(start)
			synctest.Wait()
			require.Equal(t, round, calls.Load())
			<-time.After(time.Second)
			synctest.Wait()
			require.Equal(t, round, calls.Load())
		}
	})
}
