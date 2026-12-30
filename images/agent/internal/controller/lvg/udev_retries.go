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
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

const (
	udevRetryDelay = 5 * time.Second
	maxUdevRetries = 5
)

type udevRetry struct {
	due     time.Time
	attempt int
	running bool
}

type udevRetries struct {
	mu      sync.Mutex
	pending map[string]*udevRetry
	wake    chan struct{}
	stat    func(string) (os.FileInfo, error)
}

func newUdevRetries() *udevRetries {
	return &udevRetries{
		pending: make(map[string]*udevRetry),
		wake:    make(chan struct{}, 1),
		stat:    os.Stat,
	}
}

func (q *udevRetries) record(paths []string, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, path := range paths {
		if err == nil {
			delete(q.pending, path)
		} else if prev := q.pending[path]; prev == nil || prev.running {
			// A trigger already in flight may have probed before this LVM write.
			q.pending[path] = &udevRetry{due: time.Now().Add(udevRetryDelay)}
			select {
			case q.wake <- struct{}{}:
			default:
			}
		}
	}
}

func (q *udevRetries) next() (string, *udevRetry, <-chan time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()

	var path string
	var next *udevRetry
	for p, retry := range q.pending {
		if next == nil || retry.due.Before(next.due) {
			path, next = p, retry
		}
	}
	if next == nil {
		return "", nil, nil
	}
	if delay := time.Until(next.due); delay > 0 {
		return "", nil, time.After(delay)
	}
	next.running = true
	next.attempt++
	return path, next, nil
}

func (q *udevRetries) finish(path string, retry *udevRetry, err error) (exhausted bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.pending[path] != retry {
		return false
	}
	if err == nil || retry.attempt >= maxUdevRetries {
		delete(q.pending, path)
		return err != nil
	}
	retry.running = false
	retry.due = time.Now().Add(udevRetryDelay << retry.attempt)
	return false
}

// RunUdevRetries runs once per agent, independently of the LVGs that issued the
// triggers. A path can be reused: only send a change event, never replay LVM.
func (r *Reconciler) RunUdevRetries(ctx context.Context) error {
	q := r.udevRetries
	for ctx.Err() == nil {
		path, retry, timer := q.next()
		if retry == nil {
			select {
			case <-ctx.Done():
				return nil
			case <-q.wake:
			case <-timer:
			}
			continue
		}

		var err error
		if _, statErr := q.stat(path); !errors.Is(statErr, os.ErrNotExist) {
			err = r.runUdevTrigger(ctx, []string{path})
		}
		if q.finish(path, retry, err) {
			r.log.Warn(fmt.Sprintf("giving up udevadm trigger for %s after %d retries: %v", path, retry.attempt, err))
		}
	}
	return nil
}
