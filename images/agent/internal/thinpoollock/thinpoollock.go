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

// Package thinpoollock serializes the LVM commands of the agent's reconcilers
// on one thin pool. It is a package of its own, below every controller, so that
// the LVMVolumeGroup reconciler can take the same locks as the LVMLogicalVolume
// and snapshot reconcilers: thinpoolalloc, which they use for the space checks,
// imports the LVMVolumeGroup controller.
package thinpoollock

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal/utils"
)

// Brief contention may finish within one reconcile, but a detached command
// must not keep a worker waiting indefinitely. Longer waits use a requeue.
const LockWait = time.Second

// ErrBusy is what Lock returns when the pool stays locked for LockWait.
var ErrBusy = errors.New("thin pool has an operation in progress")

// PotentialSource tells the size the data of a thin pool can reach by growing
// an OnDemand file device (ondemand.Grower); ok is false for any other pool.
type PotentialSource interface {
	PotentialDataBytes(vgName, poolName, vgUUID string) (int64, bool)
}

type key struct {
	vgName, poolName string
}

type entry struct {
	held chan struct{}
	refs int
}

type Locks struct {
	mu    sync.Mutex
	locks map[key]*entry
	// potentials is the PotentialSource the agent's Grower registers.
	potentials atomic.Pointer[PotentialSource]
}

// SetPotentialSource registers where the potential sizes of OnDemand thin pools
// come from. Everything that shares these locks shares the source.
func (l *Locks) SetPotentialSource(src PotentialSource) {
	l.potentials.Store(&src)
}

// PotentialDataBytes implements PotentialSource for whoever holds the locks; a
// nil Locks or no source registered reports no pool.
func (l *Locks) PotentialDataBytes(vgName, poolName, vgUUID string) (int64, bool) {
	if l == nil {
		return 0, false
	}
	src := l.potentials.Load()
	if src == nil || *src == nil {
		return 0, false
	}
	return (*src).PotentialDataBytes(vgName, poolName, vgUUID)
}

func (l *Locks) Lock(ctx context.Context, vgName, poolName string) (func(), error) {
	k := key{vgName: vgName, poolName: poolName}

	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[key]*entry)
	}
	e, ok := l.locks[k]
	if !ok {
		e = &entry{held: make(chan struct{}, 1)}
		l.locks[k] = e
	}
	e.refs++
	l.mu.Unlock()

	timer := time.NewTimer(LockWait)
	defer timer.Stop()
	select {
	case <-timer.C:
		l.forget(k, e)
		return nil, ErrBusy
	case e.held <- struct{}{}:
	case <-ctx.Done():
		l.forget(k, e)
		return nil, fmt.Errorf("unable to lock thin pool %s in VG %s: %w", poolName, vgName, ctx.Err())
	}

	var once sync.Once
	unlock := func() {
		once.Do(func() {
			<-e.held
			l.forget(k, e)
		})
	}
	if err := utils.LVMChangePending(vgName); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

func (l *Locks) forget(k key, e *entry) {
	l.mu.Lock()
	defer l.mu.Unlock()

	e.refs--
	if e.refs == 0 {
		delete(l.locks, k)
	}
}

func (l *Locks) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()

	return len(l.locks)
}

func (l *Locks) Refs(vgName, poolName string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	e, ok := l.locks[key{vgName: vgName, poolName: poolName}]
	if !ok {
		return 0
	}
	return e.refs
}

// UnlockAfter releases the lock of a pool once the LVM command of key has
// exited: a detached command returns to its caller at the deadline and keeps
// running, and the pool stays locked while it may still change the pool.
// commandDone is utils.CommandDone in production; a nil commandDone, or a key
// with no command running, releases the lock at once.
func UnlockAfter(commandDone func(string) <-chan struct{}, key string, unlock func()) {
	if commandDone != nil {
		if done := commandDone(key); done != nil {
			go func() { <-done; unlock() }()
			return
		}
	}
	unlock()
}
