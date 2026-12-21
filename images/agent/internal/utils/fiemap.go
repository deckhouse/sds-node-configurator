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
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"
)

// hostRoot is where the agent, which runs with hostPID, sees the node's root
// filesystem: the mount namespace of PID 1. A variable only so that tests can
// point it at a directory of their own.
var hostRoot = "/proc/1/root"

const (
	fsIocFiemap         = 0xC020660B // _IOWR('f', 11, struct fiemap)
	fiemapHeaderSize    = 32
	fiemapExtentSize    = 56
	fiemapExtentsPerOp  = 256
	fiemapExtentLast    = 0x00000001
	fiemapExtentUnknown = 0x00000002
	fiemapExtentDelaloc = 0x00000004
)

// fileHasHoles reports whether any part of [0, length) of the file at path is
// not backed by an extent.
//
// The block count from stat cannot answer this: it also counts blocks
// preallocated past EOF (an interrupted `fallocate -l`, `fallocate -n`), so a
// file with a hole inside and a preallocated stretch outside reports exactly as
// many blocks as its length. FIEMAP lists the extents themselves. SEEK_HOLE is
// no substitute either: ext4 and xfs report extents that fallocate allocated but
// nothing has written yet as holes, which is what every backing file consists of.
//
// Unwritten extents count as backed: the blocks are reserved, which is all a
// backing file needs. Delayed-allocation extents and extents whose location the
// filesystem does not know yet do not: their blocks are not reserved until
// writeback, which can still fail with ENOSPC.
//
// An error means the answer is unknown — the filesystem does not support FIEMAP
// (tmpfs), the file could not be opened, ctx ended — and the caller has to
// assume holes.
func fileHasHoles(ctx context.Context, f *os.File, length int64) (bool, error) {
	if length <= 0 {
		return false, nil
	}

	buf := make([]byte, fiemapHeaderSize+fiemapExtentsPerOp*fiemapExtentSize)
	covered := uint64(0) // everything below this offset is backed
	end := uint64(length)

	for covered < end {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		clear(buf)
		binary.NativeEndian.PutUint64(buf[0:], covered)     // fm_start
		binary.NativeEndian.PutUint64(buf[8:], end-covered) // fm_length
		binary.NativeEndian.PutUint32(buf[24:], fiemapExtentsPerOp)

		_, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), fsIocFiemap, uintptr(unsafe.Pointer(&buf[0])))
		if errno != 0 {
			return false, fmt.Errorf("FIEMAP on %s: %w", f.Name(), errno)
		}

		mapped := binary.NativeEndian.Uint32(buf[20:])
		if mapped == 0 {
			return true, nil
		}

		last := false
		for i := range int(mapped) {
			e := buf[fiemapHeaderSize+i*fiemapExtentSize:]
			logical := binary.NativeEndian.Uint64(e[0:])
			extLen := binary.NativeEndian.Uint64(e[16:])
			flags := binary.NativeEndian.Uint32(e[40:])

			if logical > covered {
				return true, nil
			}
			if flags&(fiemapExtentDelaloc|fiemapExtentUnknown) != 0 {
				return true, nil
			}
			if next := logical + extLen; next > covered {
				covered = next
			}
			if flags&fiemapExtentLast != 0 {
				last = true
			}
			if covered >= end {
				return false, nil
			}
		}
		if last {
			return covered < end, nil
		}
	}
	return false, nil
}

// holeChecks bounds how many extent listings may be outstanding at once. A
// listing whose caller gave up keeps its slot until the syscall returns, so a
// filesystem that hangs uses up the slots instead of piling up goroutines and
// open files; further callers then wait for a slot only as long as their ctx
// allows and assume holes.
var holeChecks = make(chan struct{}, 4)

// hostFileHasHoles is fileHasHoles for a path on the node's filesystem.
//
// The file is opened with openat2(RESOLVE_IN_ROOT) below /proc/1/root rather
// than as "/proc/1/root" + path: the latter is not a chroot, and an absolute
// symlink anywhere in path would be resolved against the agent container's root
// instead of the node's.
//
// Opening and listing run in their own goroutine so that ctx bounds how long the
// caller waits, as for every other command. A syscall cannot be interrupted; if
// ctx ends first, the caller gets an error — and assumes holes — while the
// goroutine finishes, closes the file and frees its slot in holeChecks on its
// own. On a local filesystem both calls return in microseconds; one slow enough
// to outlast the deadline would stall the fallocate that follows just the same,
// and that one is a process that ctx does kill.
func hostFileHasHoles(ctx context.Context, path string, length int64) (bool, error) {
	select {
	case holeChecks <- struct{}{}:
	case <-ctx.Done():
		return false, fmt.Errorf("waiting to list the extents of %s: %w", path, ctx.Err())
	}

	type result struct {
		holes bool
		err   error
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-holeChecks }()

		f, err := openInHostRoot(path)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer f.Close()

		holes, err := fileHasHoles(ctx, f, length)
		done <- result{holes: holes, err: err}
	}()

	select {
	case r := <-done:
		return r.holes, r.err
	case <-ctx.Done():
		return false, fmt.Errorf("listing the extents of %s: %w", path, ctx.Err())
	}
}

// openInHostRoot opens path read-only, resolving every component — symlinks
// and ".." included — inside the node's root filesystem.
func openInHostRoot(path string) (*os.File, error) {
	root, err := unix.Open(hostRoot, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", hostRoot, err)
	}
	defer unix.Close(root)

	fd, err := unix.Openat2(root, strings.TrimPrefix(path, "/"), &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT,
	})
	if err != nil {
		return nil, fmt.Errorf("open %s on the node: %w", path, err)
	}
	return os.NewFile(uintptr(fd), path), nil
}
