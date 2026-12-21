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
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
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

// fileRange is a byte range of a file: [Offset, Offset+Length).
type fileRange struct {
	Offset, Length int64
}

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
	holes, _, err := fileHoles(ctx, f, length, 1)
	return len(holes) > 0, err
}

// fileHoles lists the parts of [0, length) not backed by an extent, in the sense
// of fileHasHoles, up to limit of them; more reports that there are others past
// the last one listed.
func fileHoles(ctx context.Context, f *os.File, length int64, limit int) (holes []fileRange, more bool, err error) {
	if length <= 0 {
		return nil, false, nil
	}

	buf := make([]byte, fiemapHeaderSize+fiemapExtentsPerOp*fiemapExtentSize)
	covered := uint64(0) // everything below this offset is backed or listed as a hole
	end := uint64(length)

	addHole := func(from, to uint64) bool {
		if to > end {
			to = end
		}
		if to <= from {
			return true
		}
		if len(holes) == limit {
			more = true
			return false
		}
		holes = append(holes, fileRange{Offset: int64(from), Length: int64(to - from)})
		return true
	}

	for covered < end {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		clear(buf)
		binary.NativeEndian.PutUint64(buf[0:], covered)     // fm_start
		binary.NativeEndian.PutUint64(buf[8:], end-covered) // fm_length
		binary.NativeEndian.PutUint32(buf[24:], fiemapExtentsPerOp)

		_, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), fsIocFiemap, uintptr(unsafe.Pointer(&buf[0])))
		if errno != 0 {
			return nil, false, fmt.Errorf("FIEMAP on %s: %w", f.Name(), errno)
		}

		mapped := binary.NativeEndian.Uint32(buf[20:])
		if mapped == 0 {
			addHole(covered, end)
			return holes, more, nil
		}

		last := false
		for i := range int(mapped) {
			e := buf[fiemapHeaderSize+i*fiemapExtentSize:]
			logical := binary.NativeEndian.Uint64(e[0:])
			extLen := binary.NativeEndian.Uint64(e[16:])
			flags := binary.NativeEndian.Uint32(e[40:])
			next := logical + extLen

			if logical > covered {
				if !addHole(covered, logical) {
					return holes, more, nil
				}
				covered = logical
			}
			if next > covered {
				if flags&(fiemapExtentDelaloc|fiemapExtentUnknown) != 0 {
					if !addHole(covered, next) {
						return holes, more, nil
					}
				}
				covered = next
			}
			if flags&fiemapExtentLast != 0 {
				last = true
			}
			if covered >= end {
				return holes, more, nil
			}
		}
		if last {
			addHole(covered, end)
			return holes, more, nil
		}
	}
	return holes, more, nil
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

		f, err := openInHostRoot(path, unix.O_RDONLY)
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

// openInHostRoot opens path with flags (O_RDONLY or O_RDWR), resolving every
// component — symlinks and ".." included — inside the node's root filesystem.
func openInHostRoot(path string, flags int) (*os.File, error) {
	root, err := unix.Open(hostRoot, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", hostRoot, err)
	}
	defer unix.Close(root)

	fd, err := unix.Openat2(root, strings.TrimPrefix(path, "/"), &unix.OpenHow{
		Flags:   uint64(flags | unix.O_CLOEXEC), //nolint:gosec // open flags are small non-negative constants
		Resolve: unix.RESOLVE_IN_ROOT,
	})
	if err != nil {
		return nil, fmt.Errorf("open %s on the node: %w", path, err)
	}
	return os.NewFile(uintptr(fd), path), nil
}

// holeFillRounds bounds how many times fillHostFileHoles lists and fills holes
// in one call; a file with more holes than one listing holds is finished on the
// next call.
const (
	holeFillLimit  = 4096
	holeFillRounds = 4
)

// fillHostFileHoles allocates every hole in [0, length) of the backing file at
// path on the node, without changing its length, and reports how many bytes
// were unbacked before and are still unbacked after.
//
// Each hole is allocated on its own with fallocate(mode 0). Allocating the file
// over its whole length would do the same on ext4 and btrfs, but xfs reserves
// room for the stretches that are already allocated as well, so on a nearly full
// filesystem it would fail even for a single small hole.
//
// The free-space reserve does not apply here: these blocks were already promised
// to the physical volume when the file was created or grown, and leaving them
// out would only move the ENOSPC to a later write through the loop device.
//
// Bounded by ctx and by holeChecks in the same way as hostFileHasHoles.
func fillHostFileHoles(ctx context.Context, path string) (internal.HoleFill, error) {
	select {
	case holeChecks <- struct{}{}:
	case <-ctx.Done():
		return internal.HoleFill{}, fmt.Errorf("waiting to fill the holes of %s: %w", path, ctx.Err())
	}

	type result struct {
		fill internal.HoleFill
		err  error
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-holeChecks }()
		fill, err := fillFileHoles(ctx, path)
		done <- result{fill: fill, err: err}
	}()

	select {
	case r := <-done:
		return r.fill, r.err
	case <-ctx.Done():
		return internal.HoleFill{}, fmt.Errorf("filling the holes of %s: %w", path, ctx.Err())
	}
}

func fillFileHoles(ctx context.Context, path string) (internal.HoleFill, error) {
	var fill internal.HoleFill

	f, err := openInHostRoot(path, unix.O_RDWR)
	if err != nil {
		return fill, err
	}
	defer f.Close()

	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return fill, fmt.Errorf("fstat %s: %w", path, err)
	}
	length := st.Size

	var fillErr error
	for round := range holeFillRounds {
		holes, more, err := fileHoles(ctx, f, length, holeFillLimit)
		if err != nil {
			return fill, err
		}
		if round == 0 {
			fill.UnbackedBefore = sumRanges(holes)
			fill.MoreThanListed = more
			if len(holes) == 0 {
				// The common case, once per pass for every backing file: one
				// listing answers it.
				fill.Measured = true
				return fill, nil
			}
		}
		if len(holes) == 0 {
			break
		}
		for _, h := range holes {
			if err := ctx.Err(); err != nil {
				return fill, err
			}
			if err := unix.Fallocate(int(f.Fd()), 0, h.Offset, h.Length); err != nil {
				fillErr = fmt.Errorf("allocate %d bytes at offset %d of %s: %w", h.Length, h.Offset, path, err)
				break
			}
		}
		if fillErr != nil || !more {
			break
		}
	}

	holes, more, err := fileHoles(ctx, f, length, holeFillLimit)
	if err != nil {
		return fill, errors.Join(fillErr, err)
	}
	fill.UnbackedAfter = sumRanges(holes)
	fill.MoreThanListed = fill.MoreThanListed || more
	fill.Measured = true
	return fill, fillErr
}

func sumRanges(rs []fileRange) int64 {
	var n int64
	for _, r := range rs {
		n += r.Length
	}
	return n
}

// GetFilesystemInfo reports the filesystem holding directory on the node:
// fstatfs on the directory opened below the node's root (see openInHostRoot). A
// directory that does not exist comes back as an error wrapping fs.ErrNotExist —
// told apart from every other failure, unlike the exit status of `stat -f` — so
// that a caller may measure its parent instead without mistaking an I/O error or
// a timeout for absence. Bounded by ctx and by holeChecks in the same way as
// hostFileHasHoles.
func (commands) GetFilesystemInfo(ctx context.Context, directory string) (internal.FilesystemInfo, error) {
	select {
	case holeChecks <- struct{}{}:
	case <-ctx.Done():
		return internal.FilesystemInfo{}, fmt.Errorf("waiting to measure the filesystem of %s: %w", directory, ctx.Err())
	}

	type result struct {
		info internal.FilesystemInfo
		err  error
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-holeChecks }()
		info, err := filesystemInfoInHostRoot(directory)
		done <- result{info: info, err: err}
	}()

	select {
	case r := <-done:
		return r.info, r.err
	case <-ctx.Done():
		return internal.FilesystemInfo{}, fmt.Errorf("measuring the filesystem of %s: %w", directory, ctx.Err())
	}
}

func filesystemInfoInHostRoot(directory string) (internal.FilesystemInfo, error) {
	root, err := unix.Open(hostRoot, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return internal.FilesystemInfo{}, fmt.Errorf("open %s: %w", hostRoot, err)
	}
	defer unix.Close(root)

	// The root itself is ".": an empty path is ENOENT, which would read as "/"
	// not existing and stop the walk up to the nearest existing ancestor.
	rel := strings.TrimPrefix(directory, "/")
	if rel == "" {
		rel = "."
	}
	fd, err := unix.Openat2(root, rel, &unix.OpenHow{
		Flags:   uint64(unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC), //nolint:gosec // open flags are small non-negative constants
		Resolve: unix.RESOLVE_IN_ROOT,
	})
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return internal.FilesystemInfo{}, fmt.Errorf("%s does not exist on the node: %w", directory, fs.ErrNotExist)
		}
		return internal.FilesystemInfo{}, fmt.Errorf("open %s on the node: %w", directory, err)
	}
	defer unix.Close(fd)

	var st unix.Statfs_t
	if err := unix.Fstatfs(fd, &st); err != nil {
		return internal.FilesystemInfo{}, fmt.Errorf("statfs %s: %w", directory, err)
	}
	if st.Bsize <= 0 || st.Blocks == 0 {
		return internal.FilesystemInfo{}, fmt.Errorf("statfs %s: the filesystem reports no size", directory)
	}
	return internal.FilesystemInfo{
		TotalBytes:     int64(st.Blocks) * st.Bsize, //nolint:gosec // block counts of a real filesystem fit in int64
		AvailableBytes: int64(st.Bavail) * st.Bsize, //nolint:gosec // same
		ID:             fmt.Sprintf("%x:%x", st.Fsid.Val[0], st.Fsid.Val[1]),
	}, nil
}
