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
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
)

const mib = int64(1) << 20

// tempFile creates a file in a temporary directory and skips the test when the
// filesystem there cannot fallocate or list extents (tmpfs, some overlays).
func tempFile(t *testing.T) *os.File {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "backing.img"))
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })

	if err := unix.Fallocate(int(f.Fd()), 0, 0, mib); err != nil {
		t.Skipf("fallocate is not supported here: %v", err)
	}
	if _, err := fileHasHoles(context.Background(), f, mib); err != nil {
		t.Skipf("FIEMAP is not supported here: %v", err)
	}
	require.NoError(t, f.Truncate(0))
	return f
}

func TestFileHasHoles(t *testing.T) {
	t.Run("fully preallocated", func(t *testing.T) {
		f := tempFile(t)
		require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, 4*mib))

		holes, err := fileHasHoles(context.Background(), f, 4*mib)
		require.NoError(t, err)
		require.False(t, holes)
	})

	t.Run("hole inside", func(t *testing.T) {
		f := tempFile(t)
		require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, 4*mib))
		if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, mib, mib); err != nil {
			t.Skipf("punching holes is not supported here: %v", err)
		}

		holes, err := fileHasHoles(context.Background(), f, 4*mib)
		require.NoError(t, err)
		require.True(t, holes)
	})

	// The case the block count gets wrong: a hole inside, made up for by a
	// stretch preallocated past EOF, so stat reports as many blocks as the length.
	t.Run("hole inside, preallocation past EOF", func(t *testing.T) {
		f := tempFile(t)
		require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, 4*mib))
		if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, mib, mib); err != nil {
			t.Skipf("punching holes is not supported here: %v", err)
		}
		require.NoError(t, unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 4*mib, mib))

		var st unix.Stat_t
		require.NoError(t, unix.Fstat(int(f.Fd()), &st))
		require.Equal(t, 4*mib, st.Size)

		holes, err := fileHasHoles(context.Background(), f, 4*mib)
		require.NoError(t, err)
		require.True(t, holes)
	})

	t.Run("sparse tail", func(t *testing.T) {
		f := tempFile(t)
		require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, 2*mib))
		require.NoError(t, f.Truncate(4*mib))

		holes, err := fileHasHoles(context.Background(), f, 4*mib)
		require.NoError(t, err)
		require.True(t, holes)
	})

	t.Run("empty file", func(t *testing.T) {
		f := tempFile(t)
		holes, err := fileHasHoles(context.Background(), f, 0)
		require.NoError(t, err)
		require.False(t, holes)
	})

	t.Run("an ended context is an error, not an answer", func(t *testing.T) {
		f := tempFile(t)
		require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, 4*mib))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := fileHasHoles(ctx, f, 4*mib)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// Every component of the path is resolved inside the node's root: an absolute
// symlink in it must point into the node's filesystem, not into the agent
// container's, which is what "/proc/1/root" + path would do.
func TestOpenInHostRoot_ResolvesSymlinksInsideTheRoot(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "mnt", "data"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "mnt", "data", "backing.img"), []byte("x"), 0o644))
	// /var/lib/files -> /mnt/data, absolute, as a node would have it.
	require.NoError(t, os.MkdirAll(filepath.Join(root, "var", "lib"), 0o755))
	require.NoError(t, os.Symlink("/mnt/data", filepath.Join(root, "var", "lib", "files")))

	saved := hostRoot
	hostRoot = root
	t.Cleanup(func() { hostRoot = saved })

	f, err := openInHostRoot("/var/lib/files/backing.img", unix.O_RDONLY)
	if err != nil && errors.Is(err, unix.ENOSYS) {
		t.Skip("openat2 is not available on this kernel")
	}
	require.NoError(t, err)
	defer f.Close()

	var st unix.Stat_t
	require.NoError(t, unix.Fstat(int(f.Fd()), &st))
	require.Equal(t, int64(1), st.Size)

	_, err = openInHostRoot("/var/lib/files/absent.img", unix.O_RDONLY)
	require.ErrorIs(t, err, unix.ENOENT)
}

// A listing stuck in the kernel keeps its slot until the syscall returns. Once
// every slot is held, a caller must not wait past its own deadline — it gets an
// error and assumes holes — and must not start yet another goroutine.
func TestHostFileHasHoles_DoesNotWaitPastTheDeadlineForASlot(t *testing.T) {
	for range cap(holeChecks) {
		holeChecks <- struct{}{}
	}
	t.Cleanup(func() {
		for range cap(holeChecks) {
			<-holeChecks
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := hostFileHasHoles(ctx, "/var/lib/deckhouse/sds/file-devices/x.img", mib)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second)
}

// The whole check, opening included, answers through hostFileHasHoles on a
// directory standing in for the node's root.
func TestHostFileHasHoles_ListsAFileBelowTheRoot(t *testing.T) {
	f := tempFile(t)
	require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, 4*mib))

	saved := hostRoot
	hostRoot = filepath.Dir(f.Name())
	t.Cleanup(func() { hostRoot = saved })

	holes, err := hostFileHasHoles(context.Background(), "/"+filepath.Base(f.Name()), 4*mib)
	if err != nil && errors.Is(err, unix.ENOSYS) {
		t.Skip("openat2 is not available on this kernel")
	}
	require.NoError(t, err)
	require.False(t, holes)
	require.Eventually(t, func() bool { return len(holeChecks) == 0 }, time.Second, time.Millisecond,
		"the slot is released once the check is done")
}

// Holes are listed as ranges, in order, with the delayed tail of the file
// counted too; the limit stops the listing and says there is more.
func TestFileHoles_ListsTheRanges(t *testing.T) {
	f := tempFile(t)
	fd := int(f.Fd())
	require.NoError(t, unix.Fallocate(fd, 0, 0, 8*mib))
	for _, off := range []int64{1, 3, 5} {
		if err := unix.Fallocate(fd, unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off*mib, mib); err != nil {
			t.Skipf("punching holes is not supported here: %v", err)
		}
	}
	require.NoError(t, f.Truncate(10*mib))

	holes, more, err := fileHoles(context.Background(), f, 10*mib, 10)
	require.NoError(t, err)
	require.False(t, more)
	require.Equal(t, []fileRange{
		{Offset: 1 * mib, Length: mib},
		{Offset: 3 * mib, Length: mib},
		{Offset: 5 * mib, Length: mib},
		{Offset: 8 * mib, Length: 2 * mib},
	}, holes)

	holes, more, err = fileHoles(context.Background(), f, 10*mib, 2)
	require.NoError(t, err)
	require.True(t, more)
	require.Len(t, holes, 2)
}

// Filling allocates every hole, keeps the length, and reports what it found and
// what is left.
func TestFillHostFileHoles(t *testing.T) {
	f := tempFile(t)
	fd := int(f.Fd())
	require.NoError(t, unix.Fallocate(fd, 0, 0, 8*mib))
	if err := unix.Fallocate(fd, unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, 2*mib, 3*mib); err != nil {
		t.Skipf("punching holes is not supported here: %v", err)
	}

	saved := hostRoot
	hostRoot = filepath.Dir(f.Name())
	t.Cleanup(func() { hostRoot = saved })

	fill, err := fillHostFileHoles(context.Background(), "/"+filepath.Base(f.Name()))
	if err != nil && errors.Is(err, unix.ENOSYS) {
		t.Skip("openat2 is not available on this kernel")
	}
	require.NoError(t, err)
	require.Equal(t, 3*mib, fill.UnbackedBefore)
	require.Zero(t, fill.UnbackedAfter)
	require.False(t, fill.MoreThanListed)
	require.True(t, fill.Measured)

	var st unix.Stat_t
	require.NoError(t, unix.Fstat(fd, &st))
	require.Equal(t, 8*mib, st.Size, "the length does not change")

	holes, err := fileHasHoles(context.Background(), f, 8*mib)
	require.NoError(t, err)
	require.False(t, holes)
	require.Eventually(t, func() bool { return len(holeChecks) == 0 }, time.Second, time.Millisecond)
}

// A backing file that is already fully allocated is left as it is.
func TestFillHostFileHoles_NothingToDo(t *testing.T) {
	f := tempFile(t)
	require.NoError(t, unix.Fallocate(int(f.Fd()), 0, 0, 4*mib))

	saved := hostRoot
	hostRoot = filepath.Dir(f.Name())
	t.Cleanup(func() { hostRoot = saved })

	fill, err := fillHostFileHoles(context.Background(), "/"+filepath.Base(f.Name()))
	if err != nil && errors.Is(err, unix.ENOSYS) {
		t.Skip("openat2 is not available on this kernel")
	}
	require.NoError(t, err)
	require.Equal(t, internal.HoleFill{Measured: true}, fill)
}

// The filesystem is measured below the node's root; a directory that is not
// there is reported as such — and only then — so that the caller can measure its
// parent without mistaking another failure for absence.
func TestGetFilesystemInfo(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "var", "lib"), 0o755))

	saved := hostRoot
	hostRoot = root
	t.Cleanup(func() { hostRoot = saved })

	info, err := commands{}.GetFilesystemInfo(context.Background(), "/var/lib")
	if err != nil && errors.Is(err, unix.ENOSYS) {
		t.Skip("openat2 is not available on this kernel")
	}
	require.NoError(t, err)
	require.Positive(t, info.TotalBytes)
	require.LessOrEqual(t, info.AvailableBytes, info.TotalBytes)
	require.NotEmpty(t, info.ID)

	// The root itself, the last step of a walk up from a directory that does
	// not exist yet (a new /data/sds).
	rootInfo, err := commands{}.GetFilesystemInfo(context.Background(), "/")
	require.NoError(t, err)
	require.Equal(t, info.ID, rootInfo.ID, "a directory and the root of the same filesystem share its ID")

	_, err = commands{}.GetFilesystemInfo(context.Background(), "/var/lib/absent")
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.Eventually(t, func() bool { return len(holeChecks) == 0 }, time.Second, time.Millisecond)
}
