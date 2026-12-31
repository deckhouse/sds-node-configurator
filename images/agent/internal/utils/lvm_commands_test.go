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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/sds-common-lib/logger"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal"
	"github.com/deckhouse/sds-node-configurator/images/agent/internal/monitoring"
)

func TestLVScanRequestsActualChunk(t *testing.T) {
	args := allLVsArgs()
	require.Contains(t, strings.Split(strings.TrimPrefix(args[2], "+"), ","), "chunk_size")
}

func TestConcurrentGetVG(t *testing.T) {
	const report = `{"report":[{"vg":[{"vg_name":"shared","vg_uuid":"%s"}]}]}`
	for _, stuck := range []bool{false, true} {
		t.Run(fmt.Sprintf("stuck=%t", stuck), func(t *testing.T) {
			release := filepath.Join(t.TempDir(), "release")
			first := commands{deadline: 5 * time.Second, newCommand: func(string, ...string) *exec.Cmd {
				return exec.Command("sh", "-c", runUntilExists(release)+`; echo '`+fmt.Sprintf(report, "first")+`'`)
			}}
			type result struct {
				uuid string
				err  error
			}
			read := func(c commands, out chan<- result) {
				vg, _, _, err := c.GetVG("shared")
				out <- result{vg.VGUUID, err}
			}
			one, two := make(chan result, 1), make(chan result, 1)
			go read(first, one)
			t.Cleanup(func() {
				_ = os.WriteFile(release, nil, 0600)
				assert.Equal(t, result{uuid: "first"}, <-one)
			})
			require.Eventually(t, func() bool { return CommandDone("vgs:shared") != nil }, time.Second, time.Millisecond)
			created := make(chan struct{})
			second := commands{deadline: 5 * time.Second, newCommand: func(string, ...string) *exec.Cmd {
				close(created)
				return exec.Command("echo", fmt.Sprintf(report, "second"))
			}}
			if stuck {
				second.deadline = 100 * time.Millisecond
			}
			go read(second, two)
			<-created
			if stuck {
				require.ErrorIs(t, (<-two).err, context.DeadlineExceeded)
				require.NotNil(t, CommandDone("vgs:shared"), "the waiter must not release the active process")
				return
			}
			select {
			case got := <-two:
				t.Fatalf("second GetVG returned before the first finished: UUID=%q, err=%v", got.uuid, got.err)
			case <-time.After(50 * time.Millisecond):
			}
			require.NoError(t, os.WriteFile(release, nil, 0600))
			require.Equal(t, result{uuid: "second"}, <-two, "each caller needs a fresh read")
		})
	}
}

func TestDetachedCommandHelper(t *testing.T) {
	dir := os.Getenv("DETACHED_COMMAND_HELPER")
	if dir == "" {
		return
	}
	signals := make(chan os.Signal, 8)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGINT, syscall.SIGUSR1, syscall.SIGUSR2)
	defer signal.Stop(signals)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ready"), nil, 0600))
	for {
		select {
		case <-signals:
			_ = os.WriteFile(filepath.Join(dir, "signalled"), nil, 0600)
		case <-time.After(10 * time.Millisecond):
			_ = os.WriteFile(filepath.Join(dir, "heartbeat"), []byte(time.Now().String()), 0600)
			if _, err := os.Stat(filepath.Join(dir, "finish")); err == nil {
				return
			}
		}
	}
}

func TestCommandDeadlineRetainsProcessKeyAndMetric(t *testing.T) {
	dir := t.TempDir()
	key := "lvcreate:" + t.Name() + "/snapshot"
	metrics := monitoring.GetMetrics(t.Name())
	var warnings bytes.Buffer
	log, err := logger.NewLoggerToWriter(&warnings, logger.WarningLevel)
	require.NoError(t, err)
	cmd := exec.Command(os.Args[0], "-test.run=^TestDetachedCommandHelper$")
	cmd.Env = append(os.Environ(), "DETACHED_COMMAND_HELPER="+dir)
	t.Cleanup(func() {
		_ = os.WriteFile(filepath.Join(dir, "finish"), nil, 0600)
		assert.Eventually(t, func() bool { _, running := OutstandingCommands()[key]; return !running }, 5*time.Second, 10*time.Millisecond)
	})
	_, _, err = runCommandDetached(deadlineOnceExists(t, filepath.Join(dir, "heartbeat")), key, cmd, log, metrics)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.FileExists(t, filepath.Join(dir, "ready"), "the real child reached its signal observer")
	require.NotNil(t, cmd.Process)
	assert.NoError(t, cmd.Process.Signal(syscall.Signal(0)))
	beat, err := os.ReadFile(filepath.Join(dir, "heartbeat"))
	require.NoError(t, err)
	assert.Eventually(t, func() bool {
		next, err := os.ReadFile(filepath.Join(dir, "heartbeat"))
		return err == nil && !bytes.Equal(beat, next)
	}, time.Second, 10*time.Millisecond, "the child continues executing after the deadline, rather than being a killed zombie")
	assert.NoFileExists(t, filepath.Join(dir, "signalled"), "deadline sends no catchable signal")
	assert.Contains(t, OutstandingCommands(), key)
	assert.NotContains(t, OutstandingScans(), key)
	assert.Equal(t, 1.0, testutil.ToFloat64(metrics.LVMCommandsOutstanding("lvcreate")))
	assert.Contains(t, warnings.String(), `"level":"warn"`)
	assert.Contains(t, warnings.String(), key)
	_, _, err = runCommandDetached(context.Background(), key, exec.Command("sh", "-c", "exit 0"), log, metrics)
	assert.ErrorIs(t, err, ErrCommandStillRunning)
	_, _, err = runCommandDetached(context.Background(), "lvcreate:"+t.Name()+"/clone", exec.Command("true"), log, metrics)
	require.ErrorIs(t, err, ErrLVMChangePending)
	stdout, _, err := runCommandDetached(context.Background(), "lvcreate:"+t.Name()+"-other/clone", exec.Command("sh", "-c", "echo different"), log, metrics)
	require.NoError(t, err)
	assert.Equal(t, "different\n", stdout.String())
	assert.Equal(t, 1.0, testutil.ToFloat64(metrics.LVMCommandsOutstanding("lvcreate")))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "finish"), nil, 0600))
	require.Eventually(t, func() bool { _, running := OutstandingCommands()[key]; return !running }, 5*time.Second, 10*time.Millisecond)
	assert.NoFileExists(t, filepath.Join(dir, "signalled"))
	assert.Equal(t, 0.0, testutil.ToFloat64(metrics.LVMCommandsOutstanding("lvcreate")))
	_, _, err = runCommandDetached(context.Background(), key, exec.Command("sh", "-c", "exit 0"), log, metrics)
	require.ErrorIs(t, err, ErrLVMChangePending)
	ConfirmLVMRead(time.Now())
	_, _, err = runCommandDetached(context.Background(), key, exec.Command("true"), log, metrics)
	assert.NoError(t, err, "a scan started after exit releases the VG")
}

func TestChangeBarrierAcrossExecutors(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		t.Run(fmt.Sprint(keyed), func(t *testing.T) {
			vg := fmt.Sprintf("barrier-%t", keyed)
			pv := "/dev/" + vg
			key := "lvextend:" + vg
			release := filepath.Join(t.TempDir(), "finish")
			t.Cleanup(func() { _ = os.WriteFile(release, nil, 0600) })
			cmd := exec.Command("sh", "-c", runUntilExists(release))
			c := commands{deadline: 100 * time.Millisecond}
			var err error
			if keyed {
				_, _, err = c.runLVMCommand(t.Context(), key, cmd)
			} else {
				_, _, err = c.runChange(t.Context(), cmd, vg, pv)
			}
			require.ErrorIs(t, err, ErrLVMChangePending)
			done := CommandDone(key)
			if keyed {
				require.NotNil(t, done)
			}
			check := func() {
				t.Helper()
				blocked := exec.Command("true")
				if keyed {
					_, _, err = c.runChange(t.Context(), blocked, vg, pv)
				} else {
					_, _, err = c.runLVMCommand(t.Context(), key, blocked)
					require.ErrorIs(t, LVMChangePending(pv), ErrLVMChangePending)
				}
				require.ErrorIs(t, err, ErrLVMChangePending)
				require.Nil(t, blocked.Process)
				require.ErrorIs(t, LVMChangePending(vg), ErrLVMChangePending)
			}
			check()
			other := commands{deadline: 5 * time.Second}
			_, _, err = other.runLVMCommand(t.Context(), "lvs:"+vg, exec.Command("true"))
			require.NoError(t, err)
			stale := time.Now()
			require.NoError(t, os.WriteFile(release, nil, 0600))
			require.Eventually(t, func() bool {
				lvmChanges.mu.Lock()
				defer lvmChanges.mu.Unlock()
				return len(lvmChanges.pending[vg].running) == 0
			}, 5*time.Second, 5*time.Millisecond)
			if keyed {
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("pool lock cannot await a scan")
				}
			}
			ConfirmLVMRead(stale)
			check()
			ConfirmLVMRead(time.Now())
			require.NoError(t, LVMChangePending(vg, pv))
			_, _, err = other.runLVMCommand(t.Context(), key, exec.Command("true"))
			require.NoError(t, err)
		})
	}
}

func TestKeyedMutationsRespectPendingVG(t *testing.T) {
	vg := t.Name()
	finish, confirm := AbandonLVMChangeForTest("vgextend", vg)
	defer func() { finish(); confirm() }()
	for _, command := range []string{"lvchange", "lvconvert", "lvcreate", "lvextend", "lvremove"} {
		key := command + ":" + vg + "/lv"
		cmd := exec.Command("true")
		_, _, err := runCommandDetached(t.Context(), key, cmd, logger.NewNop(), nil)
		require.ErrorIs(t, err, ErrLVMChangePending, command)
		require.ErrorIs(t, err, ErrCommandNotStarted, command)
		require.Nil(t, cmd.Process, command)
		require.Nil(t, CommandDone(key), command)
	}
}

// deadlineOnceExists returns a context whose deadline passes as soon as the
// file at path exists. Given the first heartbeat of the helper child, which it
// writes from the loop that observes signals, the deadline always finds the
// child running and observing, however long it took to start, and nobody waits
// for a fixed deadline longer than that start.
func deadlineOnceExists(t *testing.T, path string) context.Context {
	t.Helper()
	ctx := &passingDeadline{Context: context.Background(), passed: make(chan struct{})}
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			if _, err := os.Stat(path); err == nil {
				close(ctx.passed)
				return
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()
	return ctx
}

// runUntilExists is a shell script that runs until the file at path exists, so
// a test decides when the process exits. It gives up by itself after a few
// seconds, so that a defect which makes the test wait for the process ends in
// a failure rather than a hang.
func runUntilExists(path string) string {
	return "i=0; while [ ! -e " + path + " ] && [ $i -lt 500 ]; do sleep 0.005; i=$((i+1)); done"
}

// passingDeadline is a context whose deadline passes when passed is closed:
// from then on its Done and Err answer as those of a context past its deadline.
type passingDeadline struct {
	context.Context
	passed chan struct{}
}

func (c *passingDeadline) Done() <-chan struct{} { return c.passed }

func (c *passingDeadline) Err() error {
	select {
	case <-c.passed:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func TestCommandStartFailureAndCancelledContextReleaseKey(t *testing.T) {
	metrics := monitoring.GetMetrics(t.Name())
	log := logger.NewNop()
	key := "lvs:" + t.Name() + "/lv"
	_, _, err := runCommandDetached(context.Background(), key, exec.Command(filepath.Join(t.TempDir(), "missing")), log, metrics)
	require.ErrorIs(t, err, ErrCommandNotStarted, "a command whose process did not start is told from one that ran")
	assert.NotContains(t, OutstandingCommands(), key)
	assert.Equal(t, 0.0, testutil.ToFloat64(metrics.LVMCommandsOutstanding("lvs")))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmd := exec.Command("sh", "-c", "exit 0")
	_, _, err = runCommandDetached(ctx, key, cmd, log, metrics)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, cmd.Process, "an already cancelled caller must not start a command")
	assert.NotContains(t, OutstandingCommands(), key)
}

func TestChangedCommandsUseConfiguredDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, key string
		run       func(Commands) error
	}{
		{"pool absolute", "lvcreate:deadline-vg/pool", func(c Commands) error {
			_, err := c.CreateThinPool(context.Background(), "pool", "deadline-vg", "group", 1<<30)
			return err
		}},
		{"pool full", "lvcreate:deadline-vg/pool", func(c Commands) error {
			_, err := c.CreateThinPoolFullVGSpace(context.Background(), "pool", "deadline-vg", "group")
			return err
		}},
		{"pool metadata", "lvextend:deadline-vg", func(c Commands) error {
			_, err := c.ExtendThinPoolMetadata(context.Background(), "deadline-vg", "pool", 256<<20)
			return err
		}},
		{"pool growth", "lvextend:deadline-vg", func(c Commands) error {
			_, err := c.GrowThinPool(context.Background(), "deadline-vg", "pool", 1<<40, false)
			return err
		}},
		{"pool full growth", "lvextend:deadline-vg", func(c Commands) error {
			_, err := c.GrowThinPool(context.Background(), "deadline-vg", "pool", 1<<40, true)
			return err
		}},
		{"pool readback", "lvs:deadline-vg", func(c Commands) error {
			_, _, _, err := c.GetVGLogicalVolumes(context.Background(), "deadline-vg")
			return err
		}},
		{"lookup", "lvs:deadline-vg/lv", func(c Commands) error { _, _, _, err := c.GetLV(context.Background(), "deadline-vg", "lv"); return err }},
		{"snapshot", "lvcreate:deadline-vg/snapshot", func(c Commands) error {
			_, err := c.CreateThinLogicalVolumeSnapshot(context.Background(), "snapshot", "deadline-vg", "source", nil)
			return err
		}},
		{"clone", "lvcreate:deadline-vg/clone", func(c Commands) error {
			_, err := c.CreateThinLogicalVolumeFromSource(context.Background(), "clone", "deadline-vg", "source", nil)
			return err
		}},
		{"thin volume", "lvcreate:deadline-vg/lv", func(c Commands) error {
			_, err := c.CreateThinLogicalVolume("deadline-vg", "pool", "lv", 1<<30, nil)
			return err
		}},
		{"remove snapshot", "lvremove:deadline-vg/snap", func(c Commands) error {
			_, err := c.RemoveLVIfUnchanged(context.Background(), internal.LVData{VGName: "deadline-vg", LVName: "snap", LVUuid: "original"})
			return err
		}},
		{"remove empty pool", "lvremove:deadline-vg/pool", func(c Commands) error {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, _, err := c.RemoveEmptyThinPool(ctx, "deadline-vg", "pool")
			return err
		}},
		{"remove", "lvremove:deadline-vg/lv", func(c Commands) error { _, err := c.RemoveLV(context.Background(), "deadline-vg", "lv"); return err }},
		// The tag a snapshot adds to its volume, and the one a group adds to
		// its pool: a caller with no deadline of its own, the hook of the
		// scanner among them, gets the error at the deadline instead of
		// waiting for a command that does not return.
		{"tag", "lvchange:deadline-vg/lv", func(c Commands) error {
			_, err := c.LVChangeAddTag(context.Background(), "deadline-vg", "lv", "storage.deckhouse.io/lvmLogicalVolumeSnapshotUID=uid")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The command runs until the test lets it exit, so it is still
			// running when the deadline passes, however slowly it started.
			release := filepath.Join(t.TempDir(), "release")
			exit := func() { _ = os.WriteFile(release, nil, 0600) }
			t.Cleanup(exit)
			c := NewCommandsWithExecution(logger.NewNop(), nil, 20*time.Millisecond).(*commands)
			c.newCommand = func(_ string, _ ...string) *exec.Cmd {
				return exec.Command("sh", "-c", runUntilExists(release))
			}
			err := tc.run(c)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Contains(t, OutstandingCommands(), tc.key)
			exit()
			require.Eventually(t, func() bool { _, running := OutstandingCommands()[tc.key]; return !running }, 5*time.Second, 5*time.Millisecond)
			if !strings.HasPrefix(tc.key, "lvs:") {
				require.ErrorIs(t, LVMChangePending("deadline-vg"), ErrLVMChangePending)
				ConfirmLVMRead(time.Now())
			}
		})
	}
}

func TestLVCommandInFlight(t *testing.T) {
	cases := []struct {
		key     string
		running bool
	}{{"lvcreate:vg/lv", true}, {"lvremove:vg/lv", true}, {"arbitrary-operation:vg/lv", true}, {"lvs:vg/lv", true}, {"pvs", false}, {"lvs", false}, {"lvcreate:other/lv", false}, {"lvcreate:vg/other", false}, {"lvcreate:vg/lv-extra", false}, {"lvcreate:prefix-vg/lv", false}}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			assert.Equal(t, tc.running, LVCommandInFlight(map[string]time.Time{tc.key: time.Now()}, "vg", "lv"))
		})
	}
	t.Logf("command-key fixtures: %d", len(cases))
}

// The fake process reports only the optional columns requested by actual GetLV.
// This connects the argv contract to the production JSON decoder and its callers.
func getLVMetadataCommands(t *testing.T) commands {
	t.Helper()
	return commands{newCommand: func(name string, args ...string) *exec.Cmd {
		require.Equal(t, internal.NSENTERCmd, name)
		require.Equal(t, "/dev/vg/lv", args[len(args)-1])
		index := slices.Index(args, "-o")
		require.GreaterOrEqual(t, index, 0)
		fields := strings.Split(strings.TrimPrefix(args[index+1], "+"), ",")
		data := map[string]string{"vg_name": "vg", "lv_name": "lv", "lv_attr": "Vwi-a-tz--", "pool_lv": "pool", "lv_size": "1048576", "data_percent": "25.00"}
		optional := map[string]string{"vg_uuid": "vg-uuid", "tags": "storage.deckhouse.io/enabled=true", "thin_id": "23", "metadata_lv": "meta", "lv_dm_path": "/test/lv", "chunk_size": "65536"}
		for _, field := range fields {
			if value, ok := optional[field]; ok {
				if field == "tags" {
					field = "lv_tags"
				}
				data[field] = value
			}
		}
		payload, err := json.Marshal(map[string]any{"report": []any{map[string]any{"lv": []any{data}}}})
		require.NoError(t, err)
		return exec.Command("sh", "-c", `printf '%s' "$1"`, "sh", string(payload))
	}}
}

func TestGetLVIncludesConsumerMetadata(t *testing.T) {
	c := getLVMetadataCommands(t)
	data, _, _, err := c.GetLV(context.Background(), "vg", "lv")
	require.NoError(t, err)
	require.Equal(t, "23", data.ThinID)
	require.Equal(t, "meta", data.MetadataLv)
	require.Equal(t, "/test/lv", data.LVDmPath)
	require.Equal(t, "vg-uuid", data.VGUuid)
	require.Equal(t, "storage.deckhouse.io/enabled=true", data.LvTags)
	require.EqualValues(t, 65536, data.ChunkSize.Value())
	used, err := data.GetUsedSize()
	require.NoError(t, err)
	require.EqualValues(t, 262144, used.Value())
}

// This guards accidental process-execution drift through statically named calls
// within this package. Function-valued calls and other packages' implementations
// are outside its scope; lvmCommand's optional test factory is one such call.
func TestLogicalVolumeCommandsUseDetachedExecutor(t *testing.T) {
	type sourceFunction struct {
		fn      *ast.FuncDecl
		imports map[string]string
	}
	functions := map[string][]sourceFunction{}
	fset := token.NewFileSet()
	replacements := map[string]string{}
	// go's compiler overlay does not change files read by a running test. The
	// same overlay can be supplied to this source guard for mutation checks.
	if overlay := os.Getenv("COMMAND_SOURCE_OVERLAY"); overlay != "" {
		data, err := os.ReadFile(overlay)
		require.NoError(t, err)
		var mapping struct{ Replace map[string]string }
		require.NoError(t, json.Unmarshal(data, &mapping))
		replacements = mapping.Replace
	}
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		path, err := filepath.Abs(name)
		require.NoError(t, err)
		path, err = filepath.EvalSymlinks(path)
		require.NoError(t, err)
		if replacement, ok := replacements[path]; ok {
			path = replacement
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		require.NoError(t, err)
		imports, err := commandSourceImports(file)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok {
				functions[fn.Name.Name] = append(functions[fn.Name.Name], sourceFunction{fn, imports})
			}
		}
	}
	roots := []string{"ExtendThinPoolMetadata", "GrowThinPool", "GetVGLogicalVolumes", "CreateThinPool", "CreateThinPoolFullVGSpace", "GetLV", "CreateThinLogicalVolumeSnapshot", "CreateThinLogicalVolumeFromSource", "RemoveLV", "RemoveEmptyThinPool", "GetAllPVs", "GetAllVGs", "GetAllLVs"}
	visitedAll := map[token.Pos]string{}
	for _, root := range roots {
		visited := map[token.Pos]bool{}
		reachedExecutor := false
		var visit func(string)
		visit = func(name string) {
			if name == "runCommandDetached" {
				reachedExecutor = true
				return
			}
			for _, source := range functions[name] {
				fn := source.fn
				if visited[fn.Pos()] {
					continue
				}
				visited[fn.Pos()] = true
				visitedAll[fn.Pos()] = name
				ast.Inspect(fn.Body, func(node ast.Node) bool {
					call, ok := node.(*ast.CallExpr)
					if !ok {
						return true
					}
					fun := commandSourceCallee(call.Fun)
					switch callee := fun.(type) {
					case *ast.Ident:
						visit(callee.Name)
					case *ast.SelectorExpr:
						method := callee.Sel.Name
						switch method {
						case "Run", "Start", "Wait", "Output", "CombinedOutput":
							t.Errorf("%s reaches %s: process method %s outside detached executor at %s", root, name, method, fset.Position(call.Pos()))
						}
						if pkg, ok := callee.X.(*ast.Ident); ok {
							if imported, ok := source.imports[pkg.Name]; ok {
								if imported == "os/exec" && method == "CommandContext" {
									t.Errorf("%s reaches exec.CommandContext in %s", root, name)
								}
								return true
							}
						}
						visit(method)
					}
					return true
				})
			}
		}
		require.NotEmpty(t, functions[root], "missing root %s", root)
		visit(root)
		require.True(t, reachedExecutor, "%s does not reach runCommandDetached", root)
	}
	names := make([]string, 0, len(visitedAll))
	for _, name := range visitedAll {
		names = append(names, name)
	}
	sort.Strings(names)
	t.Logf("scanned %d functions from %d roots: %s; limit: statically named package-local calls, excluding the executor body, function values and external implementations", len(names), len(roots), strings.Join(names, ", "))
}

func commandSourceImports(file *ast.File) (map[string]string, error) {
	imports := map[string]string{}
	for _, imp := range file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			return nil, err
		}
		name := filepath.Base(path)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		// Unqualified calls from dot imports cannot use the selector checks.
		if path == "os/exec" && name == "." {
			return nil, errors.New("dot import of os/exec is unsupported by the detached command source guard")
		}
		imports[name] = path
	}
	return imports, nil
}

func TestCommandSourceImports(t *testing.T) {
	for _, tc := range []struct {
		name    string
		imports string
		want    map[string]string
		wantErr string
	}{
		{name: "ordinary exec", imports: `"os/exec"`, want: map[string]string{"exec": "os/exec"}},
		{name: "named alias", imports: `process "os/exec"`, want: map[string]string{"process": "os/exec"}},
		{name: "explicit exec alias", imports: `exec "os/exec"`, want: map[string]string{"exec": "os/exec"}},
		{name: "blank import", imports: `_ "os/exec"`, want: map[string]string{"_": "os/exec"}},
		{name: "dot exec", imports: `. "os/exec"`, wantErr: "dot import of os/exec is unsupported by the detached command source guard"},
		{name: "dot exec before another dot import", imports: ". \"os/exec\"\n. \"fmt\"", wantErr: "dot import of os/exec is unsupported by the detached command source guard"},
		{name: "dot exec after another dot import", imports: ". \"fmt\"\n. \"os/exec\"", wantErr: "dot import of os/exec is unsupported by the detached command source guard"},
		{name: "other dot import", imports: `. "fmt"`, want: map[string]string{".": "fmt"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file, err := parser.ParseFile(token.NewFileSet(), "imports.go", "package fixture\nimport (\n"+tc.imports+"\n)", 0)
			require.NoError(t, err)
			imports, err := commandSourceImports(file)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, imports)
		})
	}
}

func commandSourceCallee(fun ast.Expr) ast.Expr {
	for {
		switch expr := fun.(type) {
		case *ast.ParenExpr:
			fun = expr.X
		case *ast.IndexExpr:
			fun = expr.X
		case *ast.IndexListExpr:
			fun = expr.X
		default:
			return fun
		}
	}
}

func TestCommandSourceCallee(t *testing.T) {
	for _, tc := range []struct {
		expression string
		want       string
	}{
		{expression: "exec.CommandContext()", want: "CommandContext"},
		{expression: "(process.CommandContext)()", want: "CommandContext"},
		{expression: "((cmd.Run))()", want: "Run"},
		{expression: "helper()", want: "helper"},
		{expression: "(helper)()", want: "helper"},
		{expression: "helper[T]()", want: "helper"},
		{expression: "helper[T, U]()", want: "helper"},
		{expression: "(helper[T, U])()", want: "helper"},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			expr, err := parser.ParseExpr(tc.expression)
			require.NoError(t, err)
			call, ok := expr.(*ast.CallExpr)
			require.True(t, ok)
			var name string
			switch callee := commandSourceCallee(call.Fun).(type) {
			case *ast.Ident:
				name = callee.Name
			case *ast.SelectorExpr:
				name = callee.Sel.Name
			}
			require.Equal(t, tc.want, name, "statically named call must remain visible to the source guard")
		})
	}
}

// leakedDescriptor is the line the agent's lvm under nsenter prints on any
// invocation. Its descriptor, socket inode and parent PID differ from one
// attempt to the next.
func leakedDescriptor(fd, socket, pid int) string {
	return fmt.Sprintf("File descriptor %d (socket:[%d]) leaked on lvm invocation. Parent PID %d: /var/lib/deckhouse/sds/bin/nsenter -t 1 -m -u -i -n -p -- /var/lib/deckhouse/sds/bin/lvm lvextend -L 131072k /dev/vg/lv\n", fd, socket, pid)
}

const insufficientSpaceLine = "  Insufficient free space: 16 extents needed, but only 0 available\n"

// TestCommandErrorTextIsStableAcrossAttempts covers the text of an lvm
// failure, which the controllers write into statuses: the message of a thin
// pool, the reason of an LLV. Two attempts that fail for the same cause give
// the same text: the leaked descriptor line, whose parent PID and descriptor
// change on every attempt, is not in it, and the line that names the cause is.
// With the line kept, every retry rewrote the status of the object.
func TestCommandErrorTextIsStableAcrossAttempts(t *testing.T) {
	const command = "lvm lvextend -L 131072k /dev/vg/lv"
	attempt := func(fd, socket, pid int) bytes.Buffer {
		var stderr bytes.Buffer
		stderr.WriteString(leakedDescriptor(fd, socket, pid))
		stderr.WriteString(insufficientSpaceLine)
		return stderr
	}
	for name, failure := range map[string]func(bytes.Buffer) error{
		"benign_always": func(stderr bytes.Buffer) error {
			return errIfNotBenign(command, exitError(t), stderr, benignAlwaysStdErr, silentExitIsFailure)
		},
		"benign_resize": func(stderr bytes.Buffer) error {
			return errIfNotBenign(command, exitError(t), stderr, benignResizeStdErr, silentExitIsBenign)
		},
		"killed": func(stderr bytes.Buffer) error {
			return errIfNotBenign(command, signalError(t), stderr, benignAlwaysStdErr, silentExitIsFailure)
		},
		"direct": func(stderr bytes.Buffer) error {
			return lvmCommandError(command, exitError(t), stderr)
		},
	} {
		t.Run(name, func(t *testing.T) {
			first := failure(attempt(9, 44465057, 1492670))
			second := failure(attempt(11, 44470001, 1492692))
			require.Error(t, first)
			require.Error(t, second)
			require.Equal(t, first.Error(), second.Error(), "two attempts failing for the same cause must give the same text")
			require.NotContains(t, first.Error(), "Parent PID")
			require.NotContains(t, first.Error(), "leaked")
			require.Contains(t, first.Error(), "Insufficient free space: 16 extents needed", "the line naming the cause must stay")
			require.Contains(t, first.Error(), command)
		})
	}
}

// TestLVMFailuresGoThroughTheStableText is a guard against drift, not against
// intent: every function of this package that builds an lvm command line
// (calls lvmCmd, lvmCmdContext or lvmCommand, which go through newLVMCommand
// and lvmStaticExtendedArgs, or these two themselves)
// must not put its raw stderr
// (a variable named stderr or stdErr) into an error with fmt.Errorf, and should
// use lvmCommandError or reportedStdErr instead.
//
// Its limit: it sees only fmt.Errorf with the raw buffer's String() as a direct
// argument, inside the function that builds the command. Raw stderr copied to
// another variable first, or formatted with fmt.Sprintf and wrapped later, is
// not caught.
func TestLVMFailuresGoThroughTheStableText(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	raw := regexp.MustCompile(`^(stderr|stdErr)$`)
	set := token.NewFileSet()
	inspected := 0
	var offenders []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		require.NoError(t, err)
		parsed, err := parser.ParseFile(set, file, source, 0)
		require.NoError(t, err)
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || !buildsLVMCommand(fn.Body) {
				continue
			}
			inspected++
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok || !isSelector(call.Fun, "fmt", "Errorf") {
					return true
				}
				for _, arg := range call.Args {
					inner, ok := arg.(*ast.CallExpr)
					if !ok {
						continue
					}
					selector, ok := inner.Fun.(*ast.SelectorExpr)
					if !ok || selector.Sel.Name != "String" {
						continue
					}
					if ident, ok := selector.X.(*ast.Ident); ok && raw.MatchString(ident.Name) {
						offenders = append(offenders, fmt.Sprintf("%s: %s", set.Position(call.Pos()), fn.Name.Name))
					}
				}
				return true
			})
		}
	}
	t.Logf("inspected %d functions that build an lvm command", inspected)
	require.GreaterOrEqual(t, inspected, 20, "the guard must find the lvm commands to inspect")
	require.Empty(t, offenders, "raw lvm stderr in an error message")
}

func TestBuildsLVMCommandRecognizesBuilders(t *testing.T) {
	for _, builder := range []string{"lvmCmd", "lvmCmdContext", "newLVMCommand", "lvmStaticExtendedArgs", "c.lvmCommand"} {
		t.Run(builder, func(t *testing.T) {
			file, err := parser.ParseFile(token.NewFileSet(), "builder.go", "package utils; func command() { "+builder+"() }", 0)
			require.NoError(t, err)
			require.True(t, buildsLVMCommand(file.Decls[0].(*ast.FuncDecl).Body), "the stderr guard must inspect callers of %s", builder)
		})
	}
}

func buildsLVMCommand(body *ast.BlockStmt) bool {
	found := false
	ast.Inspect(body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return !found
		}
		switch fun := call.Fun.(type) {
		case *ast.Ident:
			switch fun.Name {
			case "lvmCmd", "lvmCmdContext", "newLVMCommand", "lvmStaticExtendedArgs":
				found = true
			}
		case *ast.SelectorExpr:
			found = found || fun.Sel.Name == "lvmCommand"
		}
		return !found
	})
	return found
}

func isSelector(expr ast.Expr, pkg, name string) bool {
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	ident, ok := selector.X.(*ast.Ident)
	return ok && ident.Name == pkg
}

func TestGetLVAbsence(t *testing.T) {
	exit5 := exec.Command("sh", "-c", "exit 5").Run()
	exit3 := exec.Command("sh", "-c", "exit 3").Run()
	require.Error(t, exit5)
	for _, tc := range []struct {
		name, stderr string
		err          error
		absent       bool
	}{
		{"missing LV", `  Failed to find logical volume "probe20261016/nolv"`, exit5, true},
		{"missing VG", "  Volume group \"nosuchvg20261016\" not found\n  Cannot process volume group nosuchvg20261016", exit5, false},
		{"locked VG", "/run/lock/lvm/V_probe20261016: flock failed: Resource temporarily unavailable\n  Can't get lock for probe20261016.\n  Cannot process volume group probe20261016", exit5, false},
		{"different VG", `Failed to find logical volume "other/nolv"`, exit5, false},
		{"different LV", `Failed to find logical volume "probe20261016/other"`, exit5, false},
		{"embedded line", `prefix Failed to find logical volume "probe20261016/nolv" suffix`, exit5, false},
		{"different exit", `Failed to find logical volume "probe20261016/nolv"`, exit3, false},
		{"deadline", `Failed to find logical volume "probe20261016/nolv"`, context.DeadlineExceeded, false},
		{"no diagnostic", "", exit5, false},
		{"success", `Failed to find logical volume "probe20261016/nolv"`, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Exercise GetLV's classification and wrapping as well as the diagnostic parser.
			c := commands{newCommand: func(_ string, _ ...string) *exec.Cmd {
				code := 0
				if tc.err != nil {
					code = 5
				}
				if tc.err == exit3 {
					code = 3
				}
				return exec.Command("sh", "-c", `printf '%s' "$1" >&2; printf '%s' '{"report":[{"lv":[]}]}'; exit "$2"`, "sh", tc.stderr, fmt.Sprint(code))
			}}
			_, _, _, actualErr := c.GetLV(context.Background(), "probe20261016", "nolv")
			err := classifyGetLVError("probe20261016", "nolv", tc.err, tc.stderr, nil)
			var absent *LVNotFoundError
			assert.Equal(t, tc.absent, errors.As(err, &absent))
			if tc.name != "deadline" {
				var actualAbsent *LVNotFoundError
				assert.Equal(t, tc.absent, errors.As(actualErr, &actualAbsent))
			}
			if tc.absent {
				assert.Equal(t, "probe20261016", absent.VGName)
				assert.Equal(t, "nolv", absent.LVName)
			} else {
				assert.Equal(t, tc.err, err)
			}
		})
	}
}

// lvsReport is what `lvs --reportformat json` prints on stdout for a Logical
// Volume it did not find: an empty report and, in the "log" section, the error
// with the message lvm prints on stderr without the JSON format, then the
// status entries of the object and of its group. stderr stays empty. The
// structure is the one LVM 2.03.42 printed for a removed volume; the message
// is the log_error of lvm's toollib.c for an absent volume.
func lvsReport(vg, lv, message string) string {
	return fmt.Sprintf(`  {
      "report": [
          {
              "lv": [
              ]
          }
      ]
      ,
      "log": [
          {"log_seq_num":"1", "log_type":"error", "log_context":"processing", "log_object_type":"lv", "log_object_name":%[2]q, "log_object_id":"", "log_object_group":%[1]q, "log_object_group_id":"Kdz3Kk-UwXl-U5zV-FmYF-jKyo-bTTK-gc0drP", "log_message":%[3]q, "log_errno":"-1", "log_ret_code":"0"},
          {"log_seq_num":"2", "log_type":"status", "log_context":"processing", "log_object_type":"lv", "log_object_name":%[2]q, "log_object_id":"", "log_object_group":%[1]q, "log_object_group_id":"Kdz3Kk-UwXl-U5zV-FmYF-jKyo-bTTK-gc0drP", "log_message":"failure", "log_errno":"-1", "log_ret_code":"5"},
          {"log_seq_num":"3", "log_type":"status", "log_context":"processing", "log_object_type":"vg", "log_object_name":%[1]q, "log_object_id":"Kdz3Kk-UwXl-U5zV-FmYF-jKyo-bTTK-gc0drP", "log_object_group":"", "log_object_group_id":"", "log_message":"failure", "log_errno":"-1", "log_ret_code":"5"}
      ]
  }
`, vg, lv, message)
}

// TestGetLVAbsenceInJSONReport covers GetLV, which asks lvs for a JSON report:
// with it lvm puts the error about an absent volume into the "log" section of
// the report on stdout and prints nothing on stderr. The volume is absent only
// when the report names exactly the volume asked for and lvm exited with 5.
func TestGetLVAbsenceInJSONReport(t *testing.T) {
	const vg, lv = "vg-rv", "pvc-ca23ae15-4560-4f20-b4a8-2a2f63ff1e43-0"
	absentMessage := fmt.Sprintf(`Failed to find logical volume "%s/%s"`, vg, lv)
	for _, tc := range []struct {
		name, stdout string
		code         int
		absent       bool
	}{
		{"missing LV", lvsReport(vg, lv, absentMessage), 5, true},
		{"different LV", lvsReport(vg, "other", fmt.Sprintf(`Failed to find logical volume "%s/other"`, vg)), 5, false},
		{"different VG", lvsReport("other", lv, fmt.Sprintf(`Failed to find logical volume "other/%s"`, lv)), 5, false},
		{"missing VG", lvsReport(vg, lv, fmt.Sprintf(`Volume group "%s" not found`, vg)), 5, false},
		{"embedded message", lvsReport(vg, lv, "prefix "+absentMessage), 5, false},
		{"one line of a longer message", lvsReport(vg, lv, "other error\n"+absentMessage), 5, false},
		{"warning only", strings.Replace(lvsReport(vg, lv, absentMessage), `"log_type":"error"`, `"log_type":"warn"`, 1), 5, false},
		{"invalid JSON with an advisory", "Consider pruning vg archives.\n" + lvsReport(vg, lv, absentMessage), 5, false},
		{"different exit", lvsReport(vg, lv, absentMessage), 3, false},
		{"no log", `{"report":[{"lv":[]}]}`, 5, false},
		{"not JSON", absentMessage, 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := commands{newCommand: func(_ string, _ ...string) *exec.Cmd {
				return exec.Command("sh", "-c", `printf '%s' "$1"; exit "$2"`, "sh", tc.stdout, fmt.Sprint(tc.code))
			}}
			_, _, stderr, err := c.GetLV(context.Background(), vg, lv)
			require.Error(t, err)
			require.Zero(t, stderr.Len(), "lvm with a JSON report prints nothing on stderr")
			var absent *LVNotFoundError
			require.Equal(t, tc.absent, errors.As(err, &absent), err.Error())
			if tc.absent {
				require.Equal(t, vg, absent.VGName)
				require.Equal(t, lv, absent.LVName)
			}
		})
	}
}

// A missing Volume Group is told apart from a missing volume, in either form
// lvm reports it, and only for the group that was asked about.
func TestGetLVMissingGroup(t *testing.T) {
	exit5 := exec.Command("sh", "-c", "exit 5").Run()
	require.Error(t, exit5)
	for _, tc := range []struct {
		name, stderr, report string
		missing              bool
	}{
		{"stderr", "  Volume group \"vg\" not found\n  Cannot process volume group vg", "", true},
		{"json report", "", `{"report":[],"log":[{"log_type":"error","log_message":"Volume group \"vg\" not found"}]}`, true},
		{"another group", "  Volume group \"other\" not found", "", false},
		{"missing volume", `  Failed to find logical volume "vg/lv"`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := classifyGetLVError("vg", "lv", exit5, tc.stderr, commandLog([]byte(tc.report)))
			var missing *VGNotFoundError
			require.Equal(t, tc.missing, errors.As(err, &missing), "%v", err)
			var absent *LVNotFoundError
			if tc.missing {
				require.False(t, errors.As(err, &absent), "a missing group is not a missing volume")
				require.Equal(t, "vg", missing.VGName)
			}
		})
	}
}

// lvmEnvProbe is a process standing in for lvm that prints LVM_DID_EXEC and
// lvmEnvMark from its environment.
func lvmEnvProbe(string, ...string) *exec.Cmd {
	return exec.Command("sh", "-c", `printf '%s|%s' "${LVM_DID_EXEC-unset}" "${`+lvmEnvMark+`-unset}"`)
}

// lvmEnvMark is a variable of the agent's environment that the lvm process
// must get as well.
const lvmEnvMark = "SDS_LVM_ENVIRONMENT_MARK"

// The lvm the agent ships re-executes the node's /usr/sbin/lvm unless it is
// started with LVM_DID_EXEC, and the rest of the agent's environment must reach
// it as before.
func TestLVMCommandAddsLVMDidExecToTheAgentsEnvironment(t *testing.T) {
	t.Setenv(lvmEnvMark, "kept")
	c := commands{newCommand: lvmEnvProbe}
	out, err := c.lvmCommand([]string{"lvs"}).Output()
	require.NoError(t, err)
	assert.Equal(t, "1|kept", string(out), "LVM_DID_EXEC|"+lvmEnvMark+" seen by the lvm process")
}

// lvmCmd and lvmCmdContext build the process that runs the agent's lvm through
// nsenter with the agent's environment and LVM_DID_EXEC; only the one built
// with a context is killed when the context ends.
func TestLVMCommandConstructorsAddLVMDidExec(t *testing.T) {
	t.Setenv(lvmEnvMark, "kept")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for name, tc := range map[string]struct {
		cmd    *exec.Cmd
		killed bool
	}{
		"lvmCmd":        {cmd: lvmCmd([]string{"vgs", "vg"})},
		"lvmCmdContext": {cmd: lvmCmdContext(ctx, []string{"vgs", "vg"}), killed: true},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, internal.NSENTERCmd, tc.cmd.Path)
			assert.Equal(t, append([]string{internal.NSENTERCmd}, lvmStaticExtendedArgs([]string{"vgs", "vg"})...), tc.cmd.Args)
			assert.Equal(t, append(os.Environ(), "LVM_DID_EXEC=1"), tc.cmd.Env)
			assert.Contains(t, tc.cmd.Env, lvmEnvMark+"=kept")
			assert.Equal(t, tc.killed, tc.cmd.Cancel != nil, "killed when the context ends")
		})
	}
}

// An environment the constructor of the process set is kept, and LVM_DID_EXEC
// is added to it.
func TestNewLVMCommandExtendsTheEnvironmentItIsGiven(t *testing.T) {
	cmd := newLVMCommand(func(name string, args ...string) *exec.Cmd {
		cmd := lvmEnvProbe(name, args...)
		cmd.Env = []string{lvmEnvMark + "=given"}
		return cmd
	}, []string{"lvs"})
	out, err := cmd.Output()
	require.NoError(t, err)
	assert.Equal(t, "1|given", string(out))
}

// TestLVMRunsOnlyThroughNewLVMCommand keeps every way of starting the agent's
// lvm in one place, newLVMCommand, which adds LVM_DID_EXEC: in the non-test
// sources of the agent internal.LVMCmd is read only by lvmStaticExtendedArgs,
// no other string literal ends in /lvm or names lvm.static, lvmStaticExtendedArgs
// is referenced only by newLVMCommand, and no other code assigns the Env of a
// process or spells it in an exec.Cmd literal. Nor does any call start the lvm
// of the node by its bare name or by the name of one of its commands: no string
// literal whose last path element is lvm, a name lvm starts with, or a name of
// an LVM command (pvs, vgcreate, lvextend: pv, vg or lv and a lowercase word)
// is the program of nsentrerExpendedArgs, exec.Command or exec.CommandContext.
//
// It guards against drift by inattention, not against intent. It does not see
// an lvm named in a text a shell runs (`sh -c "lvm vgs"`), a program that is not
// a string literal in the call itself — a constant, a variable, an element of a
// slice as udevadmTriggerExtendedArgs passes udevadm (args[0]) —, a path
// assembled at run time from pieces that do not name it, or an environment
// changed through a pointer to the field or by a function of another package;
// there is no such form starting lvm in this tree today.
// COMMAND_SOURCE_OVERLAY replaces files for a mutation check, as for
// TestLogicalVolumeCommandsUseDetachedExecutor.
func TestLVMRunsOnlyThroughNewLVMCommand(t *testing.T) {
	replacements := map[string]string{}
	if overlay := os.Getenv("COMMAND_SOURCE_OVERLAY"); overlay != "" {
		data, err := os.ReadFile(overlay)
		require.NoError(t, err)
		var mapping struct{ Replace map[string]string }
		require.NoError(t, json.Unmarshal(data, &mapping))
		replacements = mapping.Replace
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	require.NoError(t, err)
	root, err = filepath.EvalSymlinks(root)
	require.NoError(t, err)

	const internalPath = "github.com/deckhouse/sds-node-configurator/images/agent/internal"
	var lvmPathReaders, argvBuilders, envSetters, pathLiterals, nodeLVMStarts []string
	starts := 0
	files := 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		source := path
		if replacement, ok := replacements[path]; ok {
			source = replacement
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, source, nil, 0)
		if err != nil {
			return err
		}
		files++
		rel, _ := filepath.Rel(root, path)
		internalName, execName := "", ""
		for _, imp := range file.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			name := ""
			if imp.Name != nil {
				name = imp.Name.Name
			}
			switch {
			case p == internalPath && name == "":
				internalName = "internal"
			case p == internalPath:
				internalName = name
			case p == "os/exec" && name == "":
				execName = "exec"
			case p == "os/exec":
				execName = name
			}
		}
		inInternal := filepath.Dir(rel) == "internal"
		inUtils := filepath.Dir(rel) == filepath.Join("internal", "utils")
		visit := func(owner string, node ast.Node) {
			where := rel + ":" + owner
			ast.Inspect(node, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.CallExpr:
					if program := startedProgram(n, execName); program != nil {
						starts++
						if lit, ok := program.(*ast.BasicLit); ok && lit.Kind == token.STRING {
							value, _ := strconv.Unquote(lit.Value)
							if lvmProgramName.MatchString(filepath.Base(value)) {
								nodeLVMStarts = append(nodeLVMStarts, where+":"+value)
							}
						}
					}
					return true
				case *ast.SelectorExpr:
					if x, ok := n.X.(*ast.Ident); ok && internalName != "" && x.Name == internalName && n.Sel.Name == "LVMCmd" {
						lvmPathReaders = append(lvmPathReaders, where)
					}
					return true
				case *ast.Ident:
					if inInternal && n.Name == "LVMCmd" {
						lvmPathReaders = append(lvmPathReaders, where)
					}
					if inUtils && n.Name == "lvmStaticExtendedArgs" {
						argvBuilders = append(argvBuilders, where)
					}
				case *ast.AssignStmt:
					for _, lhs := range n.Lhs {
						if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "Env" {
							envSetters = append(envSetters, where)
						}
					}
				case *ast.CompositeLit:
					if typ, ok := n.Type.(*ast.SelectorExpr); !ok || typ.Sel.Name != "Cmd" {
						return true
					}
					for _, elt := range n.Elts {
						if kv, ok := elt.(*ast.KeyValueExpr); ok {
							if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Env" {
								envSetters = append(envSetters, where)
							}
						}
					}
				case *ast.BasicLit:
					if n.Kind == token.STRING {
						value, _ := strconv.Unquote(n.Value)
						if strings.Contains(value, "lvm.static") || strings.HasSuffix(value, "/lvm") {
							pathLiterals = append(pathLiterals, where)
						}
					}
				}
				return true
			})
		}
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Body != nil {
					visit(decl.Name.Name, decl.Body)
				}
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					owner := "declaration"
					if value, ok := spec.(*ast.ValueSpec); ok {
						names := make([]string, 0, len(value.Names))
						for _, name := range value.Names {
							names = append(names, name.Name)
						}
						owner = strings.Join(names, ",")
						if inInternal && owner == "LVMCmd" {
							// The declaration names the constant once more; its
							// value is the one path literal allowed.
							for _, v := range value.Values {
								visit(owner, v)
							}
							continue
						}
					}
					visit(owner, spec)
				}
			}
		}
		return nil
	})
	require.NoError(t, err)

	t.Logf("scanned %d source files of the agent; readers of the lvm path: %v; references to lvmStaticExtendedArgs: %v; environment setters: %v; lvm path literals: %v; programs started: %d, of them lvm of the node by name: %v",
		files, lvmPathReaders, argvBuilders, envSetters, pathLiterals, starts, nodeLVMStarts)
	require.Greater(t, files, 50, "the walk must reach the sources of the agent")
	require.Greater(t, starts, 20, "the walk must reach the calls that start a program")
	assert.Empty(t, nodeLVMStarts, "a call starts the lvm of the node by name, without LVM_DID_EXEC; run lvm through newLVMCommand")
	commandsGo := filepath.Join("internal", "utils", "commands.go")
	assert.Equal(t, []string{commandsGo + ":lvmStaticExtendedArgs"}, distinct(lvmPathReaders),
		"only lvmStaticExtendedArgs may read internal.LVMCmd")
	assert.Equal(t, []string{commandsGo + ":newLVMCommand"}, argvBuilders,
		"only newLVMCommand may build the argv of lvm, since it alone adds LVM_DID_EXEC=1")
	assert.Equal(t, []string{commandsGo + ":newLVMCommand"}, distinct(envSetters),
		"only newLVMCommand may set the environment of a process of the agent")
	assert.Equal(t, []string{filepath.Join("internal", "const.go") + ":LVMCmd"}, pathLiterals,
		"the path of the agent's lvm may be spelled only in internal.LVMCmd")
}

// lvmProgramName matches the last path element of a program that is the lvm of
// the node or one of its commands: lvm and the names it starts (lvmconfig,
// lvmdevices), and pv, vg or lv followed by a lowercase word (pvs, vgcreate,
// lvextend).
var lvmProgramName = regexp.MustCompile(`^(lvm[a-z.]*|(pv|vg|lv)[a-z]+)$`)

// startedProgram is the argument naming the program in a call of
// nsentrerExpendedArgs, exec.Command or exec.CommandContext, with execName the
// name the file imports os/exec under; nil for any other call.
func startedProgram(call *ast.CallExpr, execName string) ast.Expr {
	at := -1
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		if fun.Name == "nsentrerExpendedArgs" {
			at = 0
		}
	case *ast.SelectorExpr:
		if x, ok := fun.X.(*ast.Ident); ok && execName != "" && x.Name == execName {
			switch fun.Sel.Name {
			case "Command":
				at = 0
			case "CommandContext":
				at = 1
			}
		}
	}
	if at < 0 || len(call.Args) <= at {
		return nil
	}
	return call.Args[at]
}

// distinct returns the strings of list once each, sorted.
func distinct(list []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range list {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

// staticLVMVersionOutput is `lvm version` of the static lvm of LVM2 2.03.42;
// the configure line is shortened.
const staticLVMVersionOutput = `  LVM version:     2.03.42(2) (2025-07-07)
  Library version: 1.02.216 (2025-07-07)
  Driver version:  4.48.0
  Configuration:   ./configure --enable-static_link
`

func TestParseLVMVersion(t *testing.T) {
	for _, tc := range []struct {
		name, out, want, wantErr string
	}{
		{name: "static lvm", out: staticLVMVersionOutput, want: "2.03.42(2)"},
		{name: "distribution suffix", out: "  LVM version:     2.03.14(2)-RHEL8 (2021-10-20)\n  Library version: 1.02.181-RHEL8 (2021-10-20)\n", want: "2.03.14(2)-RHEL8"},
		{name: "no date", out: "LVM version: 2.03.16(2)", want: "2.03.16(2)"},
		{name: "the library line alone", out: "  Library version: 1.02.216 (2025-07-07)\n", wantErr: `no "LVM version:" line in the output of lvm version`},
		{name: "empty version", out: "  LVM version:   \n", wantErr: `no version on the "LVM version:" line of lvm version`},
		{name: "empty output", out: "", wantErr: `no "LVM version:" line`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseLVMVersion([]byte(tc.out))
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// LVMVersion reads the version from the very command every other lvm command of
// the agent is: nsenter with the argv of lvmStaticExtendedArgs and with
// LVM_DID_EXEC. The stand-in prints the version only when it gets the variable.
func TestLVMVersionRunsTheCommandOfEveryLVMCommand(t *testing.T) {
	var name string
	var args []string
	c := commands{newCommand: func(n string, a ...string) *exec.Cmd {
		name, args = n, a
		return exec.Command("sh", "-c", `[ "${LVM_DID_EXEC-}" = 1 ] || { echo "no LVM_DID_EXEC" >&2; exit 3; }; printf '%s' "$1"`, "sh", staticLVMVersionOutput)
	}}
	version, command, err := c.LVMVersion(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "2.03.42(2)", version)
	assert.Equal(t, internal.NSENTERCmd, name)
	assert.Equal(t, lvmStaticExtendedArgs([]string{"version"}), args)
	assert.Contains(t, command, "version")
}

func TestLVMVersionReportsAFailedCommand(t *testing.T) {
	c := commands{newCommand: func(string, ...string) *exec.Cmd {
		return exec.Command("sh", "-c", `echo "lvm is gone" >&2; exit 5`)
	}}
	_, _, err := c.LVMVersion(context.Background())
	require.ErrorContains(t, err, "lvm is gone")
}

type fakeLVMVersions struct {
	calls    int
	failures int
}

func (f *fakeLVMVersions) LVMVersion(context.Context) (string, string, error) {
	f.calls++
	if f.calls <= f.failures {
		return "", "lvm version", errors.New("not yet")
	}
	return "2.03.42(2)", "lvm version", nil
}

func TestPublishLVMVersionRetriesUntilARead(t *testing.T) {
	versions := &fakeLVMVersions{failures: 2}
	var published []string
	PublishLVMVersion(context.Background(), logger.NewNop(), versions, func(v string) { published = append(published, v) }, time.Millisecond)
	assert.Equal(t, 3, versions.calls)
	assert.Equal(t, []string{"2.03.42(2)"}, published)
}

func TestPublishLVMVersionStopsWithItsContext(t *testing.T) {
	versions := &fakeLVMVersions{failures: 1 << 30}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		PublishLVMVersion(ctx, logger.NewNop(), versions, func(string) { t.Error("nothing to publish") }, time.Hour)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("PublishLVMVersion did not return after its context ended")
	}
}

// lvsSegmentReport is the shape lvs prints when a segment field — thin_id,
// chunk_size — is among the requested ones: a row per segment, the logical
// volume fields repeated in each. After the metadata of a thin pool grew,
// [lvol0_pmspare] and [pool_tmeta] came out in two rows each; a linear volume
// extended past a neighbour does the same. The second VG named "dup" is a
// different Volume Group that shares the name, told apart by its UUID.
const lvsSegmentReport = `{
  "report": [
    {
      "lv": [
        {"lv_name":"[lvol0_pmspare]", "vg_name":"vg", "lv_attr":"ewi-------", "lv_size":"16777216", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"", "chunk_size":"0"},
        {"lv_name":"[lvol0_pmspare]", "vg_name":"vg", "lv_attr":"ewi-------", "lv_size":"16777216", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"", "chunk_size":"0"},
        {"lv_name":"pool", "vg_name":"vg", "lv_attr":"twi-aotz--", "lv_size":"1073741824", "pool_lv":"", "origin":"", "data_percent":"1.00", "metadata_percent":"2.00", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"", "metadata_lv":"[pool_tmeta]", "lv_dm_path":"/dev/mapper/vg-pool", "chunk_size":"65536"},
        {"lv_name":"[pool_tmeta]", "vg_name":"vg", "lv_attr":"ewi-ao----", "lv_size":"16777216", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"/dev/mapper/vg-pool_tmeta", "chunk_size":"0"},
        {"lv_name":"[pool_tmeta]", "vg_name":"vg", "lv_attr":"ewi-ao----", "lv_size":"16777216", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"/dev/mapper/vg-pool_tmeta", "chunk_size":"0"},
        {"lv_name":"thin", "vg_name":"vg", "lv_attr":"Vwi-a-tz--", "lv_size":"536870912", "pool_lv":"pool", "origin":"", "data_percent":"3.00", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"1", "metadata_lv":"", "lv_dm_path":"/dev/mapper/vg-thin", "chunk_size":"0"},
        {"lv_name":"thick", "vg_name":"vg", "lv_attr":"-wi-a-----", "lv_size":"2147483648", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"/dev/mapper/vg-thick", "chunk_size":"0"},
        {"lv_name":"thick", "vg_name":"vg", "lv_attr":"-wi-a-----", "lv_size":"2147483648", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"vg-uuid", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"/dev/mapper/vg-thick", "chunk_size":"0"},
        {"lv_name":"thick", "vg_name":"dup", "lv_attr":"-wi-a-----", "lv_size":"1048576", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"dup-uuid-1", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"/dev/mapper/dup-thick", "chunk_size":"0"},
        {"lv_name":"thick", "vg_name":"dup", "lv_attr":"-wi-a-----", "lv_size":"1048576", "pool_lv":"", "origin":"", "data_percent":"", "metadata_percent":"", "move_pv":"", "mirror_log":"", "copy_percent":"", "convert_lv":"", "vg_uuid":"dup-uuid-2", "lv_tags":"", "thin_id":"", "metadata_lv":"", "lv_dm_path":"/dev/mapper/dup-thick", "chunk_size":"0"}
      ]
    }
  ]
}`

// A logical volume of several segments is one logical volume to every reader
// of lvs: the listing keeps one row of it, and a targeted read finds it rather
// than reporting it as volumes of several Volume Groups sharing a name. Two
// Volume Groups that share a name stay two.
func TestLVsReportOneRowPerVolume(t *testing.T) {
	lvs, err := unmarshalLVs([]byte(lvsSegmentReport))
	require.NoError(t, err)
	var rows []string
	for _, lv := range lvs {
		rows = append(rows, lv.VGUuid+"/"+lv.LVName)
	}
	require.Equal(t, []string{
		"vg-uuid/[lvol0_pmspare]", "vg-uuid/pool", "vg-uuid/[pool_tmeta]", "vg-uuid/thin", "vg-uuid/thick",
		"dup-uuid-1/thick", "dup-uuid-2/thick",
	}, rows, "one row per logical volume, in the order lvs printed them")

	var own []string
	for _, lv := range lvs {
		if lv.VGName == "vg" {
			own = append(own, lv.LVName)
		}
	}
	thick, err := theOnlyLV(filterVG(lvs, "vg", "thick"), "/dev/vg/thick", "vg")
	require.NoError(t, err, "a volume of two segments read as volumes of two Volume Groups")
	require.Equal(t, int64(2<<30), thick.LVSize.Value(), "the size of a volume is its own, not a sum of its rows")
	_, err = theOnlyLV(filterVG(lvs, "dup", "thick"), "/dev/dup/thick", "dup")
	require.ErrorContains(t, err, "matches 2 LVs", "Volume Groups sharing a name must stay apart")
	t.Logf("%d rows of lvs became %d volumes; volumes of vg: %s", strings.Count(lvsSegmentReport, `"lv_name"`), len(lvs), strings.Join(own, ", "))
}

func filterVG(lvs []internal.LVData, vg, lv string) []internal.LVData {
	var out []internal.LVData
	for _, l := range lvs {
		if l.VGName == vg && l.LVName == lv {
			out = append(out, l)
		}
	}
	return out
}

func TestThinPoolMetadataCommandSectorAlignment(t *testing.T) {
	// These byte targets can result from fractional allocation limits. Exercise
	// the real command builder and detached executor with a harmless process;
	// this checks the CLI boundary, not LVM's later extent allocation.
	for _, tc := range []struct {
		name     string
		required uint64
		want     uint64
	}{
		{name: "fractional_create_target", required: 52685702, want: 52685824},
		{name: "fractional_extend_target", required: 421485609, want: 421486080},
		{name: "one_byte", required: 1, want: 512},
		{name: "below_sector", required: 511, want: 512},
		{name: "one_sector", required: 512, want: 512},
		{name: "above_sector", required: 513, want: 1024},
		{name: "aligned_metadata", required: 536870912, want: 536870912},
		{name: "below_metadata_cap", required: 16978542591, want: 16978542592},
		{name: "metadata_cap", required: 16978542592, want: 16978542592},
		{name: "largest_aligned_uint64", required: math.MaxUint64 - 511, want: 18446744073709551104},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
			var actual []string
			calls := 0
			c.newCommand = func(_ string, args ...string) *exec.Cmd {
				calls++
				actual = args
				return exec.Command("sh", "-c", "exit 0")
			}
			_, err := c.ExtendThinPoolMetadata(context.Background(), "vg", "pool", tc.required)
			want := []string{"lvextend", "--poolmetadatasize", strconv.FormatUint(tc.want, 10) + "b", "/dev/vg/pool"}
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			detail := fmt.Sprintf("required=%d argv=%q", tc.required, actual)
			t.Cleanup(func() {
				if t.Failed() {
					t.Log(detail)
				}
			})
			index := slices.Index(actual, "--poolmetadatasize")
			require.GreaterOrEqual(t, index, 0)
			require.Less(t, index+1, len(actual))
			raw := actual[index+1]
			require.True(t, strings.HasSuffix(raw, "b"), "metadata argument %q must use bytes", raw)
			bytes, parseErr := strconv.ParseUint(strings.TrimSuffix(raw, "b"), 10, 64)
			require.NoError(t, parseErr)
			require.Zero(t, bytes%512, "metadata argument %q is not sector aligned", raw)
			require.GreaterOrEqual(t, bytes, tc.required, "metadata must cover the required target")
			require.Equal(t, tc.want, bytes, "metadata must use the next sector without excess rounding")
			require.Equal(t, lvmStaticExtendedArgs(want), actual, "other command arguments must stay unchanged")
		})
	}
}

func TestThinPoolMetadataSizeOverflowDoesNotExecute(t *testing.T) {
	for _, size := range []uint64{math.MaxUint64 - 510, math.MaxUint64} {
		t.Run(strconv.FormatUint(size, 10), func(t *testing.T) {
			c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
			calls := 0
			c.newCommand = func(_ string, _ ...string) *exec.Cmd {
				calls++
				return exec.Command("sh", "-c", "exit 0")
			}
			command, err := c.ExtendThinPoolMetadata(context.Background(), "vg", "pool", size)
			require.ErrorContains(t, err, "overflows when aligned to 512 bytes")
			require.Empty(t, command)
			require.Zero(t, calls, "an unrepresentable rounded target must not start a command")
		})
	}
}

// The extension leaves the validation of zero metadata to LVM. Metadata sizes
// are unsigned, so negative values are not part of this API.
func TestThinPoolMetadataZeroKeepsExistingCommandValidation(t *testing.T) {
	c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
	var actual []string
	c.newCommand = func(_ string, args ...string) *exec.Cmd {
		actual = args
		return exec.Command("sh", "-c", "exit 0")
	}
	_, err := c.ExtendThinPoolMetadata(context.Background(), "vg", "pool", 0)
	require.NoError(t, err)
	require.Equal(t, lvmStaticExtendedArgs([]string{"lvextend", "--poolmetadatasize", "0b", "/dev/vg/pool"}), actual)
}

func TestThinPoolMetadataAlignedCommandsPreserveExecutorErrors(t *testing.T) {
	c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
	var actual []string
	c.newCommand = func(_ string, args ...string) *exec.Cmd {
		actual = args
		return exec.Command("sh", "-c", "echo 'metadata command failed' >&2; exit 3")
	}
	command, err := c.ExtendThinPoolMetadata(context.Background(), "vg", "pool", 421485609)
	require.ErrorContains(t, err, "metadata command failed")
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, 3, exitErr.ExitCode())
	require.NotEmpty(t, command)
	require.Contains(t, actual, "421486080b")
}

func TestThinPoolMetadataAndGrowthCommandsRejectSpareSpaceWarning(t *testing.T) {
	for _, name := range []string{"metadata", "absolute", "full"} {
		t.Run(name, func(t *testing.T) {
			c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
			var actual []string
			c.newCommand = func(_ string, args ...string) *exec.Cmd {
				actual = args
				return exec.Command("sh", "-c", "echo 'Insufficient free space' >&2; exit 0")
			}
			var err error
			if name == "metadata" {
				_, err = c.ExtendThinPoolMetadata(context.Background(), "vg", "pool", 512<<20)
			} else {
				_, err = c.GrowThinPool(context.Background(), "vg", "pool", 1<<40, name == "full")
			}
			require.ErrorContains(t, err, "Insufficient free space")
			require.NotContains(t, actual, "--addtag")
			require.NotContains(t, actual, "-c")
			if name == "metadata" {
				require.Contains(t, actual, "--poolmetadatasize")
				require.Contains(t, actual, "536870912b")
			} else {
				require.NotContains(t, actual, "--poolmetadatasize")
			}
			if name == "full" {
				require.Contains(t, actual, "100%VG")
			}
		})
	}
}

// A refusal for lack of room in the Volume Group is told apart from every
// other refusal, and only by the lines LVM prints for it. lvcreate -l 100%FREE
// of a thin pool refuses with lines of its own, by the source of lvm2 2.03.42
// (tools/lvcreate.c) and not measured on LVM itself: with no more free
// extents than twice the metadata it sizes for them, and with none; it prints
// them for a size given as a share of the free space alone, so they are
// checked on that command.
func TestThinPoolCommandsMarkOnlyNoSpaceRefusals(t *testing.T) {
	cases := []struct {
		name, stderr string
		exit         int
		short        bool
		// only is the one operation of the case, when it has one.
		only string
	}{
		{"lvextend_refused", "  Insufficient free space: 2560 extents needed, but only 1279 available", 5, true, ""},
		{"allocator_refused", "  Insufficient suitable allocatable extents for logical volume pool_tmeta: 32 more required", 5, true, ""},
		{"contiguous_refused", "  Insufficient suitable contiguous allocatable extents for logical volume lvol0: 4 more required", 5, true, ""},
		{"lvcreate_refused", "  Volume group \"vg\" has insufficient free space (10 extents): 2560 required.", 5, true, ""},
		{"thin_pool_without_room_for_its_metadata", "  Not enough space for thin pool creation.", 5, true, "full_group"},
		{"no_free_extents", "  Calculated size of logical volume is 0 extents. Needs to be larger.", 5, true, "full_group"},
		{"spare_warning", "  WARNING: Insufficient free space for pool metadata spare.", 0, true, ""},
		{"other_refusal", "  Logical volume vg/pool is used by another device.", 5, false, ""},
		{"name_holds_the_words", "  Failed to find logical volume \"vg/Insufficient free space\"", 5, false, ""},
	}
	for _, tc := range cases {
		for _, operation := range []string{"create", "full_group", "metadata", "data"} {
			if tc.only != "" && operation != tc.only {
				continue
			}
			t.Run(tc.name+"/"+operation, func(t *testing.T) {
				if tc.exit == 0 && (operation == "create" || operation == "full_group") {
					t.Skip("lvcreate treats a warning on success as success")
				}
				c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
				c.newCommand = func(_ string, _ ...string) *exec.Cmd {
					return exec.Command("sh", "-c", fmt.Sprintf("printf '%%s\\n' %q >&2; exit %d", tc.stderr, tc.exit))
				}
				var err error
				switch operation {
				case "create":
					_, err = c.CreateThinPool(context.Background(), "pool", "vg", "group", 1<<30)
				case "full_group":
					_, err = c.CreateThinPoolFullVGSpace(context.Background(), "pool", "vg", "group")
				case "metadata":
					_, err = c.ExtendThinPoolMetadata(context.Background(), "vg", "pool", 8<<20)
				case "data":
					_, err = c.GrowThinPool(context.Background(), "vg", "pool", 2<<30, false)
				}
				require.Error(t, err)
				require.Equal(t, tc.short, errors.Is(err, ErrInsufficientSpace), "%v", err)
			})
		}
	}
}

// The agent hands every LVM command the format of the lines LVM logs, so that
// what it reads from stderr does not depend on how lvm.conf of the node sets
// these settings: log/prefix is put in front of every error and warning line,
// and the matchers of the agent expect lvm's default there, two spaces.
// log/command_names would put the name of the command before it; by the
// source of lvm2 2.03.42, --config already resets it in the command itself,
// and it is set here for the processes lvm starts, which read it again. The values are lvm's defaults,
// so a node that keeps them logs as before. Here the value of --config of
// lvcreate, lvextend and lvs holds the three settings exactly, once each and
// no other setting of the log section, and a line with the prefix taken from
// that very value is still told apart: a refusal for want of room by
// lvmNoSpace, a resize that changed nothing by reNoSizeChange and the warning
// of a duplicate Volume Group name by reDuplicateVGName.
func TestLVMCommandsFixTheLogFormatTheAgentReads(t *testing.T) {
	want := map[string][]string{
		"log/prefix":        {`"  "`},
		"log/command_names": {"0"},
		"log/indent":        {"0"},
	}
	for _, tc := range []struct {
		subcommand string
		run        func(c *commands)
	}{
		{"lvcreate", func(c *commands) { _, _ = c.CreateThinPool(context.Background(), "pool", "vg", "group", 1<<30) }},
		{"lvextend", func(c *commands) { _, _ = c.GrowThinPool(context.Background(), "vg", "pool", 2<<30, false) }},
		{"lvs", func(c *commands) { _, _, _, _ = c.GetVGLogicalVolumes(context.Background(), "vg") }},
	} {
		t.Run(tc.subcommand, func(t *testing.T) {
			c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
			var actual []string
			c.newCommand = func(_ string, args ...string) *exec.Cmd {
				actual = args
				return exec.Command("true")
			}
			tc.run(c)
			at := slices.Index(actual, "--config")
			require.Positive(t, at, "no --config in %v", actual)
			require.Less(t, at+1, len(actual))
			require.Equal(t, tc.subcommand, actual[at-1])
			log := map[string][]string{}
			for _, setting := range lvmConfigSettings(actual[at+1]) {
				key, value, _ := strings.Cut(setting, "=")
				if strings.HasPrefix(key, "log/") {
					log[key] = append(log[key], value)
				}
			}
			require.Equal(t, want, log, "the log settings of --config %q", actual[at+1])

			prefix, err := strconv.Unquote(log["log/prefix"][0])
			require.NoError(t, err)
			assert.True(t, lvmNoSpace.MatchString(prefix+"Insufficient free space: 2560 extents needed, but only 1279 available"))
			assert.True(t, reNoSizeChange.MatchString(prefix+"New size (256 extents) matches existing size (256 extents)."))
			assert.True(t, reDuplicateVGName.MatchString(prefix+"WARNING: VG name vg is used by VGs AAAA and BBBB."))
		})
	}
}

// lvmConfigSettings splits a value of --config into its settings, key=value,
// as lvm reads it: whitespace ends a setting only outside a quoted string and
// outside a bracketed list, and \" does not end a quoted string.
func lvmConfigSettings(config string) []string {
	var settings []string
	var current strings.Builder
	quoted, escaped, depth := false, false, 0
	for _, r := range config {
		switch {
		case escaped:
			escaped = false
		case quoted && r == '\\':
			escaped = true
		case r == '"':
			quoted = !quoted
		case !quoted && r == '[':
			depth++
		case !quoted && r == ']':
			depth--
		case !quoted && depth == 0 && (r == ' ' || r == '\t' || r == '\n'):
			if current.Len() > 0 {
				settings = append(settings, current.String())
				current.Reset()
			}
			continue
		}
		current.WriteRune(r)
	}
	if current.Len() > 0 {
		settings = append(settings, current.String())
	}
	return settings
}

func TestLVMConfigSettingsKeepsQuotedAndListedWhitespace(t *testing.T) {
	assert.Equal(t,
		[]string{`devices/global_filter=[ "r|^/dev/a b|", "a|.*|" ]`, `log/prefix="  "`, `x="a\" b"`, "log/indent=0"},
		lvmConfigSettings(`devices/global_filter=[ "r|^/dev/a b|", "a|.*|" ]  log/prefix="  " x="a\" b" log/indent=0`))
}

func TestRemoveEmptyThinPoolKeepsTheAtomicSelection(t *testing.T) {
	for _, output := range []string{"", `Logical volume "pool" successfully removed`} {
		t.Run(output, func(t *testing.T) {
			c := NewCommandsWithExecution(logger.NewNop(), nil, time.Second).(*commands)
			c.newCommand = func(_ string, args ...string) *exec.Cmd {
				require.Contains(t, args, "lv_name=pool && thin_count=0")
				require.Contains(t, args, "-S")
				return exec.Command("printf", "%s", output)
			}
			removed, _, err := c.RemoveEmptyThinPool(context.Background(), "vg", "pool")
			require.NoError(t, err)
			require.Equal(t, output != "", removed)
		})
	}
}

func TestRemoveEmptyThinPoolCancellationKeepsTheOperationKey(t *testing.T) {
	dir := t.TempDir()
	started, release := filepath.Join(dir, "started"), filepath.Join(dir, "release")
	finish := func() { require.NoError(t, os.WriteFile(release, nil, 0600)) }
	t.Cleanup(finish)
	c := NewCommandsWithExecution(logger.NewNop(), nil, 5*time.Second).(*commands)
	c.newCommand = func(_ string, _ ...string) *exec.Cmd {
		return exec.Command("sh", "-c", "touch '"+started+"'; "+runUntilExists(release))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, _, err := c.RemoveEmptyThinPool(ctx, "cancel-vg", "pool"); result <- err }()
	require.Eventually(t, func() bool { _, err := os.Stat(started); return err == nil }, 5*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled caller did not return")
	}
	const key = "lvremove:cancel-vg/pool"
	require.Contains(t, OutstandingCommands(), key, "cancellation must leave the process running")
	_, _, err := c.RemoveEmptyThinPool(context.Background(), "cancel-vg", "pool")
	require.ErrorIs(t, err, ErrCommandStillRunning, "a retry cannot start another remove")
	finish()
	require.Eventually(t, func() bool { _, running := OutstandingCommands()[key]; return !running }, 5*time.Second, 5*time.Millisecond)
}
