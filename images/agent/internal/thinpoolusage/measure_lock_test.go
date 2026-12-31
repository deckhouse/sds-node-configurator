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

package thinpoolusage

import (
	"context"
	_ "embed"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// starvationHold is how long each held stage of a pass lasts after the
// measurement of a pool is seen waiting for the lock: past the 1 ms after
// which sync.Mutex hands itself to a goroutine that waits for it, rather than
// to the one that takes it again at once. A pass that let go of the lock and
// took it again between two held stages would then lose it to the
// measurement, and the next held stage would see that.
const starvationHold = 5 * time.Millisecond

// heldProvider is the provider of a fixture that counts the reads made of it
// and, once holdNext is called, holds the next read until the test releases
// it.
type heldProvider struct {
	Provider
	mu      sync.Mutex
	calls   int
	hold    chan struct{}
	entered chan struct{}
}

func countReads(x *fixture) *heldProvider {
	held := &heldProvider{Provider: x.s.Provider, entered: make(chan struct{}, 1)}
	x.s.Provider = held
	return held
}

func (m *heldProvider) holdNext() (release func()) {
	gate := make(chan struct{})
	m.mu.Lock()
	m.hold = gate
	m.mu.Unlock()
	var once sync.Once
	return func() { once.Do(func() { close(gate) }) }
}

func (m *heldProvider) enter() {
	m.mu.Lock()
	m.calls++
	hold := m.hold
	m.hold = nil
	m.mu.Unlock()
	if hold != nil {
		m.entered <- struct{}{}
		<-hold
	}
}
func (m *heldProvider) ReadPools(ctx context.Context, id uint64) Reading {
	m.enter()
	return m.Provider.ReadPools(ctx, id)
}
func (m *heldProvider) ReadPool(ctx context.Context, id uint64, key PoolKey) (map[PoolKey]Pool, error) {
	m.enter()
	return m.Provider.ReadPool(ctx, id, key)
}
func (m *heldProvider) count() int { m.mu.Lock(); defer m.mu.Unlock(); return m.calls }

// waitsForLockIn reports whether a goroutine waits for a sync.Mutex that
// the function frame locks itself, not one locked by a function it calls.
func waitsForLockIn(frame string) bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	for _, g := range strings.Split(string(buf), "\n\n") {
		lines := strings.Split(g, "\n")
		if !strings.Contains(lines[0], "[sync.Mutex.Lock") {
			continue
		}
		var calls []string // the function lines, innermost first
		for _, line := range lines[1:] {
			if !strings.HasPrefix(line, "\t") {
				calls = append(calls, line)
			}
		}
		for i := 0; i+1 < len(calls); i++ {
			if strings.HasPrefix(calls[i], "sync.(*Mutex).Lock(") {
				if strings.HasPrefix(calls[i+1], frame+"(") {
					return true
				}
				break
			}
		}
	}
	return false
}

func receive(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s did not happen", what)
	}
}

// A pass holds the lock of the sampler from its first read to the return of
// its last publisher, a readiness-neutral one, and records itself complete
// only after that: while the read of the pass or any of its publishers is
// held, a measurement of a pool reads nothing, does not return and waits for
// the lock in MeasurePool, and Completed does not hold the pass; once the last
// publisher returns, the measurement reads and returns, and the pass is
// complete. Each stage is held past the starvation threshold of sync.Mutex
// with two publishers before the last, so a pass that lets go of the lock
// between its publishers twice hands it to the measurement. A single release
// and retake within a pass is not seen here: the measurement has waited past
// the threshold by then, and the next release is the end of the pass; the
// text of Measure is checked for it instead
// (TestMeasureTakesItsLockOnce).
func TestMeasureHoldsItsLockFromTheReadToTheLastPublisher(t *testing.T) {
	x := newFixture(t)
	held := countReads(x)
	if err := measure(t, x); err != nil {
		t.Fatal(err)
	}
	perPass := held.count()
	pass := x.s.Store.Completed().ID + 1
	release := held.holdNext()
	t.Cleanup(release)
	type stage struct{ entered, release chan struct{} }
	stages := make([]stage, 3)
	publisher := func(i int) publisherFunc {
		stages[i] = stage{make(chan struct{}, 1), make(chan struct{})}
		return func(context.Context, Pass) error {
			stages[i].entered <- struct{}{}
			<-stages[i].release
			return nil
		}
	}
	x.s.Publishers = []Publisher{publisher(0), publisher(1), neutralPublisher{publisher(2)}}
	t.Cleanup(func() {
		for _, s := range stages {
			select {
			case <-s.release:
			default:
				close(s.release)
			}
		}
	})

	ctx := context.Background()
	passed := make(chan error, 1)
	go func() { passed <- x.s.Measure(ctx) }()
	receive(t, held.entered, "the first read of the pass")
	reads := perPass + 1
	measured := make(chan error, 1)
	go func() {
		_, err := x.s.MeasurePool(ctx, PoolKey{VG: "vg", Pool: "healthy"})
		measured <- err
	}()
	frame := runtime.FuncForPC(reflect.ValueOf((*Sampler).MeasurePool).Pointer()).Name()
	untouched := func(stage string) {
		t.Helper()
		select {
		case err := <-measured:
			t.Fatalf("the measurement of a pool returned (%v) while %s", err, stage)
		default:
		}
		if n := held.count(); n != reads {
			t.Fatalf("the measurement of a pool read %d times while %s", n-reads, stage)
		}
	}
	waiting := func(stage string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for !waitsForLockIn(frame) {
			untouched(stage)
			if time.Now().After(deadline) {
				t.Fatalf("the measurement of a pool is not seen waiting for a lock in %s while %s", frame, stage)
			}
			time.Sleep(100 * time.Microsecond)
		}
		time.Sleep(starvationHold)
		untouched(stage)
		if completed := x.s.Store.Completed().ID; completed == pass {
			t.Fatalf("pass %d recorded complete while %s", pass, stage)
		}
	}

	waiting("the read of the pass is held")
	release()
	reads = 2 * perPass
	for i, s := range stages {
		name := fmt.Sprintf("publisher %d of 3 is held", i+1)
		receive(t, s.entered, fmt.Sprintf("the call of publisher %d", i+1))
		if latest := x.s.Store.Latest().ID; latest != pass {
			t.Fatalf("the latest pass is %d while publisher %d of pass %d is called", latest, i+1, pass)
		}
		waiting(name)
		close(s.release)
	}
	select {
	case err := <-measured:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the measurement of a pool did not return after the pass")
	}
	if held.count() == reads {
		t.Fatal("the measurement of a pool read nothing after the pass")
	}
	if err := <-passed; err != nil {
		t.Fatal(err)
	}
	if completed := x.s.Store.Completed().ID; completed != pass {
		t.Fatalf("pass %d not recorded complete after its publishers (completed %d)", pass, completed)
	}
	t.Logf("held the read and 3 publishers past %s each; the measurement waited in %s through all 4 stages", starvationHold, frame)
}

//go:embed sampler.go
var samplerSource string

// Measure takes the lock of the sampler once and lets go of it only by a
// deferred call or by one call after the loop over the publishers: a release
// and retake anywhere in between would let a measurement of a pool in during
// the pass. TestMeasureHoldsItsLockFromTheReadToTheLastPublisher sees a
// release between the publishers only when it comes twice; this check sees
// it in the text. The lock is named in Measure only as the receiver of those
// calls: any other mention of it, such as a local reference (l := &s.mu), a
// method value (s.mu.Unlock without a call) or an argument, could release it
// out of sight of the count. It reads only the body of Measure: a release in
// a function Measure calls, handed the sampler rather than its lock, is not
// seen.
func TestMeasureTakesItsLockOnce(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "sampler.go", samplerSource, 0)
	if err != nil {
		t.Fatal(err)
	}
	var measure *ast.FuncDecl
	for _, decl := range f.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == "Measure" && fn.Recv != nil {
			measure = fn
		}
	}
	if measure == nil {
		t.Fatal("no method Measure in sampler.go")
	}
	locks, unlocks, deferred := 0, 0, 0
	loopEnd := token.NoPos
	var after []token.Pos
	for _, stmt := range measure.Body.List {
		if loop, ok := stmt.(*ast.RangeStmt); ok && strings.HasSuffix(exprText(loop.X), ".Publishers") {
			loopEnd = loop.End()
		}
	}
	if loopEnd == token.NoPos {
		t.Fatal("Measure has no loop over its publishers")
	}
	topLevel := map[ast.Node]bool{}
	for _, stmt := range measure.Body.List {
		topLevel[stmt] = true
	}
	// Every mention of the lock in Measure, and those that are the receiver
	// of a call counted below.
	mentions := map[*ast.SelectorExpr]bool{}
	ast.Inspect(measure.Body, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "mu" {
			mentions[sel] = false
		}
		return true
	})
	counted := func(call *ast.CallExpr) {
		mentions[call.Fun.(*ast.SelectorExpr).X.(*ast.SelectorExpr)] = true
	}
	ast.Inspect(measure.Body, func(n ast.Node) bool {
		if d, ok := n.(*ast.DeferStmt); ok {
			if isMuCall(d.Call, "Unlock") {
				deferred++
				counted(d.Call)
			}
			if isMuCall(d.Call, "Lock") {
				locks++
				counted(d.Call)
			}
			return false
		}
		if s, ok := n.(*ast.ExprStmt); ok {
			call, _ := s.X.(*ast.CallExpr)
			switch {
			case isMuCall(call, "Lock"):
				locks++
				counted(call)
				return false
			case isMuCall(call, "Unlock"):
				unlocks++
				counted(call)
				if topLevel[s] && s.Pos() > loopEnd {
					after = append(after, s.Pos())
				}
				return false
			}
		}
		if call, ok := n.(*ast.CallExpr); ok && (isMuCall(call, "Lock") || isMuCall(call, "Unlock")) {
			t.Errorf("Measure uses the lock of the sampler in an expression: %s", exprText(call))
		}
		return true
	})
	if locks != 1 {
		t.Errorf("Measure takes the lock of the sampler %d times, want once: each retake follows a release in the middle of the pass", locks)
	}
	if unlocks > 1 || unlocks != len(after) {
		t.Errorf("Measure lets go of the lock of the sampler %d times outside defer, %d of them after the loop over the publishers: want at most one, after that loop", unlocks, len(after))
	}
	if deferred+unlocks != 1 {
		t.Errorf("Measure lets go of the lock of the sampler %d times (%d deferred), want once", deferred+unlocks, deferred)
	}
	for sel, ok := range mentions {
		if !ok {
			t.Errorf("%s: Measure names the lock of the sampler other than as the receiver of a Lock or Unlock statement: %s", fset.Position(sel.Pos()), exprText(sel))
		}
	}
	t.Logf("Measure: %d lock, %d deferred unlock, %d unlock after the publishers; the lock named %d times", locks, deferred, len(after), len(mentions))
}

// isMuCall reports a call of the method name on the field mu of the receiver.
func isMuCall(call *ast.CallExpr, name string) bool {
	if call == nil {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	mu, ok := sel.X.(*ast.SelectorExpr)
	return ok && mu.Sel.Name == "mu"
}

func exprText(e ast.Expr) string {
	switch e := e.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return exprText(e.X) + "." + e.Sel.Name
	case *ast.CallExpr:
		return exprText(e.Fun) + "()"
	}
	return fmt.Sprintf("%T", e)
}
