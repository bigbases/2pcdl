package lock

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMutualExclusion drives many goroutines over overlapping document
// sets and asserts no two transactions ever hold an overlapping set
// simultaneously.
func TestMutualExclusion(t *testing.T) {
	m := New()
	docs := []string{"a", "b", "c", "d"}
	var held sync.Map // doc -> txnID
	var violations atomic.Int32

	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("t%d", i)
			set := []string{docs[i%4], docs[(i+1)%4]} // overlapping pairs
			for iter := 0; iter < 50; iter++ {
				if err := m.Acquire(context.Background(), id, set); err != nil {
					t.Error(err)
					return
				}
				for _, d := range set {
					if prev, loaded := held.LoadOrStore(d, id); loaded && prev != id {
						violations.Add(1)
					}
				}
				time.Sleep(time.Microsecond)
				for _, d := range set {
					held.CompareAndDelete(d, id)
				}
				m.Release(id, set)
			}
		}(i)
	}
	wg.Wait()
	if v := violations.Load(); v != 0 {
		t.Fatalf("mutual exclusion violated %d times", v)
	}
}

// TestDeadlockFreedom acquires crossing sets in opposite orders; with
// all-or-nothing acquisition this must terminate (Proposition 1).
func TestDeadlockFreedom(t *testing.T) {
	m := New()
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				id := fmt.Sprintf("t%d", i)
				set := []string{"x", "y"}
				if i%2 == 1 {
					set = []string{"y", "x"} // reversed order
				}
				for iter := 0; iter < 100; iter++ {
					_ = m.Acquire(context.Background(), id, set)
					m.Release(id, set)
				}
			}(i)
		}
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock: crossing acquisition orders did not terminate")
	}
}

// TestReleaseOwnership: a foreign or duplicate release must not clear a
// lock held by another transaction (the ownerless-boolean bug of the
// original design).
func TestReleaseOwnership(t *testing.T) {
	m := New()
	if err := m.Acquire(context.Background(), "t1", []string{"a"}); err != nil {
		t.Fatal(err)
	}
	m.Release("t1", []string{"a"}) // normal release
	if err := m.Acquire(context.Background(), "t2", []string{"a"}); err != nil {
		t.Fatal(err)
	}
	// A delayed duplicate release from t1 arrives after t2 acquired.
	m.Release("t1", []string{"a"})
	if got := m.Owner("a"); got != "t2" {
		t.Fatalf("stale release cleared t2's lock: owner=%q", got)
	}
	// Double release by the owner is an idempotent no-op.
	m.Release("t2", []string{"a"})
	m.Release("t2", []string{"a"})
	if got := m.Owner("a"); got != "" {
		t.Fatalf("expected free after owner release, owner=%q", got)
	}
}

// TestFIFOPreference: an earlier waiter is granted before a later waiter
// contending for the same document.
func TestFIFOPreference(t *testing.T) {
	m := New()
	if err := m.Acquire(context.Background(), "holder", []string{"a"}); err != nil {
		t.Fatal(err)
	}
	order := make(chan string, 2)
	started := make(chan struct{}, 2)
	acquireAsync := func(id string) {
		go func() {
			started <- struct{}{}
			_ = m.Acquire(context.Background(), id, []string{"a"})
			order <- id
			m.Release(id, []string{"a"})
		}()
	}
	acquireAsync("first")
	<-started
	time.Sleep(10 * time.Millisecond) // ensure "first" is queued first
	acquireAsync("second")
	<-started
	time.Sleep(10 * time.Millisecond)
	m.Release("holder", []string{"a"})
	if got := <-order; got != "first" {
		t.Fatalf("expected first waiter granted first, got %q", got)
	}
	<-order
}

// TestAcquireCancel: a canceled waiter leaves no residue and later
// transactions can still acquire.
func TestAcquireCancel(t *testing.T) {
	m := New()
	if err := m.Acquire(context.Background(), "holder", []string{"a"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := m.Acquire(ctx, "waiter", []string{"a"}); err == nil {
		t.Fatal("expected context error for canceled waiter")
	}
	m.Release("holder", []string{"a"})
	if err := m.Acquire(context.Background(), "next", []string{"a"}); err != nil {
		t.Fatal(err)
	}
}
