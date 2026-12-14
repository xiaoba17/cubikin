package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

var unit = sandbox.Spec{Template: "busybox", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}

func simulated(t *testing.T, name string, capacity int, hook fake.Hook, templates ...string) Node {
	t.Helper()
	if len(templates) == 0 {
		templates = []string{"busybox"}
	}
	disk := fake.NewStorage(hook, templates...)
	manager, err := sandbox.NewManager(sandbox.Resources{CPU: capacity, MemoryMiB: 512 * capacity}, disk, fake.NewRuntime(hook, disk))
	if err != nil {
		t.Fatal(err)
	}
	n := Node{Name: name, Manager: manager}
	for i := 0; i < capacity; i++ {
		n.GPUs = append(n.GPUs, GPU{fmt.Sprint(i), "A100"})
	}
	return n
}

func schedulerFor(t *testing.T, policy Policy, nodes ...Node) *Scheduler {
	t.Helper()
	s, err := New(policy, nodes...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, n := range s.nodes {
			if len(n.owners) > 0 || n.Manager.Capacity() != n.Manager.Available() || len(n.Manager.List()) != 0 {
				t.Errorf("leak on %s: devices=%v instances=%v", n.Name, n.owners, n.Manager.List())
			}
		}
		if s.Pending() != 0 {
			t.Errorf("pending=%d", s.Pending())
		}
	})
	return s
}

func mustSchedule(t *testing.T, s *Scheduler, r Request) Allocation {
	t.Helper()
	a, err := s.Schedule(context.Background(), r, false)
	if err != nil {
		t.Fatal(err)
	}
	return a
}
func remove(t *testing.T, s *Scheduler, a Allocation) {
	t.Helper()
	if err := s.Destroy(context.Background(), a.Node, a.Sandbox.ID); err != nil {
		t.Fatal(err)
	}
}

func TestPlacement(t *testing.T) {
	for _, policy := range []Policy{Pack, Spread} {
		t.Run(string(policy), func(t *testing.T) {
			a, b := simulated(t, "A", 2, nil), simulated(t, "B", 2, nil)
			s := schedulerFor(t, policy, simulated(t, "wrong-template", 2, nil, "other"), a, b)
			r := Request{Spec: unit, GPUCount: 1, GPUModel: "A100"}
			x := mustSchedule(t, s, r)
			y := mustSchedule(t, s, r)
			if x.Node != "A" || (policy == Pack) != (x.Node == y.Node) || x.Node == y.Node && x.Devices[0] == y.Devices[0] {
				t.Fatalf("%+v %+v", x, y)
			}
			remove(t, s, x)
			remove(t, s, y)
			r.GPUModel = "H100"
			if _, err := s.Schedule(context.Background(), r, true); !errors.Is(err, sandbox.ErrCapacity) {
				t.Fatal(err)
			}
		})
	}
}

func eventually(t *testing.T, f func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !f() {
		if time.Now().After(end) {
			t.Fatal("condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPendingFIFO(t *testing.T) {
	s := schedulerFor(t, Pack, simulated(t, "node", 1, nil))
	r := Request{Spec: unit, GPUCount: 1}
	first := mustSchedule(t, s, r)
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	type result struct {
		i   int
		a   Allocation
		err error
	}
	results := make(chan result, 3)
	var cancel [3]context.CancelFunc
	for i := range cancel {
		c, done := context.WithCancel(ctx)
		cancel[i] = done
		go func() { a, err := s.Schedule(c, r, true); results <- result{i, a, err} }()
		eventually(t, func() bool { return s.Pending() == i+1 })
	}
	cancel[1]()
	if got := <-results; got.i != 1 || !errors.Is(got.err, context.Canceled) {
		t.Fatal(got)
	}
	deadline, end := context.WithTimeout(ctx, 10*time.Millisecond)
	defer end()
	if _, err := s.Schedule(deadline, r, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	remove(t, s, first)
	for _, want := range []int{0, 2} {
		got := <-results
		if got.err != nil || got.i != want {
			t.Fatal(got)
		}
		remove(t, s, got.a)
	}
}

func TestFailedAllocationKeepsGPUUntilCleanup(t *testing.T) {
	var fault atomic.Bool
	fault.Store(true)
	n := simulated(t, "a", 1, func(_ context.Context, stage, id string) error {
		if fault.Load() && (stage == "runtime.ready" || stage == "volume.remove") {
			return errors.New(stage)
		}
		return nil
	})
	s := schedulerFor(t, Pack, n)
	r := Request{Spec: unit, GPUCount: 1}
	a, err := s.Schedule(context.Background(), r, false)
	if err == nil || s.nodes[0].owners["0"] != a.Sandbox.ID || n.Manager.Available().CPU != 0 {
		t.Fatalf("%v %+v", err, a)
	}
	fault.Store(false)
	remove(t, s, a)
	remove(t, s, mustSchedule(t, s, r))
}

func TestConcurrentReservations(t *testing.T) {
	s := schedulerFor(t, Pack, simulated(t, "node", 4, nil))
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	var active sync.Map
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a, err := s.Schedule(ctx, Request{Spec: unit, GPUCount: 1}, true)
			if err != nil {
				t.Error(err)
				return
			}
			id := a.Devices[0].ID
			if _, loaded := active.LoadOrStore(id, true); loaded {
				t.Error("duplicate GPU", id)
			}
			time.Sleep(time.Millisecond)
			active.Delete(id)
			if err := s.Destroy(ctx, a.Node, a.Sandbox.ID); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
}

func TestCancelReservation(t *testing.T) {
	n := simulated(t, "a", 1, nil)
	r, err := n.Manager.Reserve(context.Background(), unit, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Cancel(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Start(context.Background()); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	if n.Manager.Available() != unit.Resources {
		t.Fatal("budget")
	}
}

// Two 1-GPU requests followed by a 2-GPU request expose fragmented capacity.
func TestFragmentation(t *testing.T) {
	for _, policy := range []Policy{Pack, Spread} {
		s := schedulerFor(t, policy, simulated(t, "A", 2, nil), simulated(t, "B", 2, nil))
		var allocations []Allocation
		for _, count := range []int{1, 1, 2} {
			a, err := s.Schedule(context.Background(), Request{Spec: unit, GPUModel: "A100", GPUCount: count}, false)
			if err == nil {
				allocations = append(allocations, a)
			} else if !errors.Is(err, sandbox.ErrCapacity) {
				t.Fatal(err)
			}
		}
		t.Logf("policy=%s accepted=%d/3", policy, len(allocations))
		if policy == Pack && len(allocations) != 3 || policy == Spread && len(allocations) != 2 {
			t.Fatal(allocations)
		}
		for _, a := range allocations {
			remove(t, s, a)
		}
	}
}

func TestGroupAdmissionAndRollback(t *testing.T) {
	var starts atomic.Int32
	var fail atomic.Bool
	hook := func(ctx context.Context, stage, id string) error {
		if stage == "runtime.start" && starts.Add(1) == 3 && fail.Load() {
			return errors.New("member failed")
		}
		return nil
	}
	a, b := simulated(t, "A", 2, hook), simulated(t, "B", 2, hook)
	s := schedulerFor(t, Pack, a, b)
	r := Request{Spec: unit, GPUCount: 1, GPUModel: "A100"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	held := mustSchedule(t, s, r)
	wait, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { _, err := s.ScheduleGroup(wait, r, 4, true); done <- err }()
	eventually(t, func() bool { return s.Pending() == 1 })
	if a.Manager.Available().CPU+b.Manager.Available().CPU != 3 || starts.Load() != 1 {
		t.Fatal("partial group held resources")
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	remove(t, s, held)
	if _, err := s.ScheduleGroup(ctx, r, 5, true); !errors.Is(err, sandbox.ErrCapacity) {
		t.Fatal(err)
	}
	starts.Store(0)
	fail.Store(true)
	if debts, err := s.ScheduleGroup(ctx, r, 4, true); err == nil || len(debts) > 0 {
		t.Fatal(debts, err)
	}
	if len(a.Manager.List())+len(b.Manager.List()) != 0 {
		t.Fatal("partial group leaked")
	}
	fail.Store(false)
	all, err := s.ScheduleGroup(ctx, r, 4, false)
	if err != nil || len(all) != 4 {
		t.Fatal(all, err)
	}
	for _, item := range all {
		remove(t, s, item)
	}
}
