//go:build linux

package cloudhypervisor

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
)

// Hold the first refill just after the real readiness probe. This makes
// cancellation while waiting deterministic without replacing the actual VMM.
func TestCloudQueuedRefill(t *testing.T) {
	root := os.Getenv("CUBIKIN_KVM_ROOT")
	if root == "" {
		t.Skip("requires a KVM host and busybox template")
	}
	disk, err := filestorage.New(root, filestorage.Copy)
	requireOK(t, err)
	runtime, err := New(os.Getenv("CUBIKIN_VMM"), os.Getenv("CUBIKIN_KERNEL"), disk)
	requireOK(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	rt := &readyFault{Runtime: runtime}
	spec := sandbox.Spec{Template: "busybox", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	m, err := sandbox.NewManager(spec.Resources, disk, rt)
	requireOK(t, err)
	s, err := scheduler.New(scheduler.Pack, scheduler.Node{Name: "local", Manager: m})
	requireOK(t, err)
	defer func() {
		cancel()
		clean, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if err := s.Close(clean); err != nil {
			t.Error(err)
		}
		for _, sb := range m.List() {
			if err := m.Destroy(clean, sb.ID); err != nil {
				t.Error(err)
			}
		}
		if err := m.DeleteSnapshot(clean, "queue-seed"); err != nil {
			t.Error(err)
		}
	}()
	seed, err := m.Create(ctx, spec)
	requireOK(t, err)
	_, err = m.Snapshot(ctx, seed.ID, "queue-seed")
	requireOK(t, err)
	requireOK(t, m.Destroy(ctx, seed.ID))
	req := scheduler.Request{Spec: spec, Snapshot: "queue-seed"}
	ready, deliver := make(chan string, 1), make(chan struct{})
	rt.afterReady = func(c context.Context, id string) error {
		ready <- id
		select {
		case <-deliver:
			return nil
		case <-c.Done():
			return c.Err()
		}
	}
	requireOK(t, s.SetPool(ctx, "pool", scheduler.PoolSpec{Request: req, Replicas: 1}))
	var reserved string
	select {
	case reserved = <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err(), s.Pools())
	}
	type result struct {
		scheduler.Allocation
		err error
	}
	waitFor := func(description string, ok func() bool) {
		t.Helper()
		for !ok() {
			if ctx.Err() != nil {
				t.Fatal(description, ctx.Err(), m.List(), s.Pools())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	enqueue := func(c context.Context, depth int) <-chan result {
		done := make(chan result, 1)
		go func() { a, e := s.Schedule(c, req, true); done <- result{a, e} }()
		waitFor("queue depth", func() bool { return s.Pending() == depth })
		return done
	}
	take := func(done <-chan result) result {
		t.Helper()
		select {
		case r := <-done:
			return r
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return result{}
		}
	}
	first := enqueue(ctx, 1)
	middle, stop := context.WithCancel(ctx)
	defer stop()
	abandoned := enqueue(middle, 2)
	last := enqueue(ctx, 3)
	stop()
	if r := take(abandoned); !errors.Is(r.err, context.Canceled) || r.Sandbox.ID != "" || s.Pending() != 2 || !s.Private(reserved) || m.Available() != (sandbox.Resources{}) {
		t.Fatal("cancellation changed ownership", r, m.List())
	}
	close(deliver)
	a := take(first)
	requireOK(t, a.err)
	if a.Sandbox.ID != reserved || !a.Hit || s.Pending() != 1 {
		t.Fatal("FIFO or handoff", a)
	}
	exec := func(id string) {
		t.Helper()
		result, err := m.Execute(ctx, id, sandbox.TaskSpec{Name: "/bin/busybox", Args: []string{"echo", "ready"}})
		requireOK(t, err)
		if result.ExitCode == nil || *result.ExitCode != 0 || result.Stdout != "ready\n" || result.Stderr != "" {
			t.Fatal(result)
		}
	}
	exec(reserved)
	requireOK(t, s.Destroy(ctx, "local", reserved))
	b := take(last)
	requireOK(t, b.err)
	if b.Sandbox.ID == reserved || b.Hit || s.Pending() != 0 {
		t.Fatal("queued miss reused an instance", b)
	}
	exec(b.Sandbox.ID)
	requireOK(t, s.Destroy(ctx, "local", b.Sandbox.ID))
	waitFor("idle VM", func() bool { return s.Pools()[0].Ready == 1 })
	idle := m.List()[0].ID
	requireOK(t, runtime.Stop(ctx, idle))
	waitFor("replace exited VM", func() bool { return !s.Private(idle) && s.Pools()[0].Ready == 1 })
	replacement, err := s.Schedule(ctx, req, false)
	requireOK(t, err)
	if !replacement.Hit || replacement.Sandbox.ID == idle {
		t.Fatal("stale pool member", replacement)
	}
	requireOK(t, s.DeletePool(ctx, "pool"))
	exec(replacement.Sandbox.ID)
	requireOK(t, s.Destroy(ctx, "local", replacement.Sandbox.ID))
	requireOK(t, m.DeleteSnapshot(ctx, req.Snapshot))
	if len(m.List()) != 0 || m.Available() != spec.Resources || s.Pending() != 0 {
		t.Fatal("resource leak", m.List(), m.Available())
	}
	for _, id := range []string{seed.ID, reserved, b.Sandbox.ID, idle, replacement.Sandbox.ID} {
		checkVolume(t, disk, id, false)
		if runtime.lookup(id) != nil {
			t.Fatal("VMM leaked", id)
		}
	}
	t.Logf("cancelled middle waiter, FIFO hit %s, miss %s, replaced exited VM %s with %s, budget=%+v", reserved, b.Sandbox.ID, idle, replacement.Sandbox.ID, m.Available())
}
