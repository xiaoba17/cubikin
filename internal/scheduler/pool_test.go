package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

func withPool(t *testing.T, n Node, spec PoolSpec) *Scheduler {
	t.Helper()
	s := schedulerFor(t, Pack, n)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := s.SetPool(context.Background(), "pool", spec); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPoolRetryAndEviction(t *testing.T) {
	var starts atomic.Int32
	node := simulated(t, "a", 1, func(ctx context.Context, stage, id string) error {
		if stage == "runtime.start" && starts.Add(1) == 1 {
			return errors.New("once")
		}
		return nil
	}, "busybox", "python")
	spec := PoolSpec{Request: Request{Spec: unit}, Replicas: 1, RefillInterval: time.Millisecond}
	s := withPool(t, node, spec)
	eventually(t, func() bool { return s.Pools()[0].Ready == 1 })
	if starts.Load() != 2 {
		t.Fatal("retry count")
	}
	python := unit
	python.Template = "python"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	a, err := s.Schedule(ctx, Request{Spec: python}, true)
	if err != nil || a.Hit || a.Sandbox.Spec.Template != "python" {
		t.Fatal(a, err)
	}
	remove(t, s, a)
	eventually(t, func() bool { return s.Pools()[0].Ready == 1 })
	old := node.Manager.List()[0].ID
	spec.IdleTimeout = 50 * time.Millisecond
	if err := s.SetPool(ctx, "pool", spec); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return !s.Private(old) })
	spec.Replicas = 0
	if err := s.SetPool(ctx, "pool", spec); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(node.Manager.List()) == 0 })
}

func TestCancellationDuringRefill(t *testing.T) {
	building, ready := make(chan struct{}), make(chan struct{})
	var once sync.Once
	node := simulated(t, "a", 1, func(ctx context.Context, stage, id string) error {
		if stage == "runtime.ready" {
			once.Do(func() {
				close(building)
				select {
				case <-ready:
				case <-ctx.Done():
				}
			})
		}
		return nil
	})
	r := Request{Spec: unit, GPUCount: 1}
	s := withPool(t, node, PoolSpec{Request: r, Replicas: 1})
	<-building
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { _, err := s.Schedule(ctx, r, true); result <- err }()
	eventually(t, func() bool { return s.Pending() == 1 })
	cancel()
	close(ready)
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	eventually(t, func() bool { return s.Pools()[0].Ready == 1 })
	first := mustSchedule(t, s, r)
	if !first.Hit || s.Private(first.Sandbox.ID) {
		t.Fatal(first)
	}
	if _, err := s.Schedule(context.Background(), r, false); !errors.Is(err, sandbox.ErrCapacity) {
		t.Fatal(err)
	}
	remove(t, s, first)
	eventually(t, func() bool { return s.Pools()[0].Ready == 1 })
	second := mustSchedule(t, s, r)
	if second.Sandbox.ID == first.Sandbox.ID {
		t.Fatal("reused dirty VM")
	}
	if err := s.DeletePool(context.Background(), "pool"); err != nil {
		t.Fatal(err)
	}
	if sb, err := node.Manager.Get(second.Sandbox.ID); err != nil || sb.State != sandbox.Running {
		t.Fatal(sb, err)
	}
	remove(t, s, second)
}

func TestSnapshotPoolIsolation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	disk, err := filestorage.New(root, filestorage.Copy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "templates", "busybox.img"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	rt := fake.NewRuntime(nil, disk)
	m, err := sandbox.NewManager(unit.Resources, disk, rt)
	if err != nil {
		t.Fatal(err)
	}
	base, err := m.Create(ctx, unit)
	if err != nil {
		t.Fatal(err)
	}
	step := func(id, want string) {
		got, err := m.Execute(ctx, id, sandbox.TaskSpec{Name: "step"})
		if err != nil || got.Stdout != want {
			t.Fatal(got, err)
		}
	}
	step(base.ID, "step 1\n")
	if _, err := m.Snapshot(ctx, base.ID, "seed"); err != nil {
		t.Fatal(err)
	}
	if err := m.Destroy(ctx, base.ID); err != nil {
		t.Fatal(err)
	}
	r := Request{Spec: unit, Snapshot: "seed"}
	s := withPool(t, Node{Name: "a", Manager: m}, PoolSpec{Request: r, Replicas: 1, RefillInterval: time.Millisecond})
	if err := s.DeleteSnapshot(ctx, m, "seed"); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	for range 3 {
		eventually(t, func() bool { return s.Pools()[0].Ready == 1 })
		a := mustSchedule(t, s, r)
		if !a.Hit {
			t.Fatal("miss")
		}
		step(a.Sandbox.ID, "step 2\n")
		content, err := os.ReadFile(disk.RootFSPath(a.Sandbox.ID))
		if err != nil || string(content) != "step 1\nstep 2\n" {
			t.Fatal(string(content), err)
		}
		remove(t, s, a)
	}
	if err := s.DeletePool(ctx, "pool"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteSnapshot(ctx, m, "seed"); err != nil {
		t.Fatal(err)
	}
}

func TestPoolUnexpectedExit(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	root := t.TempDir()
	disk, err := filestorage.New(root, filestorage.Copy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "templates", "busybox.img"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	rt := fake.NewRuntime(nil, disk)
	m, err := sandbox.NewManager(unit.Resources, disk, rt)
	if err != nil {
		t.Fatal(err)
	}
	request := Request{Spec: unit}
	s := withPool(t, Node{Name: "local", Manager: m}, PoolSpec{Request: request, Replicas: 1})
	eventually(t, func() bool { return s.Pools()[0].Ready == 1 })
	first := m.List()[0].ID
	if err := rt.Stop(ctx, first); err != nil {
		t.Fatal(err)
	}
	// Without incoming requests, the worker must still detect the exit.
	eventually(t, func() bool { return !s.Private(first) && s.Pools()[0].Ready == 1 })
	second := m.List()[0].ID
	if first == second {
		t.Fatal("dead VM not replaced")
	}
	if err := rt.Stop(ctx, second); err != nil {
		t.Fatal(err)
	}
	a, err := s.Schedule(ctx, request, true)
	if err != nil || a.Sandbox.ID == second || a.Sandbox.State != sandbox.Running {
		t.Fatal("handed out exited VM", a, err)
	}
	if err := rt.Stop(ctx, a.Sandbox.ID); err != nil {
		t.Fatal(err)
	}
	if sb, err := m.Get(a.Sandbox.ID); err != nil || sb.State != sandbox.Exited || m.Available().CPU != 0 {
		t.Fatal(sb, err)
	}
	if _, err := m.Execute(ctx, a.Sandbox.ID, sandbox.TaskSpec{Name: "hello"}); !errors.Is(err, sandbox.ErrNotRunning) {
		t.Fatal(err)
	}
	if err := m.Pause(ctx, a.Sandbox.ID); !errors.Is(err, sandbox.ErrNotRunning) {
		t.Fatal(err)
	}
	if err := m.Resume(ctx, a.Sandbox.ID); !errors.Is(err, sandbox.ErrNotRunning) {
		t.Fatal(err)
	}
	remove(t, s, a)
}
