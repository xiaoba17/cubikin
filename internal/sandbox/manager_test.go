package sandbox_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

var (
	spec     = sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	injected = errors.New("injected failure")
)

// rig uses the real manager and both in-memory backends. A single reservation
// fills its budget, so an early or duplicate budget release is observable.
type rig struct {
	*sandbox.Manager
	storage *fake.Storage
	runtime *fake.Runtime
}

func newRig(t *testing.T, hook fake.Hook) *rig {
	t.Helper()
	storage := fake.NewStorage(hook, spec.Template)
	runtime := fake.NewRuntime(hook, storage)
	m, err := sandbox.NewManager(spec.Resources, storage, runtime)
	if err != nil {
		t.Fatal(err)
	}
	return &rig{m, storage, runtime}
}

func (r *rig) check(t *testing.T, id string, state sandbox.State, wantVolume, wantRuntime bool, wantFree sandbox.Resources) {
	t.Helper()
	sb, err := r.Get(id)
	if err != nil || sb.State != state {
		t.Fatalf("Get(%q) = %+v, %v; want %s", id, sb, err, state)
	}
	volume, err := r.storage.HasVolume(context.Background(), id)
	if err != nil || volume != wantVolume {
		t.Fatalf("volume = %t, %v; want %t", volume, err, wantVolume)
	}
	task, err := r.runtime.HasRuntime(context.Background(), id)
	if err != nil || task != wantRuntime {
		t.Fatalf("runtime = %t, %v; want %t", task, err, wantRuntime)
	}
	if free := r.Available(); free != wantFree {
		t.Fatalf("free = %v; want %v", free, wantFree)
	}
}

func createFailure(t *testing.T, err error, stage string, cause error) *sandbox.CreateError {
	t.Helper()
	var ce *sandbox.CreateError
	if !errors.As(err, &ce) || ce.Stage != stage || !errors.Is(ce, cause) {
		t.Fatalf("create error = %v; want stage %q, cause %v", err, stage, cause)
	}
	return ce
}

func TestLifecycle(t *testing.T) {
	ctx := context.Background()
	var steps []string
	r := newRig(t, func(_ context.Context, step, id string) error {
		steps = append(steps, step)
		return nil
	})
	sb, err := r.Create(ctx, spec)
	if err != nil || sb.State != sandbox.Running || sb.ID == "" || sb.Spec != spec {
		t.Fatalf("Create = %+v, %v", sb, err)
	}
	r.check(t, sb.ID, sandbox.Running, true, true, sandbox.Resources{})
	steps = nil
	if err := r.Destroy(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	if err := r.Destroy(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	want := []string{"runtime.lookup", "runtime.stop", "runtime.remove", "volume.lookup", "volume.remove"}
	if !slices.Equal(steps, want) {
		t.Fatalf("destroy calls = %v; want %v", steps, want)
	}
	r.check(t, sb.ID, sandbox.Terminated, false, false, spec.Resources)
	if err := r.Destroy(ctx, "unknown"); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestAdmission(t *testing.T) {
	ctx := context.Background()
	r := newRig(t, nil)
	for _, tc := range []struct {
		spec  sandbox.Spec
		stage string
		cause error
	}{
		{sandbox.Spec{}, "validate", sandbox.ErrInvalidSpec},
		{sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: -1, MemoryMiB: 512}}, "validate", sandbox.ErrInvalidSpec},
		{sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 0}}, "validate", sandbox.ErrInvalidSpec},
		{sandbox.Spec{Template: "absent", Resources: spec.Resources}, "template", sandbox.ErrTemplateNotFound},
		{sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: 2, MemoryMiB: 512}}, "admit", sandbox.ErrCapacity},
		{sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 513}}, "admit", sandbox.ErrCapacity},
	} {
		_, err := r.Create(ctx, tc.spec)
		ce := createFailure(t, err, tc.stage, tc.cause)
		if ce.SandboxID != "" || r.EntryCountForTest() != 0 || r.Available() != spec.Resources {
			t.Fatalf("failed admission left state: %+v", ce)
		}
	}
	r.SetIDGeneratorForTest(func() (string, error) { return "stable", nil })
	sb, err := r.Create(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Create(ctx, spec)
	createFailure(t, err, "admit", sandbox.ErrAlreadyExists)
	r.check(t, sb.ID, sandbox.Running, true, true, sandbox.Resources{})
}

func TestCreateRollbackAtEachStage(t *testing.T) {
	for step, stage := range map[string]string{
		"volume.prepare": "prepare volume", "volume.prepared": "prepare volume", "runtime.create": "create runtime",
		"runtime.created": "create runtime", "runtime.start": "start", "runtime.ready": "ready",
	} {
		t.Run(step, func(t *testing.T) {
			backendCalls := 0
			r := newRig(t, func(_ context.Context, s, id string) error {
				backendCalls++
				if s == step {
					return injected
				}
				return nil
			})
			_, err := r.Create(context.Background(), spec)
			ce := createFailure(t, err, stage, injected)
			if ce.SandboxID == "" || ce.CleanupErr != nil {
				t.Fatal(ce)
			}
			r.check(t, ce.SandboxID, sandbox.Failed, false, false, spec.Resources)
			before := backendCalls
			if err := r.Destroy(context.Background(), ce.SandboxID); err != nil {
				t.Fatal(err)
			}
			if backendCalls != before {
				t.Fatal("destroying a clean failure called a backend again")
			}
			r.check(t, ce.SandboxID, sandbox.Terminated, false, false, spec.Resources)
		})
	}
}

func TestLostCreateReplyAndInconclusiveLookup(t *testing.T) {
	for _, prefix := range []string{"runtime", "volume"} {
		t.Run(prefix, func(t *testing.T) {
			ctx := context.Background()
			reply, stage := "runtime.created", "create runtime"
			if prefix == "volume" {
				reply, stage = "volume.prepared", "prepare volume"
			}
			unconfirmed := true
			r := newRig(t, func(_ context.Context, step, id string) error {
				if step == reply {
					return context.DeadlineExceeded
				}
				if step == prefix+".lookup" && unconfirmed {
					unconfirmed = false
					return injected
				}
				return nil
			})
			_, err := r.Create(ctx, spec)
			ce := createFailure(t, err, stage, context.DeadlineExceeded)
			if !errors.Is(ce.CleanupErr, injected) {
				t.Fatalf("cleanup = %v", ce.CleanupErr)
			}
			r.check(t, ce.SandboxID, sandbox.CleanupPending, true, prefix == "runtime", sandbox.Resources{})
			_, err = r.Create(ctx, spec)
			createFailure(t, err, "admit", sandbox.ErrCapacity)
			if err := r.Destroy(ctx, ce.SandboxID); err != nil {
				t.Fatal(err)
			}
			r.check(t, ce.SandboxID, sandbox.Terminated, false, false, spec.Resources)
		})
	}
}

func TestRetryAtEachCleanupStage(t *testing.T) {
	for _, step := range []string{"runtime.lookup", "runtime.stop", "runtime.remove", "volume.lookup", "volume.remove"} {
		t.Run(step, func(t *testing.T) {
			ctx := context.Background()
			fail := true
			stops := 0
			r := newRig(t, func(_ context.Context, s, id string) error {
				if s == step && fail {
					fail = false
					return injected
				}
				if s == "runtime.stop" {
					stops++
				}
				return nil
			})
			sb, err := r.Create(ctx, spec)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Destroy(ctx, sb.ID); !errors.Is(err, injected) {
				t.Fatal(err)
			}
			r.check(t, sb.ID, sandbox.CleanupPending, true, step != "volume.lookup" && step != "volume.remove", sandbox.Resources{})
			if err := r.Destroy(ctx, sb.ID); err != nil {
				t.Fatal(err)
			}
			if stops != 1 {
				t.Fatalf("successful stops = %d, want 1", stops)
			}
			r.check(t, sb.ID, sandbox.Terminated, false, false, spec.Resources)
		})
	}
}

func TestCanceledCreateHasIndependentBoundedRollback(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sawCleanup := false
	r := newRig(t, func(c context.Context, step, id string) error {
		switch step {
		case "runtime.ready":
			cancel()
			return c.Err()
		case "runtime.stop":
			if _, ok := c.Deadline(); !ok || c.Err() != nil {
				t.Fatalf("invalid cleanup context: %v", c.Err())
			}
			sawCleanup = true
		}
		return nil
	})
	_, err := r.Create(ctx, spec)
	ce := createFailure(t, err, "ready", context.Canceled)
	if !sawCleanup || ce.CleanupErr != nil {
		t.Fatal(ce)
	}
	r.check(t, ce.SandboxID, sandbox.Failed, false, false, spec.Resources)
}

func TestConcurrentAdmission(t *testing.T) {
	ctx := context.Background()
	const limit = 4
	r := fake.NewRuntime(nil, nil)
	s := fake.NewStorage(nil, "python")
	m, err := sandbox.NewManager(sandbox.Resources{CPU: 100, MemoryMiB: limit * 512}, s, r)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	ids := make(chan string, 40)
	start := make(chan struct{})
	for i := 0; i < cap(ids); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			sb, err := m.Create(ctx, spec)
			if err == nil {
				ids <- sb.ID
			} else if !errors.Is(err, sandbox.ErrCapacity) {
				t.Errorf("unexpected admission error: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(ids)
	if len(ids) != limit {
		t.Fatalf("admitted %d; want %d", len(ids), limit)
	}
	for id := range ids {
		if err := m.Destroy(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if got := m.Available(); got != (sandbox.Resources{CPU: 100, MemoryMiB: limit * 512}) {
		t.Fatal(got)
	}
}

func TestConcurrentLifecycle(t *testing.T) {
	for _, step := range []string{"runtime.ready", "runtime.stop"} {
		t.Run(step, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			entered := make(chan string, 1)
			proceed := make(chan struct{})
			r := newRig(t, func(c context.Context, s, id string) error {
				if step != s {
					return nil
				}
				entered <- id
				select {
				case <-proceed:
					return nil
				case <-c.Done():
					return c.Err()
				}
			})
			done := make(chan error, 1)
			if step == "runtime.ready" {
				go func() { _, err := r.Create(ctx, spec); done <- err }()
			} else {
				sb, err := r.Create(ctx, spec)
				if err != nil {
					t.Fatal(err)
				}
				go func() { done <- r.Destroy(ctx, sb.ID) }()
			}
			var id string
			select {
			case id = <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := r.Destroy(ctx, id); !errors.Is(err, sandbox.ErrBusy) {
				t.Fatalf("concurrent destroy = %v", err)
			}
			close(proceed)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func ExampleManager() {
	store := fake.NewStorage(nil, "python")
	m, _ := sandbox.NewManager(sandbox.Resources{CPU: 2, MemoryMiB: 1024}, store, fake.NewRuntime(nil, store))
	ctx := context.Background()
	sb, err := m.Create(ctx, sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}})
	if err != nil {
		panic(err)
	}
	fmt.Println(sb.State, m.Available().MemoryMiB)
	if err := m.Destroy(ctx, sb.ID); err != nil {
		panic(err)
	}
	sb, _ = m.Get(sb.ID)
	fmt.Println(sb.State, m.Available().MemoryMiB)
	// Output:
	// Running 512
	// Terminated 1024
}

func TestReadyTimeoutAndStopFailure(t *testing.T) {
	ctx := context.Background()
	failStop := true
	r := newRig(t, func(_ context.Context, step, id string) error {
		switch step {
		case "runtime.ready":
			return context.DeadlineExceeded
		case "runtime.stop":
			if failStop {
				failStop = false
				return injected
			}
		}
		return nil
	})
	_, err := r.Create(ctx, spec)
	ce := createFailure(t, err, "ready", context.DeadlineExceeded)
	if !errors.Is(ce.CleanupErr, injected) {
		t.Fatalf("cleanup cause = %v", ce.CleanupErr)
	}
	r.check(t, ce.SandboxID, sandbox.CleanupPending, true, true, sandbox.Resources{})
	if err := r.Destroy(ctx, ce.SandboxID); err != nil {
		t.Fatal(err)
	}
	r.check(t, ce.SandboxID, sandbox.Terminated, false, false, spec.Resources)
}

func TestBlockedSandboxDoesNotBlockAnother(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	runtime := fake.NewRuntime(func(c context.Context, step, id string) error {
		if step == "runtime.ready" && id == "a" {
			close(entered)
			select {
			case <-release:
			case <-c.Done():
				return c.Err()
			}
		}
		return nil
	}, nil)
	capacity := sandbox.Resources{CPU: 2, MemoryMiB: 1024}
	m, err := sandbox.NewManager(capacity, fake.NewStorage(nil, "python"), runtime)
	if err != nil {
		t.Fatal(err)
	}
	ids := make(chan string, 2)
	ids <- "a"
	ids <- "b"
	m.SetIDGeneratorForTest(func() (string, error) { return <-ids, nil })
	first := make(chan error, 1)
	go func() { _, err := m.Create(ctx, spec); first <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	sb, err := m.Create(ctx, spec)
	if err != nil || sb.ID != "b" {
		t.Fatalf("second create = %+v, %v", sb, err)
	}
	if err := m.Destroy(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if got := m.Available(); got != spec.Resources {
		t.Fatalf("expected a's reservation to remain, free = %+v", got)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := m.Destroy(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if got := m.Available(); got != capacity {
		t.Fatal(got)
	}
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
