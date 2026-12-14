package sandbox_test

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

func TestExecuteResults(t *testing.T) {
	r := newRig(t, nil)
	ctx := context.Background()
	sb, err := r.Create(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, tc := range []struct {
		task                       sandbox.TaskSpec
		code                       int
		out, stderr                string
		outTruncated, errTruncated bool
	}{
		{sandbox.TaskSpec{Name: "hello"}, 0, "hello\n", "", false, false},
		{sandbox.TaskSpec{Name: "exit7"}, 7, "hello\n", "note\n", false, false},
		{sandbox.TaskSpec{Name: "exit7", OutputLimit: 5}, 7, "hello", "note\n", true, false},
		{sandbox.TaskSpec{Name: "output", OutputLimit: 3}, 0, "abc", "xyx", true, true},
	} {
		got, err := r.Execute(ctx, sb.ID, tc.task)
		if err != nil || got.Status != sandbox.JobExited || got.ExitCode == nil || *got.ExitCode != tc.code ||
			got.Stdout != tc.out || got.Stderr != tc.stderr || got.StdoutTruncated != tc.outTruncated || got.StderrTruncated != tc.errTruncated {
			t.Fatalf("%+v: result = %+v, %v", tc.task, got, err)
		}
		if got.JobID == "" || got.JobID == sb.ID || ids[got.JobID] {
			t.Fatalf("invalid/reused job ID %q", got.JobID)
		}
		ids[got.JobID] = true
	}
	got, err := r.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "signal"})
	if err != nil || got.Status != sandbox.JobSignaled || got.Signal != "SIGTERM" || got.ExitCode != nil {
		t.Fatalf("signal = %+v, %v", got, err)
	}
	got, err = r.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "no-such-task"})
	if err == nil || got.Status != sandbox.JobStartFailed || got.ExitCode != nil || got.JobID == "" {
		t.Fatalf("start failure = %+v, %v", got, err)
	}
	got, err = r.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "wait", Timeout: time.Millisecond})
	if !errors.Is(err, context.DeadlineExceeded) || got.Status != sandbox.JobTimedOut || got.ExitCode != nil {
		t.Fatalf("deadline = %+v, %v", got, err)
	}
	if n := len(r.ActiveJobsForTest(sb.ID)); n != 0 {
		t.Fatalf("completed jobs remain: %d", n)
	}
	r.check(t, sb.ID, sandbox.Running, true, true, sandbox.Resources{})
}

func TestExecuteAdmission(t *testing.T) {
	var starts atomic.Int32
	r := newRig(t, func(ctx context.Context, step, id string) error {
		if step == "job.start" {
			starts.Add(1)
		}
		return nil
	})
	ctx := context.Background()
	sb, err := r.Create(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range []sandbox.TaskSpec{{}, {Name: "exit7", OutputLimit: -1}, {Name: "hello", OutputLimit: sandbox.MaxOutputBytes + 1}, {Name: "wait", Timeout: -1}} {
		if _, err := r.Execute(ctx, sb.ID, task); !errors.Is(err, sandbox.ErrInvalidSpec) {
			t.Fatal(err)
		}
	}
	task := sandbox.TaskSpec{Name: "hello"}
	if _, err := r.Execute(ctx, "missing", task); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.Execute(canceled, sb.ID, task); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := r.Destroy(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Execute(ctx, sb.ID, task); !errors.Is(err, sandbox.ErrNotRunning) {
		t.Fatal(err)
	}
	if starts.Load() != 0 {
		t.Fatal("rejected job reached backend")
	}
}

// gatedRuntime runs real FakeRuntime fixtures but withholds the authoritative
// cleanup acknowledgement. Tests control the gap between a result and reap.
type gatedRuntime struct {
	*fake.Runtime
	started       chan context.Context
	outcomes      chan sandbox.JobOutcome
	allowReap     chan struct{}
	open          sync.Once
	starts, reaps atomic.Int32
}

func (r *gatedRuntime) release() { r.open.Do(func() { close(r.allowReap) }) }

func (r *gatedRuntime) StartJob(ctx context.Context, req sandbox.TaskRequest) sandbox.JobExecution {
	run := r.Runtime.StartJob(ctx, req)
	r.starts.Add(1)
	r.started <- ctx
	out := make(chan sandbox.JobOutcome, 1)
	reaped := make(chan struct{})
	go func() {
		result := <-run.Outcome
		out <- result
		r.outcomes <- result
		<-run.Reaped
		<-r.allowReap
		r.reaps.Add(1)
		close(reaped)
	}()
	return sandbox.JobExecution{Outcome: out, Reaped: reaped}
}

func gatedSandbox(t *testing.T) (*rig, *gatedRuntime, string) {
	t.Helper()
	r := newRig(t, nil)
	g := &gatedRuntime{Runtime: r.runtime, started: make(chan context.Context, 4), outcomes: make(chan sandbox.JobOutcome, 4), allowReap: make(chan struct{})}
	manager, err := sandbox.NewManager(spec.Resources, r.storage, g)
	requireOK(t, err)
	r.Manager = manager
	t.Cleanup(g.release)
	sb, err := r.Create(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return r, g, sb.ID
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("channel barrier timed out")
	}
	var zero T
	return zero
}

func executeAsync(m *sandbox.Manager, ctx context.Context, id, name string) <-chan sandbox.JobOutcome {
	ch := make(chan sandbox.JobOutcome, 1)
	go func() {
		result, err := m.Execute(ctx, id, sandbox.TaskSpec{Name: name})
		ch <- sandbox.JobOutcome{Result: result, Err: err}
	}()
	return ch
}

func destroyAsync(m *sandbox.Manager, ctx context.Context, id string) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- m.Destroy(ctx, id) }()
	return ch
}

func TestExecuteCancelAndDestroy(t *testing.T) {
	for _, order := range []string{"user-first", "destroy-first", "simultaneous"} {
		t.Run(order, func(t *testing.T) {
			r, g, id := gatedSandbox(t)
			parent, cancelAll := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelAll()
			user, cancelUser := context.WithCancel(parent)
			defer cancelUser()
			a := executeAsync(r.Manager, user, id, "wait")
			aCtx := receive(t, g.started)
			// This sibling has no user cancellation; observing its Done proves
			// Destroy closed admission and broadcast cancellation to active jobs.
			b := executeAsync(r.Manager, parent, id, "wait")
			bCtx := receive(t, g.started)
			var destroyed <-chan error
			switch order {
			case "user-first":
				cancelUser()
				receive(t, aCtx.Done())
				destroyed = destroyAsync(r.Manager, parent, id)
			case "destroy-first":
				destroyed = destroyAsync(r.Manager, parent, id)
				receive(t, aCtx.Done())
				cancelUser()
			case "simultaneous":
				begin := make(chan struct{})
				done := make(chan error, 1)
				go func() { <-begin; cancelUser() }()
				go func() { <-begin; done <- r.Destroy(parent, id) }()
				close(begin)
				destroyed = done
			}
			receive(t, bCtx.Done())
			receive(t, aCtx.Done())
			first := context.Cause(aCtx)
			if order == "user-first" && !errors.Is(first, context.Canceled) || order == "destroy-first" && !errors.Is(first, sandbox.ErrSandboxClosing) {
				t.Fatalf("first cancellation cause = %v", first)
			}
			for i := 0; i < 2; i++ {
				observed := receive(t, g.outcomes)
				if observed.Result.Status != sandbox.JobCanceled {
					t.Fatalf("owner reported %+v", observed)
				}
			}
			if _, err := r.Execute(parent, id, sandbox.TaskSpec{Name: "hello"}); !errors.Is(err, sandbox.ErrNotRunning) {
				t.Fatal(err)
			}
			if err := r.Destroy(parent, id); !errors.Is(err, sandbox.ErrBusy) {
				t.Fatal(err)
			}
			r.check(t, id, sandbox.Destroying, true, true, sandbox.Resources{})
			if n := len(r.ActiveJobsForTest(id)); n != 2 || g.starts.Load() != 2 || g.reaps.Load() != 0 {
				t.Fatalf("jobs=%d starts=%d reaps=%d", n, g.starts.Load(), g.reaps.Load())
			}
			resultA := receive(t, a)
			if resultA.Result.JobID == "" || resultA.Result.Status != sandbox.JobUnknown || resultA.Result.ExitCode != nil || !errors.Is(resultA.Err, context.Canceled) {
				t.Fatalf("caller A stopped waiting before confirmed cleanup: %+v", resultA)
			}
			g.release()
			if err := receive(t, destroyed); err != nil {
				t.Fatal(err)
			}
			resultB := receive(t, b)
			if resultB.Result.Status != sandbox.JobCanceled || !errors.Is(resultB.Err, sandbox.ErrSandboxClosing) {
				t.Fatalf("B = %+v", resultB)
			}
			if err := r.Destroy(parent, id); err != nil {
				t.Fatal(err)
			}
			r.check(t, id, sandbox.Terminated, false, false, spec.Resources)
			if len(r.ActiveJobsForTest(id)) != 0 || g.reaps.Load() != 2 {
				t.Fatal("jobs were not reaped exactly once")
			}
		})
	}
}

func TestExecuteUnknownAndDestroyRetry(t *testing.T) {
	r, g, id := gatedSandbox(t)
	ctx := context.Background()
	result, err := r.Execute(ctx, id, sandbox.TaskSpec{Name: "disconnect"})
	if !errors.Is(err, sandbox.ErrUnknownOutcome) || result.Status != sandbox.JobUnknown || result.JobID == "" || result.ExitCode != nil {
		t.Fatalf("lost reply = %+v, %v", result, err)
	}
	jobCtx := receive(t, g.started)
	attempt, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancel()
	destroyed := destroyAsync(r.Manager, attempt, id)
	receive(t, jobCtx.Done())
	// The acknowledgement stays blocked throughout the first destroy deadline.
	if err := receive(t, destroyed); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	r.check(t, id, sandbox.CleanupPending, true, true, sandbox.Resources{})
	if len(r.ActiveJobsForTest(id)) != 1 {
		t.Fatal("lost unreaped job")
	}
	if _, err := r.Execute(ctx, id, sandbox.TaskSpec{Name: "hello"}); !errors.Is(err, sandbox.ErrNotRunning) {
		t.Fatal(err)
	}
	g.release()
	if err := r.Destroy(ctx, id); err != nil {
		t.Fatal(err)
	}
	if g.starts.Load() != 1 || g.reaps.Load() != 1 || len(r.ActiveJobsForTest(id)) != 0 {
		t.Fatal("uncertain job retried or leaked")
	}
	r.check(t, id, sandbox.Terminated, false, false, spec.Resources)
}

func TestExecuteNaturalExitRacingDestroy(t *testing.T) {
	r, g, id := gatedSandbox(t)
	result := executeAsync(r.Manager, context.Background(), id, "exit7")
	jobCtx := receive(t, g.started)
	receive(t, g.outcomes) // Exit known; output/cleanup acknowledgement is pending.
	destroyed := destroyAsync(r.Manager, context.Background(), id)
	receive(t, jobCtx.Done())
	r.check(t, id, sandbox.Destroying, true, true, sandbox.Resources{})
	g.release()
	got := receive(t, result)
	if got.Err != nil || got.Result.Status != sandbox.JobExited || got.Result.ExitCode == nil || *got.Result.ExitCode != 7 {
		t.Fatalf("lost natural exit: %+v", got)
	}
	if err := receive(t, destroyed); err != nil {
		t.Fatal(err)
	}
	if g.reaps.Load() != 1 {
		t.Fatal("duplicate reap")
	}
}

func ExampleManager_execute() {
	store := fake.NewStorage(nil, "python")
	m, _ := sandbox.NewManager(sandbox.Resources{CPU: 1, MemoryMiB: 512}, store, fake.NewRuntime(nil, store))
	ctx := context.Background()
	sb, _ := m.Create(ctx, sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}})
	result, err := m.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "exit7"})
	if err != nil {
		panic(err)
	}
	fmt.Printf("%s %d %q %q\n", result.Status, *result.ExitCode, result.Stdout, result.Stderr)
	// Output:
	// Exited 7 "hello\n" "note\n"
}
