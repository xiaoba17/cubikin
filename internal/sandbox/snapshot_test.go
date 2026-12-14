package sandbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

type snapshotRig struct {
	*sandbox.Manager
	disk *testDisk
	vm   *fake.Runtime
	id   string
}

func newSnapshotRig(t *testing.T, hook fake.Hook) *snapshotRig {
	t.Helper()
	s := newDisk(t)
	vm := fake.NewRuntime(hook, s)
	m, err := sandbox.NewManager(spec.Resources, s, vm)
	if err != nil {
		t.Fatal(err)
	}
	sb, err := m.Create(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return &snapshotRig{m, s, vm, sb.ID}
}

func (r *snapshotRig) image() string { return r.disk.RootFSPath(r.id) }

func (r *snapshotRig) check(t *testing.T, state sandbox.State, live bool, available sandbox.Resources) {
	t.Helper()
	sb, err := r.Get(r.id)
	if err != nil || sb.State != state || sb.ID != r.id || r.Available() != available {
		t.Fatalf("sandbox=%+v err=%v budget=%+v; want %s and %+v", sb, err, r.Available(), state, available)
	}
	exists, err := r.vm.HasRuntime(context.Background(), r.id)
	if err != nil || exists != live {
		t.Fatalf("live runtime=%v, err=%v", exists, err)
	}
	checkVolume(t, r.disk, r.id, live)
}

func snapshotCount(t *testing.T, s *testDisk, want int) {
	t.Helper()
	files, err := os.ReadDir(filepath.Join(s.root, "snapshots"))
	if err != nil || len(files) != want {
		t.Fatalf("snapshot directories=%v, err=%v; want %d", files, err, want)
	}
}

func TestSnapshotResumeRetryAfterWaitReadyFailure(t *testing.T) {
	ctx := context.Background()
	original := fake.GuestState{PC: 500}
	copy(original.Memory[:], "array in guest RAM")
	var r *snapshotRig
	readyCalls := 0
	r = newSnapshotRig(t, func(_ context.Context, step, id string) error {
		if step != "runtime.ready" {
			return nil
		}
		readyCalls++
		if readyCalls == 2 { // first Resume, after the initial Create
			checkFile(t, r.image(), "disk at instruction 500")
			got, err := r.vm.GuestState(id)
			if err != nil || got != original {
				t.Fatalf("first restore state=%+v, err=%v", got, err)
			}
			// A failed attempt really executes with a writable copy. Poison it
			// so the next attempt detects any aliasing or stale volume reuse.
			writeFile(t, r.image(), "failed attempt wrote here", 0600)
			requireOK(t, r.vm.SetGuestState(id, fake.GuestState{PC: 999, Memory: [64]byte{0xff}}))
			return injected
		}
		return nil
	})
	requireOK(t, r.vm.SetGuestState(r.id, original))
	writeFile(t, r.image(), "disk at instruction 500", 0600)
	requireOK(t, r.Pause(ctx, r.id))
	requireOK(t, r.Pause(ctx, r.id))
	r.check(t, sandbox.Paused, false, sandbox.Resources{})
	snapshotCount(t, r.disk, 1)
	if _, err := r.Create(ctx, spec); !errors.Is(err, sandbox.ErrCapacity) {
		t.Fatalf("paused budget admitted another sandbox: %v", err)
	}
	if err := r.Resume(ctx, r.id); !errors.Is(err, injected) {
		t.Fatalf("first Resume=%v", err)
	}
	r.check(t, sandbox.Paused, false, sandbox.Resources{})
	snapshotCount(t, r.disk, 1)
	requireOK(t, r.Resume(ctx, r.id))
	requireOK(t, r.Resume(ctx, r.id))
	if readyCalls != 3 {
		t.Fatalf("ready calls=%d", readyCalls)
	}
	r.check(t, sandbox.Running, true, sandbox.Resources{})
	got, err := r.vm.GuestState(r.id)
	if err != nil || got != original {
		t.Fatalf("second restore=%+v, err=%v; want %+v", got, err, original)
	}
	checkFile(t, r.image(), "disk at instruction 500")
	checkFile(t, r.disk.templatePath(), "template data")
	snapshotCount(t, r.disk, 0)
	requireOK(t, r.Destroy(ctx, r.id))
	requireOK(t, r.Destroy(ctx, r.id))
	r.check(t, sandbox.Terminated, false, spec.Resources)
}

func TestSnapshotOwnership(t *testing.T) {
	ctx := context.Background()
	r := newSnapshotRig(t, nil)
	writeFile(t, r.image(), "explicit", 0600)
	first, err := r.Snapshot(ctx, r.id, "checkpoint")
	requireOK(t, err)
	r.check(t, sandbox.Running, true, sandbox.Resources{})
	writeFile(t, r.image(), "later generation", 0600)
	again, err := r.Snapshot(ctx, r.id, "checkpoint")
	if err != nil || again != first {
		t.Fatalf("idempotent snapshot=%+v %v", again, err)
	}
	requireOK(t, r.Pause(ctx, r.id))
	snapshotCount(t, r.disk, 2)
	requireOK(t, r.Destroy(ctx, r.id))
	r.check(t, sandbox.Terminated, false, spec.Resources)
	snapshotCount(t, r.disk, 1)
	got, err := r.GetSnapshot(first.ID)
	if err != nil || got != first || got.Private {
		t.Fatalf("independent snapshot=%+v %v", got, err)
	}
	dir := filepath.Join(r.disk.root, "snapshots", first.ObjectID)
	checkFile(t, filepath.Join(dir, "rootfs.img"), "explicit")
	requireOK(t, r.DeleteSnapshot(ctx, first.ID))
	requireOK(t, r.DeleteSnapshot(ctx, first.ID))
	if _, err := r.GetSnapshot(first.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatal(err)
	}
	snapshotCount(t, r.disk, 0)
}

func TestSnapshotPauseRecoveryAndGeneration(t *testing.T) {
	ctx := context.Background()
	fail := true
	r := newSnapshotRig(t, func(_ context.Context, step, id string) error {
		if step == "runtime.stop" && fail {
			fail = false
			return injected
		}
		return nil
	})
	if err := r.Pause(ctx, r.id); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	r.check(t, sandbox.RecoveryRequired, true, sandbox.Resources{})
	if _, err := r.Execute(ctx, r.id, sandbox.TaskSpec{Name: "hello"}); !errors.Is(err, sandbox.ErrNotRunning) {
		t.Fatal(err)
	}
	requireOK(t, r.Pause(ctx, r.id))
	r.check(t, sandbox.Paused, false, sandbox.Resources{})
	dirs, err := os.ReadDir(filepath.Join(r.disk.root, "snapshots"))
	requireOK(t, err)
	if len(dirs) != 1 {
		t.Fatalf("expected one private capture, got %v", dirs)
	}
	dir := filepath.Join(r.disk.root, "snapshots", dirs[0].Name())
	manifest := filepath.Join(dir, "manifest.json")
	original, err := os.ReadFile(manifest)
	requireOK(t, err)
	var different struct {
		Record  sandbox.SnapshotRecord
		Runtime []byte
	}
	requireOK(t, json.Unmarshal(original, &different))
	different.Record.Generation++
	altered, err := json.Marshal(different)
	requireOK(t, err)
	requireOK(t, os.Chmod(manifest, 0600))
	writeFile(t, manifest, string(altered), 0400)
	if err := r.Resume(ctx, r.id); err == nil {
		t.Fatal("accepted mismatched generation")
	}
	r.check(t, sandbox.Paused, false, sandbox.Resources{})
	writeFile(t, manifest, string(original), 0400)
	// An occupied destination cannot be reclaimed by this restore attempt.
	requireOK(t, os.Mkdir(filepath.Dir(r.image()), 0700))
	writeFile(t, r.image(), "unowned", 0600)
	if err := r.Resume(ctx, r.id); !errors.Is(err, sandbox.ErrVolumeNotAcquired) {
		t.Fatal(err)
	}
	checkFile(t, r.image(), "unowned")
	requireOK(t, r.disk.RemoveVolume(ctx, r.id))
	requireOK(t, r.Resume(ctx, r.id))
	checkFile(t, r.image(), "template data")
}

func TestSnapshotAdmissionAndCancellation(t *testing.T) {
	ctx := context.Background()
	job := make(chan struct{})
	freezing := make(chan struct{})
	r := newSnapshotRig(t, func(c context.Context, step, id string) error {
		switch step {
		case "job.start":
			close(job)
		case "runtime.freeze":
			close(freezing)
			<-c.Done()
			return c.Err()
		}
		return nil
	})
	jobCtx, endJob := context.WithCancel(ctx)
	defer endJob()
	jobDone := make(chan error, 1)
	go func() { _, err := r.Execute(jobCtx, r.id, sandbox.TaskSpec{Name: "disconnect"}); jobDone <- err }()
	receive(t, job)
	if err := receive(t, jobDone); !errors.Is(err, sandbox.ErrUnknownOutcome) {
		t.Fatal(err)
	}
	if err := r.Pause(ctx, r.id); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	if _, err := r.Snapshot(ctx, r.id, "capture"); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	// The result is known to the caller, but the backend is still live.
	jobs := r.ActiveJobsForTest(r.id)
	if len(jobs) != 1 {
		t.Fatalf("expected one pending job, got %d", len(jobs))
	}
	endJob()
	receive(t, jobs[0])
	captureCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := r.Snapshot(captureCtx, r.id, "capture"); done <- err }()
	receive(t, freezing)
	if err := r.Destroy(ctx, r.id); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	if err := r.Resume(ctx, r.id); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	if _, err := r.Execute(ctx, r.id, sandbox.TaskSpec{Name: "hello"}); !errors.Is(err, sandbox.ErrNotRunning) {
		t.Fatal(err)
	}
	if _, err := r.GetSnapshot("capture"); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	cancel()
	if err := receive(t, done); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	r.check(t, sandbox.Running, true, sandbox.Resources{})
	if _, err := r.GetSnapshot("capture"); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatal(err)
	}
	snapshotCount(t, r.disk, 0)
}

func TestSnapshotResumeCleanupRetry(t *testing.T) {
	ctx := context.Background()
	entered := make(chan struct{})
	release := make(chan struct{})
	var readyCalls int
	failRemove := false
	r := newSnapshotRig(t, func(c context.Context, step, id string) error {
		switch step {
		case "runtime.ready":
			readyCalls++
			if readyCalls == 2 {
				close(entered)
				select {
				case <-release:
				case <-c.Done():
					return c.Err()
				}
				failRemove = true
				return injected
			}
		case "runtime.remove":
			if failRemove {
				failRemove = false
				return errors.New("runtime removal unconfirmed")
			}
		}
		return nil
	})
	requireOK(t, r.Pause(ctx, r.id))
	resumeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.Resume(resumeCtx, r.id) }()
	receive(t, entered)
	if err := r.Destroy(ctx, r.id); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	if err := r.Resume(ctx, r.id); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	if err := r.Pause(ctx, r.id); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatal(err)
	}
	close(release)
	if err := receive(t, done); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	r.check(t, sandbox.RecoveryRequired, true, sandbox.Resources{})
	snapshotCount(t, r.disk, 1)
	requireOK(t, r.Resume(ctx, r.id))
	r.check(t, sandbox.Running, true, sandbox.Resources{})
	requireOK(t, r.Destroy(ctx, r.id))
	r.check(t, sandbox.Terminated, false, spec.Resources)
}

func TestSnapshotPartialCaptureRollsBack(t *testing.T) {
	ctx := context.Background()
	realCP, err := exec.LookPath("cp")
	requireOK(t, err)
	bin := t.TempDir()
	copier := filepath.Join(bin, "cp")
	requireOK(t, os.Symlink(realCP, copier))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	r := newSnapshotRig(t, nil)
	original := fake.GuestState{PC: 321, Memory: [64]byte{22, 33}}
	requireOK(t, r.vm.SetGuestState(r.id, original))
	requireOK(t, os.Remove(copier))
	writeFile(t, copier, "#!/bin/sh\nprintf partial > \"$4\"\nexit 1\n", 0700)
	if err := r.Pause(ctx, r.id); err == nil {
		t.Fatal("accepted partial capture")
	}
	r.check(t, sandbox.Running, true, sandbox.Resources{})
	snapshotCount(t, r.disk, 0)
	got, err := r.vm.GuestState(r.id)
	if err != nil || got != original {
		t.Fatalf("failed capture: state=%v err=%v", got, err)
	}
	requireOK(t, os.Remove(copier))
	requireOK(t, os.Symlink(realCP, copier))
	requireOK(t, r.Pause(ctx, r.id))
	requireOK(t, r.Resume(ctx, r.id))
	got, err = r.vm.GuestState(r.id)
	if err != nil || got != original {
		t.Fatalf("retried capture: state=%v err=%v", got, err)
	}
}
