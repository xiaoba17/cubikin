package sandbox_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

func runStep(t *testing.T, m *sandbox.Manager, id string, want int) {
	t.Helper()
	result, err := m.Execute(context.Background(), id, sandbox.TaskSpec{Name: "step"})
	if err != nil || result.Status != sandbox.JobExited || result.ExitCode == nil || *result.ExitCode != 0 || result.Stdout != fmt.Sprintf("step %d\n", want) {
		t.Fatalf("step %s: %+v, %v; want step %d", id, result, err, want)
	}
}

// All mutations in the workload go through Manager. Inspect both storage and
// runtime so a correct PC cannot hide a stale or incorrectly shared disk.
func checkProgress(t *testing.T, disk *testDisk, vm *fake.Runtime, id string, want int) {
	t.Helper()
	state, err := vm.GuestState(id)
	if err != nil || state.PC != uint64(want) || binary.LittleEndian.Uint64(state.Memory[:8]) != uint64(want) {
		t.Fatalf("guest %s: %+v, %v; want step %d", id, state, err, want)
	}
	var content strings.Builder
	content.WriteString("template data")
	for i := 1; i <= want; i++ {
		fmt.Fprintf(&content, "step %d\n", i)
	}
	checkFile(t, disk.RootFSPath(id), content.String())
}

func TestAcceptanceSnapshotBranches(t *testing.T) {
	ctx := context.Background()
	disk := newDisk(t)
	vm := fake.NewRuntime(nil, disk)
	capacity := sandbox.Resources{CPU: 2, MemoryMiB: 1024}
	m, err := sandbox.NewManager(capacity, disk, vm)
	requireOK(t, err)
	a, err := m.Create(ctx, spec)
	requireOK(t, err)
	runStep(t, m, a.ID, 1)
	runStep(t, m, a.ID, 2)
	snap, err := m.Snapshot(ctx, a.ID, "at-step-two")
	requireOK(t, err)
	runStep(t, m, a.ID, 3)

	b, err := m.CreateFromSnapshot(ctx, snap.ID)
	requireOK(t, err)
	if b.ID == a.ID || b.Spec != a.Spec || b.State != sandbox.Running || m.Available() != (sandbox.Resources{}) {
		t.Fatalf("branch=%+v, source=%+v, available=%v", b, a, m.Available())
	}
	checkProgress(t, disk, vm, b.ID, 2)
	runStep(t, m, b.ID, 3)
	runStep(t, m, b.ID, 4)
	checkProgress(t, disk, vm, a.ID, 3)
	requireOK(t, m.Destroy(ctx, a.ID))
	checkVolume(t, disk, a.ID, false)
	runStep(t, m, b.ID, 5)

	// The explicit capture is still a usable source after A and its original
	// template are gone. A second branch must again start at step two.
	requireOK(t, os.Remove(disk.templatePath()))
	c, err := m.CreateFromSnapshot(ctx, snap.ID)
	requireOK(t, err)
	checkProgress(t, disk, vm, c.ID, 2)
	requireOK(t, m.Destroy(ctx, c.ID))

	requireOK(t, m.Pause(ctx, b.ID))
	checkVolume(t, disk, b.ID, false)
	if m.Available() != spec.Resources {
		t.Fatalf("paused budget=%v", m.Available())
	}
	requireOK(t, m.Resume(ctx, b.ID))
	checkProgress(t, disk, vm, b.ID, 5)
	runStep(t, m, b.ID, 6)
	requireOK(t, m.Destroy(ctx, b.ID))
	requireOK(t, m.DeleteSnapshot(ctx, snap.ID))
	if _, err := m.CreateFromSnapshot(ctx, snap.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Fatal(err)
	}
	snapshotCount(t, disk, 0)
	volumes, err := os.ReadDir(filepath.Join(disk.root, "volumes"))
	if err != nil || len(volumes) != 0 || m.Available() != capacity {
		t.Fatalf("volumes=%v budget=%v err=%v", volumes, m.Available(), err)
	}
	for _, id := range []string{a.ID, b.ID, c.ID} {
		if live, err := vm.HasRuntime(ctx, id); live || err != nil {
			t.Fatalf("runtime %s: %v %v", id, live, err)
		}
	}
}

func TestAcceptanceSnapshotBudget(t *testing.T) {
	r := newSnapshotRig(t, nil)
	ctx := context.Background()
	snap, err := r.Snapshot(ctx, r.id, "one-slot")
	requireOK(t, err)
	requireOK(t, r.Pause(ctx, r.id))
	_, err = r.CreateFromSnapshot(ctx, snap.ID)
	ce := createFailure(t, err, "admit", sandbox.ErrCapacity)
	if ce.SandboxID != "" {
		t.Fatalf("failed admission got ID %q", ce.SandboxID)
	}
	r.check(t, sandbox.Paused, false, sandbox.Resources{})
	requireOK(t, r.Destroy(ctx, r.id))
	b, err := r.CreateFromSnapshot(ctx, snap.ID)
	requireOK(t, err)
	runStep(t, r.Manager, b.ID, 1)
	requireOK(t, r.Destroy(ctx, b.ID))
	requireOK(t, r.DeleteSnapshot(ctx, snap.ID))
	snapshotCount(t, r.disk, 0)
}

func TestAcceptanceCreateFailureKeepsSnapshot(t *testing.T) {
	ctx := context.Background()
	disk := newDisk(t)
	blocked := make(chan struct{})
	resume := make(chan struct{})
	attempt := 0
	vm := fake.NewRuntime(func(c context.Context, step, id string) error {
		if step == "runtime.ready" {
			attempt++
			if attempt == 2 {
				close(blocked)
				select {
				case <-resume:
					return injected
				case <-c.Done():
					return c.Err()
				}
			}
		}
		return nil
	}, disk)
	m, err := sandbox.NewManager(sandbox.Resources{CPU: 2, MemoryMiB: 1024}, disk, vm)
	requireOK(t, err)
	a, err := m.Create(ctx, spec)
	requireOK(t, err)
	runStep(t, m, a.ID, 1)
	snap, err := m.Snapshot(ctx, a.ID, "keep")
	requireOK(t, err)
	createCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := m.CreateFromSnapshot(createCtx, snap.ID); done <- err }()
	receive(t, blocked)
	if err := m.DeleteSnapshot(ctx, snap.ID); !errors.Is(err, sandbox.ErrBusy) {
		t.Fatalf("delete during restore=%v", err)
	}
	if got, err := m.GetSnapshot(snap.ID); err != nil || got != snap {
		t.Fatalf("snapshot during restore=%v, %v", got, err)
	}
	close(resume)
	ce := createFailure(t, receive(t, done), "restore snapshot", injected)
	checkVolume(t, disk, ce.SandboxID, false)
	if live, err := vm.HasRuntime(ctx, ce.SandboxID); live || err != nil || ce.CleanupErr != nil || m.Available() != spec.Resources {
		t.Fatalf("failed branch left resources: %v, %v, %+v, %v", live, err, ce, m.Available())
	}
	checkProgress(t, disk, vm, a.ID, 1)
	b, err := m.CreateFromSnapshot(ctx, snap.ID)
	requireOK(t, err)
	requireOK(t, m.DeleteSnapshot(ctx, snap.ID))
	runStep(t, m, b.ID, 2)
	checkProgress(t, disk, vm, a.ID, 1)
	requireOK(t, m.Destroy(ctx, a.ID))
	requireOK(t, m.Destroy(ctx, b.ID))
}

func TestAcceptanceConcurrentStep(t *testing.T) {
	ctx := context.Background()
	r := newSnapshotRig(t, nil)
	const n = 12
	start := make(chan struct{})
	done := make(chan string, n)
	for i := 0; i < n; i++ {
		go func() {
			<-start
			result, err := r.Execute(ctx, r.id, sandbox.TaskSpec{Name: "step"})
			if err != nil {
				t.Errorf("Execute: %v", err)
			}
			done <- result.Stdout
		}()
	}
	close(start)
	seen := make(map[string]bool)
	for i := 0; i < n; i++ {
		seen[receive(t, done)] = true
	}
	for i := 1; i <= n; i++ {
		if !seen[fmt.Sprintf("step %d\n", i)] {
			t.Fatalf("missing step %d: %v", i, seen)
		}
	}
	checkProgress(t, r.disk, r.vm, r.id, n)
	// Failing to stage a write must leave all three values unchanged.
	staged := filepath.Join(filepath.Dir(r.image()), ".rootfs.tmp")
	writeFile(t, staged, "occupied", 0600)
	if _, err := r.Execute(ctx, r.id, sandbox.TaskSpec{Name: "step"}); err == nil {
		t.Fatal("step unexpectedly succeeded")
	}
	checkProgress(t, r.disk, r.vm, r.id, n)
	requireOK(t, os.Remove(staged))
	runStep(t, r.Manager, r.id, n+1)
	requireOK(t, r.Destroy(ctx, r.id))
}

func TestAcceptanceRuntimeCollision(t *testing.T) {
	ctx := context.Background()
	disk := newDisk(t)
	vm := fake.NewRuntime(nil, disk)
	m, err := sandbox.NewManager(spec.Resources, disk, vm)
	requireOK(t, err)
	a, err := m.Create(ctx, spec)
	requireOK(t, err)
	snap, err := m.Snapshot(ctx, a.ID, "before-collision")
	requireOK(t, err)
	requireOK(t, m.Destroy(ctx, a.ID))
	// Simulate a runtime left in the backend outside this Manager's registry.
	const occupied = "occupied"
	requireOK(t, vm.Create(ctx, occupied, spec))
	requireOK(t, vm.Start(ctx, occupied))
	requireOK(t, vm.SetGuestState(occupied, fake.GuestState{PC: 99}))
	m.SetIDGeneratorForTest(func() (string, error) { return occupied, nil })
	_, err = m.CreateFromSnapshot(ctx, snap.ID)
	ce := createFailure(t, err, "restore snapshot", sandbox.ErrAlreadyExists)
	state, err := vm.GuestState(occupied)
	if err != nil || state.PC != 99 || ce.CleanupErr != nil || m.Available() != spec.Resources {
		t.Fatalf("collision state=%+v err=%v create=%v budget=%v", state, err, ce, m.Available())
	}
	checkVolume(t, disk, occupied, false)
	requireOK(t, vm.Stop(ctx, occupied))
	requireOK(t, vm.RemoveRuntime(ctx, occupied))
	requireOK(t, m.DeleteSnapshot(ctx, snap.ID))
}
