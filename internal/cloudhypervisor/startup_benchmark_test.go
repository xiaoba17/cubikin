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
)

// These timestamps are written synchronously by Manager.Create on one instance.
type startupStore struct {
	*filestorage.Store
	begin, end time.Time
}

func (s *startupStore) Prepare(ctx context.Context, id, template string) error {
	s.begin = time.Now()
	err := s.Store.Prepare(ctx, id, template)
	s.end = time.Now()
	return err
}

type startupBackend interface {
	sandbox.Runtime
	sandbox.Executor
	sandbox.SnapshotRuntime
}

type startupRuntime struct {
	startupBackend
	waitBegin time.Time
}

func (r *startupRuntime) WaitReady(ctx context.Context, id string) error {
	r.waitBegin = time.Now()
	return r.startupBackend.WaitReady(ctx, id)
}

// BenchmarkGuestStartup measures one cold boot and one successful guest command.
// Use -benchtime=1x -count=N to retain each observation separately.
func BenchmarkGuestStartup(b *testing.B) {
	root := os.Getenv("CUBIKIN_KVM_ROOT")
	if root == "" {
		b.Skip("set CUBIKIN_KVM_ROOT, CUBIKIN_VMM and CUBIKIN_KERNEL on a KVM host")
	}
	disk, err := filestorage.New(root, filestorage.Copy)
	if err != nil {
		b.Fatal(err)
	}
	runtime, err := New(os.Getenv("CUBIKIN_VMM"), os.Getenv("CUBIKIN_KERNEL"), disk)
	if err != nil {
		b.Fatal(err)
	}
	store := &startupStore{Store: disk}
	rt := &startupRuntime{startupBackend: runtime}
	spec := sandbox.Spec{Template: "busybox", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	manager, err := sandbox.NewManager(spec.Resources, store, rt)
	if err != nil {
		b.Fatal(err)
	}
	cleanup := func(id string) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := manager.Destroy(ctx, id); err != nil {
			b.Fatalf("destroy %s: %v", id, err)
		}
		live, runtimeErr := rt.HasRuntime(ctx, id)
		volume, volumeErr := store.HasVolume(ctx, id)
		if live || volume || runtimeErr != nil || volumeErr != nil || manager.Available() != spec.Resources {
			b.Fatalf("cleanup %s: runtime=%v (%v), volume=%v (%v), budget=%+v", id, live, runtimeErr, volume, volumeErr, manager.Available())
		}
	}
	task := sandbox.TaskSpec{Name: "/bin/busybox", Args: []string{"cat", "/cubikin-boot-id"}}
	var admit, prepare, launch, wait, command, toReady, total time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		start := time.Now()
		sb, err := manager.Create(ctx, spec)
		ready := time.Now()
		if err != nil {
			cancel()
			b.StopTimer()
			var failed *sandbox.CreateError
			if errors.As(err, &failed) && failed.SandboxID != "" {
				cleanup(failed.SandboxID)
			}
			b.Fatal(err)
		}
		result, execErr := manager.Execute(ctx, sb.ID, task)
		end := time.Now()
		b.StopTimer()
		cancel()
		cleanup(sb.ID)
		if execErr != nil || result.Status != sandbox.JobExited || result.ExitCode == nil || *result.ExitCode != 0 || result.Stdout != sb.ID+"\n" || result.Stderr != "" {
			b.Fatalf("first command on %s: %+v, error=%v", sb.ID, result, execErr)
		}
		admit += store.begin.Sub(start)
		prepare += store.end.Sub(store.begin)
		launch += rt.waitBegin.Sub(store.end)
		wait += ready.Sub(rt.waitBegin)
		command += end.Sub(ready)
		toReady += ready.Sub(start)
		total += end.Sub(start)
		if i+1 < b.N {
			b.StartTimer()
		}
	}
	for unit, elapsed := range map[string]time.Duration{
		"ns/pre-prepare": admit, "ns/rootfs": prepare, "ns/vmm-launch": launch,
		"ns/wait-ready": wait, "ns/first-command": command, "ns/to-ready": toReady,
		"ns/op": total,
	} {
		b.ReportMetric(float64(elapsed.Nanoseconds())/float64(b.N), unit)
	}
}
