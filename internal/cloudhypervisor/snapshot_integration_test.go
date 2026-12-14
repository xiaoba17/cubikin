//go:build linux

package cloudhypervisor

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
)

// This wrapper only injects a failure after the real VMM and guest-agent
// readiness check. Create, capture, restore, execution and cleanup are real.
type readyFault struct {
	*Runtime
	afterReady func(context.Context, string) error
}

func (r *readyFault) WaitReady(ctx context.Context, id string) error {
	if err := r.Runtime.WaitReady(ctx, id); err != nil {
		return err
	}
	if r.afterReady != nil {
		f := r.afterReady
		r.afterReady = nil
		return f(ctx, id)
	}
	return nil
}

// The two user values live on different filesystems. /ramcheck is mounted
// as tmpfs entirely inside this guest. A cold boot loses its mount and bytes.
const readPair = `/bin/busybox sync && echo 3 >/proc/sys/vm/drop_caches && /bin/busybox grep -q ' /ramcheck tmpfs ' /proc/mounts && /bin/busybox cat /ramcheck/value /disk-value /proc/sys/kernel/random/boot_id`
const changePair = `set -e; /bin/busybox cat /proc/sys/kernel/random/uuid >/ramcheck/value; /bin/busybox cat /proc/sys/kernel/random/uuid >/disk-value; /bin/busybox sync; ` + readPair

// Observe which immutable artifact the Manager saves for this pause attempt.
type captureStore struct {
	*filestorage.Store
	privateDir string
}

func (s *captureStore) Save(ctx context.Context, point sandbox.SnapshotRecord, capture func(string) ([]byte, error)) error {
	return s.Store.Save(ctx, point, func(dir string) ([]byte, error) {
		if point.Private {
			s.privateDir = dir
		}
		return capture(dir)
	})
}

func artifactDigest(t *testing.T, dir string) [32]byte {
	t.Helper()
	h := sha256.New()
	for _, name := range []string{"config.json", "state.json", "memory-ranges", "rootfs.img", "manifest.json"} {
		f, err := os.Open(filepath.Join(dir, name))
		requireOK(t, err)
		_, err = io.Copy(h, f)
		f.Close()
		requireOK(t, err)
	}
	var d [32]byte
	copy(d[:], h.Sum(nil))
	return d
}

func TestCloudSnapshotResumeRetry(t *testing.T) {
	root := os.Getenv("CUBIKIN_KVM_ROOT")
	if root == "" {
		t.Skip("requires a KVM host and busybox template")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
	defer cancel()
	disk, err := filestorage.New(root, filestorage.Copy)
	requireOK(t, err)
	backend, err := New(os.Getenv("CUBIKIN_VMM"), os.Getenv("CUBIKIN_KERNEL"), disk)
	requireOK(t, err)
	rt := &readyFault{Runtime: backend}
	capacity := sandbox.Resources{CPU: 2, MemoryMiB: 1024}
	one := sandbox.Resources{CPU: 1, MemoryMiB: 512}
	store := &captureStore{Store: disk}
	manager, err := sandbox.NewManager(capacity, store, rt)
	requireOK(t, err)
	create, err := manager.Create(ctx, sandbox.Spec{Template: "busybox", Resources: one})
	requireOK(t, err)
	id := create.ID
	cleanup := func(id string) {
		t.Cleanup(func() {
			c, stop := context.WithTimeout(context.Background(), 12*time.Second)
			defer stop()
			if err := manager.Destroy(c, id); err != nil {
				t.Error(err)
			}
		})
	}
	cleanup(id)
	shell := func(id, script string) string {
		t.Helper()
		result, err := manager.Execute(ctx, id, sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-c", script}, Timeout: 6 * time.Second})
		if err != nil || result.ExitCode == nil || *result.ExitCode != 0 {
			t.Fatalf("guest %s: %+v, %v", id, result, err)
		}
		return result.Stdout
	}
	first := shell(id, `set -e; /bin/busybox mkdir /ramcheck; /bin/busybox mount -t tmpfs tmpfs /ramcheck; `+changePair)
	if len(strings.Fields(first)) != 3 {
		t.Fatal(first)
	}
	snapshotID, err := sandbox.NewID()
	requireOK(t, err)
	explicit, err := manager.Snapshot(ctx, id, snapshotID)
	requireOK(t, err)
	t.Cleanup(func() {
		if err := manager.DeleteSnapshot(context.Background(), explicit.ID); err != nil {
			t.Error(err)
		}
	})
	second := shell(id, changePair)
	branch, err := manager.CreateFromSnapshot(ctx, explicit.ID)
	requireOK(t, err)
	cleanup(branch.ID)
	if got := shell(branch.ID, readPair); got != first {
		t.Fatalf("branch: %q want %q", got, first)
	}
	requireOK(t, manager.DeleteSnapshot(ctx, explicit.ID))
	if changed := shell(branch.ID, changePair); changed == first || shell(id, readPair) != second {
		t.Fatal("branch isolation failed")
	}
	requireOK(t, manager.Destroy(ctx, branch.ID))
	t.Logf("explicit capture: source %s and branch %s have independent RAM and ext4 writes", id, branch.ID)

	originalVM := backend.lookup(id)
	requireOK(t, manager.Pause(ctx, id))
	artifact := store.privateDir
	if artifact == "" {
		t.Fatal("missing private pause artifact")
	}
	digest := artifactDigest(t, artifact)
	// Independent read of the immutable backing image, outside Guest RAM.
	onDisk, err := exec.Command("debugfs", "-R", "cat /disk-value", filepath.Join(artifact, "rootfs.img")).Output()
	requireOK(t, err)
	if strings.TrimSpace(string(onDisk)) != strings.Fields(second)[1] {
		t.Fatalf("ext4 capture contains %q, want disk UUID from %q", onDisk, second)
	}
	checkPaused := func() {
		t.Helper()
		s, err := manager.Get(id)
		requireOK(t, err)
		live, err := rt.HasRuntime(ctx, id)
		requireOK(t, err)
		if s.State != sandbox.Paused || live || manager.Available() != one {
			t.Fatalf("state=%s live=%t available=%v", s.State, live, manager.Available())
		}
		checkVolume(t, disk, id, false)
	}
	checkPaused()
	injected := errors.New("injected readiness failure")
	var failedVM *chVM
	rt.afterReady = func(c context.Context, target string) error {
		failedVM = backend.lookup(target)
		jobID, err := sandbox.NewID()
		if err != nil {
			return err
		}
		run := backend.StartJob(c, sandbox.TaskRequest{JobID: jobID, SandboxID: target, Spec: sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-c", `set -e; echo failed-RAM >/ramcheck/value; echo failed-disk >/disk-value; /bin/busybox sync; ` + readPair}, OutputLimit: 256}})
		o := <-run.Outcome
		<-run.Reaped
		if o.Err != nil || o.Result.ExitCode == nil || *o.Result.ExitCode != 0 || !strings.HasPrefix(o.Result.Stdout, "failed-RAM\nfailed-disk\n") {
			return fmt.Errorf("first restored guest mutation failed: %+v", o)
		}
		return injected
	}
	if err := manager.Resume(ctx, id); !errors.Is(err, injected) {
		t.Fatalf("first Resume: %v", err)
	}
	checkPaused()
	if failedVM == nil || digest != artifactDigest(t, artifact) {
		t.Fatal("lost or modified recovery point")
	}
	for _, vm := range []*chVM{originalVM, failedVM} {
		select {
		case <-vm.done:
		default:
			t.Fatal("VMM has not exited")
		}
		if _, err := os.Stat(vm.dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("leftover runtime dir %s: %v", vm.dir, err)
		}
	}
	t.Logf("Pause / failed Resume: original VMM PID %d and failed PID %d reaped; recovery SHA256 %x unchanged; available=%+v", originalVM.cmd.Process.Pid, failedVM.cmd.Process.Pid, digest, manager.Available())
	requireOK(t, manager.Resume(ctx, id))
	if got := shell(id, readPair); got != second {
		t.Fatalf("retry: got %q want %q", got, second)
	}
	if manager.Available() != one {
		t.Fatal("resume charged budget again")
	}
	if _, err := os.Stat(artifact); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("private recovery point still present", err)
	}
	t.Logf("second Resume: same instance %s, fresh VMM PID %d, restored tmpfs/disk/boot_id=%v", id, backend.lookup(id).cmd.Process.Pid, strings.Fields(second))
	requireOK(t, manager.Destroy(ctx, id))
	if manager.Available() != capacity {
		t.Fatalf("final budget: %+v", manager.Available())
	}
	checkVolume(t, disk, id, false)
}
