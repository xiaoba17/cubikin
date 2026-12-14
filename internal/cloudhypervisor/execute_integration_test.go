//go:build linux

package cloudhypervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
)

// Opt-in: boots a real Cloud Hypervisor VM using an agent-equipped ext4 image.
func TestCloudExecuteIntegration(t *testing.T) {
	root := os.Getenv("CUBIKIN_KVM_ROOT")
	if root == "" {
		t.Skip("set CUBIKIN_KVM_ROOT, CUBIKIN_VMM and CUBIKIN_KERNEL for the real VM test")
	}
	disk, err := filestorage.New(root, filestorage.Copy)
	requireOK(t, err)
	rt, err := New(os.Getenv("CUBIKIN_VMM"), os.Getenv("CUBIKIN_KERNEL"), disk)
	requireOK(t, err)
	spec := sandbox.Spec{Template: "busybox", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	m, err := sandbox.NewManager(spec.Resources, disk, rt)
	requireOK(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	sb, err := m.Create(ctx, spec)
	requireOK(t, err)
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 12*time.Second)
		defer stop()
		if err := m.Destroy(c, sb.ID); err != nil {
			t.Error(err)
		}
	})
	run := func(script string) sandbox.JobResult {
		t.Helper()
		result, err := m.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-c", script}, Timeout: 8 * time.Second})
		requireOK(t, err)
		return result
	}
	proof := run(`/bin/busybox cat /cubikin-boot-id; echo guest-stderr >&2; exit 7`)
	if proof.Status != sandbox.JobExited || proof.ExitCode == nil || *proof.ExitCode != 7 || strings.TrimSpace(proof.Stdout) != sb.ID || proof.Stderr != "guest-stderr\n" {
		t.Fatalf("guest proof: %+v", proof)
	}
	t.Logf("Guest rootfs ID matches %s, stdout/stderr separated, exit=7", sb.ID)
	trunc, err := m.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-c", "printf abcdef; printf uvwxyz >&2"}, OutputLimit: 3})
	requireOK(t, err)
	if trunc.Stdout != "abc" || trunc.Stderr != "uvw" || !trunc.StdoutTruncated || !trunc.StderrTruncated {
		t.Fatalf("stream limits: %+v", trunc)
	}
	sig := run("kill -TERM $$")
	if sig.Status != sandbox.JobSignaled || sig.Signal != "SIGTERM" {
		t.Fatalf("signal status: %+v", sig)
	}
	timeout, err := m.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "/bin/busybox", Args: []string{"sleep", "300"}, Timeout: 300 * time.Millisecond})
	if !errors.Is(err, context.DeadlineExceeded) || timeout.Status != sandbox.JobTimedOut {
		t.Fatalf("guest timeout: %+v, %v", timeout, err)
	}

	startTree := func(c context.Context, tag string) <-chan sandbox.JobOutcome {
		t.Helper()
		// /proc was mounted by the Guest init, so these are Guest-wide PIDs,
		// observable from the independent verification command below.
		script := fmt.Sprintf(`read p rest </proc/self/stat; echo "$p" >/%[1]s-parent
/bin/sh -c 'read p rest </proc/self/stat; echo "$p" >/%[1]s-child; exec /bin/busybox sleep 300' &
wait`, tag)
		done := make(chan sandbox.JobOutcome, 1)
		go func() {
			result, err := m.Execute(c, sb.ID, sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-c", script}})
			done <- sandbox.JobOutcome{Result: result, Err: err}
		}()
		check := run(fmt.Sprintf(`while [ ! -s /%[1]s-child ]; do /bin/busybox sleep 0.05; done
read p </%[1]s-parent; read c </%[1]s-child
test -d /proc/$p && test -d /proc/$c && echo "$p $c"`, tag))
		if check.ExitCode == nil || *check.ExitCode != 0 || len(strings.Fields(check.Stdout)) != 2 {
			t.Fatalf("tree did not start: %+v", check)
		}
		t.Logf("%s: live Guest parent and child PIDs %s", tag, strings.TrimSpace(check.Stdout))
		return done
	}
	userCtx, userCancel := context.WithCancel(ctx)
	defer userCancel()
	first := startTree(userCtx, "cancel")
	userCancel()
	canceled := receive(t, first)
	if !errors.Is(canceled.Err, context.Canceled) || canceled.Result.JobID == "" {
		t.Fatalf("caller cancellation: %+v", canceled)
	}
	after := run(`read p </cancel-parent; read c </cancel-child
while [ -d /proc/$p ] || [ -d /proc/$c ]; do /bin/busybox sleep 0.05; done
echo "both gone; guest still running"`)
	if after.ExitCode == nil || *after.ExitCode != 0 || after.Stdout != "both gone; guest still running\n" {
		t.Fatalf("post-cancel: %+v", after)
	}
	t.Log(strings.TrimSpace(after.Stdout))

	last := startTree(ctx, "destroy")
	racingCtx, racingCancel := context.WithCancel(ctx)
	defer racingCancel()
	racing := startTree(racingCtx, "race")
	vm := rt.lookup(sb.ID)
	hostPID := vm.cmd.Process.Pid
	gate := make(chan struct{})
	destroyed := make(chan error, 1)
	go func() { <-gate; destroyed <- m.Destroy(ctx, sb.ID) }()
	go func() { <-gate; racingCancel() }()
	close(gate)
	requireOK(t, receive(t, destroyed))
	raced := receive(t, racing)
	if raced.Result.JobID == "" || (!errors.Is(raced.Err, context.Canceled) && !errors.Is(raced.Err, sandbox.ErrSandboxClosing)) {
		t.Fatalf("concurrent cancellation and Destroy: %+v", raced)
	}
	stopped := receive(t, last)
	if stopped.Result.Status != sandbox.JobCanceled || !errors.Is(stopped.Err, sandbox.ErrSandboxClosing) {
		t.Fatalf("destroy job: %+v", stopped)
	}
	for _, path := range []string{filepath.Join("/proc", strconv.Itoa(hostPID)), vm.dir, filepath.Dir(disk.RootFSPath(sb.ID))} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("resource %s: %v", path, err)
		}
	}
	if m.Available() != spec.Resources {
		t.Fatalf("budget %+v", m.Available())
	}
	t.Logf("Destroy: active jobs drained during concurrent cancel/Destroy, VMM PID %d, socket directory and volume gone, budget=%+v", hostPID, m.Available())
}
