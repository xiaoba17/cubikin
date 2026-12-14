//go:build linux

package cloudhypervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
)

// Runtime boots a trusted Linux guest from FileStorage's private
// volume. Cold boot uses the serial handshake; restore verifies a fresh reply
// from the guest agent on the new vsock endpoint.
// Manager serializes lifecycle operations on each ID.
type Runtime struct {
	mu             sync.Mutex
	vms            map[string]*chVM
	binary, kernel string
	storage        *filestorage.Store
}

type chVM struct {
	spec       sandbox.Spec
	dir        string
	restoreDir string // per-attempt config and read-only references to captured VMM state
	cmd        *exec.Cmd
	done       chan struct{}
	exitErr    error // set before done closes
}

func New(binary, kernel string, storage *filestorage.Store) (*Runtime, error) {
	if storage == nil {
		return nil, errors.New("file storage is required")
	}
	binary, err := exec.LookPath(binary)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(kernel)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("kernel must be a regular file")
	}
	return &Runtime{vms: make(map[string]*chVM), binary: binary, kernel: kernel, storage: storage}, nil
}

func (r *Runtime) Create(ctx context.Context, id string, spec sandbox.Spec) error {
	if err := sandbox.ValidateStorageName(id); err != nil {
		return fmt.Errorf("%w: %w", sandbox.ErrRuntimeNotAcquired, err)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", sandbox.ErrRuntimeNotAcquired, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.vms[id] != nil {
		return fmt.Errorf("%w: %w", sandbox.ErrRuntimeNotAcquired, sandbox.ErrAlreadyExists)
	}
	dir, err := r.storage.RuntimeDir(id)
	if err != nil {
		return fmt.Errorf("%w: %w", sandbox.ErrRuntimeNotAcquired, err)
	}
	r.vms[id] = &chVM{dir: dir, spec: spec, done: make(chan struct{})}
	return nil
}

func (r *Runtime) lookup(id string) *chVM {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.vms[id]
}

// ExitSignal is queried after WaitReady. A closed signal still leaves a
// runtime record and working disk to be cleaned by Destroy.
func (r *Runtime) ExitSignal(id string) <-chan struct{} {
	if vm := r.lookup(id); vm != nil {
		return vm.done
	}
	return nil
}

func (r *Runtime) HasRuntime(ctx context.Context, id string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return r.lookup(id) != nil, nil
}

func (r *Runtime) Start(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	vm := r.lookup(id)
	if vm == nil {
		return sandbox.ErrNotFound
	}
	if vm.cmd != nil {
		return sandbox.ErrBusy
	}
	serial := filepath.Join(vm.dir, "guest.log")
	f, err := os.OpenFile(serial, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	log, err := os.Create(filepath.Join(vm.dir, "vmm.log"))
	if err != nil {
		return err
	}
	defer log.Close()
	disk := r.storage.RootFSPath(id)
	args := []string{"--kernel", r.kernel, "--cpus", "boot=" + strconv.Itoa(vm.spec.CPU),
		"--memory", fmt.Sprintf("size=%dM", vm.spec.MemoryMiB), "--disk", "path=" + disk + ",image_type=raw",
		"--vsock", "cid=3,socket=" + filepath.Join(vm.dir, "exec.sock"),
		"--serial", "file=" + serial, "--console", "off", "--cmdline",
		"console=ttyS0 root=/dev/vda rootfstype=ext4 rw rootwait init=/sbin/init cubikin.id=" + id}
	if vm.restoreDir != "" {
		args = []string{"--restore", "source_url=" + fileURL(vm.restoreDir) + ",memory_restore_mode=copy,resume=true"}
	}
	args = append(args, "--api-socket", filepath.Join(vm.dir, "api.sock"))
	cmd := exec.Command(r.binary, args...)
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		return err
	}
	vm.cmd = cmd
	go func() { vm.exitErr = cmd.Wait(); close(vm.done) }()
	return nil
}

func logTail(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	const limit = 8192
	b, err := io.ReadAll(io.NewSectionReader(f, max(0, info.Size()-limit), limit))
	return string(b), err
}

// GuestProof returns the full line emitted by guest PID 1 after its write and sync.
func (r *Runtime) GuestProof(id string) (string, error) {
	vm := r.lookup(id)
	if vm == nil {
		return "", sandbox.ErrNotFound
	}
	out, err := logTail(filepath.Join(vm.dir, "guest.log"))
	if err != nil {
		return "", err
	}
	lines := strings.Split(out, "\n")
	for _, line := range lines[:len(lines)-1] {
		line = strings.TrimSuffix(line, "\r")
		if strings.HasPrefix(line, "CUBIKIN_READY "+id+" kernel=") && strings.HasSuffix(line, " root_write=ok") {
			return line, nil
		}
	}
	return "", nil
}

func (r *Runtime) WaitReady(ctx context.Context, id string) error {
	vm := r.lookup(id)
	if vm == nil || vm.cmd == nil {
		return sandbox.ErrNotRunning
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var probeErr error
	for {
		select {
		case <-vm.done:
			log, _ := logTail(filepath.Join(vm.dir, "vmm.log"))
			return fmt.Errorf("VMM exited before ready (%v): %s", vm.exitErr, log)
		case <-ctx.Done():
			serial, _ := logTail(filepath.Join(vm.dir, "guest.log"))
			log, _ := logTail(filepath.Join(vm.dir, "vmm.log"))
			return fmt.Errorf("%w: last readiness probe: %v; VMM: %s; guest: %s", ctx.Err(), probeErr, log, serial)
		case <-ticker.C:
			if vm.restoreDir != "" {
				// Restoring RAM does not rerun PID 1 or print its boot banner.
				// A fresh request must complete through this attempt's own vsock.
				probeErr = r.guestCheck(ctx, id, false)
				if probeErr == nil {
					return nil
				}
				continue
			}
			line, err := r.GuestProof(id)
			if err != nil {
				return err
			}
			if line != "" {
				return nil
			}
		}
	}
}

func (r *Runtime) Stop(ctx context.Context, id string) error {
	vm := r.lookup(id)
	if vm == nil || vm.cmd == nil {
		return nil
	}
	// Disposable guests: ensure VMM exit before allowing volume deletion.
	if err := vm.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-vm.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) RemoveRuntime(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	vm := r.vms[id]
	if vm == nil {
		return nil
	}
	if vm.cmd != nil {
		select {
		case <-vm.done:
		default:
			return sandbox.ErrBusy
		}
	}
	if err := os.RemoveAll(vm.dir); err != nil {
		return err
	}
	delete(r.vms, id)
	return nil
}
