package filestorage

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

var spec = sandbox.Spec{Template: "python", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}

// Observe the ID chosen by Manager before it asks the real store to prepare it.
type observedStore struct {
	*Store
	beforePrepare func(string)
}

func (s observedStore) Prepare(ctx context.Context, id, template string) error {
	s.beforePrepare(id)
	return s.Store.Prepare(ctx, id, template)
}

func createFailure(t *testing.T, err error, stage string, cause error) *sandbox.CreateError {
	t.Helper()
	var ce *sandbox.CreateError
	if !errors.As(err, &ce) || ce.Stage != stage || !errors.Is(ce, cause) {
		t.Fatalf("create error = %v; want stage %q, cause %v", err, stage, cause)
	}
	return ce
}

func newDisk(t *testing.T, mode CloneMode) *Store {
	t.Helper()
	s, err := New(t.TempDir(), mode)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, s.templatePath(spec.Template), "template data", 0400)
	return s
}

func diskManager(t *testing.T, s sandbox.Storage, capacity sandbox.Resources) *sandbox.Manager {
	t.Helper()
	m, err := sandbox.NewManager(capacity, s, fake.NewRuntime(nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func writeFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func checkFile(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || string(data) != want {
		t.Fatalf("ReadFile(%q) = %q, %v; want %q", path, data, err, want)
	}
}

func checkVolume(t *testing.T, s *Store, id string, want bool) {
	t.Helper()
	got, err := s.HasVolume(context.Background(), id)
	if err != nil || got != want {
		t.Fatalf("HasVolume(%q) = %v, %v; want %v", id, got, err, want)
	}
}

// Probe separately so a failure in Prepare cannot be mistaken for a missing
// filesystem feature. Fail the test on unexpected errors (e.g. ENOSPC).
func reflinkAvailable(t testing.TB, s *Store) bool {
	t.Helper()
	dst := filepath.Join(s.root, "volumes", ".probe")
	cmd := exec.Command("cp", "--reflink=always", "--", s.templatePath(spec.Template), dst)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err == nil {
		if err := os.Remove(dst); err != nil {
			t.Fatal(err)
		}
		return true
	}
	if strings.Contains(string(out), "Operation not supported") || strings.Contains(string(out), "Invalid cross-device link") {
		t.Logf("reflink unavailable on the test filesystem: %s", out)
		return false
	}
	t.Fatalf("reflink probe: %v: %s", err, out)
	return false
}

func TestFileStorageIsolation(t *testing.T) {
	for _, mode := range []CloneMode{Copy, Reflink} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := context.Background()
			s := newDisk(t, mode)
			capacity := sandbox.Resources{CPU: 2, MemoryMiB: 1024}
			m := diskManager(t, s, capacity)
			if mode == Reflink && !reflinkAvailable(t, s) {
				_, err := m.Create(ctx, spec)
				var ce *sandbox.CreateError
				if !errors.As(err, &ce) || ce.Stage != "prepare volume" || ce.CleanupErr != nil || m.Available() != capacity {
					t.Fatalf("required reflink: %v, budget %v", err, m.Available())
				}
				checkVolume(t, s, ce.SandboxID, false)
				t.Log("verified strict reflink failure and rollback")
				return
			}
			a, err := m.Create(ctx, spec)
			if err != nil {
				t.Fatal(err)
			}
			b, err := m.Create(ctx, spec)
			if err != nil {
				t.Fatal(err)
			}
			aPath := filepath.Join(s.volumeDir(a.ID), "rootfs.img")
			bPath := filepath.Join(s.volumeDir(b.ID), "rootfs.img")
			checkFile(t, aPath, "template data")
			writeFile(t, aPath, "modified A", 0600)
			checkFile(t, bPath, "template data")
			checkFile(t, s.templatePath(spec.Template), "template data")
			if err := m.Destroy(ctx, a.ID); err != nil {
				t.Fatal(err)
			}
			checkVolume(t, s, a.ID, false)
			checkFile(t, bPath, "template data")
			writeFile(t, bPath, "modified B", 0600)
			if err := m.Destroy(ctx, b.ID); err != nil {
				t.Fatal(err)
			}
			if err := s.RemoveVolume(ctx, b.ID); err != nil || m.Available() != capacity {
				t.Fatalf("repeat removal: %v, budget %v", err, m.Available())
			}
		})
	}
}

func TestFileStorageCollisionProtectsOldVolume(t *testing.T) {
	ctx := context.Background()
	s := newDisk(t, "")
	var image string
	wrapped := observedStore{s, func(id string) {
		if err := s.Prepare(ctx, id, spec.Template); err != nil {
			t.Fatal(err)
		}
		image = s.RootFSPath(id)
		writeFile(t, image, "older instance", 0600)
	}}
	m := diskManager(t, wrapped, spec.Resources)
	_, err := m.Create(ctx, spec)
	ce := createFailure(t, err, "prepare volume", sandbox.ErrAlreadyExists)
	if !errors.Is(err, sandbox.ErrVolumeNotAcquired) || ce.CleanupErr != nil || m.Available() != spec.Resources {
		t.Fatalf("collision: %v, budget %v", err, m.Available())
	}
	if err := m.Destroy(ctx, ce.SandboxID); err != nil {
		t.Fatal(err)
	}
	checkFile(t, image, "older instance")
}

func TestFileStorageNamesAndTemplates(t *testing.T) {
	s := newDisk(t, Copy)
	ctx := context.Background()
	if err := os.Symlink(s.templatePath(spec.Template), s.templatePath("link")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"../python", "/tmp/python", ".", "..", "link", ""} {
		if err := s.CheckTemplate(ctx, name); !errors.Is(err, sandbox.ErrInvalidSpec) {
			t.Fatalf("CheckTemplate(%q) = %v", name, err)
		}
	}
	if err := s.RemoveVolume(ctx, "../templates"); !errors.Is(err, sandbox.ErrInvalidSpec) {
		t.Fatalf("unsafe ID: %v", err)
	}
	if err := os.Symlink(filepath.Join(s.root, "templates"), s.volumeDir("link")); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveVolume(ctx, "link"); err == nil {
		t.Fatal("accepted symlink volume directory")
	}
	m := diskManager(t, s, spec.Resources)
	_, err := m.Create(ctx, sandbox.Spec{Template: "absent", Resources: spec.Resources})
	ce := createFailure(t, err, "template", sandbox.ErrTemplateNotFound)
	if ce.SandboxID != "" || m.Available() != spec.Resources {
		t.Fatal(ce)
	}
}

func TestFileStoragePartialCopyFailure(t *testing.T) {
	s := newDisk(t, Copy)
	// Inject a copier failure after writing real bytes, without filling the host disk.
	s.cp = filepath.Join(t.TempDir(), "cp")
	writeFile(t, s.cp, "#!/bin/sh\nprintf partial > \"$4\"\necho 'No space left on device' >&2\nexit 1\n", 0700)
	m := diskManager(t, s, spec.Resources)
	_, err := m.Create(context.Background(), spec)
	var ce *sandbox.CreateError
	if !errors.As(err, &ce) || ce.CleanupErr != nil || !strings.Contains(err.Error(), "No space left on device") || m.Available() != spec.Resources {
		t.Fatalf("partial copy: %v, budget %v", err, m.Available())
	}
	checkVolume(t, s, ce.SandboxID, false)
	checkFile(t, s.templatePath(spec.Template), "template data")
}

func TestFileStorageCancelAndRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := newDisk(t, Copy)
	s.cp = filepath.Join(t.TempDir(), "cp")
	// exec keeps the same PID as the shell. The marker is written only after a
	// real partial image exists, so cancellation never relies on copy timing.
	writeFile(t, s.cp, "#!/bin/sh\nprintf partial > \"$4\"\nprintf '%s' \"$$\" > \"$4.pid\"\nexec sleep 60\n", 0700)
	ids := make(chan string, 1)
	m := diskManager(t, observedStore{s, func(id string) { ids <- id }}, spec.Resources)
	done := make(chan error, 1)
	go func() {
		_, err := m.Create(ctx, spec)
		done <- err
	}()
	var dir string
	select {
	case id := <-ids:
		dir = s.volumeDir(id)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	marker := filepath.Join(dir, ".rootfs.tmp.pid")
	var pid int
	for pid <= 0 {
		data, err := os.ReadFile(marker)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		pid, _ = strconv.Atoi(string(data))
		select {
		case <-ctx.Done():
			t.Fatal("copier did not start")
		case <-time.After(time.Millisecond):
		}
	}
	checkFile(t, filepath.Join(dir, ".rootfs.tmp"), "partial")
	if _, err := os.Stat(filepath.Join(dir, "rootfs.img")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial image published: %v", err)
	}
	cancel()
	var err error
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("create did not return after cancellation")
	}
	ce := createFailure(t, err, "prepare volume", context.Canceled)
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("copier PID %d was not reaped: %v", pid, err)
	}
	// An unexpected file obstructs rmdir. Cleanup must keep the reservation
	// until a retry succeeds, and must not recursively delete the obstruction.
	sb, err := m.Get(ce.SandboxID)
	if err != nil || sb.State != sandbox.CleanupPending || !errors.Is(ce.CleanupErr, syscall.ENOTEMPTY) || m.Available() != (sandbox.Resources{}) {
		t.Fatalf("pending cleanup: %+v, %v, %v, budget %v", sb, err, ce, m.Available())
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := m.Destroy(context.Background(), sb.ID); err != nil {
		t.Fatal(err)
	}
	checkVolume(t, s, sb.ID, false)
	if m.Available() != spec.Resources {
		t.Fatal(m.Available())
	}
}

func TestFileStorageConcurrentPrepare(t *testing.T) {
	ctx := context.Background()
	s := newDisk(t, Copy)
	start := make(chan struct{})
	result := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			result <- s.Prepare(ctx, "same", spec.Template)
		}()
	}
	close(start)
	first, second := <-result, <-result
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, sandbox.ErrVolumeNotAcquired) || !errors.Is(second, sandbox.ErrAlreadyExists) {
		t.Fatalf("concurrent ownership: %v, %v", first, second)
	}
	checkFile(t, filepath.Join(s.volumeDir("same"), "rootfs.img"), "template data")
}

// Report elapsed time for Prepare, the initial file sync, and the first
// 4 KiB write plus sync. Directory-entry durability is outside this benchmark.
func BenchmarkFileStorage(b *testing.B) {
	for _, mode := range []CloneMode{Copy, Reflink} {
		b.Run(string(mode), func(b *testing.B) {
			s, err := New(b.TempDir(), mode)
			if err != nil {
				b.Fatal(err)
			}
			data := make([]byte, 16<<20)
			if _, err := rand.Read(data); err != nil {
				b.Fatal(err)
			}
			template := s.templatePath(spec.Template)
			if err := os.WriteFile(template, data, 0600); err != nil {
				b.Fatal(err)
			}
			f, err := os.Open(template)
			if err != nil {
				b.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				f.Close()
				b.Fatal(err)
			}
			if err := f.Close(); err != nil {
				b.Fatal(err)
			}
			if mode == Reflink && !reflinkAvailable(b, s) {
				b.Skip("filesystem lacks reflink support")
			}

			var prepare, syncFile, firstWrite time.Duration
			ctx := context.Background()
			block := make([]byte, 4096)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := time.Now()
				if err := s.Prepare(ctx, "bench", spec.Template); err != nil {
					b.Fatal(err)
				}
				prepare += time.Since(start)
				f, err := os.OpenFile(filepath.Join(s.volumeDir("bench"), "rootfs.img"), os.O_RDWR, 0)
				if err != nil {
					b.Fatal(err)
				}
				start = time.Now()
				if err := f.Sync(); err != nil {
					f.Close()
					b.Fatal(err)
				}
				syncFile += time.Since(start)
				start = time.Now()
				if _, err := f.WriteAt(block, 0); err != nil {
					f.Close()
					b.Fatal(err)
				}
				if err := f.Sync(); err != nil {
					f.Close()
					b.Fatal(err)
				}
				firstWrite += time.Since(start)
				if err := f.Close(); err != nil {
					b.Fatal(err)
				}
				if err := s.RemoveVolume(ctx, "bench"); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(prepare.Nanoseconds())/float64(b.N), "ns/prepare")
			b.ReportMetric(float64(syncFile.Nanoseconds())/float64(b.N), "ns/file-sync")
			b.ReportMetric(float64(firstWrite.Nanoseconds())/float64(b.N), "ns/write+sync")
		})
	}
}
