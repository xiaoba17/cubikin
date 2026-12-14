package filestorage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"cubikin/internal/sandbox"
)

// CloneMode selects the GNU cp operation used by Store. The zero value
// uses an independent copy. Reflink requires filesystem support.
type CloneMode string

const (
	Copy    CloneMode = "copy"
	Reflink CloneMode = "reflink"
)

// Store manages one private writable image per sandbox. Its root is
// controlled by one process. Template images must stay immutable during use.
type Store struct {
	managed     bool
	root        string
	cp          string
	reflinkFlag string
}

func New(root string, mode CloneMode) (*Store, error) {
	flag := "--reflink=never"
	switch mode {
	case "", Copy:
	case Reflink:
		flag = "--reflink=always"
	default:
		return nil, fmt.Errorf("unknown clone mode %q", mode)
	}
	if root == "" {
		return nil, errors.New("storage root is required")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	cp, err := exec.LookPath("cp")
	if err != nil {
		return nil, err
	}
	for _, dir := range []string{root, filepath.Join(root, "templates"), filepath.Join(root, "volumes"), filepath.Join(root, "snapshots")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		info, err := os.Lstat(dir)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("expected storage directory at %q", dir)
		}
	}
	return &Store{root: root, cp: cp, reflinkFlag: flag}, nil
}

func (s *Store) templatePath(name string) string {
	return filepath.Join(s.root, "templates", name+".img")
}

func (s *Store) volumeDir(id string) string {
	return filepath.Join(s.root, "volumes", id)
}

// RootFSPath returns the private disk for an instance whose ID has been validated.
func (s *Store) RootFSPath(id string) string {
	return filepath.Join(s.volumeDir(id), "rootfs.img")
}

func (s *Store) CheckTemplate(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := sandbox.ValidateStorageName(name); err != nil {
		return err
	}
	src := s.templatePath(name)
	info, err := os.Lstat(src)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %s", sandbox.ErrTemplateNotFound, name)
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: expected regular template file at %q", sandbox.ErrInvalidSpec, src)
	}
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	return f.Close()
}

func (s *Store) Prepare(ctx context.Context, id, template string) error {
	if err := sandbox.ValidateStorageName(id); err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	if err := s.CheckTemplate(ctx, template); err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	return s.prepareFrom(ctx, id, s.templatePath(template))
}

func (s *Store) prepareFrom(ctx context.Context, id, src string) error {
	dir := s.volumeDir(id)
	if err := os.Mkdir(dir, 0700); err != nil {
		if errors.Is(err, os.ErrExist) {
			err = fmt.Errorf("%w: %s", sandbox.ErrAlreadyExists, id)
		}
		return sandbox.VolumeNotAcquired(err)
	}
	if err := s.mark(dir); err != nil {
		return err
	}
	return s.copyImage(ctx, src, dir, 0600)
}

func (s *Store) copyImage(ctx context.Context, src, dir string, mode os.FileMode) error {
	tmp := filepath.Join(dir, ".rootfs.tmp")
	if err := s.copyTo(ctx, src, tmp); err != nil {
		return err
	}
	if err := os.Chmod(tmp, mode); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, "rootfs.img"))
}

func (s *Store) copyTo(ctx context.Context, src, dst string) error {
	cmd := exec.CommandContext(ctx, s.cp, s.reflinkFlag, "--", src, dst)
	output, err := cmd.CombinedOutput() // Wait for cp to exit before rollback.
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("copy volume %q (%s): %w: %s", dst, s.reflinkFlag, err, strings.TrimSpace(string(output)))
	}
	return nil
}

func (s *Store) HasVolume(ctx context.Context, id string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := sandbox.ValidateStorageName(id); err != nil {
		return false, err
	}
	dir := s.volumeDir(id)
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, fmt.Errorf("expected volume directory at %q", dir)
	}
	return true, nil
}

func (s *Store) RemoveVolume(ctx context.Context, id string) error {
	exists, err := s.HasVolume(ctx, id)
	if err != nil || !exists {
		return err
	}
	dir := s.volumeDir(id)
	if s.managed {
		if err := os.RemoveAll(filepath.Join(dir, "vmm")); err != nil {
			return err
		}
	}
	for _, path := range []string{filepath.Join(dir, ".rootfs.tmp"), filepath.Join(dir, "rootfs.img"), filepath.Join(dir, ".cubikin"), dir} {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// AppendRecord stages a byte-log update for the fixed fake workload. A canceled
// or failed write leaves the live image intact.
func (s *Store) AppendRecord(ctx context.Context, id, record string) error {
	if err := sandbox.ValidateStorageName(id); err != nil {
		return err
	}
	dir := s.volumeDir(id)
	image := filepath.Join(dir, "rootfs.img")
	tmp := filepath.Join(dir, ".rootfs.tmp")
	staged, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	if err := staged.Close(); err != nil {
		return err
	}
	if err := s.copyTo(ctx, image, tmp); err != nil {
		return err
	}
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	_, writeErr := f.WriteString(record)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(tmp, image)
}
