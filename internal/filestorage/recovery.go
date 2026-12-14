package filestorage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"cubikin/internal/sandbox"
)

func (s *Store) mark(dir string) error {
	if !s.managed {
		return nil
	}
	return os.WriteFile(filepath.Join(dir, ".cubikin"), []byte(filepath.Base(dir)), 0600)
}

// RuntimeDir keeps daemon-owned ephemeral VMM files with their working disk.
func (s *Store) RuntimeDir(id string) (string, error) {
	if !s.managed {
		return os.MkdirTemp("", "cubikin-vmm-")
	}
	dir := filepath.Join(s.volumeDir(id), "vmm")
	return dir, os.Mkdir(dir, 0700)
}

func (s *Store) Publish(p sandbox.Checkpoint) error {
	if !s.managed {
		return nil
	}
	dir, err := s.snapshotDir(p.Record)
	if err != nil {
		return err
	}
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	temp := filepath.Join(dir, ".publish.tmp")
	if err := os.WriteFile(temp, b, 0600); err != nil {
		return err
	}
	return os.Rename(temp, filepath.Join(dir, "published.json"))
}

// Recover must run under the daemon's exclusive root lock. Only directories
// explicitly marked by this daemon are ours. Never infer ownership by name.
func (s *Store) Recover(ctx context.Context) ([]sandbox.Checkpoint, error) {
	s.managed = true
	var points []sandbox.Checkpoint
	for _, kind := range []string{"snapshots", "volumes"} {
		entries, err := os.ReadDir(filepath.Join(s.root, kind))
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			id := entry.Name()
			if !entry.IsDir() {
				continue
			}
			dir := filepath.Join(s.root, kind, id)
			b, err := os.ReadFile(filepath.Join(dir, ".cubikin"))
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if string(b) != id || sandbox.ValidateStorageName(id) != nil {
				return nil, fmt.Errorf("invalid ownership marker %q", dir)
			}
			if kind == "volumes" {
				if err := s.RemoveVolume(ctx, id); err != nil {
					return nil, err
				}
				continue
			}
			b, err = os.ReadFile(filepath.Join(dir, "published.json"))
			if os.IsNotExist(err) {
				if err := os.RemoveAll(dir); err != nil {
					return nil, err
				}
				continue
			}
			if err != nil {
				return nil, err
			}
			var p sandbox.Checkpoint
			if err := json.Unmarshal(b, &p); err != nil {
				return nil, err
			}
			data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
			if err != nil {
				return nil, err
			}
			var manifest captureManifest
			if err := json.Unmarshal(data, &manifest); err != nil {
				return nil, err
			}
			if p.Record.ObjectID != id || manifest.Record != p.Record {
				return nil, fmt.Errorf("inconsistent checkpoint %q", dir)
			}
			if info, err := os.Lstat(filepath.Join(dir, "rootfs.img")); err != nil || !info.Mode().IsRegular() {
				return nil, fmt.Errorf("invalid checkpoint disk %q", dir)
			}
			points = append(points, p)
		}
	}
	return points, nil
}
