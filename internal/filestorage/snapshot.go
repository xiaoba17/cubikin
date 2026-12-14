package filestorage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"cubikin/internal/sandbox"
)

type captureManifest struct {
	Record  sandbox.SnapshotRecord
	Runtime []byte
}

func (s *Store) snapshotDir(r sandbox.SnapshotRecord) (string, error) {
	if err := sandbox.ValidateStorageName(r.ObjectID); err != nil {
		return "", err
	}
	return filepath.Join(s.root, "snapshots", r.ObjectID), nil
}

func (s *Store) Save(ctx context.Context, r sandbox.SnapshotRecord, capture func(string) ([]byte, error)) error {
	dir, err := s.snapshotDir(r)
	if err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	if err := sandbox.ValidateStorageName(r.SandboxID); err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	if err := ctx.Err(); err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	if err := s.mark(dir); err != nil {
		return err
	}
	memory, err := capture(dir)
	if err != nil {
		return err
	}
	if err := s.copyImage(ctx, s.RootFSPath(r.SandboxID), dir, 0400); err != nil {
		return err
	}
	data, err := json.Marshal(captureManifest{Record: r, Runtime: memory})
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, ".manifest.tmp")
	if err := os.WriteFile(tmp, data, 0400); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, "manifest.json"))
}

func (s *Store) RestoreVolume(ctx context.Context, r sandbox.SnapshotRecord, targetID string) (sandbox.RuntimeImage, error) {
	dir, err := s.snapshotDir(r)
	if err != nil {
		return sandbox.RuntimeImage{}, sandbox.VolumeNotAcquired(err)
	}
	if err := sandbox.ValidateStorageName(targetID); err != nil {
		return sandbox.RuntimeImage{}, sandbox.VolumeNotAcquired(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return sandbox.RuntimeImage{}, sandbox.VolumeNotAcquired(err)
	}
	var manifest captureManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return sandbox.RuntimeImage{}, sandbox.VolumeNotAcquired(err)
	}
	if manifest.Record != r {
		return sandbox.RuntimeImage{}, sandbox.VolumeNotAcquired(fmt.Errorf("snapshot %s: capture identity, generation or configuration mismatch", r.ID))
	}
	if err := ctx.Err(); err != nil {
		return sandbox.RuntimeImage{}, sandbox.VolumeNotAcquired(err)
	}
	if err := s.prepareFrom(ctx, targetID, filepath.Join(dir, "rootfs.img")); err != nil {
		return sandbox.RuntimeImage{}, err
	}
	return sandbox.RuntimeImage{Directory: dir, Metadata: manifest.Runtime}, nil
}

func (s *Store) RemoveSnapshot(ctx context.Context, r sandbox.SnapshotRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, err := s.snapshotDir(r)
	if err != nil {
		return err
	}
	// Revoke publication before deleting the underlying files.
	if s.managed {
		if err := os.Remove(filepath.Join(dir, "published.json")); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return os.RemoveAll(dir)
}
