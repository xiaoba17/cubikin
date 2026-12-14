// Package sandbox manages single-node sandbox lifecycles.
package sandbox

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

// ErrVolumeNotAcquired marks a Prepare failure known to have acquired nothing.
// Any existing object at the same ID must be left alone by the caller.
var ErrVolumeNotAcquired = errors.New("volume not acquired")

// VolumeNotAcquired marks an error before storage acquired the target.
func VolumeNotAcquired(cause error) error {
	return fmt.Errorf("%w: %w", ErrVolumeNotAcquired, cause)
}

// The sandbox ID is the stable ownership key for its private volume and
// runtime. Lookups must return (false, nil) only for confirmed absence,
// including confirmation that an earlier create cannot still complete.
type Storage interface {
	CheckTemplate(ctx context.Context, template string) error
	Prepare(ctx context.Context, id, template string) error
	// HasVolume includes unfinished storage that cleanup still needs to remove.
	HasVolume(ctx context.Context, id string) (bool, error)
	RemoveVolume(ctx context.Context, id string) error
}

// ErrRuntimeNotAcquired marks a Create failure before acquiring the ID.
// An existing runtime with this ID must survive rollback.
var ErrRuntimeNotAcquired = errors.New("runtime not acquired")

type Runtime interface {
	// Create uses the private volume prepared under the same ID.
	Create(ctx context.Context, id string, spec Spec) error
	Start(ctx context.Context, id string) error
	WaitReady(ctx context.Context, id string) error
	HasRuntime(ctx context.Context, id string) (bool, error)
	// Stop confirms exit, including for a runtime that never started.
	// Stop and both Remove operations must tolerate retries.
	Stop(ctx context.Context, id string) error
	RemoveRuntime(ctx context.Context, id string) error
}

type TaskRequest struct {
	SandboxID, JobID string
	Spec             TaskSpec
}

type JobOutcome struct {
	Result JobResult
	Err    error
}

// Executor is an optional capability of Runtime. It accepts one attempt per
// request. Canceling ctx asks the execution owner to stop the job.
type Executor interface {
	StartJob(ctx context.Context, req TaskRequest) JobExecution
}

// Outcome delivers one immutable result, including on start failure. Reaped
// closes when no process or output handler remains (or launch was ruled out).
// A disconnected observer may see Unknown before the backend confirms cleanup.
type JobExecution struct {
	Outcome <-chan JobOutcome
	Reaped  <-chan struct{}
}

// ValidateStorageName checks an ID or template used as a single path component.
func ValidateStorageName(name string) error {
	if name == "" || strings.HasPrefix(name, ".") || filepath.Base(name) != name || strings.ContainsAny(name, "/\x00") {
		return fmt.Errorf("%w: invalid storage name %q", ErrInvalidSpec, name)
	}
	return nil
}

// A record addresses a single immutable capture. ObjectID is independent of
// the caller's idempotency key; retries can never overwrite another capture.
type SnapshotRecord struct {
	ID, SandboxID, ObjectID string
	Generation              uint64
	Spec                    Spec
	Private                 bool
}

type SnapshotRuntime interface {
	// Freeze returns a complete image. Thaw must tolerate an already-running VM
	// when the outcome of Freeze is uncertain.
	Freeze(ctx context.Context, id, artifactDir string) ([]byte, error)
	Thaw(context.Context, string) error
	// Load installs state in a freshly created, not-yet-started runtime.
	Load(ctx context.Context, id string, image RuntimeImage) error
}

// RuntimeImage holds small backend metadata and the directory of this exact
// capture. Large VMM artifacts stay on disk throughout capture and restore.
type RuntimeImage struct {
	Directory string
	Metadata  []byte
}

type SnapshotStorage interface {
	// Save and RestoreVolume follow the ownership contract of Storage.Prepare.
	Save(context.Context, SnapshotRecord, func(string) ([]byte, error)) error
	RestoreVolume(context.Context, SnapshotRecord, string) (RuntimeImage, error)
	RemoveSnapshot(context.Context, SnapshotRecord) error
}
