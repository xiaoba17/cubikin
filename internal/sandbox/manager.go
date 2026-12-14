package sandbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

type State string

const (
	Snapshotting     State = "Snapshotting"
	Pausing          State = "Pausing"
	Paused           State = "Paused"
	Resuming         State = "Resuming"
	Recovering       State = "Recovering"
	RecoveryRequired State = "RecoveryRequired"
	Creating         State = "Creating"
	Cleaning         State = "Cleaning"
	Running          State = "Running"
	Exited           State = "Exited" // The VMM exited; Destroy still owns the cleanup.
	Destroying       State = "Destroying"
	Failed           State = "Failed"
	CleanupPending   State = "CleanupPending"
	Terminated       State = "Terminated"
)

var (
	ErrInvalidSpec      = errors.New("invalid sandbox specification")
	ErrCapacity         = errors.New("insufficient budget")
	ErrBusy             = errors.New("sandbox operation in progress")
	ErrAlreadyExists    = errors.New("sandbox ID already exists")
	ErrNotFound         = errors.New("sandbox not found")
	ErrTemplateNotFound = errors.New("template not found")
)

type Spec struct {
	Template string
	Resources
}

type Sandbox struct {
	Owner   string `json:",omitempty"`
	ID      string
	Spec    Spec
	State   State
	Failure string // Original create failure, retained after cleanup.
}

type CreateError struct {
	Stage      string
	SandboxID  string // Empty until admission has registered an instance.
	Cause      error
	CleanupErr error // Non-nil if Destroy must retry the cleanup.
}

func (e *CreateError) Error() string {
	msg := fmt.Sprintf("create %s: %v", e.Stage, e.Cause)
	if e.SandboxID != "" {
		msg = fmt.Sprintf("sandbox %s: %s", e.SandboxID, msg)
	}
	if e.CleanupErr != nil {
		msg += fmt.Sprintf(" (cleanup pending: %v)", e.CleanupErr)
	}
	return msg
}

func (e *CreateError) Unwrap() error { return e.Cause }

type entry struct {
	exit    <-chan struct{} // Process lifetime for this specific boot or restore attempt.
	sandbox Sandbox
	jobs    map[string]*job // Protected by Manager.mu; contains accepted, unreaped jobs.
	// These flags include calls that returned an uncertain result. Only the
	// goroutine owning the current create/destroy operation may change them.
	volumeAttempted  bool
	runtimeAttempted bool
	runtimeStopped   bool
	generation       uint64
	point            *SnapshotRecord // committed private pause point
	discard          *SnapshotRecord // owned artifact awaiting removal
	needsThaw        bool
	recoveryGoal     State
}

type Manager struct {
	mu             sync.Mutex
	entries        map[string]*entry
	snapshots      map[string]*catalogEntry
	budget         budget
	capacity       Resources
	storage        Storage
	runtime        Runtime
	newID          func() (string, error)
	cleanupTimeout time.Duration
}

func NewManager(capacity Resources, storage Storage, runtime Runtime) (*Manager, error) {
	if !capacity.valid() || storage == nil || runtime == nil {
		return nil, errors.New("positive capacity, storage and runtime are required")
	}
	return &Manager{
		entries:        make(map[string]*entry),
		snapshots:      make(map[string]*catalogEntry),
		budget:         budget{available: capacity},
		capacity:       capacity,
		storage:        storage,
		runtime:        runtime,
		newID:          NewID,
		cleanupTimeout: 10 * time.Second,
	}, nil
}

// NewID returns a random identifier for an instance, job or backend probe.
func NewID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// view runs under Manager.mu. Observe a confirmed exit without changing the
// cleanup state, releasing budget or calling the runtime under the lock.
func (e *entry) view() Sandbox {
	sb := e.sandbox
	if sb.State == Running {
		select {
		case <-e.exit:
			sb.State = Exited
		default:
		}
	}
	return sb
}

// ExitSignal is nil for runtimes without process monitoring. Each Resume
// installs a new signal, independent of the old VMM's intentional exit.
func (m *Manager) ExitSignal(id string) <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.entries[id]; e != nil && e.sandbox.State == Running {
		return e.exit
	}
	return nil
}

func (m *Manager) Get(id string) (Sandbox, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return Sandbox{}, ErrNotFound
	}
	return e.view(), nil
}

// List returns the instances that still own resources or are in transition.
func (m *Manager) List() []Sandbox {
	m.mu.Lock()
	list := make([]Sandbox, 0, len(m.entries))
	for _, e := range m.entries {
		if e.sandbox.State != Terminated && e.sandbox.State != Failed {
			list = append(list, e.view())
		}
	}
	m.mu.Unlock()
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	return list
}

// ForgetFinished releases a terminal record after its owner has consumed the
// result. Entries with outstanding cleanup must remain addressable for retry.
func (m *Manager) ForgetFinished(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entries[id]
	if e != nil && (e.sandbox.State == Terminated || e.sandbox.State == Failed) {
		delete(m.entries, id)
	}
}

func (m *Manager) Available() Resources {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.budget.available
}

func (m *Manager) admit(ctx context.Context, spec Spec) (*entry, error) {
	id, err := m.newID()
	if err != nil {
		return nil, &CreateError{Stage: "id", Cause: err}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, &CreateError{Stage: "admit", Cause: err}
	}
	if _, exists := m.entries[id]; exists {
		return nil, &CreateError{Stage: "admit", Cause: ErrAlreadyExists}
	}
	if !m.budget.reserve(spec.Resources) {
		return nil, &CreateError{Stage: "admit", Cause: ErrCapacity}
	}
	e := &entry{sandbox: Sandbox{ID: id, Spec: spec, State: Creating}, jobs: make(map[string]*job)}
	m.entries[id] = e
	return e, nil
}

func (m *Manager) Create(ctx context.Context, spec Spec) (Sandbox, error) {
	r, err := m.Reserve(ctx, spec, "")
	if err != nil {
		return Sandbox{}, err
	}
	return r.Start(ctx)
}

func (m *Manager) boot(ctx context.Context, e *entry) (Sandbox, error) {
	spec := e.sandbox.Spec
	id := e.sandbox.ID
	e.volumeAttempted = true
	if err := m.storage.Prepare(ctx, id, spec.Template); err != nil {
		e.volumeAttempted = !errors.Is(err, ErrVolumeNotAcquired)
		return Sandbox{}, m.rollback(ctx, e, "prepare volume", err)
	}
	if err := m.createRuntime(ctx, e); err != nil {
		return Sandbox{}, m.rollback(ctx, e, "create runtime", err)
	}
	if err := m.runtime.Start(ctx, id); err != nil {
		return Sandbox{}, m.rollback(ctx, e, "start", err)
	}
	if err := m.waitReady(ctx, e); err != nil {
		return Sandbox{}, m.rollback(ctx, e, "ready", err)
	}
	return m.publishRunning(e), nil
}

func (m *Manager) waitReady(ctx context.Context, e *entry) error {
	if err := m.runtime.WaitReady(ctx, e.sandbox.ID); err != nil {
		return err
	}
	if monitor, ok := m.runtime.(interface{ ExitSignal(string) <-chan struct{} }); ok {
		exit := monitor.ExitSignal(e.sandbox.ID)
		select {
		case <-exit:
			return ErrNotRunning
		default:
		}
		m.mu.Lock()
		e.exit = exit
		m.mu.Unlock()
	}
	return nil
}

func (m *Manager) createRuntime(ctx context.Context, e *entry) error {
	e.runtimeStopped = false
	err := m.runtime.Create(ctx, e.sandbox.ID, e.sandbox.Spec)
	e.runtimeAttempted = !errors.Is(err, ErrRuntimeNotAcquired)
	return err
}

func (m *Manager) publishRunning(e *entry) Sandbox {
	m.mu.Lock()
	defer m.mu.Unlock()
	e.sandbox.State = Running
	return e.sandbox
}

func (m *Manager) rollback(ctx context.Context, e *entry, stage string, cause error) error {
	m.mu.Lock()
	e.sandbox.State = Cleaning
	e.sandbox.Failure = fmt.Sprintf("%s: %v", stage, cause)
	m.mu.Unlock()
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.cleanupTimeout)
	defer cancel()
	err := m.cleanup(cleanupCtx, e)
	m.finishCleanup(e, Failed, err)
	return &CreateError{Stage: stage, SandboxID: e.sandbox.ID, Cause: cause, CleanupErr: err}
}

func (m *Manager) Destroy(ctx context.Context, id string) error {
	m.mu.Lock()
	e, ok := m.entries[id]
	if !ok {
		m.mu.Unlock()
		return ErrNotFound
	}
	switch e.sandbox.State {
	case Creating, Cleaning, Destroying, Snapshotting, Pausing, Resuming, Recovering:
		m.mu.Unlock()
		return ErrBusy
	case Terminated, Failed:
		e.sandbox.State = Terminated
		m.mu.Unlock()
		return nil
	default: // Includes paused instances and interrupted recovery.
		e.sandbox.State = Destroying
	}
	jobs := make([]*job, 0, len(e.jobs))
	for _, j := range e.jobs {
		jobs = append(jobs, j)
	}
	m.mu.Unlock()
	err := m.drainJobs(ctx, jobs)
	if err == nil {
		err = m.cleanup(ctx, e)
	}
	if err == nil {
		err = m.removeArtifact(ctx, &e.discard)
	}
	if err == nil {
		err = m.removeArtifact(ctx, &e.point)
	}
	m.finishCleanup(e, Terminated, err)
	return err
}

func (m *Manager) finishCleanup(e *entry, success State, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		e.sandbox.State = CleanupPending
		return
	}
	m.budget.release(e.sandbox.Spec.Resources)
	e.sandbox.State = success
}

func (m *Manager) cleanup(ctx context.Context, e *entry) error {
	id := e.sandbox.ID
	if e.runtimeAttempted {
		exists, err := m.runtime.HasRuntime(ctx, id)
		if err != nil {
			return fmt.Errorf("look up runtime: %w", err)
		}
		if exists {
			if !e.runtimeStopped {
				if err := m.runtime.Stop(ctx, id); err != nil {
					return fmt.Errorf("confirm runtime exit: %w", err)
				}
				e.runtimeStopped = true
			}
			if err := m.runtime.RemoveRuntime(ctx, id); err != nil {
				return fmt.Errorf("remove runtime: %w", err)
			}
		}
		e.runtimeAttempted = false
	}
	if e.volumeAttempted {
		exists, err := m.storage.HasVolume(ctx, id)
		if err != nil {
			return fmt.Errorf("look up volume: %w", err)
		}
		if exists {
			if err := m.storage.RemoveVolume(ctx, id); err != nil {
				return fmt.Errorf("remove volume: %w", err)
			}
		}
		e.volumeAttempted = false
	}
	return nil
}
