package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

var ErrNoSnapshots = errors.New("runtime and storage must support snapshots")

type catalogEntry struct {
	record   SnapshotRecord
	readers  int  // active creates deriving private copies
	deleting bool // keep partial deletions hidden until a retry completes
	busy     bool // serializes capture and deletion; only a complete record is readable
}

// ListSnapshots returns published, reusable captures. Private pause points
// belong to their original sandbox and cannot be used for cloning.
func (m *Manager) ListSnapshots() []SnapshotRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	records := make([]SnapshotRecord, 0, len(m.snapshots))
	for _, item := range m.snapshots {
		if !item.busy && !item.deleting {
			records = append(records, item.record)
		}
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	return records
}

func (m *Manager) GetSnapshot(id string) (SnapshotRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	item := m.snapshots[id]
	if item == nil {
		return SnapshotRecord{}, ErrNotFound
	}
	if item.busy || item.deleting {
		return SnapshotRecord{}, ErrBusy
	}
	return item.record, nil
}

func (m *Manager) DeleteSnapshot(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	item := m.snapshots[id]
	if item == nil {
		m.mu.Unlock()
		return nil
	}
	if item.busy || item.readers > 0 {
		m.mu.Unlock()
		return ErrBusy
	}
	item.busy = true
	m.mu.Unlock()
	err := m.storage.(SnapshotStorage).RemoveSnapshot(ctx, item.record)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err == nil {
		delete(m.snapshots, id)
	} else {
		item.busy = false
		item.deleting = true
	}
	return err
}

func (m *Manager) removeArtifact(ctx context.Context, slot **SnapshotRecord) error {
	if *slot == nil {
		return nil
	}
	if err := m.storage.(SnapshotStorage).RemoveSnapshot(ctx, **slot); err != nil {
		return err
	}
	*slot = nil
	return nil
}

func (m *Manager) Snapshot(ctx context.Context, id, snapshotID string) (SnapshotRecord, error) {
	if err := ValidateStorageName(snapshotID); err != nil {
		return SnapshotRecord{}, err
	}
	return m.capture(ctx, id, snapshotID, false)
}

func (m *Manager) Pause(ctx context.Context, id string) error {
	_, err := m.capture(ctx, id, "", true)
	return err
}

// settle is always called by the sole lifecycle owner for this instance.
// The goal determines which artifacts must survive retries. Paused retains
// the immutable point and removes only live resources; Running retains them.
func (m *Manager) settle(ctx context.Context, e *entry, goal State) error {
	var err error
	if goal == Paused {
		err = m.cleanup(ctx, e)
	} else if e.needsThaw {
		err = m.runtime.(SnapshotRuntime).Thaw(ctx, e.sandbox.ID)
		if err == nil {
			e.needsThaw = false
		}
	}
	if err == nil {
		err = m.removeArtifact(ctx, &e.discard)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		e.recoveryGoal = goal
		e.sandbox.State = RecoveryRequired
		return fmt.Errorf("recovery toward %s: %w", goal, err)
	}
	e.recoveryGoal = ""
	e.sandbox.State = goal
	return nil
}

func (m *Manager) finishTransition(ctx context.Context, e *entry, goal State) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.cleanupTimeout)
	defer cancel()
	return m.settle(cleanup, e, goal)
}

func (m *Manager) retryRecovery(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	e := m.entries[id]
	if e == nil {
		m.mu.Unlock()
		return ErrNotFound
	}
	if e.sandbox.State != RecoveryRequired {
		m.mu.Unlock()
		return nil
	}
	goal := e.recoveryGoal
	e.sandbox.State = Recovering
	m.mu.Unlock()
	return m.settle(ctx, e, goal)
}

func (m *Manager) capture(ctx context.Context, id, key string, private bool) (SnapshotRecord, error) {
	rt, ok := m.runtime.(SnapshotRuntime)
	store, hasStore := m.storage.(SnapshotStorage)
	if !ok || !hasStore {
		return SnapshotRecord{}, ErrNoSnapshots
	}
	if err := m.retryRecovery(ctx, id); err != nil {
		return SnapshotRecord{}, err
	}
	object, err := NewID()
	if err != nil {
		return SnapshotRecord{}, err
	}
	if private {
		key = object
	}

	m.mu.Lock()
	e := m.entries[id]
	if e == nil {
		m.mu.Unlock()
		return SnapshotRecord{}, ErrNotFound
	}
	if !private {
		if item := m.snapshots[key]; item != nil {
			record := item.record
			switch {
			case item.busy || item.deleting:
				err = ErrBusy
			case record.SandboxID != id:
				err = ErrAlreadyExists
			}
			m.mu.Unlock()
			if err != nil {
				return SnapshotRecord{}, err
			}
			return record, nil
		}
	}
	if private && e.sandbox.State == Paused {
		m.mu.Unlock()
		return SnapshotRecord{}, nil
	}
	if e.view().State == Exited {
		m.mu.Unlock()
		return SnapshotRecord{}, ErrNotRunning
	}
	if e.sandbox.State != Running || len(e.jobs) > 0 {
		m.mu.Unlock()
		return SnapshotRecord{}, ErrBusy
	}
	e.generation++
	record := SnapshotRecord{ID: key, SandboxID: id, ObjectID: object, Generation: e.generation, Spec: e.sandbox.Spec, Private: private}
	if private {
		e.sandbox.State = Pausing
	} else {
		e.sandbox.State = Snapshotting
		m.snapshots[key] = &catalogEntry{record: record, busy: true}
	}
	m.mu.Unlock()

	e.discard = &record
	err = store.Save(ctx, record, func(dir string) ([]byte, error) {
		e.needsThaw = true
		return rt.Freeze(ctx, id, dir)
	})
	if errors.Is(err, ErrVolumeNotAcquired) {
		e.discard = nil
	}
	if err == nil && !private {
		err = rt.Thaw(ctx, id)
		if err == nil {
			e.needsThaw = false
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if publisher, ok := store.(checkpointPublisher); err == nil && ok {
		point := Checkpoint{Record: record}
		if private {
			point.Owner = e.sandbox.Owner
		}
		err = publisher.Publish(point)
	}
	if err != nil {
		// A retry gets a fresh object ID. It can never take ownership of the
		// abandoned capture, even if subsequent physical cleanup is delayed.
		if !private {
			m.mu.Lock()
			delete(m.snapshots, key)
			m.mu.Unlock()
		}
		return SnapshotRecord{}, errors.Join(err, m.finishTransition(ctx, e, Running))
	}

	e.discard = nil
	if private {
		e.point = &record
		e.needsThaw = false // the frozen entity will be stopped and removed
		return record, m.finishTransition(ctx, e, Paused)
	}
	m.mu.Lock()
	m.snapshots[key].busy = false
	e.sandbox.State = Running
	m.mu.Unlock()
	return record, nil
}

// CreateFromSnapshot creates a new identity with the captured configuration.
// The published snapshot outlives its source and may be read by multiple creates.
func (m *Manager) CreateFromSnapshot(ctx context.Context, id string) (Sandbox, error) {
	if id == "" {
		return Sandbox{}, ErrNotFound
	}
	r, err := m.Reserve(ctx, Spec{}, id)
	if err != nil {
		return Sandbox{}, err
	}
	return r.Start(ctx)
}

func (m *Manager) Resume(ctx context.Context, id string) error {
	if err := m.retryRecovery(ctx, id); err != nil {
		return err
	}
	m.mu.Lock()
	e := m.entries[id]
	if e == nil {
		m.mu.Unlock()
		return ErrNotFound
	}
	if e.view().State == Exited {
		m.mu.Unlock()
		return ErrNotRunning
	}
	if e.sandbox.State == Running {
		m.mu.Unlock()
		return nil
	}
	if e.sandbox.State != Paused {
		m.mu.Unlock()
		return ErrBusy
	}
	point := *e.point
	e.sandbox.State = Resuming
	m.mu.Unlock()

	// Derive a fresh writable volume before installing any runtime state.
	// The point remains immutable until the new runtime is confirmed ready.
	if err := m.restore(ctx, e, point); err != nil {
		return errors.Join(err, m.finishTransition(ctx, e, Paused))
	}
	e.discard = e.point
	e.point = nil
	return m.finishTransition(ctx, e, Running)
}

func (m *Manager) restore(ctx context.Context, e *entry, point SnapshotRecord) error {
	id := e.sandbox.ID
	e.volumeAttempted = true
	data, err := m.storage.(SnapshotStorage).RestoreVolume(ctx, point, id)
	if err != nil {
		e.volumeAttempted = !errors.Is(err, ErrVolumeNotAcquired)
		return fmt.Errorf("restore disk: %w", err)
	}
	if err := m.createRuntime(ctx, e); err != nil {
		return fmt.Errorf("create restored runtime: %w", err)
	}
	if err := m.runtime.(SnapshotRuntime).Load(ctx, id, data); err != nil {
		return fmt.Errorf("load runtime state: %w", err)
	}
	if err := m.runtime.Start(ctx, id); err != nil {
		return fmt.Errorf("start restored runtime: %w", err)
	}
	if err := m.waitReady(ctx, e); err != nil {
		return fmt.Errorf("wait for restored runtime ready: %w", err)
	}
	return nil
}
