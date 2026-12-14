package sandbox

import "fmt"

// Checkpoint is published only after capture and (for public snapshots) thaw.
// A claim follows its private point, never clones of a public snapshot.
type Checkpoint struct {
	Record SnapshotRecord
	Owner  string
}

type checkpointPublisher interface {
	Publish(Checkpoint) error
}

// RecoverManager rebuilds the catalog and paused budget before serving requests.
// No running VM is inferred from a working disk.
func RecoverManager(capacity Resources, storage Storage, rt Runtime, points []Checkpoint) (*Manager, error) {
	m, err := NewManager(capacity, storage, rt)
	if err != nil {
		return nil, err
	}
	if _, ok := storage.(SnapshotStorage); !ok {
		return nil, ErrNoSnapshots
	}
	if _, ok := rt.(SnapshotRuntime); !ok {
		return nil, ErrNoSnapshots
	}
	owners := map[string]bool{}
	for _, pt := range points {
		r := pt.Record
		if !r.Spec.Resources.valid() || ValidateStorageName(r.ID) != nil || ValidateStorageName(r.SandboxID) != nil || ValidateStorageName(r.ObjectID) != nil || ValidateStorageName(r.Spec.Template) != nil || r.Generation == 0 {
			return nil, ErrInvalidSpec
		}
		if !r.Private {
			if m.snapshots[r.ID] != nil {
				return nil, ErrAlreadyExists
			}
			m.snapshots[r.ID] = &catalogEntry{record: r}
			continue
		}
		if m.entries[r.SandboxID] != nil || pt.Owner != "" && owners[pt.Owner] {
			return nil, ErrAlreadyExists
		}
		owners[pt.Owner] = true
		if !m.budget.reserve(r.Spec.Resources) {
			return nil, fmt.Errorf("paused sandbox %s: %w", r.SandboxID, ErrCapacity)
		}
		m.entries[r.SandboxID] = &entry{sandbox: Sandbox{ID: r.SandboxID, Spec: r.Spec, State: Paused, Owner: pt.Owner}, jobs: map[string]*job{}, point: &r, generation: r.Generation}
	}
	return m, nil
}

// Bind is called before a claim is acknowledged. A retry after a lost reply
// can find the existing instance even when Kubernetes status is still empty.
func (m *Manager) Bind(id, owner string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entries[id]
	if e == nil {
		return ErrNotFound
	}
	if owner == "" {
		return ErrInvalidSpec
	}
	if e.sandbox.State != Running && e.sandbox.State != CleanupPending {
		return ErrBusy
	}
	if e.sandbox.Owner != "" && e.sandbox.Owner != owner {
		return ErrAlreadyExists
	}
	for _, other := range m.entries {
		if other != e && other.sandbox.Owner == owner && other.sandbox.State != Terminated && other.sandbox.State != Failed {
			return ErrAlreadyExists
		}
	}
	e.sandbox.Owner = owner
	return nil
}
