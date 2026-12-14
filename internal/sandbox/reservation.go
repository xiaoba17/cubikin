package sandbox

import (
	"context"
	"strings"
	"sync/atomic"
)

// Reservation holds one budget charge and, for clones, pins the capture.
// Exactly one of Start or Cancel must consume a successful reservation.
type Reservation struct {
	manager  *Manager
	entry    *entry
	snapshot *catalogEntry
	consumed atomic.Bool
}

func (m *Manager) Capacity() Resources { return m.capacity }

func (m *Manager) CheckSpec(ctx context.Context, spec Spec) error {
	if !spec.Resources.valid() || strings.TrimSpace(spec.Template) == "" {
		return &CreateError{Stage: "validate", Cause: ErrInvalidSpec}
	}
	if err := m.storage.CheckTemplate(ctx, spec.Template); err != nil {
		return &CreateError{Stage: "template", Cause: err}
	}
	return nil
}

func (m *Manager) Reserve(ctx context.Context, spec Spec, snapshot string) (*Reservation, error) {
	r := &Reservation{manager: m}
	if snapshot == "" {
		if err := m.CheckSpec(ctx, spec); err != nil {
			return nil, err
		}
	} else {
		m.mu.Lock()
		item := m.snapshots[snapshot]
		if item == nil {
			m.mu.Unlock()
			return nil, ErrNotFound
		}
		if item.busy || item.deleting {
			m.mu.Unlock()
			return nil, ErrBusy
		}
		if spec != (Spec{}) && spec != item.record.Spec {
			m.mu.Unlock()
			return nil, ErrInvalidSpec
		}
		item.readers++
		r.snapshot = item
		spec = item.record.Spec
		m.mu.Unlock()
	}
	e, err := m.admit(ctx, spec)
	if err != nil {
		r.unpin()
		return nil, err
	}
	r.entry = e
	return r, nil
}

func (r *Reservation) ID() string { return r.entry.sandbox.ID }

func (r *Reservation) unpin() {
	if r.snapshot != nil {
		r.manager.mu.Lock()
		r.snapshot.readers--
		r.manager.mu.Unlock()
	}
}

func (r *Reservation) Cancel() error {
	if !r.consumed.CompareAndSwap(false, true) {
		return ErrBusy
	}
	defer r.unpin()
	r.manager.finishCleanup(r.entry, Terminated, nil)
	return nil
}

func (r *Reservation) Start(ctx context.Context) (Sandbox, error) {
	if !r.consumed.CompareAndSwap(false, true) {
		return Sandbox{}, ErrBusy
	}
	defer r.unpin()
	if r.snapshot == nil {
		return r.manager.boot(ctx, r.entry)
	}
	if err := r.manager.restore(ctx, r.entry, r.snapshot.record); err != nil {
		return Sandbox{}, r.manager.rollback(ctx, r.entry, "restore snapshot", err)
	}
	return r.manager.publishRunning(r.entry), nil
}
