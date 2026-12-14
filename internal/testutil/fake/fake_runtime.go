package fake

import (
	"context"
	"fmt"
	"sync"

	"cubikin/internal/sandbox"
)

// Hook can block or fail a simulated operation. "volume.prepared" and
// "runtime.created" run after allocation, allowing tests to lose a reply.
// The ID is the job ID for "job.start" and the sandbox ID for lifecycle calls.
// Hooks may run concurrently and must honor ctx.
type Hook func(ctx context.Context, step, id string) error

func (hook Hook) check(ctx context.Context, step, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if hook != nil {
		if err := hook(ctx, step, id); err != nil {
			return err
		}
	}
	return ctx.Err()
}

type fakeVMState int

const (
	vmCreated fakeVMState = iota
	vmStarted
	vmFrozen
	vmStopped
)

type fakeGuest struct {
	exit  chan struct{}
	mu    sync.Mutex // serializes state changes and the matching step disk write for one VM
	state GuestState
}

// RecordWriter stores the disk mutation of the simulated step workload.
type RecordWriter interface {
	AppendRecord(context.Context, string, string) error
}

type Runtime struct {
	volume RecordWriter
	mu     sync.Mutex
	guest  map[string]*fakeGuest
	tasks  map[string]fakeVMState
	hook   Hook
}

func NewRuntime(hook Hook, volume RecordWriter) *Runtime {
	return &Runtime{volume: volume, guest: make(map[string]*fakeGuest), tasks: make(map[string]fakeVMState), hook: hook}
}

func (r *Runtime) Create(ctx context.Context, id string, _ sandbox.Spec) error {
	if err := r.hook.check(ctx, "runtime.create", id); err != nil {
		return fmt.Errorf("%w: %w", sandbox.ErrRuntimeNotAcquired, err)
	}
	r.mu.Lock()
	if _, exists := r.tasks[id]; exists {
		r.mu.Unlock()
		return fmt.Errorf("%w: %w", sandbox.ErrRuntimeNotAcquired, sandbox.ErrAlreadyExists)
	}
	r.guest[id] = &fakeGuest{exit: make(chan struct{})}
	r.tasks[id] = vmCreated
	r.mu.Unlock()
	return r.hook.check(ctx, "runtime.created", id)
}

func (r *Runtime) Start(ctx context.Context, id string) error {
	if err := r.hook.check(ctx, "runtime.start", id); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	state, ok := r.tasks[id]
	if !ok || state != vmCreated {
		return fmt.Errorf("runtime %s is not created", id)
	}
	r.tasks[id] = vmStarted
	return nil
}

func (r *Runtime) WaitReady(ctx context.Context, id string) error {
	if err := r.hook.check(ctx, "runtime.ready", id); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tasks[id] != vmStarted {
		return fmt.Errorf("runtime %s is not running", id)
	}
	return nil
}

func (r *Runtime) HasRuntime(ctx context.Context, id string) (bool, error) {
	if err := r.hook.check(ctx, "runtime.lookup", id); err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.tasks[id]
	return ok, nil
}

func (r *Runtime) ExitSignal(id string) <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if guest := r.guest[id]; guest != nil {
		return guest.exit
	}
	return nil
}

func (r *Runtime) Stop(ctx context.Context, id string) error {
	if err := r.hook.check(ctx, "runtime.stop", id); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if state, ok := r.tasks[id]; ok && state != vmStopped {
		close(r.guest[id].exit)
		r.tasks[id] = vmStopped
	}
	return nil
}

func (r *Runtime) RemoveRuntime(ctx context.Context, id string) error {
	if err := r.hook.check(ctx, "runtime.remove", id); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if state, ok := r.tasks[id]; ok && state != vmStopped {
		return fmt.Errorf("runtime %s still needs to stop", id)
	}
	delete(r.tasks, id)
	delete(r.guest, id)
	return nil
}
