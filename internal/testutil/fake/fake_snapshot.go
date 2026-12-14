package fake

import (
	"context"
	"encoding/binary"
	"errors"

	"cubikin/internal/sandbox"
)

// GuestState is the full simulated VM payload. Arrays copy by value, so live
// writes and failed restore attempts cannot mutate a saved memory image.
type GuestState struct {
	PC     uint64
	Memory [64]byte
}

func (r *Runtime) runningGuest(id string) (*fakeGuest, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tasks[id] != vmStarted {
		return nil, sandbox.ErrNotRunning
	}
	return r.guest[id], nil
}

func (r *Runtime) GuestState(id string) (GuestState, error) {
	g, err := r.runningGuest(id)
	if err != nil {
		return GuestState{}, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.state, nil
}

func (r *Runtime) SetGuestState(id string, state GuestState) error {
	g, err := r.runningGuest(id)
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	// Recheck after waiting: the caller may be using the fixture directly.
	if live, err := r.runningGuest(id); err != nil || live != g {
		return sandbox.ErrNotRunning
	}
	g.state = state
	return nil
}

func (r *Runtime) Freeze(ctx context.Context, id, _ string) ([]byte, error) {
	if err := r.hook.check(ctx, "runtime.freeze", id); err != nil {
		return nil, err
	}
	r.mu.Lock()
	if r.tasks[id] != vmStarted {
		r.mu.Unlock()
		return nil, sandbox.ErrNotRunning
	}
	g := r.guest[id]
	r.tasks[id] = vmFrozen
	r.mu.Unlock()
	g.mu.Lock()
	defer g.mu.Unlock()
	data := make([]byte, 8+len(g.state.Memory))
	binary.LittleEndian.PutUint64(data, g.state.PC)
	copy(data[8:], g.state.Memory[:])
	return data, nil
}

func (r *Runtime) Thaw(ctx context.Context, id string) error {
	if err := r.hook.check(ctx, "runtime.thaw", id); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tasks[id] != vmFrozen && r.tasks[id] != vmStarted {
		return sandbox.ErrNotRunning
	}
	r.tasks[id] = vmStarted
	return nil
}

func (r *Runtime) Load(ctx context.Context, id string, image sandbox.RuntimeImage) error {
	if err := r.hook.check(ctx, "runtime.load", id); err != nil {
		return err
	}
	var state GuestState
	data := image.Metadata
	if len(data) != 8+len(state.Memory) {
		return errors.New("invalid fake runtime image length")
	}
	state.PC = binary.LittleEndian.Uint64(data)
	copy(state.Memory[:], data[8:])
	r.mu.Lock()
	defer r.mu.Unlock()
	if phase, ok := r.tasks[id]; !ok || phase != vmCreated {
		return errors.New("restore requires a newly created runtime")
	}
	r.guest[id].state = state
	return nil
}
