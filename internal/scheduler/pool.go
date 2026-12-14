package scheduler

import (
	"context"
	"errors"
	"slices"
	"time"

	"cubikin/internal/sandbox"
)

var ErrClosed = errors.New("scheduler is closed")

type PoolSpec struct {
	Request        Request
	Replicas       int
	IdleTimeout    time.Duration
	RefillInterval time.Duration
}

type PoolStatus struct {
	Name      string
	Spec      PoolSpec
	Ready     int
	Building  bool
	LastError string
}
type idleInstance struct {
	exit       <-chan struct{}
	allocation Allocation
	since      time.Time
}

func (i idleInstance) exited() bool {
	select {
	case <-i.exit:
		return true
	default:
		return false
	}
}

type warmPool struct {
	name     string
	spec     PoolSpec
	ready    []idleInstance
	building bool
	failure  string
	cancel   context.CancelFunc
	done     chan struct{}
	stopping bool
}

// SetPool creates or resizes a pool. Changing the source requires draining
// first, so late completions cannot publish instances under a new template.
func (s *Scheduler) SetPool(ctx context.Context, name string, spec PoolSpec) error {
	if name == "" || spec.Replicas < 0 || spec.IdleTimeout < 0 || spec.RefillInterval < 0 {
		return sandbox.ErrInvalidSpec
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.eligible(ctx, spec.Request); err != nil {
		return err
	}
	if s.closed {
		return ErrClosed
	}
	if p := s.pools[name]; p != nil {
		if p.stopping || p.spec.Request != spec.Request {
			return sandbox.ErrBusy
		}
		if p.spec != spec {
			p.spec = spec
			s.notify()
		}
		return nil
	}
	worker, cancel := context.WithCancel(context.Background())
	p := &warmPool{name: name, spec: spec, cancel: cancel, done: make(chan struct{})}
	s.pools[name] = p
	s.workers.Add(1)
	go s.refill(worker, p)
	return nil
}

func (s *Scheduler) Pools() []PoolStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]PoolStatus, 0, len(s.pools))
	for _, p := range s.pools {
		ready := 0
		for _, item := range p.ready {
			if !item.exited() {
				ready++
			}
		}
		result = append(result, PoolStatus{p.name, p.spec, ready, p.building, p.failure})
	}
	return result
}

// Private instances must not be listed or passed to normal API operations.
func (s *Scheduler) Private(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.owned[id]
}

func (p *warmPool) expired(now time.Time) bool {
	return p.spec.IdleTimeout > 0 && len(p.ready) > 0 && now.Sub(p.ready[0].since) >= p.spec.IdleTimeout
}

func (p *warmPool) take(index int) Allocation {
	a := p.ready[index].allocation
	p.ready = slices.Delete(p.ready, index, index+1)
	return a
}

// Called under the same lock as queue removal and the refill worker.
func (s *Scheduler) claim(r Request) *Allocation {
	for _, p := range s.pools {
		if p.stopping || p.spec.Request != r || len(p.ready) == 0 || p.spec.Replicas == 0 || p.expired(time.Now()) {
			continue
		}
		i := slices.IndexFunc(p.ready, func(item idleInstance) bool { return !item.exited() })
		if i < 0 {
			continue
		}
		a := p.take(i)
		delete(s.owned, a.Sandbox.ID)
		return &a
	}
	return nil
}

func (s *Scheduler) DeletePool(ctx context.Context, name string) error {
	s.mu.Lock()
	p := s.pools[name]
	if p == nil {
		s.mu.Unlock()
		return nil
	}
	p.stopping = true
	p.cancel()
	s.notify()
	s.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return nil
	}
}

func (s *Scheduler) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	for _, p := range s.pools {
		p.stopping = true
		p.cancel()
	}
	s.notify()
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.workers.Wait(); close(done) }()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

// One builder per pool bounds concurrent launches. A full node with an
// incompatible idle VM must yield capacity to the head of the queue.
func (s *Scheduler) refill(ctx context.Context, p *warmPool) {
	defer s.workers.Done()
	defer func() {
		s.mu.Lock()
		delete(s.pools, p.name)
		close(p.done)
		s.notify()
		s.mu.Unlock()
	}()
	var next time.Time
	var cleanup *Allocation
	for {
		s.mu.Lock()
		now := time.Now()
		spec := p.spec
		pressure := len(s.queue) > 0 && (s.queue[0].count > 1 || s.queue[0].request != spec.Request)
		if cleanup == nil && len(p.ready) > 0 {
			i := slices.IndexFunc(p.ready, idleInstance.exited)
			if i < 0 && (p.stopping || len(p.ready) > spec.Replicas || p.expired(now) || pressure) {
				i = 0
			}
			if i >= 0 {
				a := p.take(i)
				cleanup = &a
			}
		}
		if cleanup != nil {
			s.mu.Unlock()
			clean, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			err := s.Destroy(clean, cleanup.Node, cleanup.Sandbox.ID)
			cancel()
			if err != nil {
				s.mu.Lock()
				p.failure = err.Error()
				s.mu.Unlock()
				time.Sleep(200 * time.Millisecond)
			} else {
				cleanup = nil
			}
			continue
		}
		if p.stopping {
			s.mu.Unlock()
			return
		}
		if len(p.ready) < spec.Replicas && len(s.queue) == 0 && !now.Before(next) {
			// Validate inventory outside the lock, then check for new demand.
			s.mu.Unlock()
			nodes, err := s.eligible(ctx, spec.Request)
			s.mu.Lock()
			if p.stopping || len(s.queue) > 0 || p.spec != spec {
				s.mu.Unlock()
				continue
			}
			var plan placement
			if err == nil {
				plan, err = s.reserve(ctx, spec.Request, nodes)
			}
			if err == nil {
				id := plan.reservation.ID()
				s.owned[id] = true
				p.building = true
				s.mu.Unlock()
				attempt, cancel := context.WithTimeout(ctx, time.Minute)
				a, launchErr := s.launch(attempt, plan)
				cancel()
				s.mu.Lock()
				p.building = false
				err = launchErr
				if err == nil {
					p.ready = append(p.ready, idleInstance{allocation: a, since: time.Now(), exit: plan.node.Manager.ExitSignal(id)})
					p.failure = ""
				} else if s.owned[id] {
					cleanup = &a
				}
				s.notify()
			}
			delay := spec.RefillInterval
			if delay == 0 {
				delay = 100 * time.Millisecond
			}
			if err != nil {
				p.failure = err.Error()
				delay = max(delay, 250*time.Millisecond)
			}
			next = time.Now().Add(delay)
			s.mu.Unlock()
			continue
		}
		wake := s.changed
		delay := time.Hour
		if len(p.ready) < spec.Replicas && len(s.queue) == 0 {
			delay = next.Sub(now)
		}
		// Idle VMMs can exit with no queue events. Claims also check the
		// signal synchronously, so the sweep delay never grants a known dead VM.
		if len(p.ready) > 0 {
			delay = min(delay, time.Second)
		}
		if len(p.ready) > 0 && spec.IdleTimeout > 0 {
			delay = min(delay, p.ready[0].since.Add(spec.IdleTimeout).Sub(now))
		}
		s.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// DeleteSnapshot prevents replacing a pool's source under the same name.
func (s *Scheduler) DeleteSnapshot(ctx context.Context, m *sandbox.Manager, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.queue {
		if w.request.Snapshot == id {
			return sandbox.ErrBusy
		}
	}
	for _, p := range s.pools {
		if p.spec.Request.Snapshot == id {
			return sandbox.ErrBusy
		}
	}
	return m.DeleteSnapshot(ctx, id)
}
