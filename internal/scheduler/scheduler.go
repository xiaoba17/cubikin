// Package scheduler places sandbox requests across independent node managers.
// Managers own CPU and memory; the scheduler assigns whole simulated devices.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"cubikin/internal/sandbox"
)

type Policy string

const (
	Pack   Policy = "pack"
	Spread Policy = "spread"
)

type GPU struct{ ID, Model string }
type Node struct {
	Name    string
	Manager *sandbox.Manager
	GPUs    []GPU
}
type Request struct {
	Spec     sandbox.Spec
	Snapshot string
	GPUModel string
	GPUCount int
}
type Allocation struct {
	Sandbox sandbox.Sandbox
	Node    string
	Devices []GPU
	Wait    time.Duration
	Hit     bool
}
type host struct {
	Node
	owners map[string]string // device ID -> reservation / sandbox ID
}
type Scheduler struct {
	mu      sync.Mutex
	nodes   []*host
	policy  Policy
	queue   []*waiter
	changed chan struct{}
	pools   map[string]*warmPool
	owned   map[string]bool
	closed  bool
	workers sync.WaitGroup
}
type waiter struct {
	request Request
	count   int
}

func New(policy Policy, nodes ...Node) (*Scheduler, error) {
	if len(nodes) == 0 || policy != Pack && policy != Spread {
		return nil, sandbox.ErrInvalidSpec
	}
	s := &Scheduler{policy: policy, changed: make(chan struct{}), pools: make(map[string]*warmPool), owned: make(map[string]bool)}
	names := map[string]bool{}
	managers := map[*sandbox.Manager]bool{}
	for _, n := range nodes {
		if n.Name == "" || names[n.Name] || n.Manager == nil || managers[n.Manager] {
			return nil, sandbox.ErrInvalidSpec
		}
		names[n.Name] = true
		managers[n.Manager] = true
		ids := map[string]bool{}
		for _, g := range n.GPUs {
			if g.ID == "" || g.Model == "" || ids[g.ID] {
				return nil, sandbox.ErrInvalidSpec
			}
			ids[g.ID] = true
		}
		n.GPUs = append([]GPU(nil), n.GPUs...)
		s.nodes = append(s.nodes, &host{n, make(map[string]string)})
	}
	return s, nil
}

func (s *Scheduler) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Scheduler) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queue)
}

func fits(capacity sandbox.Resources, r Request) bool {
	return r.Spec.CPU <= capacity.CPU && r.Spec.MemoryMiB <= capacity.MemoryMiB
}

func (n *host) matching(r Request, availableOnly bool) []GPU {
	var result []GPU
	if r.GPUCount == 0 {
		return nil
	}
	for _, gpu := range n.GPUs {
		if r.GPUModel != "" && gpu.Model != r.GPUModel {
			continue
		}
		if availableOnly && n.owners[gpu.ID] != "" {
			continue
		}
		result = append(result, gpu)
	}
	return result
}

// Check static eligibility once before queueing. An impossible request must
// not block the FIFO forever. Reserve rechecks the source at dispatch.
func (s *Scheduler) eligible(ctx context.Context, r Request) ([]*host, error) {
	if r.Spec.CPU <= 0 || r.Spec.MemoryMiB <= 0 || r.GPUCount < 0 || r.GPUCount == 0 && r.GPUModel != "" {
		return nil, sandbox.ErrInvalidSpec
	}
	var nodes []*host
	var sourceErr error
	for _, n := range s.nodes {
		if !fits(n.Manager.Capacity(), r) || len(n.matching(r, false)) < r.GPUCount {
			continue
		}
		var err error
		if r.Snapshot != "" {
			var rec sandbox.SnapshotRecord
			rec, err = n.Manager.GetSnapshot(r.Snapshot)
			if err == nil && rec.Spec != r.Spec {
				err = sandbox.ErrInvalidSpec
			}
		} else {
			err = n.Manager.CheckSpec(ctx, r.Spec)
		}
		if err != nil {
			sourceErr = err
			continue
		}
		nodes = append(nodes, n)
	}
	if len(nodes) > 0 {
		return nodes, nil
	}
	if sourceErr != nil {
		return nil, sourceErr
	}
	return nil, sandbox.ErrCapacity
}

type candidate struct {
	node    *host
	devices []GPU
	free    float64
}
type placement struct {
	warm        *Allocation
	node        *host
	reservation *sandbox.Reservation
	devices     []GPU
}

// The score is the sum of residual capacity fractions, with equal weights.
// Stable sorting breaks ties in declared node order.
func (s *Scheduler) reserve(ctx context.Context, r Request, nodes []*host) (placement, error) {
	var choices []candidate
	for _, n := range nodes {
		free, total := n.Manager.Available(), n.Manager.Capacity()
		if !fits(free, r) {
			continue
		}
		gpus := n.matching(r, true)
		if len(gpus) < r.GPUCount {
			continue
		}
		score := float64(free.CPU-r.Spec.CPU)/float64(total.CPU) + float64(free.MemoryMiB-r.Spec.MemoryMiB)/float64(total.MemoryMiB)
		if r.GPUCount > 0 {
			score += float64(len(gpus)-r.GPUCount) / float64(len(n.matching(r, false)))
		}
		choices = append(choices, candidate{n, gpus[:r.GPUCount], score})
	}
	sort.SliceStable(choices, func(i, j int) bool {
		if s.policy == Spread {
			return choices[i].free > choices[j].free
		}
		return choices[i].free < choices[j].free
	})
	for _, c := range choices {
		res, err := c.node.Manager.Reserve(ctx, r.Spec, r.Snapshot)
		if errors.Is(err, sandbox.ErrCapacity) {
			continue
		}
		if err != nil {
			return placement{}, err
		}
		for _, gpu := range c.devices {
			c.node.owners[gpu.ID] = res.ID()
		}
		return placement{node: c.node, reservation: res, devices: c.devices}, nil
	}
	return placement{}, sandbox.ErrCapacity
}

func (s *Scheduler) dequeue(w *waiter) {
	for i, item := range s.queue {
		if item == w {
			s.queue = append(s.queue[:i], s.queue[i+1:]...)
			s.notify()
			return
		}
	}
}

func (s *Scheduler) acquire(ctx context.Context, r Request, wait bool, nodes []*host, count int) ([]placement, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	if !wait && len(s.queue) > 0 {
		return nil, sandbox.ErrCapacity
	}
	w := &waiter{request: r, count: count}
	s.queue = append(s.queue, w)
	s.notify()
	defer s.dequeue(w)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.closed {
			return nil, ErrClosed
		}
		if s.queue[0] == w {
			p, err := s.plan(ctx, r, nodes, count)
			if !wait || !errors.Is(err, sandbox.ErrCapacity) {
				return p, err
			}
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		s.mu.Lock()
	}
}

// Schedule waits FIFO when requested. VMM launch runs outside the queue lock.
func (s *Scheduler) Schedule(ctx context.Context, r Request, wait bool) (Allocation, error) {
	start := time.Now()
	nodes, err := s.eligible(ctx, r)
	if err != nil {
		return Allocation{}, err
	}
	plans, err := s.acquire(ctx, r, wait, nodes, 1)
	if err != nil {
		return Allocation{}, err
	}
	p := plans[0]
	queued := time.Since(start)
	var a Allocation
	if p.warm != nil {
		a = *p.warm
		a.Hit = true
	} else {
		a, err = s.launch(ctx, p)
		if err != nil {
			return a, err
		}
	}
	a.Wait = queued
	if err := ctx.Err(); err != nil {
		clean, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		return a, errors.Join(err, s.Destroy(clean, a.Node, a.Sandbox.ID))
	}
	return a, nil
}

func (s *Scheduler) launch(ctx context.Context, p placement) (Allocation, error) {
	sb, err := p.reservation.Start(ctx)
	a := Allocation{Sandbox: sb, Node: p.node.Name, Devices: p.devices}
	if err != nil {
		a.Sandbox.ID = p.reservation.ID()
		// CleanupPending still owns all resources until Destroy confirms release.
		state, getErr := p.node.Manager.Get(a.Sandbox.ID)
		if getErr == nil && state.State == sandbox.Failed {
			s.release(p.node, a.Sandbox.ID)
		}
		return a, err
	}
	return a, nil
}

func (s *Scheduler) release(n *host, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseLocked(n, id)
}

func (s *Scheduler) releaseLocked(n *host, id string) {
	for gpu, owner := range n.owners {
		if owner == id {
			delete(n.owners, gpu)
		}
	}
	delete(s.owned, id)
	n.Manager.ForgetFinished(id)
	s.notify()
}

func (s *Scheduler) Destroy(ctx context.Context, node, id string) error {
	for _, n := range s.nodes {
		if n.Name != node {
			continue
		}
		if err := n.Manager.Destroy(ctx, id); err != nil && err != sandbox.ErrNotFound {
			return err
		}
		s.release(n, id)
		return nil
	}
	return fmt.Errorf("unknown node %q: %w", node, sandbox.ErrNotFound)
}
