package scheduler

import (
	"context"
	"errors"
	"sync"
	"time"

	"cubikin/internal/sandbox"
)

// groupFits is exact for a homogeneous group on disjoint nodes. Check before
// reserving anything so a waiting gang never ties up a partial allocation.
func groupFits(nodes []*host, r Request, count int, free bool) bool {
	for _, n := range nodes {
		res := n.Manager.Capacity()
		if free {
			res = n.Manager.Available()
		}
		slots := min(res.CPU/r.Spec.CPU, res.MemoryMiB/r.Spec.MemoryMiB)
		if r.GPUCount > 0 {
			slots = min(slots, len(n.matching(r, free))/r.GPUCount)
		}
		count -= slots
		if count <= 0 {
			return true
		}
	}
	return false
}

// plan runs under the queue lock. Group launches use fresh reservations;
// the pool can yield its slots but its VMs cannot become partial group grants.
func (s *Scheduler) plan(ctx context.Context, r Request, nodes []*host, count int) ([]placement, error) {
	if count == 1 {
		if a := s.claim(r); a != nil {
			return []placement{{warm: a}}, nil
		}
	} else if !groupFits(nodes, r, count, true) {
		return nil, sandbox.ErrCapacity
	}
	plans := make([]placement, 0, count)
	for range count {
		p, err := s.reserve(ctx, r, nodes)
		if err != nil {
			for _, held := range plans {
				_ = held.reservation.Cancel()
				s.releaseLocked(held.node, held.reservation.ID())
			}
			return nil, err
		}
		plans = append(plans, p)
	}
	return plans, nil
}

// ScheduleGroup delivers all members together. On failure the only returned
// IDs are cleanup debts, for which the caller must retry Destroy.
func (s *Scheduler) ScheduleGroup(ctx context.Context, r Request, count int, wait bool) ([]Allocation, error) {
	if count < 1 {
		return nil, sandbox.ErrInvalidSpec
	}
	if count == 1 {
		a, err := s.Schedule(ctx, r, wait)
		if err != nil {
			if a.Sandbox.ID == "" {
				return nil, err
			}
			clean, done := context.WithTimeout(context.Background(), 15*time.Second)
			defer done()
			if cleanupErr := s.Destroy(clean, a.Node, a.Sandbox.ID); cleanupErr != nil {
				return []Allocation{a}, errors.Join(err, cleanupErr)
			}
			return nil, err
		}
		return []Allocation{a}, err
	}
	start := time.Now()
	nodes, err := s.eligible(ctx, r)
	if err != nil {
		return nil, err
	}
	if !groupFits(nodes, r, count, false) {
		return nil, sandbox.ErrCapacity
	}
	plans, err := s.acquire(ctx, r, wait, nodes, count)
	if err != nil {
		return nil, err
	}
	queued := time.Since(start)
	launch, cancel := context.WithCancel(ctx)
	defer cancel()
	allocations := make([]Allocation, count)
	failures := make([]error, count)
	var wg sync.WaitGroup
	for i, p := range plans {
		wg.Add(1)
		go func() {
			defer wg.Done()
			allocations[i], failures[i] = s.launch(launch, p)
			allocations[i].Wait = queued
			if failures[i] != nil {
				cancel()
			}
		}()
	}
	wg.Wait()
	if err = errors.Join(append(failures, ctx.Err())...); err == nil {
		return allocations, nil
	}
	var pending []Allocation
	for _, a := range allocations {
		clean, stop := context.WithTimeout(context.Background(), 15*time.Second)
		cleanupErr := s.Destroy(clean, a.Node, a.Sandbox.ID)
		stop()
		if cleanupErr != nil {
			pending = append(pending, a)
			err = errors.Join(err, cleanupErr)
		}
	}
	return pending, err
}
