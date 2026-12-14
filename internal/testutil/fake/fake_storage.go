package fake

import (
	"context"
	"fmt"
	"sync"

	"cubikin/internal/sandbox"
)

type Storage struct {
	mu        sync.Mutex
	templates map[string]bool
	volumes   map[string]string
	hook      Hook
}

func NewStorage(hook Hook, templates ...string) *Storage {
	s := &Storage{templates: make(map[string]bool), volumes: make(map[string]string), hook: hook}
	for _, name := range templates {
		s.templates[name] = true
	}
	return s
}

func (s *Storage) CheckTemplate(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.templates[name] {
		return fmt.Errorf("%w: %s", sandbox.ErrTemplateNotFound, name)
	}
	return nil
}

func (s *Storage) Prepare(ctx context.Context, id, template string) error {
	if err := s.CheckTemplate(ctx, template); err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	if err := s.hook.check(ctx, "volume.prepare", id); err != nil {
		return sandbox.VolumeNotAcquired(err)
	}
	s.mu.Lock()
	if _, exists := s.volumes[id]; exists {
		s.mu.Unlock()
		return sandbox.VolumeNotAcquired(sandbox.ErrAlreadyExists)
	}
	s.volumes[id] = template
	s.mu.Unlock()
	return s.hook.check(ctx, "volume.prepared", id)
}

func (s *Storage) HasVolume(ctx context.Context, id string) (bool, error) {
	if err := s.hook.check(ctx, "volume.lookup", id); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.volumes[id]
	return ok, nil
}

func (s *Storage) RemoveVolume(ctx context.Context, id string) error {
	if err := s.hook.check(ctx, "volume.remove", id); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.volumes, id)
	return nil
}

func (s *Storage) AppendRecord(ctx context.Context, id, record string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := s.volumes[id]; !ok {
		return sandbox.ErrNotFound
	}
	s.volumes[id] += record
	return nil
}
