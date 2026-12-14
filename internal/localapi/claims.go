package localapi

import (
	"context"
	"errors"
	"hash/crc32"
	"net/http"
	"sync"
	"time"

	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
)

type Claim struct {
	Spec         sandbox.Spec
	Snapshot     string
	DesiredState sandbox.State
}

// Serialize a UID through creation, binding and deletion. The lock also covers
// retries arriving after a disconnected client but before rollback is done.
func registerClaims(mux *http.ServeMux, m *sandbox.Manager, s *scheduler.Scheduler) {
	var locks [128]sync.Mutex
	handle := func(w http.ResponseWriter, r *http.Request) {
		uid := r.PathValue("uid")
		if err := sandbox.ValidateStorageName(uid); err != nil {
			fail(w, err)
			return
		}
		lock := &locks[crc32.ChecksumIEEE([]byte(uid))%uint32(len(locks))]
		lock.Lock()
		defer lock.Unlock()
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
		defer cancel()
		var current sandbox.Sandbox
		for _, sb := range m.List() {
			if sb.Owner == uid {
				current = sb
				break
			}
		}
		if r.Method == http.MethodDelete {
			if current.ID != "" {
				if err := s.Destroy(ctx, "local", current.ID); err != nil {
					fail(w, err)
					return
				}
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var claim Claim
		if !decode(w, r, &claim) {
			return
		}
		sb, err := ensureClaim(ctx, m, s, uid, current, claim)
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, sb)
	}
	mux.HandleFunc("PUT /claims/{uid}", handle)
	mux.HandleFunc("DELETE /claims/{uid}", handle)
}

func ensureClaim(ctx context.Context, m *sandbox.Manager, s *scheduler.Scheduler, uid string, sb sandbox.Sandbox, claim Claim) (sandbox.Sandbox, error) {
	if claim.DesiredState != sandbox.Running && claim.DesiredState != sandbox.Paused {
		return sb, sandbox.ErrInvalidSpec
	}
	if sb.State == sandbox.CleanupPending || sb.State == sandbox.Exited {
		if err := s.Destroy(ctx, "local", sb.ID); err != nil {
			return sb, err
		}
		sb = sandbox.Sandbox{}
	}
	if sb.ID == "" {
		attempt, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		a, err := s.Schedule(attempt, scheduler.Request{Spec: claim.Spec, Snapshot: claim.Snapshot}, true)
		sb = a.Sandbox
		if err != nil {
			if sb.ID != "" {
				if existing, e := m.Get(sb.ID); e == nil && existing.State == sandbox.CleanupPending {
					return sb, errors.Join(err, m.Bind(sb.ID, uid))
				}
			}
			return sb, err
		}
		if err := m.Bind(sb.ID, uid); err != nil {
			clean, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			return sb, errors.Join(err, s.Destroy(clean, "local", sb.ID))
		}
	} else if sb.Spec != claim.Spec {
		return sb, sandbox.ErrInvalidSpec
	}
	transition := m.Resume
	if claim.DesiredState == sandbox.Paused {
		transition = m.Pause
	}
	if err := transition(ctx, sb.ID); err != nil {
		return sb, err
	}
	return m.Get(sb.ID)
}
