// Package localapi exposes one Manager to clients on a host-local Unix socket.
package localapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"time"

	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
)

func DefaultSocket() string {
	if path := os.Getenv("CUBIKIN_SOCKET"); path != "" {
		return path
	}
	if dir := os.Getenv("XDG_RUNTIME_DIR"); dir != "" {
		return filepath.Join(dir, "cubikin", "daemon.sock")
	}
	return filepath.Join(os.Getenv("HOME"), ".cubikin", "daemon.sock")
}

// Bytes are encoded as base64 by encoding/json, including non-UTF-8 Guest output.
type ExecReply struct {
	JobID                            string
	Status                           sandbox.JobStatus
	ExitCode                         *int
	Signal                           string
	Stdout, Stderr                   []byte
	StdoutTruncated, StderrTruncated bool
	Error                            string
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, sandbox.ErrInvalidSpec):
		status = http.StatusBadRequest
	case errors.Is(err, sandbox.ErrNotFound), errors.Is(err, sandbox.ErrTemplateNotFound):
		status = http.StatusNotFound
	case errors.Is(err, sandbox.ErrAlreadyExists), errors.Is(err, sandbox.ErrCapacity), errors.Is(err, sandbox.ErrBusy), errors.Is(err, sandbox.ErrNotRunning):
		status = http.StatusConflict
	case errors.Is(err, context.DeadlineExceeded):
		status = http.StatusGatewayTimeout
	}
	writeJSON(w, status, struct{ Error string }{err.Error()})
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil && dec.Decode(new(any)) != io.EOF {
		err = errors.New("expected a single JSON value")
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, struct{ Error string }{err.Error()})
		return false
	}
	return true
}

func created(w http.ResponseWriter, m *sandbox.Manager, sb sandbox.Sandbox, err error) {
	if err != nil {
		var ce *sandbox.CreateError
		if errors.As(err, &ce) && ce.SandboxID != "" {
			m.ForgetFinished(ce.SandboxID)
		}
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, sb)
}

func Handler(m *sandbox.Manager) http.Handler {
	sched, err := scheduler.New(scheduler.Pack, scheduler.Node{Name: "local", Manager: m})
	if err != nil {
		panic(err)
	}
	return ScheduledHandler(m, sched)
}

func ScheduledHandler(m *sandbox.Manager, sched *scheduler.Scheduler) http.Handler {
	mux := http.NewServeMux()
	registerClaims(mux, m, sched)
	instance := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if sched.Private(r.PathValue("id")) {
				fail(w, sandbox.ErrNotFound)
				return
			}
			h(w, r)
		})
	}
	mux.HandleFunc("GET /pools", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, sched.Pools())
	})
	mux.HandleFunc("PUT /pools/{name}", func(w http.ResponseWriter, r *http.Request) {
		var spec scheduler.PoolSpec
		if !decode(w, r, &spec) {
			return
		}
		if err := sched.SetPool(r.Context(), r.PathValue("name"), spec); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /pools/{name}", func(w http.ResponseWriter, r *http.Request) {
		if err := sched.DeletePool(r.Context(), r.PathValue("name")); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /sandboxes", func(w http.ResponseWriter, r *http.Request) {
		items := slices.DeleteFunc(m.List(), func(sb sandbox.Sandbox) bool { return sched.Private(sb.ID) })
		writeJSON(w, http.StatusOK, items)
	})
	mux.HandleFunc("POST /sandboxes", func(w http.ResponseWriter, r *http.Request) {
		var spec sandbox.Spec
		if !decode(w, r, &spec) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
		defer cancel()
		a, err := sched.Schedule(ctx, scheduler.Request{Spec: spec}, r.URL.Query().Get("wait") == "true")
		created(w, m, a.Sandbox, err)
	})
	instance("POST /sandboxes/{id}/exec", func(w http.ResponseWriter, r *http.Request) {
		var spec sandbox.TaskSpec
		if !decode(w, r, &spec) {
			return
		}
		result, err := m.Execute(r.Context(), r.PathValue("id"), spec)
		if err != nil && result.JobID == "" {
			fail(w, err)
			return
		}
		reply := ExecReply{
			JobID: result.JobID, Status: result.Status, ExitCode: result.ExitCode, Signal: result.Signal,
			Stdout: []byte(result.Stdout), Stderr: []byte(result.Stderr),
			StdoutTruncated: result.StdoutTruncated, StderrTruncated: result.StderrTruncated,
		}
		if err != nil {
			reply.Error = err.Error()
		}
		writeJSON(w, http.StatusOK, reply)
	})
	instance("DELETE /sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		id := r.PathValue("id")
		if err := sched.Destroy(ctx, "local", id); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /snapshots", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, m.ListSnapshots())
	})
	instance("POST /sandboxes/{id}/snapshots/{name}", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
		defer cancel()
		rec, err := m.Snapshot(ctx, r.PathValue("id"), r.PathValue("name"))
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, rec)
	})
	mux.HandleFunc("POST /snapshots/{name}/clone", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Minute)
		defer cancel()
		rec, err := m.GetSnapshot(r.PathValue("name"))
		if err != nil {
			fail(w, err)
			return
		}
		a, err := sched.Schedule(ctx, scheduler.Request{Snapshot: rec.ID, Spec: rec.Spec}, r.URL.Query().Get("wait") == "true")
		created(w, m, a.Sandbox, err)
	})
	mux.HandleFunc("DELETE /snapshots/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := sched.DeleteSnapshot(r.Context(), m, r.PathValue("id")); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	actions := map[string]func(context.Context, string) error{
		"POST /sandboxes/{id}/pause":  m.Pause,
		"POST /sandboxes/{id}/resume": m.Resume,
	}
	for pattern, action := range actions {
		instance(pattern, func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
			defer cancel()
			if err := action(ctx, r.PathValue("id")); err != nil {
				fail(w, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	return mux
}
