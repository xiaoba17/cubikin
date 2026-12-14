package sandbox

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	ErrNotRunning     = errors.New("sandbox is not running")
	ErrSandboxClosing = errors.New("sandbox is being destroyed")
	ErrNoExecutor     = errors.New("runtime does not support execution")
	ErrUnknownOutcome = errors.New("execution result is unknown")
)

const MaxOutputBytes = 64 << 10 // Per stream, per job.

type TaskSpec struct {
	Timeout     time.Duration // Optional execution deadline, independent of the caller's wait.
	Name        string        // Guest executable or predefined Fake fixture.
	Args        []string      // Arguments after argv[0] on the real backend.
	OutputLimit int           // Bytes per stream; zero selects MaxOutputBytes.
}

type JobStatus string

const (
	JobExited      JobStatus = "Exited"
	JobSignaled    JobStatus = "Signaled"
	JobStartFailed JobStatus = "StartFailed"
	JobCanceled    JobStatus = "Canceled"
	JobTimedOut    JobStatus = "TimedOut"
	JobUnknown     JobStatus = "Unknown"
)

type JobResult struct {
	JobID                            string
	Status                           JobStatus
	ExitCode                         *int // Present only for a normal exit, including nonzero codes.
	Signal                           string
	Stdout, Stderr                   string
	StdoutTruncated, StderrTruncated bool
}

// CanceledOutcome preserves the first cancellation cause and identifies timeouts.
func CanceledOutcome(ctx context.Context) JobOutcome {
	cause := context.Cause(ctx)
	status := JobCanceled
	if errors.Is(cause, context.DeadlineExceeded) {
		status = JobTimedOut
	}
	return JobOutcome{Result: JobResult{Status: status}, Err: cause}
}

type job struct {
	cancel   context.CancelCauseFunc
	reported chan struct{}
	done     chan struct{}
	outcome  JobOutcome // Published by closing reported.
}

// Execute registers a job on a Running instance and waits for its result.
// If the caller stops waiting first, the returned ID still identifies the
// accepted job. Its owner continues cleanup independently of the caller.
func (m *Manager) Execute(ctx context.Context, id string, spec TaskSpec) (JobResult, error) {
	if spec.Timeout < 0 || spec.Name == "" || spec.OutputLimit < 0 || spec.OutputLimit > MaxOutputBytes {
		return JobResult{}, ErrInvalidSpec
	}
	if spec.OutputLimit == 0 {
		spec.OutputLimit = MaxOutputBytes
	}
	exec, ok := m.runtime.(Executor)
	if !ok {
		return JobResult{}, ErrNoExecutor
	}
	jobID, err := NewID()
	if err != nil {
		return JobResult{}, err
	}

	m.mu.Lock()
	e, ok := m.entries[id]
	if !ok {
		m.mu.Unlock()
		return JobResult{}, ErrNotFound
	}
	if e.view().State != Running {
		m.mu.Unlock()
		return JobResult{}, ErrNotRunning
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return JobResult{}, err
	}
	if _, exists := e.jobs[jobID]; exists {
		m.mu.Unlock()
		return JobResult{}, ErrAlreadyExists
	}
	jobCtx, cancel := context.WithCancelCause(ctx)
	j := &job{cancel: cancel, reported: make(chan struct{}), done: make(chan struct{})}
	e.jobs[jobID] = j
	m.mu.Unlock()

	spec.Args = append([]string(nil), spec.Args...)
	go m.runJob(jobCtx, exec, TaskRequest{SandboxID: id, JobID: jobID, Spec: spec}, e, j)
	select {
	case <-j.reported:
	case <-ctx.Done():
		// Return an already-published terminal result even if the caller's
		// cancellation arrived in the same scheduling interval.
		select {
		case <-j.reported:
		default:
			return JobResult{JobID: jobID, Status: JobUnknown}, ctx.Err()
		}
	}
	return j.outcome.Result, j.outcome.Err
}

func (m *Manager) runJob(ctx context.Context, exec Executor, req TaskRequest, e *entry, j *job) {
	if req.Spec.Timeout > 0 {
		timed, stopTimer := context.WithTimeout(ctx, req.Spec.Timeout)
		defer stopTimer()
		ctx = timed
	}
	run := exec.StartJob(ctx, req)
	outcome := <-run.Outcome
	outcome.Result.JobID = req.JobID
	reportBeforeReap := outcome.Result.Status == JobUnknown
	if reportBeforeReap {
		j.outcome = outcome
		close(j.reported)
	}
	<-run.Reaped
	j.cancel(nil) // Release the parent context registration.
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(e.jobs, req.JobID)
	if !reportBeforeReap {
		j.outcome = outcome
		close(j.reported)
	}
	close(j.done)
}

func (m *Manager) drainJobs(ctx context.Context, jobs []*job) error {
	if len(jobs) == 0 {
		return nil
	}
	// Broadcast before waiting so a slow job cannot prevent cancellation of
	// its siblings. CancelCauseFunc keeps the first cause across requests.
	for _, j := range jobs {
		j.cancel(ErrSandboxClosing)
	}
	wait, cancel := context.WithTimeout(ctx, m.cleanupTimeout)
	defer cancel()
	for _, j := range jobs {
		select {
		case <-j.done:
		case <-wait.Done():
			return fmt.Errorf("wait for job cleanup: %w", wait.Err())
		}
	}
	return nil
}
