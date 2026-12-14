package fake

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"cubikin/internal/sandbox"
)

// Fixed fixtures simulate guest work on the instance’s private state.
func (r *Runtime) StartJob(ctx context.Context, req sandbox.TaskRequest) sandbox.JobExecution {
	out := make(chan sandbox.JobOutcome, 1)
	reaped := make(chan struct{})
	go func() {
		defer close(reaped)
		// A canceled job may already be registered but not yet dispatched.
		if err := r.hook.check(ctx, "job.start", req.JobID); err != nil {
			if ctx.Err() != nil {
				out <- sandbox.CanceledOutcome(ctx)
			} else {
				out <- sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobStartFailed}, Err: err}
			}
			return
		}
		r.mu.Lock()
		running := r.tasks[req.SandboxID] == vmStarted
		r.mu.Unlock()
		if !running {
			out <- sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobStartFailed}, Err: sandbox.ErrNotRunning}
			return
		}
		if req.Spec.Name == "disconnect" {
			// The response stream disappeared with a job still in flight.
			// Its execution owner remains reachable through job cancellation.
			out <- sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobUnknown}, Err: sandbox.ErrUnknownOutcome}
			<-ctx.Done()
			return
		}
		if req.Spec.Name == "step" {
			out <- r.step(ctx, req)
			return
		}
		out <- runFixture(ctx, req.Spec)
	}()
	return sandbox.JobExecution{Outcome: out, Reaped: reaped}
}

// capture retains a bounded prefix while consuming every chunk of the stream.
type capture struct {
	text      strings.Builder
	truncated bool
}

func (c *capture) append(chunk string, limit int) {
	remain := limit - c.text.Len()
	if len(chunk) > remain {
		chunk = chunk[:remain]
		c.truncated = true
	}
	c.text.WriteString(chunk)
}

func runFixture(ctx context.Context, spec sandbox.TaskSpec) sandbox.JobOutcome {
	var stdout, stderr capture
	code := 0
	switch spec.Name {
	case "hello":
		stdout.append("hello\n", spec.OutputLimit)
	case "exit7":
		stdout.append("hello\n", spec.OutputLimit)
		stderr.append("note\n", spec.OutputLimit)
		code = 7
	case "output":
		for i := 0; i < 128; i++ {
			stdout.append("abcd", spec.OutputLimit)
			stderr.append("xy", spec.OutputLimit)
		}
	case "wait":
		<-ctx.Done()
		return sandbox.CanceledOutcome(ctx)
	case "signal":
		return sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobSignaled, Signal: "SIGTERM"}}
	default:
		return sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobStartFailed}, Err: fmt.Errorf("unknown fixture %q", spec.Name)}
	}
	return sandbox.JobOutcome{Result: sandbox.JobResult{
		Status: sandbox.JobExited, ExitCode: &code, Stdout: stdout.text.String(), Stderr: stderr.text.String(),
		StdoutTruncated: stdout.truncated, StderrTruncated: stderr.truncated,
	}}
}

// step commits the disk write before publishing the corresponding PC and RAM.
// Manager keeps the job registered until both are complete.
func (r *Runtime) step(ctx context.Context, req sandbox.TaskRequest) sandbox.JobOutcome {
	if r.volume == nil {
		return sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobStartFailed}, Err: errors.New("step needs a writable fixture volume")}
	}
	g, err := r.runningGuest(req.SandboxID)
	if err != nil {
		return sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobStartFailed}, Err: err}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if ctx.Err() != nil {
		return sandbox.CanceledOutcome(ctx)
	}
	next := g.state.PC + 1
	line := fmt.Sprintf("step %d\n", next)
	if err := r.volume.AppendRecord(ctx, req.SandboxID, line); err != nil {
		if ctx.Err() != nil {
			return sandbox.CanceledOutcome(ctx)
		}
		code := 1
		var stderr capture
		stderr.append(err.Error(), req.Spec.OutputLimit)
		return sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobExited, ExitCode: &code, Stderr: stderr.text.String(), StderrTruncated: stderr.truncated}, Err: err}
	}
	g.state.PC = next
	binary.LittleEndian.PutUint64(g.state.Memory[:8], next)
	var stdout capture
	stdout.append(line, req.Spec.OutputLimit)
	code := 0
	return sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobExited, ExitCode: &code, Stdout: stdout.text.String(), StdoutTruncated: stdout.truncated}}
}
