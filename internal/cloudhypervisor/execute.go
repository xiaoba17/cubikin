//go:build linux

package cloudhypervisor

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"time"

	"cubikin/internal/guestexec"
	"cubikin/internal/sandbox"
)

type guestConn struct {
	net.Conn
	reader *json.Decoder
	writer *json.Encoder
}

func dialGuest(ctx context.Context, vm *chVM) (*guestConn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(vm.dir, "exec.sock"))
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(4 * time.Second)
	if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	conn.SetDeadline(deadline)
	reader := bufio.NewReader(conn)
	if _, err = fmt.Fprintf(conn, "CONNECT %d\n", guestexec.Port); err == nil {
		var line string
		line, err = reader.ReadString('\n')
		if err == nil && !strings.HasPrefix(line, "OK ") {
			err = fmt.Errorf("vsock connect: %q", line)
		}
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	return &guestConn{conn, json.NewDecoder(io.LimitReader(reader, guestexec.MaxReply)), json.NewEncoder(conn)}, nil
}

func failedJob(ctx context.Context, err error) sandbox.JobOutcome {
	if ctx.Err() != nil {
		return sandbox.CanceledOutcome(ctx)
	}
	return sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobStartFailed}, Err: err}
}

func guestOutcome(ctx context.Context, reply guestexec.Reply) (sandbox.JobOutcome, error) {
	result := sandbox.JobResult{Stdout: string(reply.Stdout), Stderr: string(reply.Stderr), StdoutTruncated: reply.StdoutTruncated, StderrTruncated: reply.StderrTruncated}
	var err error
	switch reply.Status {
	case "exited":
		result.Status = sandbox.JobExited
		result.ExitCode = &reply.Code
	case "signaled":
		result.Status = sandbox.JobSignaled
		result.Signal = reply.Signal
	case "failed":
		result.Status = sandbox.JobStartFailed
		err = errors.New(reply.Error)
	case "canceled":
		o := sandbox.CanceledOutcome(ctx)
		result.Status = o.Result.Status
		err = o.Err
		if err == nil {
			err = context.Canceled
		}
	default:
		return sandbox.JobOutcome{}, fmt.Errorf("unexpected guest status %q", reply.Status)
	}
	return sandbox.JobOutcome{Result: result, Err: err}, nil
}

// A reservation cannot launch until it receives "run". After sending "run",
// losing the result requires a separate abort/reap acknowledgement or VMM exit.
func (r *Runtime) StartJob(ctx context.Context, req sandbox.TaskRequest) sandbox.JobExecution {
	outcomes := make(chan sandbox.JobOutcome, 1)
	reaped := make(chan struct{})
	go func() {
		defer close(reaped)
		vm := r.lookup(req.SandboxID)
		if vm == nil {
			outcomes <- failedJob(ctx, sandbox.ErrNotFound)
			return
		}
		request := guestexec.Request{Op: "start", ID: req.JobID, Argv: append([]string{req.Spec.Name}, req.Spec.Args...), Limit: req.Spec.OutputLimit}
		payload, err := json.Marshal(request)
		if err != nil || len(payload)+1 > guestexec.MaxRequest {
			outcomes <- failedJob(ctx, sandbox.ErrInvalidSpec)
			return
		}
		conn, err := dialGuest(ctx, vm)
		if err != nil {
			outcomes <- failedJob(ctx, err)
			return
		}
		defer conn.Close()
		var ack guestexec.Reply
		if _, err = conn.Write(append(payload, '\n')); err == nil {
			err = conn.reader.Decode(&ack)
		}
		if err != nil || ack.Status != "reserved" {
			if err == nil {
				err = fmt.Errorf("guest refused job: %s", ack.Error)
			}
			outcomes <- failedJob(ctx, err)
			return
		}
		if ctx.Err() != nil {
			outcomes <- sandbox.CanceledOutcome(ctx)
			return
		}
		err = conn.writer.Encode(guestexec.Request{Op: "run"})
		if err == nil {
			conn.SetDeadline(time.Time{})
			stop := context.AfterFunc(ctx, func() {
				// Bound the wait for confirmation. A lost reply is reconciled below.
				conn.SetDeadline(time.Now().Add(3 * time.Second))
				conn.writer.Encode(guestexec.Request{Op: "cancel"})
			})
			var reply guestexec.Reply
			err = conn.reader.Decode(&reply)
			stop()
			if err == nil {
				var o sandbox.JobOutcome
				o, err = guestOutcome(ctx, reply)
				if err == nil {
					outcomes <- o
					return
				}
			}
		}
		conn.Close()
		outcomes <- sandbox.JobOutcome{Result: sandbox.JobResult{Status: sandbox.JobUnknown}, Err: errors.Join(sandbox.ErrUnknownOutcome, err)}
		reconcileGuestJob(vm, req.JobID)
	}()
	return sandbox.JobExecution{Outcome: outcomes, Reaped: reaped}
}

func reconcileGuestJob(vm *chVM, id string) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		conn, err := dialGuest(ctx, vm)
		if err == nil {
			var reply guestexec.Reply
			if err = conn.writer.Encode(guestexec.Request{Op: "abort", ID: id}); err == nil {
				err = conn.reader.Decode(&reply)
			}
			conn.Close()
			if err == nil && reply.Status == "reaped" {
				cancel()
				return
			}
		}
		cancel()
		select {
		case <-vm.done:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}
