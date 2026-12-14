//go:build linux

// cubikin-agent serves VM-local commands over virtio-vsock.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"cubikin/internal/guestexec"
	"github.com/mdlayher/vsock"
	"golang.org/x/sys/unix"
)

type output struct {
	data      []byte
	limit     int
	truncated bool
}

func (o *output) Write(p []byte) (int, error) {
	n := min(len(p), o.limit-len(o.data))
	o.data = append(o.data, p[:n]...)
	o.truncated = o.truncated || n < len(p)
	return len(p), nil
}

// Each job has its own PID-namespace init. Its exit (including SIGKILL from
// the guest agent) makes Linux terminate and reap the entire job subtree.
func supervise(argv []string) error {
	status := os.NewFile(3, "exit-status")
	if status == nil {
		return errors.New("missing status pipe")
	}
	defer status.Close()
	syscall.CloseOnExec(3)
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	result := guestexec.Reply{Status: "exited"}
	err := cmd.Run()
	var exit *exec.ExitError
	switch {
	case errors.As(err, &exit):
		st := exit.Sys().(syscall.WaitStatus)
		if st.Signaled() {
			result.Status = "signaled"
			result.Signal = unix.SignalName(st.Signal())
		} else {
			result.Code = exit.ExitCode()
		}
	case err != nil:
		result.Status = "failed"
		msg := err.Error()
		result.Error = msg[:min(512, len(msg))]
	}
	return json.NewEncoder(status).Encode(result)
}

func run(ctx context.Context, req guestexec.Request) guestexec.Reply {
	rd, wr, err := os.Pipe()
	if err != nil {
		return guestexec.Reply{Status: "failed", Error: err.Error()}
	}
	defer rd.Close()
	cmd := exec.CommandContext(ctx, "/sbin/cubikin-agent", append([]string{"supervise"}, req.Argv...)...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWPID}
	cmd.ExtraFiles = []*os.File{wr}
	stdout, stderr := output{limit: req.Limit}, output{limit: req.Limit}
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	wr.Close()
	result := guestexec.Reply{}
	switch {
	case err != nil && ctx.Err() != nil:
		result.Status = "canceled"
	case err != nil:
		result.Status = "failed"
		result.Error = err.Error()
	default:
		if err := json.NewDecoder(rd).Decode(&result); err != nil {
			result = guestexec.Reply{Status: "failed", Error: err.Error()}
		}
	}
	result.Stdout, result.Stderr = stdout.data, stderr.data
	result.StdoutTruncated, result.StderrTruncated = stdout.truncated, stderr.truncated
	return result
}

type job struct {
	cancel context.CancelFunc
	done   chan struct{}
}
type server struct {
	mu   sync.Mutex
	jobs map[string]*job
}

func (s *server) serve(c net.Conn) {
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	dec := json.NewDecoder(io.LimitReader(c, guestexec.MaxRequest+1024))
	enc := json.NewEncoder(c)
	var req guestexec.Request
	if dec.Decode(&req) != nil || req.ID == "" {
		return
	}
	s.mu.Lock()
	active := s.jobs[req.ID]
	if req.Op == "abort" {
		s.mu.Unlock()
		if active != nil {
			active.cancel()
			<-active.done
		}
		enc.Encode(guestexec.Reply{Status: "reaped"})
		return
	}
	if req.Op != "start" || active != nil || req.Limit < 1 || req.Limit > guestexec.MaxOutput || len(req.Argv) == 0 || req.Argv[0] == "" {
		s.mu.Unlock()
		enc.Encode(guestexec.Reply{Status: "failed", Error: "invalid or duplicate start"})
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	j := &job{cancel: cancel, done: make(chan struct{})}
	s.jobs[req.ID] = j
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		delete(s.jobs, req.ID)
		close(j.done)
		s.mu.Unlock()
	}()
	if enc.Encode(guestexec.Reply{Status: "reserved"}) != nil {
		return
	}
	var control guestexec.Request
	if dec.Decode(&control) != nil || control.Op != "run" {
		return
	}
	c.SetDeadline(time.Time{})
	// A cancel frame or a disconnected host both end this job.
	go func() {
		var msg guestexec.Request
		dec.Decode(&msg)
		cancel()
	}()
	result := run(ctx, req)
	c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	enc.Encode(result)
}

func main() {
	if len(os.Args) > 2 && os.Args[1] == "supervise" {
		if err := supervise(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	ln, err := vsock.Listen(guestexec.Port, nil)
	if err != nil {
		panic(err)
	}
	defer ln.Close()
	if len(os.Args) != 3 {
		panic("expected sandbox ID and kernel version")
	}
	fmt.Printf("CUBIKIN_READY %s kernel=%s root_write=ok\n", os.Args[1], os.Args[2])
	srv := server{jobs: make(map[string]*job)}
	for {
		c, err := ln.Accept()
		if err != nil {
			panic(err)
		}
		if c.RemoteAddr().(*vsock.Addr).ContextID != vsock.Host {
			c.Close()
			continue
		}
		go srv.serve(c)
	}
}
