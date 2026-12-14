//go:build linux

package cloudhypervisor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"cubikin/internal/sandbox"
)

const chImageVersion = "cloud-hypervisor/full-v1"

func fileURL(dir string) string { return (&url.URL{Scheme: "file", Path: dir}).String() }

func (vm *chVM) api(ctx context.Context, method, path string, body any, output any) error {
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://localhost/api/v1/"+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	tr := &http.Transport{DisableKeepAlives: true, DialContext: func(c context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(c, "unix", filepath.Join(vm.dir, "api.sock"))
	}}
	defer tr.CloseIdleConnections()
	rsp, err := tr.RoundTrip(req)
	if err != nil {
		return err
	}
	defer rsp.Body.Close()
	if rsp.StatusCode/100 != 2 {
		message, _ := io.ReadAll(io.LimitReader(rsp.Body, 8192))
		return fmt.Errorf("VMM %s: %s %s", path, rsp.Status, message)
	}
	if output != nil {
		return json.NewDecoder(rsp.Body).Decode(output)
	}
	return nil
}

// The known agent-equipped guest supports BusyBox. Only an actual command
// reply establishes liveness after restore, irrespective of old serial output.
func (r *Runtime) guestCheck(ctx context.Context, id string, syncDisk bool) error {
	token, err := sandbox.NewID()
	if err != nil {
		return err
	}
	probe, stop := context.WithTimeout(ctx, 4*time.Second)
	defer stop()
	script := "printf '%s' \"$1\""
	if syncDisk {
		script = "/bin/busybox sync && " + script
	}
	job := r.StartJob(probe, sandbox.TaskRequest{SandboxID: id, JobID: token, Spec: sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-c", script, "probe", token}, OutputLimit: 256}})
	var out sandbox.JobOutcome
	select {
	case out = <-job.Outcome:
	case <-probe.Done():
		return probe.Err()
	}
	if out.Err != nil {
		return out.Err
	}
	if out.Result.ExitCode == nil || *out.Result.ExitCode != 0 || out.Result.Stdout != token {
		return fmt.Errorf("guest check failed: %+v", out.Result)
	}
	return nil
}

func (r *Runtime) Freeze(ctx context.Context, id, dir string) ([]byte, error) {
	vm := r.lookup(id)
	if vm == nil {
		return nil, sandbox.ErrNotRunning
	}
	if err := r.guestCheck(ctx, id, true); err != nil {
		return nil, fmt.Errorf("quiesce guest: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Finish dispatched VMM I/O before allowing rollback to thaw the source
	// and unlink artifacts; callers can still cancel before publication.
	op, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	if err := vm.api(op, "PUT", "vm.pause", nil, nil); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := vm.api(op, "PUT", "vm.snapshot", map[string]string{"destination_url": fileURL(dir)}, nil); err != nil {
		return nil, err
	}
	return []byte(chImageVersion), ctx.Err()
}

func (r *Runtime) Thaw(ctx context.Context, id string) error {
	vm := r.lookup(id)
	if vm == nil {
		return sandbox.ErrNotRunning
	}
	var info struct{ State string }
	if err := vm.api(ctx, "GET", "vm.info", nil, &info); err != nil {
		return err
	}
	switch strings.ToLower(info.State) {
	case "running":
		return nil
	case "paused":
		return vm.api(ctx, "PUT", "vm.resume", nil, nil)
	default:
		return fmt.Errorf("cannot thaw VMM in state %q", info.State)
	}
}

// Load prepares a per-attempt restore view. Only host-side bindings change;
// device IDs, CPU topology and all other VMM configuration are preserved.
func (r *Runtime) Load(ctx context.Context, id string, image sandbox.RuntimeImage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	vm := r.lookup(id)
	if vm == nil {
		return sandbox.ErrNotFound
	}
	if string(image.Metadata) != chImageVersion {
		return errors.New("unsupported Cloud Hypervisor snapshot")
	}
	view := filepath.Join(vm.dir, "restore")
	if err := os.Mkdir(view, 0700); err != nil {
		return err
	}
	config, err := os.ReadFile(filepath.Join(image.Directory, "config.json"))
	if err != nil {
		return err
	}
	var cfg map[string]any
	dec := json.NewDecoder(bytes.NewReader(config))
	dec.UseNumber()
	if err := dec.Decode(&cfg); err != nil {
		return err
	}
	disks, ok := cfg["disks"].([]any)
	if !ok || len(disks) != 1 {
		return errors.New("expected one snapshot disk")
	}
	disk, ok := disks[0].(map[string]any)
	vsock, hasVsock := cfg["vsock"].(map[string]any)
	serial, hasSerial := cfg["serial"].(map[string]any)
	if !ok || !hasVsock || !hasSerial {
		return errors.New("invalid snapshot device configuration")
	}
	disk["path"] = r.storage.RootFSPath(id)
	vsock["socket"] = filepath.Join(vm.dir, "exec.sock")
	serial["file"] = filepath.Join(vm.dir, "guest.log")
	for _, name := range []string{"memory-ranges", "state.json"} {
		src := filepath.Join(image.Directory, name)
		info, err := os.Stat(src)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return fmt.Errorf("invalid snapshot artifact %s", name)
		}
		// Manager pins the source until Ready. Copy mode finishes reading all
		// guest RAM before resuming; the view may live on a different filesystem.
		if err := os.Symlink(src, filepath.Join(view, name)); err != nil {
			return err
		}
	}
	config, err = json.Marshal(cfg)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(view, "config.json"), config, 0600); err != nil {
		return err
	}
	vm.restoreDir = view
	return nil
}
