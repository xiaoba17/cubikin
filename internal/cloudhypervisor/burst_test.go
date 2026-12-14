//go:build linux

package cloudhypervisor

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
	"cubikin/internal/testutil/fake"
)

type delivery struct {
	allocation scheduler.Allocation
	latency    time.Duration
	err        error
}

func residentKiB(rt *Runtime, instances []sandbox.Sandbox) (int, error) {
	total := 0
	for _, sb := range instances {
		vm := rt.lookup(sb.ID)
		if vm == nil || vm.cmd == nil {
			return 0, fmt.Errorf("missing VMM %s", sb.ID)
		}
		status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", vm.cmd.Process.Pid))
		if err != nil {
			return 0, err
		}
		_, rss, ok := strings.Cut(string(status), "VmRSS:")
		if !ok {
			return 0, fmt.Errorf("no VmRSS for %s", sb.ID)
		}
		kb, err := strconv.Atoi(strings.Fields(rss)[0])
		if err != nil {
			return 0, err
		}
		total += kb
	}
	return total, nil
}

// Run four policies with identical 2-slot capacity and simultaneous arrivals.
// The deterministic fake mode exercises the entire harness without KVM.
func TestDeliveryBurst(t *testing.T) {
	filename := os.Getenv("CUBIKIN_BURST_CSV")
	if filename == "" {
		t.Skip("set CUBIKIN_BURST_CSV for KVM experiment")
	}
	runBurst(t, filename, false)
}
func TestSimulatedBurst(t *testing.T) {
	if testing.Short() {
		t.Skip("burst simulation")
	}
	output := os.Getenv("CUBIKIN_SIM_CSV")
	if output == "" {
		output = filepath.Join(t.TempDir(), "sim.csv")
	}
	runBurst(t, output, true)
}

func runBurst(t *testing.T, filename string, simulation bool) {
	root := os.Getenv("CUBIKIN_KVM_ROOT")
	if simulation {
		root = t.TempDir()
	}
	disk, err := filestorage.New(root, filestorage.Copy)
	requireOK(t, err)
	var backend sandbox.Runtime
	var real *Runtime
	mode := "kvm"
	task := sandbox.TaskSpec{Name: "/bin/busybox", Args: []string{"echo", "ready"}}
	want := "ready\n"
	rounds, hold := 15, 100*time.Millisecond
	if simulation {
		mode = "simulation"
		requireOK(t, os.WriteFile(filepath.Join(root, "templates", "busybox.img"), []byte("base"), 0600))
		backend = fake.NewRuntime(nil, disk)
		task = sandbox.TaskSpec{Name: "hello"}
		want = "hello\n"
		hold = 5 * time.Millisecond
		if os.Getenv("CUBIKIN_SIM_CSV") == "" {
			rounds = 2
		}
	} else {
		real, err = New(os.Getenv("CUBIKIN_VMM"), os.Getenv("CUBIKIN_KERNEL"), disk)
		requireOK(t, err)
		backend = real
	}
	capacity := sandbox.Resources{CPU: 2, MemoryMiB: 1024}
	m, err := sandbox.NewManager(capacity, disk, backend)
	requireOK(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	file, err := os.OpenFile(filename, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	requireOK(t, err)
	defer file.Close()
	w := csv.NewWriter(file)
	defer w.Flush()
	requireOK(t, w.Write([]string{"backend", "source", "pool", "round", "id", "hit", "wait_ns", "delivery_ns", "batch_ns", "idle_budget_mib", "idle_rss_kib", "outcome", "error"}))
	spec := sandbox.Spec{Template: "busybox", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	defer func() {
		for _, sb := range m.List() {
			requireOK(t, m.Destroy(context.Background(), sb.ID))
		}
		requireOK(t, m.DeleteSnapshot(context.Background(), "seed"))
	}()
	base, err := m.Create(ctx, spec)
	requireOK(t, err)
	_, err = m.Snapshot(ctx, base.ID, "seed")
	requireOK(t, err)
	requireOK(t, m.Destroy(ctx, base.ID))
	seen := map[string]bool{base.ID: true}
	for _, config := range []struct {
		source string
		size   int
	}{{"cold", 0}, {"clone", 0}, {"clone", 1}, {"clone", 2}} {
		func() {
			s, err := scheduler.New(scheduler.Pack, scheduler.Node{Name: "local", Manager: m})
			requireOK(t, err)
			defer func() {
				closeCtx, end := context.WithTimeout(context.Background(), 30*time.Second)
				defer end()
				requireOK(t, s.Close(closeCtx))
			}()
			req := scheduler.Request{Spec: spec}
			if config.source == "clone" {
				req.Snapshot = "seed"
			}
			if config.size > 0 {
				requireOK(t, s.SetPool(ctx, "burst", scheduler.PoolSpec{Request: req, Replicas: config.size}))
			}
			for round := 1; round <= rounds; round++ {
				deadline := time.Now().Add(2 * time.Minute)
				for config.size > 0 && s.Pools()[0].Ready != config.size {
					if ctx.Err() != nil || time.Now().After(deadline) {
						t.Fatalf("pool failed to reach target: %+v", s.Pools())
					}
					time.Sleep(10 * time.Millisecond)
				}
				rss := ""
				idle := m.List()
				if len(idle) != config.size {
					t.Fatalf("idle inventory %+v", idle)
				}
				if real != nil {
					kb, err := residentKiB(real, idle)
					requireOK(t, err)
					rss = strconv.Itoa(kb)
				}
				const count = 8
				results := make(chan delivery, count)
				start := make(chan struct{})
				var allReady sync.WaitGroup
				var arrival time.Time
				allReady.Add(count)
				for range count {
					go func() {
						allReady.Done()
						<-start
						request, stop := context.WithDeadline(ctx, arrival.Add(time.Minute))
						defer stop()
						a, err := s.Schedule(request, req, true)
						if err == nil {
							res, execErr := m.Execute(request, a.Sandbox.ID, task)
							err = execErr
							if err == nil && (res.ExitCode == nil || *res.ExitCode != 0 || res.Stdout != want || res.Stderr != "") {
								err = fmt.Errorf("invalid reply %+v", res)
							}
						}
						latency := time.Since(arrival)
						if a.Sandbox.ID != "" {
							time.Sleep(hold)
							clean, end := context.WithTimeout(context.Background(), 20*time.Second)
							cleanupErr := s.Destroy(clean, a.Node, a.Sandbox.ID)
							end()
							if cleanupErr != nil {
								err = fmt.Errorf("cleanup: %w (previous: %v)", cleanupErr, err)
							}
						}
						results <- delivery{a, latency, err}
					}()
				}
				allReady.Wait()
				arrival = time.Now()
				close(start)
				group := make([]delivery, count)
				for i := range group {
					group[i] = <-results
				}
				elapsed := time.Since(arrival)
				for _, d := range group {
					a := d.allocation
					failure, outcome := "", "ok"
					if d.err != nil {
						failure = d.err.Error()
						outcome = "error"
						switch {
						case errors.Is(d.err, context.Canceled):
							outcome = "cancelled"
						case errors.Is(d.err, context.DeadlineExceeded):
							outcome = "timeout"
						}
						t.Error(d.err)
					} else if seen[a.Sandbox.ID] {
						t.Errorf("duplicate %s", a.Sandbox.ID)
					}
					seen[a.Sandbox.ID] = true
					requireOK(t, w.Write([]string{mode, config.source, strconv.Itoa(config.size), strconv.Itoa(round), a.Sandbox.ID, strconv.FormatBool(a.Hit), fmt.Sprint(a.Wait.Nanoseconds()), fmt.Sprint(d.latency.Nanoseconds()), fmt.Sprint(elapsed.Nanoseconds()), strconv.Itoa(512 * len(idle)), rss, outcome, failure}))
				}
				w.Flush()
				requireOK(t, w.Error())
			}
		}()
		if len(m.List()) > 0 || m.Available() != capacity {
			t.Fatalf("budget leak %+v %+v", m.List(), m.Available())
		}
	}
}
