//go:build linux

package cloudhypervisor

import (
	"context"
	"crypto/sha256"
	"encoding/csv"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

func (s *startupStore) RestoreVolume(ctx context.Context, rec sandbox.SnapshotRecord, id string) (sandbox.RuntimeImage, error) {
	s.begin = time.Now()
	image, err := s.Store.RestoreVolume(ctx, rec, id)
	s.end = time.Now()
	return image, err
}

type compareRuntime struct {
	*startupRuntime
	loadBegin, startBegin time.Time
}

func (r *compareRuntime) Load(ctx context.Context, id string, image sandbox.RuntimeImage) error {
	r.loadBegin = time.Now()
	return r.startupBackend.Load(ctx, id, image)
}

func (r *compareRuntime) Start(ctx context.Context, id string) error {
	r.startBegin = time.Now()
	return r.startupBackend.Start(ctx, id)
}

func measuredSize(dir string) (logical, allocated int64, err error) {
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		st, err := d.Info()
		if err != nil {
			return err
		}
		logical += st.Size()
		allocated += st.Sys().(*syscall.Stat_t).Blocks * 512
		return nil
	})
	return
}

// TestCompareStartup uses a single snapshot for every clone and an equal budget
// on both paths. Use a fresh output file so interrupted runs remain diagnosable.
func TestCompareStartup(t *testing.T) {
	out := os.Getenv("CUBIKIN_COMPARE_CSV")
	if out == "" {
		t.Skip("set CUBIKIN_COMPARE_CSV for a 3 + 30 pair KVM experiment")
	}
	compare(t, out, false)
}

func TestSimulatedComparison(t *testing.T) {
	if testing.Short() {
		t.Skip("comparison simulation")
	}
	out := os.Getenv("CUBIKIN_SIM_COMPARE_CSV")
	if out == "" {
		out = filepath.Join(t.TempDir(), "compare.csv")
	}
	compare(t, out, true)
}

func compare(t *testing.T, out string, simulation bool) {
	root := os.Getenv("CUBIKIN_KVM_ROOT")
	mode := "kvm"
	if simulation {
		root = t.TempDir()
		mode = "simulation"
	}
	disk, err := filestorage.New(root, filestorage.Copy)
	requireOK(t, err)
	var rt startupBackend
	if simulation {
		requireOK(t, os.WriteFile(filepath.Join(root, "templates", "busybox.img"), nil, 0600))
		rt = fake.NewRuntime(nil, disk)
	} else {
		rt, err = New(os.Getenv("CUBIKIN_VMM"), os.Getenv("CUBIKIN_KERNEL"), disk)
		requireOK(t, err)
	}
	store := &startupStore{Store: disk}
	runtime := &compareRuntime{startupRuntime: &startupRuntime{startupBackend: rt}}
	spec := sandbox.Spec{Template: "busybox", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	manager, err := sandbox.NewManager(spec.Resources, store, runtime)
	requireOK(t, err)
	file, err := os.OpenFile(out, os.O_WRONLY|os.O_EXCL|os.O_CREATE, 0600)
	requireOK(t, err)
	defer file.Close()
	w := csv.NewWriter(file)
	row := func(fields ...string) {
		label := mode
		if fields[0] == "series" {
			label = "backend"
		}
		requireOK(t, w.Write(append(fields, label)))
		w.Flush()
		requireOK(t, w.Error())
	}
	row("series", "pair", "path", "id", "admit_ns", "disk_ns", "runtime_create_ns", "load_ns", "start_ns", "ready_wait_ns", "command_ns", "total_ns", "logical_bytes", "allocated_bytes", "error")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	destroy := func(id string) {
		t.Helper()
		clean, end := context.WithTimeout(context.Background(), 20*time.Second)
		defer end()
		requireOK(t, manager.Destroy(clean, id))
		checkVolume(t, disk, id, false)
		live, err := rt.HasRuntime(clean, id)
		requireOK(t, err)
		if live || manager.Available() != spec.Resources {
			t.Fatalf("resource leak after %s", id)
		}
		manager.ForgetFinished(id)
	}
	defer func() {
		for _, sb := range manager.List() {
			destroy(sb.ID)
		}
		for _, r := range manager.ListSnapshots() {
			requireOK(t, manager.DeleteSnapshot(context.Background(), r.ID))
		}
	}()
	shell := func(id, script string) string {
		t.Helper()
		result, err := manager.Execute(ctx, id, sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-ec", script}})
		requireOK(t, err)
		if result.ExitCode == nil || *result.ExitCode != 0 || result.Stderr != "" {
			t.Fatalf("validation: %+v", result)
		}
		return result.Stdout
	}
	started := time.Now()
	base, err := manager.Create(ctx, spec)
	requireOK(t, err)
	var marker string
	if simulation {
		_, err := manager.Execute(ctx, base.ID, sandbox.TaskSpec{Name: "step"})
		requireOK(t, err)
	} else {
		marker = shell(base.ID, "/bin/busybox mkdir /ramcheck; /bin/busybox mount -t tmpfs tmpfs /ramcheck; "+changePair)
		if len(strings.Fields(marker)) != 3 {
			t.Fatal("missing RAM or disk marker")
		}
	}
	capture := time.Now()
	point, err := manager.Snapshot(ctx, base.ID, "ready")
	elapsed := time.Since(capture)
	requireOK(t, err)
	dir := filepath.Join(root, "snapshots", point.ObjectID)
	logical, allocated, err := measuredSize(dir)
	requireOK(t, err)
	destroy(base.ID)
	ns := func(d time.Duration) string { return strconv.FormatInt(int64(d), 10) }
	row("setup", "0", "snapshot", base.ID, "", "", "", "", "", "", "", ns(elapsed), fmt.Sprint(logical), fmt.Sprint(allocated), "")
	row("setup", "0", "seed_to_destroy", base.ID, "", "", "", "", "", "", "", ns(time.Since(started)), "", "", "")
	digestOf := func() [32]byte {
		if !simulation {
			return artifactDigest(t, dir)
		}
		manifest, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
		requireOK(t, err)
		disk, err := os.ReadFile(filepath.Join(dir, "rootfs.img"))
		requireOK(t, err)
		return sha256.Sum256(append(manifest, disk...))
	}
	digest := digestOf()
	seen := map[string]bool{base.ID: true}
	task := sandbox.TaskSpec{Name: "/bin/busybox", Args: []string{"echo", "ready"}}
	want := "ready\n"
	if simulation {
		task = sandbox.TaskSpec{Name: "hello"}
		want = "hello\n"
	}
	for pair := 1; pair <= 33; pair++ {
		series := "sample"
		if pair <= 3 {
			series = "warmup"
		}
		order := []string{"cold", "clone"}
		if pair%2 == 0 {
			order[0], order[1] = order[1], order[0]
		}
		for _, path := range order {
			var sb sandbox.Sandbox
			attempt, stop := context.WithTimeout(ctx, time.Minute)
			start := time.Now()
			if path == "cold" {
				sb, err = manager.Create(attempt, spec)
			} else {
				sb, err = manager.CreateFromSnapshot(attempt, point.ID)
			}
			ready := time.Now()
			var res sandbox.JobResult
			if err == nil {
				res, err = manager.Execute(attempt, sb.ID, task)
			}
			end := time.Now()
			stop()
			if err == nil && (res.ExitCode == nil || *res.ExitCode != 0 || res.Stdout != want || res.Stderr != "" || seen[sb.ID]) {
				err = fmt.Errorf("invalid or repeated guest %s: %+v", sb.ID, res)
			}
			if err != nil {
				row(series, strconv.Itoa(pair), path, sb.ID, "", "", "", "", "", "", "", ns(end.Sub(start)), "", "", err.Error())
				t.Fatal(err)
			}
			seen[sb.ID] = true
			load := runtime.startBegin
			if path == "clone" {
				load = runtime.loadBegin
			}
			row(series, strconv.Itoa(pair), path, sb.ID,
				ns(store.begin.Sub(start)), ns(store.end.Sub(store.begin)), ns(load.Sub(store.end)),
				ns(runtime.startBegin.Sub(load)), ns(runtime.waitBegin.Sub(runtime.startBegin)),
				ns(ready.Sub(runtime.waitBegin)), ns(end.Sub(ready)), ns(end.Sub(start)), "", "", "")
			if simulation && path == "clone" {
				result, err := manager.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "step"})
				requireOK(t, err)
				content, err := os.ReadFile(disk.RootFSPath(sb.ID))
				requireOK(t, err)
				if result.Stdout != "step 2\n" || string(content) != "step 1\nstep 2\n" {
					t.Fatal("simulated state contaminated")
				}
			} else if path == "clone" {
				if got := shell(sb.ID, readPair); got != marker {
					t.Fatalf("clone contaminated: %q vs %q", got, marker)
				}
				if got := shell(sb.ID, changePair); got == marker {
					t.Fatal("clone writes missing")
				}
			} else if pair == 1 && !simulation {
				log, err := os.ReadFile(filepath.Join(rt.(*Runtime).lookup(sb.ID).dir, "guest.log"))
				requireOK(t, err)
				for _, line := range strings.Split(string(log), "\n") {
					if strings.Contains(line, "Mounted root") || strings.Contains(line, "/sbin/init") || strings.Contains(line, "CUBIKIN_READY") {
						t.Log(line)
					}
				}
			}
			destroy(sb.ID)
		}
	}
	if digest != digestOf() {
		t.Fatal("snapshot changed during clone")
	}
}
