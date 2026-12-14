package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cubikin/internal/cloudhypervisor"
	"cubikin/internal/filestorage"
	"cubikin/internal/localapi"
	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
	"cubikin/internal/testutil/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type unreliable struct {
	api               localapi.Client
	lose, blockDelete atomic.Bool
}

func (a *unreliable) Request(ctx context.Context, method, path string, in, out any) error {
	if method == "DELETE" && a.blockDelete.Load() {
		return errors.New("daemon unavailable")
	}
	if err := a.api.Request(ctx, method, path, in, out); err != nil {
		return err
	}
	if method == "PUT" && strings.HasPrefix(path, "/claims/") && a.lose.Swap(false) {
		return errors.New("lost reply")
	}
	return nil
}

var runID atomic.Int64

func runController(t *testing.T, cfg *rest.Config, api *unreliable) func() {
	t.Helper()
	mgr, err := newManager(cfg, api, 100*time.Millisecond, fmt.Sprintf("test%d-", runID.Add(1)))
	check(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			check(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("controller failed to stop")
		}
	}
	t.Cleanup(stop)
	return stop
}

func TestControlPlane(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("requires envtest binaries")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{"config/crds.yaml"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	check(t, err)
	t.Cleanup(func() { check(t, env.Stop()) })
	ctx := context.Background()
	kube, err := client.New(cfg, client.Options{})
	check(t, err)
	root := t.TempDir()
	kvm := os.Getenv("CUBIKIN_CONTROLLER_KVM") == "1"
	target := filepath.Join(root, "templates", "busybox.img")
	check(t, os.MkdirAll(filepath.Dir(target), 0700))
	if kvm {
		source := filepath.Join(os.Getenv("CUBIKIN_KVM_ROOT"), "templates", "busybox.img")
		check(t, exec.Command("cp", "--", source, target).Run())
		t.Log("Cloud Hypervisor backend")
	} else {
		check(t, os.WriteFile(target, []byte("base"), 0600))
		t.Log("simulated VM backend")
	}
	cap := sandbox.Resources{CPU: 3, MemoryMiB: 1536}
	socket := filepath.Join(root, "api.sock")
	open := func() (*sandbox.Manager, *scheduler.Scheduler, sandbox.Runtime, func()) {
		disk, err := filestorage.New(root, filestorage.Copy)
		check(t, err)
		points, err := disk.Recover(ctx)
		check(t, err)
		var backend sandbox.Runtime
		if kvm {
			backend, err = cloudhypervisor.New(os.Getenv("CUBIKIN_VMM"), os.Getenv("CUBIKIN_KERNEL"), disk)
			check(t, err)
		} else {
			backend = fake.NewRuntime(nil, disk)
		}
		m, err := sandbox.RecoverManager(cap, disk, backend, points)
		check(t, err)
		sched, err := scheduler.New(scheduler.Pack, scheduler.Node{Name: "local", Manager: m})
		check(t, err)
		ln, err := net.Listen("unix", socket)
		check(t, err)
		srv := &http.Server{Handler: localapi.ScheduledHandler(m, sched)}
		go srv.Serve(ln)
		stopped := false
		closeNode := func() {
			if stopped {
				return
			}
			stopped = true
			cleanup, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			check(t, srv.Shutdown(cleanup))
			check(t, sched.Close(cleanup))
			for _, sb := range m.List() {
				if sb.State != sandbox.Paused {
					check(t, m.Destroy(cleanup, sb.ID))
				}
			}
		}
		t.Cleanup(closeNode)
		return m, sched, backend, closeNode
	}
	m, sched, backend, closeNode := open()
	api := &unreliable{api: localapi.NewClient(socket)}
	t.Cleanup(api.api.CloseIdleConnections)

	key := client.ObjectKey{Namespace: "default", Name: "demo"}
	create := func(kind string) *unstructured.Unstructured {
		u := object(kind)
		u.SetNamespace(key.Namespace)
		u.SetName(key.Name)
		u.Object["spec"] = map[string]any{"template": "busybox", "cpu": int64(1), "memoryMiB": int64(512)}
		check(t, kube.Create(ctx, u))
		return u
	}
	await := func(kind, phase string) *unstructured.Unstructured {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for {
			u := object(kind)
			err := kube.Get(ctx, key, u)
			if phase == "gone" && apierrors.IsNotFound(err) {
				return nil
			}
			check(t, err)
			state, _, _ := unstructured.NestedString(u.Object, "status", "phase")
			generation, _, _ := unstructured.NestedInt64(u.Object, "status", "observedGeneration")
			if state == phase && generation == u.GetGeneration() {
				return u
			}
			if time.Now().After(deadline) {
				t.Fatalf("waiting for %s %s: %+v", kind, phase, u.Object)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	identity := func(u *unstructured.Unstructured) string {
		id, _, _ := unstructured.NestedString(u.Object, "status", "sandboxID")
		return id
	}
	original := create(instanceKind)
	r := &reconciler{Client: kube, api: api, kind: instanceKind}
	req := ctrl.Request{NamespacedName: key}
	_, err = r.Reconcile(ctx, req)
	check(t, err)
	if len(m.List()) != 0 {
		t.Fatal("created before finalizer")
	}
	api.lose.Store(true)
	if _, err := r.Reconcile(ctx, req); err == nil || err.Error() != "lost reply" {
		t.Fatalf("missing fault: %v", err)
	}
	if len(m.List()) != 1 {
		t.Fatal("no launch before reply loss")
	}
	id := m.List()[0].ID
	stop := runController(t, cfg, api)
	u := await(instanceKind, "Running")
	if identity(u) != id || len(m.List()) != 1 {
		t.Fatal("duplicate after lost response")
	}
	// Modify memory and disk before restarting both owners of transient state.
	exercise := func(restored bool) {
		t.Helper()
		task := sandbox.TaskSpec{Name: "step"}
		want := "step 1\n"
		if restored {
			want = "step 2\n"
		}
		if kvm {
			cmd := "/bin/busybox mkdir /ram && /bin/busybox mount -t tmpfs tmpfs /ram && echo memory >/ram/tag && echo disk >/tag"
			if restored {
				cmd = ":"
			}
			task = sandbox.TaskSpec{Name: "/bin/sh", Args: []string{"-ec", cmd + " && /bin/busybox cat /ram/tag /tag"}}
			want = "memory\ndisk\n"
		}
		var out localapi.ExecReply
		check(t, api.api.Request(ctx, "POST", "/sandboxes/"+id+"/exec", task, &out))
		if out.ExitCode == nil || *out.ExitCode != 0 || string(out.Stdout) != want || out.Error != "" {
			t.Fatalf("restored=%v reply=%+v", restored, out)
		}
		if restored && !kvm {
			data, err := os.ReadFile(filepath.Join(root, "volumes", id, "rootfs.img"))
			check(t, err)
			if string(data) != "basestep 1\nstep 2\n" {
				t.Fatalf("unexpected disk %q", data)
			}
		}
	}
	exercise(false)
	bad := u.DeepCopy()
	check(t, unstructured.SetNestedField(bad.Object, int64(2), "spec", "cpu"))
	if err := kube.Update(ctx, bad); !apierrors.IsInvalid(err) {
		t.Fatalf("immutable size changed: %v", err)
	}
	check(t, unstructured.SetNestedField(u.Object, "Paused", "spec", "desiredState"))
	check(t, kube.Update(ctx, u))
	u = await(instanceKind, "Paused")
	stop()
	closeNode()
	m, sched, backend, _ = open()
	recovered, err := m.Get(id)
	check(t, err)
	if recovered.Owner != string(original.GetUID()) || recovered.State != sandbox.Paused || m.Available() != (sandbox.Resources{CPU: 2, MemoryMiB: 1024}) {
		t.Fatalf("recovered=%+v budget=%+v", recovered, m.Available())
	}
	check(t, unstructured.SetNestedField(u.Object, "Running", "spec", "desiredState"))
	check(t, kube.Update(ctx, u))
	stop = runController(t, cfg, api)
	u = await(instanceKind, "Running")
	if identity(u) != id || len(m.List()) != 1 {
		t.Fatal("duplicate after restart")
	}

	exercise(true)
	create(poolKind)
	pool := await(poolKind, "Ready")
	check(t, unstructured.SetNestedField(pool.Object, int64(2), "spec", "replicas"))
	check(t, kube.Update(ctx, pool))
	pool = await(poolKind, "Ready")
	if ready, _, _ := unstructured.NestedInt64(pool.Object, "status", "readyReplicas"); ready != 2 || m.Available() != (sandbox.Resources{}) {
		t.Fatalf("wrong pool status: %+v", pool)
	}
	check(t, kube.Delete(ctx, pool))
	await(poolKind, "gone")
	if len(sched.Pools()) != 0 || len(m.List()) != 1 {
		t.Fatal("pool finalizer returned before drain")
	}
	stop()
	check(t, kube.Delete(ctx, u))
	api.blockDelete.Store(true)
	if _, err := r.Reconcile(ctx, req); err == nil {
		t.Fatal("missing deletion fault")
	}
	check(t, kube.Get(ctx, key, u))
	if !controllerutil.ContainsFinalizer(u, finalizer) || len(m.List()) != 1 {
		t.Fatal("lost cleanup responsibility")
	}
	api.blockDelete.Store(false)
	runController(t, cfg, api)
	await(instanceKind, "gone")
	if m.Available() != cap {
		t.Fatal("cleanup failed")
	}
	fresh := create(instanceKind)
	u = await(instanceKind, "Running")
	if fresh.GetUID() == original.GetUID() || identity(u) == id {
		t.Fatal("reused identity")
	}
	// A lost running machine must be replaced on periodic reconciliation,
	// even if no new Kubernetes event was delivered.
	lost := identity(u)
	// Stop only the backend. Keep the Manager record and charged budget,
	// as on an independent VMM process exit.
	check(t, backend.Stop(ctx, lost))
	deadline := time.Now().Add(60 * time.Second)
	for identity(u) == lost {
		if time.Now().After(deadline) {
			t.Fatal("lost instance not replaced")
		}
		time.Sleep(50 * time.Millisecond)
		u = await(instanceKind, "Running")
	}
	if len(m.List()) != 1 || m.List()[0].Owner != string(fresh.GetUID()) || m.List()[0].ID != identity(u) || m.Available().CPU != 2 {
		t.Fatal("incorrect replacement or leaked budget")
	}
	check(t, kube.Delete(ctx, u))
	await(instanceKind, "gone")
	if m.Available() != cap || len(m.List()) != 0 {
		t.Fatal("leaked resources")
	}
}
