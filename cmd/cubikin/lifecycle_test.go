package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cubikin/internal/filestorage"
	"cubikin/internal/localapi"
	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
	"cubikin/internal/testutil/fake"
)

func TestLifecycleCLI(t *testing.T) {
	root := t.TempDir()
	disk, err := filestorage.New(root, filestorage.Copy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "templates", "busybox.img"), []byte("base"), 0600); err != nil {
		t.Fatal(err)
	}
	capacity := sandbox.Resources{CPU: 1, MemoryMiB: 512}
	manager, err := sandbox.NewManager(capacity, disk, fake.NewRuntime(nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "test.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := http.Server{Handler: localapi.Handler(manager)}
	go srv.Serve(ln)
	defer srv.Close()
	t.Setenv("CUBIKIN_SOCKET", path)
	ctx := context.Background()
	cli := func(args ...string) {
		t.Helper()
		if code, err := run(ctx, args); code != 0 || err != nil {
			t.Fatalf("%v: %d %v", args, code, err)
		}
	}
	cli("create")
	source := manager.List()[0].ID
	cli("snapshot", source, "ready")
	cli("pause", source)
	cli("snapshots")
	if len(manager.ListSnapshots()) != 1 || manager.List()[0].State != sandbox.Paused {
		t.Fatal("private point exposed or not paused")
	}
	if code, _ := run(ctx, []string{"clone", "ready"}); code == 0 {
		t.Fatal("paused budget reused")
	}
	cli("resume", source)
	cli("exec", source, "--", "hello")
	cli("destroy", source)
	cli("pool", "-snapshot", "ready", "-replicas", "1", "warm")
	cli("pools")
	c := localapi.NewClient(path)
	defer c.CloseIdleConnections()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var pools []scheduler.PoolStatus
		if err := c.Request(ctx, "GET", "/pools", nil, &pools); err != nil {
			t.Fatal(err)
		}
		if len(pools) == 1 && pools[0].Ready == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(pools)
		}
		time.Sleep(time.Millisecond)
	}
	var public []sandbox.Sandbox
	if err := c.Request(ctx, "GET", "/sandboxes", nil, &public); err != nil || len(public) != 0 {
		t.Fatal(public, err)
	}
	idle := manager.List()[0].ID
	if code, _ := run(ctx, []string{"destroy", idle}); code == 0 {
		t.Fatal("private VM destroyed")
	}
	cli("clone", "-wait", "ready")
	branch := manager.List()[0].ID
	if branch != idle {
		t.Fatal("unexpected pool miss")
	}
	cli("delete-pool", "warm")
	if branch == source {
		t.Fatal("clone reused identity")
	}
	cli("delete-snapshot", "ready")
	cli("exec", branch, "--", "hello")
	cli("destroy", branch)
	if len(manager.ListSnapshots()) != 0 || manager.Available() != capacity {
		t.Fatal("resource leak")
	}
}
