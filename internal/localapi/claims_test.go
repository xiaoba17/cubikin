package localapi

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

func TestDuplicateClaim(t *testing.T) {
	disk := fake.NewStorage(nil, "busybox")
	m, err := sandbox.NewManager(sandbox.Resources{CPU: 8, MemoryMiB: 4096}, disk, fake.NewRuntime(nil, disk))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "srv.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := http.Server{Handler: Handler(m)}
	go srv.Serve(ln)
	defer srv.Close()
	c := NewClient(path)
	defer c.CloseIdleConnections()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	in := Claim{Spec: sandbox.Spec{Template: "busybox", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}, DesiredState: sandbox.Running}
	var wg sync.WaitGroup
	ids := make(chan string, 32)
	for range cap(ids) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var sb sandbox.Sandbox
			if err := c.Request(ctx, "PUT", "/claims/uid", in, &sb); err != nil {
				t.Error(err)
				return
			}
			ids <- sb.ID
		}()
	}
	wg.Wait()
	close(ids)
	if len(m.List()) != 1 || len(ids) != cap(ids) {
		t.Fatal(m.List())
	}
	for id := range ids {
		if id != m.List()[0].ID {
			t.Fatal("duplicate claim", id)
		}
	}
	for range 2 {
		if err := c.Request(ctx, "DELETE", "/claims/uid", nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.List()) != 0 || m.Available() != m.Capacity() {
		t.Fatal("claim leaked")
	}
}
