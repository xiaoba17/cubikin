package filestorage_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"cubikin/internal/filestorage"
	"cubikin/internal/sandbox"
	"cubikin/internal/testutil/fake"
)

func TestDaemonRecovery(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	capacity := sandbox.Resources{CPU: 2, MemoryMiB: 1024}
	spec := sandbox.Spec{Template: "base", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	open := func(hook fake.Hook) (*sandbox.Manager, *filestorage.Store, *fake.Runtime) {
		disk, err := filestorage.New(root, filestorage.Copy)
		ok(err)
		points, err := disk.Recover(ctx)
		ok(err)
		rt := fake.NewRuntime(hook, disk)
		m, err := sandbox.RecoverManager(capacity, disk, rt, points)
		ok(err)
		return m, disk, rt
	}
	m, disk, rt := open(nil)
	ok(os.WriteFile(filepath.Join(root, "templates", "base.img"), []byte("template"), 0600))
	sb, err := m.Create(ctx, spec)
	ok(err)
	ok(m.Bind(sb.ID, "uid"))
	state := fake.GuestState{PC: 42, Memory: [64]byte{9}}
	ok(rt.SetGuestState(sb.ID, state))
	ok(disk.AppendRecord(ctx, sb.ID, "first"))
	_, err = m.Snapshot(ctx, sb.ID, "public")
	ok(err)
	ok(disk.AppendRecord(ctx, sb.ID, "second"))
	ok(m.Pause(ctx, sb.ID))
	lost, err := m.Create(ctx, spec)
	ok(err)
	_, err = disk.RuntimeDir(lost.ID)
	ok(err)
	unowned := filepath.Join(root, "volumes", "unowned")
	ok(os.Mkdir(unowned, 0700))
	unfinished := sandbox.SnapshotRecord{ObjectID: "incomplete", SandboxID: lost.ID}
	if err := disk.Save(ctx, unfinished, func(string) ([]byte, error) { return nil, context.Canceled }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// Simulate process exit. Use fresh stores, managers and runtime maps.
	m, disk, _ = open(func(_ context.Context, step, _ string) error {
		if step == "runtime.ready" {
			return errors.New("injected")
		}
		return nil
	})
	if len(m.List()) != 1 || m.List()[0].Owner != "uid" || m.List()[0].State != sandbox.Paused || len(m.ListSnapshots()) != 1 || m.Available() != spec.Resources {
		t.Fatal("lost identity, catalog or budget", m.List(), m.ListSnapshots(), m.Available())
	}
	points, err := disk.Recover(ctx)
	ok(err)
	if _, err := sandbox.RecoverManager(sandbox.Resources{CPU: 1, MemoryMiB: 256}, disk, fake.NewRuntime(nil, disk), points); !errors.Is(err, sandbox.ErrCapacity) {
		t.Fatalf("overcommitted paused budget: %v", err)
	}
	if _, err := os.Stat(unowned); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{filepath.Dir(disk.RootFSPath(lost.ID)), filepath.Join(root, "snapshots", "incomplete")} {
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatal("orphan", dir, err)
		}
	}
	if err := m.Resume(ctx, sb.ID); err == nil {
		t.Fatal("expected failed ready check")
	}
	m, disk, rt = open(nil)
	ok(m.Resume(ctx, sb.ID))
	clone, err := m.CreateFromSnapshot(ctx, "public")
	ok(err)
	for id, want := range map[string]string{sb.ID: "templatefirstsecond", clone.ID: "templatefirst"} {
		got, err := rt.GuestState(id)
		ok(err)
		if got != state {
			t.Fatal("lost memory", got)
		}
		data, err := os.ReadFile(disk.RootFSPath(id))
		ok(err)
		if string(data) != want {
			t.Fatal("wrong disk", string(data))
		}
		ok(m.Destroy(ctx, id))
	}
	ok(m.DeleteSnapshot(ctx, "public"))
	m, _, _ = open(nil)
	if len(m.List())+len(m.ListSnapshots()) != 0 || m.Available() != capacity {
		t.Fatal("deleted object resurrected")
	}
}

type brokenPublisher struct{ *filestorage.Store }

func (b brokenPublisher) Publish(sandbox.Checkpoint) error { return errors.New("publish failed") }

func TestCheckpointPublishFailure(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	disk, err := filestorage.New(root, filestorage.Copy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := disk.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "templates", "base.img"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	spec := sandbox.Spec{Template: "base", Resources: sandbox.Resources{CPU: 1, MemoryMiB: 512}}
	m, err := sandbox.NewManager(spec.Resources, brokenPublisher{disk}, fake.NewRuntime(nil, disk))
	if err != nil {
		t.Fatal(err)
	}
	sb, err := m.Create(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Snapshot(ctx, sb.ID, "public"); err == nil {
		t.Fatal("published on failure")
	}
	if err := m.Pause(ctx, sb.ID); err == nil {
		t.Fatal("paused without a committed point")
	}
	if len(m.ListSnapshots()) != 0 || m.List()[0].State != sandbox.Running || m.Available() != (sandbox.Resources{}) {
		t.Fatal("source or catalog changed")
	}
	if _, err := m.Execute(ctx, sb.ID, sandbox.TaskSpec{Name: "step"}); err != nil {
		t.Fatal(err)
	}
	if err := m.Destroy(ctx, sb.ID); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(filepath.Join(root, "snapshots")); err != nil || len(entries) > 0 {
		t.Fatal("capture leak", entries, err)
	}
}
