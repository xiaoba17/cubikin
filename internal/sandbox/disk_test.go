package sandbox_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"cubikin/internal/filestorage"
)

type testDisk struct {
	*filestorage.Store
	root string
}

func newDisk(t *testing.T) *testDisk {
	t.Helper()
	root := t.TempDir()
	s, err := filestorage.New(root, filestorage.Copy)
	requireOK(t, err)
	d := &testDisk{Store: s, root: root}
	writeFile(t, d.templatePath(), "template data", 0400)
	return d
}

func (d *testDisk) templatePath() string {
	return filepath.Join(d.root, "templates", spec.Template+".img")
}

func writeFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func checkFile(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || string(data) != want {
		t.Fatalf("ReadFile(%q) = %q, %v; want %q", path, data, err, want)
	}
}

func checkVolume(t *testing.T, s *testDisk, id string, want bool) {
	t.Helper()
	got, err := s.HasVolume(context.Background(), id)
	if err != nil || got != want {
		t.Fatalf("HasVolume(%q) = %v, %v; want %v", id, got, err, want)
	}
}
