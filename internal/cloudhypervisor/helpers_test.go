//go:build linux

package cloudhypervisor

import (
	"context"
	"testing"
	"time"

	"cubikin/internal/filestorage"
)

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("channel barrier timed out")
	}
	var zero T
	return zero
}

func requireOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func checkVolume(t *testing.T, s *filestorage.Store, id string, want bool) {
	t.Helper()
	got, err := s.HasVolume(context.Background(), id)
	if err != nil || got != want {
		t.Fatalf("HasVolume(%q) = %v, %v; want %v", id, got, err, want)
	}
}
