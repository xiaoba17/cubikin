//go:build linux

package main

import (
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestListenUnix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "daemon.sock")
	if err := os.WriteFile(path, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := listenUnix(path); err == nil {
		t.Fatal("replaced regular file")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	ln, err := listenUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	if _, err := listenUnix(path); err == nil {
		t.Fatal("replaced active listener")
	}
	ln.Close()
	ln, err = listenUnix(path)
	if err != nil {
		t.Fatal(err)
	}
	ln.Close()
}
