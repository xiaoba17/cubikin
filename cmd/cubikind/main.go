//go:build linux

// cubikind owns a single-node Manager and serves local clients over HTTP/Unix.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"cubikin/internal/cloudhypervisor"
	"cubikin/internal/filestorage"
	"cubikin/internal/localapi"
	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
)

func run() error {
	socket := flag.String("socket", localapi.DefaultSocket(), "Unix socket for local clients")
	root := flag.String("root", "./data", "FileStorage root")
	kernel := flag.String("kernel", "", "PVH Guest kernel")
	vmm := flag.String("vmm", "cloud-hypervisor", "VMM executable")
	cpu := flag.Int("cpu", 1, "total vCPU budget")
	memory := flag.Int("memory", 512, "total memory budget in MiB")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	syscall.Umask(0077)
	disk, err := filestorage.New(*root, filestorage.Copy)
	if err != nil {
		return err
	}
	dir, err := os.Open(*root)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("lock storage root %s: %w", *root, err)
	}
	rt, err := cloudhypervisor.New(*vmm, *kernel, disk)
	if err != nil {
		return err
	}
	points, err := disk.Recover(context.Background())
	if err != nil {
		return err
	}
	m, err := sandbox.RecoverManager(sandbox.Resources{CPU: *cpu, MemoryMiB: *memory}, disk, rt, points)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(*socket), 0700); err != nil {
		return err
	}
	guard, err := os.OpenFile(*socket+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer guard.Close()
	if err := syscall.Flock(int(guard.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	listener, err := listenUnix(*socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(*socket, 0600); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	sched, err := scheduler.New(scheduler.Pack, scheduler.Node{Name: "local", Manager: m})
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler: localapi.ScheduledHandler(m, sched), BaseContext: func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, IdleTimeout: time.Minute,
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	log.Printf("listening on %s", *socket)
	select {
	case <-ctx.Done():
	case err = <-done:
		stop() // Cancel active request contexts if the listener failed.
	}
	wait, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if shutdownErr := server.Shutdown(wait); shutdownErr != nil {
		err = errors.Join(err, shutdownErr, server.Close())
	}
	if closeErr := sched.Close(wait); closeErr != nil {
		err = errors.Join(err, closeErr)
	}
	for _, sb := range m.List() {
		if sb.State == sandbox.Paused {
			continue
		}
		clean, end := context.WithTimeout(context.Background(), 15*time.Second)
		cleanupErr := m.Destroy(clean, sb.ID)
		end()
		if cleanupErr != nil {
			err = errors.Join(err, fmt.Errorf("destroy %s: %w", sb.ID, cleanupErr))
		}
	}
	return err
}

func listenUnix(path string) (net.Listener, error) {
	if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSocket != 0 {
		conn, err := net.DialTimeout("unix", path, time.Second)
		if err == nil {
			conn.Close()
			return nil, fmt.Errorf("socket %s already in use", path)
		}
		if errors.Is(err, syscall.ECONNREFUSED) {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
		}
	}
	return net.Listen("unix", path)
}

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
