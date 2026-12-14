// Package guestexec defines Cubikin's private single-job vsock protocol.
package guestexec

const Port = 4108
const MaxOutput = 64 << 10
const MaxRequest = 96 << 10
const MaxReply = 256 << 10

type Request struct {
	Op    string
	ID    string
	Argv  []string
	Limit int
}

type Reply struct {
	Status                           string
	Code                             int
	Signal, Error                    string
	Stdout, Stderr                   []byte
	StdoutTruncated, StderrTruncated bool
}
