// cubikin manages instances owned by a local cubikind process.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"text/tabwriter"

	"cubikin/internal/localapi"
	"cubikin/internal/sandbox"
	"cubikin/internal/scheduler"
	"golang.org/x/sys/unix"
)

const usage = `usage: cubikin [-socket PATH] COMMAND
  create [-wait] [-template busybox] [-cpu 1] [-memory 512]
  list
  exec ID -- PROGRAM [ARG ...]
  pause ID
  resume ID
  snapshot ID NAME
  snapshots
  clone [-wait] NAME
  delete-snapshot NAME
  pool [-template busybox] [-snapshot NAME] [-cpu 1] [-memory 512] [-replicas 1] [-idle 0] [-interval 100ms] NAME
  pools
  delete-pool NAME
  destroy ID`

func run(ctx context.Context, args []string) (int, error) {
	flags := flag.NewFlagSet("cubikin", flag.ContinueOnError)
	socket := flags.String("socket", localapi.DefaultSocket(), "cubikind Unix socket")
	flags.Usage = func() { fmt.Fprintln(flags.Output(), usage) }
	if err := flags.Parse(args); err != nil {
		return 2, err
	}
	args = flags.Args()
	if len(args) == 0 {
		return 2, errors.New(usage)
	}
	c := localapi.NewClient(*socket)
	defer c.CloseIdleConnections()
	switch args[0] {
	case "create":
		f := flag.NewFlagSet("create", flag.ContinueOnError)
		wait := f.Bool("wait", false, "queue for capacity within the create deadline")
		template := f.String("template", "busybox", "template name")
		cpu := f.Int("cpu", 1, "vCPUs")
		memory := f.Int("memory", 512, "memory in MiB")
		if err := f.Parse(args[1:]); err != nil {
			return 2, err
		}
		if f.NArg() != 0 {
			return 2, errors.New(usage)
		}
		spec := sandbox.Spec{Template: *template, Resources: sandbox.Resources{CPU: *cpu, MemoryMiB: *memory}}
		var sb sandbox.Sandbox
		path := "/sandboxes"
		if *wait {
			path += "?wait=true"
		}
		if err := c.Request(ctx, "POST", path, spec, &sb); err != nil {
			return 1, err
		}
		fmt.Println(sb.ID)
	case "list":
		if len(args) != 1 {
			return 2, errors.New(usage)
		}
		var list []sandbox.Sandbox
		if err := c.Request(ctx, "GET", "/sandboxes", nil, &list); err != nil {
			return 1, err
		}
		out := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(out, "ID\tSTATE\tTEMPLATE\tCPU\tMEMORY(MiB)")
		for _, sb := range list {
			fmt.Fprintf(out, "%s\t%s\t%s\t%d\t%d\n", sb.ID, sb.State, sb.Spec.Template, sb.Spec.CPU, sb.Spec.MemoryMiB)
		}
		if err := out.Flush(); err != nil {
			return 1, err
		}
	case "exec":
		if len(args) < 4 || args[2] != "--" {
			return 2, errors.New(usage)
		}
		task := sandbox.TaskSpec{Name: args[3], Args: args[4:]}
		var result localapi.ExecReply
		if err := c.Request(ctx, "POST", "/sandboxes/"+url.PathEscape(args[1])+"/exec", task, &result); err != nil {
			return 1, err
		}
		if _, err := os.Stdout.Write(result.Stdout); err != nil {
			return 1, err
		}
		if _, err := os.Stderr.Write(result.Stderr); err != nil {
			return 1, err
		}
		if result.StdoutTruncated || result.StderrTruncated {
			fmt.Fprintf(os.Stderr, "job %s: output truncated (stdout=%t, stderr=%t)\n", result.JobID, result.StdoutTruncated, result.StderrTruncated)
		}
		if result.Error != "" {
			return 1, fmt.Errorf("job %s (%s): %s", result.JobID, result.Status, result.Error)
		}
		if result.ExitCode != nil {
			return *result.ExitCode, nil
		}
		if sig := unix.SignalNum(result.Signal); sig != 0 {
			return 128 + int(sig), nil
		}
		return 1, fmt.Errorf("job %s: %s", result.JobID, result.Status)
	case "pool":
		f := flag.NewFlagSet("pool", flag.ContinueOnError)
		var spec scheduler.PoolSpec
		f.StringVar(&spec.Request.Spec.Template, "template", "busybox", "source template")
		f.StringVar(&spec.Request.Snapshot, "snapshot", "", "snapshot matching template and resources")
		f.IntVar(&spec.Request.Spec.CPU, "cpu", 1, "vCPUs per instance")
		f.IntVar(&spec.Request.Spec.MemoryMiB, "memory", 512, "MiB per instance")
		f.IntVar(&spec.Replicas, "replicas", 1, "target idle members")
		f.DurationVar(&spec.IdleTimeout, "idle", 0, "maximum idle time (zero disables expiry)")
		f.DurationVar(&spec.RefillInterval, "interval", 0, "delay between fills (default 100ms)")
		if err := f.Parse(args[1:]); err != nil {
			return 2, err
		}
		if f.NArg() != 1 {
			return 2, errors.New(usage)
		}
		if err := sandbox.ValidateStorageName(f.Arg(0)); err != nil {
			return 2, err
		}
		if err := c.Request(ctx, "PUT", "/pools/"+url.PathEscape(f.Arg(0)), spec, nil); err != nil {
			return 1, err
		}
	case "pools":
		if len(args) != 1 {
			return 2, errors.New(usage)
		}
		var pools []scheduler.PoolStatus
		if err := c.Request(ctx, "GET", "/pools", nil, &pools); err != nil {
			return 1, err
		}
		out := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(out, "NAME\tTEMPLATE\tSNAPSHOT\tREADY/TARGET\tBUILDING\tERROR")
		for _, p := range pools {
			fmt.Fprintf(out, "%s\t%s\t%s\t%d/%d\t%t\t%s\n", p.Name, p.Spec.Request.Spec.Template, p.Spec.Request.Snapshot, p.Ready, p.Spec.Replicas, p.Building, p.LastError)
		}
		if err := out.Flush(); err != nil {
			return 1, err
		}
	case "snapshot":
		if len(args) != 3 {
			return 2, errors.New(usage)
		}
		if err := sandbox.ValidateStorageName(args[2]); err != nil {
			return 2, err
		}
		var rec sandbox.SnapshotRecord
		if err := c.Request(ctx, "POST", "/sandboxes/"+url.PathEscape(args[1])+"/snapshots/"+url.PathEscape(args[2]), nil, &rec); err != nil {
			return 1, err
		}
		fmt.Println(rec.ID)
	case "snapshots":
		if len(args) != 1 {
			return 2, errors.New(usage)
		}
		var list []sandbox.SnapshotRecord
		if err := c.Request(ctx, "GET", "/snapshots", nil, &list); err != nil {
			return 1, err
		}
		out := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(out, "NAME\tSOURCE\tTEMPLATE\tCPU\tMEMORY(MiB)")
		for _, rec := range list {
			fmt.Fprintf(out, "%s\t%s\t%s\t%d\t%d\n", rec.ID, rec.SandboxID, rec.Spec.Template, rec.Spec.CPU, rec.Spec.MemoryMiB)
		}
		if err := out.Flush(); err != nil {
			return 1, err
		}
	case "clone", "delete-pool", "delete-snapshot", "pause", "resume", "destroy":
		query := ""
		if args[0] == "clone" && len(args) == 3 && args[1] == "-wait" {
			query = "?wait=true"
			args = []string{"clone", args[2]}
		}
		if len(args) != 2 {
			return 2, errors.New(usage)
		}
		if err := sandbox.ValidateStorageName(args[1]); err != nil {
			return 2, err
		}
		id := url.PathEscape(args[1])
		method, path := "POST", "/sandboxes/"+id+"/"+args[0]
		switch args[0] {
		case "clone":
			var sb sandbox.Sandbox
			if err := c.Request(ctx, "POST", "/snapshots/"+id+"/clone"+query, nil, &sb); err != nil {
				return 1, err
			}
			fmt.Println(sb.ID)
			return 0, nil
		case "delete-pool":
			method, path = "DELETE", "/pools/"+id
		case "delete-snapshot":
			method, path = "DELETE", "/snapshots/"+id
		case "destroy":
			method, path = "DELETE", "/sandboxes/"+id
		}
		if err := c.Request(ctx, method, path, nil, nil); err != nil {
			return 1, err
		}
	default:
		return 2, errors.New(usage)
	}
	return 0, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code, err := run(ctx, os.Args[1:])
	canceled := ctx.Err() != nil
	stop()
	switch {
	case errors.Is(err, flag.ErrHelp):
		code = 0
	case canceled:
		code = 130
	case err != nil:
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}
