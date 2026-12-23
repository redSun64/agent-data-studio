package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/sqlite"
	"github.com/cschleiden/go-workflows/client"
	"github.com/cschleiden/go-workflows/worker"
	"github.com/cschleiden/go-workflows/workflow"
	"github.com/google/uuid"
)

func appendLog(out string, msg string) {
	f, err := os.OpenFile(filepath.Join(filepath.Dir(out), "events.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err == nil {
		_, _ = fmt.Fprintf(f, "%s %s\n", time.Now().UTC().Format(time.RFC3339Nano), msg)
		_ = f.Close()
	}
}

func Step1(ctx context.Context, n int) (int, error) {
	appendLog(ResultPath(ctx), "step1")
	time.Sleep(200 * time.Millisecond)
	return n + 1, nil
}

func Step2(ctx context.Context, n int) (int, error) {
	appendLog(ResultPath(ctx), "step2-start")
	time.Sleep(2500 * time.Millisecond)
	appendLog(ResultPath(ctx), "step2-end")
	return n + 1, nil
}

func WriteResult(ctx context.Context, n int, out string) (string, error) {
	path := out
	if path == "" {
		path = ResultPath(ctx)
	}
	if err := os.WriteFile(path, []byte(fmt.Sprintf("result=%d\n", n)), 0o644); err != nil {
		return "", err
	}
	appendLog(path, fmt.Sprintf("result=%d", n))
	return fmt.Sprintf("result=%d", n), nil
}

func ResultPath(ctx context.Context) string {
	if v, ok := ctx.Value(resultPathKey{}).(string); ok {
		return v
	}
	return "/work/result.txt"
}

type resultPathKey struct{}

func AdsWorkflow(ctx workflow.Context, n int, out string) error {
	r1, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Step1, n).Get(ctx)
	if err != nil {
		return err
	}
	r2, err := workflow.ExecuteActivity[int](ctx, workflow.DefaultActivityOptions, Step2, r1).Get(ctx)
	if err != nil {
		return err
	}
	_, err = workflow.ExecuteActivity[string](ctx, workflow.DefaultActivityOptions, WriteResult, r2, out).Get(ctx)
	return err
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: workflows-sample <start|worker> [flags]")
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	db := fs.String("db", "/work/workflows.db", "sqlite workflow db")
	out := fs.String("out", "/work/result.txt", "result file")
	_ = fs.Parse(os.Args[2:])
	ctx := context.Background()
	b := sqlite.NewSqliteBackend(*db, sqlite.WithBackendOptions(
		backend.WithStickyTimeout(0),
		backend.WithWorkflowLockTimeout(3*time.Second),
		backend.WithActivityLockTimeout(3*time.Second),
	))
	defer b.Close()
	switch cmd {
	case "start":
		c := client.New(b)
		inst, err := c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{InstanceID: "ads-restart"}, AdsWorkflow, 1000, *out)
		if err != nil {
			fmt.Fprintln(os.Stderr, "start:", err)
			os.Exit(1)
		}
		fmt.Printf("started instance=%s execution=%s\n", inst.InstanceID, inst.ExecutionID)
	case "worker":
		w := worker.New(b, &worker.DefaultOptions)
		if err := w.RegisterWorkflow(AdsWorkflow); err != nil {
			fmt.Fprintln(os.Stderr, "register workflow:", err)
			os.Exit(1)
		}
		if err := w.RegisterActivity(Step1); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := w.RegisterActivity(Step2); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := w.RegisterActivity(WriteResult); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		workerCtx, cancel := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
		defer cancel()
		if err := w.Start(workerCtx); err != nil {
			fmt.Fprintln(os.Stderr, "start worker:", err)
			os.Exit(1)
		}
		fmt.Println("worker-running")
		<-workerCtx.Done()
		_ = w.WaitForCompletion()
		fmt.Println("worker-stopped")
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", cmd)
		os.Exit(2)
	}
	// keep uuid import used for instance diagnostics compatibility
	_ = uuid.Nil
	_ = backend.DefaultOptions
}
