package runner

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Result captures process output without leaking environment secrets.
type Result struct {
	Stdout   string
	Stderr   string
	ExitCode int
	Err      error
	Duration time.Duration
}

// Run executes a command in its own process group with a timeout. On timeout
// or cancellation the whole process tree is terminated.
func Run(ctx context.Context, timeout time.Duration, dir string, env []string, name string, args ...string) Result {
	return RunStream(ctx, timeout, dir, env, nil, name, args...)
}

// RunStream behaves like Run and optionally invokes onStdoutLine for each
// line printed to stdout as the process executes.
func RunStream(ctx context.Context, timeout time.Duration, dir string, env []string, onStdoutLine func(line string), name string, args ...string) Result {
	start := time.Now()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	if env != nil {
		cmd.Env = env
	} else {
		cmd.Env = os.Environ()
	}
	configureProcess(cmd)
	var stdout, stderr bytes.Buffer
	var mu sync.Mutex
	var pipeR *io.PipeReader
	var pipeW *io.PipeWriter
	var scanDone chan struct{}
	if onStdoutLine != nil {
		pipeR, pipeW = io.Pipe()
		cmd.Stdout = pipeW
		scanDone = make(chan struct{})
		go func() {
			defer close(scanDone)
			sc := bufio.NewScanner(pipeR)
			sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
			for sc.Scan() {
				line := sc.Text()
				mu.Lock()
				stdout.WriteString(line)
				stdout.WriteByte('\n')
				mu.Unlock()
				onStdoutLine(line)
			}
		}()
	} else {
		cmd.Stdout = &stdout
	}
	cmd.Stderr = &stderr
	err := cmd.Start()
	if err != nil {
		if pipeW != nil {
			_ = pipeW.Close()
		}
		if scanDone != nil {
			<-scanDone
		}
		return Result{Stdout: stdout.String(), Stderr: stderr.String(), ExitCode: -1, Err: err, Duration: time.Since(start)}
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var waitErr error
	select {
	case waitErr = <-done:
	case <-ctx.Done():
		killTree(cmd)
		<-done
		waitErr = ctx.Err()
	}
	if pipeW != nil {
		_ = pipeW.Close()
	}
	if scanDone != nil {
		<-scanDone
	}
	mu.Lock()
	outStr := stdout.String()
	mu.Unlock()
	res := Result{Stdout: outStr, Stderr: stderr.String(), Duration: time.Since(start)}
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
			res.Err = waitErr
		} else {
			res.ExitCode = -1
			res.Err = waitErr
		}
	}
	return res
}

// SafeEnv builds a minimal environment for Python/plugin workers so unrelated
// application secrets are not inherited. extra entries are appended.
func SafeEnv(extra map[string]string) []string {
	keep := []string{"PATH", "HOME", "TMPDIR", "TEMP", "TMP", "SYSTEMROOT", "COMSPEC"}
	env := []string{}
	for _, k := range keep {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	for k, v := range extra {
		env = append(env, k+"="+v)
	}
	return env
}

// Redact removes known secret values from text before persisting logs.
func Redact(text string, secrets []string) string {
	out := text
	for _, s := range secrets {
		if strings.TrimSpace(s) == "" || len(s) < 3 {
			continue
		}
		out = strings.ReplaceAll(out, s, "***")
	}
	return out
}

func MissingBinary(name string) error {
	if _, err := exec.LookPath(name); err != nil {
		return fmt.Errorf("未找到可执行程序 %s（请检查依赖安装或 ADS_*_BIN 配置）", name)
	}
	return nil
}
