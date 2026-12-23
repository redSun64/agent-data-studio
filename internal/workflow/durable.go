package workflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/cschleiden/go-workflows/backend"
	"github.com/cschleiden/go-workflows/backend/sqlite"
	"github.com/cschleiden/go-workflows/client"
	"github.com/cschleiden/go-workflows/registry"
	"github.com/cschleiden/go-workflows/worker"
	wf "github.com/cschleiden/go-workflows/workflow"
)

// Only stable IDs enter the history. The immutable definition and step
// checkpoints stay in the application store and survive worker replays.
func RunStudioDAG(ctx wf.Context, ws, id string) error {
	_, err := wf.ExecuteActivity[string](ctx, wf.DefaultActivityOptions, "studio.run.v1", ws, id).Get(ctx)
	return err
}

func (m *Manager) consume(ctx context.Context, ws, id string) (string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	m.mu.Lock()
	if _, exists := m.active[id]; exists {
		m.mu.Unlock()
		return "", fmt.Errorf("already active: %s", id)
	}
	m.active[id] = cancel
	m.mu.Unlock()
	defer func() { m.mu.Lock(); delete(m.active, id); m.mu.Unlock() }()
	r, err := m.Store.GetRun(ctx, ws, id)
	if err != nil {
		return "", err
	}
	if r.Status != "running" && r.Status != "queued" {
		return r.Status, nil
	}
	if err = m.Store.SetRunRunning(ctx, id, r.StartedAt); err != nil {
		return "", err
	}
	r.Status = "running"
	m.executeRun(ctx, r)
	done, err := m.Store.GetRun(context.Background(), ws, id)
	if err != nil {
		return "", err
	}
	if done.Status == "running" || done.Status == "queued" {
		return "", fmt.Errorf("run interrupted: %s", id)
	}
	return done.Status, nil
}

func (m *Manager) dispatchLoop(ctx context.Context) {
	b := sqlite.NewSqliteBackend(filepath.Join(m.DataDir, "workflows.db"), sqlite.WithBackendOptions(
		backend.WithStickyTimeout(0), backend.WithWorkflowLockTimeout(10*time.Second), backend.WithActivityLockTimeout(10*time.Second)))
	defer b.Close()
	opts := worker.DefaultOptions
	opts.ActivityHeartbeatInterval = 2 * time.Second
	opts.WorkflowHeartbeatInterval = 2 * time.Second
	opts.MaxParallelActivityTasks = m.MaxConcurrent
	opts.ActivityPollers = 1
	opts.WorkflowPollers = 1
	w := worker.New(b, &opts)
	if err := w.RegisterWorkflow(RunStudioDAG); err != nil {
		panic(err)
	}
	if err := w.RegisterActivity(m.consume, registry.WithName("studio.run.v1")); err != nil {
		panic(err)
	}
	if err := w.Start(ctx); err != nil {
		panic(err)
	}
	defer w.WaitForCompletion()
	c := client.New(b)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		for ctx.Err() == nil {
			r, err := m.Store.NextQueuedWorkflowRun(ctx)
			if err != nil {
				break
			}
			if err = m.Store.SetRunRunning(ctx, r.ID, r.StartedAt); err != nil {
				break
			}
			_, err = c.CreateWorkflowInstance(ctx, client.WorkflowInstanceOptions{InstanceID: r.ID}, RunStudioDAG, r.WorkspaceID, r.ID)
			if err != nil && !errors.Is(err, backend.ErrInstanceAlreadyExists) {
				slog.Error("workflow enqueue failed", "run", r.ID, "error", err)
				_ = m.Store.ResetRunForRecovery(ctx, r.ID)
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-m.wakeCh:
		}
	}
}
