package dagster

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
)

func TestP1ScheduleReconcileMissingAndStartFailure(t *testing.T) {
	orch, st, wsID := setupTestOrchestrator(t)
	ctx := context.Background()
	m, _ := st.CreateModel(ctx, model.SqlModel{WorkspaceID: wsID, Name: "sched_m", SQL: "select 1"})
	tk, _ := st.CreateScheduledTask(ctx, model.ScheduledTask{WorkspaceID: wsID, Kind: "model", RefID: m.ID, Name: "sched_task", OutputName: "default.sched_m", Cron: "0 * * * *", Timezone: "UTC", ScheduleMode: "cron"})
	if _, err := orch.PublishRelease(ctx, PublishOptions{PublishRequest: scheduler.PublishRequest{
		WorkspaceID: wsID, TaskIDs: []string{tk.ID}, ExpectedScheduleRevisions: map[string]int{tk.ID: tk.ScheduleRevision},
	}}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	ws, _ := st.GetWorkspace(ctx, wsID)
	tk, _ = st.GetScheduledTask(ctx, wsID, tk.ID)
	tk.Enabled = true
	schedName := orch.ScheduleNameFor(ws.Slug, tk.ID)
	var mode string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Query string `json:"query"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(body.Query, "schedulesOrError"):
			if mode == "missing" {
				_, _ = w.Write([]byte(`{"data":{"schedulesOrError":{"results":[]}}}`))
			} else {
				_, _ = w.Write([]byte(fmt.Sprintf(`{"data":{"schedulesOrError":{"results":[{"name":%q,"scheduleState":{"status":"STOPPED"}}]}}}`, schedName)))
			}
		case strings.Contains(body.Query, "startSchedule"):
			_, _ = w.Write([]byte(`{"data":{"startSchedule":{"__typename":"ScheduleNotFoundError","message":"missing"}}}`))
		default:
			_, _ = w.Write([]byte(`{"data":{}}`))
		}
	}))
	defer srv.Close()
	orch.Client = NewClient(srv.URL, "ads_orchestrator")

	mode = "missing"
	issues, changed := orch.reconcileSchedules(ctx, ws, []model.ScheduledTask{tk})
	if len(issues) == 0 || changed || !strings.Contains(strings.Join(issues, ";"), "不存在") {
		t.Fatalf("missing Schedule must keep pending: issues=%v changed=%v", issues, changed)
	}
	mode = "startfail"
	issues, changed = orch.reconcileSchedules(ctx, ws, []model.ScheduledTask{tk})
	if len(issues) == 0 || !changed {
		t.Fatalf("failed start must be reported: issues=%v changed=%v", issues, changed)
	}
}
