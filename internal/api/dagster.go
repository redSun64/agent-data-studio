package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/dagster"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func (s *Server) authDagsterInternal(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// D15: Fail closed when internal token is missing or mismatched!
		expected := strings.TrimSpace(s.cfg.DagsterInternalToken)
		if expected == "" {
			writeError(w, http.StatusServiceUnavailable, "internal_token_unconfigured", "ADS_DAGSTER_INTERNAL_TOKEN 未配置，拒绝内部调度调用")
			return
		}
		got := strings.TrimSpace(r.Header.Get("X-ADS-Internal-Token"))
		if subtle.ConstantTimeCompare([]byte(got), []byte(expected)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized", "内部调度鉴权失败")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleDagsterLiveState(w http.ResponseWriter, r *http.Request) {
	payload, err := s.dg.BuildLiveState(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleDagsterBootstrap(w http.ResponseWriter, r *http.Request) {
	payload, err := s.dg.BuildBootstrap(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func (s *Server) handleDagsterGetRelease(w http.ResponseWriter, r *http.Request) {
	rel, err := s.store.GetDagsterRelease(r.Context(), chi.URLParam(r, "releaseId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "发布快照不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rel)
}

func (s *Server) handleDagsterProbeReport(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if err := s.store.UpdateDagsterReleaseProbe(r.Context(), chi.URLParam(r, "releaseId"), req.OK, req.Error); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"recorded": true})
}

func (s *Server) handleDagsterExecuteNode(w http.ResponseWriter, r *http.Request) {
	var req dagster.ExecuteRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	res := s.dg.ExecuteNode(r.Context(), req)
	status := http.StatusOK
	if !res.OK {
		status = http.StatusUnprocessableEntity
	}
	writeJSON(w, status, res)
}

// ---------- Public workspace Dagster endpoints ----------

func (s *Server) handleDagsterStatus(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	st, err := s.store.GetDagsterState(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	enabled := s.dg.Enabled()
	healthy := false
	loadedMeta := dagster.RepoMetadata{}
	healthErr := ""
	if enabled {
		if err := s.dg.Client.HealthCheck(r.Context()); err != nil {
			healthErr = err.Error()
		} else {
			healthy = true
			if m, merr := s.dg.Client.GetLoadedMetadata(r.Context()); merr == nil {
				loadedMeta = m
			} else {
				healthErr = merr.Error()
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"engine":      "dagster",
		"enabled":     enabled,
		"healthy":     healthy,
		"healthError": healthErr,
		"state":       st,
		"loadedMeta":  loadedMeta,
	})
}

func (s *Server) handleDagsterListReleases(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListDagsterReleases(r.Context(), ws.ID, 50)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	out := make([]map[string]any, 0, len(list))
	for _, rel := range list {
		var snap dagster.ReleaseSnapshot
		_ = json.Unmarshal(rel.Snapshot, &snap)
		out = append(out, map[string]any{
			"releaseId":     rel.ID,
			"seq":           rel.Seq,
			"status":        rel.Status,
			"baseReleaseId": rel.BaseReleaseID,
			"taskCount":     len(snap.Tasks),
			"actor":         rel.Actor,
			"probeError":    rel.ProbeError,
			"dagsterLoaded": rel.DagsterLoaded,
			"diff":          rel.Diff,
			"createdAt":     rel.CreatedAt,
			"activatedAt":   rel.ActivatedAt,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"releases": out})
}

func (s *Server) handleDagsterPlanView(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	q := r.URL.Query()
	lb, _ := strconv.Atoi(q.Get("lookbackHours"))
	la, _ := strconv.Atoi(q.Get("lookaheadHours"))
	items, err := s.dg.BuildSchedulePlanView(r.Context(), ws.ID, q.Get("taskId"), q.Get("bizDate"), lb, la)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"plans": items, "engine": "dagster"})
}

func (s *Server) handleDagsterListExecutions(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	list, err := s.store.ListDagsterExecutions(r.Context(), ws.ID, q.Get("taskId"), q.Get("bizDate"), q.Get("status"), q.Get("assetId"), limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"executions": list})
}

// handleDagsterListAttempts exposes the real Dagster run/attempt chain for one
// business execution key. This is distinct from the unique business ledger row.
func (s *Server) handleDagsterListAttempts(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	execKey := strings.TrimSpace(r.URL.Query().Get("execKey"))
	if execKey == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "execKey 必填")
		return
	}
	attempts, err := s.store.ListDagsterExecutionAttempts(r.Context(), execKey)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	filtered := make([]store.DagsterExecutionAttempt, 0, len(attempts))
	for _, a := range attempts {
		if a.WorkspaceID == ws.ID {
			filtered = append(filtered, a)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"execKey": execKey, "attempts": filtered})
}

func (s *Server) handleDagsterRunLogs(w http.ResponseWriter, r *http.Request) {
	runID := chi.URLParam(r, "runId")
	if !s.dg.Enabled() {
		writeError(w, http.StatusServiceUnavailable, "dagster_disabled", "Dagster 未配置")
		return
	}
	events, err := s.dg.Client.GetRunLogs(r.Context(), runID, 300)
	if err != nil {
		writeError(w, http.StatusBadGateway, "dagster_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"runId": runID, "events": events})
}

func (s *Server) handleDagsterRetryRun(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	runID := chi.URLParam(r, "runId")
	if !s.dg.Enabled() {
		writeError(w, http.StatusServiceUnavailable, "dagster_disabled", "Dagster 未配置")
		return
	}
	newRunID, err := s.dg.Client.RetryRun(r.Context(), runID)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "retry_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"parentRunId": runID, "dagsterRunId": newRunID})
}

func (s *Server) handleDagsterReconcile(w http.ResponseWriter, r *http.Request) {
	if !s.requireManage(w, r) {
		return
	}
	s.dg.ReconcileAll(r.Context())
	s.handleDagsterStatus(w, r)
}

func (s *Server) handleDagsterMigrationInventory(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	inv, err := s.dg.MigrationInventory(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, inv)
}

func (s *Server) handleDagsterTestArmHook(w http.ResponseWriter, r *http.Request) {
	var spec dagster.TestHookSpec
	if err := decodeJSON(r, &spec); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	key := s.dg.ArmTestHook(spec)
	if key == "" {
		writeError(w, http.StatusForbidden, "test_faults_disabled", "ADS_ENABLE_TEST_FAULTS 未启用")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"armed": true, "key": key})
}

func (s *Server) handleDagsterTestListHolds(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"holds": s.dg.ListTestHolds()})
}

func (s *Server) handleDagsterTestReleaseHold(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key string `json:"key"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	ok := s.dg.ReleaseTestHold(req.Key)
	writeJSON(w, http.StatusOK, map[string]any{"released": ok, "key": req.Key})
}
