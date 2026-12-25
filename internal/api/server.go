package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/redSun64/agent-data-studio/internal/cdcpipeline"
	"github.com/redSun64/agent-data-studio/internal/config"
	"github.com/redSun64/agent-data-studio/internal/dagster"
	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/scheduler"
	"github.com/redSun64/agent-data-studio/internal/store"
)

type Server struct {
	cfg            config.Config
	store          *store.Store
	engine         *engine.Engine
	hub            *Hub
	webFS          fs.FS
	mux            http.Handler
	mcpHTTP        http.Handler
	controlMCPHTTP http.Handler
	importMu       sync.Mutex
	sched          *scheduler.Engine
	dg             *dagster.Orchestrator
	syncCancels    sync.Map // jobId -> context.CancelFunc
	syncSem        chan struct{}
	duckLake       *ducklake.Manager
	cdc            *cdcpipeline.Manager
}

func NewServer(cfg config.Config, st *store.Store, eng *engine.Engine, webFS fs.FS) *Server {
	maxConcurrent := cfg.MaxConcurrentRuns
	if maxConcurrent <= 0 {
		maxConcurrent = 2
	}
	s := &Server{cfg: cfg, store: st, engine: eng, hub: NewHub(), webFS: webFS, syncSem: make(chan struct{}, maxConcurrent)}
	dl := ducklake.NewManager(st, cfg.DataDir)
	eng.PinResolver = dl
	s.duckLake = dl
	s.initMCPHandler()
	if err := dl.RecoverAll(context.Background()); err != nil {
		slog.Warn("ducklake startup recovery", "err", err)
	}
	sc := scheduler.New(st, eng, dl, cfg.DataDir, cfg.MaxConcurrentRuns)
	sc.Notify = func(wsID, typ string, data any) { s.hub.Publish(wsID, typ, data) }
	sc.Audit = func(wsID, category, level, actor, action, target string, durationMs int64, detail string) {
		s.audit(wsID, category, level, actor, action, target, durationMs, detail)
	}
	s.sched = sc

	dgClient := dagster.NewClient(cfg.DagsterGraphQLURL, cfg.DagsterLocationName)
	dgOrch := dagster.NewOrchestrator(st, eng, dl, dgClient, cfg.DataDir, cfg.DagsterInternalToken)
	dgOrch.AllowTestFaults = cfg.EnableTestFaults
	dgOrch.Notify = func(wsID, typ string, data any) { s.hub.Publish(wsID, typ, data) }
	dgOrch.Audit = func(wsID, category, level, actor, action, target string, durationMs int64, detail string) {
		s.audit(wsID, category, level, actor, action, target, durationMs, detail)
	}
	s.dg = dgOrch

	// Dagster OSS is the sole scheduling & dispatch engine (legacy workflow/node loops removed).
	if dgOrch.Enabled() {
		slog.Info("Dagster OSS orchestration active", "graphql", cfg.DagsterGraphQLURL)
		dgOrch.Start(context.Background())
	} else {
		slog.Info("Dagster OSS URL not configured; scheduling endpoints disabled until ADS_DAGSTER_GRAPHQL_URL is set")
	}
	s.cdc = cdcpipeline.NewManager(st, eng, dl, cfg.DataDir)
	s.mux = s.routes()
	s.cdc.StartAll(context.Background())
	return s
}

func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) Close() {
	if s.cdc != nil {
		s.cdc.Close()
	}
	if s.dg != nil {
		s.dg.Close()
	}
	if s.sched != nil {
		s.sched.Close()
	}
}

func (s *Server) routes() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.Recoverer)
	r.Use(middleware.RealIP)
	r.Use(s.requestLogger)
	r.Get("/api/health", s.handleHealth)
	r.Get("/api/openapi.yaml", s.handleOpenAPI)
	r.Get("/openapi.yaml", s.handleOpenAPI)
	r.Route("/internal/dagster", func(ir chi.Router) {
		ir.Use(s.authDagsterInternal)
		ir.Get("/bootstrap", s.handleDagsterBootstrap)
		ir.Get("/live-state", s.handleDagsterLiveState)
		ir.Get("/releases/{releaseId}", s.handleDagsterGetRelease)
		ir.Post("/releases/{releaseId}/probe", s.handleDagsterProbeReport)
		ir.Post("/execute", s.handleDagsterExecuteNode)
		if s.cfg.EnableTestFaults {
			ir.Post("/test/arm-hook", s.handleDagsterTestArmHook)
			ir.Get("/test/holds", s.handleDagsterTestListHolds)
			ir.Post("/test/release-hold", s.handleDagsterTestReleaseHold)
		}
	})
	r.Route("/api", func(api chi.Router) {
		api.Use(s.authAPI)
		api.Get("/system/info", s.handleSystemInfo)
		api.Get("/system/backup", s.handleBackup)
		api.Get("/workspaces", s.handleListWorkspaces)
		api.Post("/workspaces", s.handleCreateWorkspace)
		api.Route("/workspaces/{ws}", func(ws chi.Router) {
			ws.Use(s.workspaceContext)
			ws.Get("/", s.handleGetWorkspace)
			ws.Patch("/", s.handlePatchWorkspace)
			ws.Post("/folders/rename", s.handleRenameAssetFolder)
			ws.Post("/folders/delete", s.handleDeleteAssetFolder)
			ws.Get("/events", s.handleEvents)
			ws.Get("/connections", s.handleListConnections)
			ws.Post("/connections", s.handleCreateConnection)
			ws.Post("/connections/test", s.handleTestConnection)
			ws.Get("/connections/{connectionId}", s.handleGetConnection)
			ws.Patch("/connections/{connectionId}", s.handleUpdateConnection)
			ws.Delete("/connections/{connectionId}", s.handleDeleteConnection)
			ws.Post("/connections/{connectionId}/test", s.handleTestSavedConnection)
			ws.Get("/sync-jobs", s.handleListSyncJobs)
			ws.Post("/sync-jobs", s.handleCreateSyncJob)
			ws.Post("/sync-jobs/preview-filter", s.handlePreviewSyncFilter)
			ws.Get("/sync-jobs/{jobId}", s.handleGetSyncJob)
			ws.Patch("/sync-jobs/{jobId}", s.handleUpdateSyncJob)
			ws.Delete("/sync-jobs/{jobId}", s.handleDeleteSyncJob)
			ws.Post("/sync-jobs/{jobId}/run", s.handleRunSyncJob)
			ws.Post("/sync-jobs/{jobId}/cancel", s.handleCancelSyncJob)
			ws.Post("/sync-jobs/{jobId}/reset-state", s.handleResetSyncJobState)
			ws.Post("/sync-jobs/{jobId}/confirm-legacy-filter", s.handleConfirmLegacySyncFilter)
			ws.Get("/sync-jobs/{jobId}/batches", s.handleListSyncBatches)
			ws.Get("/sync-jobs/{jobId}/batches/{batchId}/log", s.handleGetSyncBatchLog)
			ws.Get("/cdc-jobs", s.handleListCDCJobs)
			ws.Post("/cdc-jobs", s.handleCreateCDCJob)
			ws.Get("/cdc-jobs/{jobId}", s.handleGetCDCJob)
			ws.Patch("/cdc-jobs/{jobId}", s.handleUpdateCDCJob)
			ws.Delete("/cdc-jobs/{jobId}", s.handleDeleteCDCJob)
			ws.Post("/cdc-jobs/{jobId}/start", s.handleStartCDCJob)
			ws.Post("/cdc-jobs/{jobId}/stop", s.handleStopCDCJob)
			ws.Post("/cdc-jobs/{jobId}/reset", s.handleResetCDCJob)
			ws.Get("/cdc-jobs/{jobId}/batches", s.handleListCDCBatches)
			ws.Get("/saved-queries", s.handleListSavedQueries)
			ws.Post("/saved-queries", s.handleUpsertSavedQuery)
			ws.Delete("/saved-queries/{queryId}", s.handleDeleteSavedQuery)
			ws.Get("/models", s.handleListModels)
			ws.Post("/models", s.handleCreateModel)
			ws.Post("/models/preview", s.handlePreviewModel)
			ws.Get("/models/{modelId}", s.handleGetModel)
			ws.Patch("/models/{modelId}", s.handleUpdateModel)
			ws.Delete("/models/{modelId}", s.handleDeleteModel)
			ws.Post("/models/{modelId}/build", s.handleBuildModel)
			ws.Get("/models/{modelId}/builds", s.handleListModelBuilds)
			ws.Get("/model-builds", s.handleListModelBuilds)
			ws.Get("/model-builds/{buildId}", s.handleGetModelBuild)
			ws.Get("/assets", s.handleListAssets)
			ws.Get("/impact", s.handleImpactAnalysis)
			ws.Get("/assets/{assetId}", s.handleGetAsset)
			ws.Patch("/assets/{assetId}", s.handlePatchAsset)
			ws.Get("/assets/{assetId}/versions", s.handleListAssetVersions)
			ws.Post("/import/preview", s.handleImportPreview)
			ws.Post("/import", s.handleImport)
			ws.Post("/query", s.handleQuery)
			ws.Get("/tools", s.handleListTools)
			ws.Post("/tools", s.handleCreateTool)
			ws.Post("/tools/debug", s.handleDebugToolGeneric)
			ws.Get("/tools/{toolId}", s.handleGetTool)
			ws.Patch("/tools/{toolId}", s.handleUpdateTool)
			ws.Delete("/tools/{toolId}", s.handleDeleteTool)
			ws.Post("/tools/{toolId}/debug", s.handleDebugTool)
			ws.Get("/endpoints", s.handleListEndpoints)
			ws.Post("/endpoints", s.handleCreateEndpoint)
			ws.Get("/endpoints/{endpointId}", s.handleGetEndpoint)
			ws.Patch("/endpoints/{endpointId}", s.handleUpdateEndpoint)
			ws.Delete("/endpoints/{endpointId}", s.handleDeleteEndpoint)
			ws.Post("/endpoints/{endpointId}/tokens", s.handleIssueEndpointToken)
			ws.Delete("/endpoints/{endpointId}/tokens/{tokenId}", s.handleRevokeEndpointToken)
			ws.Get("/releases", s.handleListReleases)
			ws.Post("/releases", s.handleCreateRelease)
			ws.Post("/releases/{releaseId}/rollback", s.handleRollbackRelease)
			ws.Get("/runs", s.handleListRuns)
			ws.Get("/runs/{runId}", s.handleGetRun)
			ws.Get("/runs/{runId}/steps", s.handleListRunSteps)
			ws.Get("/runs/{runId}/logs", s.handleListRunLogs)
			ws.Post("/runs/{runId}/cancel", s.handleCancelRun)
			ws.Post("/runs/{runId}/retry", s.handleRetryRun)
			ws.Get("/workflows", s.handleListWorkflows)
			ws.Post("/workflows", s.handleCreateWorkflow)
			ws.Get("/workflows/{workflowId}", s.handleGetWorkflow)
			ws.Patch("/workflows/{workflowId}", s.handleUpdateWorkflow)
			ws.Delete("/workflows/{workflowId}", s.handleDeleteWorkflow)
			ws.Post("/workflows/{workflowId}/draft", s.handleSaveWorkflowDraft)
			ws.Post("/workflows/{workflowId}/publish", s.handlePublishWorkflow)
			ws.Patch("/workflows/{workflowId}/schedule", s.handleUpdateWorkflowSchedule)
			ws.Post("/workflows/{workflowId}/pause", s.handlePauseWorkflow)
			ws.Get("/workflows/{workflowId}/publish-preview", s.handleWorkflowPublishPreview)
			ws.Get("/workflows/{workflowId}/shadow-diff", s.handleWorkflowShadowDiff)
			ws.Post("/workflows/{workflowId}/cutover", s.handleWorkflowCutover)
			ws.Post("/workflows/{workflowId}/run", s.handleRunWorkflow)
			ws.Post("/workflows/{workflowId}/backfill", s.handleRunWorkflow)
			ws.Get("/tasks", s.handleListTasks)
			ws.Post("/tasks", s.handleCreateTask)
			ws.Get("/cutovers", s.handleListCutovers)
			ws.Get("/task-publish-preview", s.handleTaskPublishPreview)
			ws.Post("/tasks/batch-publish", s.handleBatchPublishTasks)
			ws.Get("/tasks/run-preview", s.handleRunPreviewTasks)
			ws.Post("/tasks/batch-run", s.handleBatchRunTasks)
			ws.Post("/tasks/trial", s.handleTrialTask)
			ws.Get("/tasks/{taskId}", s.handleGetTask)
			ws.Patch("/tasks/{taskId}", s.handleUpdateTask)
			ws.Delete("/tasks/{taskId}", s.handleDeleteTask)
			ws.Post("/tasks/{taskId}/publish", s.handlePublishTask)
			ws.Post("/tasks/{taskId}/pause", s.handlePauseTask)
			ws.Post("/tasks/{taskId}/resume", s.handleResumeTask)
			ws.Post("/tasks/{taskId}/run", s.handleRunTask)
			ws.Get("/task-outputs", s.handleSearchTaskOutputs)
			ws.Get("/instances", s.handleListTaskInstances)
			ws.Get("/instances/{instanceId}", s.handleGetTaskInstance)
			ws.Get("/instances/{instanceId}/dag", s.handleGetTaskInstanceDAG)
			ws.Post("/instances/{instanceId}/retry", s.handleRetryTaskInstance)
			ws.Get("/dagster/status", s.handleDagsterStatus)
			ws.Get("/dagster/releases", s.handleDagsterListReleases)
			ws.Get("/dagster/plan", s.handleDagsterPlanView)
			ws.Get("/dagster/executions", s.handleDagsterListExecutions)
			ws.Get("/dagster/attempts", s.handleDagsterListAttempts)
			ws.Get("/dagster/runs/{runId}/logs", s.handleDagsterRunLogs)
			ws.Post("/dagster/runs/{runId}/retry", s.handleDagsterRetryRun)
			ws.Post("/dagster/reconcile", s.handleDagsterReconcile)
			ws.Get("/dagster/migration-inventory", s.handleDagsterMigrationInventory)
			ws.Get("/change-requests", s.handleListChangeRequests)
			ws.Post("/change-requests", s.handleCreateChangeRequest)
			ws.Get("/change-requests/{crId}", s.handleGetChangeRequest)
			ws.Post("/change-requests/{crId}/approve", s.handleApproveChangeRequest)
			ws.Post("/change-requests/{crId}/reject", s.handleRejectChangeRequest)
			ws.Get("/yaml", s.handleWorkspaceYAML)
			ws.Post("/yaml/validate", s.handleValidateYAML)
			ws.Post("/yaml/apply", s.handleApplyYAML)
			ws.Get("/audit", s.handleListAudit)
			ws.Get("/ducklake/status", s.handleDuckLakeStatus)
			ws.Post("/ducklake/recover", s.handleDuckLakeRecover)
			ws.Post("/ducklake/unblock", s.handleDuckLakeUnblock)
			ws.Get("/api-keys", s.handleListAPIKeys)
			ws.Post("/api-keys", s.handleCreateAPIKey)
			ws.Delete("/api-keys/{keyId}", s.handleRevokeAPIKey)
			ws.Get("/credentials", s.handleListCredentials)
			ws.Post("/credentials", s.handleCreateCredential)
		})
	})
	r.HandleFunc("/mcp/{wsSlug}/{slug}", s.handleMCP)
	r.HandleFunc("/control-mcp/{wsSlug}", s.handleControlMCP)
	if s.webFS != nil || s.cfg.WebDir != "" {
		r.NotFound(s.handleStatic)
		r.Get("/", s.handleStatic)
	} else {
		r.Get("/", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Write([]byte("Agent Data Studio API is running. Web bundle is not embedded in this build; build with -tags embedweb or set ADS_WEB_DIR.\n"))
		})
	}
	return r
}

func (s *Server) requestLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
	})
}

func (s *Server) audit(wsID, category, level, actor, action, target string, durationMs int64, detail string) {
	ev, err := s.store.AddAudit(context.Background(), model.AuditEvent{
		WorkspaceID: wsID, Category: category, Level: level, Actor: actor, Action: action, Target: target, DurationMs: durationMs, Detail: detail,
	})
	if err == nil {
		s.hub.Publish(wsID, "audit", ev)
	}
}

type principal struct {
	WorkspaceID string
	Admin       bool
	Local       bool
	Actor       string
	KeyID       string
	Scopes      []string
}

type principalCtxKey struct{}

func principalFrom(r *http.Request) principal {
	if p, ok := r.Context().Value(principalCtxKey{}).(principal); ok {
		return p
	}
	return principal{Actor: "anonymous"}
}

func hashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func randomToken(prefix string, nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return prefix + hex.EncodeToString(b)
}

func bearerToken(r *http.Request) string {
	h := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(h), "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return strings.TrimSpace(r.Header.Get("X-ADS-Key"))
}

func (s *Server) authAPI(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := bearerToken(r)
		if token == "" && strings.HasSuffix(r.URL.Path, "/events") {
			token = strings.TrimSpace(r.URL.Query().Get("token"))
			if token == "" {
				token = strings.TrimSpace(r.URL.Query().Get("access_token"))
			}
		}
		ctx := r.Context()
		p := principal{Actor: "local-user", Local: true}
		if token != "" {
			p = principal{}
			if s.cfg.AdminToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.AdminToken)) == 1 {
				p = principal{Admin: true, Actor: "admin"}
			} else {
				k, err := s.store.FindActiveAPIKey(ctx, hashToken(token))
				if err != nil {
					writeError(w, http.StatusUnauthorized, "invalid_token", "API 令牌无效或已吊销")
					return
				}
				p = principal{WorkspaceID: k.WorkspaceID, Actor: "api-key:" + k.Prefix, KeyID: k.ID, Scopes: k.Scopes}
				s.store.TouchAPIKey(ctx, k.ID)
			}
		} else if s.cfg.AdminToken != "" {
			writeError(w, http.StatusUnauthorized, "unauthorized", "需要工作空间 API 令牌")
			return
		}
		// Agent keys may propose changes, but approval and key issuance require
		// an operator session. Enforce this on HTTP as well as Control MCP.
		if p.KeyID != "" {
			path := strings.TrimSuffix(r.URL.Path, "/")
			privileged := strings.Contains(path, "/api-keys") || strings.HasSuffix(path, "/approve") || strings.HasSuffix(path, "/reject") || strings.HasPrefix(path, "/api/system/")
			mutating := r.Method != "GET" && r.Method != "HEAD"
			allowed := !mutating || hasScope(p.Scopes, "write", "manage", "admin", "*")
			if r.Method == "POST" && strings.HasSuffix(path, "/change-requests") {
				allowed = allowed || hasScope(p.Scopes, "pipeline:draft", "tool:draft", "workflow:draft", "model:draft")
			}
			if r.Method == "POST" && strings.HasSuffix(path, "/yaml/validate") {
				allowed = allowed || hasScope(p.Scopes, "dry_run")
			}
			if privileged || !allowed {
				writeError(w, 403, "forbidden", "当前令牌缺少操作权限")
				return
			}
		}
		ctx = context.WithValue(ctx, principalCtxKey{}, p)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) workspaceContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wsParam := chi.URLParam(r, "ws")
		ws, err := s.store.GetWorkspace(r.Context(), wsParam)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "workspace_not_found", "工作空间不存在")
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
			return
		}
		p := principalFrom(r)
		if !p.Local && !p.Admin && p.WorkspaceID != "" && p.WorkspaceID != ws.ID {
			writeError(w, http.StatusForbidden, "forbidden", "当前令牌无权访问该工作空间")
			return
		}
		if !p.Local && !p.Admin && p.WorkspaceID == "" {
			writeError(w, http.StatusForbidden, "forbidden", "当前令牌无权访问该工作空间")
			return
		}
		ctx := context.WithValue(r.Context(), workspaceCtxKey{}, ws)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type workspaceCtxKey struct{}

func workspaceFrom(r *http.Request) model.Workspace {
	ws, _ := r.Context().Value(workspaceCtxKey{}).(model.Workspace)
	return ws
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": code, "message": message}})
}

func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func hasScope(scopes []string, names ...string) bool {
	for _, s := range scopes {
		for _, n := range names {
			if strings.EqualFold(s, n) {
				return true
			}
		}
	}
	return false
}
