package api

import (
	_ "embed"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

//go:embed openapi.yaml
var openapiYAML []byte

var slugRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

type builtinConnection struct {
	ID                   string `json:"id"`
	Name                 string `json:"name"`
	Role                 string `json:"role"`
	Kind                 string `json:"kind"`
	Family               string `json:"family,omitempty"`
	Dialect              string `json:"dialect"`
	EndpointLabel        string `json:"endpointLabel"`
	Host                 string `json:"host,omitempty"`
	Port                 int    `json:"port,omitempty"`
	Database             string `json:"database"`
	Schema               string `json:"schema"`
	Username             string `json:"username,omitempty"`
	SecretRef            string `json:"secretRef,omitempty"`
	HasPassword          bool   `json:"hasPassword,omitempty"`
	Purpose              string `json:"purpose,omitempty"`
	SSLMode              string `json:"sslMode,omitempty"`
	QueryTimeoutSec      int    `json:"queryTimeoutSec,omitempty"`
	PoolSize             int    `json:"poolSize,omitempty"`
	Revision             int    `json:"revision,omitempty"`
	StatusMessage        string `json:"statusMessage,omitempty"`
	Status               string `json:"status"`
	CDCSupported         bool   `json:"cdcSupported"`
	ReadOnly             bool   `json:"readOnly"`
	AllowDirectQuery     bool   `json:"allowDirectQuery"`
	AllowSync            bool   `json:"allowSync"`
	IsDefaultDestination bool   `json:"isDefaultDestination"`
	TierLabel            string `json:"tierLabel"`
	LastCheckedAt        string `json:"lastCheckedAt"`
	Tables               []any  `json:"tables"`
}

type workspaceState struct {
	model.Workspace
	Connections     []builtinConnection `json:"connections"`
	Assets          []model.Asset       `json:"assets"`
	Models          []any               `json:"models"`
	Pipelines       []any               `json:"pipelines"`
	DLQRecords      []any               `json:"dlqRecords"`
	RunInstances    []model.Run         `json:"runInstances"`
	Tools           []model.Tool        `json:"tools"`
	Apps            []any               `json:"apps"`
	Endpoints       []model.Endpoint    `json:"endpoints"`
	Releases        []model.Release     `json:"releases"`
	ChangeRequests  []any               `json:"changeRequests"`
	AuditEvents     []model.AuditEvent  `json:"auditEvents"`
	APIKeys         []model.APIKey      `json:"apiKeys"`
	SyncJobs        []model.SyncJob     `json:"syncJobs"`
	Queries         []any               `json:"queries"`
	Flows           []any               `json:"flows"`
	Schedules       map[string]any      `json:"schedules"`
	ExternalEngines []any               `json:"externalEngines"`
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":       "ok",
		"mode":         "production",
		"version":      s.cfg.Version,
		"commit":       s.cfg.BuildCommit,
		"controlPlane": "sqlite",
		"engine":       "duckdb",
		"capabilities": map[string]any{
			"fileImport":              true,
			"sqlQuery":                true,
			"sqlModelMaterialization": true,
			"externalConnections":     true,
			"dltSync":                 true,
			"workflows":               true,
			"scheduler":               true,
			"controlMcp":              true,
			"yamlSpec":                true,
			"changeRequests":          true,
		},
	})
}

func (s *Server) handleOpenAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	_, _ = w.Write(openapiYAML)
}

func (s *Server) handleListWorkspaces(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.ListWorkspaces(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	p := principalFrom(r)
	if !p.Local && !p.Admin && p.WorkspaceID != "" {
		filtered := make([]model.Workspace, 0, 1)
		for _, ws := range list {
			if ws.ID == p.WorkspaceID {
				filtered = append(filtered, ws)
			}
		}
		list = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": list})
}

type createWorkspaceReq struct {
	Slug            string `json:"slug"`
	Name            string `json:"name"`
	Description     string `json:"description"`
	DuckLakeEnabled *bool  `json:"ducklakeEnabled"`
}

func (s *Server) handleCreateWorkspace(w http.ResponseWriter, r *http.Request) {
	var req createWorkspaceReq
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	req.Slug = strings.ToLower(strings.TrimSpace(req.Slug))
	if !slugRE.MatchString(req.Slug) {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "工作空间标识仅支持小写字母、数字、下划线和短横线")
		return
	}
	if strings.TrimSpace(req.Name) == "" {
		req.Name = req.Slug
	}
	ducklakeEnabled := true
	ws, err := s.store.CreateWorkspace(r.Context(), model.Workspace{Slug: req.Slug, Name: req.Name, Description: req.Description, AutonomyPolicy: "review_required", DuckLakeEnabled: ducklakeEnabled})
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "工作空间标识已存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, ws)
}

func (s *Server) buildWorkspaceState(r *http.Request, ws model.Workspace) (workspaceState, error) {
	ctx := r.Context()
	assets, err := s.store.ListAssets(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	tools, err := s.store.ListTools(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	endpoints, err := s.store.ListEndpoints(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	releases, err := s.store.ListReleases(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	runs, err := s.store.ListRuns(ctx, ws.ID, 100)
	if err != nil {
		return workspaceState{}, err
	}
	runs = s.enrichRuns(ctx, ws.ID, runs)
	workflowsList, err := s.store.ListWorkflows(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	changeRequests, err := s.store.ListChangeRequests(ctx, ws.ID, 50)
	if err != nil {
		return workspaceState{}, err
	}
	workflowsAny := make([]any, 0, len(workflowsList))
	schedules := map[string]any{}
	for _, wf := range workflowsList {
		workflowsAny = append(workflowsAny, wf)
		schedules[wf.ID] = map[string]any{"time": wf.Time, "enabled": wf.Enabled, "cron": wf.Cron, "timezone": wf.Timezone}
	}
	changeRequestsAny := make([]any, 0, len(changeRequests))
	for _, cr := range changeRequests {
		changeRequestsAny = append(changeRequestsAny, cr)
	}
	audit, err := s.store.ListAudit(ctx, ws.ID, 200)
	if err != nil {
		return workspaceState{}, err
	}
	keys, err := s.store.ListAPIKeys(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	conn := builtinConnection{
		ID: model.LocalConnectionID, Name: "平台内置存储", Role: "destination", Kind: "duckdb", Dialect: "duckdb",
		EndpointLabel: s.cfg.DuckDBPath, Database: "warehouse", Schema: "main", Status: "connected",
		CDCSupported: false, ReadOnly: false, AllowDirectQuery: false, AllowSync: true,
		IsDefaultDestination: true, TierLabel: "默认", LastCheckedAt: model.NowISO(), Tables: []any{},
	}
	connections := []builtinConnection{conn}
	extConns, err := s.store.ListConnections(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	for _, c := range extConns {
		tables := make([]any, 0, len(c.Tables))
		for _, t := range c.Tables {
			tables = append(tables, t)
		}
		connections = append(connections, builtinConnection{
			ID: c.ID, Name: c.Name, Role: "source", Kind: c.Kind, Family: c.Family, Dialect: c.Dialect,
			EndpointLabel: c.EndpointLabel, Host: c.Host, Port: c.Port, Database: c.Database, Schema: c.Schema,
			Username: c.Username, SecretRef: c.SecretRef, HasPassword: c.HasPassword, Purpose: c.Purpose, SSLMode: c.SSLMode,
			QueryTimeoutSec: c.QueryTimeoutSec, PoolSize: c.PoolSize, Revision: c.Revision, StatusMessage: c.StatusMessage, Status: c.Status,
			CDCSupported: c.CDCSupported, ReadOnly: true, AllowDirectQuery: c.AllowDirectQuery, AllowSync: c.AllowSync,
			LastCheckedAt: c.LastCheckedAt, Tables: tables,
		})
	}
	modelsList, err := s.store.ListModels(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	syncJobs, err := s.store.ListSyncJobs(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	savedQueries, err := s.store.ListSavedQueries(ctx, ws.ID)
	if err != nil {
		return workspaceState{}, err
	}
	queriesAny := make([]any, 0, len(savedQueries))
	for _, sq := range savedQueries {
		queriesAny = append(queriesAny, sq)
	}
	modelsAny := make([]any, 0, len(modelsList))
	for _, m := range modelsList {
		modelsAny = append(modelsAny, m)
	}
	return workspaceState{
		Workspace: ws, Connections: connections, Assets: assets, Models: modelsAny, Pipelines: []any{},
		DLQRecords: []any{}, RunInstances: runs, Tools: tools, Apps: []any{}, Endpoints: endpoints, Releases: releases,
		ChangeRequests: changeRequestsAny, AuditEvents: audit, APIKeys: keys, SyncJobs: syncJobs, Queries: queriesAny, Flows: workflowsAny,
		Schedules: schedules, ExternalEngines: []any{},
	}, nil
}

func (s *Server) handleGetWorkspace(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	state, err := s.buildWorkspaceState(r, ws)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func (s *Server) handlePatchWorkspace(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req struct {
		Name            *string   `json:"name"`
		Description     *string   `json:"description"`
		AutonomyPolicy  *string   `json:"autonomyPolicy"`
		AssetFolders    *[]string `json:"assetFolders"`
		DuckLakeEnabled *bool     `json:"ducklakeEnabled"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	if req.Name != nil {
		ws.Name = strings.TrimSpace(*req.Name)
	}
	if req.Description != nil {
		ws.Description = *req.Description
	}
	if req.AutonomyPolicy != nil {
		switch *req.AutonomyPolicy {
		case "review_required", "safe_auto_apply", "sandbox_auto":
			ws.AutonomyPolicy = *req.AutonomyPolicy
		default:
			writeError(w, http.StatusUnprocessableEntity, "validation_error", "自主权策略非法")
			return
		}
	}
	if req.AssetFolders != nil {
		ws.AssetFolders = *req.AssetFolders
	}
	// DuckLake is always enabled for unified storage across imports, syncs and models.
	ws.DuckLakeEnabled = true
	if ws.DuckLakeCatalogID == "" {
		ws.DuckLakeCatalogID = store.NewID("dl")
	}
	if err := s.store.UpdateWorkspace(r.Context(), ws); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, ws)
}

func (s *Server) handleRenameAssetFolder(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	from := strings.TrimSpace(req.From)
	to := strings.TrimSpace(req.To)
	if from == "" || to == "" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "目录名称不能为空")
		return
	}
	if to == "未分组" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "「未分组」为内置分组，不能重命名")
		return
	}
	updated, err := s.store.RenameAssetFolder(r.Context(), ws.ID, from, to)
	if errors.Is(err, store.ErrConflict) {
		writeError(w, http.StatusConflict, "conflict", "目录已存在: "+to)
		return
	}
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "目录不存在或已被删除: "+from)
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "rename_asset_folder", from, 0, "重命名目录「"+from+"」为「"+to+"」")
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteAssetFolder(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req struct {
		Name string `json:"name"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "目录名称不能为空")
		return
	}
	if name == "未分组" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "「未分组」为内置分组，不能删除")
		return
	}
	updated, err := s.store.DeleteAssetFolder(r.Context(), ws.ID, name)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "warn", principalFrom(r).Actor, "delete_asset_folder", name, 0, "删除目录「"+name+"」")
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	s.hub.ServeSSE(w, r, ws.ID)
}

func (s *Server) handleListAudit(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	events, err := s.store.ListAudit(r.Context(), ws.ID, 500)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleListAPIKeys(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	keys, err := s.store.ListAPIKeys(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"apiKeys": keys})
}

func (s *Server) handleCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req struct {
		Label  string   `json:"label"`
		Scopes []string `json:"scopes"`
	}
	_ = decodeJSON(r, &req)
	if strings.TrimSpace(req.Label) == "" {
		req.Label = "api-key"
	}
	if req.Scopes == nil {
		req.Scopes = []string{"read", "write"}
	}
	token := randomToken("ads_ctl_", 24)
	hash := hashToken(token)
	prefix := token[:16] + "…"
	key, err := s.store.CreateAPIKey(r.Context(), model.APIKey{WorkspaceID: ws.ID, Label: req.Label, Prefix: prefix, Scopes: req.Scopes}, hash)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "issue_api_key", key.Label, 0, "签发工作空间 API 令牌 "+key.Prefix)
	writeJSON(w, http.StatusCreated, map[string]any{"apiKey": key, "token": token, "note": "令牌仅返回一次，请妥善保存"})
}

func (s *Server) handleRevokeAPIKey(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	keyID := chi.URLParam(r, "keyId")
	if err := s.store.RevokeAPIKey(r.Context(), ws.ID, keyID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "API 令牌不存在")
			return
		}
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"revoked": true})
}

func (s *Server) handleListCredentials(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	list, err := s.store.ListCredentials(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"credentials": list})
}

func (s *Server) handleCreateCredential(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	var req struct {
		Name      string `json:"name"`
		Kind      string `json:"kind"`
		SecretRef string `json:"secretRef"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	if strings.TrimSpace(req.Name) == "" || strings.TrimSpace(req.Kind) == "" || strings.TrimSpace(req.SecretRef) == "" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "name、kind、secretRef 为必填项")
		return
	}
	// 凭据只保存引用（例如 env:PG_PASSWORD），拒绝明文密钥落库。
	if !strings.HasPrefix(req.SecretRef, "env:") && !strings.HasPrefix(req.SecretRef, "secret://") {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "secretRef 必须是 env: 或 secret:// 引用，禁止保存明文凭据")
		return
	}
	c, err := s.store.CreateCredential(r.Context(), model.Credential{WorkspaceID: ws.ID, Name: req.Name, Kind: req.Kind, SecretRef: req.SecretRef})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, c)
}
