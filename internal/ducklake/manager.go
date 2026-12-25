package ducklake

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/runner"
	"github.com/redSun64/agent-data-studio/internal/store"
)

//go:embed ducklake_runner.py
var executorScript string

var (
	ErrCrashBeforeCommit = errors.New("ducklake 发布在 COMMIT 前退出（测试故障注入）")
	ErrCrashAfterCommit  = errors.New("ducklake 发布在 COMMIT 后、控制库确认前退出（测试故障注入）")
	ErrLedgerConflict    = errors.New("ducklake 发布账本冲突")
	ErrCatalogBlocked    = errors.New("ducklake catalog 已停止推进")
)

const (
	exitBeforeCommit = 85
	exitAfterCommit  = 86
	exitConflict     = 60
)

type Manager struct {
	Store          *store.Store
	DataDir        string
	ReadDataDir    string
	Isolated       bool
	PythonBin      string
	AllowTestFault bool
	locks          sync.Map // path -> *sync.Mutex
}

func NewManager(st *store.Store, dataDir string) *Manager {
	abs, _ := filepath.Abs(dataDir)
	return &Manager{
		Store: st, DataDir: abs, ReadDataDir: abs,
		AllowTestFault: os.Getenv("ADS_DUCKLAKE_ENABLE_FAULT_INJECT") == "1",
	}
}

// NewIsolatedManager is used by backfills: reads can resolve live input
// snapshots from readDir while all new catalog commits and exports stay under
// the isolated writeDir with a distinct catalog id.
func NewIsolatedManager(st *store.Store, writeDir, readDir string) *Manager {
	w, _ := filepath.Abs(writeDir)
	r, _ := filepath.Abs(readDir)
	return &Manager{
		Store: st, DataDir: w, ReadDataDir: r, Isolated: true,
		AllowTestFault: os.Getenv("ADS_DUCKLAKE_ENABLE_FAULT_INJECT") == "1",
	}
}

func (m *Manager) pythonBin() string {
	if m.PythonBin != "" {
		return m.PythonBin
	}
	if py := os.Getenv("ADS_PYTHON_BIN"); py != "" {
		return py
	}
	return "python3"
}

func safeComponent(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 || b.String() == "." || b.String() == ".." {
		return "x"
	}
	return b.String()
}

// CatalogID returns the catalog id owned by this manager for a workspace.
// Isolated (backfill) managers derive a stable, distinct catalog id so their
// commits never enter the live catalog.
func (m *Manager) CatalogID(ws model.Workspace) string {
	base := ws.DuckLakeCatalogID
	if base == "" {
		base = "dl-" + safeComponent(ws.ID)
	}
	if !m.Isolated {
		return base
	}
	sum := sha256.Sum256([]byte(ws.ID + "|" + base + "|" + m.DataDir))
	return base + "-bf-" + hex.EncodeToString(sum[:6])
}

func (m *Manager) writeCatalogPaths(wsID, catalogID string) (string, string) {
	wsDir := filepath.Join(m.DataDir, "workspaces", safeComponent(wsID), "ducklake")
	dir := filepath.Join(wsDir, safeComponent(catalogID))
	return filepath.Join(dir, "catalog.sqlite"), filepath.Join(dir, "data")
}

func (m *Manager) findCatalogPaths(wsID, catalogID string) (string, string, bool) {
	roots := []string{m.DataDir}
	if m.ReadDataDir != "" && m.ReadDataDir != m.DataDir {
		roots = append(roots, m.ReadDataDir)
	}
	for _, root := range roots {
		dir := filepath.Join(root, "workspaces", safeComponent(wsID), "ducklake", safeComponent(catalogID))
		catalog := filepath.Join(dir, "catalog.sqlite")
		if st, err := os.Stat(catalog); err == nil && !st.IsDir() {
			return catalog, filepath.Join(dir, "data"), true
		}
	}
	return "", "", false
}

// CatalogPaths exposes controlled catalog locations for status/ops.
func (m *Manager) CatalogPaths(ws model.Workspace) (string, string, string) {
	cid := m.CatalogID(ws)
	if catalog, data, ok := m.findCatalogPaths(ws.ID, cid); ok {
		return cid, catalog, data
	}
	catalog, data := m.writeCatalogPaths(ws.ID, cid)
	return cid, catalog, data
}

func (m *Manager) lockFor(path string) *sync.Mutex {
	v, _ := m.locks.LoadOrStore(path, &sync.Mutex{})
	return v.(*sync.Mutex)
}

// acquireCatalogLock acquires an in-process mutex and an OS advisory lock for
// the given catalog. The lock is held across DuckLake commit and Go SQLite
// confirmation, enforcing a single publisher per catalog across processes.
func (m *Manager) acquireCatalogLock(ctx context.Context, wsID, catalogID string) (func(), error) {
	wsDir := filepath.Join(m.DataDir, "workspaces", safeComponent(wsID), "ducklake")
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		return nil, err
	}
	lockPath := filepath.Join(wsDir, safeComponent(catalogID)+".publish.lock")
	mu := m.lockFor(lockPath)
	locked := make(chan struct{}, 1)
	go func() {
		mu.Lock()
		locked <- struct{}{}
	}()
	select {
	case <-locked:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	releaseMu := func() { mu.Unlock() }
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		releaseMu()
		return nil, err
	}
	for {
		if err := lockFile(f); err == nil {
			return func() {
				unlockFile(f)
				_ = f.Close()
				releaseMu()
			}, nil
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			releaseMu()
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// ---------------- executor calls ----------------

type TableMeta struct {
	Columns    []model.Column `json:"columns"`
	SampleRows []model.Row    `json:"sampleRows"`
	RowCount   int64          `json:"rowCount"`
}

type LedgerRow struct {
	EntryKey      string `json:"entry_key"`
	PublicationID string `json:"publication_id"`
	PayloadHash   string `json:"payload_hash"`
	Kind          string `json:"kind"`
	TableName     string `json:"table_name"`
	RunKey        string `json:"run_key"`
}

type ExecutorResult struct {
	Action       string               `json:"action"`
	Reused       bool                 `json:"reused"`
	SnapshotID   int64                `json:"snapshot_id"`
	Tables       map[string]TableMeta `json:"tables"`
	LedgerExists bool                 `json:"ledger_exists"`
	LedgerRows   []LedgerRow          `json:"ledger_rows"`
}

type PublishResult struct {
	SnapshotID int64
	Reused     bool
	Tables     map[string]TableMeta
}

type ResolveResult struct {
	LedgerRows []LedgerRow
	SnapshotID int64
	Tables     map[string]TableMeta
}

func (m *Manager) runExecutor(ctx context.Context, wsID string, cfg map[string]any) (ExecutorResult, error) {
	var out ExecutorResult
	wsDir := filepath.Join(m.DataDir, "workspaces", safeComponent(wsID), "ducklake", "runs")
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		return out, err
	}
	tmpDir, err := os.MkdirTemp(wsDir, "exec-*")
	if err != nil {
		return out, err
	}
	defer os.RemoveAll(tmpDir)
	cfgBytes, _ := json.MarshalIndent(cfg, "", "  ")
	cfgPath := filepath.Join(tmpDir, "config.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		return out, err
	}
	scriptPath := filepath.Join(tmpDir, "ducklake_runner.py")
	if err := os.WriteFile(scriptPath, []byte(executorScript), 0o700); err != nil {
		return out, err
	}
	env := map[string]string{"PYTHONUNBUFFERED": "1"}
	if ext := os.Getenv("ADS_DUCKDB_EXTENSION_DIR"); ext != "" {
		env["ADS_DUCKDB_EXTENSION_DIR"] = ext
	}
	if m.AllowTestFault {
		env["ADS_DUCKLAKE_ENABLE_FAULT_INJECT"] = "1"
	}
	res := runner.Run(ctx, 5*time.Minute, tmpDir, runner.SafeEnv(env), m.pythonBin(), scriptPath, cfgPath)
	if res.ExitCode == exitBeforeCommit {
		return out, ErrCrashBeforeCommit
	}
	if res.ExitCode == exitAfterCommit {
		return out, ErrCrashAfterCommit
	}
	stdout := strings.TrimSpace(res.Stdout)
	stderr := strings.TrimSpace(res.Stderr)
	if res.ExitCode == exitConflict {
		msg := stderr
		if idx := strings.Index(msg, "DUCKLAKE_CONFLICT:"); idx >= 0 {
			msg = strings.TrimSpace(msg[idx+len("DUCKLAKE_CONFLICT:"):])
		}
		return out, fmt.Errorf("%w: %s", ErrLedgerConflict, msg)
	}
	if res.ExitCode != 0 {
		msg := stderr
		if msg == "" {
			msg = stdout
		}
		return out, fmt.Errorf("DuckLake 执行器失败（退出码 %d）: %s", res.ExitCode, lastTail(msg, 1800))
	}
	for _, line := range strings.Split(stdout, "\n") {
		idx := strings.Index(line, "ADS_DUCKLAKE_RESULT ")
		if idx < 0 {
			continue
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(line[idx+len("ADS_DUCKLAKE_RESULT "):])), &out); err != nil {
			return out, fmt.Errorf("解析 DuckLake 执行器输出失败: %w", err)
		}
		return out, nil
	}
	return out, fmt.Errorf("DuckLake 执行器未输出结果: %s", lastTail(stderr+"\n"+stdout, 1200))
}

func lastTail(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}

func entryKeyList(entries []model.DuckLakePublicationEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.EntryKey != "" {
			out = append(out, e.EntryKey)
		}
	}
	return out
}

func tableList(entries []model.DuckLakePublicationEntry) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, e := range entries {
		if !seen[e.Table] {
			seen[e.Table] = true
			out = append(out, e.Table)
		}
	}
	return out
}

func buildPublishConfig(ctx context.Context, command string, ws model.Workspace, pub model.DuckLakePublication, catalogPath, dataDir, crashPoint string, allowFault bool) map[string]any {
	cfgEntries := make([]map[string]any, 0, len(pub.Entries))
	for _, e := range pub.Entries {
		files := e.CandidateFiles
		if len(files) == 0 && e.CandidatePath != "" {
			files = []string{e.CandidatePath}
		}
		publishedAt := e.PublishedAt
		if publishedAt == "" {
			publishedAt = model.NowISO()
		}
		mode := "replace"
		if pub.Kind == "sync" && pub.Mode == "incremental" {
			mode = "incremental"
		} else if pub.Kind == "import" && pub.Mode == "append" {
			mode = "append"
		} else if pub.Kind == "cdc" {
			if pub.Mode == "snapshot" {
				mode = "cdc_replace"
			} else {
				mode = "cdc"
			}
		}
		pks := e.PrimaryKeys
		if len(pks) == 0 && pub.PrimaryKey != "" {
			pks = []string{pub.PrimaryKey}
		}
		cfgEntries = append(cfgEntries, map[string]any{
			"entry_key":       e.EntryKey,
			"kind":            e.Kind,
			"schema":          e.Schema,
			"table":           e.Table,
			"workspace_id":    pub.WorkspaceID,
			"job_id":          e.JobID,
			"run_key":         e.RunKey,
			"batch_key":       e.BatchKey,
			"asset_id":        e.AssetID,
			"model_id":        e.ModelID,
			"watermark_start": e.WatermarkStart,
			"watermark_end":   e.WatermarkEnd,
			"raw_row_count":   e.RawRowCount,
			"model_row_count": e.ModelRowCount,
			"definition_hash": e.DefinitionHash,
			"input_hash":      e.InputHash,
			"candidate_hash":  e.CandidateHash,
			"payload_hash":    e.PayloadHash,
			"published_at":    publishedAt,
			"candidate_files": files,
			"replace_mode":    mode,
			"primary_key":     pub.PrimaryKey,
			"primary_keys":    pks,
		})
	}
	cfg := map[string]any{
		"command":        command,
		"workspace_id":   ws.ID,
		"catalog_path":   catalogPath,
		"data_dir":       dataDir,
		"publication_id": pub.ID,
		"primary_key":    pub.PrimaryKey,
		"entries":        cfgEntries,
	}
	if crashPoint != "" {
		cfg["crash_point"] = crashPoint
		cfg["test_fault_enabled"] = allowFault
	}
	if stage, dir := testHoldFromContext(ctx); stage != "" && allowFault {
		cfg["hold_stage"] = stage
		cfg["hold_dir"] = dir
		cfg["test_fault_enabled"] = true
	}
	return cfg
}

func applyTableMetadata(pub *model.DuckLakePublication, tables map[string]TableMeta) {
	for i := range pub.Entries {
		if meta, ok := tables[pub.Entries[i].Table]; ok {
			if len(meta.Columns) > 0 {
				pub.Entries[i].Columns = meta.Columns
			}
			pub.Entries[i].SampleRows = meta.SampleRows
			pub.Entries[i].RowCount = meta.RowCount
			if pub.Entries[i].ModelID == "" && pub.Entries[i].Kind == "sync" {
				// Keep final table row count on the asset version; ledger keeps
				// the staged batch row count separately.
			}
		}
	}
}

func validateLedger(pub model.DuckLakePublication, rows []LedgerRow) error {
	if len(rows) != len(pub.Entries) {
		return fmt.Errorf("%w: 账本行数 %d 与预期 %d 不一致", ErrLedgerConflict, len(rows), len(pub.Entries))
	}
	expected := map[string]model.DuckLakePublicationEntry{}
	for _, e := range pub.Entries {
		expected[e.EntryKey] = e
	}
	seen := map[string]bool{}
	for _, r := range rows {
		e, ok := expected[r.EntryKey]
		if !ok || seen[r.EntryKey] {
			return fmt.Errorf("%w: 账本出现未知或重复条目 %s", ErrLedgerConflict, r.EntryKey)
		}
		if r.PublicationID != pub.ID {
			return fmt.Errorf("%w: 条目 %s 已属于其它发布 %s", ErrLedgerConflict, r.EntryKey, r.PublicationID)
		}
		if r.PayloadHash != e.PayloadHash {
			return fmt.Errorf("%w: 条目 %s 候选哈希不一致", ErrLedgerConflict, r.EntryKey)
		}
		seen[r.EntryKey] = true
	}
	return nil
}

func (m *Manager) resolvePublicationLocked(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication, withTables bool) (ResolveResult, error) {
	var out ResolveResult
	catalogID := pub.CatalogID
	if catalogID == "" {
		catalogID = m.CatalogID(ws)
	}
	catalogPath, dataDir, ok := m.findCatalogPaths(ws.ID, catalogID)
	if !ok {
		return out, nil
	}
	cfg := map[string]any{
		"command":        "resolve",
		"workspace_id":   ws.ID,
		"catalog_path":   catalogPath,
		"data_dir":       dataDir,
		"publication_id": pub.ID,
		"entry_keys":     entryKeyList(pub.Entries),
	}
	if withTables {
		cfg["tables"] = tableList(pub.Entries)
	}
	res, err := m.runExecutor(ctx, ws.ID, cfg)
	if err != nil {
		return out, err
	}
	out.LedgerRows = res.LedgerRows
	out.SnapshotID = res.SnapshotID
	out.Tables = res.Tables
	return out, nil
}

// RecordConflict marks a publication conflicted and stops the catalog so
// operators can inspect the batch/ledger before advancing it again.
func (m *Manager) RecordConflict(ctx context.Context, wsID string, pub model.DuckLakePublication, err error) error {
	return m.markConflict(ctx, wsID, pub, err)
}

func (m *Manager) markConflict(ctx context.Context, wsID string, pub model.DuckLakePublication, err error) error {
	reason := err.Error()
	_ = m.Store.MarkPublicationConflict(ctx, pub.ID, reason)
	_ = m.Store.SetCatalogBlocked(ctx, wsID, true, "发布 "+pub.ID+" 冲突: "+reason)
	return err
}

// ---------------- recovery ----------------

func (m *Manager) RecoverAll(ctx context.Context) error {
	wss, err := m.Store.ListWorkspaces(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	for _, ws := range wss {
		if !ws.DuckLakeEnabled {
			continue
		}
		if err := m.RecoverWorkspace(ctx, ws.ID); err != nil {
			slog.Warn("ducklake recovery", "workspace", ws.ID, "err", err)
			if firstErr == nil && !errors.Is(err, ErrCatalogBlocked) {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (m *Manager) RecoverWorkspace(ctx context.Context, wsID string) error {
	ws, err := m.Store.GetWorkspace(ctx, wsID)
	if err != nil {
		return err
	}
	if !ws.DuckLakeEnabled {
		return nil
	}
	cid := m.CatalogID(ws)
	unlock, err := m.acquireCatalogLock(ctx, ws.ID, cid)
	if err != nil {
		return err
	}
	defer unlock()
	return m.recoverWorkspaceLocked(ctx, ws)
}

func (m *Manager) recoverWorkspaceLocked(ctx context.Context, ws model.Workspace) error {
	state, err := m.Store.GetCatalogState(ctx, ws.ID)
	if err != nil {
		return err
	}
	if state.Blocked {
		return fmt.Errorf("%w: %s", ErrCatalogBlocked, state.Reason)
	}
	cid := m.CatalogID(ws)
	pending, err := m.Store.ListPendingPublications(ctx, ws.ID)
	if err != nil {
		return err
	}
	for _, pub := range pending {
		if pub.Kind == "sync" || pub.Kind == "model" || pub.Kind == "cdc" {
			// publication catalog id is authoritative (may differ for isolated backfill)
			if pub.CatalogID == "" {
				pub.CatalogID = cid
			}
		}
		res, rerr := m.resolvePublicationLocked(ctx, ws, pub, true)
		if rerr != nil {
			if errors.Is(rerr, ErrLedgerConflict) {
				return m.markConflict(ctx, ws.ID, pub, rerr)
			}
			return rerr
		}
		if len(res.LedgerRows) == 0 {
			if res.SnapshotID != 0 {
				return m.markConflict(ctx, ws.ID, pub, fmt.Errorf("%w: 发现提交快照 %d 但账本缺失", ErrLedgerConflict, res.SnapshotID))
			}
			// Transaction was never committed; keep pending for the same
			// publication id to be resumed by retry.
			continue
		}
		if err := validateLedger(pub, res.LedgerRows); err != nil {
			return m.markConflict(ctx, ws.ID, pub, err)
		}
		if res.SnapshotID == 0 {
			return m.markConflict(ctx, ws.ID, pub, fmt.Errorf("%w: 账本存在但无法解析唯一快照", ErrLedgerConflict))
		}
		applyTableMetadata(&pub, res.Tables)
		if pub.Kind == "sync" {
			err = m.Store.ConfirmSyncPublication(ctx, pub, res.SnapshotID)
		} else if pub.Kind == "cdc" {
			err = m.Store.ConfirmCDCPublication(ctx, pub, res.SnapshotID)
		} else if pub.Kind == "import" {
			err = m.Store.ConfirmImportPublication(ctx, pub, res.SnapshotID)
		} else {
			err = m.Store.ConfirmModelPublication(ctx, pub, res.SnapshotID)
		}
		if err != nil {
			if errors.Is(err, store.ErrConflict) {
				return m.markConflict(ctx, ws.ID, pub, fmt.Errorf("%w: 恢复确认时前序指针/位点不匹配", ErrLedgerConflict))
			}
			return err
		}
	}
	return nil
}

// ---------------- publish ----------------

func (m *Manager) publishLocked(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication, crashPoint string) (PublishResult, error) {
	var out PublishResult
	if crashPoint != "" && !m.AllowTestFault {
		return out, fmt.Errorf("测试故障注入未启用（需 ADS_DUCKLAKE_ENABLE_FAULT_INJECT=1）")
	}
	catalogID := pub.CatalogID
	if catalogID == "" {
		catalogID = m.CatalogID(ws)
	}
	catalogPath, dataDir := m.writeCatalogPaths(ws.ID, catalogID)
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return out, err
	}
	command := "publish_sync"
	if pub.Kind == "model" {
		command = "publish_models"
	} else if pub.Kind == "cdc" {
		command = "publish_cdc"
	}
	cfg := buildPublishConfig(ctx, command, ws, pub, catalogPath, dataDir, crashPoint, m.AllowTestFault)
	res, err := m.runExecutor(ctx, ws.ID, cfg)
	if err != nil {
		return out, err
	}
	out.SnapshotID = res.SnapshotID
	out.Reused = res.Reused
	out.Tables = res.Tables
	if out.SnapshotID == 0 {
		return out, fmt.Errorf("DuckLake 发布未返回有效快照标识")
	}
	return out, nil
}

func (m *Manager) withCatalogRecovered(ctx context.Context, ws model.Workspace, fn func() error) error {
	cid := m.CatalogID(ws)
	unlock, err := m.acquireCatalogLock(ctx, ws.ID, cid)
	if err != nil {
		return err
	}
	defer unlock()
	if err := m.recoverWorkspaceLocked(ctx, ws); err != nil {
		return err
	}
	return fn()
}

func (m *Manager) publishConfirmed(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication, crashPoint string) (model.DuckLakePublication, error) {
	// Reload publication in case recovery just confirmed it.
	cur, err := m.Store.GetPublication(ctx, pub.ID)
	if err != nil {
		return pub, err
	}
	if cur.Status == "confirmed" {
		return cur, nil
	}
	if cur.Status == "conflict" {
		return cur, fmt.Errorf("%w: %s", ErrLedgerConflict, cur.Error)
	}
	pending, err := m.Store.ListPendingPublications(ctx, ws.ID)
	if err != nil {
		return cur, err
	}
	for _, p := range pending {
		if p.ID != cur.ID {
			return cur, fmt.Errorf("存在待确认发布 %s（runKey=%s），请先恢复该批次", p.ID, p.RunKey)
		}
	}
	if err := m.preflightPublication(ctx, ws, cur); err != nil {
		if errors.Is(err, ErrLedgerConflict) {
			return cur, m.markConflict(ctx, ws.ID, cur, err)
		}
		return cur, err
	}
	if crashPoint != "" && !m.AllowTestFault {
		return cur, fmt.Errorf("测试故障注入未启用（需 ADS_DUCKLAKE_ENABLE_FAULT_INJECT=1）")
	}
	if crashPoint != "" && crashPoint != "before_commit" && crashPoint != "after_commit" {
		return cur, fmt.Errorf("testCrashPoint 仅支持 before_commit 或 after_commit")
	}
	// Ensure batch/build state indicates pending publication but keep it resumable.
	if cur.Kind == "sync" {
		_ = m.setSyncBatchPublishing(ctx, cur)
	}
	res, err := m.publishLocked(ctx, ws, cur, crashPoint)
	if err != nil {
		if errors.Is(err, ErrLedgerConflict) {
			return cur, m.markConflict(ctx, ws.ID, cur, err)
		}
		if errors.Is(err, ErrCrashBeforeCommit) || errors.Is(err, ErrCrashAfterCommit) {
			return cur, err
		}
		// Executor failure before commit leaves publication pending for retry.
		return cur, err
	}
	applyTableMetadata(&cur, res.Tables)
	cur.SnapshotID = res.SnapshotID
	if cur.Kind == "sync" {
		err = m.Store.ConfirmSyncPublication(ctx, cur, res.SnapshotID)
	} else if cur.Kind == "cdc" {
		err = m.Store.ConfirmCDCPublication(ctx, cur, res.SnapshotID)
	} else if cur.Kind == "import" {
		err = m.Store.ConfirmImportPublication(ctx, cur, res.SnapshotID)
	} else {
		err = m.Store.ConfirmModelPublication(ctx, cur, res.SnapshotID)
	}
	if err != nil {
		if errors.Is(err, store.ErrConflict) {
			return cur, m.markConflict(ctx, ws.ID, cur, fmt.Errorf("%w: 控制库确认时前序指针/位点冲突", ErrLedgerConflict))
		}
		return cur, err
	}
	confirmed, gerr := m.Store.GetPublication(ctx, cur.ID)
	if gerr != nil {
		return cur, gerr
	}
	return confirmed, nil
}

func (m *Manager) preflightPublication(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication) error {
	if len(pub.Entries) == 0 {
		return fmt.Errorf("%w: 发布缺少候选项", ErrLedgerConflict)
	}
	for _, e := range pub.Entries {
		schema := e.Schema
		if schema == "" {
			schema = "main"
		}
		if e.IsNewAsset {
			if _, err := m.Store.FindAssetByName(ctx, ws.ID, schema, e.AssetName); err == nil {
				return fmt.Errorf("%w: 新资产 %s 已存在，预期父版本冲突", ErrLedgerConflict, e.AssetName)
			} else if !errors.Is(err, store.ErrNotFound) {
				return err
			}
			continue
		}
		a, err := m.Store.GetAsset(ctx, ws.ID, e.AssetID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return fmt.Errorf("%w: 资产 %s 不存在", ErrLedgerConflict, e.AssetName)
			}
			return err
		}
		if a.CurrentVersionID != e.ExpectedParentVersion {
			return fmt.Errorf("%w: 资产 %s 当前版本 %s 与预期父版本 %s 不一致", ErrLedgerConflict, e.AssetName, a.CurrentVersionID, e.ExpectedParentVersion)
		}
	}
	if pub.Kind == "sync" {
		job, err := m.Store.GetSyncJob(ctx, ws.ID, pub.JobID)
		if err != nil {
			return err
		}
		if job.ConfirmedWatermark != pub.ExpectedPrevWatermark || job.ConfirmedBatchID != pub.ExpectedPrevBatchID ||
			job.ConfirmedBatchKey != pub.ExpectedPrevBatchKey || job.CurrentAssetID != pub.ExpectedParentAssetID {
			return fmt.Errorf("%w: 同步任务位点或前序批次身份已变化（expected watermark=%q batch=%q/%q）",
				ErrLedgerConflict, pub.ExpectedPrevWatermark, pub.ExpectedPrevBatchID, pub.ExpectedPrevBatchKey)
		}
	}
	if pub.Kind == "cdc" {
		job, err := m.Store.GetCDCJob(ctx, ws.ID, pub.JobID)
		if err != nil {
			return err
		}
		if job.PublishedPosition != pub.ExpectedPrevWatermark || job.ConfirmedBatchID != pub.ExpectedPrevBatchID ||
			job.ConfirmedBatchKey != pub.ExpectedPrevBatchKey || job.CurrentAssetID != pub.ExpectedParentAssetID {
			return fmt.Errorf("%w: CDC 任务位点或前序批次身份已变化（expected position=%q batch=%q/%q）",
				ErrLedgerConflict, pub.ExpectedPrevWatermark, pub.ExpectedPrevBatchID, pub.ExpectedPrevBatchKey)
		}
	}
	return nil
}

func (m *Manager) setSyncBatchPublishing(ctx context.Context, pub model.DuckLakePublication) error {
	// Status change is best-effort bookkeeping; the publication row is the
	// source of truth for recovery.
	_, _ = m.Store.DB().ExecContext(ctx, `UPDATE sync_batches SET status='publishing', batch_key=?, publication_id=?, updated_at=? WHERE workspace_id=? AND job_id=? AND run_key=? AND status<>'confirmed'`,
		pub.BatchKey, pub.ID, model.NowISO(), pub.WorkspaceID, pub.JobID, pub.RunKey)
	return nil
}

// PublishSyncPublication runs recovery, verifies a single pending publication,
// commits raw data + ledger in DuckLake and confirms the Go control-plane
// transaction under the same per-catalog lock.
func (m *Manager) PublishImportPublication(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication) (model.DuckLakePublication, error) {
	var out model.DuckLakePublication
	err := m.withCatalogRecovered(ctx, ws, func() error {
		var perr error
		out, perr = m.publishConfirmed(ctx, ws, pub, "")
		return perr
	})
	return out, err
}

func (m *Manager) PublishSyncPublication(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication, crashPoint string) (model.DuckLakePublication, error) {
	var out model.DuckLakePublication
	err := m.withCatalogRecovered(ctx, ws, func() error {
		var perr error
		out, perr = m.publishConfirmed(ctx, ws, pub, crashPoint)
		return perr
	})
	return out, err
}

// PublishCDCPublication publishes one folded CDC micro-batch (upsert/delete or
// snapshot rebuild) into DuckLake and confirms the control-plane positions.
func (m *Manager) PublishCDCPublication(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication, crashPoint string) (model.DuckLakePublication, error) {
	var out model.DuckLakePublication
	err := m.withCatalogRecovered(ctx, ws, func() error {
		var perr error
		out, perr = m.publishConfirmed(ctx, ws, pub, crashPoint)
		return perr
	})
	return out, err
}

// PublishModelPublication publishes all candidate model tables in one
// DuckLake transaction and confirms all asset pointers/model runtime states in
// one Go SQLite transaction.
func (m *Manager) PublishModelPublication(ctx context.Context, ws model.Workspace, pub model.DuckLakePublication, crashPoint string) (model.DuckLakePublication, error) {
	var out model.DuckLakePublication
	err := m.withCatalogRecovered(ctx, ws, func() error {
		var perr error
		out, perr = m.publishConfirmed(ctx, ws, pub, crashPoint)
		return perr
	})
	return out, err
}

// ---------------- export/read path ----------------

func (m *Manager) exportSnapshotLocked(ctx context.Context, wsID, catalogPath, dataDir, schema, table string, snapshotID int64, targetPath string) error {
	if st, err := os.Stat(targetPath); err == nil && !st.IsDir() && st.Size() > 0 {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp-%d-%d", targetPath, os.Getpid(), time.Now().UnixNano())
	defer os.Remove(tmp)
	cfg := map[string]any{
		"command":      "export",
		"workspace_id": wsID,
		"catalog_path": catalogPath,
		"data_dir":     dataDir,
		"schema":       schema,
		"table":        table,
		"snapshot_id":  snapshotID,
		"target_path":  tmp,
	}
	if _, err := m.runExecutor(ctx, wsID, cfg); err != nil {
		return err
	}
	if st, err := os.Stat(tmp); err != nil || st.Size() == 0 {
		return fmt.Errorf("DuckLake 导出快照为空: %s.%s@%d", schema, table, snapshotID)
	}
	if err := os.Rename(tmp, targetPath); err != nil {
		if st, serr := os.Stat(targetPath); serr == nil && st.Size() > 0 {
			return nil
		}
		return err
	}
	return nil
}

// ExportPin exports an exact DuckLake snapshot reference to a controlled
// Parquet file (used by dbt run-specific inputs and read cache population).
func (m *Manager) ExportPin(ctx context.Context, pin model.AssetPin, targetPath string) error {
	if pin.DuckLake == nil {
		return fmt.Errorf("资产 %s 没有 DuckLake 快照引用", pin.Name)
	}
	ref := pin.DuckLake
	wsID := ref.WorkspaceID
	if wsID == "" {
		return fmt.Errorf("资产 %s 的 DuckLake 引用缺少工作空间", pin.Name)
	}
	catalogID := ref.CatalogID
	catalogPath, dataDir, ok := m.findCatalogPaths(wsID, catalogID)
	if !ok {
		return fmt.Errorf("找不到工作空间 %s 的 DuckLake catalog %s", wsID, catalogID)
	}
	unlock, err := m.acquireCatalogLock(ctx, wsID, catalogID)
	if err != nil {
		return err
	}
	defer unlock()
	schema := ref.Schema
	if schema == "" {
		schema = "main"
	}
	return m.exportSnapshotLocked(ctx, wsID, catalogPath, dataDir, schema, ref.Table, ref.SnapshotID, targetPath)
}

func (m *Manager) cachePath(wsID string, ref *model.DuckLakeRef) string {
	schema := ref.Schema
	if schema == "" {
		schema = "main"
	}
	name := safeComponent(schema) + "." + safeComponent(ref.Table) + ".snapshot-" + fmt.Sprint(ref.SnapshotID) + ".parquet"
	return filepath.Join(m.DataDir, "workspaces", safeComponent(wsID), "ducklake", "export_cache", safeComponent(ref.CatalogID), name)
}

// ResolvePins materializes DuckLake-backed pins into exact snapshot Parquet
// files. Legacy local/S3-backed pins are returned unchanged.
func (m *Manager) ResolvePins(ctx context.Context, pins []model.AssetPin) ([]model.AssetPin, error) {
	out := make([]model.AssetPin, len(pins))
	for i, p := range pins {
		out[i] = p
		if p.DuckLake == nil {
			continue
		}
		ref := p.DuckLake
		wsID := ref.WorkspaceID
		if wsID == "" {
			return nil, fmt.Errorf("资产 %s 的 DuckLake 引用缺少工作空间", p.Name)
		}
		target := m.cachePath(wsID, ref)
		if st, err := os.Stat(target); err != nil || st.Size() == 0 {
			if err := m.ExportPin(ctx, p, target); err != nil {
				return nil, err
			}
		}
		out[i].Path = target
		out[i].Files = []string{target}
	}
	return out, nil
}

var _ = io.EOF
