package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const connectionCols = `id, workspace_id, name, kind, dialect, purpose, host, port, database, schema_name, username, secret_ref, encrypted_password, ssl_mode, query_timeout_sec, pool_size, status, status_message, last_checked_at, tables_json, revision, created_at, updated_at`

func scanConnection(row interface{ Scan(...any) error }) (model.Connection, error) {
	var c model.Connection
	var tables string
	err := row.Scan(&c.ID, &c.WorkspaceID, &c.Name, &c.Kind, &c.Dialect, &c.Purpose, &c.Host, &c.Port, &c.Database, &c.Schema,
		&c.Username, &c.SecretRef, &c.EncryptedPassword, &c.SSLMode, &c.QueryTimeoutSec, &c.PoolSize, &c.Status, &c.StatusMessage, &c.LastCheckedAt, &tables, &c.Revision, &c.CreatedAt, &c.UpdatedAt)
	if err != nil {
		return c, err
	}
	c.HasPassword = c.EncryptedPassword != ""
	_ = json.Unmarshal([]byte(tables), &c.Tables)
	if c.Tables == nil {
		c.Tables = []model.TableMeta{}
	}
	c.Role = "source"
	c.ReadOnly = true
	c.AllowDirectQuery = c.Purpose == "direct"
	c.AllowSync = c.Purpose == "sync"
	c.Family = model.FamilyOfConnection(c)
	// CDC 尚未接入生产外部连接链路，避免 UI 误报能力。
	c.CDCSupported = false
	c.EndpointLabel = c.Host
	if c.Port > 0 {
		c.EndpointLabel = c.Host + ":" + itoaInt(c.Port)
	}
	return c, nil
}

func itoaInt(n int) string {
	if n == 0 {
		return "0"
	}
	buf := [20]byte{}
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func (s *Store) ListConnections(ctx context.Context, wsID string) ([]model.Connection, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+connectionCols+` FROM connections WHERE workspace_id = ? ORDER BY created_at ASC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.Connection{}
	for rows.Next() {
		c, err := scanConnection(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) GetConnection(ctx context.Context, wsID, id string) (model.Connection, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+connectionCols+` FROM connections WHERE workspace_id = ? AND id = ?`, wsID, id)
	c, err := scanConnection(row)
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	return c, err
}

func (s *Store) CreateConnection(ctx context.Context, c model.Connection) (model.Connection, error) {
	now := model.NowISO()
	if c.ID == "" {
		c.ID = NewID("conn")
	}
	if c.Revision <= 0 {
		c.Revision = 1
	}
	if c.Status == "" {
		c.Status = "standby"
	}
	if c.Family == "" {
		c.Family = model.FamilyOfKind(c.Kind)
	}
	if c.Schema == "" {
		c.Schema = model.DefaultSchemaFor(c)
	}
	if c.SSLMode == "" {
		c.SSLMode = "prefer"
		if c.Family == model.FamilySQLServer {
			c.SSLMode = "require"
		}
	}
	if c.Dialect == "" {
		if spec, ok := model.LookupKind(c.Kind); ok {
			c.Dialect = spec.Dialect
		}
	}
	if c.QueryTimeoutSec <= 0 {
		c.QueryTimeoutSec = 15
	}
	if c.PoolSize <= 0 {
		c.PoolSize = 8
	}
	tables, _ := json.Marshal(c.Tables)
	_, err := s.db.ExecContext(ctx, `INSERT INTO connections (id, workspace_id, name, kind, dialect, purpose, host, port, database, schema_name, username, secret_ref, encrypted_password, ssl_mode, query_timeout_sec, pool_size, status, status_message, last_checked_at, tables_json, revision, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		c.ID, c.WorkspaceID, c.Name, c.Kind, c.Dialect, c.Purpose, c.Host, c.Port, c.Database, c.Schema, c.Username, c.SecretRef, c.EncryptedPassword, c.SSLMode, c.QueryTimeoutSec, c.PoolSize, c.Status, c.StatusMessage, c.LastCheckedAt, string(tables), c.Revision, now, now)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Connection{}, ErrConflict
		}
		return model.Connection{}, err
	}
	c.HasPassword = c.EncryptedPassword != ""
	c.CreatedAt, c.UpdatedAt = now, now
	c.Role, c.ReadOnly = "source", true
	c.AllowDirectQuery, c.AllowSync = c.Purpose == "direct", c.Purpose == "sync"
	c.Family = model.FamilyOfConnection(c)
	c.CDCSupported = false
	c.EndpointLabel = c.Host
	if c.Port > 0 {
		c.EndpointLabel = c.Host + ":" + itoaInt(c.Port)
	}
	return c, nil
}

func (s *Store) UpdateConnection(ctx context.Context, c model.Connection) (model.Connection, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, err := s.GetConnection(ctx, c.WorkspaceID, c.ID)
	if err != nil {
		return c, err
	}
	if c.Revision > 0 && existing.Revision != c.Revision-1 && existing.Revision != c.Revision {
		// API passes the current revision to be overwritten; reject older edits.
		if existing.Revision > c.Revision {
			return c, ErrConflict
		}
	}
	if c.Revision <= 0 || c.Revision <= existing.Revision {
		c.Revision = existing.Revision + 1
	}
	if c.Status == "" {
		c.Status = existing.Status
	}
	if c.StatusMessage == "" {
		c.StatusMessage = existing.StatusMessage
	}
	now := model.NowISO()
	tables, _ := json.Marshal(c.Tables)
	res, err := s.db.ExecContext(ctx, `UPDATE connections SET name=?, kind=?, dialect=?, purpose=?, host=?, port=?, database=?, schema_name=?, username=?, secret_ref=?, encrypted_password=?, ssl_mode=?, query_timeout_sec=?, pool_size=?, status=?, status_message=?, last_checked_at=?, tables_json=?, revision=?, updated_at=? WHERE workspace_id=? AND id=?`,
		c.Name, c.Kind, c.Dialect, c.Purpose, c.Host, c.Port, c.Database, c.Schema, c.Username, c.SecretRef, c.EncryptedPassword, c.SSLMode, c.QueryTimeoutSec, c.PoolSize, c.Status, c.StatusMessage, c.LastCheckedAt, string(tables), c.Revision, now, c.WorkspaceID, c.ID)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return model.Connection{}, ErrConflict
		}
		return c, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return c, ErrNotFound
	}
	c.HasPassword = c.EncryptedPassword != ""
	c.CreatedAt, c.UpdatedAt = existing.CreatedAt, now
	return c, nil
}

func (s *Store) DeleteConnection(ctx context.Context, wsID, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM connections WHERE workspace_id=? AND id=?`, wsID, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) ConnectionUsage(ctx context.Context, wsID, id string) (tools, jobs int, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM tools WHERE workspace_id=? AND connection_id=?),
		(SELECT COUNT(*) FROM sync_jobs WHERE workspace_id=? AND connection_id=?)`, wsID, id, wsID, id).Scan(&tools, &jobs)
	return
}
