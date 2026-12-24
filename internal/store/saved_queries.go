package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func (s *Store) ListSavedQueries(ctx context.Context, wsID string) ([]model.SavedQuery, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, workspace_id, name, sql_text, connection_id, created_at, updated_at FROM saved_queries WHERE workspace_id=? ORDER BY updated_at DESC, created_at DESC`, wsID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []model.SavedQuery{}
	for rows.Next() {
		var q model.SavedQuery
		if err := rows.Scan(&q.ID, &q.WorkspaceID, &q.Name, &q.SQL, &q.ConnectionID, &q.CreatedAt, &q.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

func (s *Store) UpsertSavedQuery(ctx context.Context, q model.SavedQuery) (model.SavedQuery, error) {
	now := model.NowISO()
	q.Name = strings.TrimSpace(q.Name)
	if q.Name == "" {
		return q, errors.New("查询名称不能为空")
	}
	var existingID, createdAt string
	err := s.db.QueryRowContext(ctx, `SELECT id, created_at FROM saved_queries WHERE workspace_id=? AND lower(name)=lower(?)`, q.WorkspaceID, q.Name).Scan(&existingID, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		if q.ID == "" {
			q.ID = NewID("qry")
		}
		q.CreatedAt, q.UpdatedAt = now, now
		_, err = s.db.ExecContext(ctx, `INSERT INTO saved_queries (id, workspace_id, name, sql_text, connection_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			q.ID, q.WorkspaceID, q.Name, q.SQL, q.ConnectionID, q.CreatedAt, q.UpdatedAt)
		return q, err
	}
	if err != nil {
		return q, err
	}
	q.ID, q.CreatedAt, q.UpdatedAt = existingID, createdAt, now
	_, err = s.db.ExecContext(ctx, `UPDATE saved_queries SET name=?, sql_text=?, connection_id=?, updated_at=? WHERE id=? AND workspace_id=?`,
		q.Name, q.SQL, q.ConnectionID, q.UpdatedAt, q.ID, q.WorkspaceID)
	return q, err
}

func (s *Store) DeleteSavedQuery(ctx context.Context, wsID, idOrName string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM saved_queries WHERE workspace_id=? AND (id=? OR lower(name)=lower(?))`, wsID, idOrName, idOrName)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}
