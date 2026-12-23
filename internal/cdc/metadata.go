package cdc

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

type Meta struct {
	db *sql.DB
}

func OpenMeta(path string) (*Meta, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	dsn := "file:" + filepath.ToSlash(path) + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	schema := []string{
		`CREATE TABLE IF NOT EXISTS cdc_positions (
			stream TEXT PRIMARY KEY,
			persisted_seq INTEGER NOT NULL DEFAULT 0,
			applied_seq INTEGER NOT NULL DEFAULT 0,
			published_seq INTEGER NOT NULL DEFAULT 0,
			updated_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS cdc_versions (
			version INTEGER PRIMARY KEY,
			manifest_path TEXT NOT NULL,
			applied_seq INTEGER NOT NULL,
			published_seq INTEGER NOT NULL,
			created_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS cdc_current (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			version INTEGER NOT NULL
		)`,
	}
	for _, s := range schema {
		if _, err := db.Exec(s); err != nil {
			db.Close()
			return nil, err
		}
	}
	return &Meta{db: db}, nil
}

func (m *Meta) Close() error { return m.db.Close() }
func (m *Meta) DB() *sql.DB  { return m.db }

func (m *Meta) EnsurePosition(ctx context.Context, stream string) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := m.db.ExecContext(ctx, `INSERT INTO cdc_positions(stream, persisted_seq, applied_seq, published_seq, updated_at)
		VALUES (?, 0, 0, 0, ?) ON CONFLICT(stream) DO NOTHING`, stream, now)
	return err
}

func (m *Meta) AdvancePersisted(ctx context.Context, stream string, seq int64) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := m.db.ExecContext(ctx, `INSERT INTO cdc_positions(stream, persisted_seq, applied_seq, published_seq, updated_at)
		VALUES (?, ?, 0, 0, ?)
		ON CONFLICT(stream) DO UPDATE SET
			persisted_seq = MAX(persisted_seq, excluded.persisted_seq),
			updated_at = excluded.updated_at`, stream, seq, now)
	return err
}

func (m *Meta) AdvanceApplied(ctx context.Context, stream string, seq int64) error {
	now := time.Now().UTC().Format(time.RFC3339Nano)
	_, err := m.db.ExecContext(ctx, `INSERT INTO cdc_positions(stream, persisted_seq, applied_seq, published_seq, updated_at)
		VALUES (?, 0, ?, 0, ?)
		ON CONFLICT(stream) DO UPDATE SET
			applied_seq = MAX(applied_seq, excluded.applied_seq),
			persisted_seq = MAX(persisted_seq, excluded.applied_seq),
			updated_at = excluded.updated_at`, stream, seq, now)
	return err
}

func (m *Meta) GetPosition(ctx context.Context, stream string) (Position, error) {
	p := Position{Stream: stream}
	err := m.db.QueryRowContext(ctx, `SELECT persisted_seq, applied_seq, published_seq FROM cdc_positions WHERE stream = ?`, stream).Scan(&p.PersistedSeq, &p.AppliedSeq, &p.PublishedSeq)
	if err == sql.ErrNoRows {
		return p, nil
	}
	if err != nil {
		return p, err
	}
	v, err := m.CurrentVersion(ctx)
	if err == nil {
		p.CurrentVersion = v
	}
	return p, nil
}

func (m *Meta) CurrentVersion(ctx context.Context) (int, error) {
	var v int
	err := m.db.QueryRowContext(ctx, `SELECT version FROM cdc_current WHERE id = 1`).Scan(&v)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return v, err
}

type VersionRecord struct {
	Version      int
	ManifestPath string
	AppliedSeq   int64
	PublishedSeq int64
	CreatedAt    string
}

func (m *Meta) GetVersion(ctx context.Context, version int) (VersionRecord, error) {
	var v VersionRecord
	err := m.db.QueryRowContext(ctx, `SELECT version, manifest_path, applied_seq, published_seq, created_at FROM cdc_versions WHERE version = ?`, version).Scan(&v.Version, &v.ManifestPath, &v.AppliedSeq, &v.PublishedSeq, &v.CreatedAt)
	return v, err
}

// SwitchVersion atomically switches the runtime pointer and advances the
// published position without regressing any existing position.
func (m *Meta) SwitchVersion(ctx context.Context, stream string, rec VersionRecord) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO cdc_versions(version, manifest_path, applied_seq, published_seq, created_at)
		VALUES (?, ?, ?, ?, ?) ON CONFLICT(version) DO UPDATE SET manifest_path=excluded.manifest_path, applied_seq=excluded.applied_seq, published_seq=excluded.published_seq, created_at=excluded.created_at`,
		rec.Version, rec.ManifestPath, rec.AppliedSeq, rec.PublishedSeq, rec.CreatedAt); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO cdc_current(id, version) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET version = excluded.version`, rec.Version); err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := tx.ExecContext(ctx, `INSERT INTO cdc_positions(stream, persisted_seq, applied_seq, published_seq, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(stream) DO UPDATE SET
			persisted_seq = MAX(persisted_seq, excluded.persisted_seq),
			applied_seq = MAX(applied_seq, excluded.applied_seq),
			published_seq = MAX(published_seq, excluded.published_seq),
			updated_at = excluded.updated_at`, stream, rec.AppliedSeq, rec.AppliedSeq, rec.PublishedSeq, now); err != nil {
		return err
	}
	return tx.Commit()
}

func (m *Meta) DeleteVersion(ctx context.Context, version int) error {
	_, err := m.db.ExecContext(ctx, `DELETE FROM cdc_versions WHERE version = ?`, version)
	return err
}

func (m *Meta) ListVersions(ctx context.Context) ([]VersionRecord, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT version, manifest_path, applied_seq, published_seq, created_at FROM cdc_versions ORDER BY version ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []VersionRecord
	for rows.Next() {
		var v VersionRecord
		if err := rows.Scan(&v.Version, &v.ManifestPath, &v.AppliedSeq, &v.PublishedSeq, &v.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list versions: %w", err)
	}
	return out, nil
}
