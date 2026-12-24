package cdcpipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/redSun64/agent-data-studio/internal/model"
)

type postgresPosition struct {
	Type string `json:"type"`
	LSN  string `json:"lsn"`
}

func encodePostgresPos(lsn pglogrepl.LSN) string {
	b, _ := json.Marshal(postgresPosition{Type: "postgres", LSN: lsn.String()})
	return string(b)
}

func decodePostgresPos(s string) (pglogrepl.LSN, error) {
	var p postgresPosition
	if strings.TrimSpace(s) == "" {
		return 0, fmt.Errorf("PostgreSQL CDC 起始位点为空")
	}
	if err := json.Unmarshal([]byte(s), &p); err != nil || p.LSN == "" {
		return 0, fmt.Errorf("无法解析 PostgreSQL CDC 位点: %s", s)
	}
	return pglogrepl.ParseLSN(p.LSN)
}

func cdcSlotName(jobID string) string {
	return "ads_cdc_" + shortHash(jobID)
}

func cdcPublicationName(jobID string) string {
	return "ads_pub_" + shortHash(jobID)
}

func shortHash(s string) string {
	h := fmt.Sprintf("%x", fnvHash(s))
	for len(h) < 12 {
		h = "0" + h
	}
	return h[:12]
}

func fnvHash(s string) uint64 {
	var h uint64 = 1469598103934665603
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

type postgresConnector struct {
	conn        model.Connection
	job         model.CDCJob
	password    string
	db          *sql.DB
	dsn         string
	replDSN     string
	slotName    string
	publication string
}

func pgConnString(c model.Connection, password string, replication bool) string {
	u := url.URL{Scheme: "postgres", Host: net.JoinHostPort(c.Host, strconv.Itoa(c.Port)), Path: "/" + c.Database}
	u.User = url.UserPassword(c.Username, password)
	q := u.Query()
	ssl := strings.ToLower(strings.TrimSpace(c.SSLMode))
	if ssl == "" {
		ssl = "prefer"
	}
	q.Set("sslmode", ssl)
	q.Set("connect_timeout", "10")
	if replication {
		q.Set("replication", "database")
	}
	u.RawQuery = q.Encode()
	return u.String()
}

func newPostgresConnector(conn model.Connection, job model.CDCJob, password string) (Connector, error) {
	if err := validateSyncConnection(conn); err != nil {
		return nil, err
	}
	c := &postgresConnector{
		conn: conn, job: job, password: password,
		dsn:         pgConnString(conn, password, false),
		replDSN:     pgConnString(conn, password, true),
		slotName:    cdcSlotName(job.ID),
		publication: cdcPublicationName(job.ID),
	}
	if job.SlotName != "" {
		c.slotName = job.SlotName
	}
	if job.PublicationName != "" {
		c.publication = job.PublicationName
	}
	db, err := sql.Open("pgx", c.dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(3)
	c.db = db
	return c, nil
}

func (c *postgresConnector) Close() error {
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}

func (c *postgresConnector) schemaName() string {
	if strings.TrimSpace(c.job.SourceSchema) != "" {
		return c.job.SourceSchema
	}
	if strings.TrimSpace(c.conn.Schema) != "" {
		return c.conn.Schema
	}
	return "public"
}

func pgTypeToDuck(dataType string) string {
	switch strings.ToLower(strings.TrimSpace(dataType)) {
	case "smallint", "integer", "bigint":
		return "BIGINT"
	case "numeric", "decimal", "real", "double precision":
		return "DOUBLE"
	case "boolean":
		return "BOOLEAN"
	case "date":
		return "DATE"
	case "timestamp without time zone", "timestamp with time zone":
		return "TIMESTAMP"
	case "bytea":
		return "VARCHAR"
	default:
		return "VARCHAR"
	}
}

func (c *postgresConnector) LoadSchema(ctx context.Context) ([]model.Column, []string, error) {
	schema := c.schemaName()
	rows, err := c.db.QueryContext(ctx, `SELECT column_name, data_type, is_nullable FROM information_schema.columns
		WHERE table_schema=$1 AND table_name=$2 ORDER BY ordinal_position`, schema, c.job.SourceTable)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	cols := []model.Column{}
	for rows.Next() {
		var name, dataType, nullable string
		if err := rows.Scan(&name, &dataType, &nullable); err != nil {
			return nil, nil, err
		}
		cols = append(cols, model.Column{Name: name, Type: pgTypeToDuck(dataType), Nullable: strings.EqualFold(nullable, "YES")})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(cols) == 0 {
		return nil, nil, fmt.Errorf("源表 %s.%s 不存在或没有可读列", schema, c.job.SourceTable)
	}
	pkRows, err := c.db.QueryContext(ctx, `SELECT a.attname FROM pg_index i
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
		WHERE i.indisprimary AND i.indrelid = ($1)::regclass
		ORDER BY array_position(i.indkey, a.attnum)`, quotePGIdent(schema)+"."+quotePGIdent(c.job.SourceTable))
	if err != nil {
		return nil, nil, err
	}
	defer pkRows.Close()
	pks := []string{}
	for pkRows.Next() {
		var name string
		if err := pkRows.Scan(&name); err != nil {
			return nil, nil, err
		}
		pks = append(pks, name)
	}
	return cols, pks, pkRows.Err()
}

func quotePGIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func (c *postgresConnector) ensurePublication(ctx context.Context, schema, table string) error {
	var exists bool
	if err := c.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname=$1)`, c.publication).Scan(&exists); err != nil {
		return err
	}
	if exists {
		var included bool
		if err := c.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname=$1 AND schemaname=$2 AND tablename=$3)`,
			c.publication, schema, table).Scan(&included); err != nil {
			return err
		}
		if !included {
			return fmt.Errorf("existing publication %s does not include %s.%s", c.publication, schema, table)
		}
		return nil
	}
	q := fmt.Sprintf(`CREATE PUBLICATION %s FOR TABLE %s.%s`, quotePGIdent(c.publication), quotePGIdent(schema), quotePGIdent(table))
	if _, err := c.db.ExecContext(ctx, q); err != nil {
		return fmt.Errorf("创建 PostgreSQL publication 失败: %w", err)
	}
	return nil
}

func (c *postgresConnector) replicationConn(ctx context.Context) (*pgconn.PgConn, error) {
	pcfg, err := pgconn.ParseConfig(c.replDSN)
	if err != nil {
		return nil, err
	}
	if pcfg.RuntimeParams == nil {
		pcfg.RuntimeParams = map[string]string{}
	}
	pcfg.RuntimeParams["replication"] = "database"
	return pgconn.ConnectConfig(ctx, pcfg)
}

func (c *postgresConnector) Snapshot(ctx context.Context, columns []model.Column, emit func(rows []model.Row) error) (string, error) {
	var walLevel string
	if err := c.db.QueryRowContext(ctx, `SHOW wal_level`).Scan(&walLevel); err != nil {
		return "", err
	}
	if !strings.EqualFold(walLevel, "logical") {
		return "", fmt.Errorf("PostgreSQL CDC 需要 wal_level=logical，当前为 %s", walLevel)
	}
	schema := c.schemaName()
	if err := c.ensurePublication(ctx, schema, c.job.SourceTable); err != nil {
		return "", err
	}
	rconn, err := c.replicationConn(ctx)
	if err != nil {
		return "", err
	}
	defer rconn.Close(context.Background())

	var slotExists bool
	if err := c.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name=$1)`, c.slotName).Scan(&slotExists); err != nil {
		return "", err
	}
	if slotExists {
		if c.job.PublishedPosition == "" {
			if err := pglogrepl.DropReplicationSlot(ctx, rconn, c.slotName, pglogrepl.DropReplicationSlotOptions{Wait: true}); err != nil {
				return "", fmt.Errorf("清理未完成快照的旧复制槽失败: %w", err)
			}
		} else {
			return "", fmt.Errorf("复制槽 %s 已存在且任务已有发布位点，无需重新快照；如需重新快照请先复位位点并删除复制槽", c.slotName)
		}
	}
	res, err := pglogrepl.CreateReplicationSlot(ctx, rconn, c.slotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		Mode: pglogrepl.LogicalReplication, SnapshotAction: "EXPORT_SNAPSHOT",
	})
	if err != nil {
		return "", fmt.Errorf("创建 PostgreSQL 逻辑复制槽失败: %w", err)
	}
	lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		return "", fmt.Errorf("解析一致性位点失败: %w", err)
	}
	if res.SnapshotName == "" {
		return "", fmt.Errorf("PostgreSQL 未导出快照名，无法建立一致初始数据")
	}
	snapConn, err := c.db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer snapConn.Close()
	if _, err := snapConn.ExecContext(ctx, `BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY`); err != nil {
		return "", err
	}
	defer snapConn.ExecContext(context.Background(), `ROLLBACK`)
	if _, err := snapConn.ExecContext(ctx, `SET TRANSACTION SNAPSHOT `+quotePGString(res.SnapshotName)); err != nil {
		return "", fmt.Errorf("设置导出快照失败: %w", err)
	}
	colNames := make([]string, len(columns))
	for i, col := range columns {
		colNames[i] = quotePGIdent(col.Name)
	}
	query := fmt.Sprintf("SELECT %s FROM %s.%s", strings.Join(colNames, ", "), quotePGIdent(schema), quotePGIdent(c.job.SourceTable))
	rows, err := snapConn.QueryContext(ctx, query)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	const chunkSize = 2000
	chunk := make([]model.Row, 0, chunkSize)
	for rows.Next() {
		vals := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return "", err
		}
		row := make(model.Row, len(columns))
		for i, col := range columns {
			row[col.Name] = normalizePGValue(vals[i])
		}
		chunk = append(chunk, row)
		if len(chunk) >= chunkSize {
			if err := emit(chunk); err != nil {
				return "", err
			}
			chunk = make([]model.Row, 0, chunkSize)
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if len(chunk) > 0 {
		if err := emit(chunk); err != nil {
			return "", err
		}
	}
	_, _ = snapConn.ExecContext(ctx, `COMMIT`)
	return encodePostgresPos(lsn), nil
}

func quotePGString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func normalizePGValue(v any) any {
	switch x := v.(type) {
	case []byte:
		return string(x)
	case time.Time:
		return x.UTC().Format("2006-01-02 15:04:05.999999")
	default:
		return x
	}
}

type pgRelation struct {
	Namespace string
	Name      string
	Columns   []*pglogrepl.RelationMessageColumn
}

func (c *postgresConnector) Stream(ctx context.Context, fromPosition string, emit func(events []Event, endPosition string) error) error {
	startLSN, err := decodePostgresPos(fromPosition)
	if err != nil {
		return err
	}
	rconn, err := c.replicationConn(ctx)
	if err != nil {
		return err
	}
	defer rconn.Close(context.Background())
	if err := pglogrepl.StartReplication(ctx, rconn, c.slotName, startLSN, pglogrepl.StartReplicationOptions{
		Mode: pglogrepl.LogicalReplication,
		PluginArgs: []string{
			"proto_version '1'",
			"publication_names '" + strings.ReplaceAll(c.publication, "'", "''") + "'",
		},
	}); err != nil {
		return fmt.Errorf("启动 PostgreSQL 逻辑复制失败: %w", err)
	}
	schemaLower := strings.ToLower(c.schemaName())
	tableLower := strings.ToLower(c.job.SourceTable)
	relations := map[uint32]*pgRelation{}
	colTypes := map[string]string{}
	for _, col := range c.job.Columns {
		colTypes[strings.ToLower(col.Name)] = col.Type
	}
	var txEvents []Event
	acked := startLSN
	sendStatus := func(lsn pglogrepl.LSN, reply bool) error {
		return pglogrepl.SendStandbyStatusUpdate(ctx, rconn, pglogrepl.StandbyStatusUpdate{
			WALWritePosition: lsn, WALFlushPosition: lsn, WALApplyPosition: lsn,
			ClientTime: time.Now(), ReplyRequested: reply,
		})
	}
	scanDeadline := time.Now().Add(10 * time.Second)
	// Emit a standby status periodically so the server does not wait forever.
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	nextAck := time.Now().Add(5 * time.Second)
	_ = scanDeadline

	decodeTuple := func(tuple *pglogrepl.TupleData, rel *pgRelation, kind string) (model.Row, map[string]any, error) {
		row := model.Row{}
		pk := map[string]any{}
		if tuple == nil {
			return row, pk, nil
		}
		for i, colData := range tuple.Columns {
			if i >= len(rel.Columns) {
				break
			}
			rc := rel.Columns[i]
			name := rc.Name
			if colData.DataType == 'n' {
				row[name] = nil
				if rc.Flags&1 == 1 {
					pk[name] = nil
				}
				continue
			}
			if colData.DataType == 'u' {
				// Unchanged TOAST value: not present in the new tuple.
				row[name] = missingValue{}
				continue
			}
			val := convertPGText(string(colData.Data), colTypes[strings.ToLower(name)])
			row[name] = val
			if rc.Flags&1 == 1 || (strings.EqualFold(kind, "delete") && isPK(c.job.PrimaryKeys, name)) {
				pk[name] = val
			}
		}
		return row, pk, nil
	}
	_ = schemaLower
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(nextAck) {
			_ = sendStatus(acked, false)
			nextAck = time.Now().Add(5 * time.Second)
		}
		msg, err := rconn.ReceiveMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("读取 PostgreSQL 逻辑复制消息失败: %w", err)
		}
		switch m := msg.(type) {
		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				continue
			}
			switch m.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				km, perr := pglogrepl.ParsePrimaryKeepaliveMessage(m.Data[1:])
				if perr != nil {
					return perr
				}
				if km.ReplyRequested || time.Now().After(nextAck) {
					_ = sendStatus(acked, false)
					nextAck = time.Now().Add(5 * time.Second)
				}
			case pglogrepl.XLogDataByteID:
				xld, perr := pglogrepl.ParseXLogData(m.Data[1:])
				if perr != nil {
					return perr
				}
				logicalMsg, perr := pglogrepl.Parse(xld.WALData)
				if perr != nil {
					return fmt.Errorf("解析 PostgreSQL 逻辑复制消息失败: %w", perr)
				}
				switch lm := logicalMsg.(type) {
				case *pglogrepl.RelationMessage:
					relations[lm.RelationID] = &pgRelation{Namespace: lm.Namespace, Name: lm.RelationName, Columns: lm.Columns}
				case *pglogrepl.BeginMessage:
					txEvents = nil
				case *pglogrepl.InsertMessage:
					rel := relations[lm.RelationID]
					if rel == nil || strings.ToLower(rel.Namespace) != schemaLower || strings.ToLower(rel.Name) != tableLower {
						continue
					}
					row, pk, derr := decodeTuple(lm.Tuple, rel, "insert")
					if derr != nil {
						return derr
					}
					row = fillMissing(row, rel, nil)
					if len(c.job.Columns) > 0 && !relationMatches(rel, c.job.Columns) {
						return fmt.Errorf("检测到源表 %s.%s 列变化，CDC 流已暂停，请重新加载表结构后恢复", schemaLower, tableLower)
					}
					txEvents = append(txEvents, Event{Op: OpInsert, PK: pkForRow(pk, row, c.job.PrimaryKeys), Row: row})
				case *pglogrepl.UpdateMessage:
					rel := relations[lm.RelationID]
					if rel == nil || strings.ToLower(rel.Namespace) != schemaLower || strings.ToLower(rel.Name) != tableLower {
						continue
					}
					if len(c.job.Columns) > 0 && !relationMatches(rel, c.job.Columns) {
						return fmt.Errorf("检测到源表 %s.%s 列变化，CDC 流已暂停，请重新加载表结构后恢复", schemaLower, tableLower)
					}
					newRow, newPK, derr := decodeTuple(lm.NewTuple, rel, "update")
					if derr != nil {
						return derr
					}
					var oldRow model.Row
					if lm.OldTuple != nil {
						oldRow, _, _ = decodeTuple(lm.OldTuple, rel, "old")
					}
					filled, ferr := fillMissingOrError(newRow, rel, oldRow)
					if ferr != nil {
						return ferr
					}
					pk := pkForRow(newPK, filled, c.job.PrimaryKeys)
					if lm.OldTuple != nil {
						oldPK := map[string]any{}
						for _, key := range c.job.PrimaryKeys {
							if v, ok := lookupFold(oldRow, key); ok && v != nil {
								oldPK[key] = v
							}
						}
						if len(oldPK) == len(c.job.PrimaryKeys) {
							pk = oldPK
						}
					}
					txEvents = append(txEvents, Event{Op: OpUpdate, PK: pk, Row: filled})
				case *pglogrepl.DeleteMessage:
					rel := relations[lm.RelationID]
					if rel == nil || strings.ToLower(rel.Namespace) != schemaLower || strings.ToLower(rel.Name) != tableLower {
						continue
					}
					oldRow, delPK, derr := decodeTuple(lm.OldTuple, rel, "delete")
					if derr != nil {
						return derr
					}
					_ = oldRow
					txEvents = append(txEvents, Event{Op: OpDelete, PK: delPK})
				case *pglogrepl.TruncateMessage:
					return fmt.Errorf("检测到源表 TRUNCATE，CDC 流已暂停，请重新加载数据")
				case *pglogrepl.CommitMessage:
					if len(txEvents) > 0 {
						endPos := encodePostgresPos(lm.TransactionEndLSN)
						batch := txEvents
						txEvents = nil
						if err := emit(batch, endPos); err != nil {
							return err
						}
						acked = lm.TransactionEndLSN
					}
				}
			}
		}
	}
}

type missingValue struct{}

func isPK(pks []string, name string) bool {
	for _, p := range pks {
		if strings.EqualFold(p, name) {
			return true
		}
	}
	return false
}

func pkForRow(pk, row model.Row, pks []string) map[string]any {
	out := make(map[string]any, len(pks))
	for _, key := range pks {
		if v, ok := pk[key]; ok {
			out[key] = v
			continue
		}
		if v, ok := lookupFold(row, key); ok {
			out[key] = v
		}
	}
	return out
}

func relationMatches(rel *pgRelation, cols []model.Column) bool {
	if len(rel.Columns) != len(cols) {
		return false
	}
	for i, rc := range rel.Columns {
		if !strings.EqualFold(rc.Name, cols[i].Name) {
			return false
		}
	}
	return true
}

func fillMissing(row model.Row, rel *pgRelation, old model.Row) model.Row {
	out, _ := fillMissingOrError(row, rel, old)
	return out
}

func fillMissingOrError(row model.Row, rel *pgRelation, old model.Row) (model.Row, error) {
	out := make(model.Row, len(row))
	for k, v := range row {
		if _, missing := v.(missingValue); missing {
			if old != nil {
				if ov, ok := lookupFold(old, k); ok {
					out[k] = ov
					continue
				}
			}
			return nil, fmt.Errorf("PostgreSQL 更新事件包含未发送的 TOAST 列 %s；请为源表设置 REPLICA IDENTITY FULL 后重试", k)
		}
		out[k] = v
	}
	if len(out) == 0 && rel != nil {
		for _, rc := range rel.Columns {
			if _, ok := out[rc.Name]; !ok {
				out[rc.Name] = nil
			}
		}
	}
	return out, nil
}

func convertPGText(s, duckType string) any {
	switch duckType {
	case "BIGINT":
		n, err := strconv.ParseInt(s, 10, 64)
		if err == nil {
			return n
		}
		return s
	case "DOUBLE":
		f, err := strconv.ParseFloat(s, 64)
		if err == nil {
			return f
		}
		return s
	case "BOOLEAN":
		return s == "t" || strings.EqualFold(s, "true") || s == "1"
	default:
		return s
	}
}

// pgLogPos is kept for compatibility with nullable pglogrepl package versions.
var _ = pglogrepl.LSN(0)
var _ = pgconn.CommandTag{}
