package cdcpipeline

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

var mappingTargetTypeRe = regexp.MustCompile(`(?i)^(BIGINT|INT|INTEGER|SMALLINT|TINYINT|DOUBLE|FLOAT|REAL|BOOLEAN|BOOL|DATE|TIMESTAMP|VARCHAR|TEXT|STRING|DECIMAL\(\d{1,3},\d{1,3}\))$`)

// MappingPlan projects source-schema rows/events into the target DuckLake
// schema declared by a CDC job's column mappings. When no mappings are
// supplied the plan is an identity projection.
type MappingPlan struct {
	SourcePKs  []string
	TargetPKs  []string
	Columns    []model.Column
	mappings   []resolvedMapping
	pkMappings []resolvedMapping
}

type resolvedMapping struct {
	source     string
	target     string
	targetType string
	transform  string
}

func BuildMappingPlan(sourceCols []model.Column, sourcePKs []string, mappings []model.SyncColumnMapping) (MappingPlan, error) {
	plan := MappingPlan{
		SourcePKs: append([]string{}, sourcePKs...),
		TargetPKs: make([]string, len(sourcePKs)),
	}
	if len(mappings) == 0 {
		for _, c := range sourceCols {
			plan.Columns = append(plan.Columns, c)
			plan.mappings = append(plan.mappings, resolvedMapping{
				source: c.Name, target: c.Name, targetType: c.Type, transform: "passthrough",
			})
		}
		copy(plan.TargetPKs, sourcePKs)
		return plan, nil
	}

	byLower := make(map[string]model.Column, len(sourceCols))
	for _, c := range sourceCols {
		byLower[strings.ToLower(c.Name)] = c
	}
	isPK := func(name string) (int, bool) {
		for i, pk := range sourcePKs {
			if strings.EqualFold(pk, name) {
				return i, true
			}
		}
		return -1, false
	}
	seenTarget := map[string]bool{}
	for _, m := range mappings {
		if !m.Enabled || strings.EqualFold(strings.TrimSpace(m.Transform), "drop") {
			continue
		}
		src := strings.TrimSpace(m.SourceColumn)
		dst := strings.TrimSpace(m.TargetColumn)
		if dst == "" {
			dst = src
		}
		if src == "" {
			return plan, fmt.Errorf("字段映射源列名不能为空")
		}
		srcCol, ok := byLower[strings.ToLower(src)]
		if !ok {
			return plan, fmt.Errorf("字段映射源列 %s 不在源表结构中", src)
		}
		if !validMappingIdent(dst) {
			return plan, fmt.Errorf("字段映射目标列名非法: %s", dst)
		}
		if seenTarget[strings.ToLower(dst)] {
			return plan, fmt.Errorf("字段映射存在重复的目标列名: %s", dst)
		}
		seenTarget[strings.ToLower(dst)] = true
		tt := strings.TrimSpace(m.TargetType)
		if tt == "" {
			tt = srcCol.Type
		}
		if !mappingTargetTypeRe.MatchString(tt) {
			return plan, fmt.Errorf("字段映射目标类型不支持: %s", tt)
		}
		tr := strings.ToLower(strings.TrimSpace(m.Transform))
		if tr == "" {
			tr = "passthrough"
		}
		switch tr {
		case "passthrough", "mask_phone", "mask_email", "sha256":
		default:
			return plan, fmt.Errorf("字段映射转换方式不支持: %s", m.Transform)
		}
		rm := resolvedMapping{source: srcCol.Name, target: dst, targetType: tt, transform: tr}
		plan.Columns = append(plan.Columns, model.Column{Name: dst, Type: tt, Nullable: srcCol.Nullable})
		plan.mappings = append(plan.mappings, rm)
		if idx, ok := isPK(srcCol.Name); ok {
			if plan.TargetPKs[idx] != "" {
				return plan, fmt.Errorf("主键列存在重复映射: %s", srcPKOr(sourcePKs, idx))
			}
			plan.TargetPKs[idx] = dst
		}
	}
	if len(plan.Columns) == 0 {
		return plan, fmt.Errorf("字段映射至少需要保留一列")
	}
	plan.pkMappings = make([]resolvedMapping, len(sourcePKs))
	for i, pk := range sourcePKs {
		if plan.TargetPKs[i] == "" {
			return plan, fmt.Errorf("主键列必须在字段映射中保留: %s", pk)
		}
		for _, rm := range plan.mappings {
			if strings.EqualFold(rm.source, pk) && rm.target == plan.TargetPKs[i] {
				plan.pkMappings[i] = rm
				break
			}
		}
		if plan.pkMappings[i].target == "" {
			return plan, fmt.Errorf("主键列必须在字段映射中保留: %s", pk)
		}
	}
	return plan, nil
}

func srcPKOr(pks []string, idx int) string {
	if idx >= 0 && idx < len(pks) {
		return pks[idx]
	}
	return ""
}

func validMappingIdent(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_' || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

// MapRow projects one source row to the target schema, applying transforms
// and target-type casts.
func (p MappingPlan) MapRow(row model.Row) model.Row {
	out := make(model.Row, len(p.Columns)+1)
	for _, m := range p.mappings {
		v, ok := lookupFold(row, m.source)
		if !ok {
			v = nil
		}
		out[m.target] = castMappingValue(applyMappingTransform(v, m.transform), m.targetType)
	}
	return out
}

// MapEvent projects a source change event into the target schema. The PK map
// uses target primary-key column names so downstream folding and the DuckLake
// publish ledger operate entirely on the target contract.
func (p MappingPlan) MapEvent(ev Event) (Event, error) {
	op := strings.ToUpper(strings.TrimSpace(ev.Op))
	mappedPK := make(map[string]any, len(p.TargetPKs))
	for i, srcPK := range p.SourcePKs {
		v, ok := lookupFold(ev.PK, srcPK)
		if !ok || v == nil {
			v, ok = lookupFold(ev.Row, srcPK)
		}
		if !ok || v == nil {
			return Event{}, fmt.Errorf("CDC 事件缺少主键列 %s", srcPK)
		}
		if i >= len(p.pkMappings) || p.pkMappings[i].target == "" {
			return Event{}, fmt.Errorf("主键列必须在字段映射中保留: %s", srcPK)
		}
		rm := p.pkMappings[i]
		mappedPK[rm.target] = castMappingValue(applyMappingTransform(v, rm.transform), rm.targetType)
	}
	return Event{Op: op, PK: mappedPK, Row: p.MapRow(ev.Row)}, nil
}

func mappingValueString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(v)
	}
}

func applyMappingTransform(v any, transform string) any {
	if v == nil {
		return nil
	}
	switch transform {
	case "mask_phone":
		r := []rune(mappingValueString(v))
		if len(r) >= 7 {
			return string(r[:3]) + "****" + string(r[len(r)-4:])
		}
		return "****"
	case "mask_email":
		s := mappingValueString(v)
		if i := strings.Index(s, "@"); i >= 0 {
			local := []rune(s[:i])
			prefix := ""
			if len(local) > 0 {
				prefix = string(local[0])
			}
			return prefix + "***@" + s[i+1:]
		}
		return "***"
	case "sha256":
		sum := sha256.Sum256([]byte(mappingValueString(v)))
		return hex.EncodeToString(sum[:])[:16]
	default:
		return v
	}
}

func castMappingValue(v any, targetType string) any {
	if v == nil {
		return nil
	}
	t := strings.ToUpper(strings.TrimSpace(targetType))
	if t == "" {
		return v
	}
	switch {
	case t == "BIGINT" || t == "INT" || t == "INTEGER" || t == "SMALLINT" || t == "TINYINT":
		switch x := v.(type) {
		case int:
			return int64(x)
		case int32:
			return int64(x)
		case int64:
			return x
		case uint64:
			return int64(x)
		case float64:
			return int64(x)
		case float32:
			return int64(x)
		case bool:
			if x {
				return int64(1)
			}
			return int64(0)
		case json.Number:
			if n, err := x.Int64(); err == nil {
				return n
			}
			if f, err := x.Float64(); err == nil {
				return int64(f)
			}
		default:
			s := strings.TrimSpace(mappingValueString(v))
			if n, err := strconv.ParseInt(s, 10, 64); err == nil {
				return n
			}
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return int64(f)
			}
		}
		return v
	case t == "DOUBLE" || t == "FLOAT" || t == "REAL":
		switch x := v.(type) {
		case float64:
			return x
		case float32:
			return float64(x)
		case int:
			return float64(x)
		case int64:
			return float64(x)
		case json.Number:
			if f, err := x.Float64(); err == nil {
				return f
			}
		default:
			if f, err := strconv.ParseFloat(strings.TrimSpace(mappingValueString(v)), 64); err == nil {
				return f
			}
		}
		return v
	case t == "BOOLEAN" || t == "BOOL":
		switch x := v.(type) {
		case bool:
			return x
		case int:
			return x != 0
		case int64:
			return x != 0
		case float64:
			return x != 0
		default:
			s := strings.ToLower(strings.TrimSpace(mappingValueString(v)))
			return s == "1" || s == "true" || s == "yes" || s == "y" || s == "t"
		}
	case strings.HasPrefix(t, "DECIMAL") || strings.HasPrefix(t, "NUMERIC"):
		switch x := v.(type) {
		case float64:
			return x
		case float32:
			return float64(x)
		case int:
			return float64(x)
		case int64:
			return float64(x)
		default:
			if f, err := strconv.ParseFloat(strings.TrimSpace(mappingValueString(v)), 64); err == nil {
				return f
			}
		}
		return v
	case t == "VARCHAR" || t == "TEXT" || t == "STRING" || strings.HasPrefix(t, "VARCHAR("):
		if _, ok := v.(string); ok {
			return v
		}
		return mappingValueString(v)
	default:
		return v
	}
}
