package policy

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

// BreakingColumns compares a new published schema against the previous
// version. Added nullable columns are compatible; removed columns or type
// changes are breaking and must block the switch.
func BreakingColumns(oldCols, newCols []model.Column) []string {
	if len(oldCols) == 0 {
		return nil
	}
	newByName := map[string]model.Column{}
	for _, c := range newCols {
		newByName[strings.ToLower(c.Name)] = c
	}
	var issues []string
	for _, old := range oldCols {
		nc, ok := newByName[strings.ToLower(old.Name)]
		if !ok {
			issues = append(issues, fmt.Sprintf("字段 %s 被删除", old.Name))
			continue
		}
		if normType(old.Type) != normType(nc.Type) {
			issues = append(issues, fmt.Sprintf("字段 %s 类型由 %s 变为 %s", old.Name, old.Type, nc.Type))
		}
		if old.PrimaryKey != nc.PrimaryKey {
			issues = append(issues, fmt.Sprintf("字段 %s 主键约束发生变化", old.Name))
		}
	}
	return issues
}

func normType(t string) string {
	u := strings.ToUpper(strings.TrimSpace(t))
	u = strings.ReplaceAll(u, " ", "")
	switch {
	case strings.HasPrefix(u, "INT"), u == "BIGINT", u == "SMALLINT", u == "TINYINT", u == "HUGEINT":
		return "INT"
	case strings.HasPrefix(u, "DECIMAL"), strings.HasPrefix(u, "NUMERIC"), u == "DOUBLE", u == "FLOAT", u == "REAL":
		return "DECIMAL"
	case strings.HasPrefix(u, "TIMESTAMP"), strings.HasPrefix(u, "DATETIME"):
		return "TIMESTAMP"
	case u == "DATE":
		return "DATE"
	case strings.HasPrefix(u, "BOOL"):
		return "BOOL"
	default:
		return "VARCHAR"
	}
}

// AffectedTools lists tools whose SQL references the asset name.
func AffectedTools(tools []model.Tool, assetName string) []string {
	re := regexp.MustCompile(`(?i)(^|[^a-z0-9_])` + regexp.QuoteMeta(assetName) + `([^a-z0-9_]|$)`)
	out := []string{}
	for _, t := range tools {
		if re.MatchString(t.Content) {
			out = append(out, t.Name+" ("+t.ID+")")
		}
	}
	return out
}
