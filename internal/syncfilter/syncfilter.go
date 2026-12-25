package syncfilter

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/redSun64/agent-data-studio/internal/model"
)

var (
	allowedVars = map[string]bool{
		"bizdate":          true,
		"bizdate_compact":  true,
		"bizdate_yyyymmdd": true,
		"biz_start":        true,
		"biz_end":          true,
		"logical_period":   true,
		"period_start":     true,
		"period_end":       true,
	}
	varOnlyRE      = regexp.MustCompile(`^\$\{([A-Za-z0-9_]+)\}$`)
	leadingWhereRE = regexp.MustCompile(`(?i)^\s*where\b`)
	identRE        = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*$`)
)

// BuildRunContext builds an immutable parameter snapshot anchored at plannedAt
// in the requested timezone and business date (YYYY-MM-DD).
func BuildRunContext(plannedAt time.Time, tz, bizDate string, bizOffsetDays int) (model.RunContext, error) {
	if strings.TrimSpace(tz) == "" {
		tz = "Asia/Shanghai"
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return model.RunContext{}, fmt.Errorf("时区 %q 非法: %w", tz, err)
	}
	if plannedAt.IsZero() {
		plannedAt = time.Now().UTC()
	}
	localPlan := plannedAt.In(loc)
	if strings.TrimSpace(bizDate) == "" {
		target := localPlan.AddDate(0, 0, bizOffsetDays)
		bizDate = target.Format("2006-01-02")
	}
	d, err := time.ParseInLocation("2006-01-02", strings.TrimSpace(bizDate), loc)
	if err != nil {
		return model.RunContext{}, fmt.Errorf("业务日格式必须为 YYYY-MM-DD")
	}
	start := time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, loc)
	end := start.AddDate(0, 0, 1)
	compact := d.Format("20060102")
	rc := model.RunContext{
		PlannedAt:      plannedAt.UTC().Format(time.RFC3339),
		Timezone:       tz,
		BizDate:        d.Format("2006-01-02"),
		BizDateCompact: compact,
		BizStart:       start.Format(time.RFC3339),
		BizEnd:         end.Format(time.RFC3339),
	}
	rc.Params = map[string]string{
		"bizdate":          rc.BizDate,
		"bizdate_compact":  rc.BizDateCompact,
		"bizdate_yyyymmdd": rc.BizDateCompact,
		"biz_start":        rc.BizStart,
		"biz_end":          rc.BizEnd,
	}
	return rc, nil
}

// BuildRunContextWithPeriod adds the canonical logical partition and its real
// data window to the immutable RunContext. For an hourly partition the window
// is the selected hour (not the whole business day), which is what makes
// trials, manual runs and scheduled runs read the same source slice.
func BuildRunContextWithPeriod(plannedAt time.Time, tz, bizDate string, bizOffsetDays int, logicalPeriod string) (model.RunContext, error) {
	rc, err := BuildRunContext(plannedAt, tz, bizDate, bizOffsetDays)
	if err != nil {
		return rc, err
	}
	logicalPeriod = strings.TrimSpace(logicalPeriod)
	if logicalPeriod == "" {
		return rc, nil
	}
	loc, lerr := time.LoadLocation(rc.Timezone)
	if lerr != nil {
		loc = time.UTC
	}
	var start time.Time
	switch {
	case len(logicalPeriod) == len("2006-01-02-15:04"):
		start, err = time.ParseInLocation("2006-01-02-15:04", logicalPeriod, loc)
		if err == nil {
			start = time.Date(start.Year(), start.Month(), start.Day(), start.Hour(), start.Minute(), 0, 0, loc)
		}
	case len(logicalPeriod) == len("2006-01-02"):
		start, err = time.ParseInLocation("2006-01-02", logicalPeriod, loc)
	default:
		err = fmt.Errorf("逻辑周期格式无效: %q", logicalPeriod)
	}
	if err != nil {
		return rc, err
	}
	end := start.Add(time.Hour)
	if len(logicalPeriod) == len("2006-01-02") {
		end = start.AddDate(0, 0, 1)
	}
	rc.LogicalPeriod = logicalPeriod
	rc.PeriodStart = start.Format(time.RFC3339)
	rc.PeriodEnd = end.Format(time.RFC3339)
	if rc.Params == nil {
		rc.Params = map[string]string{}
	}
	rc.Params["logical_period"] = logicalPeriod
	rc.Params["period_start"] = rc.PeriodStart
	rc.Params["period_end"] = rc.PeriodEnd
	return rc, nil
}

// ---------- Lexer & Recursive Descent Parser ----------

type tokKind int

const (
	tokEOF tokKind = iota
	tokIdent
	tokString
	tokNumber
	tokVar
	tokOp
	tokLParen
	tokRParen
	tokComma
)

type token struct {
	kind tokKind
	val  string
	pos  int
}

func tokenize(input string) ([]token, error) {
	// Reject SQL comments and statement terminators unconditionally.
	if strings.Contains(input, "--") || strings.Contains(input, "/*") || strings.Contains(input, "*/") || strings.Contains(input, ";") {
		return nil, fmt.Errorf("过滤条件不允许包含 SQL 注释（-- / /* */）或分号（;）")
	}
	var out []token
	i := 0
	n := len(input)
	for i < n {
		c := input[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			i++
			continue
		}
		if c == '#' {
			return nil, fmt.Errorf("过滤条件不允许包含注释符 #")
		}
		if c == '(' {
			out = append(out, token{kind: tokLParen, val: "(", pos: i})
			i++
			continue
		}
		if c == ')' {
			out = append(out, token{kind: tokRParen, val: ")", pos: i})
			i++
			continue
		}
		if c == ',' {
			out = append(out, token{kind: tokComma, val: ",", pos: i})
			i++
			continue
		}
		if c == '$' && i+1 < n && input[i+1] == '{' {
			end := strings.IndexByte(input[i+2:], '}')
			if end < 0 {
				return nil, fmt.Errorf("位置 %d 存在未闭合的变量占位符", i)
			}
			name := strings.TrimSpace(input[i+2 : i+2+end])
			if !allowedVars[name] {
				return nil, fmt.Errorf("不支持的过滤变量 ${%s}，仅支持 ${bizdate}、${bizdate_compact}、${bizdate_yyyymmdd}、${biz_start}、${biz_end}", name)
			}
			out = append(out, token{kind: tokVar, val: name, pos: i})
			i = i + 2 + end + 1
			continue
		}
		if c == '\'' {
			j := i + 1
			var sb strings.Builder
			closed := false
			for j < n {
				if input[j] == '\'' {
					if j+1 < n && input[j+1] == '\'' {
						sb.WriteByte('\'')
						j += 2
						continue
					}
					closed = true
					j++
					break
				}
				sb.WriteByte(input[j])
				j++
			}
			if !closed {
				return nil, fmt.Errorf("位置 %d 存在未闭合的字符串引号", i)
			}
			raw := sb.String()
			// Recognize whole-segment quoted placeholders like '${biz_start}'.
			if m := varOnlyRE.FindStringSubmatch(strings.TrimSpace(raw)); m != nil {
				name := m[1]
				if !allowedVars[name] {
					return nil, fmt.Errorf("不支持的过滤变量 ${%s}", name)
				}
				out = append(out, token{kind: tokVar, val: name, pos: i})
			} else if strings.Contains(raw, "${") {
				return nil, fmt.Errorf("字符串 %q 内不支持部分拼接变量，请使用完整占位符（如 '${biz_start}' 或 ${biz_start}）", raw)
			} else {
				out = append(out, token{kind: tokString, val: raw, pos: i})
			}
			i = j
			continue
		}
		// Multi-char operators.
		if i+1 < n {
			two := input[i : i+2]
			if two == "!=" || two == "<>" || two == "<=" || two == ">=" {
				out = append(out, token{kind: tokOp, val: two, pos: i})
				i += 2
				continue
			}
		}
		if c == '=' || c == '<' || c == '>' {
			out = append(out, token{kind: tokOp, val: string(c), pos: i})
			i++
			continue
		}
		// Number literal (including optional leading minus when standalone).
		if (c >= '0' && c <= '9') || (c == '-' && i+1 < n && input[i+1] >= '0' && input[i+1] <= '9') {
			j := i
			if input[j] == '-' {
				j++
			}
			dots := 0
			for j < n && ((input[j] >= '0' && input[j] <= '9') || input[j] == '.') {
				if input[j] == '.' {
					dots++
					if dots > 1 {
						return nil, fmt.Errorf("位置 %d 数字格式非法", i)
					}
				}
				j++
			}
			out = append(out, token{kind: tokNumber, val: input[i:j], pos: i})
			i = j
			continue
		}
		// Identifier or keyword (also allow quoted identifier with ` or ").
		if c == '`' || c == '"' {
			q := c
			j := i + 1
			var sb strings.Builder
			closed := false
			for j < n {
				if input[j] == q {
					closed = true
					j++
					break
				}
				sb.WriteByte(input[j])
				j++
			}
			if !closed || !identRE.MatchString(sb.String()) {
				return nil, fmt.Errorf("位置 %d 存在非法引用标识符", i)
			}
			out = append(out, token{kind: tokIdent, val: sb.String(), pos: i})
			i = j
			continue
		}
		if unicode.IsLetter(rune(c)) || c == '_' {
			j := i
			for j < n && (unicode.IsLetter(rune(input[j])) || unicode.IsDigit(rune(input[j])) || input[j] == '_' || input[j] == '$') {
				j++
			}
			out = append(out, token{kind: tokIdent, val: input[i:j], pos: i})
			i = j
			continue
		}
		return nil, fmt.Errorf("位置 %d 存在不支持的字符 %q", i, string(c))
	}
	out = append(out, token{kind: tokEOF, pos: n})
	return out, nil
}

type parser struct {
	toks []token
	pos  int
}

func (p *parser) cur() token { return p.toks[p.pos] }
func (p *parser) next() token {
	t := p.toks[p.pos]
	if p.pos < len(p.toks)-1 {
		p.pos++
	}
	return t
}

func (p *parser) isKW(kw string) bool {
	return p.cur().kind == tokIdent && strings.EqualFold(p.cur().val, kw)
}

func (p *parser) parseOr() (model.SyncFilterNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return model.SyncFilterNode{}, err
	}
	children := []model.SyncFilterNode{left}
	for p.isKW("OR") {
		p.next()
		right, err := p.parseAnd()
		if err != nil {
			return model.SyncFilterNode{}, err
		}
		children = append(children, right)
	}
	if len(children) == 1 {
		return children[0], nil
	}
	return model.SyncFilterNode{Type: "group", Op: "OR", Children: children}, nil
}

func (p *parser) parseAnd() (model.SyncFilterNode, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return model.SyncFilterNode{}, err
	}
	children := []model.SyncFilterNode{left}
	for p.isKW("AND") {
		p.next()
		right, err := p.parsePrimary()
		if err != nil {
			return model.SyncFilterNode{}, err
		}
		children = append(children, right)
	}
	if len(children) == 1 {
		return children[0], nil
	}
	return model.SyncFilterNode{Type: "group", Op: "AND", Children: children}, nil
}

func (p *parser) parsePrimary() (model.SyncFilterNode, error) {
	if p.cur().kind == tokLParen {
		p.next()
		node, err := p.parseOr()
		if err != nil {
			return model.SyncFilterNode{}, err
		}
		if p.cur().kind != tokRParen {
			return model.SyncFilterNode{}, fmt.Errorf("缺少右括号 ')'")
		}
		p.next()
		return node, nil
	}
	colTok := p.cur()
	if colTok.kind != tokIdent {
		return model.SyncFilterNode{}, fmt.Errorf("位置 %d 期望字段名，实际为 %q", colTok.pos, colTok.val)
	}
	upper := strings.ToUpper(colTok.val)
	switch upper {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "EXEC", "UNION", "EXISTS", "FROM", "WHERE":
		return model.SyncFilterNode{}, fmt.Errorf("过滤条件不允许使用关键字 %s", upper)
	}
	p.next()
	// Reject function calls like LOWER(col) or NOW().
	if p.cur().kind == tokLParen {
		return model.SyncFilterNode{}, fmt.Errorf("过滤条件不支持函数调用 %s(...)", colTok.val)
	}
	// IS [NOT] NULL
	if p.isKW("IS") {
		p.next()
		op := "IS NULL"
		if p.isKW("NOT") {
			p.next()
			op = "IS NOT NULL"
		}
		if !p.isKW("NULL") {
			return model.SyncFilterNode{}, fmt.Errorf("字段 %s 后期望 NULL", colTok.val)
		}
		p.next()
		return model.SyncFilterNode{Type: "cond", Column: colTok.val, Op: op}, nil
	}
	// [NOT] IN (...)
	neg := false
	if p.isKW("NOT") {
		neg = true
		p.next()
	}
	if p.isKW("IN") {
		p.next()
		if p.cur().kind != tokLParen {
			return model.SyncFilterNode{}, fmt.Errorf("IN 后必须跟随 '('")
		}
		p.next()
		if p.isKW("SELECT") {
			return model.SyncFilterNode{}, fmt.Errorf("过滤条件不支持子查询")
		}
		var vals []model.SyncFilterVal
		for {
			v, err := p.parseVal()
			if err != nil {
				return model.SyncFilterNode{}, err
			}
			vals = append(vals, v)
			if p.cur().kind == tokComma {
				p.next()
				continue
			}
			break
		}
		if p.cur().kind != tokRParen {
			return model.SyncFilterNode{}, fmt.Errorf("IN 列表缺少右括号 ')'")
		}
		p.next()
		if len(vals) == 0 || len(vals) > 200 {
			return model.SyncFilterNode{}, fmt.Errorf("IN 列表元素数量需在 1..200")
		}
		op := "IN"
		if neg {
			op = "NOT IN"
		}
		return model.SyncFilterNode{Type: "cond", Column: colTok.val, Op: op, Values: vals}, nil
	}
	if neg {
		return model.SyncFilterNode{}, fmt.Errorf("字段 %s 后不支持 NOT 语法（仅支持 NOT IN / IS NOT NULL）", colTok.val)
	}
	if p.cur().kind != tokOp {
		return model.SyncFilterNode{}, fmt.Errorf("字段 %s 后期望比较运算符（=、!=、<>、<、<=、>、>=、IN、IS NULL）", colTok.val)
	}
	op := p.next().val
	v, err := p.parseVal()
	if err != nil {
		return model.SyncFilterNode{}, err
	}
	node := model.SyncFilterNode{Type: "cond", Column: colTok.val, Op: op, Value: v.Raw, ValueRaw: v.Value}
	if v.Kind == "var" {
		node.IsVar = true
		node.VarName = v.Raw
	}
	node.Values = []model.SyncFilterVal{v}
	return node, nil
}

func (p *parser) parseVal() (model.SyncFilterVal, error) {
	t := p.cur()
	switch t.kind {
	case tokString:
		p.next()
		return model.SyncFilterVal{Raw: t.val, Kind: "string", Value: t.val}, nil
	case tokNumber:
		p.next()
		if strings.Contains(t.val, ".") {
			f, err := strconv.ParseFloat(t.val, 64)
			if err != nil {
				return model.SyncFilterVal{}, fmt.Errorf("数字 %q 非法", t.val)
			}
			return model.SyncFilterVal{Raw: t.val, Kind: "number", Value: f}, nil
		}
		iv, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			return model.SyncFilterVal{}, fmt.Errorf("整数 %q 非法", t.val)
		}
		return model.SyncFilterVal{Raw: t.val, Kind: "number", Value: iv}, nil
	case tokVar:
		p.next()
		return model.SyncFilterVal{Raw: t.val, Kind: "var", Value: "${" + t.val + "}"}, nil
	case tokIdent:
		if strings.EqualFold(t.val, "TRUE") {
			p.next()
			return model.SyncFilterVal{Raw: "true", Kind: "bool", Value: true}, nil
		}
		if strings.EqualFold(t.val, "FALSE") {
			p.next()
			return model.SyncFilterVal{Raw: "false", Kind: "bool", Value: false}, nil
		}
		if p.peekNextKind() == tokLParen {
			return model.SyncFilterVal{}, fmt.Errorf("过滤条件不支持函数调用 %s(...)", t.val)
		}
		return model.SyncFilterVal{}, fmt.Errorf("位置 %d 值 %q 必须使用单引号包裹或为合法数字/布尔/占位符", t.pos, t.val)
	default:
		return model.SyncFilterVal{}, fmt.Errorf("位置 %d 缺少比较值", t.pos)
	}
}

func (p *parser) peekNextKind() tokKind {
	if p.pos+1 < len(p.toks) {
		return p.toks[p.pos+1].kind
	}
	return tokEOF
}

// ParseExpr parses a restricted filter expression (without leading WHERE) into a SyncFilterRule.
func ParseExpr(expr string) (*model.SyncFilterRule, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil, nil
	}
	if leadingWhereRE.MatchString(trimmed) {
		return nil, fmt.Errorf("请勿填写开头的 WHERE 关键字，直接输入条件表达式")
	}
	toks, err := tokenize(trimmed)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	tree, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.cur().kind != tokEOF {
		return nil, fmt.Errorf("位置 %d 存在多余内容 %q", p.cur().pos, p.cur().val)
	}
	rule := &model.SyncFilterRule{
		Version: 1,
		Mode:    "expr",
		Expr:    trimmed,
		Tree:    &tree,
	}
	rule.HasBizDatePlaceholder, rule.Columns = inspectTree(&tree)
	return rule, nil
}

// Normalize validates a rule (either builder tree or expr) and populates metadata.
func Normalize(rule *model.SyncFilterRule) (*model.SyncFilterRule, error) {
	if rule == nil {
		return nil, nil
	}
	if rule.Mode == "" {
		if rule.Tree != nil {
			rule.Mode = "builder"
		} else if strings.TrimSpace(rule.Expr) != "" {
			rule.Mode = "expr"
		}
	}
	if rule.Mode == "expr" || (rule.Tree == nil && strings.TrimSpace(rule.Expr) != "") {
		return ParseExpr(rule.Expr)
	}
	if rule.Tree == nil {
		return nil, nil
	}
	if err := validateNode(rule.Tree, 0); err != nil {
		return nil, err
	}
	out := *rule
	out.Version = 1
	out.Mode = "builder"
	out.HasBizDatePlaceholder, out.Columns = inspectTree(out.Tree)
	out.Expr = RenderExpr(out.Tree)
	return &out, nil
}

func validateNode(n *model.SyncFilterNode, depth int) error {
	if depth > 8 {
		return fmt.Errorf("过滤条件嵌套层级过深（最多 8 层）")
	}
	switch n.Type {
	case "group":
		op := strings.ToUpper(strings.TrimSpace(n.Op))
		if op != "AND" && op != "OR" {
			return fmt.Errorf("逻辑分组操作符必须是 AND 或 OR")
		}
		n.Op = op
		if len(n.Children) == 0 {
			return fmt.Errorf("逻辑分组至少包含一个条件")
		}
		for i := range n.Children {
			if err := validateNode(&n.Children[i], depth+1); err != nil {
				return err
			}
		}
		return nil
	case "cond":
		col := strings.TrimSpace(n.Column)
		if !identRE.MatchString(col) {
			return fmt.Errorf("过滤字段名 %q 非法", col)
		}
		n.Column = col
		op := strings.ToUpper(strings.TrimSpace(n.Op))
		switch op {
		case "IS NULL", "IS NOT NULL":
			n.Op = op
			return nil
		case "IN", "NOT IN":
			n.Op = op
			if len(n.Values) == 0 || len(n.Values) > 200 {
				return fmt.Errorf("字段 %s 的 %s 列表需包含 1..200 个值", col, op)
			}
			for i := range n.Values {
				if err := normalizeVal(&n.Values[i]); err != nil {
					return err
				}
			}
			return nil
		case "=", "!=", "<>", "<", "<=", ">", ">=":
			n.Op = op
			if len(n.Values) == 0 {
				if n.IsVar && n.VarName != "" {
					n.Values = []model.SyncFilterVal{{Raw: n.VarName, Kind: "var", Value: "${" + n.VarName + "}"}}
				} else {
					v := inferVal(n.Value)
					n.Values = []model.SyncFilterVal{v}
				}
			}
			if err := normalizeVal(&n.Values[0]); err != nil {
				return err
			}
			n.Value = n.Values[0].Raw
			n.ValueRaw = n.Values[0].Value
			n.IsVar = n.Values[0].Kind == "var"
			if n.IsVar {
				n.VarName = n.Values[0].Raw
			}
			return nil
		default:
			return fmt.Errorf("不支持的操作符 %q", n.Op)
		}
	default:
		return fmt.Errorf("未知过滤节点类型 %q", n.Type)
	}
}

func inferVal(raw string) model.SyncFilterVal {
	if m := varOnlyRE.FindStringSubmatch(strings.TrimSpace(raw)); m != nil {
		return model.SyncFilterVal{Raw: m[1], Kind: "var", Value: "${" + m[1] + "}"}
	}
	return model.SyncFilterVal{Raw: raw, Kind: "string", Value: raw}
}

func normalizeVal(v *model.SyncFilterVal) error {
	switch v.Kind {
	case "var":
		name := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(v.Raw, "${"), "}"))
		if !allowedVars[name] {
			return fmt.Errorf("不支持的过滤变量 ${%s}", name)
		}
		v.Raw = name
		v.Value = "${" + name + "}"
		return nil
	case "number":
		if strings.Contains(v.Raw, ".") {
			f, err := strconv.ParseFloat(v.Raw, 64)
			if err != nil {
				return fmt.Errorf("数字 %q 非法", v.Raw)
			}
			v.Value = f
		} else {
			iv, err := strconv.ParseInt(v.Raw, 10, 64)
			if err != nil {
				return fmt.Errorf("整数 %q 非法", v.Raw)
			}
			v.Value = iv
		}
		return nil
	case "bool":
		switch strings.ToLower(strings.TrimSpace(v.Raw)) {
		case "true", "1":
			v.Raw = "true"
			v.Value = true
		case "false", "0":
			v.Raw = "false"
			v.Value = false
		default:
			return fmt.Errorf("布尔值 %q 非法", v.Raw)
		}
		return nil
	case "string", "":
		v.Kind = "string"
		if m := varOnlyRE.FindStringSubmatch(strings.TrimSpace(v.Raw)); m != nil {
			if !allowedVars[m[1]] {
				return fmt.Errorf("不支持的过滤变量 ${%s}", m[1])
			}
			v.Kind = "var"
			v.Raw = m[1]
			v.Value = "${" + m[1] + "}"
			return nil
		}
		v.Value = v.Raw
		return nil
	default:
		return fmt.Errorf("不支持的值类型 %q", v.Kind)
	}
}

func inspectTree(n *model.SyncFilterNode) (bool, []string) {
	hasVar := false
	colSet := map[string]bool{}
	var walk func(*model.SyncFilterNode)
	walk = func(cur *model.SyncFilterNode) {
		if cur == nil {
			return
		}
		if cur.Type == "group" {
			for i := range cur.Children {
				walk(&cur.Children[i])
			}
			return
		}
		colSet[cur.Column] = true
		if cur.IsVar {
			hasVar = true
		}
		for _, v := range cur.Values {
			if v.Kind == "var" {
				hasVar = true
			}
		}
	}
	walk(n)
	cols := make([]string, 0, len(colSet))
	for c := range colSet {
		cols = append(cols, c)
	}
	sort.Strings(cols)
	return hasVar, cols
}

func RenderExpr(n *model.SyncFilterNode) string {
	if n == nil {
		return ""
	}
	if n.Type == "group" {
		parts := make([]string, 0, len(n.Children))
		for i := range n.Children {
			ch := &n.Children[i]
			s := RenderExpr(ch)
			if ch.Type == "group" && strings.ToUpper(ch.Op) != strings.ToUpper(n.Op) {
				s = "(" + s + ")"
			}
			parts = append(parts, s)
		}
		return strings.Join(parts, " "+strings.ToUpper(n.Op)+" ")
	}
	switch n.Op {
	case "IS NULL", "IS NOT NULL":
		return n.Column + " " + n.Op
	case "IN", "NOT IN":
		vs := make([]string, 0, len(n.Values))
		for _, v := range n.Values {
			vs = append(vs, formatVal(v))
		}
		return n.Column + " " + n.Op + " (" + strings.Join(vs, ", ") + ")"
	default:
		if len(n.Values) > 0 {
			return n.Column + " " + n.Op + " " + formatVal(n.Values[0])
		}
		if n.IsVar {
			return n.Column + " " + n.Op + " ${" + n.VarName + "}"
		}
		return n.Column + " " + n.Op + " '" + strings.ReplaceAll(n.Value, "'", "''") + "'"
	}
}

func formatVal(v model.SyncFilterVal) string {
	switch v.Kind {
	case "var":
		return "${" + v.Raw + "}"
	case "number", "bool":
		return v.Raw
	default:
		return "'" + strings.ReplaceAll(v.Raw, "'", "''") + "'"
	}
}

// ---------- Validation Against Source Schema & Dialect Compilation ----------

func isNumericType(t string) bool {
	l := strings.ToLower(t)
	return strings.Contains(l, "int") || strings.Contains(l, "decimal") || strings.Contains(l, "numeric") ||
		strings.Contains(l, "float") || strings.Contains(l, "double") || strings.Contains(l, "real") ||
		strings.Contains(l, "money") || strings.Contains(l, "number")
}

func isBoolType(t string) bool {
	l := strings.ToLower(t)
	return strings.Contains(l, "bool") || l == "bit"
}

func isDateOrTimeType(t string) bool {
	l := strings.ToLower(t)
	return strings.Contains(l, "date") || strings.Contains(l, "time")
}

func isTZType(t string) bool {
	l := strings.ToLower(t)
	return strings.Contains(l, "timestamptz") || strings.Contains(l, "with time zone") || strings.Contains(l, "datetimeoffset")
}

func isDateOnlyType(t string) bool {
	return strings.ToLower(strings.TrimSpace(t)) == "date"
}

func quoteIdent(family, col string) string {
	switch family {
	case model.FamilyMySQL:
		return "`" + strings.ReplaceAll(col, "`", "``") + "`"
	case model.FamilySQLServer:
		return "[" + strings.ReplaceAll(col, "]", "]]") + "]"
	default:
		return `"` + strings.ReplaceAll(col, `"`, `""`) + `"`
	}
}

func resolveVarValue(varName, colType string, rc model.RunContext) (any, error) {
	loc, err := time.LoadLocation(rc.Timezone)
	if err != nil {
		loc = time.UTC
	}
	switch varName {
	case "bizdate":
		return rc.BizDate, nil
	case "bizdate_compact", "bizdate_yyyymmdd":
		return rc.BizDateCompact, nil
	case "biz_start", "biz_end":
		raw := rc.BizStart
		if varName == "biz_end" {
			raw = rc.BizEnd
		}
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return nil, fmt.Errorf("无法解析业务日边界 %q: %w", raw, err)
		}
		if isDateOnlyType(colType) {
			return t.In(loc).Format("2006-01-02"), nil
		}
		if isTZType(colType) {
			return t.In(loc).Format(time.RFC3339), nil
		}
		// For naive timestamp/datetime/datetime2, use local midnight string.
		return t.In(loc).Format("2006-01-02 15:04:05"), nil
	case "logical_period":
		return rc.LogicalPeriod, nil
	case "period_start", "period_end":
		raw := rc.PeriodStart
		if varName == "period_end" {
			raw = rc.PeriodEnd
		}
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return nil, fmt.Errorf("无法解析逻辑周期边界 %q: %w", raw, err)
		}
		if isDateOnlyType(colType) {
			return t.In(loc).Format("2006-01-02"), nil
		}
		if isTZType(colType) {
			return t.In(loc).Format(time.RFC3339), nil
		}
		return t.In(loc).Format("2006-01-02 15:04:05"), nil
	default:
		return nil, fmt.Errorf("未知占位符 ${%s}", varName)
	}
}

func coerceLiteral(v model.SyncFilterVal, colName, colType string, rc model.RunContext) (any, error) {
	if v.Kind == "var" {
		if isNumericType(colType) && (v.Raw == "biz_start" || v.Raw == "biz_end" || v.Raw == "period_start" || v.Raw == "period_end") {
			return nil, fmt.Errorf("字段 %s（%s）为数值类型，不能与时间占位符 ${%s} 比较", colName, colType, v.Raw)
		}
		return resolveVarValue(v.Raw, colType, rc)
	}
	if colType == "" {
		return v.Value, nil
	}
	if isNumericType(colType) {
		if v.Kind == "number" {
			return v.Value, nil
		}
		if v.Kind == "string" {
			if strings.Contains(v.Raw, ".") {
				if f, err := strconv.ParseFloat(v.Raw, 64); err == nil {
					return f, nil
				}
			} else if iv, err := strconv.ParseInt(v.Raw, 10, 64); err == nil {
				return iv, nil
			}
		}
		return nil, fmt.Errorf("字段 %s（%s）需要数值比较值，收到 %q", colName, colType, v.Raw)
	}
	if isBoolType(colType) {
		if v.Kind == "bool" {
			return v.Value, nil
		}
		if v.Kind == "number" && (v.Raw == "0" || v.Raw == "1") {
			return v.Raw == "1", nil
		}
		if v.Kind == "string" {
			switch strings.ToLower(v.Raw) {
			case "true", "1":
				return true, nil
			case "false", "0":
				return false, nil
			}
		}
		return nil, fmt.Errorf("字段 %s（%s）需要布尔比较值，收到 %q", colName, colType, v.Raw)
	}
	if isDateOrTimeType(colType) && v.Kind == "number" {
		return nil, fmt.Errorf("字段 %s（%s）为日期/时间类型，不能直接与数字 %s 比较", colName, colType, v.Raw)
	}
	return v.Value, nil
}

// Compile validates a filter rule against source table columns and compiles it
// into a parameterized SQL fragment for both Go preview queries (native positional
// placeholders) and Python dlt runner (SQLAlchemy named parameters).
func Compile(rule *model.SyncFilterRule, cols []model.Column, family string, rc model.RunContext) (*model.CompiledSyncFilter, error) {
	if rule == nil {
		return nil, nil
	}
	norm, err := Normalize(rule)
	if err != nil {
		return nil, err
	}
	if norm == nil || norm.Tree == nil {
		return nil, nil
	}
	colMap := map[string]model.Column{}
	for _, c := range cols {
		colMap[strings.ToLower(c.Name)] = c
	}
	out := &model.CompiledSyncFilter{
		NamedArgs: map[string]any{},
		ArgTypes:  map[string]string{},
		Columns:   norm.Columns,
	}
	idx := 0
	var build func(n *model.SyncFilterNode, named bool) (string, string, error)
	build = func(n *model.SyncFilterNode, named bool) (string, string, error) {
		if n.Type == "group" {
			parts := make([]string, 0, len(n.Children))
			masked := make([]string, 0, len(n.Children))
			for i := range n.Children {
				s, ms, err := build(&n.Children[i], named)
				if err != nil {
					return "", "", err
				}
				if n.Children[i].Type == "group" {
					s = "(" + s + ")"
					ms = "(" + ms + ")"
				}
				parts = append(parts, s)
				masked = append(masked, ms)
			}
			sep := " " + n.Op + " "
			return strings.Join(parts, sep), strings.Join(masked, sep), nil
		}
		colMeta, ok := colMap[strings.ToLower(n.Column)]
		if len(cols) > 0 && !ok {
			return "", "", fmt.Errorf("过滤字段 %q 在源表中不存在", n.Column)
		}
		actualName := n.Column
		colType := ""
		if ok {
			actualName = colMeta.Name
			colType = colMeta.Type
		}
		qCol := quoteIdent(family, actualName)
		switch n.Op {
		case "IS NULL", "IS NOT NULL":
			return qCol + " " + n.Op, qCol + " " + n.Op, nil
		case "IN", "NOT IN":
			phs := make([]string, 0, len(n.Values))
			mphs := make([]string, 0, len(n.Values))
			for _, v := range n.Values {
				val, err := coerceLiteral(v, actualName, colType, rc)
				if err != nil {
					return "", "", err
				}
				if named {
					name := fmt.Sprintf("ads_f_%d", idx)
					out.NamedArgs[name] = val
					if colType != "" {
						out.ArgTypes[name] = colType
					}
					phs = append(phs, ":"+name)
					mphs = append(mphs, ":"+name)
				} else {
					out.Args = append(out.Args, val)
					phs = append(phs, positionalPlaceholder(family, idx+1))
					mphs = append(mphs, "***")
				}
				idx++
			}
			return qCol + " " + n.Op + " (" + strings.Join(phs, ", ") + ")", qCol + " " + n.Op + " (" + strings.Join(mphs, ", ") + ")", nil
		default:
			if len(n.Values) == 0 {
				return "", "", fmt.Errorf("字段 %s 缺少比较值", actualName)
			}
			val, err := coerceLiteral(n.Values[0], actualName, colType, rc)
			if err != nil {
				return "", "", err
			}
			var ph, mph string
			if named {
				name := fmt.Sprintf("ads_f_%d", idx)
				out.NamedArgs[name] = val
				if colType != "" {
					out.ArgTypes[name] = colType
				}
				ph = ":" + name
				mph = ":" + name
			} else {
				out.Args = append(out.Args, val)
				ph = positionalPlaceholder(family, idx+1)
				mph = "***"
			}
			idx++
			return qCol + " " + n.Op + " " + ph, qCol + " " + n.Op + " " + mph, nil
		}
	}
	namedSQL, maskedSQL, err := build(norm.Tree, true)
	if err != nil {
		return nil, err
	}
	out.SQL = namedSQL
	out.MaskedSQL = maskedSQL
	return out, nil
}

// CompileNative builds a dialect-native positional query fragment ($1 / ? / @p1) for Go drivers.
func CompileNative(rule *model.SyncFilterRule, cols []model.Column, family string, rc model.RunContext) (*model.CompiledSyncFilter, error) {
	if rule == nil {
		return nil, nil
	}
	norm, err := Normalize(rule)
	if err != nil {
		return nil, err
	}
	if norm == nil || norm.Tree == nil {
		return nil, nil
	}
	colMap := map[string]model.Column{}
	for _, c := range cols {
		colMap[strings.ToLower(c.Name)] = c
	}
	out := &model.CompiledSyncFilter{Columns: norm.Columns}
	idx := 0
	var build func(n *model.SyncFilterNode) (string, string, error)
	build = func(n *model.SyncFilterNode) (string, string, error) {
		if n.Type == "group" {
			parts := make([]string, 0, len(n.Children))
			masked := make([]string, 0, len(n.Children))
			for i := range n.Children {
				s, ms, err := build(&n.Children[i])
				if err != nil {
					return "", "", err
				}
				if n.Children[i].Type == "group" {
					s = "(" + s + ")"
					ms = "(" + ms + ")"
				}
				parts = append(parts, s)
				masked = append(masked, ms)
			}
			sep := " " + n.Op + " "
			return strings.Join(parts, sep), strings.Join(masked, sep), nil
		}
		colMeta, ok := colMap[strings.ToLower(n.Column)]
		if len(cols) > 0 && !ok {
			return "", "", fmt.Errorf("过滤字段 %q 在源表中不存在", n.Column)
		}
		actualName := n.Column
		colType := ""
		if ok {
			actualName = colMeta.Name
			colType = colMeta.Type
		}
		qCol := quoteIdent(family, actualName)
		switch n.Op {
		case "IS NULL", "IS NOT NULL":
			return qCol + " " + n.Op, qCol + " " + n.Op, nil
		case "IN", "NOT IN":
			phs := make([]string, 0, len(n.Values))
			mphs := make([]string, 0, len(n.Values))
			for _, v := range n.Values {
				val, err := coerceLiteral(v, actualName, colType, rc)
				if err != nil {
					return "", "", err
				}
				out.Args = append(out.Args, val)
				phs = append(phs, positionalPlaceholder(family, idx+1))
				mphs = append(mphs, "?")
				idx++
			}
			return qCol + " " + n.Op + " (" + strings.Join(phs, ", ") + ")", qCol + " " + n.Op + " (" + strings.Join(mphs, ", ") + ")", nil
		default:
			val, err := coerceLiteral(n.Values[0], actualName, colType, rc)
			if err != nil {
				return "", "", err
			}
			out.Args = append(out.Args, val)
			ph := positionalPlaceholder(family, idx+1)
			idx++
			return qCol + " " + n.Op + " " + ph, qCol + " " + n.Op + " ?", nil
		}
	}
	sqlText, maskedSQL, err := build(norm.Tree)
	if err != nil {
		return nil, err
	}
	out.SQL = sqlText
	out.MaskedSQL = maskedSQL
	return out, nil
}

func positionalPlaceholder(family string, n int) string {
	switch family {
	case model.FamilyMySQL:
		return "?"
	case model.FamilySQLServer:
		return fmt.Sprintf("@p%d", n)
	default:
		return fmt.Sprintf("$%d", n)
	}
}
