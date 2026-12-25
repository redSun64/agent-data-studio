package model

// RunContext captures the immutable scheduling/parameter snapshot shared across
// manual runs, trial runs, scheduled runs, retries, and backfills.
type RunContext struct {
	PlannedAt      string `json:"plannedAt"`
	Timezone       string `json:"timezone"`
	BizDate        string `json:"bizDate"`        // YYYY-MM-DD
	BizDateCompact string `json:"bizDateCompact"` // YYYYMMDD
	BizStart       string `json:"bizStart"`       // local 00:00:00 RFC3339 with offset
	BizEnd         string `json:"bizEnd"`         // next day local 00:00:00 RFC3339 with offset
	// LogicalPeriod is the canonical hour/day partition key (e.g.
	// 2026-12-25-08:00). PeriodStart/End are the actual data window used by
	// sync filters and dbt models; they are distinct from the business-day
	// window above so T-1 business dates can still consume an hourly partition.
	LogicalPeriod string            `json:"logicalPeriod,omitempty"`
	PeriodStart   string            `json:"periodStart,omitempty"`
	PeriodEnd     string            `json:"periodEnd,omitempty"`
	Params        map[string]string `json:"params,omitempty"`
}

// SyncFilterNode is either a logical group ("AND" / "OR") or a leaf predicate.
type SyncFilterNode struct {
	Type     string           `json:"type"` // group | cond
	Op       string           `json:"op"`   // AND | OR | = | != | <> | < | <= | > | >= | IN | NOT IN | IS NULL | IS NOT NULL
	Children []SyncFilterNode `json:"children,omitempty"`
	Column   string           `json:"column,omitempty"`
	Value    string           `json:"value,omitempty"`
	ValueRaw any              `json:"valueRaw,omitempty"`
	IsVar    bool             `json:"isVar,omitempty"`
	VarName  string           `json:"varName,omitempty"`
	Values   []SyncFilterVal  `json:"values,omitempty"`
}

type SyncFilterVal struct {
	Raw   string `json:"raw"`
	Kind  string `json:"kind"` // string | number | bool | var
	Value any    `json:"value,omitempty"`
}

// SyncFilterRule stores the structured, validated batch sync filter definition.
type SyncFilterRule struct {
	Version               int             `json:"version"`
	Mode                  string          `json:"mode"` // builder | expr
	Expr                  string          `json:"expr,omitempty"`
	Tree                  *SyncFilterNode `json:"tree,omitempty"`
	HasBizDatePlaceholder bool            `json:"hasBizDatePlaceholder,omitempty"`
	Columns               []string        `json:"columns,omitempty"`
}

// CompiledSyncFilter holds a parameterized SQL fragment and bound values.
type CompiledSyncFilter struct {
	SQL       string            `json:"sql"`
	NamedArgs map[string]any    `json:"namedArgs,omitempty"`
	ArgTypes  map[string]string `json:"argTypes,omitempty"`
	Args      []any             `json:"args,omitempty"`
	MaskedSQL string            `json:"maskedSql"`
	Columns   []string          `json:"columns,omitempty"`
}
