package scheduler

import (
	"testing"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestP1TrialUsesRequestedLogicalPeriod(t *testing.T) {
	tk := model.ScheduledTask{Name: "trial_hour", ScheduleMode: "cron", Cron: "15 * * * *", Timezone: "UTC"}
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	planned, pk, bd, err := resolveTrialPeriod(tk, "2026-12-25", "2026-12-25-08:00", now)
	if err != nil || pk != "2026-12-25-08:00" || bd != "2026-12-25" || planned.UTC().Format("15:04") != "08:15" {
		t.Fatalf("hourly trial period not used: planned=%s pk=%s bd=%s err=%v", planned, pk, bd, err)
	}
	if _, _, _, err := resolveTrialPeriod(tk, "2026-12-25", "2026-12-25-08:37", now); err == nil {
		t.Fatalf("non-hour logicalPeriod must be rejected")
	}
	if _, _, _, err := resolveTrialPeriod(tk, "2026-12-24", "2026-12-25-08:00", now); err == nil {
		t.Fatalf("conflicting bizDate must be rejected")
	}
	daily := model.ScheduledTask{Name: "trial_day", ScheduleMode: "cron", Cron: "0 2 * * *", Timezone: "Asia/Shanghai"}
	planned, pk, bd, err = resolveTrialPeriod(daily, "", "2026-12-25", time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC))
	if err != nil || pk != "2026-12-25" || bd != "2026-12-25" || planned.In(time.FixedZone("CST", 8*3600)).Format("2006-01-02") != "2026-12-25" {
		t.Fatalf("daily trial period wrong: planned=%s pk=%s bd=%s err=%v", planned, pk, bd, err)
	}
}
