package cdc

import (
	"fmt"
)

type Distribution string

const (
	DistAppend      Distribution = "append"
	DistMixed       Distribution = "mixed"
	DistUpdateHeavy Distribution = "update"
)

type GenConfig struct {
	Seed             int64        `json:"seed"`
	InitialRows      int64        `json:"initialRows"`
	Partitions       int          `json:"partitions"`
	Distribution     Distribution `json:"distribution"`
	HotspotRatio     float64      `json:"hotspotRatio"`     // fraction of update/delete events aimed at hot keys
	HotKeyFraction   float64      `json:"hotKeyFraction"`   // fraction of initial key space treated as hot (concentrated in p0)
	RegionMoveRatio  float64      `json:"regionMoveRatio"`  // fraction of updates that move partition (cross-partition update)
}

type rng struct {
	state uint64
}

func newRNG(seed int64) *rng {
	s := uint64(seed)*6364136223846793005 + 1442695040888963407
	if s == 0 {
		s = 0x9e3779b97f4a7c15
	}
	return &rng{state: s}
}

// xorshift64* is used directly (rather than math/rand) so generated sequences
// stay identical across Go versions and toolchains.
func (r *rng) next() uint64 {
	x := r.state
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	r.state = x
	return x * 2685821657736338717
}

func (r *rng) float64() float64 {
	return float64(r.next()>>11) / float64(1<<53)
}

func (r *rng) intn(n int64) int64 {
	if n <= 0 {
		return 0
	}
	return int64(r.next() % uint64(n))
}

func (r *rng) pick(vals []string) string { return vals[r.intn(int64(len(vals)))] }

type Generator struct {
	cfg      GenConfig
	rng      *rng
	nextKey  int64
	hotKeys  []int64
}

func NewGenerator(cfg GenConfig) *Generator {
	if cfg.Partitions <= 0 {
		cfg.Partitions = 8
	}
	if cfg.HotspotRatio <= 0 {
		cfg.HotspotRatio = 0.8
	}
	if cfg.HotKeyFraction <= 0 {
		cfg.HotKeyFraction = 0.01
	}
	if cfg.RegionMoveRatio <= 0 {
		cfg.RegionMoveRatio = 0.02
	}
	g := &Generator{cfg: cfg, rng: newRNG(cfg.Seed), nextKey: cfg.InitialRows}
	hotCount := int64(float64(cfg.InitialRows) * cfg.HotKeyFraction)
	if hotCount < 1 {
		hotCount = 1
	}
	if cfg.InitialRows > 0 && hotCount > cfg.InitialRows {
		hotCount = cfg.InitialRows
	}
	// Hot keys are step-aligned so they concentrate in partition p0.
	for k := int64(0); k < hotCount; k++ {
		id := 1 + k*int64(cfg.Partitions)
		if id > cfg.InitialRows {
			break
		}
		g.hotKeys = append(g.hotKeys, id)
	}
	if len(g.hotKeys) == 0 && cfg.InitialRows > 0 {
		g.hotKeys = append(g.hotKeys, 1)
	}
	return g
}

func InitialRow(i int64, partitions int) Row {
	if partitions <= 0 {
		partitions = 8
	}
	status := "paid"
	if i%5 == 0 {
		status = "canceled"
		if i%10 == 0 {
			status = "refunded"
		}
	}
	return Row{
		"region": fmt.Sprintf("p%d", (i-1)%int64(partitions)),
		"amount": (i*37 + 11) % 100000,
		"status": status,
		"note":   fmt.Sprintf("n-%d", i),
	}
}

func (g *Generator) stillExists(key int64) bool { return key >= 1 && key <= g.nextKey }

func (g *Generator) pickKey() int64 {
	if g.cfg.InitialRows <= 0 {
		return 0
	}
	if len(g.hotKeys) > 0 && g.rng.float64() < g.cfg.HotspotRatio {
		return g.hotKeys[g.rng.intn(int64(len(g.hotKeys)))]
	}
	maxKey := g.nextKey
	if maxKey < 1 {
		maxKey = 1
	}
	return 1 + g.rng.intn(maxKey)
}

// Accept commits an event that was actually sent to the pipeline. Insert keys
// are allocated only after acceptance so dropped events leave no gaps.
func (g *Generator) Accept(ev Event) {
	if ev.Op == OpInsert && ev.PK > g.nextKey {
		g.nextKey = ev.PK
	}
}

// Next returns the next event with Seq left at 0; the caller assigns a
// contiguous sequence only if the event is accepted (fixed-rate generators may
// drop events under backpressure).
func (g *Generator) Next() Event {
	ev := Event{Stream: "bench", Op: OpInsert}
	roll := g.rng.intn(100)
	var op string
	switch g.cfg.Distribution {
	case DistAppend:
		op = OpInsert
	case DistUpdateHeavy:
		switch {
		case roll < 10:
			op = OpInsert
		case roll < 90:
			op = OpUpdate
		default:
			op = OpDelete
		}
	default:
		switch {
		case roll < 60:
			op = OpInsert
		case roll < 90:
			op = OpUpdate
		default:
			op = OpDelete
		}
	}
	if op == OpInsert {
		// Allocate the key only when the caller confirms the event was accepted;
		// dropped events under backpressure must not create key gaps.
		key := g.nextKey + 1
		region := fmt.Sprintf("p%d", g.rng.intn(int64(g.cfg.Partitions)))
		status := g.rng.pick([]string{"paid", "paid", "paid", "canceled", "refunded"})
		ev.Op = OpInsert
		ev.PK = key
		ev.Set = map[string]any{
			"region": region,
			"amount": g.rng.intn(100000),
			"status": status,
			"note":   fmt.Sprintf("n-%d", key),
		}
		return ev
	}
	key := g.pickKey()
	if key == 0 {
		key = 1
	}
	ev.PK = key
	if op == OpDelete {
		ev.Op = OpDelete
		return ev
	}
	ev.Op = OpUpdate
	set := map[string]any{}
	var nulls []string
	if g.rng.float64() < g.cfg.RegionMoveRatio {
		set["region"] = fmt.Sprintf("p%d", g.rng.intn(int64(g.cfg.Partitions)))
	}
	sub := g.rng.intn(100)
	switch {
	case sub < 35:
		set["amount"] = g.rng.intn(100000)
	case sub < 55:
		set["status"] = g.rng.pick([]string{"paid", "canceled", "refunded"})
	case sub < 72:
		if g.rng.float64() < 0.5 {
			nulls = append(nulls, "note")
		} else {
			set["note"] = fmt.Sprintf("u-%d", g.rng.next()%1000000000+1)
		}
	case sub < 90:
		set["amount"] = g.rng.intn(100000)
		set["status"] = g.rng.pick([]string{"paid", "canceled", "refunded"})
	default:
		set["amount"] = g.rng.intn(100000)
		set["status"] = g.rng.pick([]string{"paid", "canceled", "refunded"})
		if g.rng.float64() < 0.5 {
			set["note"] = fmt.Sprintf("u-%d", g.rng.next()%1000000000+1)
		} else {
			nulls = append(nulls, "note")
		}
	}
	if len(set) == 0 && len(nulls) == 0 {
		set["amount"] = g.rng.intn(100000)
	}
	ev.Set = set
	ev.Null = nulls
	return ev
}
