package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLosslessAccountingAndPhaseBoundary(t *testing.T) {
	var b benchRun
	b.writer.scheduledByPhase[phasePure] = 10
	b.writer.acceptedByPhase[phasePure] = 10
	b.writer.retryByPhase[phasePure] = 3
	b.writer.pausedNsByPhase[phasePure] = int64(2 * time.Millisecond)
	b.writer.persistedByPhase[phasePure] = 10
	b.writer.appliedByPhase[phasePure] = 10
	b.writer.publishedByPhase[phasePure] = 10
	f := benchFlags{rate: 10, batchRows: 1, publishInterval: time.Second}
	// One blocked admission finishes after the timed window.
	w := makePhaseWindow("pure_write", time.Second, f, writerSnap{}, writerSnap{acceptedTotal: 9}, &b, phasePure, true, 0)
	if w.SendPerSec != 9 || w.AcceptedEvents != 10 || w.RetryAttempts != 3 || w.BackpressurePausedMs != 2 || w.ThroughputTargetMet {
		t.Fatal(w)
	}
	if a := buildPhaseAccounting(f, b.writer.snapshot(), true, false, nil); len(a) != 1 || !a[0].ConsistencyOK {
		t.Fatal(a)
	}
}

func TestRejectionFailsCapacityButNotReconciliation(t *testing.T) {
	var b benchRun
	b.writer.scheduledByPhase[phasePure] = 101
	b.writer.acceptedByPhase[phasePure] = 100
	b.writer.rejectedByPhase[phasePure] = 1
	b.writer.persistedByPhase[phasePure] = 100
	b.writer.appliedByPhase[phasePure] = 100
	b.writer.publishedByPhase[phasePure] = 100
	f := benchFlags{rate: 100, publishInterval: time.Second}
	w := makePhaseWindow("pure_write", time.Second, f, writerSnap{}, writerSnap{acceptedTotal: 100, publishedTotal: 100}, &b, phasePure, true, 0)
	if w.ThroughputTargetMet || w.RejectedEvents != 1 {
		t.Fatal(w)
	}
	if a := buildPhaseAccounting(f, b.writer.snapshot(), true, false, nil); len(a) != 1 || !a[0].ConsistencyOK {
		t.Fatal(a)
	}
	b.writer.rejectedByPhase[phasePure] = 0
	if buildPhaseAccounting(f, b.writer.snapshot(), true, false, nil)[0].ConsistencyOK {
		t.Fatal("missing rejection not detected")
	}
}

func TestFreshRequiresOwnDirectory(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "keep")
	if err := os.WriteFile(p, []byte("ok"), 0600); err != nil {
		t.Fatal(err)
	}
	if runBench([]string{"--dir", dir, "--fresh"}) != 2 {
		t.Fatal("unexpected overwrite")
	}
	if _, err := os.Stat(p); err != nil {
		t.Fatal(err)
	}
}
