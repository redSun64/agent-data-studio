#!/usr/bin/env bash
set -euo pipefail
rm -f /work/workflows.db /work/events.log /work/result.txt /work/worker1.log /work/worker2.log
workflows-sample start --db /work/workflows.db --out /work/result.txt

# Start worker 1, wait until step2 is in progress, then kill it abruptly.
workflows-sample worker --db /work/workflows.db --out /work/result.txt >/work/worker1.log 2>&1 &
pid1=$!
for i in $(seq 1 100); do
  if grep -q "step2-start" /work/events.log 2>/dev/null; then break; fi
  sleep 0.1
done
if ! grep -q "step2-start" /work/events.log 2>/dev/null; then
  echo "worker1 never reached step2" >&2
  kill -9 "$pid1" 2>/dev/null || true
  exit 1
fi
kill -9 "$pid1"
wait "$pid1" 2>/dev/null || true
echo "ABRUPT_KILL_AFTER_STEP2_START result_exists=$([ -f /work/result.txt ] && echo yes || echo no)"
if [ -f /work/result.txt ]; then
  echo "expected crash before workflow completion" >&2
  exit 1
fi

# Restart a brand new worker process over the same SQLite backend.
workflows-sample worker --db /work/workflows.db --out /work/result.txt >/work/worker2.log 2>&1 &
pid2=$!
for i in $(seq 1 200); do
  if [ -f /work/result.txt ]; then break; fi
  sleep 0.1
done
kill -9 "$pid2" 2>/dev/null || true
wait "$pid2" 2>/dev/null || true
if [ ! -f /work/result.txt ]; then
  echo "workflow did not complete after restart" >&2
  cat /work/worker2.log >&2
  exit 1
fi
cat /work/result.txt
echo "STEP1_COUNT=$(grep -c ' step1$' /work/events.log)"
echo "STEP2_START_COUNT=$(grep -c ' step2-start$' /work/events.log)"
grep -q '^result=1002$' /work/result.txt
[ "$(grep -c ' step1$' /work/events.log)" -eq 1 ]
echo "WORKFLOWS_RESTART_RECOVERY_OK"
