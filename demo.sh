#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
report="${1:-demo-report.md}"
project="clickstream-check-$$-$RANDOM"
compose=(docker compose --project-name "$project")
cleanup() {
  local status=$?
  if (( status != 0 )); then
    "${compose[@]}" logs --tail=50 kafka postgres inference processor >&2 || true
  fi
  "${compose[@]}" down --volumes --remove-orphans >&2 || true
  exit "$status"
}
trap cleanup EXIT

"${compose[@]}" build inference >&2
"${compose[@]}" up -d --wait --wait-timeout 120 --no-build kafka postgres inference processor >&2

check() {
  "${compose[@]}" run --rm -T --no-deps processor python verify_pipeline.py "$@"
}

{
  printf '# Clickstream end-to-end replay\n\n'
  printf '| Phase | Kafka acknowledged | New rows | Rows for batch | Scored | Inference unavailable | E2E p50 ms | E2E p95 ms |\n'
  printf '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n'
  check healthy --sessions 100
  "${compose[@]}" restart processor >&2
  check healthy --sessions 100 --replay
  "${compose[@]}" stop inference >&2
  check outage --sessions 12 --state unavailable
  "${compose[@]}" up -d --no-build --wait --wait-timeout 90 inference >&2
  check recovery --sessions 12
  "${compose[@]}" run --rm -T --no-deps dashboard python verify_dashboard.py >&2
  printf '\nReplay waited for the consumer group offsets and verified that every original row was unchanged.\n'
  printf 'Purchase outcomes are stored without scoring. Inference outages store a null score.\n'
  printf 'Latency spans seeded event creation to database insertion and includes queuing.\n\n'
  printf '## Held-out synthetic model evaluation\n\n```json\n'
  "${compose[@]}" run --rm -T --no-deps inference python train_model.py
  printf '```\n'
} | tee "$report"
