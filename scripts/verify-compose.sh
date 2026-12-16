#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Give each run its own isolated services. Never remove the interactive demo's data.
project="mq-verify-$$-$(date +%s)"
function compose_check() {
  docker compose --project-name "$project" --profile verify "$@"
}
trap 'compose_check down -v --remove-orphans' EXIT
compose_check up -d --wait --wait-timeout 240 postgres mongo kafka artemis
compose_check run --no-deps --rm verify
