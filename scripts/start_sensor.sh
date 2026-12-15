#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

cd "$PROJECT_DIR"
if [ -f ".venv/bin/activate" ]; then
    source ".venv/bin/activate"
fi

exec python3 scripts/start_sensor.py "$@"
