#!/usr/bin/env bash
# Full local check, identical to CI: lint, strict typecheck, tests with coverage gate.
set -euo pipefail
cd "$(dirname "$0")/.."
ruff check .
mypy
pytest -q --cov=dagcache --cov-fail-under=90 "$@"
