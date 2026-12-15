#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -x /usr/bin/python3 ]]; then
  PYTHON_BIN="/usr/bin/python3"
else
  PYTHON_BIN="python3"
fi
exec "${PYTHON_BIN}" "${SCRIPT_DIR}/run_e2e.py" "$@"
