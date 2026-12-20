#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b STACK_ENV=.env.test4b MSYS_NO_PATHCONV=1 PYTHONUTF8=1
unset COMPOSE_PROFILES
v=dashboard/backend/.venv
py="$v/Scripts/python.exe"
[[ -e "$py" ]] || py="$v/bin/python"
case "${1:-}" in
  install)
    if [[ ! -e "$py" ]]; then
      if [[ -e .venv/Scripts/python.exe ]]; then .venv/Scripts/python.exe -m venv "$v"
      elif command -v python3 >/dev/null; then python3 -m venv "$v"
      else python -m venv "$v"; fi
    fi
    [[ ! -e "$v/Scripts/python.exe" ]] || py="$v/Scripts/python.exe"
    "$py" -m pip install -r dashboard/backend/requirements.txt;;
  test) "$py" -m unittest -v dashboard.backend.test_api;;
  verify) "$py" -m dashboard.backend.verify;;
  start)
    for f in .env.test4b demo/rebalancing.py scripts/uc04_controller.py scripts/uc05_distribution.py; do
      [[ -f "$f" ]] || { echo "Thiếu $f"; exit 1; }
    done
    docker info >/dev/null
    exec "$py" -m uvicorn dashboard.backend.main:app --host 127.0.0.1 --port 18001 --workers 1;;
  *) echo "bash dashboard/backend/run.sh {install|test|start|verify}"; exit 2;;
esac
