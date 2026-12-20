#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME=nt132-kafka-test-4b STACK_ENV=.env.test4b MSYS_NO_PATHCONV=1 PYTHONUTF8=1
unset COMPOSE_PROFILES
py=dashboard/backend/.venv/Scripts/python.exe
[[ -f "$py" ]] || py=dashboard/backend/.venv/bin/python
for f in .env.test4b "$py" dashboard/frontend/dist/index.html dashboard/backend/main.py; do
 [[ -f "$f" ]] || { echo "Thiếu $f"; exit 1; }
done
docker info >/dev/null
echo "Dashboard http://127.0.0.1:18001/ui/"
exec "$py" -m uvicorn dashboard.frontend.serve:app --host 127.0.0.1 --port 18001 --workers 1
