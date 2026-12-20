#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/../.."
source dashboard/runtime.sh
for f in "$STACK_ENV" "$py" dashboard/frontend/dist/index.html dashboard/backend/main.py; do
 [[ -f "$f" ]] || { echo "Thiếu $f"; exit 1; }
done
docker info >/dev/null
echo "Dashboard http://127.0.0.1:18001/ui/"
exec "$py" -m uvicorn dashboard.frontend.serve:app --host 127.0.0.1 --port 18001 --workers 1
