#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")"

for interpreter in .venv/bin/python python3 python python3.12 python3.11 python3.10 python3.13 python3.14; do
    if command -v "$interpreter" >/dev/null 2>&1 &&
        "$interpreter" -c 'import sys; sys.exit(sys.version_info < (3, 10))' >/dev/null 2>&1; then
        exec "$interpreter" creatorhub.py "$@"
    fi
done

echo "[CreatorHub] 需要先安装 Python 3.10+。" >&2
exit 1
