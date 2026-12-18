#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
host=${SSH_HOST:?Укажите SSH_HOST для учебного сервера}
key=${SSH_KEY:-$HOME/.ssh/id_ed25519_team37}
tmp=$(mktemp -d)
trap 'ssh -S "$tmp/ssh" -O exit "$host" 2>/dev/null || true; rmdir "$tmp"' EXIT
ssh -i "$key" -M -S "$tmp/ssh" -fN -o ExitOnForwardFailure=yes \
    -L 127.0.0.1:18088:127.0.0.1:8088 "$host"
python3 superset.py "$@"
