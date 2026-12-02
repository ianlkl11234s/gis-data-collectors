#!/usr/bin/env bash
# 安裝 freeway_tisv cron（idempotent：只替換自己的 BEGIN/END 區塊）。
set -euo pipefail
mkdir -p /var/log/freeway-tisv
SRC=$(cd "$(dirname "$0")" && pwd)
tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT
crontab -l 2>/dev/null >"$tmp_file" || true
cp "$tmp_file" "/root/crontab.bak.$(date +%Y%m%d%H%M)"
sed -i '/# ─── freeway_tisv cron BEGIN ───/,/# ─── freeway_tisv cron END ───/d' "$tmp_file"
cat "$SRC/crontab.example" >>"$tmp_file"
crontab "$tmp_file"
echo "✓ freeway_tisv cron 已安裝"
crontab -l | sed -n '/freeway_tisv cron BEGIN/,/freeway_tisv cron END/p'
