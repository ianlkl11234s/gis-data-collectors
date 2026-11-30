#!/usr/bin/env bash
# 安裝 taipower cron（idempotent：只替換自己的 BEGIN/END 區塊）。
set -euo pipefail

mkdir -p /var/log/taipower
tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT
crontab -l 2>/dev/null >"$tmp_file" || true
sed -i '/# ─── taipower cron BEGIN ───/,/# ─── taipower cron END ───/d' "$tmp_file"
cat >>"$tmp_file" <<'CRON'
# ─── taipower cron BEGIN ───
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
# 每 5 分（:01、:06、…、:56）一次 --all-due：power_taipower 10 分、nuclear_radiation 15 分、lightning_events 30 分，
# 依本地 state 判斷到期。分鐘避開 ship */10（:00）、isohe :08/:18/…、immigration :07、:13、:27；
# fire119 每分鐘都跑，無法避開（本 runner 每輪 3 個小請求，負載很小）。
1-59/5 * * * * cd /opt/taipower && set -a && . ./.env && set +a && /usr/bin/timeout -k 15 280 /usr/bin/nice -n 10 /usr/bin/python3 ./taipower_run.py --all-due >>/var/log/taipower/collect.log 2>&1
# 歸檔 03:29：錯開 ship 03:00、waste 03:05、isohe 03:10、immigration 03:15、cdc 03:20、moa 03:21、03:25、03:27、fire119 03:33。
# 歸檔與收集共用 lock：歸檔期間的收集輪次會 exit 3 跳過，下一輪補跑。
29 3 * * * cd /opt/taipower && set -a && . ./.env && set +a && /usr/bin/timeout -k 60 900 /usr/bin/python3 ./taipower_run.py --archive >>/var/log/taipower/archive.log 2>&1
# ─── taipower cron END ───
CRON
crontab "$tmp_file"
echo "✓ taipower cron 已安裝"
crontab -l | sed -n '/taipower cron BEGIN/,/taipower cron END/p'
