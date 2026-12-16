#!/usr/bin/env bash
# 安裝 activity-sports cron（idempotent：只替換自己的 BEGIN/END 區塊；每次先備份現有 crontab）。
# 不加 SHELL／PATH 行（會影響之後別人附加的行）；包裝腳本內全用絕對路徑。
set -euo pipefail

BAK=${ACTIVITY_CRON_BACKUP:-/root/crontab.bak.$(date +%Y%m%d%H%M%S)_activity}
tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT
crontab -l 2>/dev/null >"$tmp_file" || true
cp "$tmp_file" "$BAK"
sed -i '/# ─── activity-sports cron BEGIN ───/,/# ─── activity-sports cron END ───/d' "$tmp_file"
cat >>"$tmp_file" <<'CRON'
# ─── activity-sports cron BEGIN ───
# 運動賽事每日管線 06:30（約 5 分鐘、峰值約 200 MB；MemoryMax 250M、timeout 1800s、flock 單例）
30 6 * * * /opt/activity-sports/run_activity_sports.sh daily
# 地點字典待查通知 每週一 09:00（ACTIVITY_SLACK_CHANNEL 與 SLACK_BOT_TOKEN 都有值才發 Slack，否則只寫 log）
0 9 * * 1 /opt/activity-sports/run_activity_sports.sh weekly
# ─── activity-sports cron END ───
CRON
crontab "$tmp_file"
echo "✓ activity-sports cron 已安裝（舊 crontab 備份在 $BAK）"
crontab -l | sed -n '/activity-sports cron BEGIN/,/activity-sports cron END/p'
