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
# 運動賽事每日管線 05:13（2–6 分鐘、VM 峰值約 135 MB；MemoryMax 250M、timeout 1800s、flock 單例）
# 05:13：各 app 歸檔 03:00–03:45 已結束；freeway tdcs 06:11 起（到約 08:40）會把 MemAvailable 壓到 240–285 MB，避開它
13 5 * * * /opt/activity-sports/run_activity_sports.sh daily
# 集會與活動 05:34、16:34（約 1 分鐘；避開 06:11 起的 freeway tdcs）
34 5,16 * * * /opt/activity-sports/run_activity_sports.sh gatherings
# 每週一 09:00：地點字典備份到 S3，接著待查通知（頻道與 token 都有值才發 Slack，否則只寫 log）
0 9 * * 1 /opt/activity-sports/run_activity_sports.sh weekly
# ─── activity-sports cron END ───
CRON
crontab "$tmp_file"
echo "✓ activity-sports cron 已安裝（舊 crontab 備份在 $BAK）"
crontab -l | sed -n '/activity-sports cron BEGIN/,/activity-sports cron END/p'
