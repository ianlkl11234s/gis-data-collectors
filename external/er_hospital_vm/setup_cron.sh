#!/usr/bin/env bash
# 安裝 er-hospital cron（idempotent：只替換自己的 BEGIN/END 區塊；每次先備份現有 crontab）。
set -euo pipefail

mkdir -p /var/log/er-hospital
tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT
crontab -l 2>/dev/null >"$tmp_file" || true
cp "$tmp_file" "/root/crontab.bak.$(date +%Y%m%d%H%M%S)"
sed -i '/# ─── er-hospital cron BEGIN ───/,/# ─── er-hospital cron END ───/d' "$tmp_file"
cat >>"$tmp_file" <<'CRON'
# ─── er-hospital cron BEGIN ───
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
# 每 15 分（:02／:17／:32／:47）一次 --all-due（間隔取 config.ER_HOSPITAL_REALTIME_INTERVAL）。
# 避開 ship */10（:x0）、isohe :x8、wra :x9、taipower :01/:06/…、immigration :07、tw-live :27、road-excavation :23／:53；
# waste */2 與 fire119 每分鐘無法完全避開（本 runner 很輕；:02／:32 與 waste 同分鐘）。
# 來源整點更新，:02 抓得到新值。
2,17,32,47 * * * * /opt/er-hospital/run_er_hospital.sh --all-due
# 歸檔 03:35：避開已占用的 03:00/05/10/15/20/21/27/29/31/33/37/41（及 03:25）。
# 歸檔與收集共用 runner lock：歸檔期間的收集輪次會 exit 3 跳過，下一輪補跑。
35 3 * * * cd /opt/er-hospital && set -a && . ./.env && set +a && /usr/bin/timeout -k 60 900 /usr/bin/nice -n 10 /usr/bin/python3 ./er_hospital_run.py --archive >>/var/log/er-hospital/archive.log 2>&1
# ─── er-hospital cron END ───
CRON
crontab "$tmp_file"
echo "✓ er-hospital cron 已安裝（舊 crontab 備份在 /root/crontab.bak.*）"
crontab -l | sed -n '/er-hospital cron BEGIN/,/er-hospital cron END/p'
