#!/usr/bin/env bash
# 安裝 taichung-microsensors cron（idempotent：只替換自己的 BEGIN/END 區塊；每次先備份現有 crontab）。
set -euo pipefail

mkdir -p /var/log/taichung-microsensors
tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT
crontab -l 2>/dev/null >"$tmp_file" || true
cp "$tmp_file" "/root/crontab.bak.$(date +%Y%m%d%H%M%S)"
sed -i '/# ─── taichung-microsensors cron BEGIN ───/,/# ─── taichung-microsensors cron END ───/d' "$tmp_file"
cat >>"$tmp_file" <<'CRON'
# ─── taichung-microsensors cron BEGIN ───
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
# 每 10 分（:05／:15／…／:55）一次 --all-due（間隔取 config.TAICHUNG_MICROSENSORS_INTERVAL）。
# :x5 避開 ship */10（:x0）、isohe :x8、wra :x9、taipower :01/:06/…（:x1／:x6）、waste */2（偶數分）、
# immigration :07、tw-live :27、road-excavation :23／:53；與 er-hospital（:02／:17／:32／:47）也錯開。
5-59/10 * * * * /opt/taichung-microsensors/run_taichung_microsensors.sh --all-due
# 歸檔 03:39：避開已占用的 03:00/05/10/15/20/21/27/29/31/33/37/41（及 03:25）。
# 歸檔與收集共用 runner lock：歸檔期間的收集輪次會 exit 3 跳過，下一輪補跑。
39 3 * * * cd /opt/taichung-microsensors && set -a && . ./.env && set +a && /usr/bin/timeout -k 60 900 /usr/bin/nice -n 10 /usr/bin/python3 ./taichung_microsensors_run.py --archive >>/var/log/taichung-microsensors/archive.log 2>&1
# ─── taichung-microsensors cron END ───
CRON
crontab "$tmp_file"
echo "✓ taichung-microsensors cron 已安裝（舊 crontab 備份在 /root/crontab.bak.*）"
crontab -l | sed -n '/taichung-microsensors cron BEGIN/,/taichung-microsensors cron END/p'
