#!/usr/bin/env bash
# 安裝 wra cron（idempotent：只替換自己的 BEGIN/END 區塊）。
set -euo pipefail

mkdir -p /var/log/wra
tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT
crontab -l 2>/dev/null >"$tmp_file" || true
sed -i '/# ─── wra cron BEGIN ───/,/# ─── wra cron END ───/d' "$tmp_file"
cat >>"$tmp_file" <<'CRON'
# ─── wra cron BEGIN ───
SHELL=/bin/bash
PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
# 每 10 分（:09、:19、…、:59）一次 --all-due：river_water_level 10 分、groundwater_level／water_reservoir 60 分。
# 分鐘全是奇數、非 x8：避開 waste */2、ship */10、isohe :x8、immigration :07、:13、:27、taipower :x1／:x6。
9-59/10 * * * * cd /opt/wra && set -a && . ./.env && set +a && /usr/bin/timeout -k 15 540 /usr/bin/nice -n 10 /usr/bin/python3 ./wra_run.py --all-due >>/var/log/wra/collect.log 2>&1
# 每日兩支固定 10:43、16:43 各跑一次（官方 09:30 前更新；第二次補上游晚更新或第一次失敗；寫入皆去重）。
43 10,16 * * * cd /opt/wra && set -a && . ./.env && set +a && /usr/bin/timeout -k 15 540 /usr/bin/nice -n 10 /usr/bin/python3 ./wra_run.py water_reservoir_daily_ops wra_drought_alert >>/var/log/wra/collect.log 2>&1
# 歸檔 03:37：錯開 ship 03:00、waste 03:05、isohe 03:10、immigration 03:15、cdc 03:20、moa 03:21、03:25、03:27、taipower 03:29、fire119 03:33。
37 3 * * * cd /opt/wra && set -a && . ./.env && set +a && /usr/bin/timeout -k 60 900 /usr/bin/python3 ./wra_run.py --archive >>/var/log/wra/archive.log 2>&1
# ─── wra cron END ───
CRON
crontab "$tmp_file"
echo "✓ wra cron 已安裝"
crontab -l | sed -n '/wra cron BEGIN/,/wra cron END/p'
