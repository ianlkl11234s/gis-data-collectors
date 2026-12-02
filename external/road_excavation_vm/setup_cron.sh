#!/usr/bin/env bash
# 安裝／更新 road-excavation 的 root crontab 區塊（每次都先備份現有 crontab）。
#   bash setup_cron.sh               收集＋歸檔＋第一天監測
#   bash setup_cron.sh --no-monitor  收集＋歸檔（關閉第一天監測）
#   bash setup_cron.sh --remove      整個區塊移除（回滾）
set -euo pipefail
MODE=${1:-}
tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT
crontab -l 2>/dev/null >"$tmp_file" || true
cp "$tmp_file" "/root/crontab.bak.$(date +%Y%m%d%H%M%S)"
sed -i '/# ─── road-excavation cron BEGIN ───/,/# ─── road-excavation cron END ───/d' "$tmp_file"
if [ "$MODE" != "--remove" ]; then
  {
    echo '# ─── road-excavation cron BEGIN ───'
    echo 'SHELL=/bin/bash'
    echo 'PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin'
    echo '# 每 30 分鐘（:23／:53）；run_road_excavation.sh 先 sleep 35 秒，再 flock -n、systemd-run MemoryMax、nice 10、ionice idle、timeout -k 15 300。'
    echo '# 不排 00:53、01:23（moa 00:53 起跑最長 55 分鐘）與 03:23（各收集器 03:00–03:37 歸檔）；runner 內另有略過時段（SKIP_WINDOWS）。'
    echo '23 0,2,4-23 * * * /opt/road-excavation/run_road_excavation.sh'
    echo '53 1-23 * * * /opt/road-excavation/run_road_excavation.sh'
    echo '# 歸檔 03:31（避開 03:00/05/10/15/20/21/25/27/29/33/37）'
    echo '31 3 * * * cd /opt/road-excavation && /usr/bin/nice -n 10 /usr/bin/python3 ./archive_road_excavation.py >> /var/log/road-excavation/archive.log 2>&1'
    if [ "$MODE" != "--no-monitor" ]; then
      echo '# 第一天監測（一天後用 setup_cron.sh --no-monitor 關閉）'
      echo '* * * * * sleep 50; /opt/road-excavation/vmstat_monitor.sh'
    fi
    echo '# ─── road-excavation cron END ───'
  } >>"$tmp_file"
fi
crontab "$tmp_file"
echo "road-excavation cron 已更新（模式：${MODE:-預設}）；舊 crontab 備份在 /root/crontab.bak.*"
