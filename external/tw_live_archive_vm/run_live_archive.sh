#!/bin/bash
# tw-live-archive runner 的 cron 包裝：用法 run_live_archive.sh <source> [秒偏移]
# 秒偏移 → 每個來源各自的 flock -n → 記憶體上限 → nice／ionice → timeout → python。
# 每個來源一把鎖：office_queues 的間隔請求不會擋住 1 分鐘一次的 tymc_trains。
set -u
SRC=${1:?用法: run_live_archive.sh <source> [秒偏移]}
OFFSET=${2:-0}
case "$SRC" in
  tpe_flights|tymc_trains|wra_catchment_rain|office_queues|yushan_trails|wra_river_alert_levels) ;;
  *) echo "不認得的來源：$SRC" >&2; exit 2 ;;
esac
APP_DIR=${TW_LIVE_ARCHIVE_APP_DIR:-/opt/tw-live-archive}
LOG=${TW_LIVE_ARCHIVE_LOG:-/var/log/tw-live-archive/collect.log}
LOCK=${TW_LIVE_ARCHIVE_LOCK_DIR:-/run/lock}/tw-live-archive-$SRC.lock
MEM_MODE=${TW_LIVE_ARCHIVE_MEM_MODE:-systemd}      # systemd（cgroup MemoryMax，預設）| ulimit | off
MEM_MAX_MB=${TW_LIVE_ARCHIVE_MEM_MAX_MB:-100}      # 峰值實測見 README；VM 忙時可用不到 300 MB
ULIMIT_VMEM_MB=${TW_LIVE_ARCHIVE_ULIMIT_VMEM_MB:-500}
case "$SRC" in
  tymc_trains) TIMEOUT_SEC=${TW_LIVE_ARCHIVE_TIMEOUT_SEC:-45} ;;      # 每分鐘一次，不可拖過下一輪
  office_queues) TIMEOUT_SEC=${TW_LIVE_ARCHIVE_TIMEOUT_SEC:-240} ;;
  # 水利署 3 份：每份最壞 3×90+3+8=281 秒，全慢要 843 秒；cron 每 6 小時，不怕重疊。
  # 整輪預算 840 秒（live_archive.py RUN_BUDGET_S）在這之前自己收尾，確保 state／heartbeat 寫得出來
  wra_catchment_rain) TIMEOUT_SEC=${TW_LIVE_ARCHIVE_TIMEOUT_SEC:-900} ;;
  *) TIMEOUT_SEC=${TW_LIVE_ARCHIVE_TIMEOUT_SEC:-280} ;;
esac

ts() { date '+%Y-%m-%d %H:%M:%S'; }
mkdir -p "$(dirname "$LOG")"
[ "$OFFSET" -gt 0 ] && sleep "$OFFSET"
cd "$APP_DIR" || exit 1

cmd=(/usr/bin/nice -n 10 /usr/bin/ionice -c3 /usr/bin/timeout -k 10 "$TIMEOUT_SEC" /usr/bin/python3 "$APP_DIR/live_archive.py" "$SRC")
case "$MEM_MODE" in
  systemd)
    cmd=(/usr/bin/systemd-run --scope --quiet --collect -p "MemoryMax=${MEM_MAX_MB}M" -p MemorySwapMax=0 "${cmd[@]}") ;;
  ulimit)
    ulimit -v $((ULIMIT_VMEM_MB * 1024)) ;;
  off) ;;
  *) echo "$(ts) [ERROR] $SRC: FAILED: TW_LIVE_ARCHIVE_MEM_MODE=$MEM_MODE 不認得" >> "$LOG"; exit 2 ;;
esac

/usr/bin/flock -n -E 75 "$LOCK" "${cmd[@]}" >> "$LOG" 2>&1
rc=$?
case $rc in
  75) echo "$(ts) [WARNING] $SRC: 上一輪還在跑（flock 被占用），跳過本輪" >> "$LOG" ;;
  124|137) echo "$(ts) [ERROR] $SRC: FAILED: 超過 ${TIMEOUT_SEC} 秒被 timeout 終止或被 OOM 砍（rc=$rc）" >> "$LOG" ;;
esac
exit $rc
