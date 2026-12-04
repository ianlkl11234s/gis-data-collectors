#!/bin/bash
# road-excavation runner 的 cron 包裝（每 30 分鐘一次）：秒偏移 → flock -n → 記憶體上限 → nice／ionice → timeout → python。
# 設定都可用環境變數覆寫（寫在 crontab 該行前面），預設值見下方。
set -u
APP_DIR=${ROAD_EXCAVATION_APP_DIR:-/opt/road-excavation}
LOG=${ROAD_EXCAVATION_LOG:-/var/log/road-excavation/collect.log}
LOCK=${ROAD_EXCAVATION_LOCK:-/run/lock/road-excavation.lock}
OFFSET=${ROAD_EXCAVATION_SECOND_OFFSET:-35}        # 秒偏移：避開 :00 秒起跑的垃圾車／ship／isohe 與 fire119 的 :25
MEM_MODE=${ROAD_EXCAVATION_MEM_MODE:-systemd}      # systemd（cgroup MemoryMax，預設）| ulimit（位址空間上限）| off
MEM_MAX_MB=${ROAD_EXCAVATION_MEM_MAX_MB:-120}      # systemd 模式：實際記憶體上限，並禁用 swap（以 CI Linux 峰值 × 1.5 定案，見 README）
ULIMIT_VMEM_MB=${ROAD_EXCAVATION_ULIMIT_VMEM_MB:-600}
TIMEOUT_SEC=${ROAD_EXCAVATION_TIMEOUT_SEC:-300}

ts() { date '+%Y-%m-%d %H:%M:%S'; }
mkdir -p "$(dirname "$LOG")"
sleep "$OFFSET"
cd "$APP_DIR" || exit 1

cmd=(/usr/bin/nice -n 10 /usr/bin/ionice -c3 /usr/bin/timeout -k 15 "$TIMEOUT_SEC" /usr/bin/python3 "$APP_DIR/road_excavation_collect.py")
case "$MEM_MODE" in
  systemd)
    cmd=(/usr/bin/systemd-run --scope --quiet --collect -p "MemoryMax=${MEM_MAX_MB}M" -p MemorySwapMax=0 "${cmd[@]}") ;;
  ulimit)
    ulimit -v $((ULIMIT_VMEM_MB * 1024)) ;;
  off) ;;
  *) echo "$(ts) [ERROR] ROAD_EXCAVATION_MEM_MODE=$MEM_MODE 不認得" >> "$LOG"; exit 2 ;;
esac

/usr/bin/flock -n -E 75 "$LOCK" "${cmd[@]}" >> "$LOG" 2>&1
rc=$?
case $rc in
  75) echo "$(ts) [WARNING] 上一輪還在跑（flock 被占用），跳過本輪" >> "$LOG" ;;
  124|137) echo "$(ts) [WARNING] 本輪超過 ${TIMEOUT_SEC} 秒被 timeout 終止或被 OOM 砍（rc=$rc），下一輪會計一次逾時" >> "$LOG" ;;
esac
exit $rc
