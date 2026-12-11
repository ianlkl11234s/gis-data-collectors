#!/bin/bash
# taichung-microsensors runner 的 cron 包裝：記憶體上限 → nice／ionice → timeout → python。
# 比照 road_excavation_vm/run_road_excavation.sh；單例鎖在 runner 內（flock，搶不到 exit 3），這裡不重複。
# 設定都可用環境變數覆寫（寫在 crontab 該行前面），預設值見下方。
APP_DIR=${TAICHUNG_VM_WRAP_APP_DIR:-/opt/taichung-microsensors}

ts() { date '+%Y-%m-%d %H:%M:%S'; }
# 先載入環境檔再算預設值，這樣 TAICHUNG_VM_MEM_MAX_MB 等覆寫寫在環境檔也有效（crontab 行內覆寫同樣有效）。
# 環境檔載入期間不開 set -u（值含未跳脫的 $ 時不要讓包裝在 log 還沒寫就死掉）。
cd "$APP_DIR" || exit 1
set -a; . "$APP_DIR/.env"; set +a
set -u
LOG=${TAICHUNG_VM_LOG:-/var/log/taichung-microsensors/collect.log}
MEM_MODE=${TAICHUNG_VM_MEM_MODE:-systemd}      # systemd（cgroup MemoryMax，預設）| ulimit（位址空間上限）| off
MEM_MAX_MB=${TAICHUNG_VM_MEM_MAX_MB:-200}      # systemd 模式：整個 scope（runner＋子行程）的實際記憶體上限，並禁用 swap
ULIMIT_VMEM_MB=${TAICHUNG_VM_ULIMIT_VMEM_MB:-700}
TIMEOUT_SEC=${TAICHUNG_VM_TIMEOUT_SEC:-280}
mkdir -p "$(dirname "$LOG")"

cmd=(/usr/bin/nice -n 10 /usr/bin/ionice -c3 /usr/bin/timeout -k 15 "$TIMEOUT_SEC" /usr/bin/python3 "$APP_DIR/taichung_microsensors_run.py" "$@")
case "$MEM_MODE" in
  systemd)
    if command -v systemd-run >/dev/null 2>&1; then
      cmd=(/usr/bin/systemd-run --scope --quiet --collect -p "MemoryMax=${MEM_MAX_MB}M" -p MemorySwapMax=0 "${cmd[@]}")
    else
      echo "$(ts) [WARNING] 找不到 systemd-run，未套記憶體上限（可改 TAICHUNG_VM_MEM_MODE=ulimit）" >> "$LOG"
    fi ;;
  ulimit)
    ulimit -v $((ULIMIT_VMEM_MB * 1024)) ;;
  off) ;;
  *) echo "$(ts) [ERROR] TAICHUNG_VM_MEM_MODE=$MEM_MODE 不認得" >> "$LOG"; exit 2 ;;
esac

"${cmd[@]}" >> "$LOG" 2>&1
rc=$?
case $rc in
  124|137) echo "$(ts) [WARNING] 本輪超過 ${TIMEOUT_SEC} 秒被 timeout 終止或被 OOM 砍（rc=$rc）" >> "$LOG" ;;
esac
exit $rc
