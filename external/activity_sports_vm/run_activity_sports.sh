#!/bin/bash
# activity-sports 的 cron 包裝：單例鎖 → 記憶體門檻 → 記憶體上限 → nice／ionice → timeout → python。
#
#   run_activity_sports.sh daily                # 運動賽事每日管線（--skip-offline-address；不打 Google）＋本地保留期限清理
#   run_activity_sports.sh gatherings           # 集會與活動管線 → S3 歸檔 → R2（監看模式與地圖圖層）
#   run_activity_sports.sh weekly               # ① 地點字典備份到 S3 ② 待查通知（頻道與 token 都有值才送 Slack，否則只寫 log）
#   run_activity_sports.sh backup               # 只做 ①（手動補跑用）
#   run_activity_sports.sh slack-lookup <頻道名> # 印頻道 ID（不印 token）
#   run_activity_sports.sh slack-test           # 送一則測試訊息（說明＋待查摘要；不記通知時間）
#
# 設定來源：app 環境檔（祕密，chmod 600）→ activity.conf（非祕密，例如 ACTIVITY_SLACK_CHANNEL；後讀者優先）。
# 全部用絕對路徑；crontab 不需要 SHELL／PATH 行。
APP_DIR=${ACTIVITY_VM_APP_DIR:-/opt/activity-sports}
VAR_DIR=${ACTIVITY_VM_VAR_DIR:-/var/lib/activity-sports}
LOG_DIR=${ACTIVITY_VM_LOG_DIR:-/var/log/activity-sports}
MODE=${1:-}

ts() { date '+%Y-%m-%d %H:%M:%S'; }
case "$MODE" in
  daily|gatherings|weekly|backup|slack-test) ;;
  slack-lookup) [ -n "${2:-}" ] || { echo "用法：$0 slack-lookup <頻道名>" >&2; exit 2; } ;;
  *) echo "用法：$0 daily|gatherings|weekly|backup|slack-lookup <頻道名>|slack-test" >&2; exit 2 ;;
esac
mkdir -p "$LOG_DIR" "$VAR_DIR/state"
case "$MODE" in
  daily) LOG="$LOG_DIR/daily.log" ;;
  gatherings) LOG="$LOG_DIR/gatherings.log" ;;
  *)     LOG="$LOG_DIR/weekly.log" ;;
esac

cd "$APP_DIR" || exit 1
# 環境檔載入期間不開 set -u（值含未跳脫的 $ 時不要讓包裝在 log 還沒寫就死掉）
if [ -f "$APP_DIR/.env" ]; then set -a; . "$APP_DIR/.env"; set +a; fi
if [ -f "$APP_DIR/activity.conf" ]; then set -a; . "$APP_DIR/activity.conf"; set +a; fi
set -u
# 只認本 app 的頻道設定；不繼承任何地方的 SLACK_CHANNEL_DAILY（否則會發到日報頻道）
unset SLACK_CHANNEL_DAILY
MEM_MODE=${ACTIVITY_VM_MEM_MODE:-systemd}            # systemd（cgroup MemoryMax，預設）| off
MEM_MAX_MB=${ACTIVITY_VM_MEM_MAX_MB:-250}            # 2026-12-17 VM 實測峰值 134.8 MB（見 README）
MIN_AVAIL_MB=${ACTIVITY_VM_MIN_MEM_AVAILABLE_MB:-250}
TIMEOUT_SEC=${ACTIVITY_VM_TIMEOUT_SEC:-1800}
RAW_KEEP_DAYS=${ACTIVITY_RAW_KEEP_DAYS:-14}
SNAPSHOT_KEEP_DAYS=${ACTIVITY_SNAPSHOT_KEEP_DAYS:-180}
OUTPUT_KEEP_DAYS=${ACTIVITY_OUTPUT_KEEP_DAYS:-90}
DB="$APP_DIR/data/gazetteer/places.sqlite"
P1_ROUTES_DIR="$APP_DIR/data/p1_routes"                # routes.py 的 P1 路線輸入（手動放，見 README）
ROUTES_TIMEOUT_SEC=${ACTIVITY_ROUTES_TIMEOUT_SEC:-300}
PY=/usr/bin/python3

export ACTIVITY_REPO_ROOT="$APP_DIR"
export PYTHONPATH="$APP_DIR/vendor:$APP_DIR/src:$APP_DIR"
export PYTHONDONTWRITEBYTECODE=1

# Slack 小工具：互動用，不搶鎖、不寫 log，輸出直接回終端機
if [ "$MODE" = slack-lookup ]; then exec "$PY" "$APP_DIR/slack_tools.py" lookup "$2"; fi
if [ "$MODE" = slack-test ]; then exec "$PY" "$APP_DIR/slack_tools.py" test; fi

# 單例：所有模式共用一把鎖（都會開 places.sqlite）；搶不到 exit 3
exec 9>"$VAR_DIR/state/run.lock"
if ! /usr/bin/flock -n 9; then
  echo "$(ts) [WARNING] $MODE：上一輪還在跑，跳過" >> "$LOG"
  exit 3
fi

wrap() {  # 套記憶體上限後執行 "$@"，輸出寫 log
  local cmd=("$@")
  if [ "$MEM_MODE" = systemd ] && [ -x /usr/bin/systemd-run ]; then
    cmd=(/usr/bin/systemd-run --scope --quiet --collect -p "MemoryMax=${MEM_MAX_MB}M" -p MemorySwapMax=0 "${cmd[@]}")
  elif [ "$MEM_MODE" != off ]; then
    echo "$(ts) [WARNING] 找不到 systemd-run，未套記憶體上限" >> "$LOG"
  fi
  "${cmd[@]}" >> "$LOG" 2>&1
}

run_step() {  # run_step <名稱> <timeout 秒> <python 參數…>：寫「<名稱>: ok／FAILED」一行，回傳 rc
  local name=$1 tmo=$2; shift 2
  local start rc dur
  echo "$(ts) [INFO] $name 開始" >> "$LOG"
  start=$(date +%s)
  wrap /usr/bin/nice -n 10 /usr/bin/ionice -c3 /usr/bin/timeout -k 60 "$tmo" "$PY" "$@"
  rc=$?
  dur=$(( $(date +%s) - start ))
  case $rc in
    0)       echo "$(ts) [INFO] $name: ok（${dur} 秒）" >> "$LOG" ;;
    3)       if [ "$name" = routes ]; then  # routes.py：檔案已寫出，只是有 P1 路線對不上活動
               echo "$(ts) [WARNING] routes: ok，但有路線對不上活動（rc=3，${dur} 秒）" >> "$LOG"
             else
               echo "$(ts) [ERROR] $name: FAILED rc=$rc（${dur} 秒）" >> "$LOG"
             fi ;;
    124|137) echo "$(ts) [ERROR] $name: FAILED 超過 ${tmo} 秒被 timeout 終止或被記憶體上限砍（rc=$rc，${dur} 秒）" >> "$LOG" ;;
    *)       echo "$(ts) [ERROR] $name: FAILED rc=$rc（${dur} 秒）" >> "$LOG" ;;
  esac
  return $rc
}

case "$MODE" in
  daily)
    avail=$(awk '/^MemAvailable:/ {print int($2/1024)}' /proc/meminfo 2>/dev/null || true)
    if [ -n "$avail" ] && [ "$avail" -lt "$MIN_AVAIL_MB" ]; then
      echo "$(ts) [WARNING] 記憶體不足（MemAvailable ${avail} MB < ${MIN_AVAIL_MB} MB），跳過本輪" >> "$LOG"
      exit 4
    fi
    echo "$(ts) [INFO] daily 啟動時 MemAvailable ${avail:-?} MB" >> "$LOG"
    args=(--skip-offline-address --db "$DB")
    if [ -n "${ACTIVITY_SOURCES:-}" ]; then args+=(--sources "$ACTIVITY_SOURCES"); fi
    run_step daily "$TIMEOUT_SEC" "$APP_DIR/pipelines/activity/sports_events/run_daily.py" "${args[@]}"
    rc=$?
    # 路線檔：daily 成功才跑；成敗只寫 log（routes: ok／FAILED），不改 daily 的結束碼
    if [ "$rc" -eq 0 ]; then
      if [ -s "$P1_ROUTES_DIR/events_2026_geo.csv" ]; then
        run_step routes "$ROUTES_TIMEOUT_SEC" "$APP_DIR/pipelines/activity/sports_events/routes.py" --p1-dir "$P1_ROUTES_DIR" || true
      else
        echo "$(ts) [WARNING] routes：缺 $P1_ROUTES_DIR/events_2026_geo.csv，跳過路線檔" >> "$LOG"
      fi
    fi
    # 本地保留期限：原始快照 14 天、每日 diff 快照 180 天、output 逐日檔 90 天（latest* 與狀態檔不刪）
    find "$APP_DIR/data/raw/activity/sports_events" -mindepth 1 -maxdepth 1 -type d -name '20??-??-??' \
         -mtime +"$RAW_KEEP_DAYS" -exec rm -rf {} + 2>/dev/null
    find "$APP_DIR/data/intermediate/activity/sports_events/snapshots" -maxdepth 1 -type f -name '20??-??-??.json.gz' \
         -mtime +"$SNAPSHOT_KEEP_DAYS" -delete 2>/dev/null
    find "$APP_DIR/output/activity/sports_events" -maxdepth 1 -type f -name '*_20??-??-??.*' \
         -mtime +"$OUTPUT_KEEP_DAYS" -delete 2>/dev/null
    exit $rc ;;
  gatherings)
    avail=$(awk '/^MemAvailable:/ {print int($2/1024)}' /proc/meminfo 2>/dev/null || true)
    if [ -n "$avail" ] && [ "$avail" -lt "$MIN_AVAIL_MB" ]; then
      echo "$(ts) [WARNING] 記憶體不足（MemAvailable ${avail} MB < ${MIN_AVAIL_MB} MB），跳過本輪" >> "$LOG"
      exit 4
    fi
    run_step collect 900 "$APP_DIR/pipelines/activity/public_gatherings/run_daily.py" --skip-offline-address --db "$DB" \
      && run_step gatherings 300 "$APP_DIR/publish_gatherings.py"
    rc=$?
    # 警政署原檔每份約 1.5 MB（壓縮後），原始快照只留 7 天
    # 沒有 .archived（publish 上傳 S3 成功才寫）的日期一律不刪，下一輪會補傳
    out_dir="$APP_DIR/output/activity/public_gatherings"; raw_dir="$APP_DIR/data/raw/activity/public_gatherings"
    find -L "$raw_dir" -mindepth 1 -maxdepth 1 -type d -name '20??-??-??' -mtime +7 2>/dev/null | while read -r d; do
      if [ -e "$out_dir/$(basename "$d")/.archived" ]; then rm -rf "$d"; fi
    done
    find -L "$out_dir" -mindepth 1 -maxdepth 1 -type d -name '20??-??-??' -mtime +14 2>/dev/null | while read -r d; do
      if [ -e "$d/.archived" ]; then rm -rf "$d"; fi
    done
    exit $rc ;;
  backup)
    run_step backup 600 "$APP_DIR/backup_gazetteer.py" --db "$DB"
    exit $? ;;
  weekly)
    run_step backup 600 "$APP_DIR/backup_gazetteer.py" --db "$DB"
    brc=$?
    nargs=("$APP_DIR/pipelines/activity/notify_pending_slack.py" --db "$DB")
    if [ -n "${ACTIVITY_SLACK_CHANNEL:-}" ] && [ -n "${SLACK_BOT_TOKEN:-}" ]; then
      export SLACK_CHANNEL_DAILY="$ACTIVITY_SLACK_CHANNEL"
      nargs+=(--send --mark-notified)
    else
      echo "$(ts) [INFO] weekly：ACTIVITY_SLACK_CHANNEL 或 SLACK_BOT_TOKEN 未設，只寫 log 不發送、不記通知時間" >> "$LOG"
    fi
    run_step weekly 300 "${nargs[@]}"
    nrc=$?
    [ $brc -eq 0 ] && exit $nrc
    exit $brc ;;
esac
