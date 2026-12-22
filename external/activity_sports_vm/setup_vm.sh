#!/usr/bin/env bash
# 在 VM 上安裝／更新 activity-sports（從 deploy.sh 的 tarball 解出的 /tmp/activity-sports 執行）。
# 只裝檔案、shapely（裝到 app 自己的 vendor/，不動系統套件）與首次資料種子；不裝 cron（驗證後另跑 setup_cron.sh）。
# 絕不覆蓋既有 .env；資料種子只在目標檔不存在時才放（VM 上演進中的字典與狀態檔不會被蓋掉）。
set -euo pipefail

SRC_DIR=$(cd "$(dirname "$0")" && pwd)
APP_DIR=/opt/activity-sports
VAR_DIR=/var/lib/activity-sports
LOG_DIR=/var/log/activity-sports
SEED_DIR=${ACTIVITY_SEED_DIR:-/tmp/activity-sports-seed}
SHAPELY_VERSION=2.1.2

if [ "$SRC_DIR" = "$APP_DIR" ]; then
  echo "請從解壓後的 /tmp/activity-sports 執行，不要在 $APP_DIR 內執行" >&2
  exit 2
fi
(cd "$SRC_DIR" && sha256sum -c --quiet SHA256SUMS)

mkdir -p "$APP_DIR" "$VAR_DIR/data" "$VAR_DIR/output" "$VAR_DIR/state" "$LOG_DIR"

# 程式碼整包替換（避免舊版殘檔被 import）；.env、vendor/、資料目錄不動。
for d in pipelines src; do
  rm -rf "${APP_DIR:?}/$d"
  cp -R "$SRC_DIR/$d" "$APP_DIR/$d"
done
install -m 755 "$SRC_DIR/run_activity_sports.sh" "$SRC_DIR/setup_cron.sh" "$APP_DIR/"
install -m 644 "$SRC_DIR/backup_gazetteer.py" "$SRC_DIR/publish_gatherings.py" "$SRC_DIR/slack_tools.py" "$APP_DIR/"
install -m 644 "$SRC_DIR/README.md" "$SRC_DIR/REVISION" "$SRC_DIR/.env.example" "$SRC_DIR/logrotate.conf" "$APP_DIR/"
find "$APP_DIR" -name '__pycache__' -type d -prune -exec rm -rf {} +

# 程式以 repo 根目錄推導 data/ 與 output/；實體放 /var/lib/activity-sports，用 symlink 接上
for d in data output; do
  if [ ! -e "$APP_DIR/$d" ]; then ln -s "$VAR_DIR/$d" "$APP_DIR/$d"; fi
done

# shapely：縣市界落點檢查要用（沒有它管線遇到有縣市的座標就會 ImportError）。
# 只用預編好的 wheel、不帶依賴（numpy 用系統既有的 2.2.6），裝到 app 自己的 vendor/。
if ! PYTHONPATH="$APP_DIR/vendor" python3 -c "import shapely, sys; sys.exit(shapely.__version__ != '$SHAPELY_VERSION')" 2>/dev/null; then
  rm -rf "$APP_DIR/vendor"
  pip3 install --quiet --no-deps --only-binary=:all: --target "$APP_DIR/vendor" "shapely==$SHAPELY_VERSION"
fi
PYTHONPATH="$APP_DIR/vendor" python3 -c "import shapely, numpy; from shapely.geometry import Point; print('✓ shapely', shapely.__version__, 'numpy', numpy.__version__)"

# 首次資料種子（pack_seed.sh 產生）：只放 VM 上還沒有的檔
if [ -d "$SEED_DIR/data" ]; then
  (cd "$SEED_DIR" && sha256sum -c --quiet SHA256SUMS)
  (cd "$SEED_DIR/data" && find . -type f) | while read -r rel; do
    dst="$VAR_DIR/data/${rel#./}"
    if [ -e "$dst" ]; then
      echo "  保留既有 ${dst}"
    else
      install -D -m 644 "$SEED_DIR/data/${rel#./}" "$dst"
      echo "  放入種子 ${dst}"
    fi
  done
fi
for need in gazetteer/places.sqlite shared/boundaries/taiwan_counties.geojson; do
  test -s "$VAR_DIR/data/$need" || echo "⚠ 缺 $VAR_DIR/data/$need（先跑 pack_seed.sh 傳種子，見 README）"
done
ls "$VAR_DIR"/data/processed/base_map/place_names_moi/place_names_moi_*.csv >/dev/null 2>&1 \
  || echo "⚠ 缺內政部地名 CSV（$VAR_DIR/data/processed/base_map/place_names_moi/）"

# logrotate：本 app 自己一份設定，不改共用的 pulse-collectors
install -m 644 "$SRC_DIR/logrotate.conf" /etc/logrotate.d/activity-sports

# 非祕密設定（頻道 ID 等）放 activity.conf，部署不覆蓋
if [ ! -f "$APP_DIR/activity.conf" ]; then
  printf '# activity-sports 非祕密設定（run_activity_sports.sh 在環境檔之後載入）\nACTIVITY_SLACK_CHANNEL=\n' > "$APP_DIR/activity.conf"
  chmod 644 "$APP_DIR/activity.conf"
fi

if [ ! -f "$APP_DIR/.env" ]; then
  install -m 600 "$SRC_DIR/.env.example" "$APP_DIR/.env"
  echo "⚠ 已建立 $APP_DIR/.env 範本（值都空白＝週報只寫 log；要發 Slack 時再填，見 README）"
else
  echo "✓ 保留既有 $APP_DIR/.env"
fi

echo "✓ 已安裝 $(cat "$APP_DIR/REVISION") 到 $APP_DIR"
echo "  下一步：README「驗證」段（手動跑 daily、weekly）→ bash $APP_DIR/setup_cron.sh"
