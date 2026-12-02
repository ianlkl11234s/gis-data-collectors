#!/usr/bin/env bash
# 在 VM 上安裝／更新 road-excavation runner（從 deploy.sh 的 tarball 解出的 /tmp/road-excavation 執行）。
# 只裝檔案與依賴；不裝 cron（驗證後另跑 setup_cron.sh）。絕不覆蓋既有環境檔。
set -euo pipefail

SRC_DIR=$(cd "$(dirname "$0")" && pwd)
APP_DIR=/opt/road-excavation
ENV_FILE="$APP_DIR/.env"
if [ "$SRC_DIR" = "$APP_DIR" ]; then
  echo "請從解壓後的 /tmp/road-excavation 執行，不要在 $APP_DIR 內執行" >&2
  exit 2
fi

timedatectl set-timezone Asia/Taipei || true
mkdir -p "$APP_DIR" /var/lib/road-excavation/data /var/lib/road-excavation/state /var/log/road-excavation

# 依賴：VM 已有 requests／psycopg2／boto3／dotenv；本支另需 ijson（串流解析 JSON）。缺才補裝。不裝 pyproj。
if ! python3 -c 'import requests, psycopg2, boto3, dotenv, ijson' 2>/dev/null; then
  PIP_FLAGS=""
  if pip3 install --help 2>/dev/null | grep -q break-system-packages; then
    PIP_FLAGS="--break-system-packages"
  fi
  pip3 install $PIP_FLAGS --quiet 'requests>=2.28' 'psycopg2-binary>=2.9' 'python-dotenv>=1.0' 'boto3>=1.28' 'ijson>=3.3'
fi

for f in road_excavation_collect.py archive_road_excavation.py run_road_excavation.sh vmstat_monitor.sh setup_cron.sh measure_peak.py; do
  install -m 755 "$SRC_DIR/$f" "$APP_DIR/$f"
done
for f in road_excavation_store.py road_excavation.py vm_buffer.py bulk.py README.md REVISION; do
  install -m 644 "$SRC_DIR/$f" "$APP_DIR/$f"
done
install -m 644 "$SRC_DIR/.env.example" "$APP_DIR/.env.example"
find "$APP_DIR" -name '__pycache__' -type d -prune -exec rm -rf {} +

if [ ! -f "$ENV_FILE" ]; then
  install -m 600 "$SRC_DIR/.env.example" "$ENV_FILE"
  echo "⚠ 已建立 $ENV_FILE 範本；用 vm-env-sync 帶入 key（見 README），不要手貼值"
else
  echo "✓ 保留既有 $ENV_FILE"
fi

# logrotate：新 app 的路徑要加進 /etc/logrotate.d/pulse-collectors（所有 VM 收集器共用一份）
if [ -f /etc/logrotate.d/pulse-collectors ] && ! grep -q '/var/log/road-excavation/' /etc/logrotate.d/pulse-collectors; then
  sed -i '0,/^{/s||/var/log/road-excavation/*.log\n{|' /etc/logrotate.d/pulse-collectors
  echo "✓ 已把 /var/log/road-excavation/*.log 加進 /etc/logrotate.d/pulse-collectors"
fi

echo "✓ 已安裝 $(cat "$APP_DIR/REVISION") 到 $APP_DIR"
echo "  下一步：cd $APP_DIR && python3 road_excavation_collect.py --dry-check（只檢查 key 與表存在）→ --dry-run --all 看各來源筆數 → 手動正式跑一輪 → setup_cron.sh"
