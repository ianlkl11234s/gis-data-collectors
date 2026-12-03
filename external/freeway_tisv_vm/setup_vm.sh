#!/usr/bin/env bash
# 在 VM 上安裝／更新 freeway-tisv（從 deploy.sh 的 tarball 解出的 /tmp/freeway_tisv 執行）。不裝 cron、不覆蓋既有環境檔。
set -euo pipefail
SRC_DIR=$(cd "$(dirname "$0")" && pwd)
APP_DIR=/opt/freeway-tisv
ENV_FILE="$APP_DIR/.env"
mkdir -p "$APP_DIR" /var/lib/freeway-tisv/data /var/lib/freeway-tisv/state /var/log/freeway-tisv
timedatectl set-timezone Asia/Taipei || true
if ! python3 -c 'import requests, boto3, numpy, psycopg2, dotenv' 2>/dev/null; then
  PIP_FLAGS=""
  if pip3 install --help 2>/dev/null | grep -q break-system-packages; then PIP_FLAGS="--break-system-packages"; fi
  pip3 install $PIP_FLAGS --quiet 'numpy>=1.26' 'boto3>=1.28' 'psycopg2-binary>=2.9' 'python-dotenv'
fi
for f in tisv_common.py tdcs.py replay.py motc20.py cms_replay.py freeway_tisv_run.py run_receipt.py; do
  install -m 644 "$SRC_DIR/$f" "$APP_DIR/$f"
done
install -m 755 "$SRC_DIR/setup_cron.sh" "$APP_DIR/setup_cron.sh"
install -m 644 "$SRC_DIR/crontab.example" "$SRC_DIR/README.md" "$SRC_DIR/REVISION" "$APP_DIR/"
find "$APP_DIR" -name '__pycache__' -type d -prune -exec rm -rf {} +
if [ ! -f "$ENV_FILE" ]; then
  : >"$ENV_FILE"
  chmod 600 "$ENV_FILE"
  echo "⚠ 已建立空的 $ENV_FILE，請依 README「環境變數」填入 key（值由站主填）"
else
  echo "✓ 保留既有 $ENV_FILE"
fi
echo "✓ 已安裝 $(cat "$APP_DIR/REVISION")；下一步：cd $APP_DIR && FREEWAY_DRY_CHECK=1 python3 freeway_tisv_run.py tdcs"
