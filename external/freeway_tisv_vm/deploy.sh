#!/usr/bin/env bash
# 在操作者電腦（repo 根目錄）打包 freeway-tisv VM 部署檔；只印 scp/ssh 指令，不執行任何遠端動作。
#   bash external/freeway_tisv_vm/deploy.sh [輸出目錄，預設 /tmp]
set -euo pipefail
REPO_ROOT=$(git rev-parse --show-toplevel)
OUT_DIR=${1:-/tmp}
HERE="$REPO_ROOT/external/freeway_tisv_vm"
STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT
APP="$STAGE/freeway_tisv"
mkdir -p "$APP"
for f in tisv_common.py tdcs.py replay.py motc20.py cms_replay.py freeway_tisv_run.py setup_vm.sh setup_cron.sh crontab.example README.md; do
  cp "$HERE/$f" "$APP/$f"
done
cp "$REPO_ROOT/external/vm_common/run_receipt.py" "$APP/run_receipt.py"
REV=$(git -C "$REPO_ROOT" rev-parse --short HEAD)
DIRTY=$(git -C "$REPO_ROOT" status --porcelain -- external/freeway_tisv_vm external/vm_common | wc -l | tr -d ' ')
echo "$REV dirty_files=$DIRTY built=$(date -u +%FT%TZ)" > "$APP/REVISION"
TARBALL="$OUT_DIR/freeway-tisv-$REV.tar.gz"
tar -czf "$TARBALL" -C "$STAGE" freeway_tisv
echo "✓ 打包完成：${TARBALL} (git ${REV}, 未提交改動 ${DIRTY} 檔)"
cat <<MSG

下一步（手動執行；<帳號>@<VM_HOST> 見私人筆記）：
  scp "$TARBALL" <帳號>@<VM_HOST>:/tmp/freeway_tisv.tar.gz
  ssh <帳號>@<VM_HOST>
  sudo tar -xzf /tmp/freeway_tisv.tar.gz -C /tmp && sudo bash /tmp/freeway_tisv/setup_vm.sh
  # 填環境檔 → README「部署步驟」手動驗證 → 才裝 cron：sudo bash /opt/freeway-tisv/setup_cron.sh
MSG
