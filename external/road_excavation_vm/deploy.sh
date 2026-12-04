#!/usr/bin/env bash
# 在操作者電腦（repo 根目錄）打包 road-excavation VM 部署檔；只印 scp/ssh 指令，不執行任何遠端動作。
#
#   bash external/road_excavation_vm/deploy.sh [輸出目錄，預設 /tmp]
#
# 打包的是「工作樹」的檔案（不是 git HEAD），請在乾淨、已合併的 checkout 執行。
set -euo pipefail

REPO_ROOT=$(git rev-parse --show-toplevel)
OUT_DIR=${1:-/tmp}
HERE="$REPO_ROOT/external/road_excavation_vm"

STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT
APP="$STAGE/road-excavation"
mkdir -p "$APP"
for f in road_excavation_collect.py road_excavation_store.py archive_road_excavation.py run_road_excavation.sh vmstat_monitor.sh \
         setup_vm.sh setup_cron.sh measure_peak.py .env.example README.md; do
  cp "$HERE/$f" "$APP/$f"
done
cp "$REPO_ROOT/utils/road_excavation.py" "$APP/road_excavation.py"        # 解析邏輯與主 repo 同一份
cp "$REPO_ROOT/external/vm_common/bulk.py" "$REPO_ROOT/external/vm_common/vm_buffer.py" "$APP/"
REV=$(git -C "$REPO_ROOT" rev-parse --short HEAD)
DIRTY=$(git -C "$REPO_ROOT" status --porcelain -- external/road_excavation_vm utils/road_excavation.py external/vm_common | wc -l | tr -d ' ')
echo "$REV dirty_files=$DIRTY built=$(date -u +%FT%TZ)" > "$APP/REVISION"

TARBALL="$OUT_DIR/road-excavation-$REV.tar.gz"
tar -czf "$TARBALL" -C "$STAGE" road-excavation
echo "✓ 打包完成：${TARBALL} ($(du -h "${TARBALL}" | cut -f1), git ${REV}, 未提交改動 ${DIRTY} 檔)"
cat <<MSG

下一步（手動執行；<帳號>@<VM_HOST> 見私人筆記；先做 README「部署前檢查」）：
  scp "$TARBALL" <帳號>@<VM_HOST>:/tmp/road-excavation.tar.gz
  ssh <帳號>@<VM_HOST>
  sudo tar -xzf /tmp/road-excavation.tar.gz -C /tmp && sudo bash /tmp/road-excavation/setup_vm.sh
  # 操作者電腦：pulse-secret-run vm-env-sync --src moa-opendata --dst road-excavation --keys SUPABASE_DB_URL,S3_ACCESS_KEY,S3_SECRET_KEY,S3_BUCKET,S3_REGION
  # VM：cd /opt/road-excavation && sudo python3 road_excavation_collect.py --dry-check   # 表存在才繼續（migration 585 已套用）
  #     sudo python3 road_excavation_collect.py --dry-run --all --out /tmp/re-dry        # 各來源筆數、egress 狀態
  #     sudo /opt/road-excavation/run_road_excavation.sh                                  # 手動正式跑一輪（35 秒偏移後開始）
  sudo bash /opt/road-excavation/setup_cron.sh
MSG
