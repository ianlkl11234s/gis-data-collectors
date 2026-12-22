#!/usr/bin/env bash
# 在操作者電腦打包 activity-sports（運動賽事每日收集＋待查地點每週通知）的 VM 部署檔；只印 scp/ssh 指令，不做任何遠端動作。
#
#   bash external/activity_sports_vm/deploy.sh <analytics 40 碼 commit SHA> [輸出目錄，預設 /tmp]
#
# 程式來源是 taipei-gis-analytics 指定 commit 的 pipelines/activity 與 src/activity_sourcing（git archive，不讀工作樹）。
# analytics repo 位置預設是本 repo 旁邊的 ../taipei-gis-analytics，可用 ANALYTICS_REPO 覆寫。
# 首次部署另需資料種子（地點字典、狀態檔、兩個靜態輸入檔），用 pack_seed.sh 打包，見 README。
set -euo pipefail

SHA=${1:-}
OUT_DIR=${2:-/tmp}
REPO_ROOT=$(git rev-parse --show-toplevel)
HERE="$REPO_ROOT/external/activity_sports_vm"
# worktree 在 data-collectors/.worktrees/<name>/ 底下時，analytics 在主 checkout 的上一層
MAIN_ROOT=$(cd "$(git -C "$REPO_ROOT" rev-parse --path-format=absolute --git-common-dir)/.." && pwd)
ANALYTICS_REPO=${ANALYTICS_REPO:-"$(dirname "$MAIN_ROOT")/taipei-gis-analytics"}

if ! [[ "$SHA" =~ ^[0-9a-f]{40}$ ]]; then
  echo "用法：deploy.sh <analytics 40 碼 commit SHA> [輸出目錄]（不接受短 SHA 或分支名）" >&2
  exit 2
fi
git -C "$ANALYTICS_REPO" cat-file -e "${SHA}^{commit}"

STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT
APP="$STAGE/activity-sports"
mkdir -p "$APP"
git -C "$ANALYTICS_REPO" archive "$SHA" pipelines/activity src/activity_sourcing | tar -x -C "$APP"
# 程式只需要每日管線、待查通知與地點字典；這兩支要 Google 金鑰或入倉流程，VM 不跑，不帶上去
rm -f "$APP/pipelines/activity/gazetteer_google_batch.py" \
      "$APP/pipelines/activity/sports_events/build_warehouse_package.py"
for f in run_daily.py run_daily.sh pipeline.py common.py adapters/tpm.py; do
  test -s "$APP/pipelines/activity/sports_events/$f" || { echo "打包內容缺 $f" >&2; exit 1; }
done
test -s "$APP/pipelines/activity/notify_pending_slack.py"
test -s "$APP/src/activity_sourcing/gazetteer.py"
test -s "$APP/pipelines/activity/public_gatherings/town_bbox.json"

for f in run_activity_sports.sh backup_gazetteer.py publish_gatherings.py slack_tools.py setup_vm.sh setup_cron.sh logrotate.conf .env.example README.md; do
  cp "$HERE/$f" "$APP/$f"
done
REV=$(git -C "$REPO_ROOT" rev-parse --short HEAD)
DIRTY=$(git -C "$REPO_ROOT" status --porcelain -- external/activity_sports_vm | wc -l | tr -d ' ')
echo "analytics=$SHA collectors=$REV dirty_files=$DIRTY built=$(date -u +%FT%TZ)" > "$APP/REVISION"
# 逐檔雜湊，上 VM 後用 sha256sum -c 比對（防空檔、防傳輸不完整）
( cd "$APP" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 shasum -a 256 > SHA256SUMS )

TARBALL="$OUT_DIR/activity-sports-${SHA:0:9}.tar.gz"
COPYFILE_DISABLE=1 tar --no-xattrs --no-mac-metadata -czf "$TARBALL" -C "$STAGE" activity-sports
echo "✓ 打包完成：${TARBALL} ($(du -h "${TARBALL}" | cut -f1), analytics ${SHA:0:9}, collectors ${REV}, 未提交改動 ${DIRTY} 檔)"
cat <<MSG

下一步（手動執行；<帳號>@<VM_HOST> 見私人筆記）：
  scp "$TARBALL" <帳號>@<VM_HOST>:/tmp/activity-sports.tar.gz
  # 首次部署另傳資料種子（pack_seed.sh 產生）：scp <seed tarball> <帳號>@<VM_HOST>:/tmp/activity-sports-seed.tar.gz
  ssh <帳號>@<VM_HOST>
  rm -rf /tmp/activity-sports && tar -xzf /tmp/activity-sports.tar.gz -C /tmp && (cd /tmp/activity-sports && sha256sum -c --quiet SHA256SUMS)
  tar -xzf /tmp/activity-sports-seed.tar.gz -C /tmp     # 首次才需要
  bash /tmp/activity-sports/setup_vm.sh
  # README「驗證」段手動跑一次 daily 與 weekly → 才裝 cron
  bash /opt/activity-sports/setup_cron.sh
MSG
