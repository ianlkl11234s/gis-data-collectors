#!/usr/bin/env bash
# 首次部署用：把 Mac 上的地點字典、管線狀態檔與兩個靜態輸入檔打成種子包。來源檔只讀，不改。
#
#   bash external/activity_sports_vm/pack_seed.sh <analytics checkout 或 worktree 根目錄> [輸出目錄，預設 /tmp]
#
# 讀取（相對於給定根目錄）：
#   data/gazetteer/places.sqlite                     → 用 sqlite3 backup API 複製（不鎖、不改原檔）
#   data/intermediate/activity/sports_events/*.json  → 狀態檔與 snapshot_latest.json（讓 VM 接續，不把全部活動當新增）
# 讀取（analytics 主 checkout；worktree 會自動往上找）：
#   data/shared/boundaries/taiwan_counties.geojson   → 縣市界（座標落點檢查，約 15 MB）
#   data/processed/base_map/place_names_moi/place_names_moi_*.csv 最新一份 → 內政部地名（約 31 MB）
# setup_vm.sh 只在 VM 上目標檔不存在時才放種子，重佈署不會蓋掉 VM 已演進的字典與狀態。
set -euo pipefail

SRC=${1:?用法：pack_seed.sh <analytics 根目錄> [輸出目錄]}
OUT_DIR=${2:-/tmp}
SRC=$(cd "$SRC" && pwd)
MAIN=$SRC
if [ "$(basename "$(dirname "$SRC")")" = ".worktrees" ]; then
  MAIN=$(dirname "$(dirname "$SRC")")
fi

STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT
SEED="$STAGE/activity-sports-seed/data"
mkdir -p "$SEED/gazetteer" "$SEED/intermediate/activity/sports_events" \
         "$SEED/shared/boundaries" "$SEED/processed/base_map/place_names_moi"

python3 - "$SRC/data/gazetteer/places.sqlite" "$SEED/gazetteer/places.sqlite" <<'PY'
import sqlite3, sys
src = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
dst = sqlite3.connect(sys.argv[2])
src.backup(dst)
n = dst.execute("SELECT count(*) FROM places").fetchone()[0]
dst.close(); src.close()
print(f"places.sqlite：{n} 筆")
PY
for f in "$SRC"/data/intermediate/activity/sports_events/*.json; do
  cp "$f" "$SEED/intermediate/activity/sports_events/"
done
cp "$MAIN/data/shared/boundaries/taiwan_counties.geojson" "$SEED/shared/boundaries/"
MOI=$(ls "$MAIN"/data/processed/base_map/place_names_moi/place_names_moi_*.csv | sort | tail -1)
cp "$MOI" "$SEED/processed/base_map/place_names_moi/"

( cd "$STAGE/activity-sports-seed" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 shasum -a 256 > SHA256SUMS )
TARBALL="$OUT_DIR/activity-sports-seed-$(date +%Y%m%d).tar.gz"
COPYFILE_DISABLE=1 tar --no-xattrs --no-mac-metadata -czf "$TARBALL" -C "$STAGE" activity-sports-seed
echo "✓ 種子包：$TARBALL ($(du -h "$TARBALL" | cut -f1))"
( cd "$STAGE/activity-sports-seed" && find . -type f ! -name SHA256SUMS | sort )
