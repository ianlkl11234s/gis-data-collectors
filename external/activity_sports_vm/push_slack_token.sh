#!/usr/bin/env bash
# 站主在 Mac 上用 `!` 執行：把 data-collectors 環境檔裡的 SLACK_BOT_TOKEN 放進 VM 的 /opt/activity-sports 環境檔。
# 2026-12-17：VM 上沒有任何 app 有這個 key（vm-env-sync 從 11 個 app 都同步不到），只能從 Mac 推。
# 值只經 ssh 標準輸入傳送，不出現在指令列、不印出；最後只印 key 名稱與次數。
#
#   bash push_slack_token.sh [VM 帳號@主機，預設讀 ~/.local/bin/pulse-secret-run 的 VM_HOST]
set -euo pipefail
VM=${1:-$(grep -oE '^VM_HOST = "[^"]+"' "$HOME/.local/bin/pulse-secret-run" | cut -d'"' -f2)}
[ -n "$VM" ] || { echo "找不到 VM_HOST" >&2; exit 2; }
SRC=${DC_ENV_FILE:-/Users/migu/Desktop/資料庫/gen_ai_try/ichef_工作用/GIS/data-collectors/.env}
line=$(grep -E '^SLACK_BOT_TOKEN=.+' "$SRC" | tail -1 || true)
if [ -z "$line" ]; then
  echo "來源環境檔沒有非空的 SLACK_BOT_TOKEN（$SRC）" >&2
  exit 1
fi
printf '%s\n' "$line" | ssh -o BatchMode=yes "$VM" 'set -e; umask 077; F=/opt/activity-sports/.env; test -f $F;
  T=$(mktemp); trap "rm -f $T" EXIT; cat > $T;
  sed -i -E "/^SLACK_BOT_TOKEN=/d" $F; cat $T >> $F; chmod 600 $F;
  grep -oE "^[A-Z_0-9]+=" $F | sort | uniq -c'
echo "✓ 已推送（未顯示值）"
