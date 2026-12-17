#!/usr/bin/env bash
# 站主在 Mac 上用 `!` 執行：把 data-collectors 環境檔裡的 SLACK_BOT_TOKEN 放進 VM 的 /opt/activity-sports 環境檔。
# 2026-12-17：VM 上沒有任何 app 有這個 key（vm-env-sync 從 11 個 app 都同步不到），只能從 Mac 推。
# 值只經 ssh 標準輸入傳送，不出現在指令列、不印出；最後只印 key 名稱與次數。
#
#   bash push_slack_token.sh [VM 帳號@主機，預設讀 ~/.local/bin/pulse-secret-run 的 VM_HOST]
set -euo pipefail
VM=${1:-$(grep -oE '^VM_HOST = "[^"]+"' "$HOME/.local/bin/pulse-secret-run" | cut -d'"' -f2)}
[ -n "$VM" ] || { echo "找不到 VM_HOST" >&2; exit 2; }
GIS=/Users/migu/Desktop/資料庫/gen_ai_try/ichef_工作用/GIS
line=""; SRC=""
for f in ${DC_ENV_FILE:-} "$GIS/data-collectors/.env" "$GIS/taipei-gis-analytics/.env" "$GIS/.gis-agent-system/.env" "$GIS/mini-taiwan-pulse/.env" "$GIS/gis-platform/.env"; do
  [ -f "$f" ] || continue
  line=$(grep -E '^SLACK_BOT_TOKEN=.+' "$f" | tail -1 || true)
  if [ -n "$line" ]; then SRC=$f; break; fi
done
if [ -z "$line" ]; then
  # 本機環境檔都沒有：改讀剪貼簿（做法同 .gis-agent-system/ops/delegate-box/bin/slack-token-install.sh）
  TOKEN=$(pbpaste | tr -d '[:space:]')
  if ! printf '%s' "$TOKEN" | /usr/bin/grep -Eq '^xoxb-[A-Za-z0-9-]{20,}$'; then
    echo "本機環境檔沒有 SLACK_BOT_TOKEN，剪貼簿裡也不是 xoxb- 開頭的 token。請到 Slack App 的 OAuth & Permissions 頁複製 Bot User OAuth Token 再跑一次。" >&2
    exit 1
  fi
  line="SLACK_BOT_TOKEN=${TOKEN}"; SRC="剪貼簿"
  printf '' | pbcopy
fi
echo "來源：${SRC}（長度 ${#line}，不顯示內容）"
printf '%s\n' "$line" | ssh -o BatchMode=yes "$VM" 'set -e; umask 077; F=/opt/activity-sports/.env; test -f $F;
  T=$(mktemp); trap "rm -f $T" EXIT; cat > $T;
  sed -i -E "/^SLACK_BOT_TOKEN=/d" $F; cat $T >> $F; chmod 600 $F;
  grep -oE "^[A-Z_0-9]+=" $F | sort | uniq -c'
echo "✓ 已推送（未顯示值）"
