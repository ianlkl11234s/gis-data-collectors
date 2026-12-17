"""activity-sports 的 Slack 小工具（token 只讀環境變數 SLACK_BOT_TOKEN，不印值）。

    python3 slack_tools.py lookup <頻道名>   # conversations.list 找頻道，只印 ID、名稱、bot 是否在頻道內
    python3 slack_tools.py test               # 送一則測試訊息到 ACTIVITY_SLACK_CHANNEL：說明一行＋待查摘要（不記通知時間）
"""
from __future__ import annotations

import json
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

API = "https://slack.com/api/"


def call(method: str, token: str, params: dict | None = None, body: dict | None = None) -> dict:
    url = API + method + ("?" + urllib.parse.urlencode(params) if params else "")
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, headers={
        "Authorization": f"Bearer {token}", "Content-Type": "application/json; charset=utf-8"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode("utf-8"))


def lookup(token: str, name: str) -> int:
    want = name.lstrip("#")
    cursor, found = "", []
    for _ in range(50):
        params = {"types": "public_channel,private_channel", "exclude_archived": "true", "limit": "200"}
        if cursor:
            params["cursor"] = cursor
        r = call("conversations.list", token, params)
        if not r.get("ok"):
            print(f"conversations.list 失敗：{str(r.get('error'))[:80]}", file=sys.stderr)
            return 1
        found += [c for c in r.get("channels", []) if c.get("name") == want]
        cursor = (r.get("response_metadata") or {}).get("next_cursor") or ""
        if not cursor:
            break
    for c in found:
        print(f"{c['id']}\t#{c['name']}\tis_member={c.get('is_member')}\tprivate={c.get('is_private')}")
    if not found:
        print(f"找不到頻道 #{want}（bot 看不到：私人頻道要先邀 bot）", file=sys.stderr)
        return 1
    return 0


def test(token: str, channel: str) -> int:
    app = Path(os.environ.get("ACTIVITY_REPO_ROOT", "/opt/activity-sports"))
    from activity_sourcing.gazetteer import Gazetteer
    from activity_sourcing.pending_report import build_message
    gz = Gazetteer(app / "data/gazetteer/places.sqlite")
    try:
        text, info = build_message(gz, today=datetime.now().strftime("%Y-%m-%d"), db_arg="", include_low=False)
    finally:
        gz.close()
    summary = [ln for ln in text.splitlines() if ln.strip()][1:5]   # 標題之後的摘要幾行
    msg = "活動收集通知測試（VM activity-sports，未記通知時間）\n" + "\n".join(summary)
    msg = msg.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    r = call("chat.postMessage", token, body={"channel": channel, "text": msg})
    if not r.get("ok"):
        print(f"chat.postMessage 失敗：{str(r.get('error'))[:80]}", file=sys.stderr)
        return 1
    print(f"已送出 channel={r.get('channel')} ts={r.get('ts')} pending={info.get('pending')}")
    return 0


def main(argv: list[str]) -> int:
    token = os.environ.get("SLACK_BOT_TOKEN")
    if not token:
        print("沒有環境變數 SLACK_BOT_TOKEN", file=sys.stderr)
        return 2
    if len(argv) == 2 and argv[0] == "lookup":
        return lookup(token, argv[1])
    if argv == ["test"]:
        channel = os.environ.get("ACTIVITY_SLACK_CHANNEL")
        if not channel:
            print("沒有 ACTIVITY_SLACK_CHANNEL", file=sys.stderr)
            return 2
        return test(token, channel)
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
