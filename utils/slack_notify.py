"""
Slack 通知（與 Telegram 雙發的第二通道）

規則：
- 有 SLACK_BOT_TOKEN 才發；沒設就靜默跳過。
- 任何失敗（逾時、HTTP 錯、ok:false、例外）只寫一行 log，不 raise、不影響 Telegram。
- log 不含 token。
- 暫時性失敗（逾時／連線錯誤／HTTP 429、5xx／Slack ratelimited 等）每段最多重試到 3 次、指數退避；永久錯誤（invalid_auth、channel_not_found…）不重試。
- 頻道：alert → SLACK_CHANNEL_ALERT（預設 pulse-紅燈）；daily → SLACK_CHANNEL_DAILY（預設 pulse-日報）。
"""

import html
import os
import re
import time

import requests

_SLACK_URL = "https://slack.com/api/chat.postMessage"
_SLACK_CHUNK_LIMIT = 3500
_TIMEOUT = 15
_MAX_ATTEMPTS = 3          # 每段最多送 3 次（含第一次）
_BACKOFF_BASE = 1.0        # 1s、2s 指數退避
_RETRY_AFTER_CAP = 10.0    # 429 的 Retry-After 最多等 10 秒，避免卡住收集器
_TRANSIENT_ERRORS = {"ratelimited", "rate_limited", "internal_error", "fatal_error", "service_unavailable", "request_timeout"}

_DEFAULT_CHANNELS = {
    "alert": ("SLACK_CHANNEL_ALERT", "pulse-紅燈"),
    "daily": ("SLACK_CHANNEL_DAILY", "pulse-日報"),
}


def html_to_mrkdwn(text: str) -> str:
    """Telegram HTML → Slack mrkdwn：<b>→*、<i>→_、<code>/<pre>→`、<a href>→<url|文字>，其餘標籤移除並還原實體。"""
    out = re.sub(r"<a\s+[^>]*href=[\"']([^\"']+)[\"'][^>]*>(.*?)</a>", r"<\1|\2>", text, flags=re.S | re.I)
    out = re.sub(r"</?(b|strong)>", "*", out, flags=re.I)
    out = re.sub(r"</?(i|em)>", "_", out, flags=re.I)
    out = re.sub(r"</?(code|pre)>", "`", out, flags=re.I)
    # 保護剛產生的 <url|文字>，其餘標籤剝除
    links = []

    def _keep(m):
        links.append(m.group(0))
        return f"\x00{len(links) - 1}\x00"

    out = re.sub(r"<[^<>\s|]+\|[^<>]*>", _keep, out)
    out = re.sub(r"</?[a-zA-Z][^>]*>", "", out)
    out = html.unescape(out)
    return re.sub(r"\x00(\d+)\x00", lambda m: links[int(m.group(1))], out)


def to_slack_text(message: str, parse_mode) -> str:
    """依 Telegram parse_mode 轉成 Slack 可讀文字。None（純文字）只跳脫 &<>。"""
    if parse_mode and parse_mode.upper() == "HTML":
        return html_to_mrkdwn(message)
    if parse_mode:  # Markdown／MarkdownV2：[文字](url) → <url|文字>，其餘語法與 Slack 相近
        return re.sub(r"\[([^\]]+)\]\((https?://[^)\s]+)\)", r"<\2|\1>",
                      message.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))
    return message.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def split_for_slack(text: str, limit: int = _SLACK_CHUNK_LIMIT) -> list:
    """切成 ≤ limit 的多段；優先在空行、其次換行邊界切。"""
    if len(text) <= limit:
        return [text]
    chunks, rest = [], text
    while len(rest) > limit:
        cut = rest.rfind("\n\n", 0, limit)
        if cut < limit // 2:
            cut = rest.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(rest[:cut].rstrip())
        rest = rest[cut:].lstrip()
    if rest:
        chunks.append(rest)
    return chunks


def _post_chunk(token: str, channel: str, text: str) -> bool:
    """送單一段；暫時性失敗有界重試。永不 raise。"""
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        wait = _BACKOFF_BASE * (2 ** (attempt - 1))
        transient = False
        try:
            resp = requests.post(
                _SLACK_URL,
                headers={"Authorization": f"Bearer {token}"},
                json={"channel": channel, "text": text},
                timeout=_TIMEOUT,
            )
            if resp.status_code == 200:
                data = resp.json()
                if data.get("ok"):
                    return True
                err = str(data.get("error"))[:80]
                print(f"⚠️ Slack ok:false error={err}")
                transient = err in _TRANSIENT_ERRORS
            else:
                print(f"⚠️ Slack HTTP {resp.status_code}")
                transient = resp.status_code == 429 or resp.status_code >= 500
                if resp.status_code == 429:
                    try:
                        wait = max(wait, min(float(resp.headers.get("Retry-After", wait)), _RETRY_AFTER_CAP))
                    except (TypeError, ValueError, AttributeError):
                        pass
        except Exception as e:
            print(f"⚠️ Slack 發送失敗: {type(e).__name__}")
            transient = isinstance(e, (requests.exceptions.Timeout, requests.exceptions.ConnectionError))
        if not transient or attempt == _MAX_ATTEMPTS:
            return False
        time.sleep(wait)
    return False


def send_slack(message: str, parse_mode=None, channel_kind: str = "alert") -> bool:
    """送 Slack；永不 raise。回傳是否全部成功（沒設 token 回 False 且不 log）。"""
    token = os.getenv("SLACK_BOT_TOKEN")
    if not token:
        return False
    try:
        env_name, default = _DEFAULT_CHANNELS.get(channel_kind, _DEFAULT_CHANNELS["alert"])
        channel = "#" + (os.getenv(env_name) or default).lstrip("#")
        chunks = split_for_slack(to_slack_text(message, parse_mode))
        total = len(chunks)
        all_ok = True
        for i, chunk in enumerate(chunks, 1):
            text = f"（{i}/{total}）\n{chunk}" if total > 1 else chunk
            if not _post_chunk(token, channel, text):
                all_ok = False
        return all_ok
    except Exception as e:  # 任何情況都不能影響 Telegram
        print(f"⚠️ Slack 發送失敗: {type(e).__name__}")
        return False
