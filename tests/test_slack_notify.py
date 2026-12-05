"""Slack 雙發：不影響 Telegram、無 token 不發、失敗只 log。"""

import pytest

import config
from utils import notify, slack_notify


class _Resp:
    def __init__(self, status=200, body=None):
        self.status_code = status
        self._body = body if body is not None else {"ok": True}
        self.text = str(self._body)

    def json(self):
        return self._body


@pytest.fixture(autouse=True)
def sleeps(monkeypatch):
    out = []
    monkeypatch.setattr(slack_notify.time, "sleep", lambda s: out.append(s))
    return out


@pytest.fixture
def calls(monkeypatch):
    out = []

    def fake_post(url, **kw):
        out.append((url, kw))
        return _Resp()

    monkeypatch.setattr(notify.requests, "post", fake_post)
    monkeypatch.setattr(slack_notify.requests, "post", fake_post)
    monkeypatch.setattr(config, "TELEGRAM_BOT_TOKEN", "tg-token")
    monkeypatch.setattr(config, "TELEGRAM_CHAT_ID", "123")
    return out


def _slack(calls):
    return [c for c in calls if "slack.com" in c[0]]


def _tg(calls):
    return [c for c in calls if "telegram.org" in c[0]]


def test_no_token_telegram_only(calls, monkeypatch):
    monkeypatch.delenv("SLACK_BOT_TOKEN", raising=False)
    assert notify.send_telegram("hi", parse_mode=None) is True
    assert len(_tg(calls)) == 1 and _slack(calls) == []


def test_with_token_dual_send_and_channels(calls, monkeypatch):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-secret")
    monkeypatch.delenv("SLACK_CHANNEL_ALERT", raising=False)
    monkeypatch.delenv("SLACK_CHANNEL_DAILY", raising=False)
    assert notify.send_telegram("a", parse_mode=None) is True
    assert notify.send_telegram("d", parse_mode=None, slack_channel="daily") is True
    assert len(_tg(calls)) == 2
    s = _slack(calls)
    assert [c[1]["json"]["channel"] for c in s] == ["#pulse-紅燈", "#pulse-日報"]
    assert s[0][1]["headers"]["Authorization"] == "Bearer xoxb-secret"


def test_channel_env_override(calls, monkeypatch):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    monkeypatch.setenv("SLACK_CHANNEL_ALERT", "#other")
    notify.send_telegram("a", parse_mode=None)
    assert _slack(calls)[0][1]["json"]["channel"] == "#other"


def test_slack_failure_does_not_affect_telegram(monkeypatch, capsys):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-secret")
    monkeypatch.setattr(config, "TELEGRAM_BOT_TOKEN", "tg")
    monkeypatch.setattr(config, "TELEGRAM_CHAT_ID", "1")
    seen = []

    def post(url, **kw):
        if "slack.com" in url:
            raise TimeoutError("boom xoxb-secret")
        seen.append(url)
        return _Resp()

    monkeypatch.setattr(notify.requests, "post", post)
    assert notify.send_telegram("x", parse_mode=None) is True
    assert len(seen) == 1
    assert "xoxb-secret" not in capsys.readouterr().out


@pytest.mark.parametrize("resp", [_Resp(500), _Resp(200, {"ok": False, "error": "channel_not_found"})])
def test_slack_http_or_ok_false_only_logs(calls, monkeypatch, resp, capsys):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    monkeypatch.setattr(slack_notify.requests, "post", lambda *a, **k: resp)
    assert slack_notify.send_slack("m") is False
    assert "Slack" in capsys.readouterr().out


def test_telegram_failure_value_preserved(monkeypatch):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    monkeypatch.setattr(config, "TELEGRAM_BOT_TOKEN", "")
    monkeypatch.setattr(config, "TELEGRAM_CHAT_ID", "")
    sent = []
    monkeypatch.setattr(slack_notify.requests, "post", lambda *a, **k: sent.append(1) or _Resp())
    assert notify.send_telegram("x", parse_mode=None) is False
    assert sent  # Slack 仍獨立發出


def test_html_to_mrkdwn():
    src = '<b>紅燈</b> <code>a_b</code> <a href="https://x.io/?a=1&amp;b=2">連結</a> &lt;tag&gt; <i>斜</i><br>'
    assert slack_notify.html_to_mrkdwn(src) == "*紅燈* `a_b` <https://x.io/?a=1&amp;b=2|連結> <tag> _斜_"


def test_plain_text_escapes_and_markdown_link():
    assert slack_notify.to_slack_text("a<b>&c", None) == "a&lt;b&gt;&amp;c"
    assert slack_notify.to_slack_text("[網站](https://x.io)", "Markdown") == "<https://x.io|網站>"


def test_split_over_3500():
    text = "\n\n".join("x" * 1000 for _ in range(8))
    chunks = slack_notify.split_for_slack(text)
    assert len(chunks) > 1 and all(len(c) <= 3500 for c in chunks)
    assert slack_notify.split_for_slack("short") == ["short"]


def test_long_message_sent_in_parts(calls, monkeypatch):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    slack_notify.send_slack("\n\n".join("y" * 1500 for _ in range(5)))
    s = _slack(calls)
    assert len(s) >= 2 and s[0][1]["json"]["text"].startswith("（1/")


def test_slack_transient_failure_retries_then_succeeds(monkeypatch, sleeps):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    seq = [_Resp(503), requests_timeout(), _Resp()]

    def post(*a, **k):
        r = seq.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(slack_notify.requests, "post", post)
    assert slack_notify.send_slack("m") is True
    assert seq == [] and sleeps == [1.0, 2.0]


def test_slack_retry_is_bounded(monkeypatch, sleeps):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    n = []
    monkeypatch.setattr(slack_notify.requests, "post", lambda *a, **k: n.append(1) or _Resp(500))
    assert slack_notify.send_slack("m") is False
    assert len(n) == 3 and len(sleeps) == 2


def test_slack_429_honours_capped_retry_after(monkeypatch, sleeps):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    r = _Resp(429)
    r.headers = {"Retry-After": "999"}
    seq = [r, _Resp()]
    monkeypatch.setattr(slack_notify.requests, "post", lambda *a, **k: seq.pop(0))
    assert slack_notify.send_slack("m") is True
    assert sleeps == [slack_notify._RETRY_AFTER_CAP]


def test_slack_permanent_error_not_retried(monkeypatch, sleeps):
    monkeypatch.setenv("SLACK_BOT_TOKEN", "t")
    n = []
    monkeypatch.setattr(slack_notify.requests, "post",
                        lambda *a, **k: n.append(1) or _Resp(200, {"ok": False, "error": "invalid_auth"}))
    assert slack_notify.send_slack("m") is False
    assert len(n) == 1 and sleeps == []


def requests_timeout():
    return slack_notify.requests.exceptions.Timeout("t")
