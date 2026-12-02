"""twc_supply_system_monthly：解析 fail-loud、期別冪等、回修另存。"""
from __future__ import annotations

import hashlib
from unittest.mock import MagicMock

import pytest

from collectors import twc_supply_system_monthly as mod

HEAD = "統計年,統計月,供水系統別,供水戶數(戶),供水量(立方公尺)\n"


def _csv(period=(115, 9), n=60, bump=0):
    body = "".join(f'{period[0]},{period[1]},sys{i},"{1000 + i:,}",{5000 + i + bump}\n' for i in range(n))
    return ("﻿" + HEAD + body).encode("utf-8")


def test_parse_ok_and_period():
    rows = mod.parse_syst8(_csv())
    assert len(rows) == 60 and rows[0]["households"] == 1000 and rows[0]["supply_m3"] == 5000
    assert mod.period_of(rows) == (2026, 9)


def test_parse_missing_value_is_none_not_zero():
    raw = _csv().decode("utf-8-sig").replace("5000\n", "-\n", 1).encode()
    assert mod.parse_syst8(raw)[0]["supply_m3"] is None


@pytest.mark.parametrize("raw", [
    ("﻿Y,M,系統,戶,量\n115,9,a,1,1\n").encode(),            # 欄位改名
    _csv(n=10),                                                 # 系統數過少
    _csv().replace(b"115,9,sys1,", b"115,13,sys1,"),            # 月份超出範圍
])
def test_parse_fails_loud(raw):
    with pytest.raises(ValueError):
        mod.parse_syst8(raw)


class FakeS3:
    def __init__(self, existing=None):
        self.bucket = "b"
        self.objs = dict(existing or {})
        self.s3 = self
        self.puts = []

    def head(self, key):
        return {"Metadata": self.objs[key]} if key in self.objs else None

    def put_object(self, Bucket, Key, Body, Metadata, **_):
        self.puts.append(Key)
        self.objs[Key] = Metadata


def _collector(monkeypatch, content, s3):
    monkeypatch.setattr(mod.TwcSupplySystemMonthlyCollector, "__init__", lambda self: None)
    c = mod.TwcSupplySystemMonthlyCollector()
    resp = MagicMock(content=content)
    c._session = MagicMock(get=MagicMock(return_value=resp))
    c._s3 = s3
    return c


def test_new_period_stored_then_idempotent(monkeypatch):
    raw, s3 = _csv(), FakeS3()
    out = _collector(monkeypatch, raw, s3).collect()
    assert out["action"] == "stored" and out["s3_key"].endswith("2026-09.csv") and out["_source_date"] == "2026-09-01"
    assert s3.puts == [out["s3_key"]]
    assert _collector(monkeypatch, raw, s3).collect()["action"] == "unchanged"
    assert len(s3.puts) == 1


def test_revision_saved_separately_not_overwritten(monkeypatch):
    s3 = FakeS3()
    _collector(monkeypatch, _csv(), s3).collect()
    revised = _csv(bump=7)
    out = _collector(monkeypatch, revised, s3).collect()
    sha = hashlib.sha256(revised).hexdigest()[:8]
    assert out["action"] == "revision" and out["s3_key"].endswith(f"2026-09.rev-{sha}.csv")
    assert _collector(monkeypatch, revised, s3).collect()["action"] == "unchanged"
    assert len(s3.puts) == 2


def test_registered_and_default_off():
    import config
    from collectors.registry import COLLECTOR_REGISTRY
    assert config.TWC_SUPPLY_SYSTEM_MONTHLY_ENABLED is False
    names = COLLECTOR_REGISTRY if isinstance(COLLECTOR_REGISTRY, dict) else {e.cls.name: e for e in COLLECTOR_REGISTRY}
    assert "twc_supply_system_monthly" in names


def test_fetch_retries_transient_5xx_with_backoff():
    """water.gov.tw 短暫 503/連線錯誤不應讓整輪失敗：adapter 的 Retry 要對 GET 的 5xx 重試並 backoff。"""
    c = mod.TwcSupplySystemMonthlyCollector()
    r = c._session.get_adapter(mod.SOURCE_URL).max_retries
    assert r.is_retry("GET", 503) and r.is_retry("GET", 429)
    assert not r.is_retry("GET", 404)
    nxt = r.increment(method="GET", url="/x").increment(method="GET", url="/x")
    assert nxt.get_backoff_time() > 0


def test_fetch_retry_is_bounded_and_still_fails_terminally():
    c = mod.TwcSupplySystemMonthlyCollector()
    r = c._session.get_adapter(mod.SOURCE_URL).max_retries
    assert 0 < r.total <= 5 and r.backoff_factor > 0 and 503 in r.status_forcelist
    assert r.raise_on_status is False  # 耗盡後交給 raise_for_status，錯誤照舊上報
