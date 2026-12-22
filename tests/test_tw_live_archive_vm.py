"""external/tw_live_archive_vm：6 組「只存原始檔」收集器（離線；fixture 是 2026-12-18 實測回應裁小的樣本）。"""
import gzip
import importlib.util
import json
import sys
import tarfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
EXT = ROOT / "external/tw_live_archive_vm"
FIX = ROOT / "tests/fixtures/tw_live_archive"
TPE = timezone(timedelta(hours=8))
UTC = timezone.utc


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


@pytest.fixture()
def LA(tmp_path, monkeypatch):
    m = _load("live_archive_test", EXT / "live_archive.py")
    monkeypatch.setattr(m, "DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(m, "STATE_DIR", tmp_path / "state")
    monkeypatch.setattr(m.time, "sleep", lambda s: None)
    return m


@pytest.fixture()
def AR(tmp_path, monkeypatch):
    m = _load("archive_live_archive_test", EXT / "archive_live_archive.py")
    monkeypatch.setattr(m, "DATA_DIR", tmp_path / "data")
    monkeypatch.setattr(m, "BUCKET", "test-bucket")
    return m


def fx(name) -> bytes:
    return (FIX / name).read_bytes()


class Net:
    """假網路：url → Resp／Exception／list（依序消耗）；記錄每次呼叫的網址。"""

    def __init__(self, LA, table):
        self.LA, self.table, self.calls = LA, dict(table), []

    def __call__(self, url, hosts, timeout=40, attempts=2):
        self.calls.append(url)
        LA = self.LA
        LA.check_url(url, hosts)                       # 白名單照真的檢查
        v = self.table[url]
        if isinstance(v, list):
            v = v.pop(0) if len(v) > 1 else v[0]
        if isinstance(v, Exception):
            raise v
        return v if isinstance(v, LA.Resp) else LA.Resp(200, v)


def install(LA, monkeypatch, table):
    net = Net(LA, table)
    monkeypatch.setattr(LA, "http_get", net)
    return net


def urls(LA, source):
    return [p.url for p in LA.SIMPLE[source]]


def heartbeats(LA, source, day):
    p = LA.DATA_DIR / source / day.astimezone(TPE).strftime("%Y/%m/%d") / "heartbeat.jsonl"
    return [json.loads(x) for x in p.read_text().splitlines()]


def raw_files(LA, source, day):
    d = LA.DATA_DIR / source / day.astimezone(TPE).strftime("%Y/%m/%d")
    return sorted(f for f in d.iterdir() if f.name.endswith(".gz"))


NOON = datetime(2026, 12, 18, 4, 0, 5, tzinfo=UTC)       # 台北 12:00:05（營運時段）
SAMPLES = {
    "tpe_flights": ("flights.csv", None),
    "tymc_trains": ("tymc.json", None),
    "yushan_trails": ("yushan.json", None),
}


# ─── 正常 ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("source", ["tpe_flights", "tymc_trains", "yushan_trails"])
def test_normal_saves_raw_bytes_untouched(LA, monkeypatch, source):
    body = fx(SAMPLES[source][0])
    install(LA, monkeypatch, {urls(LA, source)[0]: body})
    assert LA.run_source(source, NOON) == 0
    (f,) = raw_files(LA, source, NOON)
    assert gzip.decompress(f.read_bytes()) == body              # 原始位元組一字不改
    assert f.name.startswith(f"{source}_20261218T040005Z.")     # UTC 抓取時間在檔名
    (hb,) = heartbeats(LA, source, NOON)
    assert hb["run_at_utc"] == "2026-12-18T04:00:05Z" and hb["status"] == "ok"
    assert hb["parts"][0]["status"] == "saved" and len(hb["parts"][0]["sha256"]) == 64


def test_wra_three_parts_saved_with_part_names(LA, monkeypatch):
    body = fx("wra_178988.json")
    ps = LA.SIMPLE["wra_catchment_rain"]
    assert all("sort=" not in p.url and p.url.endswith("?format=JSON") for p in ps)
    install(LA, monkeypatch, {p.url: body for p in ps})
    assert LA.run_source("wra_catchment_rain", NOON) == 0
    names = [f.name for f in raw_files(LA, "wra_catchment_rain", NOON)]
    assert [n.split("_")[-1].split(".")[0] for n in names] == ["178988", "178989", "178990"]


def test_gzip_transport_and_size_cap(LA):
    assert LA._gunzip_capped(gzip.compress(b"x" * 1000), 5000) == b"x" * 1000
    with pytest.raises(LA.FetchError):
        LA._gunzip_capped(gzip.compress(b"x" * 10000), 100)


# ─── 空、HTML 攔截頁、格式不符：不存檔、不蓋好資料、exit 1 ─────────────────────

BAD = {
    "empty": b"",
    "whitespace": b"  \n ",
    "html": (FIX / "block_page.html").read_bytes(),
}


@pytest.mark.parametrize("kind", list(BAD))
@pytest.mark.parametrize("source", ["tpe_flights", "tymc_trains", "yushan_trails"])
def test_bad_body_is_failure_not_saved(LA, monkeypatch, source, kind):
    install(LA, monkeypatch, {urls(LA, source)[0]: BAD[kind]})
    assert LA.run_source(source, NOON) == 1
    assert raw_files(LA, source, NOON) == []
    (hb,) = heartbeats(LA, source, NOON)
    assert hb["status"] == "failed" and hb["parts"][0]["status"] == "failed"
    assert "sha256" not in hb["parts"][0]


def test_wra_html_block_page_fails_all_parts(LA, monkeypatch):
    install(LA, monkeypatch, {p.url: BAD["html"] for p in LA.SIMPLE["wra_catchment_rain"]})
    assert LA.run_source("wra_catchment_rain", NOON) == 1
    assert [p["status"] for p in heartbeats(LA, "wra_catchment_rain", NOON)[0]["parts"]] == ["failed"] * 3


@pytest.mark.parametrize("source,body", [
    ("tpe_flights", b"a,b,c\n1,2,3\n"),                                    # 表頭不符
    ("tpe_flights", fx("flights.csv").split(b"\n", 6)[0] + b"\n" + b"\n".join(fx("flights.csv").split(b"\n")[1:11])),  # 列數過少
    ("tymc_trains", b"[1,2]"),                                             # 不是物件
    ("tymc_trains", b'{"foo":{}}'),                                        # 非 TRAIN_ 鍵
    ("tymc_trains", b'{"TRAIN_1":{"CarNo":"1"}}'),                         # 缺欄位
    ("tymc_trains", b"not json"),
    ("yushan_trails", b"{}"),
    ("yushan_trails", b"[]"),
    ("yushan_trails", b'[{"x":1}]'),
])
def test_wrong_shape_fails(LA, monkeypatch, source, body):
    install(LA, monkeypatch, {urls(LA, source)[0]: body})
    assert LA.run_source(source, NOON) == 1
    assert raw_files(LA, source, NOON) == []


def test_wra_wrong_shape(LA, monkeypatch):
    p0, p1, p2 = LA.SIMPLE["wra_catchment_rain"]
    install(LA, monkeypatch, {p0.url: fx("wra_178988.json"), p1.url: b"[]", p2.url: b'{"x":1}'})
    assert LA.run_source("wra_catchment_rain", NOON) == 1
    hb = heartbeats(LA, "wra_catchment_rain", NOON)[0]
    assert [p["status"] for p in hb["parts"]] == ["saved", "failed", "failed"]   # 好的那份照存
    assert len(raw_files(LA, "wra_catchment_rain", NOON)) == 1


def test_http_error_and_network_error_fail(LA, monkeypatch):
    install(LA, monkeypatch, {urls(LA, "tpe_flights")[0]: LA.FetchError("HTTP 503")})
    assert LA.run_source("tpe_flights", NOON) == 1
    assert heartbeats(LA, "tpe_flights", NOON)[0]["parts"][0]["error"].endswith("HTTP 503")


# ─── hash 未變：不重存、記心跳；壞掉不蓋好資料；跨日再存 ───────────────────────

def test_unchanged_not_resaved_but_heartbeat_recorded(LA, monkeypatch):
    install(LA, monkeypatch, {urls(LA, "yushan_trails")[0]: fx("yushan.json")})
    for i in range(3):
        assert LA.run_source("yushan_trails", NOON + timedelta(hours=i)) == 0
    assert len(raw_files(LA, "yushan_trails", NOON)) == 1
    assert [h["parts"][0]["status"] for h in heartbeats(LA, "yushan_trails", NOON)] == ["saved", "unchanged", "unchanged"]
    st = LA.load_state("yushan_trails")["parts"]["_"]
    assert st["last_ok_utc"] == "2026-12-18T06:00:05Z" and st["last_saved_utc"] == "2026-12-18T04:00:05Z"


def test_changed_content_saved_again_and_change_time_updated(LA, monkeypatch):
    u = urls(LA, "yushan_trails")[0]
    install(LA, monkeypatch, {u: [fx("yushan.json"), fx("yushan.json").replace(b"3", b"4", 1)]})
    LA.run_source("yushan_trails", NOON)
    LA.run_source("yushan_trails", NOON + timedelta(hours=1))
    assert len(raw_files(LA, "yushan_trails", NOON)) == 2
    assert LA.load_state("yushan_trails")["parts"]["_"]["last_change_utc"] == "2026-12-18T05:00:05Z"


def test_failure_does_not_clobber_good_state(LA, monkeypatch):
    u = urls(LA, "yushan_trails")[0]
    net = install(LA, monkeypatch, {u: [fx("yushan.json"), b"<html>oops</html>", fx("yushan.json")]})
    LA.run_source("yushan_trails", NOON)
    sha = LA.load_state("yushan_trails")["parts"]["_"]["sha256"]
    assert LA.run_source("yushan_trails", NOON + timedelta(hours=1)) == 1
    assert LA.load_state("yushan_trails")["parts"]["_"]["sha256"] == sha
    assert LA.run_source("yushan_trails", NOON + timedelta(hours=2)) == 0
    assert [h["parts"][0]["status"] for h in heartbeats(LA, "yushan_trails", NOON)] == ["saved", "failed", "unchanged"]
    assert len(raw_files(LA, "yushan_trails", NOON)) == 1
    assert len(net.calls) == 3


def test_first_good_fetch_of_each_taipei_day_is_saved(LA, monkeypatch):
    install(LA, monkeypatch, {urls(LA, "yushan_trails")[0]: fx("yushan.json")})
    LA.run_source("yushan_trails", datetime(2026, 12, 18, 15, 30, tzinfo=UTC))   # 台北 23:30
    LA.run_source("yushan_trails", datetime(2026, 12, 18, 16, 30, tzinfo=UTC))   # 台北隔天 00:30 → 內容沒變也要存
    day2 = datetime(2026, 12, 18, 16, 30, tzinfo=UTC)
    assert len(raw_files(LA, "yushan_trails", day2)) == 1
    assert heartbeats(LA, "yushan_trails", day2)[0]["parts"][0]["status"] == "saved"


# ─── 桃捷收班 ────────────────────────────────────────────────────────────────

def test_tymc_empty_object_ok_only_when_off_service(LA, monkeypatch):
    u = urls(LA, "tymc_trains")[0]
    install(LA, monkeypatch, {u: b"{}"})
    night = datetime(2026, 12, 17, 18, 0, tzinfo=UTC)         # 台北 02:00
    assert LA.run_source("tymc_trains", night) == 0
    hb = heartbeats(LA, "tymc_trains", night)[0]
    assert hb["parts"][0]["status"] == "empty_ok" and raw_files(LA, "tymc_trains", night) == []
    assert LA.run_source("tymc_trains", NOON) == 1            # 營運時段空物件＝異常
    assert heartbeats(LA, "tymc_trains", NOON)[-1]["parts"][0]["status"] == "failed"


@pytest.mark.parametrize("body", [b"", b"null", b"[]"])
def test_tymc_zero_bytes_or_non_object_fails_even_at_night(LA, monkeypatch, body):
    install(LA, monkeypatch, {urls(LA, "tymc_trains")[0]: body})
    assert LA.run_source("tymc_trains", datetime(2026, 12, 17, 18, 0, tzinfo=UTC)) == 1


# ─── 網址白名單 ──────────────────────────────────────────────────────────────

def test_check_url_https_and_host_whitelist(LA):
    h = frozenset({"a.example"})
    LA.check_url("https://a.example/x", h)
    for bad in ("http://a.example/x", "https://b.example/x", "ftp://a.example/x"):
        with pytest.raises(LA.FetchError):
            LA.check_url(bad, h)


def test_redirect_to_other_host_is_blocked(LA):
    import urllib.request as ur
    h = LA._SafeRedirect(frozenset({"a.example"}))
    req = ur.Request("https://a.example/x")
    with pytest.raises(LA.FetchError):
        h.redirect_request(req, None, 302, "Found", {}, "https://evil.example/y")
    with pytest.raises(LA.FetchError):
        h.redirect_request(req, None, 302, "Found", {}, "http://a.example/y")


# ─── office_queues ───────────────────────────────────────────────────────────

def office_table(LA, **over):
    specs, _, _ = LA.office_specs_from_index(fx("office_index.csv"))
    t = {LA.INDEX_URL: fx("office_index.csv"), LA.BOCA_URL: fx("boca.xml")}
    t.update({s.url: fx("office_A01.json") for s in specs})
    t.update(over)
    return t


def office_hb(LA, day=NOON, i=-1):
    hb = heartbeats(LA, "office_queues", day)[i]
    return hb, {p["part"]: p for p in hb["parts"]}


def test_office_index_upgrades_whitelisted_http_to_https(LA):
    specs, skipped, shared = LA.office_specs_from_index(fx("office_index.csv"))
    assert len(specs) == 27 and skipped == []                                # 28 列、27 個不重複網址
    assert all(s.url.startswith("https://") for s in specs)
    assert any(s.url == "https://www.xinzhuang.url.tw/Xinzhuang.json" for s in specs)
    assert shared == [{"url": "https://www.sanxia.url.tw/image/Sanxia_1.json", "offices": ["樹林北大工作站", "三峽北大工作站"]}]
    assert all(s.attempts == 1 and s.timeout == 8 for s in specs)
    assert "*" not in "".join(LA.OFFICE_HOSTS)


def test_office_unknown_host_still_rejected_and_non_http_schemes(LA):
    rows = [("甲", "http://www.evil.url.tw/a.json"), ("乙", "https://www.evil.example/a.json"),
            ("丙", "ftp://www.xinzhuang.url.tw/a.json"), ("丁", "http://www.xinzhuang.url.tw/ok.json"),
            ("戊", "")] + [(f"所{n}", f"http://www.zhon.url.tw/Z{n}.json") for n in range(10)]
    csvb = "number,x,household_registration_office,waiting_number\n" + "".join(
        f"{i},c,{o},{u}\n" for i, (o, u) in enumerate(rows))
    specs, skipped, _ = LA.office_specs_from_index(csvb.encode())
    assert len(specs) == 11 and all(s.url.startswith("https://") for s in specs)
    assert [k["office"] for k in skipped] == ["甲", "乙", "丙", "戊"]
    assert any("主機不在白名單" in k["reason"] for k in skipped[:2])


def test_office_http_url_never_requested(LA, monkeypatch):
    net = install(LA, monkeypatch, office_table(LA))
    LA.run_source("office_queues", NOON)
    assert net.calls and all(c.startswith("https://") for c in net.calls)
    with pytest.raises(LA.FetchError):                                       # 即使有人直接叫 http_get 也不行
        LA.http_get("http://www.xinzhuang.url.tw/Xinzhuang.json", LA.OFFICE_HOSTS)


def test_office_run_saves_parts_and_index_once_per_day(LA, monkeypatch):
    net = install(LA, monkeypatch, office_table(LA))
    assert LA.run_source("office_queues", NOON) == 0
    names = sorted(f.name.split("_", 3)[-1].split(".")[0] for f in raw_files(LA, "office_queues", NOON))
    assert len(names) == 27 + 2 and "boca" in names and "index" in names
    hb, parts = office_hb(LA)
    assert hb["status"] == "ok" and hb["skipped_policy"] == 0
    assert hb["shared_urls"][0]["offices"] == ["樹林北大工作站", "三峽北大工作站"]   # 心跳留下哪兩所共用
    assert LA.run_source("office_queues", NOON + timedelta(minutes=5)) == 0
    assert net.calls.count(LA.INDEX_URL) == 1                                # 同一台北日只抓一次索引
    hb2, parts2 = office_hb(LA)
    assert "shared_urls" not in hb2 and all(p["status"] == "unchanged" for p in parts2.values())


def test_office_one_bad_small_site_is_partial_exit0(LA, monkeypatch, caplog):
    caplog.set_level("INFO")
    specs, _, _ = LA.office_specs_from_index(fx("office_index.csv"))
    install(LA, monkeypatch, office_table(LA, **{specs[1].url: LA.FetchError("timed out")}))
    assert LA.run_source("office_queues", NOON) == 0
    hb, parts = office_hb(LA)
    assert hb["status"] == "partial" and parts[specs[1].name]["status"] == "failed" and parts["boca"]["status"] == "saved"
    msgs = [(r.levelname, r.getMessage()) for r in caplog.records]
    assert any(l == "WARNING" and "partial" in m for l, m in msgs)
    assert any(l == "INFO" and ": ok " in m for l, m in msgs) and not any(l == "ERROR" for l, m in msgs)


def test_office_html_block_page_from_one_site_is_partial(LA, monkeypatch):
    specs, _, _ = LA.office_specs_from_index(fx("office_index.csv"))
    install(LA, monkeypatch, office_table(LA, **{specs[2].url: BAD["html"]}))
    assert LA.run_source("office_queues", NOON) == 0
    assert office_hb(LA)[0]["status"] == "partial"


def test_office_failure_ratio_threshold(LA, monkeypatch):
    specs, _, _ = LA.office_specs_from_index(fx("office_index.csv"))
    bad = lambda n: {s.url: LA.FetchError("down") for s in specs[:n]}       # 27 所：5 所＝18.5%、6 所＝22.2%
    net = install(LA, monkeypatch, office_table(LA, **bad(5)))
    assert LA.run_source("office_queues", NOON) == 0 and office_hb(LA)[0]["status"] == "partial"
    net.table.update(bad(6))
    assert LA.run_source("office_queues", NOON + timedelta(minutes=5)) == 1
    assert office_hb(LA)[0]["status"] == "failed"


def test_office_boca_failure_exit1(LA, monkeypatch):
    install(LA, monkeypatch, office_table(LA, **{LA.BOCA_URL: LA.FetchError("HTTP 500")}))
    assert LA.run_source("office_queues", NOON) == 1
    hb, parts = office_hb(LA)
    assert hb["status"] == "failed" and parts["A01"]["status"] == "saved"


def test_office_index_failure_with_cache_is_partial_without_cache_is_failure(LA, monkeypatch):
    net = install(LA, monkeypatch, office_table(LA))
    nxt = NOON + timedelta(days=1)
    LA.run_source("office_queues", NOON)
    net.table[LA.INDEX_URL] = b"<html>blocked</html>"
    assert LA.run_source("office_queues", nxt) == 0                          # 有快取：沿用，記 partial
    hb, parts = office_hb(LA, nxt)
    assert hb["status"] == "partial" and parts["index"]["status"] == "failed" and parts["A01"]["status"] == "saved"
    assert LA.load_state("office_queues")["index_day"] == "2026-12-18"       # 失敗不推進，下一輪重抓
    (LA.STATE_DIR / "office_queues.json").unlink()                           # 無快取
    assert LA.run_source("office_queues", nxt + timedelta(minutes=5)) == 1


def test_office_budget_exhausted_still_writes_heartbeat(LA, monkeypatch):
    import types
    clock = {"t": 0.0}
    monkeypatch.setattr(LA, "time", types.SimpleNamespace(monotonic=lambda: clock["t"], sleep=lambda s: None))
    base = Net(LA, office_table(LA))

    def slow(url, hosts, timeout=40, attempts=2):
        clock["t"] += 50                                                     # 每個請求「花」50 秒
        return base(url, hosts, timeout, attempts)

    monkeypatch.setattr(LA, "http_get", slow)
    assert LA.run_source("office_queues", NOON) == 1                         # 其餘小站全砍 → 超過 20%
    hb, parts = office_hb(LA)
    assert hb["status"] == "failed" and hb["budget_exhausted"] is True
    over = [p for p in hb["parts"] if p["status"] == "failed"]
    assert over and all(p["error"].startswith("budget") for p in over)
    assert len(base.calls) == 4                                              # index、boca、2 所；之後不再發請求
    assert (LA.STATE_DIR / "office_queues.json").exists()                    # state 也寫了
    assert len(raw_files(LA, "office_queues", NOON)) == 4


def test_boca_and_office_validators_reject_html_and_wrong_root(LA):
    for v, ok in ((LA.validate_boca, "boca.xml"), (LA.validate_office, "office_A01.json")):
        v(fx(ok), NOON)
        with pytest.raises(LA.ValidationError):
            v(BAD["html"], NOON)
        with pytest.raises(LA.ValidationError):
            v(b"", NOON)
    with pytest.raises(LA.ValidationError):
        LA.validate_boca(b"<?xml version='1.0'?><feed></feed>", NOON)


def test_big5_body_validates_and_is_stored_untouched(LA, monkeypatch):
    body = fx("office_xinzhuang_big5.json")
    with pytest.raises(UnicodeDecodeError):
        body.decode("utf-8")
    assert LA.validate_office(body, NOON)["services"] >= 1
    specs, _, _ = LA.office_specs_from_index(fx("office_index.csv"))
    xz = next(s for s in specs if "xinzhuang" in s.url and s.url.endswith("Xinzhuang.json"))
    install(LA, monkeypatch, office_table(LA, **{xz.url: body}))
    assert LA.run_source("office_queues", NOON) == 0
    (f,) = [f for f in raw_files(LA, "office_queues", NOON) if f.name.endswith(f"_{xz.name}.json.gz")]
    assert gzip.decompress(f.read_bytes()) == body                           # Big5 原位元組


# ─── 歸檔 ────────────────────────────────────────────────────────────────────

class FakeS3:
    def __init__(self, fail_upload=False, corrupt_size=False, existing=()):
        self.objs = {k: 1 for k in existing}
        self.fail_upload, self.corrupt_size, self.uploads = fail_upload, corrupt_size, {}

    def upload_file(self, path, bucket, key, ExtraArgs=None):
        if self.fail_upload:
            raise OSError("boom")
        data = Path(path).read_bytes()
        self.uploads[key] = data
        self.objs[key] = len(data) + (1 if self.corrupt_size else 0)

    def head(self, s3, key):
        return self.objs.get(key)


def make_day(AR, source, ymd, files):
    d = AR.DATA_DIR / source / ymd
    d.mkdir(parents=True)
    for n, b in files.items():
        (d / n).write_bytes(b)
    return d


TODAY = datetime(2026, 12, 18, tzinfo=TPE)


def test_archive_cross_day_packs_all_extensions_and_leaves_today(AR):
    a = make_day(AR, "tpe_flights", "2026/12/16", {"tpe_flights_x.csv.gz": b"c", "heartbeat.jsonl": b"{}\n"})
    b = make_day(AR, "tpe_flights", "2026/12/17", {"tpe_flights_y.csv.gz": b"d", "heartbeat.jsonl": b"{}\n"})
    t = make_day(AR, "tpe_flights", "2026/12/18", {"tpe_flights_z.csv.gz": b"e"})
    s3 = FakeS3()
    assert AR.archive_all(s3, TODAY, ("tpe_flights",), 1, s3.head) == 0
    assert sorted(s3.uploads) == ["tpe_flights/archives/2026-12-16.tar.gz", "tpe_flights/archives/2026-12-17.tar.gz"]
    import io
    names = tarfile.open(fileobj=io.BytesIO(gzip.decompress(s3.uploads["tpe_flights/archives/2026-12-16.tar.gz"]))).getnames()
    assert sorted(names) == ["heartbeat.jsonl", "tpe_flights_x.csv.gz"]       # .csv.gz 與 .jsonl 都有收
    assert not a.exists() and not b.exists() and t.exists()


def test_upload_failure_keeps_local_files(AR):
    d = make_day(AR, "yushan_trails", "2026/12/16", {"yushan_trails_a.json.gz": b"x"})
    s3 = FakeS3(fail_upload=True)
    assert AR.archive_all(s3, TODAY, ("yushan_trails",), 1, s3.head) == 1
    assert (d / "yushan_trails_a.json.gz").exists() and not list(AR.DATA_DIR.glob(".tmp_*"))


def test_size_mismatch_keeps_local_files(AR):
    d = make_day(AR, "yushan_trails", "2026/12/16", {"yushan_trails_a.json.gz": b"x"})
    s3 = FakeS3(corrupt_size=True)
    assert AR.archive_all(s3, TODAY, ("yushan_trails",), 1, s3.head) == 1
    assert d.exists()


def test_existing_s3_object_not_overwritten(AR):
    d = make_day(AR, "yushan_trails", "2026/12/16", {"yushan_trails_a.json.gz": b"x"})
    s3 = FakeS3(existing=["yushan_trails/archives/2026-12-16.tar.gz"])
    assert AR.archive_all(s3, TODAY, ("yushan_trails",), 1, s3.head) == 1
    assert s3.uploads == {} and d.exists()


def test_empty_dir_removed_but_tmp_only_dir_kept(AR):
    e = AR.DATA_DIR / "tymc_trains" / "2026/12/15"
    e.mkdir(parents=True)
    k = make_day(AR, "tymc_trains", "2026/12/16", {"tymc_trains_a.json.gz.tmp": b"half"})
    s3 = FakeS3()
    assert AR.archive_all(s3, TODAY, ("tymc_trains",), 1, s3.head) == 1       # tmp-only 目錄算失敗（留給人看）
    assert not e.exists() and k.exists() and s3.uploads == {}


def test_retention_floor_is_one_day(AR, monkeypatch):
    monkeypatch.setenv("ARCHIVE_RETENTION_DAYS", "0")
    m = _load("archive_live_archive_test2", EXT / "archive_live_archive.py")
    assert m.RETENTION_DAYS == 1


def test_collect_then_archive_roundtrip(LA, AR, monkeypatch):
    install(LA, monkeypatch, {urls(LA, "yushan_trails")[0]: fx("yushan.json")})
    LA.run_source("yushan_trails", datetime(2026, 12, 16, 4, 0, tzinfo=UTC))
    LA.run_source("yushan_trails", datetime(2026, 12, 16, 5, 0, tzinfo=UTC))
    s3 = FakeS3()
    assert AR.archive_all(s3, TODAY, ("yushan_trails",), 1, s3.head) == 0
    import io
    t = tarfile.open(fileobj=io.BytesIO(gzip.decompress(s3.uploads["yushan_trails/archives/2026-12-16.tar.gz"])))
    names = t.getnames()
    assert "heartbeat.jsonl" in names and len(names) == 2                    # 1 份資料（第二次 unchanged）＋心跳
    hb = [json.loads(x) for x in t.extractfile("heartbeat.jsonl").read().decode().splitlines()]
    assert [h["parts"][0]["status"] for h in hb] == ["saved", "unchanged"]


@pytest.mark.parametrize("first", ["closed", "timeout", "html", "both_timeout"])
def test_tymc_transient_retry_stays_in_one_round(LA, monkeypatch, first):
    import io
    from http.client import RemoteDisconnected
    from types import SimpleNamespace

    calls = []
    waits = []

    def fake_open(req, timeout):
        calls.append(timeout)
        if len(calls) == 1 and first == "closed":
            raise RemoteDisconnected("connection closed")
        if first == "both_timeout" or (first == "timeout" and len(calls) == 1):
            raise TimeoutError("timeout")
        raw = io.BytesIO((FIX / ("block_page.html" if first == "html" else "tymc.json")).read_bytes())
        raw.status, raw.headers = 200, {}
        return raw

    monkeypatch.setattr(LA.request, "build_opener", lambda *a: SimpleNamespace(open=fake_open))
    monkeypatch.setattr(LA.time, "sleep", waits.append)
    failed = first in ("html", "both_timeout")
    assert LA.run_source("tymc_trains", NOON) == int(failed)
    assert len(calls) == (1 if first == "html" else 2)
    assert waits == ([] if first == "html" else [3])
    assert sum(calls) + sum(waits) < 45
    beats = heartbeats(LA, "tymc_trains", NOON)
    assert len(beats) == 1
    assert beats[0]["parts"][0]["status"] == ("failed" if failed else "saved")
    assert len(raw_files(LA, "tymc_trains", NOON)) == int(not failed)


def test_wrapper_timeout_covers_worst_case_of_every_simple_source(LA):
    """wrapper 的 timeout 必須大於該來源最壞耗時（逾時×次數＋退避 3、8 秒），否則第一個 endpoint 逾時就會殺掉整輪。"""
    import re
    sh = (EXT / "run_live_archive.sh").read_text()
    default = int(re.search(r"\*\) TIMEOUT_SEC=\$\{[^:]+:-(\d+)\}", sh).group(1))
    per_src = {m.group(1): int(m.group(2))
               for m in re.finditer(r"^\s*(\w+)\) TIMEOUT_SEC=\$\{[^:]+:-(\d+)\}", sh, re.M)}
    for src, specs in LA.SIMPLE.items():
        limit = per_src.get(src, default)
        worst = sum(s.attempts * s.timeout + sum((3, 8)[:s.attempts - 1]) for s in specs)
        budget = LA.RUN_BUDGET_S.get(src)
        # 最壞 = 全部 part 都跑滿；有整輪預算時再取「預算＋一個 part」（預算只在 part 之間檢查）的較小者
        need = min(worst, budget + max(s.attempts * s.timeout + sum((3, 8)[:s.attempts - 1]) for s in specs)) if budget else worst
        assert limit > need, f"{src}: wrapper {limit}s <= 最壞 {need}s"


# ─── 最新檔放 R2（網站 Monitor 讀）───────────────────────────────────────────

ALERT_ROW = {"流域名稱": "淡水河", "水位站名": "橫溪橋", "河川名稱": "橫溪", "一級警戒水位": "25", "二級警戒水位": "", "三級警戒水位": ""}


def _alerts(n):
    return json.dumps([{**ALERT_ROW, "水位站名": f"站{i}"} for i in range(n)], ensure_ascii=False).encode()


def _r2_env(LA, monkeypatch):
    for k, v in zip(LA.R2_KEYS, ("AKIDEXAMPLE", "secretexample", "https://acct.r2.example", "bkt")):
        monkeypatch.setenv(k, v)


def _no_r2_env(LA, monkeypatch):
    for k in LA.R2_KEYS:
        monkeypatch.delenv(k, raising=False)


def test_alert_levels_published_every_run_even_if_unchanged(LA, monkeypatch):
    _r2_env(LA, monkeypatch)
    puts = []
    monkeypatch.setattr(LA, "r2_put", lambda key, body, ctype, now: puts.append((key, body, ctype)))
    body = _alerts(200)
    install(LA, monkeypatch, {urls(LA, "wra_river_alert_levels")[0]: body})
    for i in range(2):
        assert LA.run_source("wra_river_alert_levels", NOON + timedelta(hours=i)) == 0
    assert puts == [("live/tw/wra_river_alert_levels/latest.json", body, "application/json; charset=utf-8")] * 2
    assert [p["status"] for p in heartbeats(LA, "wra_river_alert_levels", NOON)[1]["parts"]] == ["unchanged", "published"]


@pytest.mark.parametrize("bad", [b"", b"<html>blocked</html>", b"[]", _alerts(5), json.dumps([{"x": 1}] * 200).encode()])
def test_bad_body_never_overwrites_r2(LA, monkeypatch, bad):
    _r2_env(LA, monkeypatch)
    monkeypatch.setattr(LA, "r2_put", lambda *a, **k: pytest.fail("壞內容不可寫 R2"))
    install(LA, monkeypatch, {urls(LA, "wra_river_alert_levels")[0]: bad})
    assert LA.run_source("wra_river_alert_levels", NOON) == 1


def test_r2_failure_fails_run_but_keeps_raw(LA, monkeypatch):
    _r2_env(LA, monkeypatch)
    calls = []

    def boom(*a, **k):
        calls.append(1)
        raise LA.error.URLError("down")
    monkeypatch.setattr(LA, "r2_put", boom)
    install(LA, monkeypatch, {urls(LA, "tpe_flights")[0]: fx("flights.csv")})
    assert LA.run_source("tpe_flights", NOON) == 1
    assert len(calls) == 2 and len(raw_files(LA, "tpe_flights", NOON)) == 1
    assert heartbeats(LA, "tpe_flights", NOON)[0]["parts"][1]["status"] == "failed"


def test_without_r2_keys_is_skipped_and_other_sources_untouched(LA, monkeypatch):
    _no_r2_env(LA, monkeypatch)
    install(LA, monkeypatch, {urls(LA, "tpe_flights")[0]: fx("flights.csv"), urls(LA, "yushan_trails")[0]: fx("yushan.json")})
    assert LA.run_source("tpe_flights", NOON) == 0
    assert heartbeats(LA, "tpe_flights", NOON)[0]["parts"][1]["status"] == "skipped"
    assert LA.run_source("yushan_trails", NOON) == 0
    assert len(heartbeats(LA, "yushan_trails", NOON)[0]["parts"]) == 1


def test_r2_signature_matches_botocore(LA, monkeypatch):
    """自寫的 SigV4 要和 botocore 對同一請求算出同一簽章。"""
    auth = pytest.importorskip("botocore.auth")
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    _r2_env(LA, monkeypatch)
    seen = {}

    class Opener:
        def open(self, req, timeout):
            seen["req"] = req
            import io
            return io.BytesIO(b"")
    monkeypatch.setattr(LA.request, "build_opener", lambda *a: Opener())
    LA.r2_put("live/tw/x/latest.csv", b"abc", "text/csv; charset=utf-8", NOON)
    got = seen["req"]
    assert got.full_url == "https://acct.r2.example/bkt/live/tw/x/latest.csv" and got.get_method() == "PUT"
    ref = AWSRequest("PUT", got.full_url, data=b"abc", headers={
        "cache-control": "public, max-age=60", "content-type": "text/csv; charset=utf-8", "host": "acct.r2.example",
        "x-amz-content-sha256": LA.hashlib.sha256(b"abc").hexdigest(), "x-amz-date": "20261218T040005Z"})
    ref.context["timestamp"] = "20261218T040005Z"
    signer = auth.S3SigV4Auth(Credentials("AKIDEXAMPLE", "secretexample"), "s3", "auto")
    canon = signer.canonical_request(ref)
    assert got.get_header("Authorization").endswith("Signature=" + signer.signature(signer.string_to_sign(ref, canon), ref))
