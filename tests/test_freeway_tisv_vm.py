"""HiCloud VM 高公局交通資料庫收集器（external/freeway_tisv_vm/）離線測試：不連網、不碰 S3／R2、不讀 .env。"""
import gzip
import io
import json
import sys
import urllib.error
from datetime import datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "external" / "freeway_tisv_vm"
FIX = ROOT / "tests" / "fixtures" / "freeway_tisv"
sys.path.insert(0, str(ROOT / "external" / "vm_common"))
sys.path.insert(0, str(APP))
import motc20 as M  # noqa: E402
import replay as R  # noqa: E402
import tdcs as D  # noqa: E402
import tisv_common as T  # noqa: E402

TZ = T.TZ


# ---------- 假 S3／opener ----------
class FakeS3:
    def __init__(self, existing=None):
        self.objs = dict(existing or {})
        self.puts = []

    def head_object(self, Bucket, Key):
        from botocore.exceptions import ClientError
        if Key not in self.objs:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objs[Key])}

    def upload_file(self, path, Bucket, Key, ExtraArgs=None):
        self.objs[Key] = Path(path).read_bytes()
        self.puts.append(Key)

    def put_object(self, Bucket, Key, Body, **kw):
        self.objs[Key] = Body
        self.puts.append(Key)

    def get_object(self, Bucket, Key):
        from botocore.exceptions import ClientError
        if Key not in self.objs:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objs[Key])}


class Resp:
    def __init__(self, body=b"", headers=None, status=200):
        self.status, self.headers, self._b = status, headers or {}, io.BytesIO(body)

    def read(self, n=-1):
        return self._b.read(n)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def make_opener(routes, log):
    def opener(req, timeout):
        url = req.full_url
        log.append(url)
        v = routes.get(url)
        if v is None:
            raise urllib.error.HTTPError(url, 404, "nf", {}, None)
        return v if isinstance(v, Resp) else Resp(v)
    return opener


def make_cfg(tmp_path, **env):
    c = T.cfg()
    c.update({"data": tmp_path / "data", "state": tmp_path / "state", "work": tmp_path / "work", "bucket": "b"})
    c.update(env)
    return c


def client(tmp_path, routes, log=None):
    clock = [1000.0]
    log = log if log is not None else []
    cl = T.Client(tmp_path / "state", opener=make_opener(routes, log), sleep=lambda s: clock.__setitem__(0, clock[0] + s),
                  clock=lambda: clock[0], quiet=False)
    cl.log_urls = log
    return cl


# ---------- 目錄頁解析、抽樣 ----------
def test_parse_index_cms_vd_fixture():
    cms = T.parse_index((FIX / "cms_index.html").read_text(encoding="utf-8"))
    assert "CMSLive_0158.xml.gz" in cms and "CMS_0000.xml.gz" in cms
    assert cms["CMS_0000.xml.gz"] == datetime(2026, 12, 1, 23, 5, tzinfo=TZ)
    assert all(not k.startswith("?") for k in cms)


def test_pick_samples_cms_every_2min_10min_buckets():
    names = [f"CMSLive_{m // 60:02d}{m % 60:02d}.xml.gz" for m in range(0, 60, 2)] + ["CMS_0000.xml.gz"]
    got = M.pick_samples(names, "CMSLive", 10)
    assert got == [f"CMSLive_00{m:02d}.xml.gz" for m in (0, 10, 20, 30, 40, 50)]
    assert M.static_files(names, "CMS") == ["CMS_0000.xml.gz"]


def test_pick_samples_missing_minute_falls_to_next_in_bucket():
    names = ["VDLive_0000.xml.gz", "VDLive_0011.xml.gz", "VDLive_0012.xml.gz", "VDLive_0030.xml.gz", "VDLive_0100.xml.gz"]
    assert M.pick_samples(names, "VDLive", 10) == ["VDLive_0000.xml.gz", "VDLive_0011.xml.gz", "VDLive_0030.xml.gz", "VDLive_0100.xml.gz"]
    assert M.pick_samples(names, "VDLive", 60) == ["VDLive_0000.xml.gz", "VDLive_0100.xml.gz"]  # 間隔是設定值


# ---------- 版別 ----------
def test_edition_5min_products_use_12h_rule():
    ts = datetime(2026, 11, 21, 10, 0, tzinfo=TZ)
    rt = "Sat, 21 Nov 2026 02:03:00 GMT"      # 台北 10:03
    rv = "Mon, 23 Nov 2026 20:35:00 GMT"      # 台北 11-24 04:35
    assert T.edition_of("M05A", rt, ts)[0] == T.REALTIME
    assert T.edition_of("M05A", rv, ts)[0] == T.REVISED


def test_edition_daily_batch_initial_not_mistaken_for_revised():
    ts = datetime(2026, 11, 28, 8, 0, tzinfo=TZ)
    initial = "Sat, 28 Nov 2026 22:22:00 GMT"   # 台北 11-29 06:22（D+1）：和檔名差 22 小時，12h 規則會誤判
    revised = "Tue, 01 Dec 2026 20:54:00 GMT"   # 台北 12-02 04:54（D+4）
    assert T.edition_of("M07A", initial, ts)[0] == T.REALTIME
    assert T.edition_of("M07A", revised, ts)[0] == T.REVISED
    assert T.edition_of("M06A", initial, ts)[0] == T.REALTIME
    assert T.edition_of("M05A", initial, ts)[0] == T.REVISED  # 對照：M05A 規則下同樣數字會是更新版（所以三表要分開處理）


# ---------- 完整性（定稿）定義 ----------
def _man(product, day, revised_keys, missing_keys=(), hour_mtime="2026-12-10T04:30+08:00", checked="2026-12-12T07:00+08:00", hours=None):
    keys = D.expected_keys(product)
    files = {k: {"revised": {}} for k in revised_keys}
    for k in missing_keys:
        files[k] = {"missing_at": "2026-12-12T07:00:00+08:00"}
    return {"files": files, "index_checked_at": checked,
            "hour_folder_mtime": hours if hours is not None else {f"{h:02d}": hour_mtime for h in range(24)}}


NOW = datetime(2026, 12, 12, 8, 0, tzinfo=TZ)


def test_product_final_all_slots_revised():
    man = _man("M05A", "20261201", D.expected_keys("M05A"))
    assert D.product_final(man, "M05A", "20261201", NOW)


def test_product_final_realtime_only_slot_blocks():
    keys = D.expected_keys("M05A")
    man = _man("M05A", "20261201", keys[1:])
    man["files"][keys[0]] = {"realtime": {}}
    assert not D.product_final(man, "M05A", "20261201", NOW)


def test_product_final_404_slot_ok_only_if_hour_folder_rewritten():
    keys = D.expected_keys("M05A")
    man = _man("M05A", "20261201", keys[1:], missing_keys=[keys[0]])
    assert D.product_final(man, "M05A", "20261201", NOW)
    man2 = _man("M05A", "20261201", keys[1:], missing_keys=[keys[0]], hours={f"{h:02d}": "2026-12-02T01:00+08:00" for h in range(24)})
    assert not D.product_final(man2, "M05A", "20261201", NOW)   # 小時夾還是舊的 → 404 可能只是還沒產出


def test_product_final_needs_age_and_index_checked_after_revision():
    man = _man("M07A", "20261201", D.expected_keys("M07A"))
    assert not D.product_final(man, "M07A", "20261201", datetime(2026, 12, 5, 8, 0, tzinfo=TZ))   # D+4：未滿 5 天
    man["index_checked_at"] = "2026-12-05T03:00+08:00"   # D+4 04:20 之前看的目錄頁
    assert not D.product_final(man, "M07A", "20261201", NOW)


def test_day_final_ignores_disabled_m06a(tmp_path):
    c = make_cfg(tmp_path, m06a=False)
    day = "20261201"
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    for p in D.GROUP_MAIN:
        st["fetch"][p] = {day: {"status": "folder"}}
        T.save_json(D.pdir(c, p, day) / "manifest.json", _man(p, day, D.expected_keys(p)))
    assert D.day_final(c, day, T.enabled_products(c), st, NOW)
    assert "M06A" not in T.enabled_products(c)
    assert not D.day_final(c, day, T.ALL_PRODUCTS, st, NOW)   # M06A 沒資料 → 不算


# ---------- 抓取：版別、已完成不重抓 ----------
def test_fetch_day_hourly_product_marks_edition_and_skips_done(tmp_path):
    c = make_cfg(tmp_path)
    day = "20261128"
    now = datetime(2026, 12, 2, 8, 0, tzinfo=TZ)
    idx = "".join(f'<a href="{h:02d}/">{h:02d}/</a></td><td align="right">2026-11-29 06:22  </td>' for h in range(24))
    routes = {f"{T.TDCS_URL}/M07A/{day}/": ("<table><tr><td>" + idx).encode()}
    hdr_i = {"Last-Modified": "Sat, 28 Nov 2026 22:22:00 GMT"}
    for h in range(24):
        routes[f"{T.TDCS_URL}/M07A/{day}/{h:02d}/TDCS_M07A_{day}_{h:02d}0000.csv"] = Resp(b"a,b\n", hdr_i)
    cl = client(tmp_path, routes)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    r = D.fetch_day(cl, c, "M07A", day, st, now)
    assert "新抓 24" in r and "僅即時版 24" in r
    f = D.pdir(c, "M07A", day) / "realtime" / f"TDCS_M07A_{day}_080000.csv.gz"
    assert gzip.decompress(f.read_bytes()) == b"a,b\n"
    n = len(cl.log_urls)
    D.fetch_day(cl, c, "M07A", day, st, now)           # 第二次：目錄頁 1 次、檔案不重抓（小時夾 mtime 仍是 D+1）
    assert len(cl.log_urls) == n + 1


def test_fetch_window_skips_archived_days_without_requests(tmp_path):
    c = make_cfg(tmp_path, lookback=3)
    st = {"fetch": {}, "archived": {"main": {}, "m06a": {}}, "replay_published": {}}
    now = datetime(2026, 12, 12, 8, 0, tzinfo=TZ)
    for i in range(3):
        d = T.day_str(now - timedelta(days=i))
        st["archived"]["main"][d] = "k"
        st["archived"]["m06a"][d] = "k"
    cl = client(tmp_path, {})
    out = D.fetch_window(cl, c, st, now)
    assert out["skipped"] == 3 and cl.log_urls == []


# ---------- 歸檔 ----------
def _final_day(c, st, day, products=D.GROUP_MAIN):
    for p in products:
        st["fetch"].setdefault(p, {})[day] = {"status": "folder"}
        T.save_json(D.pdir(c, p, day) / "manifest.json", _man(p, day, D.expected_keys(p)))
        rev = D.pdir(c, p, day) / "revised"
        rev.mkdir(parents=True, exist_ok=True)
        (rev / f"TDCS_{p}_{day}_000000.csv.gz").write_bytes(gzip.compress(b"x"))
        rt = D.pdir(c, p, day) / "realtime"
        rt.mkdir(exist_ok=True)
        (rt / "old.csv.gz").write_bytes(b"old")


def test_archive_main_uploads_verifies_and_deletes_local(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_BUCKET", raising=False)
    c = make_cfg(tmp_path, m06a=False)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201")
    s3 = FakeS3()
    res = D.archive_pass(s3, c, st, NOW)
    assert res["archived"] == 1 and s3.puts == ["freeway_tdcs/archives/2026-12-01.tar.gz"]
    import tarfile
    names = tarfile.open(fileobj=io.BytesIO(s3.objs[s3.puts[0]])).getnames()
    assert "M05A/revised/TDCS_M05A_20261201_000000.csv.gz" in names and "M05A/manifest.json" in names
    assert not any("realtime" in n for n in names)           # 被取代的即時版不收
    assert not D.pdir(c, "M05A", "20261201").exists()        # 核對後刪本機
    assert st["archived"]["main"]["20261201"]


def test_archive_does_not_overwrite_existing_s3_object(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_BUCKET", raising=False)
    c = make_cfg(tmp_path, m06a=False)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201")
    s3 = FakeS3({"freeway_tdcs/archives/2026-12-01.tar.gz": b"old"})
    res = D.archive_pass(s3, c, st, NOW)
    assert res["failed"] == 1 and s3.puts == [] and s3.objs["freeway_tdcs/archives/2026-12-01.tar.gz"] == b"old"
    assert D.pdir(c, "M05A", "20261201").exists()            # 本機保留


def test_archive_keeps_local_when_size_mismatch(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_BUCKET", raising=False)
    c = make_cfg(tmp_path, m06a=False)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201")

    class Bad(FakeS3):
        def upload_file(self, path, Bucket, Key, ExtraArgs=None):
            self.objs[Key] = b"truncated"
    res = D.archive_pass(Bad(), c, st, NOW)
    assert res["failed"] == 1 and D.pdir(c, "M05A", "20261201").exists()


def test_archive_incomplete_day_is_blocked_not_forced(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_BUCKET", raising=False)
    c = make_cfg(tmp_path, m06a=False)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201")
    T.save_json(D.pdir(c, "M05A", "20261201") / "manifest.json", _man("M05A", "20261201", D.expected_keys("M05A")[5:]))
    s3 = FakeS3()
    res = D.archive_pass(s3, c, st, NOW)
    assert s3.puts == [] and any("未定稿" in b for b in res["blocked"])


def test_archive_waits_for_replay_final_when_r2_configured(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_BUCKET", "x")
    c = make_cfg(tmp_path, m06a=False)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201")
    s3 = FakeS3()
    assert D.archive_pass(s3, c, st, NOW)["archived"] == 0
    st["replay_published"]["20261201"] = {"final": True}
    assert D.archive_pass(s3, c, st, NOW)["archived"] == 1


def test_archive_replay_gate_only_inside_replay_window(tmp_path, monkeypatch):
    """回放窗（lookback 天）以外的日子不被 replay gate 擋；窗內未定稿仍被擋。"""
    monkeypatch.setenv("R2_BUCKET", "x")
    c = make_cfg(tmp_path, m06a=False, lookback=5)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201")   # NOW=12-12、lookback=5 → 窗起點 12-07，12-01 在窗外
    s3 = FakeS3()
    res = D.archive_pass(s3, c, st, NOW)
    assert res["archived"] == 1 and "20261201" in st["archived"]["main"]
    c2 = make_cfg(tmp_path / "b", m06a=False, lookback=35)
    st2 = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c2, st2, "20261201")  # 窗內且沒有 replay 定稿 → 仍被擋
    res2 = D.archive_pass(FakeS3(), c2, st2, NOW)
    assert res2["archived"] == 0 and any("車速資料包尚未發布定稿版" in b for b in res2["blocked"])


def test_archive_m06a_separate_plain_tar(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_BUCKET", raising=False)
    c = make_cfg(tmp_path, m06a=True, m06a_keep_days=0)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201", products=("M06A",))
    s3 = FakeS3()
    D.archive_pass(s3, c, st, NOW)
    assert s3.puts == ["freeway_tdcs_m06a/archives/2026-12-01.tar"]
    assert s3.objs[s3.puts[0]][:2] != b"\x1f\x8b"             # 外層不 gzip


def test_cleanup_respects_keep_days(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_BUCKET", raising=False)
    c = make_cfg(tmp_path, m06a=False, keep_days=30)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    _final_day(c, st, "20261201")
    D.archive_pass(FakeS3(), c, st, NOW)
    assert D.pdir(c, "M05A", "20261201").exists()             # 已歸檔但在保留期內
    assert D.archive_pass(FakeS3(), c, st, NOW)["archived"] == 0   # 不會重複歸檔


# ---------- motc20 ----------
def test_motc20_fetch_day_samples_and_statics_resumable(tmp_path):
    c = make_cfg(tmp_path)
    day = "20261201"
    now = datetime(2026, 12, 2, 1, 17, tzinfo=TZ)
    routes = {f"{T.MOTC20_URL}/CMS/{day}/": (FIX / "cms_index.html").read_bytes(),
              f"{T.MOTC20_URL}/VD/{day}/": (FIX / "vd_index.html").read_bytes()}
    for folder, fx in (("CMS", "cms_index.html"), ("VD", "vd_index.html")):
        for n in T.parse_index((FIX / fx).read_text(encoding="utf-8")):
            routes[f"{T.MOTC20_URL}/{folder}/{day}/{n}"] = b"xml:" + n.encode()
    cl = client(tmp_path, routes)
    assert M.fetch_day(cl, c, day, now) == "complete"
    d = M.ddir(c, day)
    assert (d / "CMS" / "CMS_0000.xml.gz").read_bytes() == b"xml:CMS_0000.xml.gz"   # 原樣，不重壓
    assert (d / "VD" / "VD_0000.xml.gz").exists() and (d / "VD" / "VDLive_0000.xml.gz").exists()
    n = len(cl.log_urls)
    M.fetch_day(cl, c, day, now)                                    # 續跑：只重打 2 個目錄頁
    assert len(cl.log_urls) == n + 2


def test_motc20_empty_day_when_both_dirs_404(tmp_path):
    c = make_cfg(tmp_path)
    cl = client(tmp_path, {})
    assert M.fetch_day(cl, c, "20260602", datetime(2026, 12, 2, tzinfo=TZ)) == "empty"


def test_motc20_daily_days_catches_up_gap_and_backfill_order():
    c = T.cfg()
    now = datetime(2026, 12, 5, 1, 0, tzinfo=TZ)
    assert M.daily_days(c, {"done": {"20261201": "complete"}, "archived": {}}, now) == ["20261202", "20261203", "20261204"]
    assert M.daily_days(c, {"done": {}, "archived": {}}, now) == ["20261204"]
    # #262 4778576442：全是 incomplete 時仍保留 catch-up 錨點，12/2 不可被漏掉
    assert M.daily_days(c, {"done": {"20261201": "incomplete"}, "archived": {}}, datetime(2026, 12, 4, 1, 0, tzinfo=TZ)) \
        == ["20261201", "20261202", "20261203"]
    days = M.backfill_days("2026-06-02", "2026-12-01")
    assert days[0] == "20260602" and days[-1] == "20261201" and len(days) == 183


def test_motc20_run_days_skips_done_and_s3_existing(tmp_path):
    c = make_cfg(tmp_path)
    st = {"done": {"20261130": "complete"}, "archived": {}}
    s3 = FakeS3({M.s3_key("20261129"): b"x"})
    cl = client(tmp_path, {})
    res = M.run_days(cl, c, ["20261129", "20261130"], st, datetime(2026, 12, 2, tzinfo=TZ), s3=s3)
    assert res["skipped"] == 2 and cl.log_urls == []


# ---------- 節流與連續失敗 ----------
def test_client_spaces_requests_and_stops_after_3_errors(tmp_path):
    waits = []
    clock = [1000.0]
    cl = T.Client(tmp_path / "state", opener=make_opener({"http://x/u1": b"a", "http://x/u2": b"b"}, []),
                  sleep=lambda s: (waits.append(s), clock.__setitem__(0, clock[0] + s)), clock=lambda: clock[0], quiet=False)
    cl.get("http://x/u1")
    cl.get("http://x/u2")
    assert waits and min(waits) >= 2.9 and cl.n == 2

    def boom(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 503, "x", {}, None)
    cl2 = T.Client(tmp_path / "state2", opener=boom, sleep=lambda s: None, clock=lambda: 5000.0, quiet=False)
    with pytest.raises(T.TooManyErrors):
        cl2.get("http://x/y")
    assert cl2.n == 3


def test_quiet_window():
    assert T.in_quiet_window(datetime(2026, 12, 2, 4, 20, tzinfo=TZ))
    assert T.in_quiet_window(datetime(2026, 12, 2, 4, 59, tzinfo=TZ))
    assert not T.in_quiet_window(datetime(2026, 12, 2, 5, 0, tzinfo=TZ))
    assert not T.in_quiet_window(datetime(2026, 12, 2, 4, 19, tzinfo=TZ))


def test_import_has_no_side_effects_and_env_read_lazily(monkeypatch, tmp_path):
    monkeypatch.setenv("TDCS_M06A_ENABLED", "0")
    assert T.cfg()["m06a"] is False
    monkeypatch.setenv("TDCS_M06A_ENABLED", "1")
    assert T.cfg()["m06a"] is True and T.cfg()["m06a_xz"] is True


# ---------- 車速資料包：建包、index 合併 ----------
def _csv(rows):
    return gzip.compress("\n".join(",".join(map(str, r)) for r in rows).encode() + b"\n")


def _write_slots(c, day, product, edition, n_slots, make_row):
    base = D.pdir(c, product, day) / edition
    base.mkdir(parents=True, exist_ok=True)
    for s in range(n_slots):
        key = f"{s * 5 // 60:02d}{s * 5 % 60:02d}00"
        if edition == "revised":
            ts = f"{day[:4]}/{day[4:6]}/{day[6:]} {s * 5 // 60:02d}:{s * 5 % 60:02d}"
        else:
            e = (s + 1) * 5
            ts = f"{day[:4]}/{day[4:6]}/{day[6:]} {e // 60 % 24:02d}:{e % 60:02d}"
            key = f"{e // 60 % 24:02d}{e % 60:02d}00"
            if e // 60 >= 24:
                continue
        (base / f"TDCS_{product}_{day}_{key}.csv.gz").write_bytes(_csv(make_row(ts)))


def _mark_final(c, st, day, products):
    """只寫狀態與 manifest（不寫檔案），讓 tdcs.day_final 為真。"""
    for p in products:
        st["fetch"].setdefault(p, {})[day] = {"status": "folder"}
        T.save_json(D.pdir(c, p, day) / "manifest.json", _man(p, day, D.expected_keys(p)))


def _mk_day(c, day, edition, n=20):
    _write_slots(c, day, "M05A", edition, n, lambda ts: [[ts, "01F0001S", "01F0002S", 31, 90, 10], [ts, "01F0001S", "01F0002S", 5, 70, 0]])
    _write_slots(c, day, "M03A", edition, n, lambda ts: [[ts.replace("/", "-"), "01F0001S", "S", 31, 12]])


def test_build_day_contract_fields_and_values(tmp_path):
    c = make_cfg(tmp_path)
    _mk_day(c, "20261201", "revised")
    b = R.build_day(c, "20261201", datetime(2026, 12, 12, tzinfo=TZ))
    e = b["entry"]
    assert e["date"] == "2026-12-01" and e["provisional"] is False and e["edition"] == "revised"
    assert e["bin"].startswith("days/20261201.") and e["bin"].endswith(".bin.gz")
    meta = json.loads(b["meta_bytes"])
    assert meta["schema"] == "pulse-freeway-gantry-day-v1" and meta["pairs"] == ["01F0001S-01F0002S"]
    import numpy as np
    raw = gzip.decompress(b["bin_bytes"])
    A = meta["arrays"]["m05a_speed"]
    spd = np.frombuffer(raw, np.uint8, count=A["length"], offset=A["offset"]).reshape(A["shape"])
    assert spd[0, 0, 0] == 90 and spd[0, 4, 0] == 255 and spd[0, 5, 0] == 90   # 沒車 → 255，不是 0；全部車種 = 加權
    assert spd[0, 0, 100] == 255                                               # 沒資料的時段


def test_build_day_realtime_is_provisional_and_none_when_too_few_slots(tmp_path):
    c = make_cfg(tmp_path)
    _mk_day(c, "20261202", "realtime")
    assert R.build_day(c, "20261202")["entry"]["provisional"] is True
    _mk_day(c, "20261203", "revised", n=5)
    assert R.build_day(c, "20261203") is None


def _entry(date, prov, miss=0, stem="x"):
    return {"date": date, "provisional": prov, "edition": "realtime" if prov else "revised", "meta": f"days/{stem}.json",
            "bin": f"days/{stem}.bin.gz", "bin_bytes": 1, "pairs": 1, "gantries": 1, "slots_missing": miss}


def test_merge_index_keeps_remote_history_and_never_downgrades():
    remote = {"network": {"pairs": {"path": "network/p.geojson"}},
              "days": [_entry("2026-10-21", False, stem="a"), _entry("2026-10-22", False, stem="b"), _entry("2026-10-24", True, stem="c")]}
    local = [_entry("2026-10-22", True, stem="b2"),            # 初步不可蓋定稿
             _entry("2026-10-24", False, stem="c2"),           # 定稿取代初步
             _entry("2026-10-25", True, 10, stem="d")]
    idx = R.merge_index(remote, local, datetime(2026, 12, 2, tzinfo=TZ))
    by = {d["date"]: d for d in idx["days"]}
    assert by["2026-10-21"]["meta"] == "days/a.json" and by["2026-10-22"]["meta"] == "days/b.json"
    assert by["2026-10-24"]["meta"] == "days/c2.json" and by["2026-10-25"]["provisional"]
    assert idx["first_date"] == "2026-10-21" and idx["final_through"] == "2026-10-24"
    assert idx["network"] == remote["network"] and idx["missing_dates"] == ["2026-10-23"]


def test_merge_index_final_vs_final_only_replaced_if_fewer_missing():
    remote = {"days": [_entry("2026-11-01", False, 2, "r")]}
    assert R.merge_index(remote, [_entry("2026-11-01", False, 2, "l")], datetime.now(TZ))["days"][0]["meta"] == "days/r.json"
    assert R.merge_index(remote, [_entry("2026-11-01", False, 0, "l")], datetime.now(TZ))["days"][0]["meta"] == "days/l.json"
    prov_remote = {"days": [_entry("2026-11-01", True, 0, "r")]}
    assert R.merge_index(prov_remote, [_entry("2026-11-01", True, 5, "l")], datetime.now(TZ))["days"][0]["meta"] == "days/r.json"


def test_run_refuses_unreadable_or_missing_index_and_publishes_in_order(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path, r2_prefix="freeway-gantry/v1/")
    _mk_day(c, "20261201", "revised")
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    now = datetime(2026, 12, 12, tzinfo=TZ)
    r2 = FakeS3()
    with pytest.raises(R.IndexUnavailable):
        R.run(c, r2, st, now, days=["20261201"])               # R2 沒有 index：不加 --init 就拒絕
    assert r2.puts == []

    class Broken(FakeS3):
        def get_object(self, Bucket, Key):
            raise RuntimeError("boom")
    with pytest.raises(R.IndexUnavailable):
        R.run(c, Broken(), st, now, days=["20261201"], init=True)

    seed = {"network": {"pairs": {"path": "network/pairs.abc.geojson"}}, "days": [_entry("2026-10-21", False, stem="old")]}
    r2 = FakeS3({"freeway-gantry/v1/index.json": json.dumps(seed).encode(),
                 "freeway-gantry/v1/network/pairs.abc.geojson": json.dumps(
                     {"features": [{"properties": {"pair": "01F0001S-01F0002S"}}]}).encode()})
    _mark_final(c, st, "20261201", ("M03A", "M05A"))
    out = R.run(c, r2, st, now, days=["20261201"])
    # 種子日 2026-10-21 在 R2 沒有 meta／bin（假資料），塞車量補不出來 → 只該有這一則警告，路網沒有警告
    assert out["days_in_index"] == 2 and all("塞車量欄位算不出來" in w for w in out["warnings"])
    assert r2.puts[-1] == "freeway-gantry/v1/index.json"        # index 最後
    assert all(k.startswith("freeway-gantry/v1/days/") for k in r2.puts[:-1]) and len(r2.puts) == 3
    assert st["replay_published"]["20261201"]["final"] is True
    idx = json.loads(r2.objs["freeway-gantry/v1/index.json"])
    assert idx["days"][0]["date"] == "2026-10-21"               # 舊日不會從 index 消失
    # 再跑一次（已發布定稿，不重建）；強制重建同內容 → 雜湊檔不重傳
    puts = len(r2.puts)
    st["replay_published"].clear()
    R.run(c, r2, st, now, days=["20261201"])
    assert len(r2.puts) == puts + 1                             # 只多寫 index


def test_network_warning_when_pairs_not_in_r2_network(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path)
    _mk_day(c, "20261201", "revised")
    seed = {"network": {"pairs": {"path": "network/pairs.abc.geojson"}}, "days": []}
    r2 = FakeS3({"freeway-gantry/v1/index.json": json.dumps(seed).encode(),
                 "freeway-gantry/v1/network/pairs.abc.geojson": json.dumps({"features": []}).encode()})
    out = R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, datetime(2026, 12, 12, tzinfo=TZ), days=["20261201"])
    assert out["warnings"] and "不在路網檔" in out["warnings"][0]


def test_gantry_table_change_compares_content_not_name(tmp_path):
    c = make_cfg(tmp_path)
    body = "國道別,x\n1,2\n".encode()
    cl = client(tmp_path, {T.GANTRY_TABLE_URL: body})
    assert R.check_gantry_table(cl, c) is None                 # 第一次只記錄、不誤報
    assert R.check_gantry_table(cl, c) is None
    cl2 = client(tmp_path, {T.GANTRY_TABLE_URL: "國道別,x\n1,3\n".encode()})
    cl2.last_by_url.clear()
    assert "變動" in R.check_gantry_table(cl2, c)


# ---------- 審查修正（1～7）----------
def test_fix1_replay_not_final_when_raw_slots_incomplete(tmp_path, monkeypatch):
    """抓到一半停手：只有 20 格更新版、沒有即時版格子 → 以前會標 final=True，之後不重建且放行刪本機。"""
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path)
    _mk_day(c, "20261201", "revised", n=20)
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    # 目錄頁看過但格子不齊（只有前 20 格有更新版）
    keys = D.expected_keys("M05A")
    for p in ("M03A", "M05A"):
        st["fetch"][p] = {"20261201": {"status": "folder"}}
        T.save_json(D.pdir(c, p, "20261201") / "manifest.json", _man(p, "20261201", keys[:20]))
    seed = {"network": {}, "days": []}
    r2 = FakeS3({"freeway-gantry/v1/index.json": json.dumps(seed).encode()})
    R.run(c, r2, st, datetime(2026, 12, 12, tzinfo=TZ), days=["20261201"])
    assert st["replay_published"]["20261201"]["final"] is False
    assert D.archive_pass(FakeS3(), c, st, NOW)["archived"] == 0


def test_fix1_tdcs_fetch_failure_skips_replay(tmp_path, monkeypatch, caplog):
    import freeway_tisv_run as RUN
    monkeypatch.setenv("FREEWAY_ROOT", str(tmp_path / "root"))
    monkeypatch.delenv("S3_BUCKET", raising=False)
    called = []
    monkeypatch.setattr(RUN, "_replay", lambda *a, **k: called.append(1) or 0)
    monkeypatch.setattr(T, "report_receipt", lambda *a, **k: None)

    def boom(*a, **k):
        raise T.TooManyErrors("HTTP 503")
    monkeypatch.setattr(D, "fetch_window", boom)
    assert RUN.main(["tdcs"]) == 1
    assert called == []


def test_fix2_missing_before_revision_does_not_count():
    keys = D.expected_keys("M05A")
    man = _man("M05A", "20261201", keys[1:])
    man["files"][keys[0]] = {"missing_at": "2026-12-02T10:00:00+08:00"}    # D+1：更新版（D+3）還沒覆寫就 404
    assert not D.product_final(man, "M05A", "20261201", NOW)
    man["files"][keys[0]] = {"missing_at": "2026-12-12T07:00:00+08:00"}
    assert D.product_final(man, "M05A", "20261201", NOW)


def test_fix2_failed_pass_does_not_update_index_checked_at(tmp_path):
    c = make_cfg(tmp_path)
    day = "20261128"
    now = datetime(2026, 12, 8, 8, 0, tzinfo=TZ)
    idx = "".join(f'<a href="{h:02d}/">{h:02d}/</a></td><td align="right">2026-12-02 04:30  </td>' for h in range(24))
    routes = {f"{T.TDCS_URL}/M07A/{day}/": ("<tr><td>" + idx).encode()}   # 檔案全 404 以外的錯誤：不給 route → 404；改丟 503
    cl = client(tmp_path, routes)

    def boom(req, timeout):
        if req.full_url.endswith("/"):
            return Resp(routes[req.full_url])
        raise urllib.error.HTTPError(req.full_url, 503, "x", {}, None)
    cl.opener = boom
    cl.sleep = lambda s: None
    st = {"fetch": {}, "archived": {}, "replay_published": {}}
    with pytest.raises(T.TooManyErrors):
        D.fetch_day(cl, c, "M07A", day, st, now)
    man = T.load_json(D.pdir(c, "M07A", day) / "manifest.json", {})
    assert "index_checked_at" not in man
    assert not D.product_final(man, "M07A", day, now)


def _run_main(monkeypatch, tmp_path, argv, receipts, keep_bucket=False):
    import freeway_tisv_run as RUN
    monkeypatch.setenv("FREEWAY_ROOT", str(tmp_path / "root"))
    if not keep_bucket:
        monkeypatch.delenv("S3_BUCKET", raising=False)
    monkeypatch.setattr(T, "report_receipt", lambda name, ok, **k: receipts.append((name, ok)))
    return RUN.main(argv)


def test_fix3_daily_motc20_busy_writes_ok_receipt(tmp_path, monkeypatch, caplog):
    caplog.set_level("INFO")
    receipts = []
    c = T.cfg()
    state = tmp_path / "root" / "state"
    with T.JobLock(state, "motc20") as held:       # 回補佔著鎖
        assert held.ok
        monkeypatch.setenv("FREEWAY_ROOT", str(tmp_path / "root"))
        assert _run_main(monkeypatch, tmp_path, ["motc20"], receipts) == 0
    assert receipts == [("freeway_motc20", True)]
    assert any("freeway_motc20: ok busy-skipped" in r.message for r in caplog.records)


def test_fix3_backfill_failure_uses_own_receipt_name(tmp_path, monkeypatch):
    receipts = []

    def boom(*a, **k):
        raise T.TooManyErrors("HTTP 503")
    monkeypatch.setattr(M, "run_days", boom)
    rc = _run_main(monkeypatch, tmp_path, ["motc20", "--backfill-start", "2026-06-02", "--backfill-end", "2026-06-03"], receipts)
    assert rc == 1 and receipts == [("freeway_motc20_backfill", False)]


def test_fix4_unused_env_removed():
    assert "R2_ALLOW_EMPTY_INDEX" not in (APP / "README.md").read_text(encoding="utf-8")
    assert "R2_ALLOW_EMPTY_INDEX" not in (APP / "tisv_common.py").read_text(encoding="utf-8")
    assert "allow_empty_index" not in T.cfg()


def test_fix5_archive_sections_lock_independently(tmp_path, monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "b")
    import freeway_tisv_run as RUN
    called = {"tdcs": 0, "motc20": 0}
    monkeypatch.setattr(RUN, "_s3", lambda c: FakeS3())
    monkeypatch.setattr(D, "archive_pass", lambda *a, **k: called.__setitem__("tdcs", called["tdcs"] + 1) or {"archived": 0, "blocked": [], "failed": 0})
    monkeypatch.setattr(M, "archive_pass", lambda *a, **k: called.__setitem__("motc20", called["motc20"] + 1) or {"archived": 0, "failed": 0})
    state = tmp_path / "root" / "state"
    receipts = []
    with T.JobLock(state, "motc20") as held:          # motc20 回補佔鎖：TDCS 仍要歸檔
        assert held.ok
        assert _run_main(monkeypatch, tmp_path, ["archive"], receipts, keep_bucket=True) == 0
    assert called == {"tdcs": 1, "motc20": 0}
    assert ("freeway_tisv_archive", True) in receipts and ("freeway_tisv_archive_motc20", True) in receipts
    called.update(tdcs=0, motc20=0)
    with T.JobLock(state, "tdcs") as held:            # tdcs 在跑：只略過 TDCS 段
        assert held.ok
        assert _run_main(monkeypatch, tmp_path, ["archive"], [], keep_bucket=True) == 0
    assert called == {"tdcs": 0, "motc20": 1}


def test_fix6_manual_replay_uses_tdcs_lock(tmp_path, monkeypatch):
    import freeway_tisv_run as RUN
    called = []
    monkeypatch.setattr(RUN, "_replay", lambda *a, **k: called.append(1) or 0)
    receipts = []
    with T.JobLock(tmp_path / "root" / "state", "tdcs") as held:
        assert held.ok
        assert _run_main(monkeypatch, tmp_path, ["replay", "--dry-run"], receipts) == 0
    assert called == []


def test_fix7_quiet_window_checked_after_throttle_sleep(tmp_path):
    """節流睡完才跨進 04:20 時，請求不能在窗內發出（舊版只在拿鎖前檢查）。"""
    t = [datetime(2026, 12, 2, 4, 19, 58, tzinfo=TZ).timestamp()]
    sent = []

    def sleep(s):
        t[0] += s

    def opener(req, timeout):
        sent.append(datetime.fromtimestamp(t[0], TZ))
        return Resp(b"ok")
    state = tmp_path / "state"
    state.mkdir()
    (state / "throttle.last").write_text(repr(t[0]))        # 剛有人發過請求 → 要再等 3 秒
    cl = T.Client(state, opener=opener, sleep=sleep, clock=lambda: t[0],
                  now_fn=lambda: datetime.fromtimestamp(t[0], TZ), quiet=True)
    cl.get("http://x/y")
    assert sent and not T.in_quiet_window(sent[0]) and sent[0].hour == 5


# ---------- 每日塞車量（congested_km_h；契約見 analytics frontend-contract.md）----------
PFX = "freeway-gantry/v1/"
PAIR = "01F0001S-01F0002S"


def _slow_day(c, day, speed, n=20):
    _write_slots(c, day, "M05A", "revised", n, lambda ts: [[ts, "01F0001S", "01F0002S", 31, speed, 10]])
    _write_slots(c, day, "M03A", "revised", n, lambda ts: [[ts.replace("/", "-"), "01F0001S", "S", 31, 12]])


def _pairs_fc(length_m=2400, kind="same"):
    return {"features": [{"properties": {"pair": PAIR, "length_m": length_m, "kind": kind}}]}


def _seed_r2(day_obj, fc=None, with_fields=False):
    """R2 上已有 day_obj（build_day 的結果）與只含該日的 index；舊 index 沒有塞車量欄位。"""
    e = dict(day_obj["entry"])
    for k in ("congested_km_h", "congested_pair_slots", "congested_km_h_cross", "congested_pair_slots_cross", "congested_slots_no_length"):
        e.pop(k, None)
    objs = {PFX + "index.json": json.dumps({"network": {"pairs": {"path": "network/p.geojson"}}, "days": [e]}).encode(),
            PFX + e["meta"]: day_obj["meta_bytes"], PFX + e["bin"]: day_obj["bin_bytes"]}
    if fc is not None:
        objs[PFX + "network/p.geojson"] = json.dumps(fc).encode()
    return FakeS3(objs)


def test_congestion_summary_threshold_units_and_missing():
    import numpy as np
    sp = np.array([[39, 40, 255, 0], [10, 10, 10, 255]], dtype=np.uint8)
    out = R.congestion_summary(sp, ["a", "b"], {"a": (6.0, "same"), "b": (1.2, "same")})
    assert out["congested_pair_slots"] == 5                                   # 39、0、10×3；40 與 255 不算
    assert out["congested_km_h"] == round(6.0 * 2 * 5 / 60 + 1.2 * 3 * 5 / 60, 2)
    assert out["congested_pair_slots_cross"] == 0 and out["congested_km_h_cross"] == 0
    assert R.congestion_summary(sp, ["a", "b"], {"a": (6.0, "same")})["congested_slots_no_length"] == 3
    x = R.congestion_summary(sp, ["a", "b"], {"a": (6.0, "same"), "b": (1.2, "cross")})   # cross 排除、另列
    assert x["congested_pair_slots"] == 2 and x["congested_pair_slots_cross"] == 3
    assert x["congested_km_h"] == round(6.0 * 2 * 5 / 60, 2) and x["congested_km_h_cross"] == round(1.2 * 3 * 5 / 60, 2)
    none = R.congestion_summary(sp, ["a", "b"], None)                         # 長度讀不到：不可寫 0
    assert none["congested_km_h"] is None and none["congested_pair_slots"] == 5


def test_build_day_entry_has_congestion_fields_and_meta_unchanged(tmp_path):
    c = make_cfg(tmp_path)
    _slow_day(c, "20261201", 30)
    b = R.build_day(c, "20261201", datetime(2026, 12, 12, tzinfo=TZ), lengths=R.pair_lengths(_pairs_fc()))
    e = b["entry"]
    assert e["congested_pair_slots"] == 20 and e["congested_slots_no_length"] == 0
    assert e["congested_km_h"] == round(2.4 * 20 * 5 / 60, 2)
    assert "congested_km_h" not in json.loads(b["meta_bytes"])               # meta 是 immutable，欄位只放 index
    assert R.build_day(c, "20261201", lengths=None)["entry"]["congested_km_h"] is None


def test_run_backfills_old_r2_days_from_their_bin_and_fills_km_when_lengths_arrive(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path)
    _slow_day(c, "20261120", 30)
    old = R.build_day(c, "20261120")
    now = datetime(2026, 12, 12, tzinfo=TZ)
    # 1) 路網檔讀不到：格數照算、km_h 為 None（不是 0），並有警告；舊日子不會被丟
    r2 = _seed_r2(old, fc=None)
    out = R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, now, days=[])
    d = json.loads(r2.objs[PFX + "index.json"])["days"][0]
    assert d["congested_pair_slots"] == 20 and d["congested_km_h"] is None and out["warnings"]
    # 2) 路網檔出現：同一天從 R2 的 bin 回算 km_h（本機沒有原始檔也行）
    r2.objs[PFX + "network/p.geojson"] = json.dumps(_pairs_fc()).encode()
    out = R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, now, days=[])
    d = json.loads(r2.objs[PFX + "index.json"])["days"][0]
    assert d["congested_km_h"] == round(2.4 * 20 * 5 / 60, 2) and out["warnings"] == []
    # 3) 已有欄位就不再讀 bin：把 bin 弄壞也不報錯
    r2.objs[PFX + old["entry"]["bin"]] = b"broken"
    assert R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, now, days=[])["warnings"] == []


def test_run_keeps_remote_entry_but_adds_fields_when_both_final_and_equal(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path)
    _slow_day(c, "20261201", 30)
    remote_day = R.build_day(c, "20261201")
    remote_day["entry"]["meta"] = "days/20261201.remote.json"             # analytics 版：同缺格數 → 保留 R2 版
    remote_day["entry"]["bin"] = "days/20261201.remote.bin.gz"
    r2 = _seed_r2(remote_day, fc=_pairs_fc())
    R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, datetime(2026, 12, 12, tzinfo=TZ), days=["20261201"])
    d = json.loads(r2.objs[PFX + "index.json"])["days"][0]
    assert d["meta"] == "days/20261201.remote.json" and d["congested_km_h"] == round(2.4 * 20 * 5 / 60, 2)


def test_run_enrich_failure_keeps_entry_and_warns(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path)
    _slow_day(c, "20261120", 30)
    old = R.build_day(c, "20261120")
    r2 = _seed_r2(old, fc=_pairs_fc())
    del r2.objs[PFX + old["entry"]["bin"]]                                  # bin 不在 R2
    out = R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, datetime(2026, 12, 12, tzinfo=TZ), days=[])
    d = json.loads(r2.objs[PFX + "index.json"])["days"][0]
    assert "congested_km_h" not in d and any("塞車量欄位算不出來" in w for w in out["warnings"])


def test_run_excludes_cross_pairs_from_main_number(tmp_path, monkeypatch):
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path)
    _slow_day(c, "20261120", 30)
    old = R.build_day(c, "20261120")
    r2 = _seed_r2(old, fc=_pairs_fc(kind="cross"))
    R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, datetime(2026, 12, 12, tzinfo=TZ), days=[])
    d = json.loads(r2.objs[PFX + "index.json"])["days"][0]
    assert d["congested_km_h"] == 0 and d["congested_pair_slots"] == 0
    assert d["congested_pair_slots_cross"] == 20 and d["congested_km_h_cross"] == round(2.4 * 20 * 5 / 60, 2)


# ---------- Codex review 巡檢 2026-12-03 ----------
def test_truncated_download_is_not_promoted_and_retries(tmp_path):
    """伺服器宣告 100 bytes 卻只給 3 bytes：不可升格成正式檔，要走重試／失敗流程（#258 4765089936）。"""
    url = "http://x/f.bin"
    routes = {url: Resp(b"abc", {"Content-Length": "100"})}
    cl = client(tmp_path, routes)
    dest = tmp_path / "out" / "f.bin"
    with pytest.raises(T.TooManyErrors):
        cl.get(url, dest=dest, compress="none")
    assert not dest.exists() and not list(dest.parent.glob("*.part"))
    ok = client(tmp_path, {url: Resp(b"abc", {"Content-Length": "3"})})
    assert ok.get(url, dest=dest, compress="none")[0] == 200 and dest.read_bytes() == b"abc"
    with pytest.raises(T.TooManyErrors):                       # 不落檔的小回應同樣檢查
        client(tmp_path, {url: Resp(b"abc", {"Content-Length": "100"})}).get(url)


def test_motc20_advertised_404_keeps_day_incomplete_and_retryable(tmp_path):
    """目錄頁列了但下載 404：回 incomplete、不寫 complete、不歸檔，下次可重試補齊（#258 4765167115）。"""
    c = make_cfg(tmp_path)
    day = "20261201"
    now = datetime(2026, 12, 2, 1, 17, tzinfo=TZ)
    routes = {f"{T.MOTC20_URL}/CMS/{day}/": (FIX / "cms_index.html").read_bytes(),
              f"{T.MOTC20_URL}/VD/{day}/": (FIX / "vd_index.html").read_bytes()}
    names = {}
    for folder, fx in (("CMS", "cms_index.html"), ("VD", "vd_index.html")):
        names[folder] = list(T.parse_index((FIX / fx).read_text(encoding="utf-8")))
        for n in names[folder]:
            routes[f"{T.MOTC20_URL}/{folder}/{day}/{n}"] = b"xml:" + n.encode()
    lost = f"{T.MOTC20_URL}/CMS/{day}/CMS_0000.xml.gz"
    held = routes.pop(lost)
    st = {"done": {}, "archived": {}}
    s3 = FakeS3()
    res = M.run_days(client(tmp_path, routes), c, [day], st, now, s3=s3, archive_each=True)
    assert st["done"][day] == "incomplete" and res["incomplete"] == 1 and s3.puts == []
    assert json.loads((M.ddir(c, day) / "manifest.json").read_text())["complete"] is False
    assert M.archive_pass(s3, c, st, now)["archived"] == 0 and s3.puts == []          # 每日歸檔也不放行
    assert day in M.daily_days(c, st, datetime(2026, 12, 3, 1, 0, tzinfo=TZ))          # 每日任務會再試
    routes[lost] = held                                                                # 檔案回來了
    res = M.run_days(client(tmp_path, routes), c, [day], st, now, s3=s3, archive_each=True)
    assert st["done"][day] == "complete" and res["complete"] == 1 and s3.puts == [M.s3_key(day)]


def test_motc20_retry_clears_stale_unavailable_marker(tmp_path):
    """首次 CMS 目錄 404（標 unavailable）＋VD 檔缺，重試時 CMS 目錄回來：unavailable 要清掉，否則 cms_replay 誤判無 CMS（Codex 4911023467）。"""
    c = make_cfg(tmp_path)
    day = "20261201"
    now = datetime(2026, 12, 2, 1, 17, tzinfo=TZ)
    routes = {f"{T.MOTC20_URL}/VD/{day}/": (FIX / "vd_index.html").read_bytes()}
    cms_index = (FIX / "cms_index.html").read_bytes()
    for folder, fx in (("CMS", "cms_index.html"), ("VD", "vd_index.html")):
        for n in T.parse_index((FIX / fx).read_text(encoding="utf-8")):
            routes[f"{T.MOTC20_URL}/{folder}/{day}/{n}"] = b"xml:" + n.encode()
    lost = f"{T.MOTC20_URL}/VD/{day}/" + next(iter(T.parse_index((FIX / "vd_index.html").read_text(encoding="utf-8"))))
    held = routes.pop(lost)
    st = {"done": {}, "archived": {}}
    M.run_days(client(tmp_path, routes), c, [day], st, now)
    mpath = M.ddir(c, day) / "manifest.json"
    assert st["done"][day] == "incomplete" and json.loads(mpath.read_text())["unavailable"] == ["CMS"]
    routes[f"{T.MOTC20_URL}/CMS/{day}/"] = cms_index
    routes[lost] = held
    M.run_days(client(tmp_path, routes), c, [day], st, now)
    man = json.loads(mpath.read_text())
    assert st["done"][day] == "complete" and man["unavailable"] == [] and man["complete"] is True


def test_run_recomputes_summary_when_missing_pair_length_arrives(tmp_path, monkeypatch):
    """上次路網缺該門架對長度（congested_slots_no_length > 0），路網補上後要重算（#261 4766116343）。"""
    monkeypatch.setenv("R2_BUCKET", "bk")
    c = make_cfg(tmp_path)
    _slow_day(c, "20261120", 30)
    old = R.build_day(c, "20261120", lengths={"other-pair": (1.0, "same")})
    assert old["entry"]["congested_km_h"] == 0 and old["entry"]["congested_slots_no_length"] == 20
    r2 = _seed_r2(old, fc=_pairs_fc())
    idx = json.loads(r2.objs[PFX + "index.json"])
    idx["days"][0].update({k: v for k, v in old["entry"].items() if k.startswith("congested")})
    r2.objs[PFX + "index.json"] = json.dumps(idx).encode()
    R.run(c, r2, {"fetch": {}, "archived": {}, "replay_published": {}}, datetime(2026, 12, 12, tzinfo=TZ), days=[])
    d = json.loads(r2.objs[PFX + "index.json"])["days"][0]
    assert d["congested_km_h"] == round(2.4 * 20 * 5 / 60, 2) and d["congested_slots_no_length"] == 0
