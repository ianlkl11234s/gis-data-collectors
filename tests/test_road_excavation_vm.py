"""道路挖掘施工 collector（utils/road_excavation.py＋external/road_excavation_vm/）。

fixture 在 tests/fixtures/road_excavation/：依 2026-12-02 實測原始檔的格式手寫，個資欄（承辦人、電話、工程名稱…）
一律是人造假值，用來驗「白名單輸出不含個資」。today 固定 2026-12-02。
"""
import gzip
import io
import json
import re
import subprocess
import sys
import types
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "external" / "road_excavation_vm"
FIX = ROOT / "tests" / "fixtures" / "road_excavation"
sys.path.insert(0, str(ROOT / "external" / "vm_common"))
sys.path.insert(0, str(ROOT / "utils"))
sys.path.insert(0, str(APP))
import bulk  # noqa: E402
import road_excavation as RE  # noqa: E402
import road_excavation_collect as C  # noqa: E402
import road_excavation_store as S  # noqa: E402

TODAY = "2026-12-02"
NOW = datetime(2026, 12, 2, 14, 23, 35, tzinfo=RE.TZ)
FAKE_PII = ["王小明", "0912345678", "0229282999", "033618240", "035367339", "0233445566", "蔡ＯＯ", "0912338345",
            "0932097652", "莊宜安", "0982775087", "0987270914", "02-12345678", "賴琮盛", "廖先生", "04-23447367",
            "04-24701300", "0928112678", "0981281509", "吳O○", "constname"]


def fp(name: str) -> io.BytesIO:
    return io.BytesIO((FIX / name).read_bytes())


def run_parse(fn, *names):
    stats = Counter()
    spans = list(fn(*[fp(n) for n in names], TODAY, stats))
    return spans, stats


def by_case(spans):
    return {s["case_id"]: s for s in spans}


def assert_no_pii(spans):
    text = json.dumps(spans, ensure_ascii=False)
    for v in FAKE_PII:
        assert v not in text, f"個資洩漏：{v}"


# ── 座標 ──────────────────────────────────────────────────────────────
@pytest.mark.parametrize("x,y,lon,lat", [  # 期望值由 pyproj.Transformer.from_crs(3826, 4326, always_xy=True) 算出
    (309050.617, 2770535.957, 121.585198736, 25.041808028),
    (294838.077, 2763949.252, 121.444140679, 24.982830609),
    (197051.773, 2514618.691, 120.484513528, 22.73127258),
    (250000, 2600000, 121.0, 23.503148377),
    (121000, 2750000, 119.723605555, 24.852099893),
    (350000, 2700000, 121.985943809, 24.402901593),
])
def test_twd97_matches_pyproj_within_1cm(x, y, lon, lat):
    got_lon, got_lat = RE.twd97_to_wgs84(x, y)
    assert abs(got_lon - lon) < 2e-7 and abs(got_lat - lat) < 2e-7  # 1e-7° ≈ 1.1 cm


@pytest.mark.parametrize("raw,iso", [("1151202", "2026-12-02"), ("115/12/02", "2026-12-02"), ("99/08/17", "2010-08-17"),
                                       ("1161231", "2027-12-31"), ("", None), ("abc", None), ("1151302", None)])
def test_roc_date(raw, iso):
    assert RE.roc_date(raw) == iso


def test_roc_dates_compare_after_conversion():
    # 北市斜線格式字串比較會錯（"99/08/17" > "115/12/02"）；轉 ISO 後才可比較
    assert "99/08/17" > "115/12/02"
    assert RE.roc_date("99/08/17") < RE.roc_date("115/12/02")


# ── 文字與個資 ─────────────────────────────────────────────────────────
def test_scrub_keeps_time_ranges_and_case_numbers():
    for s in ["0800 2200-0600", "08002200-0600", "0900-1700", "TLCC2025001741", "114年0801號"]:
        assert RE.scrub(s) == s
    assert RE.scrub("洽(02)2345-6789#12") == "洽〔電話已略〕"
    assert RE.scrub("07-123-4567") == "〔電話已略〕"


def test_scrub_removes_phones_and_truncates():
    assert "〔電話已略〕" in RE.scrub("洽 0912-345-678 與 02-2928-2999")
    assert RE.scrub("x" * 200).endswith("…") and len(RE.scrub("x" * 200)) == 121
    assert RE.scrub("") is None


def test_org_only_whitelist():
    c = Counter()
    assert RE.org_only("台灣電力股份有限公司", c, "k") == "台灣電力股份有限公司"
    assert RE.org_only("王小明", c, "k") == "未顯示"
    assert RE.org_only("吉隆", c, "k") == "未顯示"  # 兩字簡稱的公司也寧可藏
    assert RE.org_only("", c, "k") is None
    assert c["hidden_k"] == 2


def test_pipe_group():
    assert RE.pipe_group("自來水") == "water"
    assert RE.pipe_group("電信", "x") == "telecom"
    assert RE.pipe_group("人行道維護") == "road"
    assert RE.pipe_group("污水下水道") == "sewer_drain"
    assert RE.pipe_group("瓦斯") == "gas_oil"
    assert RE.pipe_group("") == "unknown" and RE.pipe_group(None, None) == "unknown"
    assert RE.pipe_group("其他") == "other"


def test_span_status():
    assert RE.span_status("2026-12-01", "2026-12-02", TODAY) == "permitted"  # 訖日當天仍有效
    assert RE.span_status("2026-11-01", "2026-11-30", TODAY) == "expired"
    assert RE.span_status("2027-01-01", "2027-02-01", TODAY) == "upcoming"
    assert RE.span_status("2026-12-01", "2027-01-01", TODAY, working=True) == "working"
    assert RE.span_status(None, None, TODAY) == "permitted"


def test_degenerate_polygon_falls_back_to_line_or_point():
    sliver = {"type": "Polygon", "coordinates": [[[120.1, 22.1], [120.2, 22.2], [120.1, 22.1], [120.1, 22.1]]]}
    assert RE._clean_geometry(sliver)["type"] == "LineString"
    dot = {"type": "Polygon", "coordinates": [[[120.1, 22.1], [120.1, 22.1], [120.1, 22.1], [120.1, 22.1]]]}
    assert RE._clean_geometry(dot) == {"type": "Point", "coordinates": [120.1, 22.1]}


def test_build_span_rejects_unlisted_props():
    with pytest.raises(ValueError):
        RE.build_span("tpe", "A", "1", "臺北市", {"type": "Point", "coordinates": [121.5, 25.0]}, status="working",
                      group="water", start=None, end=None, 承辦人="王小明")


# ── 六個來源 ──────────────────────────────────────────────────────────
def test_thb_kml():
    spans, st = run_parse(RE.parse_thb_kml, "thb_sample.kml")
    assert len(spans) == 4 and st["expired"] == 1 and st["dup_segment"] == 1
    assert {s["src"] for s in spans} == {"thb"}
    assert {s["county"] for s in spans} == {"新竹市", "臺中市"}  # 台→臺
    assert all(s["geometry"]["type"] == "Polygon" and s["props"]["geom_kind"] == "polygon" for s in spans)
    water = [s for s in spans if s["county"] == "新竹市"]
    assert len(water) == 2 and all(s["pipe_group"] == "water" and s["status"] == "permitted" for s in water)
    assert water[0]["approved_start"] == "2026-06-18" and water[0]["approved_end"] == "2027-12-17"
    assert water[0]["props"]["mileage"] == "2k+600~4k+650" and water[0]["props"]["hours"] == "09-16時"
    assert water[0]["props"]["applicant"] == "台灣自來水股份有限公司北區工程處"
    assert "〔電話已略〕" in water[0]["props"]["purpose"]
    tele = next(s for s in spans if s["pipe_group"] == "telecom")
    assert tele["status"] == "upcoming" and tele["props"]["contractor"] == "未顯示"  # 個人姓名
    gas = next(s for s in spans if s["pipe_group"] == "gas_oil")
    assert gas["approved_end"] == "2027-12-31" and gas["status"] == "permitted"  # 以展延期間訖為準
    assert len({s["segment_id"] for s in spans}) == 4
    assert_no_pii(spans)


def test_tpe_json_with_bom_and_positions():
    spans, st = run_parse(RE.parse_tpe_json, "tpe_sample.json")
    assert len(spans) == 4
    ids = {s["segment_id"] for s in spans}
    assert ids == {"tpe:A001:1", "tpe:A001:2", "tpe:B002:1", "tpe:C003:1"}
    a1, a2 = (next(s for s in spans if s["segment_id"] == i) for i in ("tpe:A001:1", "tpe:A001:2"))
    assert a1["geometry"]["type"] == "MultiLineString" and a2["geometry"]["type"] == "MultiPolygon"
    lon, lat = a1["geometry"]["coordinates"][0][0]
    assert abs(lon - 121.585199) < 1e-5 and abs(lat - 25.041808) < 1e-5  # TWD97 已轉 WGS84
    assert a1["district"] == "信義區" and all(s["status"] == "working" for s in spans)
    b = next(s for s in spans if s["case_id"] == "B002")
    assert b["props"]["past_end"] == "Y" and st["past_end"] == 1  # 核准訖日已過、來源仍列今日施工
    assert "length_m" not in b["props"]  # DLen=0 不輸出
    assert b["props"]["applicant"] == "臺北市政府工務局新建工程處" and b["pipe_group"] == "road"
    c = next(s for s in spans if s["case_id"] == "C003")
    assert c["geometry"]["type"] == "Point" and c["props"]["contractor"] == "未顯示"  # 無 Positions → 用 X/Y
    assert_no_pii(spans)


def test_ntpc_merge_all_and_realtime():
    spans, st = run_parse(RE.parse_ntpc, "ntpc_all.csv", "ntpc_rt.csv")
    got = {s["case_id"]: s for s in spans}
    assert set(got) == {"1001", "1003", "1004", "9009"}  # 1002 已過期；1004 以即時檔為準
    assert st["expired"] == 1 and st["superseded_by_rt"] == 1
    assert got["1001"]["status"] == "permitted" and got["1001"]["geometry"]["type"] == "Point"
    assert got["1003"]["status"] == "upcoming"
    assert got["1004"]["status"] == "working" and got["1004"]["geometry"]["type"] == "MultiPolygon"
    assert got["9009"]["status"] == "working" and got["9009"]["geometry"]["type"] == "Point"  # 不在全量檔的即時案，聯集
    assert got["1001"]["pipe_group"] == "sewer_drain" and got["1004"]["pipe_group"] == "water"
    assert got["1001"]["district"] == "土城區" and got["1001"]["props"]["permit_no"] == "1001"
    assert_no_pii(spans)


def test_txg_json():
    spans, st = run_parse(RE.parse_txg_json, "txg_sample.json")
    assert len(spans) == 3 and st["expired"] == 1 and st["no_geom"] == 1
    got = {s["case_id"]: s for s in spans}
    assert got["112B1"]["status"] == "working" and got["112B1"]["geometry"]["type"] == "Polygon"
    assert got["112B2"]["geometry"]["type"] == "MultiPolygon" and got["112B2"]["status"] == "permitted"
    assert got["112B4"]["geometry"]["type"] == "Point"
    assert got["112B4"]["props"]["applicant"] == "未顯示" and got["112B4"]["props"]["contractor"] == "未顯示"
    assert got["112B1"]["pipe_group"] == "telecom" and got["112B1"]["props"]["pipe_raw"] == "電信"
    assert got["112B1"]["props"]["permit_no"] == "U1"
    assert_no_pii(spans)


def test_pthg_xml_drops_out_of_bbox_and_expired():
    spans, st = run_parse(RE.parse_pthg_xml, "pthg_sample.xml")
    assert len(spans) == 1 and st["expired"] == 1 and st["out_of_bbox"] == 1
    s = spans[0]
    assert s["case_id"] == "08115050" and s["county"] == "屏東縣" and s["pipe_group"] == "telecom"
    assert abs(s["geometry"]["coordinates"][0] - 120.484514) < 1e-5


def test_khh_json():
    spans, st = run_parse(RE.parse_khh_json, "khh_sample.json")
    assert len(spans) == 2 and st["expired"] == 1
    got = {s["case_id"]: s for s in spans}
    assert got["K11500048"]["status"] == "permitted" and got["K11600001"]["status"] == "upcoming"
    assert all(s["pipe_group"] == "unknown" for s in spans)
    assert got["K11600001"]["props"]["contractor"] == "未顯示" and got["K11500048"]["props"]["contractor"].startswith("新連發")
    assert_no_pii(spans)


def test_segment_id_is_stable_under_row_order_and_content_hash_tracks_content():
    a, _ = run_parse(RE.parse_txg_json, "txg_sample.json")
    data = json.loads((FIX / "txg_sample.json").read_bytes().decode("utf-8-sig"))
    shuffled = io.BytesIO(json.dumps(list(reversed(data)), ensure_ascii=False).encode("utf-8"))
    b = list(RE.parse_txg_json(shuffled, TODAY, Counter()))
    assert {s["segment_id"]: s["content_hash"] for s in a} == {s["segment_id"]: s["content_hash"] for s in b}
    # 日期變了 → 狀態翻轉 → hash 改變（permitted → upcoming 會開新版本）
    later = list(RE.parse_txg_json(fp("txg_sample.json"), "2020-01-01", Counter()))
    ha = {s["segment_id"]: s["content_hash"] for s in a}
    assert any(ha.get(s["segment_id"]) not in (None, s["content_hash"]) for s in later)


def test_units_registry():
    assert len([u for u in RE.UNITS if u.startswith("thb:")]) == 20 and len(RE.UNITS) == 25
    assert all(RE.UNITS[f"thb:{f}"]["urls"][0].endswith(f"DGS_{f}.kml") for f in RE.THB_FILES)
    assert not any("臺" in f for f in RE.THB_FILES)  # 「臺」開頭檔名回 404，一律用「台」
    assert len(RE.UNITS["ntpc"]["urls"]) == 2


# ── 原始檔去個資 ───────────────────────────────────────────────────────
def test_sanitize_thb_and_ntpc():
    line = "  <td width=100>連絡人電話</td><td>0912345678&nbsp;</td>"
    assert "0912345678" not in RE.sanitize_thb_line(line) and "連絡人電話" in RE.sanitize_thb_line(line)
    keep = "  <td width=100>申請挖掘單位</td><td>台灣自來水公司&nbsp;</td>"
    assert RE.sanitize_thb_line(keep) == keep
    cols = RE.sanitize_ntpc_header(["caseid", "constname", "construction_man", "supervise_mobiletelephone", "remark", "digsite",
                                    "qc_tel_ext", "supervise_localcallservice", "twd97x"])
    assert cols == ["caseid", "digsite", "twd97x"]


def _units_fps(unit):
    names = {"thb:新竹市": ["thb_sample.kml"], "tpe": ["tpe_sample.json"], "ntpc": ["ntpc_all.csv", "ntpc_rt.csv"],
             "txg": ["txg_sample.json"], "pthg": ["pthg_sample.xml"], "khh": ["khh_sample.json"]}
    return [fp(n) for n in names[unit]]


@pytest.mark.parametrize("unit", ["thb:新竹市", "tpe", "ntpc", "txg", "pthg", "khh"])
def test_saved_raw_has_no_pii(unit, tmp_path):
    fps = _units_fps(unit)
    out = C.save_sanitized_raw(tmp_path, unit, NOW, fps)
    text = gzip.open(out, "rt", encoding="utf-8").read()
    for v in FAKE_PII:
        assert v not in text, f"{unit} 原始檔殘留個資 {v}"
    assert len(text) > 50
    assert all(not f.closed for f in fps)  # 解析與去個資不可把暫存檔關掉（還要重讀）


# ── 差異（期間模型）───────────────────────────────────────────────────
def mk(seg, h="h1", end="2027-01-01", status="permitted"):
    return {"segment_id": seg, "content_hash": h, "approved_end": end, "status": status}


def open_row(span_id, seg, h="h1", end="2027-01-01", first=None):
    return {"span_id": span_id, "segment_id": seg, "content_hash": h, "approved_end": end,
            "first_seen_at": first or NOW - timedelta(days=3)}


def test_diff_new_same_changed_gone():
    prev_ok = NOW - timedelta(minutes=30)
    inserts, closes, st = S.diff_unit(
        [open_row(1, "a"), open_row(2, "b", "old"), open_row(3, "c")],
        [mk("a"), mk("b", "new"), mk("d")], NOW, prev_ok, TODAY)
    assert [s["segment_id"] for s in inserts] == ["b", "d"]
    by_id = {c["span_id"]: c["last_seen"] for c in closes}
    assert set(by_id) == {2, 3}
    assert by_id[2] == S._iso(NOW)  # 內容變了：舊版 last_seen ＝ 新版 first_seen（同一時間點交棒）
    assert by_id[3] == S._iso(prev_ok)  # 消失：上一次成功看到的時間，不是現在
    assert st == {"new": 1, "changed": 1, "same": 1, "gone": 1, "expired_close": 0}


def test_diff_expired_row_closes_at_end_of_approved_day():
    _, closes, st = S.diff_unit([open_row(7, "x", end="2026-11-28", first=NOW - timedelta(days=10))], [], NOW, NOW - timedelta(minutes=30), TODAY)
    assert closes == [{"span_id": 7, "last_seen": "2026-11-28T23:59:59+08:00"}] and st["expired_close"] == 1


def test_diff_close_never_before_first_seen():
    first = datetime(2026, 12, 1, 10, 0, tzinfo=RE.TZ)
    _, closes, _ = S.diff_unit([open_row(8, "y", end="2026-11-28", first=first)], [], NOW, None, TODAY)
    assert closes[0]["last_seen"] == S._iso(first)


def test_diff_first_run_gone_without_prev_ok_uses_now():
    _, closes, _ = S.diff_unit([open_row(9, "z")], [], NOW, None, TODAY)
    assert closes[0]["last_seen"] == S._iso(NOW)


def test_insert_tuple_matches_template_and_columns():
    s = list(RE.parse_khh_json(fp("khh_sample.json"), TODAY, Counter()))[0]
    t = S.insert_tuple(s, "khh", NOW)
    assert len(t) == len(S.INSERT_COLS) == 15
    assert t[S.INSERT_COLS.index("fetch_unit")] == "khh" and t[S.INSERT_COLS.index("first_seen_at")] == S._iso(NOW)
    assert json.loads(t[S.INSERT_COLS.index("geom")])["type"] == "Point"
    assert json.loads(t[S.INSERT_COLS.index("anchor")])["coordinates"] == s["anchor"]
    # template 的元素數＝欄位數；SQL 為 R5 固定形狀（只有 VALUES %s）
    assert len(bulk._parse_template(S.INSERT_TEMPLATE, len(S.INSERT_COLS))) == 15
    assert S.INSERT_SQL.count("%s") == 1 and "ON CONFLICT (segment_id) WHERE last_seen_at IS NULL DO NOTHING" in S.INSERT_SQL


# ── runner ────────────────────────────────────────────────────────────
def args(**kw):
    base = dict(dry_run=True, all=False, only=None, deadline=None, state_dir=None, data_dir=None, out=None)
    base.update(kw)
    return types.SimpleNamespace(**base)


def make_downloader(missing=(), html=()):
    url_to = {RE.UNITS["thb:新竹市"]["urls"][0]: "thb_sample.kml", RE.UNITS["tpe"]["urls"][0]: "tpe_sample.json",
              RE.UNITS["ntpc"]["urls"][0]: "ntpc_all.csv", RE.UNITS["ntpc"]["urls"][1]: "ntpc_rt.csv",
              RE.UNITS["txg"]["urls"][0]: "txg_sample.json", RE.UNITS["pthg"]["urls"][0]: "pthg_sample.xml",
              RE.UNITS["khh"]["urls"][0]: "khh_sample.json"}
    calls = []

    def dl(url, kind):
        calls.append(url)
        if url in missing:
            raise C.FetchError("HTTP 503")
        if url in html:
            raise C.FetchError("HTML 擋頁或非預期內容")
        return dict(fp=fp(url_to[url]), last_modified="Sun, 29 Nov 2026 11:01:56 GMT", bytes=1)
    dl.calls = calls
    return dl


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.setenv("SOURCE_GAP_SEC", "0")
    monkeypatch.setenv("SKIP_WINDOWS", "")


ONLY = "thb:新竹市,tpe,ntpc,txg,pthg,khh"


def test_dry_run_round_writes_snapshots_and_state(tmp_path, caplog):
    caplog.set_level("INFO", logger="road_excavation")
    st, out = tmp_path / "state", tmp_path / "out"
    rc = C.run_round(args(only=ONLY, state_dir=st, out=out, data_dir=tmp_path / "data"), now=NOW,
                     downloader=make_downloader(), sleep=lambda s: None, meminfo=lambda: 2048)
    assert rc == 0
    units = json.loads((st / "units.json").read_text())
    assert set(units) == set(ONLY.split(",")) and all(u["fail_streak"] == 0 and u["last_rows"] for u in units.values())
    snaps = sorted(p.name for p in out.glob("road_excavation/2026/12/02/snap_*.jsonl.gz"))
    assert len(snaps) == 6
    n = sum(1 for p in out.glob("road_excavation/2026/12/02/snap_*.jsonl.gz") for _ in gzip.open(p, "rt"))
    assert n == 4 + 4 + 4 + 3 + 1 + 2
    last = [r.message for r in caplog.records if "本輪結束" in r.message]
    assert len(last) == 1 and re.search(r"db=dry written=\d+ elapsed=[\d.]+s rss=", last[0])
    health = json.loads((st / "source_health.json").read_text())
    assert health["alerts"] == [] and (st / "last_round.txt").exists()
    assert not (st / "runner.json").read_text().count("running")  # 正常結束會清掉「進行中」標記
    # 第二次：5 分鐘後沒到期 → 不抓；30 分鐘後（扣 3 分寬限）北市、新北、臺中到期，公路局（2 小時）、屏東／高雄（6 小時）沒到
    due = lambda t: sorted(u for u in ONLY.split(",") if C.is_due(u, t, units[u], 0))  # noqa: E731
    assert due(NOW + timedelta(minutes=5)) == []
    assert due(NOW + timedelta(minutes=28)) == ["ntpc", "tpe", "txg"]
    assert due(NOW + timedelta(minutes=121)) == ["ntpc", "thb:新竹市", "tpe", "txg"]
    assert due(NOW + timedelta(hours=6, minutes=1)) == sorted(ONLY.split(","))


def test_failure_backs_off_and_keeps_other_units(tmp_path):
    st = tmp_path / "state"
    dl = make_downloader(missing={RE.UNITS["txg"]["urls"][0]}, html={RE.UNITS["khh"]["urls"][0]})
    rc = C.run_round(args(only=ONLY, state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=NOW,
                     downloader=dl, sleep=lambda s: None, meminfo=lambda: 2048)
    assert rc == 0
    u = json.loads((st / "units.json").read_text())
    assert u["txg"]["fail_streak"] == 1 and u["txg"]["next_try_at"] == (NOW + timedelta(minutes=30)).isoformat(timespec="seconds")
    assert "last_ok_at" not in u["txg"] and u["tpe"]["fail_streak"] == 0
    assert C.backoff_minutes(1) == 30 and C.backoff_minutes(2) == 60 and C.backoff_minutes(4) == 240 and C.backoff_minutes(9) == 360
    # 退避期內不重試
    assert not C.is_due("txg", NOW + timedelta(minutes=10), u["txg"], 0)
    assert C.is_due("txg", NOW + timedelta(minutes=31), u["txg"], 0)


def test_suspicious_zero_rows_is_a_failure(tmp_path):
    st = tmp_path / "state"
    st.mkdir()
    (st / "units.json").write_text(json.dumps({"txg": {"last_rows": 1990, "last_ok_at": (NOW - timedelta(hours=1)).isoformat()}}))
    empty = io.BytesIO(b"[]")
    dl = lambda url, kind: dict(fp=io.BytesIO(empty.getvalue()), last_modified=None, bytes=2)  # noqa: E731
    C.run_round(args(only="txg", state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=NOW, downloader=dl,
                sleep=lambda s: None, meminfo=lambda: 2048)
    u = json.loads((st / "units.json").read_text())["txg"]
    assert u["fail_streak"] == 1 and "可疑的 0 筆" in u["last_error"] and u["last_rows"] == 1990


def _drop_round(tmp_path, monkeypatch, prev_rows, rows, now=NOW, streak=None):
    """假造「上一輪 prev_rows 筆、本輪 rows 筆」跑一輪，回傳 txg 的狀態。"""
    st = tmp_path / "state"
    st.mkdir(exist_ok=True)
    us = {"last_rows": prev_rows, "last_ok_at": (now - timedelta(hours=1)).isoformat()}
    if streak is not None:
        us["suspect_streak"] = streak
    (st / "units.json").write_text(json.dumps({"txg": us}))
    monkeypatch.setattr(RE, "parse_unit", lambda unit, fps, today, stats: iter(
        [{"segment_id": f"s{i}", "content_hash": f"h{i}"} for i in range(rows)]))
    dl = lambda url, kind: dict(fp=io.BytesIO(b"[]"), last_modified=None, bytes=2)  # noqa: E731
    C.run_round(args(only="txg", state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=now, downloader=dl,
                sleep=lambda s: None, meminfo=lambda: 2048)
    return json.loads((st / "units.json").read_text())["txg"]


@pytest.mark.parametrize("prev,now_n,suspicious", [(27, 3, True), (52, 1, True), (10, 8, False), (10, 3, False),
                                                   (9, 1, False), (5, 0, False), (100, 29, True), (100, 30, False)])
def test_is_suspicious_drop(prev, now_n, suspicious):
    assert C.is_suspicious_drop(prev, now_n) is suspicious


def test_sudden_drop_is_failure_and_keeps_previous(tmp_path, monkeypatch):
    u = _drop_round(tmp_path, monkeypatch, 27, 3)
    assert u["fail_streak"] == 1 and "筆數驟降" in u["last_error"] and u["last_rows"] == 27 and u["suspect_streak"] == 1


def test_normal_decrease_is_accepted(tmp_path, monkeypatch):
    u = _drop_round(tmp_path, monkeypatch, 10, 8)
    assert u["fail_streak"] == 0 and u["last_rows"] == 8 and "suspect_streak" not in u


def test_zero_rows_still_uses_old_rule(tmp_path, monkeypatch):
    # 上一輪 5 筆 → 0 筆：低於 N，原有規則（min_prev_rows）也不擋；新規則不插手，照常接受
    u = _drop_round(tmp_path, monkeypatch, 5, 0)
    assert u["fail_streak"] == 0 and u["last_rows"] == 0 and "suspect_streak" not in u


def test_low_count_accepted_after_k_consecutive_rounds(tmp_path, monkeypatch):
    monkeypatch.setenv("ROAD_EXCAVATION_DROP_ACCEPT_AFTER", "3")
    u = _drop_round(tmp_path, monkeypatch, 52, 1, streak=1)  # 第 2 次：仍沿用
    assert u["fail_streak"] == 1 and u["suspect_streak"] == 2 and u["last_rows"] == 52
    u = _drop_round(tmp_path, monkeypatch, 52, 1, streak=2)  # 第 3 次：接受
    assert u["fail_streak"] == 0 and u["last_rows"] == 1 and "suspect_streak" not in u


def test_recovery_resets_suspect_streak(tmp_path, monkeypatch):
    u = _drop_round(tmp_path, monkeypatch, 52, 50, streak=4)
    assert u["fail_streak"] == 0 and u["last_rows"] == 50 and "suspect_streak" not in u


def test_memory_gate_skips_round(tmp_path, caplog):
    st = tmp_path / "state"
    dl = make_downloader()
    rc = C.run_round(args(only=ONLY, state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=NOW,
                     downloader=dl, sleep=lambda s: None, meminfo=lambda: 120)
    assert rc == 0 and dl.calls == []
    assert any("記憶體不足" in r.message for r in caplog.records)
    h = json.loads((st / "source_health.json").read_text())
    assert sum(v.get("mem_skip", 0) for v in h["runner"]["hourly"].values()) == 1


def test_skip_window(tmp_path, monkeypatch):
    monkeypatch.setenv("SKIP_WINDOWS", "00:50-01:50,03:00-03:40")
    assert C.in_windows(datetime(2026, 12, 2, 1, 23, tzinfo=RE.TZ), "00:50-01:50,03:00-03:40")
    assert C.in_windows(datetime(2026, 12, 2, 3, 23, tzinfo=RE.TZ), "00:50-01:50,03:00-03:40")
    assert not C.in_windows(datetime(2026, 12, 2, 2, 23, tzinfo=RE.TZ), "00:50-01:50,03:00-03:40")
    dl = make_downloader()
    C.run_round(args(state_dir=tmp_path / "s", out=tmp_path / "o", data_dir=tmp_path / "d"),
                now=datetime(2026, 12, 2, 1, 23, tzinfo=RE.TZ), downloader=dl, sleep=lambda s: None, meminfo=lambda: 2048)
    assert dl.calls == []


def test_overrun_marker_degrades_after_three(tmp_path):
    st = tmp_path / "state"
    st.mkdir()
    for i in range(3):  # 「開始但沒結束」連續 3 次
        (st / "runner.json").write_text(json.dumps({"running": "x", "overrun_streak": i}))
        C.run_round(args(only="khh", state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=NOW + timedelta(hours=i),
                    downloader=make_downloader(), sleep=lambda s: None, meminfo=lambda: 2048)
    r = json.loads((st / "runner.json").read_text())
    assert r["degrade_level"] == 1 and (st / "ALERT_degraded").exists()
    assert C.effective_interval("tpe", 1) == 60 and C.effective_interval("tpe", 2) == 120


def test_sniff_detects_block_pages():
    assert C.sniff("tpe", b"<html><body>Request Rejected</body></html>") == "HTML 擋頁或非預期內容"
    assert C.sniff("thb", b'<?xml version="1.0"?><kml xmlns="x">') is None
    assert C.sniff("thb", b"<html>hi</html>") is not None
    assert C.sniff("tpe", b"\xef\xbb\xbf{ \"type\"") is None
    assert C.sniff("ntpc", b"\xef\xbb\xbfcaseid,casetype") is None and C.sniff("ntpc", b"foo,bar") is not None
    assert C.sniff("khh", b"[") is None and C.sniff("pthg", b"<?xml") is None and C.sniff("pthg", b"foo") is not None


# ── DB 路徑（假連線）─────────────────────────────────────────────────
class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        if self.conn.fail_on and self.conn.fail_on in sql:
            import psycopg2
            raise psycopg2.OperationalError("simulated")
        self.conn.executed.append((sql, params))
        if sql == S.OPEN_ROWS_SQL:
            self._rows = self.conn.open_rows.get(params[0], [])
        elif sql == S.LAST_OK_SQL:
            self._rows = self.conn.last_ok

    def fetchall(self):
        return self._rows


class FakeConn:
    def __init__(self, open_rows=None, last_ok=None, fail_on=None):
        self.executed, self.commits, self.rollbacks = [], 0, 0
        self.open_rows, self.last_ok, self.fail_on, self.closed = open_rows or {}, last_ok or [], fail_on, 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = 1


@pytest.fixture
def fake_bulk(monkeypatch):
    rec = {"values": [], "json": []}
    monkeypatch.setattr(bulk, "execute_values", lambda cur, sql, rows, template=None, page_size=100, fetch=False:
                        rec["values"].append((sql, template, list(rows))))
    monkeypatch.setattr(bulk, "execute_json", lambda cur, sql, rows, page_size=100, fetch=False:
                        rec["json"].append((sql, list(rows))))
    return rec


def test_db_round_writes_only_changes_and_status(tmp_path, fake_bulk):
    # khh：DB 已有 K11500048 的舊版本（內容不同）＋一個已不在清單的段
    first = NOW - timedelta(days=2)
    conn = FakeConn(open_rows={"khh": [(11, "khh:K11500048:" + RE.geom_hash({"coordinates": [120.342534, 22.829765]}), "OLD", None, first),
                                       (12, "khh:GONE:abcd1234", "h", None, first)]},
                    last_ok=[("khh", NOW - timedelta(minutes=30))])
    st = tmp_path / "state"
    rc = C.run_round(args(dry_run=False, only="khh", state_dir=st, data_dir=tmp_path / "d"), now=NOW, connect=lambda: conn,
                     downloader=make_downloader(), sleep=lambda s: None, meminfo=lambda: 2048)
    assert rc == 0 and conn.commits == 1 and conn.closed == 1
    (sql, tmpl, rows), = fake_bulk["values"]
    assert sql == S.INSERT_SQL and tmpl == S.INSERT_TEMPLATE and len(rows) == 2  # 變更版本＋新段
    (csql, closes), = fake_bulk["json"]
    assert csql == S.CLOSE_SQL and {c["span_id"] for c in closes} == {11, 12}
    gone = next(c for c in closes if c["span_id"] == 12)
    assert gone["last_seen"] == S._iso(NOW - timedelta(minutes=30))
    status_sql, params = conn.executed[-1]
    assert status_sql == S.STATUS_UPSERT_SQL and params[0] == "khh" and params[5] == "ok" and params[6] == 2
    assert (st / "units.json").exists() and json.loads((st / "units.json").read_text())["khh"]["last_rows"] == 2


def test_db_failure_does_not_advance_local_state(tmp_path, fake_bulk):
    conn = FakeConn(fail_on="FROM live.road_excavation_spans WHERE fetch_unit")
    st = tmp_path / "state"
    rc = C.run_round(args(dry_run=False, only="khh,pthg", state_dir=st, data_dir=tmp_path / "d"), now=NOW, connect=lambda: conn,
                     downloader=make_downloader(), sleep=lambda s: None, meminfo=lambda: 2048)
    assert rc == 1 and conn.rollbacks >= 1
    u = json.loads((st / "units.json").read_text())
    assert all("last_ok_at" not in v and not v.get("fail_streak") for v in u.values())  # DB 失敗不算來源失敗、不推進排程
    assert not list((tmp_path / "d").glob("road_excavation/**/snap_*"))  # 沒落地就不留快照


def test_fetch_failure_writes_status_only_and_never_closes(tmp_path, fake_bulk):
    conn = FakeConn(last_ok=[("txg", NOW - timedelta(minutes=30))])
    dl = make_downloader(missing={RE.UNITS["txg"]["urls"][0]})
    C.run_round(args(dry_run=False, only="txg", state_dir=tmp_path / "s", data_dir=tmp_path / "d"), now=NOW,
                connect=lambda: conn, downloader=dl, sleep=lambda s: None, meminfo=lambda: 2048)
    assert fake_bulk["values"] == [] and fake_bulk["json"] == []  # 失敗：不寫、不關
    sql, params = conn.executed[-1]
    assert sql == S.STATUS_UPSERT_SQL and params[5] == "error" and params[8] == 1 and params[2] is None


def test_unit_failing_over_seven_days_closes_open_rows_once(tmp_path, fake_bulk):
    conn = FakeConn(last_ok=[("txg", NOW - timedelta(days=8))])
    dl = make_downloader(missing={RE.UNITS["txg"]["urls"][0]})
    C.run_round(args(dry_run=False, only="txg", state_dir=tmp_path / "s", data_dir=tmp_path / "d"), now=NOW,
                connect=lambda: conn, downloader=dl, sleep=lambda s: None, meminfo=lambda: 2048)
    assert any(sql == S.STALE_CLOSE_SQL for sql, _ in conn.executed)


# ── 記憶體峰值（Linux 才有意義；macOS 只驗腳本可跑）──────────────────────
def test_peak_rss_measurement_script():
    r = subprocess.run([sys.executable, "-I", str(APP / "measure_peak.py")], capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stderr[-500:]
    m = re.search(r"peak_rss_mb=([\d.]+)", r.stdout)
    peak = float(m.group(1))
    import warnings
    # pytest 的 warnings summary 會把這行留在 CI log 裡（通過的測試不印 stdout），MemoryMax 定案要看 Linux 這個數字
    warnings.warn(f"road_excavation 合成資料（12-02 量級）解析＋差異 峰值 RSS = {peak} MB（{sys.platform}）", stacklevel=1)
    summary = json.loads(r.stdout.splitlines()[0])
    assert summary["spans"] > 5000
    if sys.platform.startswith("linux"):
        # MemoryMax 120 MB ＝ 峰值 × 1.5 以上；超過 80 MB 就要重新評估
        assert peak < 80, f"峰值 {peak} MB × 1.5 超過 MemoryMax 120 MB"


# ── 監控／歸檔登記 ────────────────────────────────────────────────────
def _health():
    import importlib.util
    spec = importlib.util.spec_from_file_location("health_report_re_test", ROOT / "external" / "_shared" / "health_report.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_health_targets_and_log_line_contract():
    h = _health()
    t = next(t for t in h.DEFAULT_TARGETS if t["name"] == "road_excavation")
    assert t["status_file"].endswith("source_health.json") and t["expected_interval_min"] == 30
    a = next(t for t in h.ARCHIVE_TARGETS if t["app"] == "road-excavation")
    assert a["collectors"] == ["road_excavation"]
    # runner 的單行摘要要對得上 health_report 的 pattern（db=ok／none 才算成功）
    ok = "2026-12-02 14:24:30 [INFO] 本輪結束 units=6 ok=6 fail=0 deferred=0 new=3 closed=1 db=ok written=4 elapsed=12.0s rss=70.1MB"
    bad = ok.replace("db=ok", "db=fail")
    assert re.search(t["run_pattern"], ok) and re.search(t["success_pattern"], ok).group(1) == "4"
    assert not re.search(t["success_pattern"], bad)
    src = (APP / "road_excavation_collect.py").read_text(encoding="utf-8")
    assert 'log.info(f"本輪結束 units=' in src and 'db={db_state} written={written} elapsed={elapsed}s rss={rss}MB")' in src


def test_archive_script_collectors_and_local_dates(tmp_path):
    import importlib.util
    spec = importlib.util.spec_from_file_location("archive_road_excavation_t", APP / "archive_road_excavation.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    assert m.COLLECTORS == ("road_excavation",)
    root = tmp_path / "road_excavation"
    for day in ("2026/11/20", "2026/12/01", "2026/12/02"):
        (root / day).mkdir(parents=True)
    today = datetime(2026, 12, 2, tzinfo=RE.TZ)
    due = [d.strftime("%Y-%m-%d") for d in m.local_due_dates(root, today, 3)]
    assert due == ["2026-11-20"]  # 保留最近 3 天（含今天以前 3 天）；更早的（含漏跑的舊日期）都會補


def test_cross_layer_map_and_noncollector_registration():
    import yaml
    cfg = yaml.safe_load((ROOT / "config" / "cross_layer_map.yaml").read_text(encoding="utf-8"))
    e = cfg["road_excavation"] if "road_excavation" in cfg else cfg["collectors"]["road_excavation"]
    assert e["deployment"] == "hicloud_vm" and e["expected_interval_min"] == 30
    assert e["supabase_tables"] == ["live.road_excavation_spans", "live.road_excavation_source_status"]
    assert e["s3_prefixes"][0]["prefix"] == "road_excavation/archives/"


# ── Codex review 巡檢 2026-12-05 ──────────────────────────────────────
def test_dry_run_without_state_dir_does_not_touch_production_state(tmp_path, monkeypatch):
    prod = tmp_path / "prod_state"
    monkeypatch.setenv("STATE_DIR", str(prod))
    out = tmp_path / "out"
    rc = C.run_round(args(only="tpe", out=out, data_dir=tmp_path / "data"), now=NOW,
                     downloader=make_downloader(), sleep=lambda s: None, meminfo=lambda: 2048)
    assert rc == 0
    assert not prod.exists()  # 正式狀態目錄一個檔都沒被建立或改寫
    assert (out / "state" / "units.json").exists()


def test_diff_taipei_gone_after_permit_end_uses_last_observation():
    row = open_row(7, "x", end="2026-11-28", first=datetime(2026, 12, 1, 10, 0, tzinfo=RE.TZ))
    prev_ok = NOW - timedelta(minutes=30)
    _, closes, _ = S.diff_unit([row], [], NOW, prev_ok, TODAY, "tpe")
    assert closes[0]["last_seen"] == S._iso(prev_ok)
    _, closes, _ = S.diff_unit([row], [], NOW, prev_ok, TODAY, "txg")  # 其他單位維持回推到訖日（再被 first_seen 夾住）
    assert closes[0]["last_seen"] == S._iso(row["first_seen_at"])


def test_memory_skip_refreshes_health_warnings(tmp_path):
    st = tmp_path / "state"
    C.run_round(args(only=ONLY, state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=NOW,
                downloader=make_downloader(), sleep=lambda s: None, meminfo=lambda: 120)
    h = json.loads((st / "source_health.json").read_text())
    assert any("記憶體不足跳過" in w for w in h["warnings"])


def _head_state(tmp_path, last_ok):
    st = tmp_path / "state"
    st.mkdir()
    lm = "Sun, 29 Nov 2026 11:01:56 GMT"
    (st / "units.json").write_text(json.dumps({"thb:新竹市": {"last_modified": lm, "last_ok_at": last_ok, "last_rows": 4}}))
    return st, lm


def test_head_shortcut_skipped_when_taipei_date_changed(tmp_path, monkeypatch):
    st, lm = _head_state(tmp_path, (NOW - timedelta(days=1)).isoformat(timespec="seconds"))
    monkeypatch.setattr(C, "head_last_modified", lambda *a, **k: lm)
    dl = make_downloader()
    C.run_round(args(only="thb:新竹市", state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=NOW,
                session=object(), downloader=dl, sleep=lambda s: None, meminfo=lambda: 2048)
    assert dl.calls  # 跨日：檔案沒變也要重抓重算（upcoming／過期依今日）


def test_head_shortcut_still_used_same_day(tmp_path, monkeypatch):
    st, lm = _head_state(tmp_path, (NOW - timedelta(minutes=30)).isoformat(timespec="seconds"))
    monkeypatch.setattr(C, "head_last_modified", lambda *a, **k: lm)
    dl = make_downloader()
    C.run_round(args(only="thb:新竹市", state_dir=st, out=tmp_path / "o", data_dir=tmp_path / "d"), now=NOW,
                session=object(), downloader=dl, sleep=lambda s: None, meminfo=lambda: 2048)
    assert dl.calls == []


def test_stale_close_invalidates_cached_last_modified(tmp_path, fake_bulk):
    st = tmp_path / "s"
    st.mkdir()
    (st / "units.json").write_text(json.dumps({"txg": {"last_modified": "Sun, 29 Nov 2026 11:01:56 GMT"}}))
    conn = FakeConn(last_ok=[("txg", NOW - timedelta(days=8))])
    dl = make_downloader(missing={RE.UNITS["txg"]["urls"][0]})
    C.run_round(args(dry_run=False, only="txg", state_dir=st, data_dir=tmp_path / "d"), now=NOW,
                connect=lambda: conn, downloader=dl, sleep=lambda s: None, meminfo=lambda: 2048)
    u = json.loads((st / "units.json").read_text())["txg"]
    assert u["stale_closed"] is True and "last_modified" not in u


@pytest.mark.parametrize("row,expected_rc", [((True, True), 0), ((True, False), 1), ((False, False), 1)])
def test_dry_check_fails_when_tables_missing(monkeypatch, row, expected_rc):
    for k in ("SUPABASE_DB_URL", "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_BUCKET"):
        monkeypatch.setenv(k, "x")

    class Cur:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute(self, sql): pass
        def fetchone(self): return row

    class Conn:
        def cursor(self): return Cur()
        def close(self): pass

    monkeypatch.setattr(C, "connect_db", lambda: Conn())
    assert C.dry_check() == expected_rc
