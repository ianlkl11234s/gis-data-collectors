"""國道看板文字回放（external/freeway_tisv_vm/cms_replay.py）離線測試：不連網、不碰 S3／R2、不讀 .env。

重點是「與 analytics build.py 位元相同」：合成資料涵蓋四種缺值、多訊息、zero_coord、not_in_static、重複 CMSID，
golden hash 由 analytics 版算出；analytics checkout 在本機時還會現場比對（沒有就 skip）。
"""
import gzip
import hashlib
import importlib.util
import io
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from xml.sax.saxutils import escape

import pytest

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "external" / "freeway_tisv_vm"
sys.path.insert(0, str(ROOT / "external" / "vm_common"))
sys.path.insert(0, str(APP))
import cms_replay as C  # noqa: E402
import motc20 as M  # noqa: E402
import replay as R  # noqa: E402
import tisv_common as T  # noqa: E402

NS = "http://traffic.transportdata.tw/standard/traffic/schema/"
NOW = datetime(2026, 12, 3, 1, 30, tzinfo=T.TZ)
GOLDEN_SYNTH_SHA256_12 = "1b96b4e99efc"   # analytics build.py 對下面合成資料算出的日檔 hash 前 12 碼
GIS = next((p for p in ROOT.parents if (p / "taipei-gis-analytics").is_dir()), ROOT)   # 工作區根；CI 沒有就找不到→skip
_A = GIS / "taipei-gis-analytics"
ANALYTICS = [p for p in (
    _A / ".worktrees" / "fwy-5-cms-replay" / "pipelines" / "transportation" / "freeway_cms_replay",
    _A / "pipelines" / "transportation" / "freeway_cms_replay",
) if (p / "build.py").exists()]


# ---------- 合成資料 ----------
def _static_xml(boards, update="2026-12-02T23:05:14+08:00"):
    out = [f'<CMSList xmlns="{NS}"><UpdateTime>{update}</UpdateTime><CMSs>']
    for b in boards:
        out.append("<CMS>")
        for k in ("CMSID", "SubAuthorityCode", "LinkID", "LocationType", "PositionLon", "PositionLat", "RoadID",
                  "RoadName", "RoadClass", "RoadDirection"):
            if k in b:
                out.append(f"<{k}>{escape(str(b[k]))}</{k}>")
        if "start" in b:
            out.append(f"<RoadSection><Start>{b['start']}</Start><End>{b['end']}</End></RoadSection>")
        if "LocationMile" in b:
            out.append(f"<LocationMile>{b['LocationMile']}</LocationMile>")
        out.append("</CMS>")
    out.append("</CMSs></CMSList>")
    return "".join(out).encode("utf-8")


def _live_xml(recs):
    """recs＝[(id, status, message_status, [(text, type, priority)…])]；type／priority 為 None 就不寫該元素。"""
    out = [f'<CMSLiveList xmlns="{NS}"><UpdateTime>x</UpdateTime><CMSLives>']
    for cid, st, mst, msgs in recs:
        out.append("<CMSLive>")
        if cid is not None:
            out.append(f"<CMSID>{escape(cid)}</CMSID>")
        if mst is not None:
            out.append(f"<MessageStatus>{mst}</MessageStatus>")
        if msgs is not None:
            out.append("<Messages>")
            for t, ty, pr in msgs:
                out.append("<Message>")
                if t is not None:
                    out.append(f"<Text>{escape(t)}</Text>")
                if ty is not None:
                    out.append(f"<Type>{ty}</Type>")
                if pr is not None:
                    out.append(f"<Priority>{pr}</Priority>")
                out.append("</Message>")
            out.append("</Messages>")
        if st is not None:
            out.append(f"<Status>{st}</Status>")
        out.append("</CMSLive>")
    out.append("</CMSLives></CMSLiveList>")
    return "".join(out).encode("utf-8")


def _board(cid, lon, lat, road="國道1號", d="S", mile="1K+250", **kw):
    return {"CMSID": cid, "SubAuthorityCode": "NFB-NR", "LinkID": "L" + cid, "LocationType": "1", "PositionLon": lon,
            "PositionLat": lat, "RoadID": "000010", "RoadName": road, "RoadClass": "0", "RoadDirection": d,
            "start": "甲", "end": "乙", "LocationMile": mile, **kw}


def write_synthetic_day(d: Path):
    """CMS_0000＋若干 CMSLive。涵蓋：Type 7/1/6/其他/缺、多訊息、空白文字、MessageStatus=0、Status≠0、板不在某格、
    zero_coord、not_in_static、靜態重複 CMSID、動態重複 CMSID、同桶多檔（取第一個）、整格缺檔。"""
    d.mkdir(parents=True, exist_ok=True)
    static = [
        _board("A", "121.1", "25.1", mile="47K+510"),
        _board("B", "0", "0"),                                  # zero_coord（動態有出現 → 列入 excluded）
        _board("C", "121.2", "25.2"),                           # 動態從沒出現 → 不進 boards
        _board("D", "121.3", "25.3", d="N", mile="x"),          # Status≠0
        _board("E", "121.4", "25.4", d="E"),                    # 多訊息
        _board("F", "121.5", "25.5", d="0"),                    # 空白文字
        _board("G", "121.6", "25.6"),                           # MessageStatus=0
        _board("H", "121.7", "25.7"),                           # 有些格不在
        _board("Z", "oops", "25.0"),                            # 座標不是數字 → zero_coord；動態沒出現 → 不列
        _board("A", "121.11", "25.11", mile="48K+000"),         # 靜態重複 CMSID：後者覆蓋值、位置維持第一次的
    ]
    (d / "CMS_0000.xml.gz").write_bytes(gzip.compress(_static_xml(static), mtime=0))
    t = lambda x, ty="6", pr="10": (x, ty, pr)  # noqa: E731
    slots = {
        "0000": [("A", "0", "1", [t("  注意車前動態 ")]), ("B", "0", "1", [t("zero")]), ("D", "0", "1", [t("d0")]),
                 ("E", "0", "1", [t("第一則", "7", "20"), t("第二則", "1")]), ("F", "0", "1", [t("   ")]),
                 ("G", "0", "0", [t("被忽略")]), ("H", "0", "1", [t("h", "5", None)]), ("X", "0", "1", [t("不在靜態")])],
        "0002": [("A", "0", "1", [t("同桶第二檔不採用")])],
        "0010": [("A", "0", "1", [t("至 汐止 約 7分", "1", "20")]), ("D", "4", "1", [t("壞掉")]), ("E", "0", "1", [t("", "7"), t("唯一有字", "7")]),
                 ("F", "0", "1", []), ("G", "0", "1", [t("g", None, None)]), ("X", None, "1", [t("x")]),
                 ("A", "0", "1", [t("重複 CMSID 後者覆蓋", "7", "20")])],
        "0025": [("H", "0", "1", [t("h", "5", None)]), ("E", "0", None, None), ("D", "0", "1", None)],
        "1210": [("A", "0", "1", [t("  注意車前動態 ")]), ("D", "0", "1", [t("d0")]), ("E", "0", "1", [t("第一則", "7", "20")]),
                 ("G", "0", "1", [t("g", "9", "1")]), (None, "0", "1", [t("無 id")])],
        "2350": [("A", "0", "1", [t("夜", "7", "20")]), ("D", "0", "1", [t("夜", "7", "20")])],
    }
    for hhmm, recs in slots.items():
        (d / f"CMSLive_{hhmm}.xml.gz").write_bytes(gzip.compress(_live_xml(recs), mtime=0))
    (d / "CMSLive_0030.xml.gz.part").write_bytes(b"junk")   # 沒抓完的檔不算


def _analytics_build(raw_day: Path, tmp_path: Path, day: str):
    """用 analytics build.py 在隔離的資料根目錄算同一天，回傳日檔 bytes。"""
    root = tmp_path / "aroot"
    (root / "data/raw/transportation/freeway_cms_replay").mkdir(parents=True)
    (root / "data/raw/transportation/freeway_cms_replay" / day).symlink_to(raw_day)
    old_env, old_path = os.environ.get("FREEWAY_CMS_DATA_ROOT"), list(sys.path)
    for m in ("config", "build"):
        sys.modules.pop(m, None)
    os.environ["FREEWAY_CMS_DATA_ROOT"] = str(root)
    sys.path.insert(0, str(ANALYTICS[0]))
    try:
        spec = importlib.util.spec_from_file_location("analytics_cms_build", ANALYTICS[0] / "build.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        entry, _doc, _size = mod.build_day(day)
        return (root / "data/processed/transportation/freeway_cms_replay/v1" / entry["file"]).read_bytes(), entry
    finally:
        os.environ.pop("FREEWAY_CMS_DATA_ROOT", None)
        if old_env is not None:
            os.environ["FREEWAY_CMS_DATA_ROOT"] = old_env
        sys.path[:] = old_path
        for m in ("config", "build"):
            sys.modules.pop(m, None)


# ---------- 建日檔 ----------
def test_synthetic_day_contract_values(tmp_path):
    write_synthetic_day(tmp_path / "raw")
    entry, data, stem = C.build_day("20261202", tmp_path / "raw", NOW)
    doc = json.loads(data)
    assert doc["schema"] == "pulse-freeway-cms-day-v1" and doc["date"] == "2026-12-02"
    assert [x for x in doc["slot_src"] if x] == ["0000", "0010", "0025", "1210", "2350"]   # 同桶取第一個、.part 不算
    assert doc["slot_src"][0] == "0000" and doc["slot_src"][3] is None and doc["slot_src"][2] == "0025"
    ids = [b["id"] for b in doc["boards"]]
    assert ids == ["A", "D", "E", "F", "G", "H"]            # 靜態順序；B 排除、C 沒出現、Z 沒出現
    assert doc["boards"][0]["mile"] == "48K+000"            # 靜態重複：後者覆蓋值
    assert doc["boards"][1]["mile_km"] is None              # 格式不符
    assert doc["excluded"] == [{"id": "B", "reason": "zero_coord"}, {"id": "X", "reason": "not_in_static"},
                               {"id": None, "reason": "not_in_static"}]   # Z 動態沒出現 → 不列；無 CMSID 的動態記錄照原版記 None
    g = {b["id"]: doc["grid"][i] for i, b in enumerate(doc["boards"])}
    assert g["A"][0] >= 0 and g["A"][3] == -1               # 第 3 格沒有快照
    assert g["D"][1] == -3 and doc["status"][str(1)]["1"] == "4"   # Status≠0 原碼保留
    assert g["F"][0] == -4 and g["F"][1] == -4 and g["G"][0] == -4   # 空白文字／無訊息／MessageStatus=0
    assert g["H"][1] == -2 and g["H"][2] >= 0               # 檔內沒有這塊看板
    assert doc["texts"][g["A"][0]][0] == "  注意車前動態 "     # 原文保留空白
    assert g["E"][0] == g["E"][1] or doc["texts"][g["E"][0]][0] == "第一則"
    assert doc["multi_message_cells"] == 1                  # 只有 0000 的 E 有兩則有字訊息（0010 的第一則是空字串）
    sc = doc["slot_counts"]
    assert sc["abnormal"][1] == 1 and sc["absent"][1] == 1 and sum(sc["7"]) > 0
    assert entry["slots_present"] == 5 and entry["slots_missing"] == 139 and entry["provisional"] is False
    assert entry["event_board_hours"] == round(sum(sc["7"]) * 10 / 60, 4)
    assert entry["file"] == f"days/{stem}.json" and stem.endswith(hashlib.sha256(data).hexdigest()[:12])


def test_provisional_when_day_is_today_or_later(tmp_path):
    write_synthetic_day(tmp_path / "raw")
    e, _, _ = C.build_day("20261203", tmp_path / "raw", NOW)
    assert e["provisional"] is True


def test_synthetic_day_is_deterministic_and_matches_golden(tmp_path):
    write_synthetic_day(tmp_path / "raw")
    _, data, stem = C.build_day("20261202", tmp_path / "raw", NOW)
    assert stem == f"20261202.{GOLDEN_SYNTH_SHA256_12}"


@pytest.mark.skipif(not ANALYTICS, reason="analytics checkout 不在本機")
def test_synthetic_day_bit_identical_to_analytics_build(tmp_path):
    write_synthetic_day(tmp_path / "raw")
    ref, ref_entry = _analytics_build(tmp_path / "raw", tmp_path, "20261202")
    entry, data, _ = C.build_day("20261202", tmp_path / "raw", datetime(2026, 12, 3, tzinfo=T.TZ))
    assert data == ref
    for k in ("date", "file", "boards", "slots_present", "slots_missing", "event_board_hours"):
        assert entry[k] == ref_entry[k]


REAL_RAW = _A / "data" / "raw" / "transportation" / "freeway_cms_replay"
REAL_OUT = _A / "data" / "processed" / "transportation" / "freeway_cms_replay" / "v1" / "days"


@pytest.mark.skipif(not (REAL_RAW / "20261202" / "CMS_0000.xml.gz").exists() or not list(REAL_OUT.glob("20261202.*.json")),
                    reason="analytics 主 checkout 沒有 12-02 原始檔／參考日檔")
def test_real_day_1202_bit_identical_to_local_reference():
    ref = next(REAL_OUT.glob("20261202.*.json"))
    _, data, stem = C.build_day("20261202", REAL_RAW / "20261202", NOW)
    assert stem == ref.name[:-len(".json")]
    assert data == ref.read_bytes()


# ---------- 來源判斷 ----------
def _c(tmp_path):
    return {"data": tmp_path / "data", "state": tmp_path / "state"}


def _local_day(c, day, man=None, st_done="complete", static=True):
    d = M.ddir(c, day)
    write_synthetic_day(d / "CMS")
    if not static:
        (d / "CMS" / "CMS_0000.xml.gz").unlink()
    m = {"date": day, "files": {}, "missing": [], "unavailable": [], "interval_min": {"CMS": 10, "VD": 10}, "complete": True}
    m.update(man or {})
    T.save_json(d / "manifest.json", m)


def test_check_ready_conditions(tmp_path):
    c = _c(tmp_path)
    _local_day(c, "20261202")
    st = {"done": {"20261202": "complete"}, "archived": {}}
    assert C.check_ready(c, st, "20261202") == M.ddir(c, "20261202") / "CMS"
    for bad_st, why in (({"done": {}}, "尚未完成"), ({"done": {"20261202": "empty"}}, "尚未完成")):
        with pytest.raises(C.NotReady, match=why):
            C.check_ready(c, bad_st, "20261202")
    _local_day(c, "20261201", man={"complete": False})
    with pytest.raises(C.NotReady, match="manifest"):
        C.check_ready(c, {"done": {"20261201": "complete"}}, "20261201")
    _local_day(c, "20261130", man={"unavailable": ["CMS"]})
    with pytest.raises(C.NotReady, match="沒有 CMS"):
        C.check_ready(c, {"done": {"20261130": "complete"}}, "20261130")
    _local_day(c, "20261129", man={"interval_min": {"CMS": 20}})
    with pytest.raises(C.NotReady, match="間隔"):
        C.check_ready(c, {"done": {"20261129": "complete"}}, "20261129")
    _local_day(c, "20261128")
    import shutil
    shutil.rmtree(M.ddir(c, "20261128") / "CMS")       # 已歸檔刪檔：manifest 還在、CMS 目錄不在
    with pytest.raises(C.NotReady, match="不在"):
        C.check_ready(c, {"done": {"20261128": "complete"}}, "20261128")


def test_candidate_days_only_complete_with_local_dir(tmp_path):
    c = _c(tmp_path)
    _local_day(c, "20261201")
    _local_day(c, "20261202")
    st = {"done": {"20261201": "complete", "20261202": "empty", "20261130": "complete"}, "archived": {}}
    assert C.candidate_days(c, st) == ["20261201"]


# ---------- index 合併／發布 ----------
class FakeR2:
    def __init__(self, existing=None, get_error=None):
        self.objs = dict(existing or {})
        self.puts = []   # (key, kwargs)
        self.get_error = get_error

    def head_object(self, Bucket, Key):
        from botocore.exceptions import ClientError
        if Key not in self.objs:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objs[Key])}

    def get_object(self, Bucket, Key):
        from botocore.exceptions import ClientError
        if self.get_error:
            raise ClientError({"Error": {"Code": self.get_error}}, "GetObject")
        if Key not in self.objs:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objs[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objs[Key] = Body
        self.puts.append((Key, kw))


def _entry(date, h, **kw):
    e = {"date": date, "file": f"days/{date.replace('-', '')}.{h}.json", "boards": 10, "slots_present": 144,
         "slots_missing": 0, "event_board_hours": 1.0, "provisional": False}
    e.update(kw)
    return e


def _idx(*entries):
    return json.dumps({"schema": C.SCHEMA_INDEX, "days": list(entries)}).encode()


P = "freeway-cms/v1/"


def test_publish_refuses_to_initialise_without_index_unless_init():
    r2 = FakeR2()
    with pytest.raises(R.IndexUnavailable, match="種子"):
        C.publish(r2, "b", P, [(_entry("2026-12-02", "aaa"), b"{}")], NOW)
    assert r2.puts == []
    s = C.publish(r2, "b", P, [(_entry("2026-12-02", "aaa"), b"{}")], NOW, init=True)
    assert s["uploaded_files"] == 1 and s["index_written"]


def test_publish_unreadable_index_is_not_treated_as_missing():
    r2 = FakeR2(get_error="InternalError")
    with pytest.raises(R.IndexUnavailable):
        C.publish(r2, "b", P, [(_entry("2026-12-02", "aaa"), b"{}")], NOW, init=True)
    assert r2.puts == []


def test_publish_merges_sorted_uploads_day_file_before_index_with_headers():
    old = [_entry("2026-12-02", "old000"), _entry("2026-11-30", "n30")]
    r2 = FakeR2({P + "index.json": _idx(*old)})
    new = _entry("2026-12-01", "n01", slots_missing=3, slots_present=141)
    s = C.publish(r2, "b", P, [(new, b'{"x":1}')], NOW)
    keys = [k for k, _ in r2.puts]
    assert keys == [P + new["file"], P + "index.json"]            # 日檔先、index 最後
    assert r2.puts[0][1]["CacheControl"] == "public, max-age=31536000, immutable"
    assert r2.puts[0][1]["ContentType"] == "application/json"
    assert r2.puts[1][1]["CacheControl"] == "public, max-age=300"
    idx = json.loads(r2.objs[P + "index.json"])
    assert [d["date"] for d in idx["days"]] == ["2026-11-30", "2026-12-01", "2026-12-02"]
    assert idx["schema"] == "pulse-freeway-cms-index-v1" and idx["slots_per_day"] == 144 and idx["type_codes"]["7"] == "路況與施工"
    assert s["uploaded_files"] == 1 and s["days_in_index"] == 3


def test_publish_same_day_same_hash_is_a_noop():
    e = _entry("2026-12-02", "same")
    r2 = FakeR2({P + "index.json": _idx(e), P + e["file"]: b"x"})
    s = C.publish(r2, "b", P, [(e, b"x")], NOW)
    assert r2.puts == [] and s["uploaded_files"] == 0 and not s["index_written"]


def test_publish_same_file_but_entry_changed_updates_index_only():
    old = _entry("2026-12-02", "same", provisional=True)
    new = _entry("2026-12-02", "same", provisional=False)
    r2 = FakeR2({P + "index.json": _idx(old), P + new["file"]: b"x"})
    s = C.publish(r2, "b", P, [(new, b"x")], NOW)
    assert [k for k, _ in r2.puts] == [P + "index.json"] and s["uploaded_files"] == 0
    assert json.loads(r2.objs[P + "index.json"])["days"][0]["provisional"] is False


def test_publish_same_day_different_hash_swaps_file_and_keeps_old_object():
    old, new = _entry("2026-12-02", "old000"), _entry("2026-12-02", "new111", slots_missing=2, slots_present=142)
    r2 = FakeR2({P + "index.json": _idx(old), P + old["file"]: b"old"})
    C.publish(r2, "b", P, [(new, b"new")], NOW)
    assert json.loads(r2.objs[P + "index.json"])["days"] == [new]
    assert r2.objs[P + new["file"]] == b"new" and r2.objs[P + old["file"]] == b"old"   # 不刪舊檔


def test_publish_dry_run_writes_nothing():
    r2 = FakeR2({P + "index.json": _idx(_entry("2026-12-01", "a"))})
    s = C.publish(r2, "b", P, [(_entry("2026-12-02", "b"), b"{}")], NOW, dry_run=True)
    assert r2.puts == [] and s["to_upload"] == ["days/20261202.b.json"] and s["days_in_index"] == 2


# ---------- 記憶體 ----------
def test_memory_guard(tmp_path):
    p = tmp_path / "meminfo"
    p.write_text("MemTotal: 920000 kB\nMemAvailable:  150000 kB\n")
    assert C.available_mb(str(p)) == pytest.approx(146.48, abs=0.01)
    with pytest.raises(C.LowMemory):
        C.check_memory(str(p))
    p.write_text("MemAvailable:  300000 kB\n")
    C.check_memory(str(p))
    C.check_memory(str(tmp_path / "nope"))      # 讀不到＝未知，照跑


# ---------- 入口：子指令、收據、鎖 ----------
def _main(monkeypatch, tmp_path, argv, receipts):
    import freeway_tisv_run as RUN
    monkeypatch.setenv("FREEWAY_ROOT", str(tmp_path / "root"))
    monkeypatch.delenv("S3_BUCKET", raising=False)
    monkeypatch.setattr(T, "report_receipt", lambda name, ok, **k: receipts.append((name, ok)))
    return RUN.main(argv)


def _root_c(tmp_path, monkeypatch):
    monkeypatch.setenv("FREEWAY_ROOT", str(tmp_path / "root"))
    return T.cfg()


def _r2_env(monkeypatch, r2):
    monkeypatch.setattr(T, "r2_client", lambda: r2)
    monkeypatch.setenv("R2_BUCKET", "b")


def test_cms_command_without_r2_prints_skipped_ok(tmp_path, monkeypatch, caplog):
    caplog.set_level("INFO")
    monkeypatch.setattr(T, "r2_client", lambda: None)
    receipts = []
    assert _main(monkeypatch, tmp_path, ["cms"], receipts) == 0
    assert receipts == [("freeway_cms_replay", True)]
    assert any("freeway_cms_replay: ok skipped" in r.message and "沒有 R2" in r.message for r in caplog.records)


def test_cms_command_publishes_day_and_dry_run_does_not(tmp_path, monkeypatch, caplog):
    caplog.set_level("INFO")
    c = _root_c(tmp_path, monkeypatch)
    _local_day(c, "20261202")
    T.save_json(c["state"] / "motc20_state.json", {"done": {"20261202": "complete"}, "archived": {}})
    r2 = FakeR2({P + "index.json": _idx(_entry("2026-12-01", "a"))})
    _r2_env(monkeypatch, r2)
    receipts = []
    assert _main(monkeypatch, tmp_path, ["cms", "--day", "2026-12-02", "--dry-run"], receipts) == 0
    assert r2.puts == [] and receipts == [("freeway_cms_replay", True)]
    assert _main(monkeypatch, tmp_path, ["cms", "--day", "2026-12-02"], receipts) == 0
    assert [k for k, _ in r2.puts][-1] == P + "index.json" and len(r2.puts) == 2
    assert any("freeway_cms_replay: ok built=1 uploaded=1" in r.message for r in caplog.records)


def test_cms_command_refuses_without_remote_index_and_fails_receipt(tmp_path, monkeypatch):
    c = _root_c(tmp_path, monkeypatch)
    _local_day(c, "20261202")
    T.save_json(c["state"] / "motc20_state.json", {"done": {"20261202": "complete"}, "archived": {}})
    r2 = FakeR2()
    _r2_env(monkeypatch, r2)
    receipts = []
    assert _main(monkeypatch, tmp_path, ["cms"], receipts) == 1
    assert receipts == [("freeway_cms_replay", False)] and r2.puts == []


def test_cms_command_low_memory_prints_busy_ok(tmp_path, monkeypatch, caplog):
    caplog.set_level("INFO")
    c = _root_c(tmp_path, monkeypatch)
    _local_day(c, "20261202")
    T.save_json(c["state"] / "motc20_state.json", {"done": {"20261202": "complete"}, "archived": {}})
    _r2_env(monkeypatch, FakeR2({P + "index.json": _idx()}))
    monkeypatch.setattr(C, "available_mb", lambda path="/proc/meminfo": 100.0)
    receipts = []
    assert _main(monkeypatch, tmp_path, ["cms"], receipts) == 0
    assert receipts == [("freeway_cms_replay", True)]
    assert any("freeway_cms_replay: ok busy-skipped" in r.message for r in caplog.records)


def test_cms_command_busy_when_motc20_lock_held(tmp_path, monkeypatch, caplog):
    caplog.set_level("INFO")
    c = _root_c(tmp_path, monkeypatch)
    receipts = []
    with T.JobLock(c["state"], "motc20") as held:
        assert held.ok
        assert _main(monkeypatch, tmp_path, ["cms"], receipts) == 0
    assert receipts == [("freeway_cms_replay", True)]
    assert any("freeway_cms_replay: ok busy-skipped" in r.message for r in caplog.records)


def test_daily_motc20_runs_cms_with_own_receipt_and_cms_failure_keeps_motc20_ok(tmp_path, monkeypatch):
    c = _root_c(tmp_path, monkeypatch)
    _local_day(c, "20261202")
    T.save_json(c["state"] / "motc20_state.json", {"done": {"20261202": "complete"}, "archived": {}})
    monkeypatch.setattr(M, "daily_days", lambda c, st, now: ["20261202"])
    monkeypatch.setattr(M, "run_days", lambda *a, **k: {"complete": 0, "empty": 0, "skipped": 1, "failed": 0})
    _r2_env(monkeypatch, FakeR2())     # 沒有 index → cms 失敗
    receipts = []
    assert _main(monkeypatch, tmp_path, ["motc20"], receipts) == 0
    assert receipts == [("freeway_motc20", True), ("freeway_cms_replay", False)]


def test_daily_motc20_cms_unexpected_error_does_not_break_motc20(tmp_path, monkeypatch):
    c = _root_c(tmp_path, monkeypatch)
    _local_day(c, "20261202")
    T.save_json(c["state"] / "motc20_state.json", {"done": {"20261202": "complete"}, "archived": {}})
    monkeypatch.setattr(M, "daily_days", lambda c, st, now: ["20261202"])
    monkeypatch.setattr(M, "run_days", lambda *a, **k: {"complete": 1, "empty": 0, "skipped": 0, "failed": 0})
    monkeypatch.setattr(C, "build_day", lambda *a, **k: (_ for _ in ()).throw(ValueError("壞檔")))
    _r2_env(monkeypatch, FakeR2({P + "index.json": _idx()}))
    receipts = []
    assert _main(monkeypatch, tmp_path, ["motc20"], receipts) == 0
    assert receipts == [("freeway_motc20", True), ("freeway_cms_replay", False)]


def test_backfill_does_not_run_cms(tmp_path, monkeypatch):
    monkeypatch.setattr(M, "run_days", lambda *a, **k: {"complete": 1, "empty": 0, "skipped": 0, "failed": 0})
    receipts = []
    assert _main(monkeypatch, tmp_path, ["motc20", "--backfill-start", "2026-06-02", "--backfill-end", "2026-06-02"], receipts) == 0
    assert receipts == [("freeway_motc20_backfill", True)]


def test_cfg_has_separate_cms_prefix(monkeypatch):
    assert T.cfg()["cms_r2_prefix"] == "freeway-cms/v1/" != T.cfg()["r2_prefix"]


def test_motc20_command_retries_cms_for_earlier_local_day_not_in_todays_days(tmp_path, monkeypatch):
    """#263 4782392033：先前 R2 失敗而留在本機的 complete 日子，下輪即使不在今天的 days 也要再發布。"""
    c = _root_c(tmp_path, monkeypatch)
    _local_day(c, "20261202")
    T.save_json(c["state"] / "motc20_state.json", {"done": {"20261202": "complete"}, "archived": {}})
    r2 = FakeR2({P + "index.json": _idx(_entry("2026-12-01", "a"))})
    _r2_env(monkeypatch, r2)
    monkeypatch.setattr(M, "daily_days", lambda c_, st, now: ["20261203"])
    monkeypatch.setattr(M, "run_days", lambda *a, **k: {"failed": 0})
    receipts = []
    assert _main(monkeypatch, tmp_path, ["motc20"], receipts) == 0
    assert [k for k, _ in r2.puts][-1] == P + "index.json" and len(r2.puts) == 2
