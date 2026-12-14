"""tasks/jp_ski_snow：像素取樣、CSV 解析（null／品質旗標）、最近測站、季外輸出、dry run。不連網。"""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from collectors.weather_raster import spool as sp
from tasks import jp_ski_snow as j

JST = timezone(timedelta(hours=9))
NOW = datetime(2026, 12, 4, 7, 0, tzinfo=JST)

HEAD = ",".join([j.H[k] for k in ("id", "pref", "name")] + ["国際地点番号"] + [j.H[k] for k in ("y", "mo", "d", "h", "mi", "cm", "cm_q", "ratio", "norm", "norm_q", "norm_none")] +
                ["極値更新", "10年未満での極値更新", j.H["rec"], j.H["rec_q"], j.H["rec_y"], j.H["rec_m"], j.H["rec_d"], j.H["dec"], j.H["dec_q"], j.H["dec_y"], "月", "日", "統計開始年"])
ROWS = [
    "11016,北海道宗谷地方,稚内（ワッカナイ）,47401,2026,12,04,11,00,9,8,90,10,8,0,,,199,8,1970,02,09,101,8,1956,12,29,1938",
    "11061,北海道宗谷地方,声問（コエトイ）,,2026,12,04,11,00,0,8,0,9,8,9,,,95,8,2013,01,08,89,8,2021,12,24,2006",
    "88317,鹿児島県,鹿児島（カゴシマ）,47827,2026,12,04,11,00,,8,,,8,1,,,29,8,1959,01,17,22,8,2010,12,31,1892",
    "99999,X県,無計器,,2026,12,04,11,00,,,,5,,9,,,,,,,,,,,,,",
]
CSV = HEAD + "\n" + "\n".join(ROWS) + "\n"


def test_pixel_matches_georef_corners():
    g = sp.georef(6, 52, 22, 2048, 1536)
    w, s, e, n = g["bounds_lonlat"]
    eps = 1e-4
    assert j.pixel(w + eps, n - eps) == (0, 0)
    assert j.pixel(e - eps, s + eps) == (1535, 2047)
    assert j.pixel(w - eps, n - eps) is None and j.pixel(e + eps, s + eps) is None
    assert j.pixel(w + eps, n + eps) is None and j.pixel(e - eps, s - eps) is None


def test_pixel_known_point_and_row0_is_north():
    r, c = j.pixel(138.5, 36.6)  # 長野：整點驗算 x=(lng+180)/360*16384
    assert c == int((138.5 + 180) / 360 * 16384) - 52 * 256
    r2, _ = j.pixel(138.5, 43.0)
    assert r2 < r  # 北邊 row 較小
    assert j.pixel(139.0, 90.0) is None


def test_sample_level_255_and_outside_are_null():
    g = np.zeros((1536, 2048), np.uint8)
    r, c = j.pixel(138.5, 36.6)
    g[r, c] = 5
    assert j.sample_level(g, 138.5, 36.6) == 5
    g[r, c] = 255
    assert j.sample_level(g, 138.5, 36.6) is None
    assert j.sample_level(g, 0.0, 0.0) is None
    r0, c0 = j.pixel(140.0, 38.0)
    assert j.sample_level(g, 140.0, 38.0) == 0  # 0 是合法值，不是 null


@pytest.mark.parametrize("cm,lv", [(0, 0), (0.4, 1), (4, 1), (5, 2), (19, 2), (20, 3), (50, 4), (100, 5), (150, 6), (199, 6), (200, 7), (350, 7)])
def test_cm_to_level(cm, lv):
    assert j.cm_to_level(cm) == lv


def test_grid_from_png_alpha_zero_is_level0():
    from collectors.weather_raster import publish as pub
    lv = np.zeros((1536, 2048), np.uint8)
    lv[10, 10], lv[11, 11] = 3, 255
    L, A = pub.level_la(lv)
    g = j.grid_from_png(pub.png_la(L, A))
    assert g[10, 10] == 3 and g[11, 11] == 255 and g[0, 0] == 0


def test_parse_csv_nulls_flags_and_time():
    st, obs = j.parse_station_csv(CSV)
    assert obs == datetime(2026, 12, 4, 11, 0, tzinfo=JST)
    a = st["11016"]
    assert (a["cm"], a["cm_q"], a["ratio_pct"], a["norm_cm"], a["norm_q"], a["norm_none"]) == (9, 8, 90, 10, 8, 0)
    assert (a["rec1_cm"], a["rec1_year"], a["dec1_cm"]) == (199, 1970, 101)
    z = st["11061"]
    assert z["cm"] == 0 and z["norm_none"] == 9          # 0 cm 是真值；現象なし情報原樣
    k = st["88317"]
    assert k["cm"] is None and k["ratio_pct"] is None and k["norm_cm"] is None and k["cm_q"] == 8 and k["norm_none"] == 1
    n = st["99999"]
    assert n["cm"] is None and n["cm_q"] is None and n["norm_q"] is None


def test_parse_csv_header_mismatch_raises():
    with pytest.raises(ValueError):
        j.parse_station_csv("a,b\n1,2\n")


def test_merge_station_coords_degmin_and_missing():
    st, _ = j.parse_station_csv(CSV)
    am = {"11016": {"lat": [45, 24.9], "lon": [141, 40.7], "alt": 3}, "11061": {"lat": [45, 24.0], "lon": [141, 48.0], "alt": 15}}
    out, nocoord = j.merge_station_coords(st, am)
    assert out["11016"]["lat"] == pytest.approx(45.415, abs=1e-4) and out["11016"]["alt_m"] == 3
    assert set(nocoord) == {"88317", "99999"}


def _stations():
    return {
        "A": {"lat": 36.0, "lng": 138.0, "alt_m": 500, "cm": 10},
        "B": {"lat": 36.05, "lng": 138.0, "alt_m": 600, "cm": 0},          # 較遠但 0 cm 是真值
        "N": {"lat": 36.001, "lng": 138.0, "alt_m": 400, "cm": None},     # 最近但沒積雪值 → 不當最近站
        "F": {"lat": 37.0, "lng": 138.0, "alt_m": 100, "cm": 3},          # 遠
    }


def test_nearest_station_skips_null_cm_and_enforces_30km():
    s = _stations()
    sid, d = j.nearest_station(36.002, 138.0, s)
    assert sid == "A" and d < 1
    assert j.nearest_station(36.3, 138.0, {"F": s["F"], "A": s["A"]}) is None   # 皆 > 30 km
    sid, _ = j.nearest_station(36.04, 138.0, {"A": s["A"], "B": s["B"]})
    assert sid == "B"
    assert j.nearest_station(36.0, 138.0, {"N": s["N"]}) is None


DOC = {"source_sha256": "abc", "resorts": [
    {"osm_id": "way/1", "name": "甲", "lat": 36.0, "lng": 138.0, "min_elev_m": 520.0, "max_elev_m": 900.0},
    {"osm_id": "way/2", "name": "乙", "lat": 36.0, "lng": 138.0, "min_elev_m": None, "max_elev_m": None},
    {"osm_id": "way/3", "name": "丙", "lat": 10.0, "lng": 138.0, "min_elev_m": 10.0, "max_elev_m": 20.0},
]}


def test_build_output_ok_and_dz_and_nulls():
    g = np.zeros((1536, 2048), np.uint8)
    r, c = j.pixel(138.0, 36.0)
    g[r, c] = 3
    out = j.build_output(DOC, NOW, in_season=True, grid=g, grid_time=NOW - timedelta(hours=1),
                         stations=_stations(), obs_time=NOW)
    assert out["status"] == "ok" and out["schema"] == "jp_ski_snow_v1" and out["resort_list_sha256"] == "abc"
    assert out["grid_valid_time_jst"].endswith("+09:00") and out["station_obs_time_jst"].startswith("2026-12-04T07:00")
    r1, r2, r3 = (out["resorts"][k] for k in ("way/1", "way/2", "way/3"))
    assert r1 == {"lv": 3, "st": "A", "d_km": 0.0, "dz_m": 20}
    assert r2["dz_m"] is None and r2["st"] == "A"
    assert r3["lv"] is None and r3["st"] is None and r3["d_km"] is None and r3["dz_m"] is None   # 畫布外／無測站
    assert list(out["stations"]) == ["A"]            # 只列被引用者


def test_build_output_partial_when_grid_missing():
    out = j.build_output(DOC, NOW, in_season=True, grid=None, stations=_stations(), obs_time=NOW)
    assert out["status"] == "partial" and out["grid_valid_time_jst"] is None
    assert all(r["lv"] is None for r in out["resorts"].values())


def test_off_season_output():
    out = j.build_output(DOC, datetime(2026, 7, 15, 7, 0, tzinfo=JST), in_season=False)
    assert out["status"] == "off_season" and out["resorts"] == {} and out["stations"] == {}
    assert out["schema"] == "jp_ski_snow_v1" and out["resort_list_sha256"] == "abc" and out["level_labels"]["7"] == "≥200 cm"


def test_in_season_follows_config():
    assert j.in_season_jst(datetime(2026, 12, 4, tzinfo=JST)) is True
    assert j.in_season_jst(datetime(2026, 7, 15, tzinfo=JST)) is False
    assert j.in_season_jst(datetime(2026, 9, 30, 23, 0, tzinfo=JST)) is False
    assert j.in_season_jst(datetime(2026, 10, 1, 0, 0, tzinfo=JST)) is True


def test_flag_default_off(monkeypatch):
    monkeypatch.setattr(j.config, "JP_SKI_SNOW", "off")
    assert j.enabled() is False and j.run_scheduled() is None
    monkeypatch.setattr(j.config, "JP_SKI_SNOW", "on")
    assert j.enabled() is True


class FakeS3:
    def __init__(self, files):
        self.files, self.asked = files, []

    def get_file(self, key):
        self.asked.append(key)
        return self.files.get(key)


def _t2(tmp_path, vt, level):
    g = np.zeros((1536, 2048), np.uint8)
    g[5, 5] = level
    gp = tmp_path / f"{vt}.npz"
    sp.save_grid(gp, g)
    out = tmp_path / "h.npz"
    sp.write_hour_npz(out, [(vt, gp)], (1536, 2048), {"x": 1})
    return out.read_bytes()


def test_load_grid_t2_falls_back_to_earlier_hour(tmp_path):
    # 目標 07 JST、07／06 不存在，05 JST（＝前日 20:00 UTC 的 vt）有檔 → 退 2 小時，回實際 valid time
    data = _t2(tmp_path, "20261203200000", 4)
    s3 = FakeS3({"weather-grid/jma/snow_depth/20261204/05.npz": data})
    g, t, back = j.load_grid_t2(s3, NOW)
    assert back == 2 and g[5, 5] == 4 and t == datetime(2026, 12, 3, 20, 0, tzinfo=timezone.utc)
    assert s3.asked[:3] == [f"weather-grid/jma/snow_depth/20261204/{h}.npz" for h in ("07", "06", "05")]


def test_load_grid_t2_gives_up_after_3_hours():
    s3 = FakeS3({})
    assert j.load_grid_t2(s3, NOW) == (None, None, 0)
    assert len(s3.asked) == 4


def test_run_dry_writes_local_file_only(tmp_path, monkeypatch):
    st, obs = j.parse_station_csv(CSV)
    monkeypatch.setattr(j, "fetch_stations", lambda: (j.merge_station_coords(
        st, {"11016": {"lat": [45, 24.9], "lon": [141, 40.7], "alt": 3}})[0], obs, []))
    g = np.zeros((1536, 2048), np.uint8)
    out = tmp_path / "o.json"
    summ = j.run(NOW, dry_out=out, grid=g, grid_time=NOW)
    doc = json.loads(out.read_text())
    assert summ["resorts"] == 504 and doc["status"] == "ok" and len(doc["resorts"]) == 504
    assert summ["levels"] + sum(1 for r in doc["resorts"].values() if r["lv"] is None) == 504


def test_resort_list_file_is_consistent():
    doc = j.load_resorts()
    assert doc["count"] == len(doc["resorts"]) == 504 and len(doc["source_sha256"]) == 64 and doc["built"]
    assert len({r["osm_id"] for r in doc["resorts"]}) == 504
    assert all(set(r) == {"osm_id", "name", "lat", "lng", "min_elev_m", "max_elev_m"} for r in doc["resorts"])


def test_export_script_roundtrip(tmp_path):
    import importlib.util
    spec = importlib.util.spec_from_file_location("exp", Path(j.ROOT) / "scripts" / "export_jp_ski_resorts.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    src = tmp_path / "p.geojson"
    src.write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"geometry": {"type": "Point", "coordinates": [138.0, 36.0]},
         "properties": {"osm_id": "way/9", "name": "x", "min_elev_m": 100.04, "max_elev_m": None}}]}))
    out = m.export(src, built="2026-12-04")
    assert out["count"] == 1 and out["resorts"][0]["min_elev_m"] == 100.0 and out["resorts"][0]["max_elev_m"] is None
    assert len(out["source_sha256"]) == 64


class _FakeR2:
    def __init__(self, files=None):
        self.files, self.puts = dict(files or {}), []

    def get_json(self, key):
        return self.files.get(key)

    def put_json(self, key, payload, cache):
        self.files[key] = payload
        self.puts.append(key)


class _FakeS3Out:
    bucket = "b"

    def __init__(self, existing=()):
        self.objs = {k: b"orig" for k in existing}
        self.s3 = self

    def head(self, key):
        return {} if key in self.objs else None

    def put_object(self, Bucket, Key, Body, **kw):
        self.objs[Key] = Body


def test_run_station_failure_still_publishes_grid_only(monkeypatch):
    def boom():
        raise RuntimeError("timeout")
    monkeypatch.setattr(j, "fetch_stations", boom)
    r2, s3 = _FakeR2(), _FakeS3Out()
    summ = j.run(NOW, s3=s3, r2=r2, grid=np.zeros((1536, 2048), np.uint8), grid_time=NOW)
    assert summ["status"] == "partial" and "RuntimeError" in summ["station_error"]
    assert j.KEY_LATEST in r2.files


def test_run_both_inputs_missing_aborts(monkeypatch):
    def boom():
        raise RuntimeError("timeout")
    monkeypatch.setattr(j, "fetch_stations", boom)
    with pytest.raises(RuntimeError):
        j.run(NOW, s3=FakeS3({}), r2=_FakeR2())


def test_run_same_day_rerun_keeps_s3_daily_immutable(monkeypatch):
    monkeypatch.setattr(j, "fetch_stations", lambda: ({}, None, []))
    ymd = f"{NOW.astimezone(j.JST):%Y%m%d}"
    dkey = j.KEY_DAILY.format(ymd=ymd)
    # S3 已有當日檔 → 不覆寫
    s3 = _FakeS3Out(existing=[dkey])
    j.run(NOW, s3=s3, r2=_FakeR2({dkey: {"generated_at": "orig"}}), grid=np.zeros((1536, 2048), np.uint8), grid_time=NOW)
    assert s3.objs[dkey] == b"orig"
    # S3 缺當日檔、R2 有 → 補的是 R2 原始內容，不是最新觀測
    s3 = _FakeS3Out()
    j.run(NOW, s3=s3, r2=_FakeR2({dkey: {"generated_at": "orig"}}), grid=np.zeros((1536, 2048), np.uint8), grid_time=NOW)
    assert b'"orig"' in s3.objs[dkey]
