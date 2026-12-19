"""cwa_model_grids：key 命名、冪等跳過、時段選擇（純函式，不打網路）。"""
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

from collectors.global_climate import cwa_model_grids as m

UTC = timezone.utc
INIT_00 = datetime(2026, 12, 18, 0, tzinfo=UTC)
INIT_18 = datetime(2026, 12, 17, 18, tzinfo=UTC)


def test_parse_initial_time():
    assert m.parse_initial_time("202612180000") == INIT_00
    assert m.parse_initial_time("202612171800") == INIT_18
    with pytest.raises(ValueError):
        m.parse_initial_time("2026-12-18")


def test_wrf_head_is_only_plus0_for_6h_runs():
    # 一天 4 輪、每 6 小時一檔 → 下一輪起點之前只有 +0
    assert m.wrf_head_hours() == [0]
    # 若哪天改成 12 小時一輪，頭段就是 +0、+6
    assert m.wrf_head_hours(step_h=6, run_interval_h=12) == [0, 6]


def test_wrf_forecast_hours_full_only_for_selected_init_hours():
    assert m.wrf_forecast_hours(INIT_00) == [0]      # 預設精簡：每輪只存頭段
    full = m.wrf_forecast_hours(INIT_00, full_init_hours=(0,))
    assert full == list(range(0, 85, 6)) and len(full) == 15
    assert m.wrf_forecast_hours(INIT_18, full_init_hours=(0,)) == [0]
    assert m.wrf_forecast_hours(INIT_18, force_full=True) == full
    assert m.wrf_forecast_hours(INIT_18, full_init_hours=(18,)) == full
    assert m.wrf_forecast_hours(INIT_00, full_init_hours=()) == [0]
    # 非 UTC 時區的 datetime 也要用 UTC 小時判斷
    tw = INIT_00.astimezone(timezone(timedelta(hours=8)))
    assert m.wrf_forecast_hours(tw, full_init_hours=(0,)) == full


def test_ocm_hours_head_and_latest():
    assert m.ocm_hours(is_latest=False) == list(range(0, 24))
    latest = m.ocm_hours(is_latest=True)
    assert latest == list(range(0, 97)) and len(latest) == 97


def test_keys_contain_init_and_valid_time_utc():
    v = INIT_00 + timedelta(hours=6)
    assert m.wrf_key(INIT_00, v) == "cwa_model_grids/wrf3km/2026/12/18/wrf3km_i2026121800_v2026121806.nc"
    assert m.ocm_key(INIT_00, INIT_00 + timedelta(hours=30)) == \
        "cwa_model_grids/ocm/2026/12/18/ocm_i2026121800_v2026121906.nc"
    # 日期資料夾取初始時間日（UTC）；有效時間跨日不影響資料夾
    assert m.wrf_key(INIT_18, INIT_18 + timedelta(hours=12)) == \
        "cwa_model_grids/wrf3km/2026/12/17/wrf3km_i2026121718_v2026121806.nc"
    # 傳入台北時間也輸出 UTC 戳記
    tw = timezone(timedelta(hours=8))
    assert m.wrf_key(INIT_00.astimezone(tw), v.astimezone(tw)) == m.wrf_key(INIT_00, v)


def test_missing_items_skips_existing_keys():
    items = [(0, "a"), (6, "b"), (12, "c")]
    assert m.missing_items(items, lambda k: k in {"a", "c"}) == [(6, "b")]
    assert m.missing_items(items, lambda k: True) == []
    assert m.missing_items(items, lambda k: False) == items


def test_full_init_hours_env(monkeypatch):
    monkeypatch.delenv("CWA_MODEL_GRIDS_FULL_INIT_HOURS", raising=False)
    assert m._full_init_hours_from_env() == ()
    monkeypatch.setenv("CWA_MODEL_GRIDS_FULL_INIT_HOURS", "0, 12")
    assert m._full_init_hours_from_env() == (0, 12)
    monkeypatch.setenv("CWA_MODEL_GRIDS_FULL_INIT_HOURS", "none")
    assert m._full_init_hours_from_env() == ()


def _grid():
    return m.LccGrid(lov=120.0, lat1=10.0, lat2=40.0, lat0=10.0, lon_first=105.25, lat_first=14.02224,
                     dx=3000.0, dy=3000.0, ni=1158, nj=673)


def test_lcc_first_point_is_origin_and_axes_directions():
    g = _grid()
    i0, j0 = g.to_index(105.25, 14.02224)
    assert abs(float(i0)) < 1e-6 and abs(float(j0)) < 1e-6
    i1, j1 = g.to_index(121.0, 25.0)            # 台灣附近：在第一點的東北方
    assert i1 > 0 and j1 > 0 and i1 < g.ni and j1 < g.nj


def test_resample_recovers_linear_field():
    g = _grid()
    jj, ii = np.mgrid[0:g.nj, 0:g.ni].astype(np.float64)
    field = 2.0 * ii + 3.0 * jj                 # 線性場，雙線性內插應精確還原
    lons = np.array([118.0, 121.0, 123.5]); lats = np.array([21.0, 25.0])
    out = m.resample_to_latlon(field, g, lons, lats)
    li, lj = g.to_index(*np.meshgrid(lons, lats))
    np.testing.assert_allclose(out, 2.0 * li + 3.0 * lj, rtol=0, atol=1e-2)


def test_resample_outside_grid_is_nan_not_zero():
    g = _grid()
    out = m.resample_to_latlon(np.ones((g.nj, g.ni)), g, np.array([100.0, 121.0]), np.array([25.0]))
    assert np.isnan(out[0, 0]) and out[0, 1] == pytest.approx(1.0)


def test_rotate_grid_to_north_zero_at_central_meridian_and_preserves_speed():
    g = _grid()
    lons = np.array([120.0, 125.0])
    u = np.array([[3.0, 3.0]]); v = np.array([[4.0, 4.0]])
    ru, rv = m.rotate_grid_to_north(u, v, g, lons)
    assert (ru[0, 0], rv[0, 0]) == pytest.approx((3.0, 4.0))          # lon=LoV 不旋轉
    assert np.hypot(ru[0, 1], rv[0, 1]) == pytest.approx(5.0)         # 旋轉不改風速
    ang = np.degrees(np.arctan2(rv[0, 1], ru[0, 1])) - np.degrees(np.arctan2(4.0, 3.0))
    assert abs(abs(ang) - g.n * 5.0) < 1e-6                            # 轉角 = n·Δlon


def test_target_axes_cover_bbox_at_0p02():
    lons, lats = m.target_axes()
    assert (len(lons), len(lats)) == (601, 501)
    assert lons[0] == 115.0 and lons[-1] == pytest.approx(127.0)
    assert lats[0] == 19.0 and lats[-1] == pytest.approx(29.0)


class _Sink:
    def __init__(self, have=()):
        self.have = set(have)
        self.put_calls = []

    def exists(self, key):
        return key in self.have

    def put(self, local, key):
        self.put_calls.append(key)
        return key


class _Resp:
    def __init__(self, payload):
        self._p = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self._p


class _Http:
    """只回 .json；任何 .grb2／.nc 下載都算測試失敗（代表沒有跳過該跳過的）。"""
    def __init__(self, inits):
        self.inits = inits          # {fh: 'YYYYMMDDHHmm'}；沒列的用 inits[0]
        self.headers = {}
        self.downloads = []

    def get(self, url, **kw):
        if url.endswith(".json"):
            fh = int(url.rsplit("-", 1)[1].split(".")[0])
            return _Resp({"cwaopendata": {"dataset": {"datasetInfo": {"InitialTime": self.inits.get(fh, self.inits[0])}}}})
        self.downloads.append(url)
        raise AssertionError(f"不該下載: {url}")


def test_run_wrf_is_idempotent_when_all_keys_exist():
    keys = {m.wrf_key(INIT_00, INIT_00 + timedelta(hours=h)) for h in range(0, 85, 6)}
    http = _Http({0: "202612180000"})
    res = m.CwaModelGridsProcessor(_Sink(keys), http, full_init_hours=(0,), log=lambda *_: None).run_wrf()
    assert http.downloads == [] and res["stored"] == [] and res["skipped_existing"] == 15


def test_run_wrf_head_only_for_non_full_init_and_skips_existing_head():
    keys = {m.wrf_key(INIT_18, INIT_18)}
    http = _Http({0: "202612171800"})
    res = m.CwaModelGridsProcessor(_Sink(keys), http, log=lambda *_: None).run_wrf()
    assert res["wanted"] == 1 and res["skipped_existing"] == 1 and http.downloads == []


def test_run_wrf_tail_not_yet_published_is_deferred_not_downloaded():
    # 氣象署換檔中：+0 已是 00Z 新輪、其餘仍是 18Z 舊輪；+0 已存在 → 不下載、尾段全部延後
    head = m.wrf_key(INIT_00, INIT_00)
    http = _Http({0: "202612180000", **{h: "202612171800" for h in range(6, 85, 6)}})
    res = m.CwaModelGridsProcessor(_Sink({head}), http, full_init_hours=(0,), log=lambda *_: None).run_wrf()
    assert http.downloads == [] and res["stored"] == []
    assert res["pending_not_published"] == list(range(6, 85, 6))


def test_run_ocm_is_idempotent_when_all_keys_exist():
    keys = {m.ocm_key(INIT_00, INIT_00 + timedelta(hours=h)) for h in range(97)}
    http = _Http({0: "202612180000"})
    res = m.CwaModelGridsProcessor(_Sink(keys), http, log=lambda *_: None).run_ocm()
    assert http.downloads == [] and res["stored"] == [] and res["skipped_existing"] == 97


def test_local_sink_exists_and_put(tmp_path):
    sink = m.LocalSink(tmp_path)
    src = tmp_path / "x.nc"; src.write_bytes(b"1")
    key = "cwa_model_grids/ocm/2026/12/18/a.nc"
    assert not sink.exists(key)
    sink.put(src, key)
    assert sink.exists(key) and Path(tmp_path / key).read_bytes() == b"1"


def test_collect_runs_in_child_process_not_in_main(monkeypatch):
    """netCDF4／HDF5 非 thread-safe：主程序內跑會讓整個容器 segfault（2026-12-18 exit 139）。"""
    import utils.isolated_task as iso
    from collectors.global_climate import cwa_model_grids as m
    calls = []
    one = {"init": "2026-12-18T00:00:00+00:00", "stored": 1, "bytes_down": 2, "bytes_out": 3}

    def fake(name, target, **kw):
        calls.append((target, kw["timeout"]))
        return {"wrf": one, "ocm": one}

    def boom(*a, **k):
        raise AssertionError("主程序不可直接處理 GRIB／NetCDF")

    monkeypatch.setattr(iso, "run_isolated", fake)
    monkeypatch.setattr(m, "CwaModelGridsProcessor", boom)
    c = object.__new__(m.CwaModelGridsCollector)
    out = c.collect()
    target, timeout = calls[0]
    assert getattr(m, target.split(":")[1]) is m.run_once
    assert timeout < c.COLLECT_TIMEOUT
    assert out["bytes_down"] == 4 and out["_upstream_max_at"] == one["init"]


# ---- 暫時性錯誤重試（Codex #296）
import requests as _rq


class _FlakyResp:
    def __init__(self, chunks, fail_after=None, status=200, headers=None):
        self.chunks, self.fail_after, self.status = chunks, fail_after, status
        self.headers = headers or {}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def raise_for_status(self):
        if self.status >= 400:
            e = _rq.HTTPError(f"{self.status}")
            e.response = self
            raise e

    @property
    def status_code(self):
        return self.status

    def iter_content(self, n):
        for i, c in enumerate(self.chunks):
            if self.fail_after is not None and i == self.fail_after:
                raise _rq.exceptions.ChunkedEncodingError("reset")
            yield c

    def json(self):
        return {"cwaopendata": {"dataset": {"datasetInfo": {"InitialTime": "202612180000"}}}}


class _Seq:
    def __init__(self, items):
        self.items, self.headers, self.calls = list(items), {}, 0

    def get(self, url, **kw):
        self.calls += 1
        it = self.items.pop(0)
        if isinstance(it, Exception):
            raise it
        return it


def _proc(http, monkeypatch):
    monkeypatch.setattr(m.time, "sleep", lambda s: None)
    return m.CwaModelGridsProcessor(_Sink(set()), http, log=lambda *_: None)


def test_json_retries_transient_then_succeeds(monkeypatch):
    http = _Seq([_rq.ConnectionError("reset"), _FlakyResp([], status=503), _FlakyResp([])])
    assert _proc(http, monkeypatch)._json("M-A0064-000")["InitialTime"] == "202612180000"
    assert http.calls == 3


def test_json_does_not_retry_404(monkeypatch):
    http = _Seq([_FlakyResp([], status=404)])
    with pytest.raises(_rq.HTTPError):
        _proc(http, monkeypatch)._json("M-A0064-000")
    assert http.calls == 1


def test_json_gives_up_after_bounded_attempts(monkeypatch):
    http = _Seq([_rq.Timeout("t")] * 5)
    with pytest.raises(_rq.Timeout):
        _proc(http, monkeypatch)._json("M-A0064-000")
    assert http.calls == 3


def test_download_midstream_failure_restarts_and_never_leaves_partial(tmp_path, monkeypatch):
    http = _Seq([_FlakyResp([b"aa", b"bb"], fail_after=1), _FlakyResp([b"AA", b"BB"])])
    dest = tmp_path / "x.grb2"
    n = _proc(http, monkeypatch)._download("https://h/x.grb2", dest)
    assert n == 4 and dest.read_bytes() == b"AABB" and not list(tmp_path.glob("*.part"))


def test_download_final_failure_leaves_no_dest_or_part(tmp_path, monkeypatch):
    http = _Seq([_FlakyResp([b"aa", b"bb"], fail_after=1)] * 3)
    dest = tmp_path / "x.grb2"
    with pytest.raises(_rq.exceptions.ChunkedEncodingError):
        _proc(http, monkeypatch)._download("https://h/x.grb2", dest)
    assert not dest.exists() and not list(tmp_path.glob("*.part"))


def test_download_short_body_detected_by_content_length(tmp_path, monkeypatch):
    http = _Seq([_FlakyResp([b"aa"], headers={"Content-Length": "4"}), _FlakyResp([b"AABB"], headers={"Content-Length": "4"})])
    dest = tmp_path / "x.nc"
    assert _proc(http, monkeypatch)._download("https://h/x.nc", dest) == 4 and dest.read_bytes() == b"AABB"
