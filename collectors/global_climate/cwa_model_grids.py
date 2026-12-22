"""氣象署模式格點存檔收集器（WRF 3 km 風溫場＋OCM 海流水溫）→ S3 永久小檔（不寫 Supabase）

為什麼要有它：氣象署公開 S3 `Model/` 只放「最新一輪」，下一輪發布就把同名檔蓋掉，沒有歷史。
map-atelier 的流線動畫（風場×氣溫、海流×水溫）需要連續多天的資料，所以每天把需要的部分裁小、存成永久小檔。
放哪（ADR-0026）：離線動畫用、不需即時查詢 → 只寫 S3（永久正本），不進 Supabase。

來源（公開、免金鑰、不擋雲端 IP → pulse-host）：
  https://cwaopendata.s3.ap-northeast-1.amazonaws.com/Model/
  - M-A0064-{FFF}.grb2  WRF 3 km，FFF=000,006,…,084（每 6 小時一檔，約 180 MB/檔）；Lambert 1158×673
      每輪初始時間見同名 .json 的 dataset.datasetInfo.InitialTime（UTC，YYYYMMDDHHmm）
  - M-B0071-000.nc      OCM 海流模式（NetCDF4，約 127 MB，每天一輪，110–126E／7–36N，0.1°，逐時 97 個時間）

存什麼：
  範圍 115–127E × 19–29N。
  - WRF：重投影成等經緯 0.02°（雙線性，601×501）；變數 u10／v10（m/s）、t2m（°C）、rh2m（%）、
         msl（hPa）。降雨（GRIB 內是「自初始時間起累積」）為了壓在每日 20 MB 內沒存，
         之後要的話加回 WRF_VARS 一行即可（(0,1,8,"surface",0)，6 小時雨量＝同一輪相鄰兩個有效時間相減）。
         風向：GRIB resolutionAndComponentFlags=48 → u/v 相對東／北（地理方向），不需轉正北；
         若某天來源改成格網方向（uvRelativeToGrid=1），程式會依 n·(lon−LoV) 轉回正北（見 rotate_grid_to_north）。
  - OCM：維持原 0.1° 格直接裁切（NaN 保留不填值）；變數 SST／UC／VC／SSH／SAL。
         來源範圍東界只到 126E，所以輸出是 115–126E（111×101）。

存檔策略（只增不刪；bucket 只留最新一輪，所以「頭段」要逐輪接起來）：
  * WRF 一天 4 輪（00／06／12／18Z，相鄰兩輪間隔 6 小時；證據見 docs/CWA_MODEL_GRIDS.md）：
      - 頭段＝每一輪的 +0（FFF=000；下一輪起點之前只有這一個有效時間）→ 接起來就是 6 小時一筆的連續序列。
      - 另外「最新一輪」存到 +84（+6～+84，14 個檔），讓序列最後一段有預報可用。
        全程預報只對 init 小時落在 WRF_FULL_INIT_HOURS 的那一輪存；預設空（站主 2026-12-18 選精簡，只存每輪 +0，每日下載約 0.85 GB、新增約 8.5 MB）；
        舊的完整預報被隔天的頭段取代，但不刪舊檔。
  * OCM 一天一輪（init 00Z）：每輪頭段＝前 24 小時（hour 0–23）逐時；「最新一輪」再存 hour 24–96。
    收集器只看得到 bucket 裡目前這一輪，所以實際上每輪都是最新一輪＝每天存滿 97 個有效時間。
  * 每個（初始時間, 有效時間）一個 NetCDF4 小檔；key 與 metadata 都含初始時間與有效時間（UTC）。
  * 冪等：S3 已有同 key 就跳過，不覆寫。檔案一輪只處理一個；下載是暫存檔，處理完立刻刪。

S3 key（collector 名稱當前綴，沿用 cmems 的 {collector}/{YYYY/MM/DD}/ 規則，日期取初始時間日）：
  cwa_model_grids/wrf3km/{init:%Y/%m/%d}/wrf3km_i{init:%Y%m%d%H}_v{valid:%Y%m%d%H}.nc
  cwa_model_grids/ocm/{init:%Y/%m/%d}/ocm_i{init:%Y%m%d%H}_v{valid:%Y%m%d%H}.nc

排程：每 3 小時一輪（interval 180）。氣象署約在初始時間後 4 小時 50 分開始換檔、約 1 小時換完；
每輪都會比對 .json 的 InitialTime，還沒換好的檔（仍是舊一輪）這輪跳過，下一輪補，所以不必精準對時間。

Standalone dry-run（不上傳、不連 DB，輸出到本機目錄）：
  python3 -m collectors.global_climate.cwa_model_grids --dry-run --out /private/tmp/cwa_model_grids_dry
  選項：--wrf-hours 0,12  只處理指定預報時數；--no-ocm / --no-wrf；--full 當作「全程預報日」。
"""
from __future__ import annotations

import argparse
import math
import os
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable, Optional

import numpy as np
import requests

import config
from collectors.base import BaseCollector, TAIPEI_TZ

UTC = timezone.utc

CWA_S3 = "https://cwaopendata.s3.ap-northeast-1.amazonaws.com"
WRF_DATAID = "M-A0064"
OCM_DATAID = "M-B0071"
S3_PREFIX = "cwa_model_grids"

# 存檔範圍
BBOX = {"lon_min": 115.0, "lon_max": 127.0, "lat_min": 19.0, "lat_max": 29.0}
WRF_RES = 0.02

# WRF 策略參數
WRF_STEP_H = 6                 # 檔案間隔（FFF 000, 006, …）
WRF_MAX_FH = 84
WRF_RUN_INTERVAL_H = 6         # 相鄰兩輪初始時間的間隔（00/06/12/18Z）
WRF_FULL_INIT_HOURS_DEFAULT = ()     # 哪些 init 小時的那一輪要存 +6～+84；預設不存（站主 2026-12-18 選精簡：只存每輪起始場）
# OCM 策略參數
OCM_HEAD_HOURS = 24
OCM_MAX_HOUR = 96

# WRF 要取的變數：輸出名 → (discipline, category, number, typeOfLevel, level, 單位換算, 單位, long_name, 量化位數)
WRF_VARS = {
    "u10":    ((0, 2, 2, "heightAboveGround", 10), lambda a: a,            "m s-1", "10 m U wind (east, earth-relative)", 1),
    "v10":    ((0, 2, 3, "heightAboveGround", 10), lambda a: a,            "m s-1", "10 m V wind (north, earth-relative)", 1),
    "t2m":    ((0, 0, 0, "heightAboveGround", 2),  lambda a: a - 273.15,   "degC",  "2 m temperature", 1),
    "rh2m":   ((0, 1, 1, "heightAboveGround", 2),  lambda a: a,            "%",     "2 m relative humidity", 0),
    "msl":    ((0, 3, 1, "meanSea", 0),            lambda a: a / 100.0,    "hPa",   "pressure reduced to mean sea level", 1),
}

OCM_VARS = {   # 輸出名 → (單位, long_name, 量化小數位)；量化＝bit-grooming 後 zlib，只為壓小，誤差 < 0.5×10^-位數
    "SST": ("degC", "sea surface temperature", 1),
    "UC":  ("m s-1", "eastward sea water velocity", 2),
    "VC":  ("m s-1", "northward sea water velocity", 2),
    "SSH": ("m", "sea surface height", 2),
    "SAL": ("psu", "salinity", 1),
}


class NotYetPublished(Exception):
    """來源檔還是上一輪（氣象署換檔中：.json 會比 .grb2 早幾秒更新）→ 這輪跳過，下一輪補。"""


# --------------------------------------------------------------------------- 純函式：時間與 key

def parse_initial_time(text: str) -> datetime:
    """'202612180000'（UTC）→ aware datetime。"""
    t = str(text).strip()
    if len(t) != 12 or not t.isdigit():
        raise ValueError(f"InitialTime 格式不符 YYYYMMDDHHmm: {text!r}")
    return datetime.strptime(t, "%Y%m%d%H%M").replace(tzinfo=UTC)


def wrf_head_hours(step_h: int = WRF_STEP_H, run_interval_h: int = WRF_RUN_INTERVAL_H) -> list[int]:
    """頭段：+0 到「下一輪起點之前」的有效時間（含 +0）。6 小時一輪、6 小時一檔 → 只有 [0]。"""
    return list(range(0, run_interval_h, step_h))


def wrf_wants_full(init: datetime, full_init_hours: Iterable[int], force_full: bool = False) -> bool:
    return bool(force_full) or init.astimezone(UTC).hour in set(full_init_hours)


def wrf_forecast_hours(init: datetime, full_init_hours: Iterable[int] = WRF_FULL_INIT_HOURS_DEFAULT,
                       force_full: bool = False) -> list[int]:
    """這一輪要存的預報時數：頭段；若是全程預報輪，再加 +6～+84。"""
    head = wrf_head_hours()
    if not wrf_wants_full(init, full_init_hours, force_full):
        return head
    return sorted(set(head) | set(range(0, WRF_MAX_FH + 1, WRF_STEP_H)))


def ocm_hours(is_latest: bool = True) -> list[int]:
    """OCM：每輪頭段 hour 0–23；最新一輪再加 hour 24–96。"""
    head = list(range(0, OCM_HEAD_HOURS))
    if not is_latest:
        return head
    return head + list(range(OCM_HEAD_HOURS, OCM_MAX_HOUR + 1))


def _stamp(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y%m%d%H")


def wrf_key(init: datetime, valid: datetime) -> str:
    return f"{S3_PREFIX}/wrf3km/{init.astimezone(UTC):%Y/%m/%d}/wrf3km_i{_stamp(init)}_v{_stamp(valid)}.nc"


def ocm_key(init: datetime, valid: datetime) -> str:
    return f"{S3_PREFIX}/ocm/{init.astimezone(UTC):%Y/%m/%d}/ocm_i{_stamp(init)}_v{_stamp(valid)}.nc"


def missing_items(items: Iterable[tuple[int, str]], exists: Callable[[str], bool]) -> list[tuple[int, str]]:
    """冪等：回傳 key 尚未存在的 (時數, key)；已存在的跳過。"""
    return [(h, k) for h, k in items if not exists(k)]


# --------------------------------------------------------------------------- 純函式：Lambert 與重採樣

@dataclass(frozen=True)
class LccGrid:
    """球面 Lambert Conformal（兩條標準緯線）。i 向東、j 向北，(0,0) 是第一個格點。"""
    lov: float
    lat1: float
    lat2: float
    lat0: float            # LaD
    lon_first: float
    lat_first: float
    dx: float
    dy: float
    ni: int
    nj: int
    radius: float = 6371229.0

    @property
    def n(self) -> float:
        p1, p2 = math.radians(self.lat1), math.radians(self.lat2)
        if abs(p1 - p2) < 1e-12:
            return math.sin(p1)
        return math.log(math.cos(p1) / math.cos(p2)) / math.log(
            math.tan(math.pi / 4 + p2 / 2) / math.tan(math.pi / 4 + p1 / 2))

    def _xy(self, lon, lat):
        n = self.n
        p1 = math.radians(self.lat1)
        f = math.cos(p1) * math.tan(math.pi / 4 + p1 / 2) ** n / n
        rho = self.radius * f / np.tan(np.pi / 4 + np.radians(lat) / 2) ** n
        rho0 = self.radius * f / math.tan(math.pi / 4 + math.radians(self.lat0) / 2) ** n
        th = n * np.radians(((np.asarray(lon) - self.lov + 180.0) % 360.0) - 180.0)
        return rho * np.sin(th), rho0 - rho * np.cos(th)

    def to_index(self, lon, lat):
        """經緯度 → 格點小數索引 (i, j)。"""
        x, y = self._xy(lon, lat)
        x0, y0 = self._xy(self.lon_first, self.lat_first)
        return (x - x0) / self.dx, (y - y0) / self.dy


def resample_to_latlon(field: np.ndarray, grid: LccGrid, lons: np.ndarray, lats: np.ndarray) -> np.ndarray:
    """field[nj, ni]（LCC 格網，j 向北）→ 等經緯格 [len(lats), len(lons)]，雙線性。目標點若在網格外 → NaN。"""
    from scipy.ndimage import map_coordinates
    lon2, lat2 = np.meshgrid(lons, lats)
    ii, jj = grid.to_index(lon2, lat2)
    out = map_coordinates(np.asarray(field, dtype=np.float64), [jj, ii], order=1, mode="constant", cval=np.nan)
    outside = (ii < 0) | (ii > grid.ni - 1) | (jj < 0) | (jj > grid.nj - 1)
    out[outside] = np.nan
    return out.astype(np.float32)


def rotate_grid_to_north(u: np.ndarray, v: np.ndarray, grid: LccGrid, lons: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """格網方向的風 → 地理東／北。LCC 旋轉角 = n·(lon − LoV)（grid 的 +y 軸相對正北順時針偏 n·(lon−LoV)）。"""
    lon2 = np.broadcast_to(lons[None, :], u.shape)
    ang = np.radians(grid.n * (((lon2 - grid.lov + 180.0) % 360.0) - 180.0))
    c, s = np.cos(ang), np.sin(ang)
    return u * c - v * s, u * s + v * c


def target_axes() -> tuple[np.ndarray, np.ndarray]:
    nx = int(round((BBOX["lon_max"] - BBOX["lon_min"]) / WRF_RES)) + 1
    ny = int(round((BBOX["lat_max"] - BBOX["lat_min"]) / WRF_RES)) + 1
    return (BBOX["lon_min"] + WRF_RES * np.arange(nx)).astype(np.float64), \
           (BBOX["lat_min"] + WRF_RES * np.arange(ny)).astype(np.float64)


# --------------------------------------------------------------------------- NetCDF 輸出

def _write_nc(path: Path, lons: np.ndarray, lats: np.ndarray, fields: dict[str, np.ndarray],
              var_meta: dict[str, tuple[str, str, int]], attrs: dict, valid: datetime) -> None:
    """fields[name] 是 [lat, lon]；以 (time=1, lat, lon) 存，zlib＋bit-grooming 量化。"""
    import netCDF4 as nc
    with nc.Dataset(path, "w", format="NETCDF4") as ds:
        ds.createDimension("time", 1)
        ds.createDimension("lat", len(lats))
        ds.createDimension("lon", len(lons))
        tv = ds.createVariable("time", "i4", ("time",))
        tv.units = "hours since 1970-01-01 00:00:00 UTC"
        tv.standard_name = "time"
        tv[:] = [int(valid.astimezone(UTC).timestamp() // 3600)]
        lv = ds.createVariable("lat", "f4", ("lat",)); lv.units = "degrees_north"; lv[:] = lats
        ov = ds.createVariable("lon", "f4", ("lon",)); ov.units = "degrees_east"; ov[:] = lons
        for name, arr in fields.items():
            units, long_name, digits = var_meta[name]
            v = ds.createVariable(name, "f4", ("time", "lat", "lon"), zlib=True, complevel=5, shuffle=True,
                                  least_significant_digit=digits, fill_value=np.float32(np.nan))
            v.units = units
            v.long_name = long_name
            v[0, :, :] = arr
        for k, val in attrs.items():
            ds.setncattr(k, val)


def _stats(fields: dict[str, np.ndarray]) -> dict[str, dict]:
    out = {}
    for k, a in fields.items():
        fin = np.isfinite(a)
        out[k] = {
            "min": float(np.nanmin(a)) if fin.any() else None,
            "max": float(np.nanmax(a)) if fin.any() else None,
            "nan_frac": round(float(1 - fin.mean()), 4),
        }
    return out


# --------------------------------------------------------------------------- 儲存目的地（S3 或本機目錄）

class LocalSink:
    """dry-run：寫到本機目錄；存在即跳過（同樣冪等）。"""
    def __init__(self, root: Path):
        self.root = Path(root)

    def exists(self, key: str) -> bool:
        return (self.root / key).exists()

    def put(self, local: Path, key: str) -> str:
        dest = self.root / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local, dest)
        return str(dest)


class S3Sink:
    def __init__(self, s3):
        self.s3 = s3

    def exists(self, key: str) -> bool:
        # head() 只有 404 回 None；其他錯誤（403、網路）往上丟 → 該輪失敗而不是誤判「不存在」去覆寫
        return self.s3.head(key) is not None

    def put(self, local: Path, key: str) -> str:
        ok = self.s3.upload_path(local, key, content_type="application/x-netcdf")
        if not ok:
            raise RuntimeError(f"S3 上傳失敗: {key}")
        return f"s3://{self.s3.bucket}/{key}"


# --------------------------------------------------------------------------- 處理器

class CwaModelGridsProcessor:
    def __init__(self, sink, session: Optional[requests.Session] = None, *,
                 full_init_hours: Iterable[int] = WRF_FULL_INIT_HOURS_DEFAULT, force_full: bool = False,
                 wrf_hours: Optional[list[int]] = None, tmp_root: Optional[Path] = None, log=print):
        self.sink = sink
        self.http = session or requests.Session()
        self.http.headers.setdefault("User-Agent", "GIS-DataCollectors/1.0 (cwa-model-grids)")
        self.full_init_hours = tuple(full_init_hours)
        self.force_full = force_full
        self.wrf_hours_override = wrf_hours
        self.tmp_root = tmp_root
        self.log = log

    # ---- HTTP
    # 氣象署會在下一輪發布時蓋掉同名檔：這輪抓不到就永久遺失，所以暫時性錯誤要有界重試。
    HTTP_ATTEMPTS = 3
    HTTP_BACKOFF_S = (3, 8)
    _RETRY_STATUS = frozenset({429, 500, 502, 503, 504})

    def _retryable(self, exc: Exception) -> bool:
        if isinstance(exc, requests.HTTPError):
            code = getattr(exc.response, "status_code", None)
            return code in self._RETRY_STATUS
        return isinstance(exc, (requests.ConnectionError, requests.Timeout,
                                requests.exceptions.ChunkedEncodingError,
                                requests.exceptions.ContentDecodingError))

    def _with_retry(self, what: str, fn):
        for i in range(1, self.HTTP_ATTEMPTS + 1):
            try:
                return fn()
            except Exception as exc:
                if i >= self.HTTP_ATTEMPTS or not self._retryable(exc):
                    raise
                wait = self.HTTP_BACKOFF_S[min(i, len(self.HTTP_BACKOFF_S)) - 1]
                self.log(f"[cwa_model_grids] {what} 第 {i} 次失敗（{type(exc).__name__}: {exc}），{wait}s 後重試")
                time.sleep(wait)

    def _json(self, dataid: str) -> dict:
        def once():
            r = self.http.get(f"{CWA_S3}/Model/{dataid}.json", timeout=config.REQUEST_TIMEOUT)
            r.raise_for_status()
            return r.json()["cwaopendata"]["dataset"]["datasetInfo"]
        return self._with_retry(f"{dataid}.json", once)

    def _download(self, url: str, dest: Path) -> int:
        """串流下載到 dest.part，完整成功才 rename 成 dest；失敗（含中途斷線）會刪掉 .part 並整檔重來。"""
        part = dest.with_name(dest.name + ".part")

        def once() -> int:
            size = 0
            try:
                with self.http.get(url, stream=True, timeout=(config.REQUEST_TIMEOUT, 120)) as r:
                    r.raise_for_status()
                    expected = r.headers.get("Content-Length") if getattr(r, "headers", None) else None
                    with open(part, "wb") as f:
                        for chunk in r.iter_content(1 << 20):
                            f.write(chunk)
                            size += len(chunk)
                if expected and expected.isdigit() and int(expected) != size:
                    raise requests.exceptions.ChunkedEncodingError(f"長度不符：{size} != {expected}")
                os.replace(part, dest)
                return size
            except BaseException:
                part.unlink(missing_ok=True)
                raise
        return self._with_retry(url.rsplit("/", 1)[-1], once)

    # ---- WRF
    def run_wrf(self) -> dict:
        info0 = self._json(f"{WRF_DATAID}-000")
        init = parse_initial_time(info0["InitialTime"])
        hours = self.wrf_hours_override if self.wrf_hours_override is not None else \
            wrf_forecast_hours(init, self.full_init_hours, self.force_full)
        items = []
        for fh in hours:
            valid = init + timedelta(hours=fh)
            items.append((fh, wrf_key(init, valid)))
        todo = missing_items(items, self.sink.exists)
        res = {"init": init.isoformat(), "wanted": len(items), "stored": [], "skipped_existing": len(items) - len(todo),
               "pending_not_published": [], "bytes_down": 0, "bytes_out": 0}
        for fh, key in todo:
            if fh != 0:
                # 檔案還沒換成這一輪（仍是上一輪）→ 這輪跳過，下一輪再補
                if parse_initial_time(self._json(f"{WRF_DATAID}-{fh:03d}")["InitialTime"]) != init:
                    res["pending_not_published"].append(fh)
                    continue
            with tempfile.TemporaryDirectory(prefix="cwa_wrf_", dir=self.tmp_root) as td:
                td = Path(td)
                grb = td / f"{WRF_DATAID}-{fh:03d}.grb2"
                res["bytes_down"] += self._download(f"{CWA_S3}/Model/{WRF_DATAID}-{fh:03d}.grb2", grb)
                out = td / "out.nc"
                try:
                    info = self.convert_wrf(grb, out, expect_init=init, expect_fh=fh)
                except NotYetPublished:
                    grb.unlink(missing_ok=True)
                    res["pending_not_published"].append(fh)
                    continue
                grb.unlink(missing_ok=True)  # 大檔先刪，再上傳小檔
                where = self.sink.put(out, key)
                size = out.stat().st_size
            res["bytes_out"] += size
            res["stored"].append({"fh": fh, "key": key, "where": where, "size": size, **info})
            self.log(f"[cwa_model_grids] WRF +{fh:03d} → {key} ({size/1e6:.2f} MB)")
        return res

    def convert_wrf(self, grb: Path, out: Path, *, expect_init: datetime, expect_fh: int) -> dict:
        import eccodes as ec
        wanted = {spec[0]: name for name, spec in WRF_VARS.items()}
        raw: dict[str, np.ndarray] = {}
        grid = None
        uv_grid_rel = 0
        init_seen = valid_seen = None
        with open(grb, "rb") as f:
            while True:
                h = ec.codes_grib_new_from_file(f)
                if h is None:
                    break
                try:
                    key = (ec.codes_get(h, "discipline"), ec.codes_get(h, "parameterCategory"),
                           ec.codes_get(h, "parameterNumber"), ec.codes_get(h, "typeOfLevel"), ec.codes_get(h, "level"))
                    name = wanted.get(key)
                    if name is None:
                        continue
                    if grid is None:
                        grid = _grid_from_handle(ec, h)
                        uv_grid_rel = int(ec.codes_get(h, "uvRelativeToGrid"))
                        init_seen = _grib_time(ec.codes_get(h, "dataDate"), ec.codes_get(h, "dataTime"))
                        valid_seen = _grib_time(ec.codes_get(h, "validityDate"), ec.codes_get(h, "validityTime"))
                    raw[name] = ec.codes_get_values(h).reshape(grid.nj, grid.ni)
                finally:
                    ec.codes_release(h)
        missing = [n for n in WRF_VARS if n not in raw]
        if missing:
            raise RuntimeError(f"GRIB 缺變數 {missing}（{grb.name}）")
        if init_seen != expect_init:
            raise NotYetPublished(f"GRIB 初始時間 {init_seen} ≠ json {expect_init}")
        valid = expect_init + timedelta(hours=expect_fh)
        if valid_seen != valid:
            raise RuntimeError(f"GRIB 有效時間 {valid_seen} ≠ 預期 {valid}")
        lons, lats = target_axes()
        fields = {}
        for name, (_, conv, _, _, _) in WRF_VARS.items():
            fields[name] = resample_to_latlon(conv(raw[name].astype(np.float64)), grid, lons, lats)
        if uv_grid_rel:
            fields["u10"], fields["v10"] = rotate_grid_to_north(fields["u10"], fields["v10"], grid, lons)
        var_meta = {n: (s[2], s[3], s[4]) for n, s in WRF_VARS.items()}
        attrs = {
            "title": "CWA WRF 3 km forecast, cropped and resampled to a regular lat/lon grid",
            "source": "Central Weather Administration (Taiwan) open data",
            "source_dataid": f"{WRF_DATAID}-{expect_fh:03d}",
            "source_url": f"{CWA_S3}/Model/{WRF_DATAID}-{expect_fh:03d}.grb2",
            "init_time_utc": expect_init.strftime("%Y-%m-%dT%H:%MZ"),
            "valid_time_utc": valid.strftime("%Y-%m-%dT%H:%MZ"),
            "forecast_hour": expect_fh,
            "grid": f"regular lat/lon {WRF_RES} deg, lon {BBOX['lon_min']}-{BBOX['lon_max']}, lat {BBOX['lat_min']}-{BBOX['lat_max']}",
            "resampling": "bilinear from Lambert conformal (LoV=%g, Latin1=%g, Latin2=%g, sphere R=%g m)" % (
                grid.lov, grid.lat1, grid.lat2, grid.radius),
            "wind_convention": "u east, v north (earth-relative); GRIB uvRelativeToGrid=%d%s" % (
                uv_grid_rel, " -> rotated to true north" if uv_grid_rel else " -> no rotation needed"),
            "missing_data": "NaN",
            "collected_at_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%MZ"),
            "collector": "data-collectors cwa_model_grids",
        }
        _write_nc(out, lons, lats, fields, var_meta, attrs, valid)
        return {"valid": valid.isoformat(), "stats": _stats(fields)}

    # ---- OCM
    def run_ocm(self) -> dict:
        info0 = self._json(f"{OCM_DATAID}-000")
        init = parse_initial_time(info0["InitialTime"])
        hours = ocm_hours(is_latest=True)
        items = [(h, ocm_key(init, init + timedelta(hours=h))) for h in hours]
        todo = missing_items(items, self.sink.exists)
        res = {"init": init.isoformat(), "wanted": len(items), "stored": [], "skipped_existing": len(items) - len(todo),
               "bytes_down": 0, "bytes_out": 0}
        if not todo:
            return res
        import netCDF4 as nc
        with tempfile.TemporaryDirectory(prefix="cwa_ocm_", dir=self.tmp_root) as td:
            td = Path(td)
            src = td / f"{OCM_DATAID}-000.nc"
            res["bytes_down"] = self._download(f"{CWA_S3}/Model/{OCM_DATAID}-000.nc", src)
            with nc.Dataset(src) as ds:
                t_units = ds.variables["time"].units  # 'hours since 2026-12-18 00:00:00 UTC'
                base = datetime.strptime(t_units.split("since")[1].strip().replace(" UTC", ""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
                if base != init:
                    raise NotYetPublished(f"OCM time base {base} ≠ json InitialTime {init}")
                times = np.asarray(ds.variables["time"][:]).astype(int)
                lon_all = np.asarray(ds.variables["lon"][:], dtype=np.float64)
                lat_all = np.asarray(ds.variables["lat"][:], dtype=np.float64)
                ix = np.where((lon_all >= BBOX["lon_min"] - 1e-4) & (lon_all <= BBOX["lon_max"] + 1e-4))[0]
                iy = np.where((lat_all >= BBOX["lat_min"] - 1e-4) & (lat_all <= BBOX["lat_max"] + 1e-4))[0]
                lons = np.round(lon_all[ix], 4)
                lats = np.round(lat_all[iy], 4)
                var_meta = {n: m for n, m in OCM_VARS.items()}
                for h, key in todo:
                    k = np.where(times == h)[0]
                    if k.size != 1:
                        raise RuntimeError(f"OCM 缺 hour {h}")
                    fields = {}
                    for name in OCM_VARS:
                        a = ds.variables[name][int(k[0]), iy[0]:iy[-1] + 1, ix[0]:ix[-1] + 1]
                        fields[name] = np.ma.filled(a.astype(np.float32), np.nan)  # 陸地 NaN 保留，不填值
                    valid = init + timedelta(hours=h)
                    attrs = {
                        "title": "CWA OCM ocean model (surface currents, SST, SSH, salinity), cropped",
                        "source": "Central Weather Administration (Taiwan) open data",
                        "source_dataid": f"{OCM_DATAID}-000",
                        "source_url": f"{CWA_S3}/Model/{OCM_DATAID}-000.nc",
                        "init_time_utc": init.strftime("%Y-%m-%dT%H:%MZ"),
                        "valid_time_utc": valid.strftime("%Y-%m-%dT%H:%MZ"),
                        "forecast_hour": h,
                        "grid": f"native 0.1 deg (no resampling), lon {lons[0]:g}-{lons[-1]:g}, lat {lats[0]:g}-{lats[-1]:g}",
                        "current_convention": "UC east, VC north (m/s)",
                        "missing_data": "NaN (land / outside model ocean mask), not filled",
                        "collected_at_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%MZ"),
                        "collector": "data-collectors cwa_model_grids",
                    }
                    out = td / "out.nc"
                    _write_nc(out, lons, lats, fields, var_meta, attrs, valid)
                    where = self.sink.put(out, key)
                    size = out.stat().st_size
                    out.unlink(missing_ok=True)
                    res["bytes_out"] += size
                    res["stored"].append({"hour": h, "key": key, "where": where, "size": size, "stats": _stats(fields)})
            src.unlink(missing_ok=True)
        self.log(f"[cwa_model_grids] OCM {init:%Y-%m-%d %H}Z 新增 {len(res['stored'])} 個有效時間 "
                 f"({res['bytes_out']/1e6:.1f} MB)")
        return res


def _grib_time(date: int, hhmm: int) -> datetime:
    return datetime.strptime(f"{int(date):08d}{int(hhmm):04d}", "%Y%m%d%H%M").replace(tzinfo=UTC)


def _grid_from_handle(ec, h) -> LccGrid:
    if ec.codes_get(h, "gridType") != "lambert":
        raise RuntimeError("非 Lambert 網格，來源格式變了")
    grid = LccGrid(
        lov=ec.codes_get(h, "LoVInDegrees"), lat1=ec.codes_get(h, "Latin1InDegrees"),
        lat2=ec.codes_get(h, "Latin2InDegrees"), lat0=ec.codes_get(h, "LaDInDegrees"),
        lon_first=ec.codes_get(h, "longitudeOfFirstGridPointInDegrees"),
        lat_first=ec.codes_get(h, "latitudeOfFirstGridPointInDegrees"),
        dx=ec.codes_get(h, "DxInMetres"), dy=ec.codes_get(h, "DyInMetres"),
        ni=ec.codes_get(h, "Ni"), nj=ec.codes_get(h, "Nj"))
    if ec.codes_get(h, "scanningMode") != 64:
        raise RuntimeError("scanningMode≠64（i 向東、j 向北），假設不成立")
    # 守門：用 eccodes 自己算的經緯度檢查四角＋中心，網格公式若錯（或來源改投影）會在這裡擋下
    lat = ec.codes_get_array(h, "latitudes").reshape(grid.nj, grid.ni)
    lon = ec.codes_get_array(h, "longitudes").reshape(grid.nj, grid.ni)
    for j, i in ((0, 0), (0, grid.ni - 1), (grid.nj - 1, 0), (grid.nj - 1, grid.ni - 1), (grid.nj // 2, grid.ni // 2)):
        ii, jj = grid.to_index(((lon[j, i] + 180) % 360) - 180 if lon[j, i] > 180 else lon[j, i], lat[j, i])
        if abs(float(ii) - i) > 0.05 or abs(float(jj) - j) > 0.05:
            raise RuntimeError(f"LCC 網格與 eccodes 經緯度不一致 @({j},{i}): ({float(ii):.3f},{float(jj):.3f})")
    return grid


# --------------------------------------------------------------------------- 收集器

def run_once() -> dict:
    """子行程入口：自己建 S3 連線，跑一輪並回傳可 JSON 序列化的摘要。"""
    from storage.s3 import S3Storage
    proc = CwaModelGridsProcessor(S3Sink(S3Storage()), full_init_hours=_full_init_hours_from_env())
    errors = []
    wrf = ocm = None
    try:
        wrf = proc.run_wrf()
    except Exception as e:  # 一支來源壞了不拖累另一支；最後仍 raise 讓心跳記失敗
        errors.append(f"wrf: {e}")
    try:
        ocm = proc.run_ocm()
    except NotYetPublished:
        ocm = {"init": wrf["init"] if wrf else "", "wanted": 0, "stored": [], "bytes_down": 0, "bytes_out": 0,
               "skipped_existing": 0, "not_yet_published": True}
    except Exception as e:
        errors.append(f"ocm: {e}")
    if errors:
        raise RuntimeError("; ".join(errors))
    return {"wrf": _brief(wrf), "ocm": _brief(ocm)}


class CwaModelGridsCollector(BaseCollector):
    name = "cwa_model_grids"
    interval_minutes = config.CWA_MODEL_GRIDS_INTERVAL
    COLLECT_TIMEOUT = 3600       # 全程預報日要下載 15 個 180 MB 檔（+0～+84）
    heartbeat_without_writer = True   # 不寫 DB；下載／解析／上傳失敗一律 raise

    def __init__(self):
        super().__init__()
        from storage.s3 import S3Storage
        S3Storage()       # 沒設 S3_BUCKET 會 raise → registry 載入失敗而不是靜默不存檔

    def collect(self) -> dict:
        # 子行程跑：netCDF4／HDF5 不是 thread-safe，主程序其他執行緒（climate_bake、GFS 等）同時讀寫
        # NetCDF 時會 segfault，整個容器重啟（2026-12-18 15:10 exit 139）。隔離後最壞只失敗這一輪。
        from utils.isolated_task import run_isolated
        res = run_isolated(self.name, "collectors.global_climate.cwa_model_grids:run_once",
                           timeout=self.COLLECT_TIMEOUT - 300)
        wrf, ocm = res["wrf"], res["ocm"]
        init_max = max(wrf["init"], ocm["init"] or wrf["init"])
        return {
            "wrf": wrf, "ocm": ocm,
            "bytes_down": wrf["bytes_down"] + ocm["bytes_down"],
            "bytes_out": wrf["bytes_out"] + ocm["bytes_out"],
            "collected_at": datetime.now(TAIPEI_TZ).isoformat(),
            # 上游凍結但仍回 200 時靠這個抓：模式最新一輪的初始時間
            "_upstream_max_at": init_max,
        }


def _brief(res: dict) -> dict:
    return {k: (v if k != "stored" else len(v)) for k, v in res.items()}


def _full_init_hours_from_env() -> tuple[int, ...]:
    raw = os.getenv("CWA_MODEL_GRIDS_FULL_INIT_HOURS", "")
    if not raw.strip():
        return WRF_FULL_INIT_HOURS_DEFAULT
    if raw.strip().lower() == "none":      # 只存頭段，不存全程預報（每日約 10 MB）
        return ()
    return tuple(int(x) for x in raw.split(",") if x.strip())


# --------------------------------------------------------------------------- dry-run

def _dry_run(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description="cwa_model_grids dry-run（不上傳、不連 DB）")
    ap.add_argument("--dry-run", action="store_true", required=True)
    ap.add_argument("--out", default="/private/tmp/cwa_model_grids_dry")
    ap.add_argument("--wrf-hours", default=None, help="逗號分隔預報時數，預設依策略")
    ap.add_argument("--full", action="store_true", help="當作全程預報日")
    ap.add_argument("--no-wrf", action="store_true")
    ap.add_argument("--no-ocm", action="store_true")
    ns = ap.parse_args(argv)
    out = Path(ns.out)
    out.mkdir(parents=True, exist_ok=True)
    proc = CwaModelGridsProcessor(
        LocalSink(out), force_full=ns.full,
        wrf_hours=[int(x) for x in ns.wrf_hours.split(",")] if ns.wrf_hours else None, tmp_root=out)
    report = {}
    if not ns.no_wrf:
        report["wrf"] = proc.run_wrf()
    if not ns.no_ocm:
        report["ocm"] = proc.run_ocm()
    for src, res in report.items():
        print(f"\n== {src}  init={res['init']}  要存 {res['wanted']}、已存在跳過 {res['skipped_existing']}、"
              f"新輸出 {len(res['stored'])}、下載 {res['bytes_down']/1e6:.0f} MB、輸出 {res['bytes_out']/1e6:.2f} MB")
        if res.get("pending_not_published"):
            print(f"   尚未換成這一輪、跳過: +{res['pending_not_published']}")
        for s in res["stored"][:8] if src == "ocm" else res["stored"]:
            print(f"-- {s['key']}  {s['size']/1e6:.3f} MB")
            for k, st in s["stats"].items():
                mn = "—" if st["min"] is None else f"{st['min']:.3f}"
                mx = "—" if st["max"] is None else f"{st['max']:.3f}"
                print(f"     {k:7s} min={mn:>10s} max={mx:>10s} NaN={st['nan_frac']*100:5.1f}%")
        if src == "ocm" and len(res["stored"]) > 8:
            print(f"   …（其餘 {len(res['stored']) - 8} 個有效時間略）")
    return 0


if __name__ == "__main__":
    if "--dry-run" in sys.argv:
        sys.exit(_dry_run(sys.argv[1:]))
    print("cwa_model_grids collector module. Use --dry-run to test download+crop without upload.")
