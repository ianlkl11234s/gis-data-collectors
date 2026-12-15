"""日本雪場「現在雪況」每日小 JSON（jp_ski_snow_v1）。

重用 jma_raster 已解碼的 snow_depth 網格（S3 T2 `weather-grid/jma/snow_depth/{YYYYMMDD}/{HH}.npz`，JST 日與小時），
不重抓圖磚、不開新表；每天另抓一次氣象廳「現在の積雪」CSV（snc00_rct.csv，cp932）。

輸出（R2 與 S3 同 key）：
  ski-snow/jp/v1/latest.json            短快取
  ski-snow/jp/v1/daily/YYYYMMDD.json    immutable（已存在不覆寫）

內容：頂層 schema／status／generated_at／grid_valid_time_jst／station_obs_time_jst／resort_list_sha256／level_labels；
  resorts[osm_id] = {lv（網格級距 0–7；255、畫布外、取不到＝null）, st（最近測站，30 km 內，否則 null）, d_km, dz_m}；
  stations（只列被引用者）= {name, pref, lat, lng, alt_m, cm, cm_q, norm_cm, norm_q, norm_none, ratio_pct, rec1_cm, rec1_year, ...}。
缺測一律 null，不當 0；品質旗標、日平年値の現象なし情報原樣保留。
最近測站只在「有現在積雪值」的測站中找（沒有積雪計的站不當 0，也不當最近站）。
季外（JAPAN_JMA_RASTER_SEASON 的 snow_depth 月份之外）寫 status="off_season"，檔案不消失。
開關 JP_SKI_SNOW 預設 off；dry run：`python3 -m tasks.jp_ski_snow --out FILE [--grid-png-url URL]`（只寫本機檔，不碰 R2／S3 寫入）。
"""
from __future__ import annotations

from utils.redact import redact_secrets
import argparse
import csv
import hashlib
import io
import json
import math
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import numpy as np

import config

SCHEMA = "jp_ski_snow_v1"
JST = timezone(timedelta(hours=9))
ROOT = Path(__file__).resolve().parent.parent
RESORTS_PATH = ROOT / "config" / "jp_ski_resorts.json"
CSV_URL = "https://www.data.jma.go.jp/stats/data/mdrr/snc_rct/alltable/snc00_rct.csv"
AMEDAS_URL = "https://www.jma.go.jp/bosai/amedas/const/amedastable.json"
KEY_LATEST = "ski-snow/jp/v1/latest.json"
KEY_DAILY = "ski-snow/jp/v1/daily/{ymd}.json"
LATEST_CACHE = "public, max-age=300"
DAILY_CACHE = "public, max-age=31536000, immutable"
MAX_STATION_KM = 30.0
GRID_FALLBACK_HOURS = 3
LEVEL_LABELS = {"0": "無", "1": "<5 cm", "2": "5–20 cm", "3": "20–50 cm", "4": "50–100 cm",
                "5": "100–150 cm", "6": "150–200 cm", "7": "≥200 cm"}

# z6 畫布（與 jma_raster.CANVAS_Z6、publish.py 一致）：x52–59、y22–27，2048×1536，EPSG:3857，row 0＝北
Z, X0, Y0, NX, NY = 6, 52, 22, 8, 6
W_PX, H_PX = NX * 256, NY * 256

# CSV 欄名（逐字，含全形括號）
H = {
    "id": "観測所番号", "pref": "都道府県", "name": "地点",
    "y": "現在時刻(年)", "mo": "現在時刻(月)", "d": "現在時刻(日)", "h": "現在時刻(時)", "mi": "現在時刻(分)",
    "cm": "現在の積雪の深さ(cm)", "cm_q": "現在の積雪の深さの品質情報", "ratio": "現在の積雪の深さの平年比（%）",
    "norm": "日平年値", "norm_q": "日平年値の品質情報", "norm_none": "日平年値の現象なし情報",
    "rec": "昨冬までの観測史上1位の値（cm）", "rec_q": "昨冬までの観測史上1位の値の品質情報",
    "rec_y": "昨冬までの観測史上1位の値観測時の年", "rec_m": "昨冬までの観測史上1位の値観測時の月",
    "rec_d": "昨冬までの観測史上1位の値観測時の日",
    "dec": "昨冬までの12月の1位の値（cm）", "dec_q": "昨冬までの12月の1位の値の品質情報",
    "dec_y": "昨冬までの12月の1位の値観測時の年",
}


# ───────────────────────── 純函式 ─────────────────────────

def pixel(lng: float, lat: float) -> Optional[tuple[int, int]]:
    """經緯度 → z6 畫布 (row, col)；畫布外（含極端緯度）回 None。與 publish.py 的 3857 畫布同一數學。"""
    if not (-85.0511 < lat < 85.0511):
        return None
    n = 2 ** Z * 256
    px = (lng + 180.0) / 360.0 * n
    py = (1.0 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2.0 * n
    col, row = math.floor(px - X0 * 256), math.floor(py - Y0 * 256)
    if 0 <= row < H_PX and 0 <= col < W_PX:
        return row, col
    return None


def sample_level(grid: np.ndarray, lng: float, lat: float) -> Optional[int]:
    """取該點的積雪深級距 0–7；255（缺測）、畫布外回 None。"""
    rc = pixel(lng, lat)
    if rc is None:
        return None
    v = int(grid[rc])
    return None if v == 255 else v


def cm_to_level(cm: float) -> int:
    """測站 cm → 級距（驗證用）：0→0；<5→1；5–20→2；20–50→3；50–100→4；100–150→5；150–200→6；≥200→7。"""
    if cm <= 0:
        return 0
    for lv, hi in enumerate((5, 20, 50, 100, 150, 200), start=1):
        if cm < hi:
            return lv
    return 7


def _val(s):
    """空白／缺 → None；整數字串 → int；其他 → 原字串（品質旗標等原樣保留，不當 0）。"""
    if s is None:
        return None
    s = s.strip()
    if s == "" or s in ("-", "--", "///", "×"):
        return None
    try:
        return int(s)
    except ValueError:
        try:
            return float(s)
        except ValueError:
            return s


def parse_station_csv(text: str) -> tuple[dict, Optional[datetime]]:
    """snc00_rct.csv（已解碼文字）→ ({觀測所番号字串: 紀錄}, 觀測時間 JST)。欄名逐字；缺值 None。"""
    rd = csv.DictReader(io.StringIO(text))
    missing = [v for v in (H["id"], H["cm"], H["cm_q"], H["norm"], H["norm_none"]) if v not in (rd.fieldnames or [])]
    if missing:
        raise ValueError(f"snc00_rct.csv 欄名不符，缺 {missing}")
    out: dict[str, dict] = {}
    obs: Optional[datetime] = None
    for row in rd:
        sid = (row.get(H["id"]) or "").strip()
        if not sid:
            continue
        g = lambda k: _val(row.get(H[k]))  # noqa: E731
        rec = {
            "name": (row.get(H["name"]) or "").strip() or None, "pref": (row.get(H["pref"]) or "").strip() or None,
            "cm": g("cm"), "cm_q": g("cm_q"), "ratio_pct": g("ratio"),
            "norm_cm": g("norm"), "norm_q": g("norm_q"), "norm_none": g("norm_none"),
            "rec1_cm": g("rec"), "rec1_q": g("rec_q"), "rec1_year": g("rec_y"), "rec1_month": g("rec_m"), "rec1_day": g("rec_d"),
            "dec1_cm": g("dec"), "dec1_q": g("dec_q"), "dec1_year": g("dec_y"),
        }
        out[sid] = rec
        if obs is None:
            try:
                obs = datetime(int(row[H["y"]]), int(row[H["mo"]]), int(row[H["d"]]), int(row[H["h"]]),
                               int(row[H["mi"]] or 0), tzinfo=JST)
            except (ValueError, KeyError, TypeError):
                pass
    return out, obs


def merge_station_coords(stations: dict, amedas: dict) -> tuple[dict, list[str]]:
    """加上 lat/lng/alt_m（amedastable：lat/lon＝[度, 分]，key＝観測所番号）。找不到座標者回報在第二個回傳值（不納入）。"""
    out, nocoord = {}, []
    for sid, rec in stations.items():
        a = amedas.get(sid)
        try:
            lat = a["lat"][0] + a["lat"][1] / 60.0
            lng = a["lon"][0] + a["lon"][1] / 60.0
        except (TypeError, KeyError, IndexError):
            nocoord.append(sid)
            continue
        out[sid] = {**rec, "lat": round(lat, 5), "lng": round(lng, 5), "alt_m": a.get("alt")}
    return out, nocoord


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lng2 - lng1) / 2) ** 2
    return 2 * 6371.0088 * math.asin(math.sqrt(a))


def nearest_station(lat: float, lng: float, stations: dict, max_km: float = MAX_STATION_KM
                    ) -> Optional[tuple[str, float]]:
    """只在「有現在積雪值（cm 非 null）」的測站中找最近者；超過 max_km 回 None。"""
    best: Optional[tuple[str, float]] = None
    for sid, s in stations.items():
        if s.get("cm") is None or s.get("lat") is None:
            continue
        d = haversine_km(lat, lng, s["lat"], s["lng"])
        if d <= max_km and (best is None or d < best[1]):
            best = (sid, d)
    return best


def in_season_jst(now: datetime) -> bool:
    from collectors.global_climate import jma_raster as jr
    prod = jr.configure_products(config.JAPAN_JMA_RASTER_CADENCE, config.JAPAN_JMA_RASTER_SEASON)["snow_depth"]
    return jr.in_season(prod, now)


def _iso(t: Optional[datetime]) -> Optional[str]:
    return None if t is None else t.astimezone(JST).isoformat(timespec="seconds")


def build_output(resorts_doc: dict, now: datetime, *, in_season: bool, grid: Optional[np.ndarray] = None,
                 grid_time: Optional[datetime] = None, stations: Optional[dict] = None,
                 obs_time: Optional[datetime] = None) -> dict:
    """組輸出 dict。季外 → off_season（resorts／stations 空）；網格或測站缺一 → partial（該部分 null）。"""
    head = {"schema": SCHEMA, "generated_at": _iso(now), "grid_valid_time_jst": None, "station_obs_time_jst": None,
            "resort_list_sha256": resorts_doc.get("source_sha256"), "level_labels": LEVEL_LABELS}
    if not in_season:
        return {**head, "status": "off_season", "resorts": {}, "stations": {}}
    stations = stations or {}
    res: dict[str, dict] = {}
    used: set[str] = set()
    for r in resorts_doc["resorts"]:
        lv = sample_level(grid, r["lng"], r["lat"]) if grid is not None else None
        st, d_km, dz = None, None, None
        ns = nearest_station(r["lat"], r["lng"], stations)
        if ns:
            st, d_km = ns[0], round(ns[1], 1)
            alt, lo = stations[st].get("alt_m"), r.get("min_elev_m")
            dz = None if alt is None or lo is None else int(round(lo - alt))
            used.add(st)
        res[r["osm_id"]] = {"lv": lv, "st": st, "d_km": d_km, "dz_m": dz}
    cited = {sid: stations[sid] for sid in sorted(used)}
    status = "ok" if (grid is not None and stations) else "partial"
    return {**head, "status": status, "grid_valid_time_jst": _iso(grid_time) if grid is not None else None,
            "station_obs_time_jst": _iso(obs_time), "resorts": res, "stations": cited}


# ───────────────────────── 輸入（I/O）─────────────────────────

def load_resorts(path: Path = RESORTS_PATH) -> dict:
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    if doc.get("schema") != "jp_ski_resorts_v1" or not doc.get("resorts"):
        raise ValueError(f"{path} 格式不符")
    return doc


def _get(url: str, tries: int = 3, timeout: int = 30) -> bytes:
    import requests
    last: Exception = RuntimeError(url)
    for i in range(tries):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            return r.content
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 ** i)
    raise RuntimeError(f"GET 失敗 {url}: {type(last).__name__}") from last


def fetch_stations() -> tuple[dict, Optional[datetime], list[str]]:
    text = _get(CSV_URL).decode("cp932")
    st, obs = parse_station_csv(text)
    merged, nocoord = merge_station_coords(st, json.loads(_get(AMEDAS_URL)))
    return merged, obs, nocoord


def load_grid_t2(s3, now: datetime, fallback_hours: int = GRID_FALLBACK_HOURS
                 ) -> tuple[Optional[np.ndarray], Optional[datetime], int]:
    """從 S3 T2 讀 snow_depth 網格：目標＝now 所在的 JST 整點，找不到往前最多 fallback_hours 小時。

    回 (網格, 實際 valid time, 往前退了幾小時)；都沒有回 (None, None, 0)。小時檔內取最後一個有效幀。
    """
    import tempfile
    from collectors.weather_raster import spool as sp
    from collectors.global_climate.jma_raster import parse_vt
    base = now.astimezone(JST).replace(minute=0, second=0, microsecond=0)
    for back in range(fallback_hours + 1):
        t = base - timedelta(hours=back)
        key = f"weather-grid/jma/snow_depth/{t:%Y%m%d}/{t:%H}.npz"
        try:
            data = s3.get_file(key)
        except Exception as e:  # noqa: BLE001
            print(f"[jp_ski_snow] 讀 {key} 失敗：{type(e).__name__}")
            continue
        if not data:
            continue
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "h.npz"
            p.write_bytes(data)
            frames = [(vt, g) for vt, g in sp.load_hour_npz(p) if g is not None]
        if frames:
            vt, g = frames[-1]
            return g, parse_vt(vt), back
    return None, None, 0


def grid_from_png(data: bytes) -> np.ndarray:
    """R2 發布幀（level_la_v1，LA PNG）→ 級距網格：A＝0 → 0；否則 L（(255,255)＝缺測 255）。"""
    from PIL import Image
    im = Image.open(io.BytesIO(data))
    if im.mode != "LA":
        raise ValueError(f"PNG mode {im.mode} ≠ LA")
    a = np.asarray(im)
    g = np.where(a[..., 1] == 0, 0, a[..., 0]).astype(np.uint8)
    if g.shape != (H_PX, W_PX):
        raise ValueError(f"PNG shape {g.shape} ≠ {(H_PX, W_PX)}")
    return g


# ───────────────────────── 任務 ─────────────────────────

def _dump(out: dict) -> bytes:
    return json.dumps(out, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def enabled() -> bool:
    return str(getattr(config, "JP_SKI_SNOW", "off")).strip().lower() in ("on", "true", "1", "yes")


def run(now: Optional[datetime] = None, *, s3=None, r2=None, dry_out: Optional[Path] = None,
        grid: Optional[np.ndarray] = None, grid_time: Optional[datetime] = None) -> dict:
    """產出並（非 dry-run）寫 R2＋S3。dry_out 給路徑 → 只寫本機檔。回摘要 dict（日誌／收據用）。"""
    now = (now or datetime.now(timezone.utc)).astimezone(JST)
    doc = load_resorts()
    season = in_season_jst(now)
    stations, obs, nocoord, back = {}, None, [], 0
    station_error = None
    if season:
        try:
            stations, obs, nocoord = fetch_stations()
        except Exception as e:  # noqa: BLE001 測站來源失敗不擋網格：保留失敗資訊，網格也沒有才中止
            station_error = f"{type(e).__name__}: {redact_secrets(e)[:120]}"
            stations, obs, nocoord = {}, None, []
            print(f"[jp_ski_snow] 測站來源失敗，改只用網格：{station_error}")
        if grid is None and s3 is not None:
            grid, grid_time, back = load_grid_t2(s3, now)
        if grid is None and not stations:
            raise RuntimeError("jp_ski_snow：網格與測站 CSV 都取不到，不覆寫 latest")
    out = build_output(doc, now, in_season=season, grid=grid, grid_time=grid_time, stations=stations, obs_time=obs)
    body = _dump(out)
    summary = {"status": out["status"], "bytes": len(body), "stations_cited": len(out["stations"]),
               "resorts": len(out["resorts"]), "grid_fallback_hours": back, "stations_no_coord": len(nocoord),
               "levels": sum(1 for r in out["resorts"].values() if r["lv"] is not None),
               "with_station": sum(1 for r in out["resorts"].values() if r["st"] is not None)}
    if station_error:
        summary["station_error"] = station_error
    if dry_out is not None:
        Path(dry_out).write_bytes(body)
        summary["dry_out"] = str(dry_out)
        return summary
    ymd = f"{now:%Y%m%d}"
    if r2 is None:
        from storage.r2 import get_r2_storage
        r2 = get_r2_storage()
    if r2 is None:
        raise RuntimeError("R2 未設定，不發布")
    daily_key = KEY_DAILY.format(ymd=ymd)
    daily_doc = r2.get_json(daily_key)              # immutable：R2 已有當日檔就沿用原內容，不覆寫
    if daily_doc is None:
        r2.put_json(daily_key, out, DAILY_CACHE)
        daily_body = body
    else:
        daily_body = _dump(daily_doc)
    r2.put_json(KEY_LATEST, out, LATEST_CACHE)
    if s3 is not None:
        def _put(key, data):
            s3.s3.put_object(Bucket=s3.bucket, Key=key, Body=data, ContentType="application/json; charset=utf-8",
                             StorageClass="STANDARD")
        if s3.head(daily_key) is None:              # S3 正本的當日檔同樣 immutable；缺才補，補的是原始當日內容
            _put(daily_key, daily_body)
        _put(KEY_LATEST, body)
    print(f"[jp_ski_snow] {summary}")
    return summary


def run_scheduled() -> Optional[dict]:
    """排程進入點：開關 off 直接略過（不連任何外部）。"""
    if not enabled():
        return None
    from storage.s3 import S3Storage
    return run(s3=S3Storage())


def main() -> None:  # dry run CLI
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--grid-png-url", help="用 R2 發布幀當網格（read-only）；省略則讀 S3 T2（需 S3 憑證）")
    ap.add_argument("--now", help="覆寫現在時間（ISO，含時區）")
    a = ap.parse_args()
    now = datetime.fromisoformat(a.now) if a.now else datetime.now(timezone.utc)
    grid = gt = None
    s3 = None
    if a.grid_png_url:
        import re
        grid = grid_from_png(_get(a.grid_png_url))
        m = re.search(r"/(\d{8})/(\d{6})\.png", a.grid_png_url)
        if m:
            gt = datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    else:
        from storage.s3 import S3Storage
        s3 = S3Storage()
    print(json.dumps(run(now, s3=s3, dry_out=a.out, grid=grid, grid_time=gt), ensure_ascii=False))


if __name__ == "__main__":
    main()
