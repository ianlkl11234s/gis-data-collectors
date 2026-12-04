"""道路挖掘施工：六個來源的解析、正規化與個資白名單（純 Python，不依賴 pyproj，不連網路、不連 DB）。

設計書：gis-agent-system projects/2026-12-01-tw-layers-tobacco-civic/road-excavation/DESIGN.md（v2）。
使用者：external/road_excavation_vm/（HiCloud VM runner；部署時 scp 同一份到 /opt/road-excavation/road_excavation.py）。

每個 parse_* 都是 generator：吃「二進位檔案物件」（串流，不整檔載入記憶體），逐段 yield 一個正規化 span dict：
    segment_id, case_id, county, district, status, pipe_group, approved_start, approved_end,
    props（白名單欄位）, geometry（GeoJSON dict, WGS84, 6 位小數）, anchor（[lon, lat]）, content_hash
過期（核准訖日早於 today）、無座標、座標落在縣市框外的列不 yield，計入傳入的 stats（Counter）。

個資：只輸出白名單欄位（見 build_span 的 props 組裝）；承辦人、電話、申請人姓名／地址、照片網址、工程名稱類欄位
一律不讀進 span；applicant／contractor 用「反向白名單」（看得出是機關／公司才輸出，其餘寫「未顯示」）。
"""
from __future__ import annotations

import csv
import hashlib
import html
import io
import json
import math
import re
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Any, BinaryIO, Iterable, Iterator

TZ = timezone(timedelta(hours=8))

SRC_LABEL = {"thb": "公路局", "tpe": "臺北市", "ntpc": "新北市", "txg": "臺中市", "pthg": "屏東縣", "khh": "高雄市"}

# 公路局 KML 檔名：北、中、南、東用「台」寫法；「臺」開頭回 404；金門、連江 404
THB_FILES = [
    "基隆市", "台北市", "新北市", "桃園市", "新竹市", "新竹縣", "苗栗縣", "台中市", "彰化縣", "南投縣",
    "雲林縣", "嘉義市", "嘉義縣", "台南市", "高雄市", "屏東縣", "宜蘭縣", "花蓮縣", "台東縣", "澎湖縣",
]

# 縣市粗框 lon_min, lat_min, lon_max, lat_max（含離島；屏東含小琉球）
TW_BBOX = (118.0, 21.5, 122.5, 26.5)
COUNTY_BBOX = {
    "臺北市": (121.45, 24.96, 121.67, 25.22), "新北市": (121.28, 24.67, 122.01, 25.30),
    "臺中市": (120.46, 23.99, 121.46, 24.45), "屏東縣": (120.33, 21.89, 120.91, 22.88),
    "高雄市": (120.17, 22.47, 121.05, 23.48),
}


# ── 座標：TWD97 TM2（EPSG:3826）→ WGS84，純 Python 反算（GRS80；中央經線 121°、k0=0.9999、東偏 250 km）──
_A = 6378137.0
_F = 1 / 298.257222101
_E2 = 2 * _F - _F * _F
_EP2 = _E2 / (1 - _E2)
_K0 = 0.9999
_LON0 = math.radians(121.0)
_FE = 250000.0


def twd97_to_wgs84(x: float, y: float) -> tuple[float, float]:
    """回 (lon, lat)，度，未四捨五入。誤差 < 1 cm（對照 pyproj，見測試）。"""
    m = y / _K0
    mu = m / (_A * (1 - _E2 / 4 - 3 * _E2 ** 2 / 64 - 5 * _E2 ** 3 / 256))
    e1 = (1 - math.sqrt(1 - _E2)) / (1 + math.sqrt(1 - _E2))
    phi1 = (mu + (3 * e1 / 2 - 27 * e1 ** 3 / 32) * math.sin(2 * mu)
            + (21 * e1 ** 2 / 16 - 55 * e1 ** 4 / 32) * math.sin(4 * mu)
            + (151 * e1 ** 3 / 96) * math.sin(6 * mu)
            + (1097 * e1 ** 4 / 512) * math.sin(8 * mu))
    s, c = math.sin(phi1), math.cos(phi1)
    n1 = _A / math.sqrt(1 - _E2 * s * s)
    t1 = (s / c) ** 2
    c1 = _EP2 * c * c
    r1 = _A * (1 - _E2) / (1 - _E2 * s * s) ** 1.5
    d = (x - _FE) / (n1 * _K0)
    lat = phi1 - (n1 * (s / c) / r1) * (
        d ** 2 / 2
        - (5 + 3 * t1 + 10 * c1 - 4 * c1 ** 2 - 9 * _EP2) * d ** 4 / 24
        + (61 + 90 * t1 + 298 * c1 + 45 * t1 ** 2 - 252 * _EP2 - 3 * c1 ** 2) * d ** 6 / 720)
    lon = _LON0 + (
        d - (1 + 2 * t1 + c1) * d ** 3 / 6
        + (5 - 2 * c1 + 28 * t1 - 3 * c1 ** 2 + 8 * _EP2 + 24 * t1 ** 2) * d ** 5 / 120) / c
    return math.degrees(lon), math.degrees(lat)


class _NoClose(io.RawIOBase):
    """包住檔案物件、吞掉 close()：ET.iterparse／TextIOWrapper 讀完會關掉來源，但同一個暫存檔還要被重讀（去個資原始檔）。"""

    def __init__(self, fp: BinaryIO):
        self._fp = fp

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        data = self._fp.read(len(b))
        b[:len(data)] = data
        return len(data)

    def close(self) -> None:  # noqa: D401  不關底層檔
        pass


def open_stream(fp: BinaryIO) -> io.BufferedReader:
    return io.BufferedReader(_NoClose(fp), buffer_size=64 * 1024)


def _r6(v: float) -> float:
    return round(float(v), 6)


def _tm(x: Any, y: Any) -> list[float]:
    lon, lat = twd97_to_wgs84(float(x), float(y))
    return [_r6(lon), _r6(lat)]


def _convert_coords(c: Any, tm: bool) -> Any:
    """遞迴轉換座標巢狀陣列；tm=True 時當 TWD97。無效值丟 ValueError。"""
    if isinstance(c, (list, tuple)) and c and isinstance(c[0], (int, float, str)) and not isinstance(c[0], bool):
        return _tm(c[0], c[1]) if tm else [_r6(c[0]), _r6(c[1])]
    return [_convert_coords(z, tm) for z in c]


def _dedupe_ring(coords: list) -> list:
    out: list = []
    for p in coords:
        if not out or p != out[-1]:
            out.append(p)
    return out


def _clean_geometry(g: dict) -> dict | None:
    """去掉相鄰重複點；退化的線／面回 None。座標已是 6 位小數。"""
    t, c = g["type"], g["coordinates"]
    if t == "Point":
        return g
    if t == "MultiPoint":
        return g if c else None
    if t == "LineString":
        c = _dedupe_ring(c)
        return {"type": t, "coordinates": c} if len(c) >= 2 else None
    if t == "MultiLineString":
        c = [r for r in (_dedupe_ring(x) for x in c) if len(r) >= 2]
        return {"type": t, "coordinates": c} if c else None
    if t == "Polygon":
        rings = [r for r in (_dedupe_ring(x) for x in c) if len(r) >= 4]
        return {"type": t, "coordinates": rings} if rings else _degenerate(c)
    if t == "MultiPolygon":
        polys = [[r for r in (_dedupe_ring(x) for x in poly) if len(r) >= 4] for poly in c]
        polys = [p for p in polys if p]
        return {"type": t, "coordinates": polys} if polys else _degenerate(c[0] if c else [])
    return None


def _degenerate(rings: list) -> dict | None:
    """來源的「面」在 6 位小數下退化（零面積的細縫）：降成線或點，不丟掉這筆施工。"""
    pts: list = []
    for p in (rings[0] if rings else []):
        if p not in pts:
            pts.append(p)
    if len(pts) >= 2:
        return {"type": "LineString", "coordinates": pts}
    return {"type": "Point", "coordinates": pts[0]} if pts else None


def _flat_points(c: Any) -> list[list[float]]:
    if c and isinstance(c[0], (int, float)):
        return [c]
    out: list = []
    for z in c:
        out.extend(_flat_points(z))
    return out


def anchor_of(g: dict) -> list[float]:
    """代表點：點＝本身；線＝中間頂點；面＝外環頂點平均。"""
    pts = _flat_points(g["coordinates"])
    if g["type"] in ("Point", "MultiPoint"):
        return [_r6(pts[0][0]), _r6(pts[0][1])]
    if g["type"] in ("LineString", "MultiLineString"):
        p = pts[len(pts) // 2]
        return [_r6(p[0]), _r6(p[1])]
    ring = g["coordinates"][0] if g["type"] == "Polygon" else g["coordinates"][0][0]
    ring = ring[:-1] if len(ring) > 1 and ring[0] == ring[-1] else ring
    return [_r6(sum(p[0] for p in ring) / len(ring)), _r6(sum(p[1] for p in ring) / len(ring))]


def geom_kind(g: dict) -> str:
    return {"Point": "point", "MultiPoint": "point", "LineString": "line", "MultiLineString": "line"}.get(g["type"], "polygon")


def geom_hash(g: dict) -> str:
    """seg 由幾何決定（座標 6 位小數、sha1 前 8 碼），不依賴檔案內列序。"""
    return hashlib.sha1(json.dumps(g["coordinates"], separators=(",", ":")).encode()).hexdigest()[:8]


# ── 日期 ──
def roc_date(s: Any) -> str | None:
    """民國年 → ISO。接受 1151202、115/12/02、115-12-02；無效回 None。"""
    s = str(s or "").strip().replace("/", "").replace("-", "")
    if not re.fullmatch(r"\d{6,7}", s):
        return None
    try:
        y, m, d = int(s[:-4]) + 1911, int(s[-4:-2]), int(s[-2:])
        return date(y, m, d).isoformat()
    except ValueError:
        return None


def iso_date(s: Any) -> str | None:
    s = str(s or "").strip()
    if re.match(r"\d{4}-\d{2}-\d{2}", s):
        try:
            return date.fromisoformat(s[:10]).isoformat()
        except ValueError:
            return None
    return None


# ── 文字：去電話、截字、組織白名單 ──
# 前後不可緊鄰英數字、最後一段固定 4 碼：避免把施工時段（0800 2200-0600）與案號（TLCC…01741）誤當電話
PHONE = re.compile(r"(?<![A-Za-z0-9])(?:\(?0\d{1,2}\)?[-\s]?\d{3,4}[-\s]?\d{4}|09\d{2}-?\d{3}-?\d{3})(?:#\d+)?(?![0-9])")
ORG = re.compile(
    "公司|工程行|電器|電氣|土木|實業|管理|水利|公所|政府|部隊|處|局|所|會|廠|社|行|部|中心|段|署|院|校|學|府|隊|工程|營造|"
    "建設|電信|台電|瓦斯|自來水|企業|水電|開發|股份|商號|科技|固網|光網|天然氣|電業|電機|機電")


def scrub(s: Any, n: int = 120) -> str | None:
    if not s:
        return None
    s = PHONE.sub("〔電話已略〕", re.sub(r"\s+", " ", str(s))).strip()
    if not s:
        return None
    return s[:n] + ("…" if len(s) > n else "")


def org_only(v: Any, stats: Counter | None = None, key: str = "") -> str | None:
    """反向白名單：值含公司、機關等字樣才輸出，其餘一律「未顯示」（寧可多藏，不猜是不是人名）。"""
    v = (str(v).strip() if v is not None else "")
    if not v or v in ("無",):
        return None
    v = scrub(v, 60) or ""
    if v and ORG.search(v):
        return v
    if stats is not None:
        stats["hidden_" + key] += 1
    return "未顯示"


# ── 管線類別歸併 ──
GROUPS = [
    ("power", r"電力|台電|電纜|用電|表燈"),
    ("water", r"自來水|給水|中水|輸水|水公司|北水"),
    ("telecom", r"電信|寬頻|有線電視|警訊|軍警訊|光網|固網|中華電"),
    ("gas_oil", r"瓦斯|天然氣|輸油|中油|油氣|供氣"),
    ("sewer_drain", r"污水|汙水|雨水|下水道|排水|側溝|衛工|水利處|箱涵"),
    ("road", r"路面|刨|銑鋪|人行道|道路|路修|AC|鋪面|斜坡道|號誌|路燈|新工處|養工|候車亭|人手孔"),
]
_GROUPS_RX = [(g, re.compile(rx)) for g, rx in GROUPS]


def pipe_group(*texts: Any) -> str:
    t = " ".join(str(x) for x in texts if x)
    if not t.strip():
        return "unknown"
    if t.strip() in ("無", "無管線"):
        return "other"
    for g, rx in _GROUPS_RX:
        if rx.search(t):
            return g
    return "other"


# ── 狀態 ──
def span_status(start: str | None, end: str | None, today: str, working: bool = False) -> str:
    """回 working／permitted／upcoming／expired（expired 不寫入）。"""
    if end and end < today:
        return "expired"
    if start and start > today:
        return "upcoming"
    return "working" if working else "permitted"


def today_taipei(now: datetime | None = None) -> str:
    return (now or datetime.now(TZ)).astimezone(TZ).date().isoformat()


# ── 組裝 span ──
_PROP_ORDER = ("road", "mileage", "location", "purpose", "work_item", "applicant", "contractor", "pipe_raw", "hours",
               "permit_no", "length_m", "width_m", "area_m2", "area_text", "past_end", "geom_kind")


def build_span(src: str, case_id: str, seg: str, county: str, geometry: dict, *, district: str | None = None,
               status: str, group: str, start: str | None, end: str | None, **props: Any) -> dict | None:
    geometry = _clean_geometry(geometry) if geometry else None
    if geometry is None:
        return None
    clean = {k: props[k] for k in _PROP_ORDER if props.get(k) not in (None, "")}
    clean["geom_kind"] = geom_kind(geometry)
    extra = set(props) - set(_PROP_ORDER)
    if extra:  # 白名單：寫錯欄位名稱要在測試就炸，不要悄悄進 DB
        raise ValueError(f"未列入白名單的欄位: {sorted(extra)}")
    ax, ay = anchor = anchor_of(geometry)
    body = {"status": status, "pipe_group": group, "approved_start": start, "approved_end": end,
            "props": clean, "geometry": geometry}
    chash = hashlib.sha1(json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]
    return {"segment_id": f"{src}:{case_id}:{seg}", "src": src, "case_id": str(case_id), "county": county,
            "district": district or None, "status": status, "pipe_group": group, "approved_start": start,
            "approved_end": end, "props": clean, "geometry": geometry, "anchor": anchor, "content_hash": chash}


def _in_box(anchor: list[float], county: str) -> bool:
    bb = COUNTY_BBOX.get(county, TW_BBOX)
    return bb[0] <= anchor[0] <= bb[2] and bb[1] <= anchor[1] <= bb[3]


def _emit(span: dict | None, stats: Counter, seen: set) -> Iterator[dict]:
    if span is None:
        stats["bad_geom"] += 1
        return
    if not _in_box(span["anchor"], span["county"]):
        stats["out_of_bbox"] += 1
        return
    if span["segment_id"] in seen:
        stats["dup_segment"] += 1
        return
    seen.add(span["segment_id"])
    stats["rows"] += 1
    yield span


def norm_county(c: str | None) -> str:
    return (c or "").strip().replace("台", "臺")


# ── 公路局 KML ──────────────────────────────────────────────────────────
_KML = "{http://www.opengis.net/kml/2.2}"
_THB_PII_LABELS = ("單位連絡人", "連絡人電話", "申請單位電話", "監造單位電話", "施工單位電話")


def _cell(desc: str, label: str) -> str | None:
    m = re.search(r">" + re.escape(label) + r"</td>\s*<td[^>]*>(.*?)</td>", desc, re.S)
    if not m:
        return None
    return html.unescape(m.group(1)).replace("\xa0", " ").strip() or None


def parse_thb_kml(fp: BinaryIO, today: str, stats: Counter | None = None) -> Iterator[dict]:
    """公路局申挖 KML。每案多段；每段一個 Polygon Placemark＋一個 Point Placemark（只取面）。"""
    stats = stats if stats is not None else Counter()
    seen: set = set()
    for _, el in ET.iterparse(open_stream(fp), events=("end",)):
        if el.tag != _KML + "Placemark":
            continue
        poly = el.find(f".//{_KML}Polygon")
        if poly is None:
            el.clear()
            continue
        desc = el.findtext(_KML + "description") or ""
        name = (el.findtext(_KML + "name") or "").strip()
        coords_txt = poly.findtext(f".//{_KML}coordinates") or ""
        el.clear()
        try:
            ring = [[_r6(v) for v in c.split(",")[:2]] for c in coords_txt.split()]
            ring = [[float(a), float(b)] for a, b in ring]
        except ValueError:
            stats["bad_geom"] += 1
            continue
        geom = {"type": "Polygon", "coordinates": [ring]}
        county = norm_county(_cell(desc, "縣市別"))
        key = [_cell(desc, k) for k in ("縣市別", "路線別", "起點樁位", "終點樁位", "核准期間起", "申請挖掘單位")]
        case = hashlib.sha1("|".join(map(str, key)).encode()).hexdigest()[:10]
        seg = hashlib.sha1((case + name + json.dumps(ring[:3])).encode()).hexdigest()[:8]
        start = roc_date(_cell(desc, "核准期間起"))
        end = roc_date(_cell(desc, "展延期間訖") or _cell(desc, "核准期間訖"))
        status = span_status(start, end, today)
        if status == "expired":
            stats["expired"] += 1
            continue
        pipe = _cell(desc, "管線種類")
        h1, h2 = _cell(desc, "核准時段起"), _cell(desc, "核准時段訖")
        s0, s1 = _cell(desc, "起點樁位"), _cell(desc, "終點樁位")
        span = build_span(
            "thb", case, seg, county or "", geom, status=status, group=pipe_group(pipe), start=start, end=end,
            road=_cell(desc, "路線別"), mileage=f"{s0}~{s1}" if s0 and s1 else None,
            location=scrub(_cell(desc, "施工地點說明")), purpose=scrub(_cell(desc, "申請事宜")),
            applicant=org_only(_cell(desc, "申請挖掘單位"), stats, "thb_applicant"),
            contractor=org_only(_cell(desc, "施工單位"), stats, "thb_contractor"),
            pipe_raw=pipe, hours=f"{h1}-{h2}時" if h1 and h2 else None, permit_no=_cell(desc, "核准文號"),
            length_m=_cell(desc, "長度"), width_m=_cell(desc, "寬度"))
        yield from _emit(span, stats, seen)


# ── 臺北市今日施工（JSON，TWD97） ───────────────────────────────────────
def _iter_json_items(fp: BinaryIO, prefix: str) -> Iterator[dict]:
    import ijson  # requirements 已有；VM 上由 setup_vm.sh 補裝
    pos = fp.tell()
    if fp.read(3) != b"\xef\xbb\xbf":  # 北市檔有 UTF-8 BOM，ijson 不吃
        fp.seek(pos)
    yield from ijson.items(fp, prefix, use_float=True)


def parse_tpe_json(fp: BinaryIO, today: str, stats: Counter | None = None) -> Iterator[dict]:
    stats = stats if stats is not None else Counter()
    seen: set = set()
    for f in _iter_json_items(fp, "features.item"):
        p = f.get("properties") or {}
        try:
            pos, pt = p.get("Positions"), p.get("Positions_type")
            if isinstance(pos, str) and pos.strip():
                pos = json.loads(pos)
            if pos and pt:
                geom = {"type": pt, "coordinates": _convert_coords(pos, True)}
            else:
                geom = {"type": "Point", "coordinates": _tm(p["X"], p["Y"])}
        except (KeyError, ValueError, TypeError, IndexError):
            stats["bad_geom"] += 1
            continue
        start, end = roc_date(p.get("Cb_Da")), roc_date(p.get("Ce_Da"))
        d = (p.get("C_Name") or "").strip()
        dlen = str(p.get("DLen") or "").strip()
        span = build_span(
            "tpe", p.get("Ac_no"), str(p.get("sno")), "臺北市", geom, district=(d + "區") if d else None,
            status="working", group=pipe_group(p.get("App_Name"), p.get("NPurp")), start=start, end=end,
            location=scrub(p.get("Addr")), purpose=scrub(p.get("NPurp")), work_item=scrub(p.get("WItem"), 60),
            applicant=org_only(p.get("App_Name"), stats, "tpe_applicant"),
            contractor=org_only(p.get("Tc_Na"), stats, "tpe_contractor"),
            hours=scrub(p.get("Co_Ti"), 60), length_m=dlen if dlen not in ("", "0") else None,
            past_end="Y" if end and end < today else None)
        if span is not None and end and end < today:
            stats["past_end"] += 1
        yield from _emit(span, stats, seen)


# ── 新北：全量（點）＋即時（面），以 caseid 合併 ─────────────────────────
def _csv_rows(fp: BinaryIO) -> Iterator[dict]:
    yield from csv.DictReader(io.TextIOWrapper(open_stream(fp), encoding="utf-8-sig", newline=""))


def _roc_ymd(s: Any) -> str | None:
    return roc_date(s)


_EXPIRED = object()  # 過期：已計入 stats，不算幾何錯誤


def _ntpc_span(r: dict, geom: dict, working: bool, seg: str, today: str, stats: Counter) -> dict | None:
    start, end = _roc_ymd(r.get("casestartdate_yyymmddroc")), _roc_ymd(r.get("caseenddate_yyymmddroc"))
    status = span_status(start, end, today, working)
    if status == "expired":
        stats["expired"] += 1
        return _EXPIRED
    casetype = (r.get("casetype") or "").replace("申挖案件-", "")
    purpose_rt = (r.get("purpose") or "").strip()
    # constname（工程名稱）可能含半遮蔽個人姓名：只用來判斷管線類別、不輸出（民生／新建房屋案不用它判斷）
    group = pipe_group(purpose_rt, r.get("supervise"), r.get("constname") if casetype not in ("民生", "新建房屋") else "")
    return build_span(
        "ntpc", r["caseid"], seg, "新北市", geom, district=(r.get("district") or None), status=status, group=group,
        start=start, end=end, location=scrub(r.get("digsite")), purpose=scrub(purpose_rt or casetype),
        applicant=org_only(r.get("supervise"), stats, "ntpc_applicant"),
        contractor=org_only(r.get("constructionunit"), stats, "ntpc_contractor"),
        pipe_raw=purpose_rt or None, permit_no=(r.get("licno") or None), area_text=scrub(r.get("digarea"), 80))


def parse_ntpc(all_fp: BinaryIO, rt_fp: BinaryIO, today: str, stats: Counter | None = None) -> Iterator[dict]:
    """全量檔有點、即時檔（當日簽到開工）有面；同 caseid 以即時為準，全量的點略過。9 列即時案不在全量檔，兩檔聯集。"""
    stats = stats if stats is not None else Counter()
    rt: dict[str, list[tuple[dict, dict | None]]] = {}
    for r in _csv_rows(rt_fp):
        g = None
        try:
            raw = json.loads(r["constructiongeomtext"]) if r.get("constructiongeomtext") else None
            if raw:
                g = {"type": r["constructiongeomtype"], "coordinates": _convert_coords(raw, True)}
        except (ValueError, KeyError, TypeError, IndexError):
            g = None
        if g is None:
            try:
                g = {"type": "Point", "coordinates": _tm(r["twd97x"], r["twd97y"])}
            except (ValueError, KeyError, TypeError):
                stats["bad_geom"] += 1
                continue
        rt.setdefault(r["caseid"], []).append((r, g))
    seen: set = set()
    for r in _csv_rows(all_fp):
        if r.get("caseid") in rt:
            stats["superseded_by_rt"] += 1
            continue
        try:
            g = {"type": "Point", "coordinates": _tm(r["twd97x"], r["twd97y"])}
        except (ValueError, KeyError, TypeError):
            stats["bad_geom"] += 1
            continue
        sp = _ntpc_span(r, g, False, "0", today, stats)
        if sp is not _EXPIRED:
            yield from _emit(sp, stats, seen)
    for cid, lst in rt.items():
        for r, g in lst:
            sp = _ntpc_span(r, g, True, geom_hash(g), today, stats)
            if sp is not _EXPIRED:
                yield from _emit(sp, stats, seen)


# ── 臺中（JSON array，WGS84＋WKT） ───────────────────────────────────────
def _wkt_numbers(part: str) -> list[list[float]]:
    return [[_r6(a), _r6(b)] for a, b in (q.split()[:2] for q in part.split(",") if q.strip())]


def parse_wkt(s: str) -> dict | None:
    s = s.strip()
    t = s.split("(", 1)[0].strip().upper()
    if "(" not in s:
        return None
    body = s[s.index("("):]
    try:
        if t == "POLYGON":
            return {"type": "Polygon", "coordinates": [_wkt_numbers(x) for x in re.findall(r"\(([^()]+)\)", body)]}
        if t == "MULTIPOLYGON":
            polys = re.findall(r"\(\s*(\([^()]+\)(?:\s*,\s*\([^()]+\))*)\s*\)", body[1:-1])
            return {"type": "MultiPolygon",
                    "coordinates": [[_wkt_numbers(x) for x in re.findall(r"\(([^()]+)\)", p)] for p in polys]}
    except ValueError:
        return None
    return None


def parse_txg_json(fp: BinaryIO, today: str, stats: Counter | None = None) -> Iterator[dict]:
    """不輸出：承辦人、承辦人電話、廠商電話、工程名稱（一般用戶申裝常含申請人姓名）。"""
    stats = stats if stats is not None else Counter()
    seen: set = set()
    for x in _iter_json_items(fp, "item"):
        g = parse_wkt(x["施工範圍坐標"]) if x.get("施工範圍坐標") else None
        if g is None and x.get("經度") and x.get("緯度"):
            try:
                g = {"type": "Point", "coordinates": [_r6(x["經度"]), _r6(x["緯度"])]}
            except ValueError:
                g = None
        if g is None:
            stats["no_geom"] += 1
            continue
        start, end = roc_date(x.get("核准起日期")), roc_date(x.get("核准迄日期"))
        status = span_status(start, end, today, x.get("是否開工") == "是")
        if status == "expired":
            stats["expired"] += 1
            continue
        pipe = (x.get("管線工程類別") or "").strip() or None
        span = build_span(
            "txg", x.get("申請書編號"), geom_hash(g), "臺中市", g, district=x.get("區域名稱") or None, status=status,
            group=pipe_group(pipe), start=start, end=end, location=scrub(x.get("地點")), purpose=scrub(x.get("案件類別")),
            applicant=org_only(x.get("申請單位"), stats, "txg_applicant"),
            contractor=org_only(x.get("廠商名稱"), stats, "txg_contractor"),
            pipe_raw=pipe, permit_no=x.get("許可證編號") or None)
        yield from _emit(span, stats, seen)


# ── 屏東（XML，TWD97 點） ─────────────────────────────────────────────────
def parse_pthg_xml(fp: BinaryIO, today: str, stats: Counter | None = None) -> Iterator[dict]:
    stats = stats if stats is not None else Counter()
    seen: set = set()
    for _, el in ET.iterparse(open_stream(fp), events=("end",)):
        if el.tag != "屏東縣道路挖掘施工案件":
            continue
        t = el.findtext
        row = {k: (t(k) or "").strip() for k in ("申請單位", "挖掘地點", "施工原因", "道路挖掘許可證字號", "核准施工起始日期",
                                                  "核准施工終止日期", "X座標_TWD97", "Y座標_TWD97")}
        el.clear()
        try:
            g = {"type": "Point", "coordinates": _tm(row["X座標_TWD97"], row["Y座標_TWD97"])}
        except ValueError:
            stats["bad_geom"] += 1
            continue
        start, end = roc_date(row["核准施工起始日期"]), roc_date(row["核准施工終止日期"])
        status = span_status(start, end, today)
        if status == "expired":
            stats["expired"] += 1
            continue
        span = build_span(
            "pthg", row["道路挖掘許可證字號"], geom_hash(g), "屏東縣", g, status=status,
            group=pipe_group(row["申請單位"], row["施工原因"]), start=start, end=end,
            location=scrub(row["挖掘地點"]), purpose=scrub(row["施工原因"]),
            applicant=org_only(row["申請單位"], stats, "pthg_applicant"), permit_no=row["道路挖掘許可證字號"] or None)
        yield from _emit(span, stats, seen)


# ── 高雄（JSON，WGS84 點；欄位極少）────────────────────────────────────────
def parse_khh_json(fp: BinaryIO, today: str, stats: Counter | None = None) -> Iterator[dict]:
    """不輸出 contractorPhone。沒有管線類別與申請單位 → pipe_group=unknown。"""
    stats = stats if stats is not None else Counter()
    seen: set = set()
    for x in _iter_json_items(fp, "data.item"):
        try:
            g = {"type": "Point", "coordinates": [_r6(x["lng"]), _r6(x["lat"])]}
        except (KeyError, ValueError, TypeError):
            stats["bad_geom"] += 1
            continue
        a, _, b = str(x.get("cnstDate") or "").partition("~")
        start, end = roc_date(a), roc_date(b)
        status = span_status(start, end, today)
        if status == "expired":
            stats["expired"] += 1
            continue
        span = build_span(
            "khh", x.get("pmtNo"), geom_hash(g), "高雄市", g, status=status, group="unknown", start=start, end=end,
            location=scrub(x.get("cnstRoad")), contractor=org_only(x.get("contractor"), stats, "khh_contractor"),
            permit_no=x.get("pmtNo") or None)
        yield from _emit(span, stats, seen)


# ── 抓取單位登記 ───────────────────────────────────────────────────────────
# kind → 解析器。interval：預期抓取間隔（分）。ntpc 兩個檔每輪都抓（合成同一個單位，任一失敗整源不動）。
def _units() -> dict[str, dict]:
    u: dict[str, dict] = {}
    for f in THB_FILES:
        u[f"thb:{f}"] = dict(src="thb", kind="thb", interval=120,
                              urls=[f"https://dgs.thb.gov.tw/thbdgs/CMMDGS/TEMP/DGS_{f}.kml"], head=True)
    u["tpe"] = dict(src="tpe", kind="tpe", interval=30, urls=["https://tpnco.blob.core.windows.net/blobfs/Todaywork.json"],
                    head=False, min_prev_rows=20)
    u["ntpc"] = dict(src="ntpc", kind="ntpc", interval=30, urls=[
        "https://data.ntpc.gov.tw/api/datasets/96b6101b-c033-4834-8bd5-e312651db7a0/csv/file",
        "https://data.ntpc.gov.tw/api/datasets/e4014a7a-e41b-4430-859e-092a97608327/csv/file"], head=False, min_prev_rows=20)
    u["txg"] = dict(src="txg", kind="txg", interval=30, urls=[
        "https://newdatacenter.taichung.gov.tw/api/v1/no-auth/resource.download?rid=d5adb71a-00bb-4573-b67e-ffdccfc7cd27"],
        head=False, min_prev_rows=20)
    u["pthg"] = dict(src="pthg", kind="pthg", interval=360, urls=["https://e-road.pthg.gov.tw/openDataService.aspx"],
                     head=False, min_prev_rows=20)
    u["khh"] = dict(src="khh", kind="khh", interval=360, urls=[
        "https://openapi.kcg.gov.tw/Api/Service/Get/d636aa85-4b08-42ab-a742-4f2aad070450"], head=False, min_prev_rows=10)
    return u


UNITS = _units()
PARSERS = {"thb": parse_thb_kml, "tpe": parse_tpe_json, "txg": parse_txg_json, "pthg": parse_pthg_xml, "khh": parse_khh_json}


def parse_unit(unit: str, fps: list[BinaryIO], today: str, stats: Counter) -> Iterable[dict]:
    kind = UNITS[unit]["kind"]
    if kind == "ntpc":
        return parse_ntpc(fps[0], fps[1], today, stats)
    return PARSERS[kind](fps[0], today, stats)


# ── 原始檔去個資（寫到本機／S3 前一律先過這裡）──────────────────────────────
TPE_PII = ("Tc_Ma", "Tc_Tl", "Tc_Ma3", "Tc_Tl3")
NTPC_PII_RE = re.compile(r"(_man$|_mobiletelephone$|_localcallservice$|_tel_ext$)")
NTPC_PII_EXTRA = {"constname", "remark"}
TXG_PII = ("承辦人", "承辦人電話", "廠商電話", "工程名稱")
KHH_PII = ("contractorPhone",)
_THB_PII_LINE = re.compile(r"(<td[^>]*>\s*(?:" + "|".join(_THB_PII_LABELS) + r")\s*</td>\s*<td[^>]*>)(.*?)(</td>)")


def sanitize_thb_line(line: str) -> str:
    """KML 以行為單位：把 PII 欄位的值換成空白（標籤保留，欄位結構不變），其餘說明文字再去電話。座標行不處理（數字串會誤判）。"""
    line = _THB_PII_LINE.sub(lambda m: m.group(1) + m.group(3), line)
    if "coordinates" in line or "coord_TWD97" in line:
        return line
    return PHONE.sub("〔電話已略〕", line)


def sanitize_ntpc_header(cols: list[str]) -> list[str]:
    return [c for c in cols if not NTPC_PII_RE.search(c) and c not in NTPC_PII_EXTRA]
