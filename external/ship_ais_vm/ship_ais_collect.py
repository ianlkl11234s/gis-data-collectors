#!/usr/bin/env python3
"""ship_ais 單檔 collector — HiCloud VM 專用版。

跟主 repo (data-collectors) 完全一致的儲存規格：
  ┌── Supabase ──────────────────────────────────
  │  history : live.ship_positions  (INSERT)
  │  current : live.ship_current    (UPSERT by mmsi)
  │  columns : mmsi, ship_name, ship_type, lat, lng,
  │            speed, heading, collected_at, geom (SRID 4326)
  └─────────────────────────────────────────────
  ┌── 本地 JSON snapshot（供每日 archive 上 S3）──
  │  path : <DATA_DIR>/ship_ais/YYYY/MM/DD/ship_ais_HHMM.json
  │  content : {fetch_time, ship_count, data: [...processed_ships]}
  └─────────────────────────────────────────────

DB 寫入失敗 → 存 <DATA_DIR>/buffer/*.json，下輪開頭自動補寫（vm_buffer.py）。

來源：航港局「臺灣海域船舶即時資訊系統」https://mpbais.motcmpb.gov.tw/
"""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import requests
from dotenv import load_dotenv
# 固定形狀批次寫入（鐵則 R5）：VM 部署時 bulk.py（external/vm_common/）跟本檔放同目錄
try:
    from bulk import execute_values
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "vm_common"))
    from bulk import execute_values

# ────────────────────────────────────────────────────────────────────
APP_DIR = Path(__file__).parent

# VM 部署時 vm_buffer.py 跟本檔放同目錄；repo 內直接跑則 fallback 到 external/vm_common/
try:
    from vm_buffer import connect_with_retry, flush_pending, has_pending, save_batch
except ImportError:
    sys.path.insert(0, str(APP_DIR.parent / "vm_common"))
    from vm_buffer import connect_with_retry, flush_pending, has_pending, save_batch

load_dotenv(APP_DIR / ".env")

DB_URL = os.environ.get("SUPABASE_DB_URL")
if not DB_URL:
    sys.exit("FATAL: SUPABASE_DB_URL 未設定（請編輯 .env）")

DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/lib/ship-ais/data"))
BUFFER_DIR = DATA_DIR / "buffer"  # DB 寫入失敗的暫存區（vm_buffer）
AIS_URL = "https://mpbais.motcmpb.gov.tw/aismpb/tools/geojsonais.ashx"
REQUEST_TIMEOUT = int(os.environ.get("REQUEST_TIMEOUT", "30"))

TAIPEI_TZ = timezone(timedelta(hours=8))

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
    "Referer": "https://mpbais.motcmpb.gov.tw/aismpb/",
}

# 對照表（與主 repo collectors/ship_ais.py 一致）
VESSEL_TYPES = {
    0: "未指定", 20: "地效翼船", 30: "漁船", 31: "拖船", 32: "拖船(大型)",
    33: "疏浚船", 34: "潛水作業船", 35: "軍艦", 36: "帆船", 37: "遊艇",
    40: "高速船", 50: "引水船", 51: "搜救船", 52: "拖船", 53: "港口小艇",
    54: "防污船", 55: "執法船", 90: "其他",
}


try:  # 主 repo 用 utils.redact；VM 優先用同目錄 vm_buffer；都沒有就用保守版（舊版 vm_buffer 也不會 import 失敗）
    from utils.redact import redact_secrets
except ImportError:
    try:
        from vm_buffer import redact_secrets
    except ImportError:
        import re as _re

        def redact_secrets(text) -> str:
            return _re.sub(
                r"(?i)([a-z][a-z0-9+.\-]*://)\S+|((?:key|token|secret|passw\w*|auth\w*|sig\w*)\w*\s*[=:]\s*(?:(?:bearer|basic)\s+)?)\S+",
                lambda m: f"{m.group(1)}<URL>" if m.group(1) else f"{m.group(2)}<REDACTED>",
                "" if text is None else str(text))

def vessel_type_name(code: int) -> str:
    if 60 <= code <= 69:
        return "客輪"
    if 70 <= code <= 79:
        return "貨船"
    if 80 <= code <= 89:
        return "油輪"
    return VESSEL_TYPES.get(code, f"其他({code})")


# ────────────────────────────────────────────────────────────────────
# Fetch + process
# ────────────────────────────────────────────────────────────────────
def fetch_and_process(ts: datetime) -> dict:
    """抓 GeoJSON → 正規化成 processed_ships（欄位與主 repo collect() 對齊）"""
    resp = requests.get(AIS_URL, headers=HEADERS, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    geojson = resp.json()
    features = geojson.get("features", []) or []

    processed_ships = []
    fetch_iso = ts.isoformat()
    for feature in features:
        props = feature.get("properties", {})
        coords = (feature.get("geometry") or {}).get("coordinates", [None, None])
        lng, lat = coords[0], coords[1]
        vtype = props.get("Ship_and_Cargo_Type", 0)
        processed_ships.append({
            "mmsi": props.get("MMSI"),
            "imo": props.get("IMO_Number"),
            "ship_name": props.get("ShipName"),
            "call_sign": props.get("Call_Sign"),
            "vessel_type": vtype,
            "vessel_type_name": vessel_type_name(vtype),
            "nav_status": props.get("Navigational_Status"),
            "lon": lng,
            "lat": lat,
            "sog": props.get("SOG"),
            "cog": props.get("COG"),
            "heading": props.get("True_Heading"),
            "rot": props.get("Rate_of_Turn"),
            "length": props.get("Overall_Length"),
            "width": props.get("Breadth"),
            "draught": props.get("Draught"),
            "destination": props.get("Destination"),
            "eta": props.get("ETA"),
            "record_time": props.get("Record_Time"),
            "_fetch_time": fetch_iso,
        })
    return {
        "fetch_time": fetch_iso,
        "ship_count": len(processed_ships),
        "data": processed_ships,
    }


# ────────────────────────────────────────────────────────────────────
# Local snapshot (給 daily archive 用，路徑/格式與主 repo LocalStorage 對齊)
# ────────────────────────────────────────────────────────────────────
def save_snapshot(result: dict, ts: datetime) -> Path:
    date_dir = DATA_DIR / "ship_ais" / ts.strftime("%Y/%m/%d")
    date_dir.mkdir(parents=True, exist_ok=True)
    filepath = date_dir / f"ship_ais_{ts.strftime('%H%M')}.json"
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, default=str)
    return filepath


# ────────────────────────────────────────────────────────────────────
# Supabase write (規格與主 repo TABLE_MAP['ship_ais'] + _write_to_db 一致)
# ────────────────────────────────────────────────────────────────────
HISTORY_TABLE = "live.ship_positions"
CURRENT_TABLE = "live.ship_current"
CURRENT_KEY = "mmsi"
COLUMNS = ["mmsi", "ship_name", "ship_type", "lat", "lng", "speed", "heading", "collected_at", "geom"]


# current 表「資料值沒變就不寫」：預設關閉，VM 的環境設定 SHIP_CURRENT_SKIP_UNCHANGED=1 才開。
# 規格與主 repo storage/current_upsert.py（TABLE_MAP['ship_ais']['current_skip_unchanged']）一致，
# tests/test_current_upsert.py 比對兩邊產生的 SQL 逐字相同。
SKIP_UNCHANGED = os.environ.get("SHIP_CURRENT_SKIP_UNCHANGED", "").strip() == "1"
SKIP_CADENCE_MIN, SKIP_SLOTS, SKIP_MAX_AGE_MIN = 10, 6, 180


def build_current_sql(skip_unchanged: bool) -> str:
    col_names = ",".join(COLUMNS)
    update_set = ",".join(f"{c}=EXCLUDED.{c}" for c in COLUMNS if c != CURRENT_KEY)
    if not skip_unchanged:
        return (
            f"INSERT INTO {CURRENT_TABLE} ({col_names}) VALUES %s "
            f"ON CONFLICT ({CURRENT_KEY}) DO UPDATE SET {update_set}"
        )
    compare = [c for c in COLUMNS if c not in (CURRENT_KEY, "collected_at", "geom")]  # geom 由 lat/lng 衍生
    changed = (f"({', '.join('t.' + c for c in compare)}) IS DISTINCT FROM "
               f"({', '.join('EXCLUDED.' + c for c in compare)})")
    slot = (f"(abs(hashtext(t.{CURRENT_KEY}::text)::bigint) %% {SKIP_SLOTS}) = "
            f"((extract(epoch FROM now())::bigint / {SKIP_CADENCE_MIN * 60}) %% {SKIP_SLOTS})")
    aged = f"t.collected_at IS NULL OR t.collected_at < now() - interval '{SKIP_MAX_AGE_MIN} minutes'"
    return (
        f"INSERT INTO {CURRENT_TABLE} AS t ({col_names}) VALUES %s ON CONFLICT ({CURRENT_KEY}) "
        f"DO UPDATE SET {update_set} WHERE ({changed}) OR ({slot}) OR ({aged}) RETURNING 1"
    )


def write_to_supabase(conn, processed: list[dict], ts: datetime) -> tuple[int, int]:
    """history INSERT + current UPSERT，同 transaction（conn 由 caller 管理）"""
    iso_ts = ts.isoformat()
    history_rows = []
    seen_current: dict[str, tuple] = {}
    for r in processed:
        mmsi = str(r.get("mmsi")) if r.get("mmsi") else None
        if not mmsi:
            continue
        lat, lng = r.get("lat"), r.get("lon")
        row = (
            mmsi,
            (r.get("ship_name") or "").strip(),
            r.get("vessel_type_name", ""),
            lat,
            lng,
            r.get("sog"),
            r.get("heading"),
            iso_ts,
            f"SRID=4326;POINT({lng} {lat})" if (lat and lng) else None,
        )
        history_rows.append(row)
        seen_current[mmsi] = row  # 去重：同 mmsi 保留最後一筆
    current_rows = list(seen_current.values())

    if not history_rows:
        return 0, 0

    col_names = ",".join(COLUMNS)
    sql_history = f"INSERT INTO {HISTORY_TABLE} ({col_names}) VALUES %s"
    sql_current = build_current_sql(SKIP_UNCHANGED)

    with conn.cursor() as cur:
        execute_values(cur, sql_history, history_rows, page_size=1000)
        if current_rows:
            if SKIP_UNCHANGED:
                written = execute_values(cur, sql_current, current_rows, page_size=1000, fetch=True)
                logging.getLogger("ship_ais").info(
                    "current 沒變不寫：收到 %d 列／實際寫入 %s 列",
                    len(current_rows), len(written) if isinstance(written, list) else "?")
            else:
                execute_values(cur, sql_current, current_rows, page_size=1000)
    conn.commit()

    return len(history_rows), len(current_rows)


def _flush_write(conn, payload: dict) -> None:
    """flush_pending 用：還原 buffer payload → 走同一條寫入路徑"""
    write_to_supabase(conn, payload["records"], datetime.fromisoformat(payload["ts"]))


# ────────────────────────────────────────────────────────────────────
# Heartbeat — best-effort，寫 metadata.collector_status（同 immigration_apis_airport）
# 成功只在「本輪 DB 寫入成功」後回報（用同一條連線）；失敗路徑另開短連線，
# DB 斷線時心跳本身也會失敗，只記 warning、不影響主流程。
# ────────────────────────────────────────────────────────────────────
COLLECTOR_NAME = "ship_ais"


def report_heartbeat(success: bool, records: int = 0, error: str | None = None, conn=None) -> None:
    args = (COLLECTOR_NAME, success, int(records or 0), (error or None) and str(error)[:500])
    sql = "SELECT report_collector_heartbeat(%s, %s, %s, %s)"
    own = None
    try:
        if conn is None:
            conn = own = psycopg2.connect(DB_URL, connect_timeout=5)
        with conn.cursor() as cur:
            cur.execute(sql, args)
        conn.commit()
    except Exception as exc:
        logging.warning(f"heartbeat 失敗（不影響主流程）: {redact_secrets(exc)}")
    finally:
        if own is not None:
            own.close()


# ────────────────────────────────────────────────────────────────────
def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    log = logging.getLogger("ship_ais")
    ts = datetime.now(TAIPEI_TZ)

    # 1) fetch + snapshot（失敗不影響 buffer 補寫）
    result = None
    fetch_err = None
    try:
        result = fetch_and_process(ts)
        log.info(f"抓到 {result['ship_count']} 艘船")

        snap_path = save_snapshot(result, ts)
        log.info(f"snapshot → {snap_path}")
    except Exception as exc:
        fetch_err = f"fetch: {redact_secrets(exc)}"
        log.error(f"FAILED: {exc}", exc_info=True)

    # 2) DB：連線 retry → 先補寫積壓 buffer → 寫本輪；寫入失敗存 buffer 不丟資料
    have_rows = result is not None and bool(result["data"])
    if not have_rows and not has_pending(BUFFER_DIR):
        if fetch_err:
            report_heartbeat(False, 0, fetch_err)
        return 0 if result is not None else 1

    conn = None
    try:
        conn = connect_with_retry(
            lambda: psycopg2.connect(DB_URL, connect_timeout=15), log=log)
        flush_pending(conn, BUFFER_DIR, _flush_write, log=log)
        if have_rows:
            h, c = write_to_supabase(conn, result["data"], ts)
            log.info(f"Supabase 寫入: history={h}, current={c}")
            report_heartbeat(True, h, conn=conn)
        elif fetch_err:
            report_heartbeat(False, 0, fetch_err, conn=conn)
    except Exception as exc:
        log.error(f"DB 寫入失敗: {redact_secrets(exc)}")
        saved = None
        if have_rows:
            saved = save_batch(BUFFER_DIR, "ship_ais",
                               {"ts": ts.isoformat(), "records": result["data"]}, log=log)
        report_heartbeat(False, 0, f"DB: {redact_secrets(exc)}")
        if have_rows and saved is None:
            return 1  # buffer 也存不進去才算真的丟資料
    finally:
        if conn is not None:
            conn.close()

    return 0 if result is not None else 1


if __name__ == "__main__":
    sys.exit(main())
