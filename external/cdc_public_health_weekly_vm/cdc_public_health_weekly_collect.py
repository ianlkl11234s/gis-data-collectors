#!/usr/bin/env python3
"""cdc_public_health_weekly 單檔 collector — HiCloud VM 專用版（疾管署公衛週報）。

跟主 repo (data-collectors/collectors/cdc_public_health_weekly.py) 完全一致的 schema：
  ┌── Supabase ──────────────────────────────────
  │  table   : live.public_health_weekly
  │  UNIQUE  : (disease_code, iso_year, iso_week, county_code,
  │             township_code, age_group, gender, is_imported)
  │  conflict: DO UPDATE（CDC 會回修，見 write_to_supabase）
  └─────────────────────────────────────────────

3 個 dataset：
  - rods-influenza               RODS_Influenza_like_illness.csv       類流感急診
  - aagstable-weekly-dengue      Weekly_Age_County_Gender_061.csv      登革熱週確診（到鄉鎮）
  - rods-enteroviral-infection   RODS_EnteroviralInfection.csv         腸病毒急診

排程：每週四 11:00 抓一次（CDC 約 10:00 發布上週資料）。
歸檔：快照存完整 data，archive_cdc_public_health_weekly.py 每日 03:20 把隔天以前的
      日期目錄打包上 S3 cdc_public_health_weekly/archives/YYYY-MM-DD.tar.gz。
過濾：只寫週起日在近 KEEP_DAYS 天內的週（預設 60；gis-platform 544：原始表只留 60 天，
      去年同週比較改讀永久週彙總）。舊版保留近 2 年會把已清掉的週每週四寫回。
DB 寫入失敗 → 存 <DATA_DIR>/buffer/*.json，下輪開頭自動補寫（vm_buffer.py；
週跑型 → buffer 保留 30 天，預設 3 天必過期）。

⚠ 為什麼走外部：Zeabur 出口 IP 連 od.cdc.gov.tw timeout（IP 段被擋；本檔 commit 訊息有實證）。
⚠ od.cdc.gov.tw 憑證缺 SKI → verify=False 必開。
"""
from __future__ import annotations

import csv
import io
import json
import logging
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import requests
import urllib3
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

DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/lib/cdc-public-health/data"))
BUFFER_DIR = DATA_DIR / "buffer"  # DB 寫入失敗的暫存區（vm_buffer）
BUFFER_MAX_AGE_DAYS = 30  # 週跑一次，預設 3 天必過期 → 拉長到 30 天
KEEP_DAYS = int(os.environ.get("KEEP_DAYS", "60"))

TAIPEI_TZ = timezone(timedelta(hours=8))
HTTP_TIMEOUT = (15, 60)

# CDC 同 NHI 憑證缺 SKI
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

DATASETS = [
    {"disease_code": "influenza",
     "filename": "RODS_Influenza_like_illness.csv",
     "dataset_id": "rods-influenza",
     "kind": "rods"},
    {"disease_code": "dengue",
     "filename": "Weekly_Age_County_Gender_061.csv",
     "dataset_id": "aagstable-weekly-dengue",
     "kind": "dengue"},
    {"disease_code": "enterovirus",
     "filename": "RODS_EnteroviralInfection.csv",
     "dataset_id": "rods-enteroviral-infection",
     "kind": "rods"},
]
CDC_CSV_BASE = "https://od.cdc.gov.tw/eic"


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

def iso_week_monday(iso_year: int, iso_week: int) -> date:
    """ISO 年週的週一（純日期算術，不因週 53 不存在而失敗）；與 gis-platform 544 的 SQL 公式一致。"""
    jan4 = date(iso_year, 1, 4)
    return jan4 - timedelta(days=jan4.isoweekday() - 1) + timedelta(weeks=iso_week - 1)

SESSION = requests.Session()
SESSION.verify = False
# 每週四才跑一次：單次逾時／5xx 不能丟掉一週，加有界重試（用完仍失敗照常 raise → 該疾病標 error、結束碼非 0）
SESSION.mount("https://", requests.adapters.HTTPAdapter(max_retries=urllib3.util.retry.Retry(
    total=3, backoff_factor=5, status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",))))
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (compatible; TaipeiGISBot/1.0; +https://github.com/)",
    "Accept": "text/csv, application/csv, */*",
})


# ────────────────────────────────────────────────────────────────────
# Helpers
# ────────────────────────────────────────────────────────────────────
def _num(v):
    try:
        if v is None or v == "" or v == "-":
            return None
        return float(str(v).strip())
    except (TypeError, ValueError):
        return None


def _int(v):
    f = _num(v)
    return int(f) if f is not None else None


def _bool(v):
    if v is None or v == "":
        return None
    s = str(v).strip()
    if s in ("1", "Y", "y", "是", "true", "True"):
        return True
    if s in ("0", "N", "n", "否", "false", "False"):
        return False
    return None


def _norm(row: dict, *keys: str):
    for k in keys:
        v = row.get(k)
        if v is not None and str(v).strip() not in ("", "-"):
            return str(v).strip()
    return None


def parse_rods(row, disease_code, dataset_id):
    year = _int(_norm(row, "年", "Year"))
    week = _int(_norm(row, "週", "Week"))
    cnt  = _num(_norm(row, "類流感急診就診人次", "腸病毒急診就診人次", "就診數"))
    if not year or not week or cnt is None:
        return None
    return {
        "disease_code":   disease_code,
        "iso_year":       year,
        "iso_week":       week,
        "county_code":    _norm(row, "縣市別代碼", "縣市碼") or "",
        "county_name":    _norm(row, "縣市", "County"),
        "township_code":  "",
        "township_name":  None,
        "age_group":      _norm(row, "年齡別", "年齡") or "",
        "gender":         "",
        "is_imported":    None,
        "metric_value":   cnt,
        "source_dataset": dataset_id,
    }


def parse_dengue(row, disease_code, dataset_id):
    year = _int(_norm(row, "發病年份", "年"))
    week = _int(_norm(row, "發病週別", "週"))
    cnt  = _num(_norm(row, "確定病例數", "病例數"))
    if not year or not week or cnt is None:
        return None
    return {
        "disease_code":   disease_code,
        "iso_year":       year,
        "iso_week":       week,
        "county_code":    _norm(row, "縣市別代碼", "縣市碼") or "",
        "county_name":    _norm(row, "縣市", "County"),
        "township_code":  _norm(row, "鄉鎮別代碼", "鄉鎮碼") or "",
        "township_name":  _norm(row, "鄉鎮", "Township"),
        "age_group":      _norm(row, "年齡層", "年齡") or "",
        "gender":         _norm(row, "性別") or "",
        "is_imported":    _bool(_norm(row, "是否為境外移入", "境外")),
        "metric_value":   cnt,
        "source_dataset": dataset_id,
    }


# ────────────────────────────────────────────────────────────────────
# Fetch + parse
# ────────────────────────────────────────────────────────────────────
REQUIRED_COLUMNS = {
    "rods": {
        "年": ("年", "Year"),
        "週": ("週", "Week"),
        "就診人次": ("類流感急診就診人次", "腸病毒急診就診人次", "就診數"),
    },
    "dengue": {
        "發病年份": ("發病年份", "年"),
        "發病週別": ("發病週別", "週"),
        "確定病例數": ("確定病例數", "病例數"),
    },
}


def disabled_diseases() -> set[str]:
    """CDC_PUBLIC_HEALTH_WEEKLY_DISABLED=dengue,... 停用個別疾病（預設空＝全啟用）"""
    raw = os.environ.get("CDC_PUBLIC_HEALTH_WEEKLY_DISABLED", "")
    return {x.strip() for x in raw.split(",") if x.strip()}


def fetch_dataset(ds: dict, cutoff: date, log: logging.Logger) -> list[dict]:
    """抓 + 解析單一疾病。HTTP 非 2xx / 空檔 / 全列解析失敗（格式改變）一律 raise。"""
    url = f"{CDC_CSV_BASE}/{ds['filename']}"
    resp = SESSION.get(url, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    text = resp.content.decode("utf-8-sig", errors="replace")
    all_rows = list(csv.DictReader(io.StringIO(text)))
    if not all_rows:
        raise ValueError("CSV 解析 0 列（空檔或上游下架頁面）")
    header = set(all_rows[0].keys())
    missing = [name for name, aliases in REQUIRED_COLUMNS[ds["kind"]].items()
               if not header & set(aliases)]
    parser = parse_dengue if ds["kind"] == "dengue" else parse_rods
    parsed = [n for n in (parser(r, ds["disease_code"], ds["dataset_id"]) for r in all_rows) if n]
    if not parsed:
        raise ValueError(
            f"{len(all_rows)} 列全部解析失敗（格式疑似改變）；缺必要欄位: {missing or '無（值格式異常）'}；"
            f"表頭: {sorted(header)[:12]}")
    out = [n for n in parsed if iso_week_monday(n["iso_year"], n["iso_week"]) >= cutoff]
    log.info(f"{ds['disease_code']}: {len(out)} 筆（週起日 >= {cutoff}）")
    return out


# ────────────────────────────────────────────────────────────────────
# Snapshot + Supabase write
# ────────────────────────────────────────────────────────────────────
def save_snapshot(result: dict, ts: datetime) -> Path:
    """存完整快照（含全部 data）；archive_cdc_public_health_weekly.py 隔天打包上 S3。

    2026-11-07 前只存 50 列 sample，S3 等於沒有這張表的原始資料（缺口盤點 #9）。
    全量約 1.3 萬列、數 MB，每週一份。
    """
    date_dir = DATA_DIR / "cdc_public_health_weekly" / ts.strftime("%Y/%m/%d")
    date_dir.mkdir(parents=True, exist_ok=True)
    fp = date_dir / f"cdc_public_health_weekly_{ts.strftime('%H%M')}.json"
    with open(fp, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, default=str)
    return fp


TABLE = "live.public_health_weekly"
COLUMNS = [
    "disease_code", "iso_year", "iso_week",
    "county_code", "county_name", "township_code", "township_name",
    "age_group", "gender", "is_imported",
    "metric_value", "source_dataset", "collected_at",
]
CONFLICT_KEY = (
    "(disease_code, iso_year, iso_week, county_code, township_code, "
    "age_group, gender, is_imported)"
)
# 衝突時要更新的欄位 = COLUMNS 扣掉 key 欄位
_KEY_COLS = {
    "disease_code", "iso_year", "iso_week", "county_code",
    "township_code", "age_group", "gender", "is_imported",
}
UPDATE_COLUMNS = [c for c in COLUMNS if c not in _KEY_COLS]


def write_to_supabase(conn, records: list[dict], ts: datetime) -> int:
    if not records:
        return 0
    rows = []
    for r in records:
        rows.append((
            r["disease_code"], r["iso_year"], r["iso_week"],
            r["county_code"], r["county_name"],
            r["township_code"], r["township_name"],
            r["age_group"], r["gender"], r["is_imported"],
            r["metric_value"], r["source_dataset"], ts.isoformat(),
        ))
    # ⚠️ 2026-08-21 由 DO NOTHING 改成 DO UPDATE，理由同 SSOT
    # （storage/supabase_tables.py 的 cdc_public_health_weekly 註解）：
    # CDC 會回修數字，DO NOTHING 會讓數值凍在第一次抓到的未修訂值。
    # key 欄位不更新，只更新名稱 / 數值 / 來源 / 收集時間。
    sql = (
        f"INSERT INTO {TABLE} ({','.join(COLUMNS)}) VALUES %s "
        f"ON CONFLICT {CONFLICT_KEY} DO UPDATE SET "
        f"{','.join(f'{c}=EXCLUDED.{c}' for c in UPDATE_COLUMNS)}"
    )
    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=1000)
        inserted = cur.rowcount
    conn.commit()
    return inserted if inserted >= 0 else len(rows)


def _flush_write(conn, payload: dict) -> None:
    """flush_pending 用：還原 buffer payload → 走同一條寫入路徑"""
    write_to_supabase(conn, payload["records"], datetime.fromisoformat(payload["ts"]))


# ────────────────────────────────────────────────────────────────────
# Heartbeat — best-effort，寫 metadata.collector_status（同 immigration_apis_airport）
# 成功只在「本輪 DB 寫入成功」後回報（用同一條連線）；失敗路徑另開短連線，
# DB 斷線時心跳本身也會失敗，只記 warning、不影響主流程。
# ────────────────────────────────────────────────────────────────────
COLLECTOR_NAME = "cdc_public_health_weekly"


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
        logging.warning(f"heartbeat 失敗（不影響主流程）: {exc}")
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
    log = logging.getLogger("cdc_public_health_weekly")
    ts = datetime.now(TAIPEI_TZ)
    cutoff = ts.date() - timedelta(days=KEEP_DAYS)

    all_records: list[dict] = []
    stats: dict[str, dict] = {}
    disabled = disabled_diseases()
    for ds in DATASETS:
        code = ds["disease_code"]
        if code in disabled:
            stats[code] = {"status": "disabled"}
            log.info(f"{code}: 已停用（CDC_PUBLIC_HEALTH_WEEKLY_DISABLED）")
            continue
        try:
            rows = fetch_dataset(ds, cutoff, log)
            all_records.extend(rows)
            stats[code] = {"status": "ok", "rows": len(rows)}
        except Exception as e:
            # 失敗標 error，不記 0 筆；其他疾病好資料照寫，最後以結束碼非 0 告警
            stats[code] = {"status": "error", "error": f"{type(e).__name__}: {redact_secrets(e)[:200]}"}
            log.error(f"{code}: 失敗 {type(e).__name__}: {e}")
    failed = sorted(k for k, v in stats.items() if v["status"] == "error")
    enabled = [k for k, v in stats.items() if v["status"] != "disabled"]
    if enabled and not failed and not all_records:
        # 啟用的來源全部「成功」卻沒有任何保留列（cutoff 後全空／上游只剩舊資料）：視為失敗，不當成正常
        for k in enabled:
            stats[k] = {**stats[k], "status": "error", "error": "no retained rows after cutoff"}
        failed = sorted(enabled)
        log.error(f"啟用的來源全部 0 筆保留列（cutoff={cutoff}）：{failed}")

    # DB：連線 retry → 先補寫積壓 buffer → 寫本輪；寫入失敗存 buffer 不丟資料
    inserted = 0
    if all_records or has_pending(BUFFER_DIR):
        conn = None
        try:
            conn = connect_with_retry(
                lambda: psycopg2.connect(DB_URL, connect_timeout=15), log=log)
            flush_pending(conn, BUFFER_DIR, _flush_write, log=log,
                          max_age_days=BUFFER_MAX_AGE_DAYS)
            inserted = write_to_supabase(conn, all_records, ts)
            log.info(f"✓ DB 寫入 {inserted} 筆（總候選 {len(all_records)}）")
            if all_records:
                # 部分疾病失敗、其他寫入成功 → 仍算成功，失敗清單寫進 last_error（同 immigration）
                report_heartbeat(True, len(all_records),
                                 f"diseases failed: {','.join(failed)}" if failed else None, conn=conn)
        except Exception as e:
            log.error(f"DB 寫入失敗: {e}")
            if all_records:
                save_batch(BUFFER_DIR, "cdc_public_health_weekly",
                           {"ts": ts.isoformat(), "records": all_records}, log=log)
            report_heartbeat(False, 0, f"DB: {e}")
        finally:
            if conn is not None:
                conn.close()
    if not all_records and failed:
        report_heartbeat(False, 0, f"diseases failed: {','.join(failed)}")

    result = {
        "fetch_time": ts.isoformat(),
        "total": len(all_records),
        "inserted": inserted,
        "per_disease": stats,
        "failed": failed,
        "data": all_records,
    }
    snap = save_snapshot(result, ts)
    log.info(f"snapshot: {snap}")
    if failed:
        log.error(f"✗ 本輪失敗疾病: {failed}（好資料已照寫）→ exit 1")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
