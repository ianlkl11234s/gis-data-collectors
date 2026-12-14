"""道路挖掘 → live.road_excavation_spans（期間表）寫入邏輯（gis-platform migration 585）。

模型（設計書 §2.1）：
  * 一列＝一段施工的一個「內容版本」；內容沒變就不寫，開著的列 last_seen_at IS NULL。
  * 內容變了：舊列 last_seen_at ＝ 新列 first_seen_at（同一時間點交棒）。
  * 段消失（該單位本輪成功、清單裡沒有它）：last_seen_at ＝ 上一次成功看到它的時間（該單位前一次 last_ok_at）。
  * 核准訖日已過：關閉，last_seen_at ＝ 訖日 23:59:59+08（北市例外：來源仍列今日施工就照實保留）。
    過期段從一開始就不寫入（parse 階段已濾掉），所以「已過期」與「消失」在這裡是同一條路：
    開著的列這輪不在清單上 → 若 approved_end 已過就用訖日，否則用上次成功時間。
  * 抓取失敗：呼叫端不呼叫 write_unit，什麼都不動。
差異純函式 diff_unit() 不碰 DB，由測試直接驗；write_unit() 負責一個單位一個交易。
"""
from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from typing import Callable, Iterable

TZ = timezone(timedelta(hours=8))

INSERT_COLS = ["segment_id", "fetch_unit", "content_hash", "src", "case_id", "county", "district", "status",
               "pipe_group", "approved_start", "approved_end", "props", "geom", "anchor", "first_seen_at"]
INSERT_SQL = (f"INSERT INTO live.road_excavation_spans ({', '.join(INSERT_COLS)}) VALUES %s "
              "ON CONFLICT (segment_id) WHERE last_seen_at IS NULL DO NOTHING")
INSERT_TEMPLATE = ("(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"
                   "ST_SetSRID(ST_GeomFromGeoJSON(%s),4326),ST_SetSRID(ST_GeomFromGeoJSON(%s),4326),%s)")
CLOSE_SQL = ("UPDATE live.road_excavation_spans AS s SET last_seen_at = v.last_seen "
             "FROM json_to_recordset(%s::json) AS v(span_id bigint, last_seen timestamptz) "
             "WHERE s.span_id = v.span_id AND s.last_seen_at IS NULL AND v.last_seen >= s.first_seen_at")
OPEN_ROWS_SQL = ("SELECT span_id, segment_id, content_hash, approved_end, first_seen_at "
                 "FROM live.road_excavation_spans WHERE fetch_unit = %s AND last_seen_at IS NULL")
STATUS_UPSERT_SQL = (
    "INSERT INTO live.road_excavation_source_status AS t (fetch_unit, src, last_ok_at, interval_min, last_attempt_at, "
    "state, rows, source_last_modified, error_count, note) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
    "ON CONFLICT (fetch_unit) DO UPDATE SET src = EXCLUDED.src, last_ok_at = COALESCE(EXCLUDED.last_ok_at, t.last_ok_at), "
    "interval_min = EXCLUDED.interval_min, last_attempt_at = EXCLUDED.last_attempt_at, state = EXCLUDED.state, "
    "rows = COALESCE(EXCLUDED.rows, t.rows), "
    "source_last_modified = COALESCE(EXCLUDED.source_last_modified, t.source_last_modified), "
    "error_count = EXCLUDED.error_count, note = EXCLUDED.note")
LAST_OK_SQL = "SELECT fetch_unit, last_ok_at FROM live.road_excavation_source_status"


def _iso(dt: datetime) -> str:
    return dt.astimezone(TZ).isoformat(timespec="seconds")


def end_of_day(d: date | str) -> datetime:
    if isinstance(d, str):
        d = date.fromisoformat(d)
    return datetime(d.year, d.month, d.day, 23, 59, 59, tzinfo=TZ)


def diff_unit(open_rows: Iterable[dict], spans: list[dict], now: datetime, prev_ok: datetime | None,
              today: str, unit: str | None = None) -> tuple[list[dict], list[dict], dict]:
    """回 (inserts, closes, stats)。

    open_rows：DB 目前開著的列 [{span_id, segment_id, content_hash, approved_end, first_seen_at}]。
    spans：本輪該單位完整清單（已去重、已濾過期）。
    closes：[{span_id, last_seen}]。"""
    by_seg = {r["segment_id"]: r for r in open_rows}
    seen: set[str] = set()
    inserts: list[dict] = []
    closes: list[dict] = []
    st = {"new": 0, "changed": 0, "same": 0, "gone": 0, "expired_close": 0}
    for s in spans:
        seen.add(s["segment_id"])
        old = by_seg.get(s["segment_id"])
        if old is None:
            inserts.append(s)
            st["new"] += 1
        elif old["content_hash"] != s["content_hash"]:
            closes.append({"span_id": old["span_id"], "last_seen": _iso(now)})
            inserts.append(s)
            st["changed"] += 1
        else:
            st["same"] += 1
    for seg, old in by_seg.items():
        if seg in seen:
            continue
        end = old.get("approved_end")
        end_dt = end_of_day(end) if end else None
        # 北市例外：訖日已過但來源仍列「今日施工」（past_end=Y）屬實際施工，消失時用上次成功觀察時間，不回推到訖日
        if end and str(end) < today and unit != "tpe":
            last = end_dt
            st["expired_close"] += 1
        else:
            last = prev_ok or now
            st["gone"] += 1
        # 不可早於 first_seen_at（時間順序 CHECK）
        first = old.get("first_seen_at")
        if first is not None and last < first:
            last = first
        closes.append({"span_id": old["span_id"], "last_seen": _iso(last)})
    return inserts, closes, st


def insert_tuple(s: dict, unit: str, now: datetime) -> tuple:
    return (s["segment_id"], unit, s["content_hash"], s["src"], s["case_id"], s["county"], s.get("district"),
            s["status"], s["pipe_group"], s.get("approved_start"), s.get("approved_end"), s["props"],
            json.dumps(s["geometry"], separators=(",", ":")),
            json.dumps({"type": "Point", "coordinates": s["anchor"]}, separators=(",", ":")), _iso(now))


def fetch_open_rows(cur, unit: str) -> list[dict]:
    cur.execute(OPEN_ROWS_SQL, (unit,))
    return [dict(span_id=a, segment_id=b, content_hash=c, approved_end=d.isoformat() if d else None, first_seen_at=e)
            for a, b, c, d, e in cur.fetchall()]


def fetch_last_ok(cur) -> dict[str, datetime]:
    cur.execute(LAST_OK_SQL)
    return {u: t for u, t in cur.fetchall() if t is not None}


def write_unit(conn, unit: str, spans: list[dict], now: datetime, today: str, prev_ok: datetime | None,
               status_row: dict, execute_values: Callable, execute_json: Callable) -> dict:
    """一個抓取單位一個交易：先關舊列、再開新列、最後更新 source_status。回統計。"""
    with conn.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = '30s'")
        open_rows = fetch_open_rows(cur, unit)
        inserts, closes, st = diff_unit(open_rows, spans, now, prev_ok, today, unit)
        if closes:
            execute_json(cur, CLOSE_SQL, closes, page_size=500)
        if inserts:
            execute_values(cur, INSERT_SQL, [insert_tuple(s, unit, now) for s in inserts],
                           template=INSERT_TEMPLATE, page_size=300)
        cur.execute(STATUS_UPSERT_SQL, status_params(unit, status_row))
    conn.commit()
    st["inserted"] = len(inserts)
    st["closed"] = len(closes)
    return st


def status_params(unit: str, r: dict) -> tuple:
    return (unit, r["src"], r.get("last_ok_at"), r["interval_min"], r.get("last_attempt_at"), r.get("state", "ok"),
            r.get("rows"), r.get("source_last_modified"), r.get("error_count", 0), r.get("note"))


def write_status_only(conn, unit: str, status_row: dict) -> None:
    """抓取失敗或 HEAD 沒變：只更新 source_status，不動 spans。"""
    with conn.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = '30s'")
        cur.execute(STATUS_UPSERT_SQL, status_params(unit, status_row))
    conn.commit()


# 單位連續失敗超過 7 天：一次關閉其開著的列（last_seen ＝ last_ok_at），避免開著的列永遠不被清理
STALE_CLOSE_SQL = ("UPDATE live.road_excavation_spans SET last_seen_at = GREATEST(first_seen_at, %s) "
                   "WHERE fetch_unit = %s AND last_seen_at IS NULL")


def close_stale_unit(conn, unit: str, last_ok_at: datetime) -> int:
    with conn.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = '30s'")
        cur.execute(STALE_CLOSE_SQL, (last_ok_at, unit))
        n = cur.rowcount
    conn.commit()
    return n
