"""國道看板文字回放資料包（freeway-cms/v1）：由 motc20 抓好的當天 CMS 抽樣檔建不可變日檔，合併 R2 index 後發布。

邏輯移植自 taipei-gis-analytics pipelines/transportation/freeway_cms_replay/build.py（契約 pulse-freeway-cms-day-v1／
index-v1）。**同一天、同一組輸入檔，日檔位元組與 analytics 版完全相同**（檔名 hash 一樣）；解析、格序、缺值規則、JSON
序列化都逐字照搬，不要順手整理。

與 analytics 版的差異（刻意，只影響記憶體與 I/O，不影響輸出）：
  - XML 用 iterparse 邊讀邊丟（一次只留一個看板元素），不整檔 fromstring。
  - 不把 144 格的完整解析結果全留著：每格只留 (Status, MessageStatus, 第一則有字的訊息, 有字訊息數) 並共用相同文字物件。
  - 輸入＝VM 本機 motc20 剛抓好的檔（DATA/freeway_motc20/YYYY/MM/DD/CMS/），不讀 S3 tar：tar 還含 VD，要整包從 S3 拉回，
    費錢又吃記憶體；本機檔在 motc20 抓完到 03:41 歸檔刪檔之間都在，每日自動產包剛好落在這段。已歸檔刪檔的歷史日子由種子處理。
  - 只寫 R2：日檔（immutable）→ index.json（唯一覆寫）；R2 沒有 index.json 時拒絕自己初始化（除非 --init），避免與種子搶寫。
  - 日檔不加 gzip／Content-Encoding（純 JSON；Cloudflare 對 application/json 自動壓縮）；與主 agent 種子假設一致。
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import re
import sys
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path

import motc20
import replay
import tisv_common as T

log = logging.getLogger("tisv.cms_replay")
SCHEMA_DAY = "pulse-freeway-cms-day-v1"
SCHEMA_INDEX = "pulse-freeway-cms-index-v1"
SLOT_MIN, SLOTS = 10, 144
NS = "{http://traffic.transportdata.tw/standard/traffic/schema/}"
TYPE_CODES = {"1": "行車時間", "7": "路況與施工", "6": "宣導與提醒"}
MIN_AVAILABLE_MB = 200          # 主機可用記憶體低於此值就跳過本輪（站主：主機只有 ~920 MB）
SOURCE_NOTE = "交通部高速公路局 交通資料庫 motc20 CMS"
TYPE_CODES_NOTE = "類別碼為高公局原始 Message/Type；官方代碼表未取得，名稱依內容歸納（6 也含少數壅塞提醒）"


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

class NotReady(Exception):
    """這天還不能產包（來源沒有、抓取沒完成…）：略過，不算失敗。"""


class LowMemory(Exception):
    pass


def available_mb(path: str = "/proc/meminfo") -> float | None:
    """MemAvailable（MB）；讀不到（非 Linux）回 None＝未知，照跑。"""
    try:
        for line in Path(path).read_text().splitlines():
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) / 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


def check_memory(path: str = "/proc/meminfo") -> None:
    mb = available_mb(path)
    if mb is not None and mb < MIN_AVAILABLE_MB:
        raise LowMemory(f"可用記憶體 {mb:.0f} MB < {MIN_AVAILABLE_MB} MB")


# ---------- 解析（逐字移植 analytics build.py；只把 fromstring 換成 iterparse）----------
def tx(el, tag):
    """子元素文字；不 trim。無此元素回 None。"""
    c = el.find(NS + tag)
    return None if c is None else (c.text if c.text is not None else "")


def _static_board(c):
    bid = tx(c, "CMSID")
    try:
        lon, lat = float(tx(c, "PositionLon")), float(tx(c, "PositionLat"))
    except (TypeError, ValueError):
        lon = lat = 0.0
    if not lon or not lat:   # 缺或 0,0：排除，不補座標
        return bid, None
    mile = tx(c, "LocationMile")
    mile_km = None
    m = re.match(r"^(\d+)K\+(\d+)$", mile or "")
    if m:
        mile_km = round(int(m.group(1)) + int(m.group(2)) / 1000, 3)
    sec = c.find(NS + "RoadSection")
    return bid, {
        "id": bid, "lon": lon, "lat": lat,
        "road": tx(c, "RoadName"), "road_id": tx(c, "RoadID"), "road_class": tx(c, "RoadClass"),
        "dir": tx(c, "RoadDirection"), "mile": mile, "mile_km": mile_km,
        "sec_start": tx(sec, "Start") if sec is not None else None,
        "sec_end": tx(sec, "End") if sec is not None else None,
        "authority": tx(c, "SubAuthorityCode"), "link_id": tx(c, "LinkID"), "location_type": tx(c, "LocationType"),
    }


def load_static(path):
    """回傳 (update_time, boards, excluded_zero)；boards 為 {id: dict}（座標有效者）。"""
    boards, excluded, upd = {}, [], None
    depth = 0
    with gzip.open(path, "rb") as f:
        for ev, el in ET.iterparse(f, events=("start", "end")):
            if ev == "start":
                depth += 1
                continue
            if el.tag == NS + "CMS":
                bid, b = _static_board(el)
                if b is None:
                    excluded.append({"id": bid, "reason": "zero_coord"})
                else:
                    boards[bid] = b
                el.clear()
            elif el.tag == NS + "UpdateTime" and depth == 2 and upd is None:   # root 的直接子元素（root.find 的語意）
                upd = el.text
            depth -= 1
    return upd, boards, excluded


def parse_live(path, pool: dict):
    """回傳 {board_id: (status, message_status, 第一則有字訊息 或 None, 有字訊息數)}。

    與 analytics parse_live＋「real＝Text 不是 None 且 strip 後非空」等價，但只留建格所需的最小內容；
    訊息 tuple 經 pool 共用同一物件（一天只有三千多種）。"""
    out = {}
    with gzip.open(path, "rb") as f:
        for _ev, c in ET.iterparse(f, events=("end",)):
            if c.tag != NS + "CMSLive":
                continue
            real, n = None, 0
            for m in c.iter(NS + "Message"):
                t = (tx(m, "Text"), tx(m, "Type"), tx(m, "Priority"))
                if t[0] is not None and t[0].strip() != "":
                    n += 1
                    if real is None:
                        real = pool.setdefault(t, t)
            st, mst = tx(c, "Status"), tx(c, "MessageStatus")
            out[tx(c, "CMSID")] = (sys.intern(st) if st is not None else None,
                                   sys.intern(mst) if mst is not None else None, real, n)
            c.clear()
    return out


def list_slots(raw: Path):
    """每個 10 分鐘桶取排序後第一個檔（與 motc20.pick_samples、analytics 同邏輯）。回傳 {slot: (HHMM, 檔名)}。"""
    by_slot = {}
    for n in sorted(p.name for p in raw.glob("CMSLive_*.xml.gz")):
        mm = re.match(r"CMSLive_(\d{2})(\d{2})\.xml\.gz", n)
        if not mm:
            continue
        s = (int(mm.group(1)) * 60 + int(mm.group(2))) // SLOT_MIN
        by_slot.setdefault(s, (mm.group(1) + mm.group(2), n))
    return by_slot


def build_day(day: str, raw: Path, now: datetime):
    """raw＝放 CMS_0000.xml.gz 與 CMSLive_HHMM.xml.gz 的目錄。回傳 (index entry, 日檔 bytes, 檔名 stem)。"""
    by_slot = list_slots(raw)
    slot_src = [by_slot[s][0] if s in by_slot else None for s in range(SLOTS)]
    static_update, static, excluded = load_static(raw / "CMS_0000.xml.gz")

    pool: dict = {}
    lives = {s: parse_live(raw / by_slot[s][1], pool) for s in sorted(by_slot)}
    live_ids, seen = [], set()
    for s in sorted(lives):
        for bid in lives[s]:
            if bid not in seen:
                seen.add(bid)
                live_ids.append(bid)
    # boards：動態檔出現過、且靜態有效座標者；依靜態檔順序
    in_live = set(live_ids)
    excluded_ids = {e["id"] for e in excluded}
    for bid in live_ids:
        if bid not in static and bid not in excluded_ids:
            excluded.append({"id": bid, "reason": "not_in_static"})
            excluded_ids.add(bid)
    excluded = [e for e in excluded if e["id"] in in_live]   # 只列「動態檔有出現」的被排除者
    boards = [b for bid, b in static.items() if bid in in_live]
    idx = {b["id"]: i for i, b in enumerate(boards)}

    texts, tindex = [], {}
    grid = [[-1] * SLOTS for _ in boards]
    status = {}
    multi = 0
    counts = {k: [0] * SLOTS for k in ("7", "1", "6", "other", "blank", "abnormal", "absent")}
    for s in range(SLOTS):
        if s not in lives:
            continue   # -1：沒有快照（slot_counts 不計入任何類，index 以 slots_missing 表示）
        live = lives[s]
        for bid, i in idx.items():
            rec = live.get(bid)
            if rec is None:
                grid[i][s] = -2
                counts["absent"][s] += 1
                continue
            st, mst, m, n_real = rec
            if st != "0":
                grid[i][s] = -3
                status.setdefault(str(i), {})[str(s)] = st if st is not None else ""
                counts["abnormal"][s] += 1
                continue
            if mst == "0" or m is None:
                grid[i][s] = -4
                counts["blank"][s] += 1
                continue
            if n_real > 1:
                multi += 1
            if m not in tindex:
                tindex[m] = len(texts)
                texts.append([m[0], m[1], m[2]])
            grid[i][s] = tindex[m]
            counts[m[1] if m[1] in ("7", "1", "6") else "other"][s] += 1
        lives[s] = None   # 這格用完就放掉

    date = f"{day[:4]}-{day[4:6]}-{day[6:]}"
    doc = {"schema": SCHEMA_DAY, "date": date, "slot_minutes": SLOT_MIN, "slots": SLOTS,
           "slot_src": slot_src, "static_update_time": static_update, "boards": boards, "excluded": excluded,
           "texts": texts, "grid": grid, "status": status, "slot_counts": counts, "multi_message_cells": multi}
    data = json.dumps(doc, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    h = hashlib.sha256(data).hexdigest()[:12]
    stem = f"{day}.{h}"
    present = sum(1 for x in slot_src if x)
    today = now.strftime("%Y%m%d")
    entry = {"date": date, "file": f"days/{stem}.json", "boards": len(boards), "slots_present": present,
             "slots_missing": SLOTS - present, "event_board_hours": round(sum(counts["7"]) * SLOT_MIN / 60, 4),
             "provisional": day >= today}
    return entry, data, stem


# ---------- 來源：motc20 本機目錄 ----------
def source_dir(c: dict, day: str) -> Path:
    return motc20.ddir(c, day) / "CMS"


def check_ready(c: dict, st: dict, day: str) -> Path:
    """該天 144 格都已抓完或確定缺檔（motc20 該日 complete）才回來源目錄；否則 NotReady。"""
    if st["done"].get(day) != "complete":
        raise NotReady(f"{day}: motc20 尚未完成（{st['done'].get(day)}）")
    man = T.load_json(motc20.ddir(c, day) / "manifest.json", {})
    if "CMS" in man.get("unavailable", []):
        raise NotReady(f"{day}: 來源沒有 CMS 資料夾")
    if not man.get("complete"):
        raise NotReady(f"{day}: manifest 未標 complete")
    if (man.get("interval_min") or {}).get("CMS") != SLOT_MIN:
        raise NotReady(f"{day}: CMS 抽樣間隔不是 {SLOT_MIN} 分鐘（{(man.get('interval_min') or {}).get('CMS')}），不產包")
    raw = source_dir(c, day)
    if not raw.is_dir():
        raise NotReady(f"{day}: 本機 CMS 目錄不在（已歸檔刪除？）")
    return raw


# ---------- index 合併與發布 ----------
def merge_index(remote: dict | None, built: list, now: datetime):
    """回傳 (新 index, 要上傳的 entry 列表, 是否有變)。同日同檔且 entry 相同＝略過；同日不同 hash＝換新檔。"""
    by_date = {d["date"]: d for d in (remote or {}).get("days", [])}
    uploads, changed = [], remote is None
    for e in built:
        old = by_date.get(e["date"])
        if old == e:
            continue
        if old is None or old.get("file") != e["file"]:
            uploads.append(e)
        by_date[e["date"]] = e
        changed = True
    idx = {"schema": SCHEMA_INDEX, "generated_at": now.isoformat(timespec="seconds"),
           "slot_minutes": SLOT_MIN, "slots_per_day": SLOTS, "time_zone": "Asia/Taipei",
           "source": SOURCE_NOTE, "type_codes": TYPE_CODES, "type_codes_note": TYPE_CODES_NOTE,
           "days": [by_date[k] for k in sorted(by_date)]}
    return idx, uploads, changed


def publish(r2, bucket: str, prefix: str, built: list, now: datetime, init: bool = False, dry_run: bool = False) -> dict:
    """built＝[(entry, data)]。先傳日檔、最後才寫 index。R2 沒有 index.json 且沒 --init → IndexUnavailable。"""
    remote = replay.r2_get_json(r2, bucket, prefix + "index.json")
    if remote is None and not init:
        raise replay.IndexUnavailable("R2 上沒有 freeway-cms index.json；首次請先種子（見 README），或明確加 --init 才從空開始")
    idx, uploads, changed = merge_index(remote, [e for e, _ in built], now)
    data_by_file = {e["file"]: d for e, d in built}
    uploaded = 0
    if not dry_run:
        for e in uploads:
            uploaded += replay._put_immutable(r2, bucket, prefix + e["file"], data_by_file[e["file"]], "application/json")
        if changed:
            r2.put_object(Bucket=bucket, Key=prefix + "index.json", ContentType="application/json; charset=utf-8",
                          CacheControl="public, max-age=300",
                          Body=json.dumps(idx, ensure_ascii=False, indent=1).encode("utf-8"))
    return {"built": len(built), "uploaded_files": uploaded, "index_written": bool(changed and not dry_run),
            "to_upload": [e["file"] for e in uploads], "days_in_index": len(idx["days"]),
            "last_date": idx["days"][-1]["date"] if idx["days"] else None}


def candidate_days(c: dict, st: dict) -> list:
    """本機仍有 CMS 目錄、且 motc20 標 complete 的日子（舊到新）。"""
    root = c["data"] / motc20.COLLECTOR
    out = []
    for p in sorted(root.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]")):
        day = "".join(p.parts[-3:])
        if st["done"].get(day) == "complete" and (p / "CMS").is_dir():
            out.append(day)
    return out


def run(c: dict, r2, st: dict, now: datetime, days: list, init: bool = False, dry_run: bool = False) -> dict:
    """建 days 這幾天的包並發布。回傳摘要（含 skipped：[(day, 原因)]）。呼叫端負責持有 motc20 鎖。"""
    check_memory()
    built, skipped = [], []
    for day in days:
        try:
            raw = check_ready(c, st, day)
        except NotReady as e:
            skipped.append((day, redact_secrets(e)))
            log.info(f"cms {day}: 略過 — {redact_secrets(e)}")
            continue
        entry, data, _stem = build_day(day, raw, now)
        log.info(f"cms {day}: boards={entry['boards']} missing={entry['slots_missing']} "
                 f"event_h={entry['event_board_hours']} {len(data)/1024:.0f} KB -> {entry['file']}")
        built.append((entry, data))
    s = publish(r2, os.environ.get("R2_BUCKET", ""), c["cms_r2_prefix"], built, now, init=init, dry_run=dry_run) if built else \
        {"built": 0, "uploaded_files": 0, "index_written": False, "to_upload": [], "days_in_index": None, "last_date": None}
    s["skipped"] = skipped
    return s
