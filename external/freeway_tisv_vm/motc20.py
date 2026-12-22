"""路況標準 2.0（motc20）CMS 看板文字＋VD 偵測器逐車道：每日抽樣歸檔 S3，附回補。

來源（每日資料夾，原樣 .xml.gz 不改）：
  history/motc20/CMS/{YYYYMMDD}/CMSLive_{HHMM}.xml.gz  每 2 分一檔；靜態 CMS_0000.xml.gz（當日 23:05 寫入）
  history/motc20/VD/{YYYYMMDD}/VDLive_{HHMM}.xml.gz    每分鐘一檔；靜態 VD_0000.xml.gz
實際有哪些檔先抓目錄頁解析，不假設分鐘存在。抽樣：每個「間隔分鐘」的桶取目錄裡該桶第一個存在的檔。
本機：DATA/freeway_motc20/YYYY/MM/DD/{CMS,VD}/<原檔名>＋manifest.json
歸檔：s3://<bucket>/freeway_motc20/archives/YYYY-MM-DD.tar.gz（成員為原樣 .xml.gz）
"""
from __future__ import annotations

import logging
import re
import shutil
from datetime import datetime, timedelta

import tisv_common as T
import tdcs

log = logging.getLogger("tisv.motc20")
COLLECTOR = "freeway_motc20"
SOURCES = {"CMS": "CMSLive", "VD": "VDLive"}   # 資料夾 → 即時檔前綴；靜態檔前綴 = 資料夾名


def pick_samples(names, live_prefix: str, interval_min: int) -> list:
    """每個 interval_min 分鐘的桶取第一個存在的 {live_prefix}_{HHMM}.xml.gz；回傳排序後的檔名。"""
    rx = re.compile(rf"^{live_prefix}_(\d{{2}})(\d{{2}})\.xml\.gz$")
    first = {}
    for n in sorted(names):
        m = rx.match(n)
        if not m:
            continue
        minute = int(m.group(1)) * 60 + int(m.group(2))
        first.setdefault(minute // interval_min, n)
    return [first[k] for k in sorted(first)]


def static_files(names, folder: str) -> list:
    rx = re.compile(rf"^{folder}_\d{{4}}\.xml\.gz$")
    return sorted(n for n in names if rx.match(n))


def ddir(c, day):
    return T.day_dir(c, COLLECTOR, day)


def state_path(c):
    return c["state"] / "motc20_state.json"


def load_state(c) -> dict:
    st = T.load_json(state_path(c), {})
    st.setdefault("done", {})       # day -> "complete" | "empty" | "incomplete"（incomplete 會重試、不歸檔）
    st.setdefault("archived", {})   # day -> s3 key
    return st


def fetch_day(client, c: dict, day: str, now: datetime) -> str:
    """抓一天。回傳 complete／empty。中斷可續跑（已存在的檔不重抓，寫檔 tmp＋rename）。"""
    d = ddir(c, day)
    mpath = d / "manifest.json"
    man = T.load_json(mpath, {"date": day, "files": {}, "missing": [], "unavailable": []})
    plan = {}
    intervals = {"CMS": c["motc20_cms_interval"], "VD": c["motc20_vd_interval"]}
    for folder, live in SOURCES.items():
        code, body, _ = client.get(f"{T.MOTC20_URL}/{folder}/{day}/")
        if code == 404:
            if folder not in man["unavailable"]:
                man["unavailable"].append(folder)
            continue
        if folder in man["unavailable"]:   # 先前 404、這次目錄頁回來了：清掉過期標記（否則 cms_replay 會誤判無 CMS）
            man["unavailable"].remove(folder)
        names = T.parse_index(body.decode("utf-8", "replace")).keys()
        plan[folder] = pick_samples(names, live, intervals[folder]) + static_files(names, folder)
        man.setdefault("interval_min", {})[folder] = intervals[folder]
    if not plan:
        T.save_json(mpath, man)
        return "empty"
    got = 0
    failed = []   # 目錄頁列了、下載卻 404 的檔：這一天不算完整，留著下次重試
    try:
        for folder, files in plan.items():
            for name in files:
                dest = d / folder / name
                if dest.exists() and dest.stat().st_size > 0:
                    man["files"][f"{folder}/{name}"] = {"bytes": dest.stat().st_size}
                    continue
                code, _, hdr = client.get(f"{T.MOTC20_URL}/{folder}/{day}/{name}", timeout=120, dest=dest, compress="none")
                key = f"{folder}/{name}"
                if code == 404:
                    failed.append(key)
                    continue
                man["files"][key] = {"bytes": dest.stat().st_size, "last_modified": hdr.get("Last-Modified")}
                got += 1
                if got % 50 == 0:
                    T.save_json(mpath, man)
    finally:
        man["fetched_at"] = now.isoformat(timespec="seconds")
        T.save_json(mpath, man)
    man["missing"] = failed
    if failed:
        man["complete"] = False
        T.save_json(mpath, man)
        log.warning(f"motc20 {day}: {len(failed)} 個目錄頁列出的檔下載 404，標為 incomplete（下次重試、不歸檔）")
        return "incomplete"
    man["complete"] = True
    T.save_json(mpath, man)
    return "complete"


def run_days(client, c: dict, days: list, st: dict, now: datetime, s3=None, archive_each: bool = False) -> dict:
    res = {"complete": 0, "empty": 0, "incomplete": 0, "skipped": 0, "failed": 0}
    for day in days:
        if st["done"].get(day, "incomplete") != "incomplete" or day in st["archived"]:
            res["skipped"] += 1
            continue
        if s3 is not None and c["bucket"] and T.head_size(s3, c["bucket"], s3_key(day)) is not None:
            st["archived"][day] = s3_key(day)
            T.save_json(state_path(c), st)
            res["skipped"] += 1
            continue
        r = fetch_day(client, c, day, now)
        st["done"][day] = r
        T.save_json(state_path(c), st)
        res[r] += 1
        log.info(f"motc20 {day}: {r}")
        if archive_each and r == "complete" and s3 is not None:
            try:
                archive_day(s3, c, st, day, now, keep_days=0)
            except Exception as e:  # noqa: BLE001
                log.error(f"motc20 {day}: 歸檔失敗 — {e}")
                res["failed"] += 1
    return res


def s3_key(day: str) -> str:
    return f"freeway_motc20/archives/{day[:4]}-{day[4:6]}-{day[6:]}.tar.gz"


def archive_day(s3, c: dict, st: dict, day: str, now: datetime, keep_days: int = 0) -> str:
    d = ddir(c, day)
    files = [(f, f.relative_to(d).as_posix()) for f in sorted(d.rglob("*"))
             if f.is_file() and not f.name.endswith(".part")]
    key = s3_key(day)
    size = tdcs.upload_verified(s3, c, key, files, gz=True)
    st["archived"][day] = key
    T.save_json(state_path(c), st)
    if (now - T.parse_day(day)).days >= keep_days:
        shutil.rmtree(d, ignore_errors=True)
    return f"{day}: 上傳 → {key}（{size:,} bytes）"


def archive_pass(s3, c: dict, st: dict, now: datetime) -> dict:
    """本機所有 complete 的日子（不限回掃天數）。empty 日不歸檔、直接刪空目錄。"""
    res = {"archived": 0, "failed": 0}
    root = c["data"] / COLLECTOR
    for p in sorted(root.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]")):
        day = "".join(p.parts[-3:])
        if st["done"].get(day) == "empty":
            shutil.rmtree(p, ignore_errors=True)
            continue
        if day in st["archived"] or st["done"].get(day) != "complete":
            continue
        try:
            log.info(archive_day(s3, c, st, day, now))
            res["archived"] += 1
        except Exception as e:  # noqa: BLE001
            log.error(f"motc20 {day}: 歸檔失敗 — {type(e).__name__}: {e}")
            res["failed"] += 1
    return res


def daily_days(c: dict, st: dict, now: datetime) -> list:
    """昨天；上次完成之後漏掉的日子一併補（最多 MOTC20_CATCHUP_DAYS 天，舊到新）。"""
    yesterday = now - timedelta(days=1)
    known = sorted({d for d, r in st["done"].items() if r != "incomplete"} | set(st["archived"]))
    if not known:   # 全是 incomplete：仍以最後嘗試過的日子當 catch-up 錨點，之後沒排到的日子才不會被漏掉
        known = sorted(st["done"])
    start = T.parse_day(known[-1]) + timedelta(days=1) if known else yesterday
    start = max(start, yesterday - timedelta(days=c["motc20_catchup_days"] - 1))
    out, d = [], start
    while d.date() <= yesterday.date():
        out.append(T.day_str(d))
        d += timedelta(days=1)
    window = T.day_str(yesterday - timedelta(days=c["motc20_catchup_days"] - 1))
    retry = [x for x, r in st["done"].items() if r == "incomplete" and x >= window and x not in out]
    return sorted(out + retry)


def backfill_days(start: str, end: str) -> list:
    a, b = datetime.strptime(start, "%Y-%m-%d"), datetime.strptime(end, "%Y-%m-%d")
    return [(a + timedelta(days=i)).strftime("%Y%m%d") for i in range((b - a).days + 1)]
