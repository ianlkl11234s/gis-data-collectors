"""TDCS 六表 M03A～M08A：每日抓取、完整性判斷、歸檔 S3。

本機布局（照 health_report 的滯留檢查：<root>/<collector>/YYYY/MM/DD）：
  DATA/freeway_tdcs/YYYY/MM/DD/<P>/{realtime,revised}/TDCS_<P>_<D>_<hhmmss>.csv.gz   （M06A 預設 .csv.xz）
  DATA/freeway_tdcs/YYYY/MM/DD/<P>/manifest.json   逐檔 Last-Modified／ETag／大小／版別
  DATA/freeway_tdcs/YYYY/MM/DD/<P>/tar/<P>_<D>.tar.gz  官方打包（資料日 +30 天以上才試）
狀態（刪本機檔後仍在）：STATE/tdcs_state.json 的 fetch／archived／replay_published。

歸檔：
  M03A、M04A、M05A、M07A、M08A → s3://<bucket>/freeway_tdcs/archives/YYYY-MM-DD.tar.gz（一天一包含五表）
  M06A（站主 12-02 決定另包）    → s3://<bucket>/freeway_tdcs_m06a/archives/YYYY-MM-DD.tar（成員已壓縮，外層不再壓）
S3 已有同名物件不覆寫（本機保留，等滯留告警）；上傳後 head_object 大小一致才刪本機。
「完整」才歸檔（見 product_final）；不完整的日子留本機讓告警響，不自動湊數。
"""
from __future__ import annotations

import gzip
import logging
import os
import shutil
import tarfile
from datetime import datetime, timedelta
from pathlib import Path

import tisv_common as T

log = logging.getLogger("tisv.tdcs")
COLLECTOR = "freeway_tdcs"
M06A_COLLECTOR = "freeway_tdcs_m06a"
TAR_MIN_AGE_DAYS = 30
UNAVAILABLE_RECHECK_H = 20
GROUP_MAIN = ("M03A", "M04A", "M05A", "M07A", "M08A")


class ArchiveExists(Exception):
    pass


def expected_keys(product: str) -> list:
    if product in T.HOURLY:
        return [f"{h:02d}0000" for h in range(24)]
    return [f"{h:02d}{m:02d}00" for h in range(24) for m in range(0, 60, 5)]


def ext_for(c: dict, product: str) -> str:
    return "csv.xz" if product == "M06A" and c["m06a_xz"] else "csv.gz"


def pdir(c: dict, product: str, day: str) -> Path:
    return T.day_dir(c, COLLECTOR, day) / product


def tar_path(c: dict, product: str, day: str) -> Path:
    return pdir(c, product, day) / "tar" / f"{product}_{day}.tar.gz"


def state_path(c: dict) -> Path:
    return c["state"] / "tdcs_state.json"


def load_state(c: dict) -> dict:
    st = T.load_json(state_path(c), {})
    for k in ("fetch", "archived", "replay_published"):
        st.setdefault(k, {})
    return st


def save_state(c: dict, st: dict) -> None:
    T.save_json(state_path(c), st)


# ---------- 完整性 ----------
def product_final(man: dict, product: str, day: str, now: datetime) -> bool:
    """該產品該日是否已定稿（可歸檔）。

    條件：資料日 +5 天已過；目錄頁是在更新版覆寫之後（D+REVISION_DAYS 再 +5 小時）才看的；
    且每一格要嘛有更新版，要嘛「該小時夾已被覆寫（mtime >= D+REVISION_DAYS）而這一格 404」（官方就是沒有）；
    小時夾根本不存在的格視為官方沒有。完全沒有任何更新版檔案 → 不算定稿。
    """
    d0 = T.parse_day(day)
    rev = d0 + timedelta(days=T.REVISION_DAYS[product])
    if now < d0 + timedelta(days=T.FINAL_AGE_DAYS):
        return False
    checked = man.get("index_checked_at")
    if not checked or datetime.fromisoformat(checked) < rev + timedelta(hours=5):
        return False
    files, hours = man.get("files", {}), man.get("hour_folder_mtime", {})
    any_revised = False
    for key in expected_keys(product):
        have = files.get(key, {})
        if T.REVISED in have:
            any_revised = True
            continue
        hmt = hours.get(key[:2])
        if hmt is None:
            continue
        # 404 只在「官方已覆寫更新版之後」才算數：missing_at 與小時夾 mtime 都要晚於覆寫時點
        if "missing_at" in have and datetime.fromisoformat(have["missing_at"]) >= rev + timedelta(hours=5) \
                and datetime.fromisoformat(hmt) >= rev:
            continue
        return False
    return any_revised


def day_final(c: dict, day: str, products, st: dict, now: datetime) -> bool:
    for p in products:
        fs = st["fetch"].get(p, {}).get(day, {})
        if fs.get("status") == "tar":
            continue
        if fs.get("status") != "folder":
            return False
        man = T.load_json(pdir(c, p, day) / "manifest.json", {})
        if not product_final(man, p, day, now):
            return False
    return True


# ---------- 抓取 ----------
def fetch_day(client, c: dict, product: str, day: str, st: dict, now: datetime) -> str:
    fst = st["fetch"].setdefault(product, {})
    d0 = T.parse_day(day)
    stamp = now.isoformat(timespec="seconds")
    if tar_path(c, product, day).exists():
        fst[day] = {"status": "tar", "checked_at": stamp}
        return "tar(已有)"
    prev = fst.get(day, {})
    if prev.get("status") == "unavailable":
        age_h = (now - datetime.fromisoformat(prev["checked_at"])).total_seconds() / 3600
        if age_h < UNAVAILABLE_RECHECK_H:
            return "unavailable(略過複查)"
    tried_tar = False
    if (now - d0).days >= TAR_MIN_AGE_DAYS:
        tried_tar = True
        tp = tar_path(c, product, day)
        code, _, _ = client.get(f"{T.TDCS_URL}/{product}/{product}_{day}.tar.gz", timeout=300, dest=tp, compress="none")
        if code == 200:
            fst[day] = {"status": "tar", "bytes": tp.stat().st_size, "checked_at": stamp}
            return f"tar {tp.stat().st_size / 1e6:.1f}MB"
    code, body, _ = client.get(f"{T.TDCS_URL}/{product}/{day}/")
    if code == 404:
        fst[day] = {"status": "unavailable", "tried_tar": tried_tar, "checked_at": stamp}
        return "unavailable(tar 與資料夾皆 404)"
    hours = T.parse_index(body.decode("utf-8", "replace"))
    mpath = pdir(c, product, day) / "manifest.json"
    man = T.load_json(mpath, {"product": product, "date": day, "files": {}})
    files = man["files"]
    ext = ext_for(c, product)
    comp = "xz" if ext.endswith("xz") else "gz"
    got = skipped = missing = 0
    step = 60 if product in T.HOURLY else 5
    try:
        for hh in range(24):
            hmt = hours.get(f"{hh:02d}/")
            if hmt is None:
                continue
            hour_revised = hmt.date() >= (d0 + timedelta(days=2)).date()
            for mm in range(0, 60, step):
                key = f"{hh:02d}{mm:02d}00"
                file_ts = d0 + timedelta(hours=hh, minutes=mm)
                if file_ts + timedelta(minutes=4) > now:
                    continue
                have = files.setdefault(key, {})
                if T.REVISED in have or (T.REALTIME in have and not hour_revised):
                    skipped += 1
                    continue
                if "missing_at" in have and not hour_revised and \
                        (now - datetime.fromisoformat(have["missing_at"])).total_seconds() < 6 * 3600:
                    continue
                name = f"TDCS_{product}_{day}_{key}.csv"
                url = f"{T.TDCS_URL}/{product}/{day}/{hh:02d}/{name}"
                tmp_dest = pdir(c, product, day) / "_incoming" / f"{name}.{ext.split('.')[-1]}"
                code, _, hdr = client.get(url, timeout=300, dest=tmp_dest, compress=comp)
                if code == 404:
                    have["missing_at"] = stamp
                    missing += 1
                    continue
                ed, lm = T.edition_of(product, hdr.get("Last-Modified"), file_ts)
                if ed is None:
                    ed = T.REVISED if hour_revised else T.REALTIME
                out = pdir(c, product, day) / ed / f"{name[:-4]}.{ext}"
                out.parent.mkdir(parents=True, exist_ok=True)
                tmp_dest.replace(out)
                have[ed] = {"bytes": out.stat().st_size, "last_modified": lm.isoformat(timespec="seconds") if lm else None,
                            "etag": hdr.get("ETag"), "fetched_at": stamp}
                have.pop("missing_at", None)
                got += 1
                if got % 24 == 0:
                    T.save_json(mpath, man)
        man["index_checked_at"] = stamp   # 只有整輪跑完才更新；中途失敗不能讓「看過目錄頁」變成定稿依據
    finally:
        man["hour_folder_mtime"] = {k.rstrip("/"): v.isoformat(timespec="minutes") for k, v in sorted(hours.items())}
        T.save_json(mpath, man)
        shutil.rmtree(pdir(c, product, day) / "_incoming", ignore_errors=True)
    n_rev = sum(1 for f in files.values() if T.REVISED in f)
    n_rt = sum(1 for f in files.values() if T.REALTIME in f and T.REVISED not in f)
    fst[day] = {"status": "folder", "revised": n_rev, "realtime_only": n_rt,
                "missing": sum(1 for f in files.values() if "missing_at" in f), "checked_at": stamp}
    return f"folder 新抓 {got}、已有 {skipped}、404 {missing}（更新版 {n_rev}／僅即時版 {n_rt}）"


def fetch_window(client, c: dict, st: dict, now: datetime, s3=None) -> dict:
    """依序抓最近 lookback 天（舊到新：舊夾先被官方輪掉）。已歸檔、已定稿的日子不再打任何請求。"""
    products = T.enabled_products(c)
    days = [T.day_str(now - timedelta(days=i)) for i in range(c["lookback"] - 1, -1, -1)]
    summary = {"days": 0, "skipped": 0}
    for day in days:
        if _archived_everything(c, day, products, st, s3):
            summary["skipped"] += 1
            continue
        if day_final(c, day, products, st, now):
            summary["skipped"] += 1
            continue
        for p in products:
            if day in st["archived"].get(_group_of(p), {}):
                continue
            fs = st["fetch"].get(p, {}).get(day, {})
            if fs.get("status") == "folder" and product_final(
                    T.load_json(pdir(c, p, day) / "manifest.json", {}), p, day, now):
                continue
            r = fetch_day(client, c, p, day, st, now)
            save_state(c, st)
            log.info(f"{p} {day}: {r}")
        summary["days"] += 1
    return summary


# ---------- 歸檔 ----------
def _group_of(product: str) -> str:
    return "m06a" if product == "M06A" else "main"


def _archived_everything(c, day, products, st, s3) -> bool:
    groups = {_group_of(p) for p in products}
    for g in groups:
        if day in st["archived"].get(g, {}):
            continue
        if s3 is not None and c["bucket"]:
            key = s3_key(g, day)
            if T.head_size(s3, c["bucket"], key) is not None and not _local_has(c, day, g):
                st["archived"].setdefault(g, {})[day] = key
                continue
        return False
    return True


def _local_has(c, day, group) -> bool:
    prods = ("M06A",) if group == "m06a" else GROUP_MAIN
    return any(pdir(c, p, day).exists() for p in prods)


def s3_key(group: str, day: str) -> str:
    d = f"{day[:4]}-{day[4:6]}-{day[6:]}"
    return f"freeway_tdcs_m06a/archives/{d}.tar" if group == "m06a" else f"freeway_tdcs/archives/{d}.tar.gz"


def members(c: dict, day: str, products) -> list:
    out = []
    for p in products:
        base = pdir(c, p, day)
        if not base.exists():
            continue
        for f in sorted(base.rglob("*")):
            if not f.is_file() or T.REALTIME in f.parts[len(base.parts):] or f.name.endswith(".part"):
                continue   # 即時版已被更新版取代；定稿日才歸檔，不收
            out.append((f, f"{p}/{f.relative_to(base).as_posix()}"))
    return out


def build_tar(dest: Path, files: list, gz: bool) -> int:
    """串流寫入（不整包放記憶體）；mtime=0 讓同內容產生同檔。"""
    with dest.open("wb") as out:
        if gz:
            with gzip.GzipFile(fileobj=out, mode="wb", compresslevel=1, mtime=0) as g, tarfile.open(fileobj=g, mode="w") as tar:
                for f, arc in files:
                    tar.add(str(f), arcname=arc)
        else:
            with tarfile.open(fileobj=out, mode="w") as tar:
                for f, arc in files:
                    tar.add(str(f), arcname=arc)
    return dest.stat().st_size


def upload_verified(s3, c: dict, key: str, files: list, gz: bool) -> int:
    existing = T.head_size(s3, c["bucket"], key)
    if existing is not None:
        raise ArchiveExists(f"S3 已有 {key}（{existing:,} B），不覆寫；本機保留待人工處理")
    tmp = c["data"] / f".tmp_{key.replace('/', '_')}"
    c["data"].mkdir(parents=True, exist_ok=True)
    try:
        size = build_tar(tmp, files, gz)
        s3.upload_file(str(tmp), c["bucket"], key,
                       ExtraArgs={"ContentType": "application/gzip" if gz else "application/x-tar"})
        remote = T.head_size(s3, c["bucket"], key)
        if remote != size:
            raise RuntimeError(f"上傳後大小不符（本地 {size}、S3 {remote}），保留本機")
    finally:
        tmp.unlink(missing_ok=True)
    return size


def replay_required() -> bool:
    return bool(os.environ.get("R2_BUCKET"))


def replay_in_scope(c: dict, day: str, now: datetime) -> bool:
    """車速回放（replay.run）只重建最近 lookback 天；更早的日子永遠不會有新的 replay_published，
    再等定稿版只會讓歸檔永遠被擋（R2 上那幾天由 analytics 種子發布）。"""
    return day >= T.day_str(now - timedelta(days=c["lookback"]))


def archive_pass(s3, c: dict, st: dict, now: datetime) -> dict:
    """掃本機所有 freeway_tdcs 日期目錄（不限回掃天數）；完整者歸檔。回傳 {archived, blocked, failed}。"""
    res = {"archived": 0, "blocked": [], "failed": 0}
    root = c["data"] / COLLECTOR
    days = sorted({"".join(p.parts[-3:]) for p in root.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]") if p.is_dir()})
    for day in days:
        for group in ("main", "m06a"):
            if group == "m06a" and not c["m06a"]:
                continue
            prods = ("M06A",) if group == "m06a" else GROUP_MAIN
            if day in st["archived"].get(group, {}) or not _local_has(c, day, group):
                continue
            if not day_final(c, day, prods, st, now):
                res["blocked"].append(f"{day}/{group}:未定稿")
                continue
            if group == "main" and replay_required() and replay_in_scope(c, day, now) and not st["replay_published"].get(day, {}).get("final"):
                res["blocked"].append(f"{day}/{group}:車速資料包尚未發布定稿版")
                continue
            key = s3_key(group, day)
            try:
                size = upload_verified(s3, c, key, members(c, day, prods), gz=(group == "main"))
            except ArchiveExists as e:
                log.error(f"{day}/{group}: {e}")
                res["failed"] += 1
                continue
            except Exception as e:  # noqa: BLE001
                log.error(f"{day}/{group}: 失敗 — {type(e).__name__}: {e}")
                res["failed"] += 1
                continue
            st["archived"].setdefault(group, {})[day] = key
            save_state(c, st)
            res["archived"] += 1
            log.info(f"{day}/{group}: 上傳 → {key}（{size:,} bytes）")
    cleanup_local(c, st, now)
    return res


def cleanup_local(c: dict, st: dict, now: datetime) -> int:
    """已歸檔（S3 核對過）且超過本機保留天數的日子，刪本機檔。"""
    n = 0
    for group, days in st["archived"].items():
        keep = c["m06a_keep_days"] if group == "m06a" else c["keep_days"]
        for day in days:
            if (now - T.parse_day(day)).days < keep:
                continue
            for p in (("M06A",) if group == "m06a" else GROUP_MAIN):
                d = pdir(c, p, day)
                if d.exists():
                    shutil.rmtree(d)
                    n += 1
            dd = T.day_dir(c, COLLECTOR, day)
            if dd.exists() and not any(dd.iterdir()):
                dd.rmdir()
    return n
