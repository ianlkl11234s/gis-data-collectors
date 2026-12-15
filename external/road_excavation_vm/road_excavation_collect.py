#!/usr/bin/env python3
"""道路挖掘施工 runner — HiCloud VM 專用（cron 每 30 分鐘觸發一次，見 run_road_excavation.sh）。

一輪的流程（設計書 §5）：
  1. 保護：略過時段（moa／歸檔）、讀 /proc/meminfo，MemAvailable < MIN_MEM_AVAILABLE_MB 就跳過本輪；
     上一輪「開始但沒結束」（被 timeout／OOM 砍）記一次逾時，連續 3 次把所有間隔 ×2（最多 ×4）並寫 ALERT_degraded。
  2. 排程：25 個抓取單位（公路局 20 縣市檔、臺北、新北、臺中、屏東、高雄）各有預期間隔（30／120／360 分）；
     到期且不在退避期的才抓；公路局先 HEAD 看 Last-Modified，沒變就不下載。單執行緒、請求間隔 ≥ 2 秒。
  3. 每個單位：串流下載到無名暫存檔（上限 20 MB）→ 驗內容（擋頁、格式）→ 串流解析成白名單 span（個資不進 span）。
  4. 該單位成功才寫 DB（一單位一個交易）：新段／內容有變的段開新列，變更或消失的舊列關閉；沒變不寫。
     失敗：該單位不寫、不關，只更新 source_status（退避 30 分 × 2ⁿ，上限 6 小時）。
     DB 失敗：不推進本機排程狀態，下一輪重抓重算（差異以 DB 為準，重算等價於補寫）。
  5. 內容有變時本機存正規化快照；每單位每小時最多一份「已去個資」原始檔；archive_road_excavation.py 每日打包上 S3。
  6. 寫 STATE_DIR/source_health.json（health_report 讀）與 last_round.txt（第一天監測用）。

每輪恰好印一行「本輪結束 …」（或 FAILED／記憶體不足跳過），health_report 用它算輪數與成功率。

用法：
  python3 road_excavation_collect.py                 # 正式（cron）
  python3 road_excavation_collect.py --dry-run       # 不連 DB；結果輸出成本機 JSONL
  python3 road_excavation_collect.py --dry-run --all # 忽略排程與略過時段，所有單位各抓一次（本機驗證用）
  python3 road_excavation_collect.py --dry-check     # 只檢查 .env 的 key 與 DB 連線（不寫入）
"""
from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
for _p in (APP_DIR, APP_DIR.parent / "vm_common", APP_DIR.parent.parent / "utils"):  # VM 上同目錄
    if str(_p) not in sys.path:
        sys.path.append(str(_p))

import road_excavation as RE  # noqa: E402  (VM 上是 scp 過來的 utils/road_excavation.py)
import road_excavation_store as S  # noqa: E402

log = logging.getLogger("road_excavation")
TZ = RE.TZ

DEFAULTS = dict(
    DATA_DIR="/var/lib/road-excavation/data",
    STATE_DIR="/var/lib/road-excavation/state",
    MIN_MEM_AVAILABLE_MB="200",
    SOFT_DEADLINE_SEC="240",
    OVERRUN_SEC="180",
    SOURCE_GAP_SEC="2",
    CONNECT_TIMEOUT_SEC="10",
    READ_TIMEOUT_SEC="30",
    MAX_DOWNLOAD_MB="20",
    # 略過時段（台北時間）：moa 00:53 起最長 55 分鐘（到 01:48）、03:00–03:37 各收集器歸檔
    SKIP_WINDOWS="00:50-01:50,03:00-03:40",
    ROAD_EXCAVATION_DISABLED="",
    # 筆數驟降判斷：本輪 < 上一輪 × DROP_PCT% 且上一輪 ≥ DROP_MIN_PREV_ROWS 筆 → 可疑，沿用上一份、不關案。
    # 連續 DROP_ACCEPT_AFTER 次可疑（含本次）就視為真的大量結案，接受新筆數。
    ROAD_EXCAVATION_DROP_PCT="30",
    ROAD_EXCAVATION_DROP_MIN_PREV_ROWS="10",
    ROAD_EXCAVATION_DROP_ACCEPT_AFTER="6",
)
DEGRADE_AFTER = 3
RECOVER_AFTER = 24
MAX_DEGRADE_LEVEL = 2
BACKOFF_BASE_MIN = 30
BACKOFF_MAX_MIN = 360
STALE_CLOSE_DAYS = 7
HEALTH_WINDOW_H = 24
UA = "Mozilla/5.0 (compatible; mini-taiwan-pulse-road-excavation/1.0; +https://github.com/ianlkl11234s/gis-data-collectors)"
RAW_EXT = {"thb": "kml", "tpe": "jsonl", "ntpc": "csv", "txg": "jsonl", "pthg": "xml", "khh": "jsonl"}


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

def cfg(name: str) -> str:
    return os.environ.get(name, DEFAULTS[name])


# ── 保護 ──────────────────────────────────────────────────────────────
def mem_available_mb(path: str = "/proc/meminfo") -> int | None:
    try:
        with open(path, encoding="ascii") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def peak_rss_mb() -> float | None:
    """峰值 RSS（MB）。Linux 優先讀 /proc/self/status 的 VmHWM（本行程的 mm 高水位）：
    ru_maxrss 在「大行程 fork 後 exec」的子行程會帶入父行程的高水位（pytest 全套約 500 MB），量出來不是本行程的。"""
    try:
        with open("/proc/self/status", encoding="ascii") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return round(int(line.split()[1]) / 1024, 1)
    except (OSError, ValueError, IndexError):
        pass
    try:
        import resource
        v = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return round(v / (1024 * 1024 if sys.platform == "darwin" else 1024), 1)
    except Exception:  # noqa: BLE001
        return None


def in_windows(now: datetime, spec: str) -> bool:
    hm = now.strftime("%H:%M")
    for part in (spec or "").split(","):
        try:
            a, b = part.split("-")
        except ValueError:
            continue
        if a.strip() <= hm < b.strip():
            return True
    return False


def _load_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def _save_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, path)


# ── 排程 ──────────────────────────────────────────────────────────────
def effective_interval(unit: str, level: int) -> int:
    return int(RE.UNITS[unit]["interval"]) * (2 ** level)


def is_due(unit: str, now: datetime, ustate: dict, level: int) -> bool:
    nxt = ustate.get("next_try_at")
    if nxt and now < datetime.fromisoformat(nxt):
        return False
    last = ustate.get("last_ok_at")
    if not last:
        return True
    age = (now - datetime.fromisoformat(last)).total_seconds()
    # 3 分鐘寬限：cron 秒偏移與前一輪耗時會讓「剛好 30 分」常差幾十秒
    return age >= effective_interval(unit, level) * 60 - 180


def backoff_minutes(fail_streak: int) -> int:
    return min(BACKOFF_BASE_MIN * (2 ** max(0, fail_streak - 1)), BACKOFF_MAX_MIN)


def is_suspicious_drop(prev_rows: int, rows: int) -> bool:
    """筆數相對上一輪驟降（非 0 筆；0 筆走既有的 min_prev_rows 規則）。"""
    if rows <= 0 or prev_rows < int(cfg("ROAD_EXCAVATION_DROP_MIN_PREV_ROWS")):
        return False
    return rows * 100 < prev_rows * int(cfg("ROAD_EXCAVATION_DROP_PCT"))


# ── 抓取 ──────────────────────────────────────────────────────────────
class FetchError(Exception):
    pass


def sniff(kind: str, head: bytes) -> str | None:
    """驗內容不驗 200：擋頁（F5 Request Rejected、Imperva）與格式不符都算失敗。回錯誤文字或 None。"""
    h = head.lstrip(b"\xef\xbb\xbf \r\n\t")[:2048]
    low = h.lower()
    if (b"request rejected" in low or low.startswith(b"<html") or low.startswith(b"<!doctype html")) and b"<kml" not in low:
        return "HTML 擋頁或非預期內容"
    if kind == "thb" and b"<kml" not in low:
        return "不是 KML"
    if kind == "pthg" and not low.startswith(b"<"):
        return "不是 XML"
    if kind in ("tpe", "txg", "khh") and not low[:1] in (b"{", b"["):
        return "不是 JSON"
    if kind == "ntpc" and b"caseid" not in low:
        return "不是新北 CSV（缺 caseid 欄）"
    return None


def head_last_modified(session, url: str, timeout: tuple) -> str | None:
    try:
        r = session.head(url, headers={"User-Agent": UA}, timeout=timeout, allow_redirects=True)
        return r.headers.get("Last-Modified") if r.status_code == 200 else None
    except Exception:  # noqa: BLE001
        return None


def download(session, url: str, kind: str, tmpdir: Path) -> dict:
    """串流下載到無名暫存檔（os 層級已 unlink，個資不留路徑）；回 dict(fp, last_modified, bytes)；失敗丟 FetchError。"""
    timeout = (float(cfg("CONNECT_TIMEOUT_SEC")), float(cfg("READ_TIMEOUT_SEC")))
    cap = int(float(cfg("MAX_DOWNLOAD_MB")) * 1024 * 1024)
    last_err = "unknown"
    for attempt in (0, 1):  # 輪內只重試 1 次（5xx／逾時，等 5 秒）；4xx 不重試
        fp = tempfile.TemporaryFile(dir=tmpdir)
        try:
            r = session.get(url, headers={"User-Agent": UA, "Accept": "*/*", "Accept-Language": "zh-TW,zh;q=0.9"},
                            timeout=timeout, stream=True)
            if r.status_code != 200:
                last_err = f"HTTP {r.status_code}"
                r.close()
                if r.status_code < 500:
                    fp.close()
                    raise FetchError(last_err)
            else:
                total = 0
                head = b""
                for chunk in r.iter_content(chunk_size=64 * 1024):
                    if not chunk:
                        continue
                    if not head:
                        head = chunk[:2048]
                    total += len(chunk)
                    if total > cap:
                        r.close()
                        fp.close()
                        raise FetchError(f"超過 {cap // 1048576} MB 上限，中止")
                    fp.write(chunk)
                bad = sniff(kind, head)
                if bad:
                    fp.close()
                    raise FetchError(bad)
                fp.seek(0)
                return dict(fp=fp, last_modified=r.headers.get("Last-Modified"), bytes=total)
        except FetchError:
            raise
        except Exception as e:  # noqa: BLE001  逾時、連線錯誤
            last_err = f"{type(e).__name__}: {redact_secrets(e)[:120]}"
        fp.close()
        if attempt == 0:
            time.sleep(5)
    raise FetchError(last_err)


# ── 本機檔案 ──────────────────────────────────────────────────────────
def day_dir(data_dir: Path, now: datetime) -> Path:
    d = data_dir / "road_excavation" / now.strftime("%Y/%m/%d")
    d.mkdir(parents=True, exist_ok=True)
    return d


def _unit_slug(unit: str) -> str:
    return unit.replace(":", "-").replace("/", "-")


def write_snapshot(data_dir: Path, unit: str, now: datetime, spans: list[dict]) -> Path:
    p = day_dir(data_dir, now) / f"snap_{_unit_slug(unit)}_{now.strftime('%H%M')}.jsonl.gz"
    tmp = p.with_suffix(".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=6) as f:
        for s in spans:
            f.write(json.dumps(s, ensure_ascii=False, separators=(",", ":")) + "\n")
    os.replace(tmp, p)  # 原子寫入，歸檔不會打包到半個檔
    return p


def save_sanitized_raw(data_dir: Path, unit: str, now: datetime, fps: list) -> Path:
    """原始回應一拿到就剔除個資欄位（RE 的 PII 清單），才寫本機；歸檔打包時一起上 S3。"""
    import csv
    import io
    kind = RE.UNITS[unit]["kind"]
    p = day_dir(data_dir, now) / f"raw_{_unit_slug(unit)}_{now.strftime('%H')}.{RAW_EXT[kind]}.gz"
    tmp = p.with_suffix(".tmp")
    with gzip.open(tmp, "wb", compresslevel=6) as out:
        for i, fp in enumerate(fps):
            fp.seek(0)
            if kind == "thb":
                for line in io.TextIOWrapper(RE.open_stream(fp), encoding="utf-8", errors="replace", newline=""):
                    out.write(RE.sanitize_thb_line(line).encode("utf-8"))
            elif kind == "ntpc":
                rd = csv.DictReader(io.TextIOWrapper(RE.open_stream(fp), encoding="utf-8-sig", newline=""))
                cols = RE.sanitize_ntpc_header(rd.fieldnames or [])
                buf = io.StringIO()
                w = csv.DictWriter(buf, fieldnames=cols, extrasaction="ignore")
                w.writeheader()
                for row in rd:
                    w.writerow(row)
                    if buf.tell() > 1 << 20:
                        out.write(buf.getvalue().encode("utf-8"))
                        buf.seek(0)
                        buf.truncate()
                out.write(buf.getvalue().encode("utf-8"))
            elif kind == "pthg":
                while chunk := fp.read(1 << 20):
                    out.write(chunk)
            else:
                pii, prefix = {"tpe": (RE.TPE_PII, "features.item"), "txg": (RE.TXG_PII, "item"),
                               "khh": (RE.KHH_PII, "data.item")}[kind]
                for item in RE._iter_json_items(fp, prefix):
                    holder = item.get("properties", item) if kind == "tpe" else item  # 北市的欄位在 properties 底下
                    for k in pii:
                        holder.pop(k, None)
                    out.write((json.dumps(item, ensure_ascii=False, separators=(",", ":"), default=str) + "\n").encode("utf-8"))
            fp.seek(0)
    os.replace(tmp, p)
    return p


# ── 健康狀態 ───────────────────────────────────────────────────────────
def _bucket(now: datetime) -> str:
    return now.strftime("%Y%m%d%H")


def record_runner_event(health: dict, now: datetime, kind: str) -> None:
    b = health.setdefault("runner", {}).setdefault("hourly", {}).setdefault(_bucket(now), {})
    b[kind] = b.get(kind, 0) + 1


def evaluate_health(health: dict, units_state: dict, now: datetime, disabled: set[str]) -> tuple[list[str], list[str]]:
    """紅：單位 ≥ 6 小時沒有一次成功、runner 降頻中。黃：單位目前連續失敗、記憶體不足跳過、逾時。"""
    alerts, warnings = [], []
    for unit, s in units_state.items():
        if unit in disabled or not s.get("fail_streak"):
            continue
        ref = s.get("last_ok_at") or s.get("first_fail_at") or s.get("last_attempt_at")
        hours = (now - datetime.fromisoformat(ref)).total_seconds() / 3600 if ref else 0
        msg = f"{unit} 連續失敗 {s['fail_streak']} 次：{s.get('last_error')}"
        (alerts if hours >= 6 else warnings).append(msg)
    r = health.setdefault("runner", {})
    cutoff = _bucket(now - timedelta(hours=HEALTH_WINDOW_H))
    r["hourly"] = {k: v for k, v in (r.get("hourly") or {}).items() if k > cutoff}
    totals: dict[str, int] = {}
    for v in r["hourly"].values():
        for k, n in v.items():
            totals[k] = totals.get(k, 0) + n
    if r.get("degrade_level"):
        alerts.append(f"runner 降頻中（間隔 ×{2 ** r['degrade_level']}）：連續逾時，見 /var/log/road-excavation/collect.log")
    if totals.get("mem_skip"):
        warnings.append(f"記憶體不足跳過 {totals['mem_skip']} 輪（24h）")
    if totals.get("overrun"):
        warnings.append(f"逾時／未正常結束 {totals['overrun']} 輪（24h）")
    if totals.get("db_fail"):
        warnings.append(f"DB 寫入失敗 {totals['db_fail']} 次（24h）")
    return alerts, warnings


# ── 主流程 ─────────────────────────────────────────────────────────────
def connect_db():
    import psycopg2
    from vm_buffer import connect_with_retry
    url = os.environ.get("SUPABASE_DB_URL")
    if not url:
        raise RuntimeError("SUPABASE_DB_URL 未設定")
    return connect_with_retry(lambda: psycopg2.connect(url, connect_timeout=10), retries=1, wait_seconds=3, log=log)


def run_round(args, now: datetime | None = None, session=None, sleep=time.sleep, meminfo=mem_available_mb,
              connect=None, downloader=None) -> int:
    t_start = time.monotonic()
    now = now or datetime.now(TZ)
    today = RE.today_taipei(now)
    state_dir = Path(args.state_dir or cfg("STATE_DIR"))
    data_dir = Path(args.data_dir or cfg("DATA_DIR"))
    disabled = {x.strip() for x in cfg("ROAD_EXCAVATION_DISABLED").split(",") if x.strip()}
    runner = _load_json(state_dir / "runner.json", {})
    units_state = _load_json(state_dir / "units.json", {})
    health = _load_json(state_dir / "source_health.json", {})
    if args.dry_run and not args.state_dir:
        # 試跑：讀正式狀態當起點，但狀態／快照一律寫到隔離目錄，不推進正式排程（否則下一輪正式跑會以為單位都剛抓過）
        base = Path(args.out) if args.out else Path(tempfile.mkdtemp(prefix="road_excavation_dry_"))
        if not args.out:
            args.out = str(base)
        state_dir = base / "state"
        state_dir.mkdir(parents=True, exist_ok=True)
    runner_path, units_path, health_path = state_dir / "runner.json", state_dir / "units.json", state_dir / "source_health.json"

    # 1) 略過時段與記憶體門檻
    if not (args.all or args.only) and in_windows(now, cfg("SKIP_WINDOWS")):
        log.info(f"本輪結束 略過時段（{cfg('SKIP_WINDOWS')}） units=0 ok=0 db=none written=0 elapsed=0.0s rss={peak_rss_mb()}MB")
        return 0
    avail = meminfo()
    min_mb = int(cfg("MIN_MEM_AVAILABLE_MB"))
    if avail is not None and avail < min_mb:
        log.warning(f"記憶體不足（MemAvailable={avail} MB < {min_mb}），跳過本輪")
        record_runner_event(health, now, "mem_skip")
        alerts, warnings = evaluate_health(health, units_state, now, disabled)  # 否則記憶體壓力期間健康檔維持上次綠燈
        health.update(alerts=alerts, warnings=warnings)
        health["updated_at"] = now.isoformat(timespec="seconds")
        _save_json(health_path, health)
        return 0

    # 2) 上一輪沒正常結束 → 記逾時；連續 DEGRADE_AFTER 次降頻
    level = int(runner.get("degrade_level") or 0)
    if runner.get("running"):
        runner["overrun_streak"] = int(runner.get("overrun_streak") or 0) + 1
        runner["normal_streak"] = 0
        record_runner_event(health, now, "overrun")
        log.warning(f"上一輪（{runner['running']} 開始）未正常結束，計逾時 {runner['overrun_streak']} 次")
    if int(runner.get("overrun_streak") or 0) >= DEGRADE_AFTER and level < MAX_DEGRADE_LEVEL:
        level += 1
        runner["overrun_streak"] = 0
        log.warning(f"連續 {DEGRADE_AFTER} 輪逾時，自動降頻：間隔 ×{2 ** level}")
        state_dir.mkdir(parents=True, exist_ok=True)
        (state_dir / "ALERT_degraded").write_text(f"{now.isoformat()} 降頻到 ×{2 ** level}\n", encoding="utf-8")
    runner["degrade_level"] = level
    runner["running"] = now.isoformat(timespec="seconds")
    _save_json(runner_path, runner)

    # 3) 挑單位（最久沒成功的先）
    if args.all or args.only:
        only = {x for x in (args.only or "").split(",") if x}
        names = [u for u in RE.UNITS if (not only or u in only) and u not in disabled]
    else:
        names = [u for u in RE.UNITS if u not in disabled and is_due(u, now, units_state.get(u, {}), level)]
        names.sort(key=lambda u: units_state.get(u, {}).get("last_ok_at") or "")
    if session is None and downloader is None:
        import requests
        session = requests.Session()
    deadline = float(args.deadline if args.deadline is not None else cfg("SOFT_DEADLINE_SEC"))
    gap = float(cfg("SOURCE_GAP_SEC"))
    tmpdir = state_dir / "tmp"
    tmpdir.mkdir(parents=True, exist_ok=True)

    # DB：整輪只開一條連線；dry-run 不連
    conn, db_state, prev_ok, db_err = None, "dry" if args.dry_run else "none", {}, None
    need_db = not args.dry_run and bool(names)
    if need_db:
        try:
            conn = (connect or connect_db)()
            with conn.cursor() as cur:
                prev_ok = S.fetch_last_ok(cur)
        except Exception as exc:  # noqa: BLE001
            db_err = f"{type(exc).__name__}: {redact_secrets(exc)[:200]}"
            log.error(f"DB 連線失敗: {db_err}")
            db_state = "fail"
            record_runner_event(health, now, "db_fail")
            conn = None
    if need_db and conn is not None:
        from bulk import execute_json, execute_values  # noqa: E402

    per_unit: dict[str, dict] = {}
    deferred: list[str] = []
    wrote = Counter()
    for i, unit in enumerate(names):
        if time.monotonic() - t_start > deadline or (need_db and conn is None):
            deferred = names[i:]  # 逾軟期限或 DB 不可用：留到下一輪（不推進本機狀態）
            break
        us = units_state.setdefault(unit, {})
        meta = RE.UNITS[unit]
        iv = effective_interval(unit, level)
        info: dict = dict(rows=None, error=None, skipped_head=False)
        per_unit[unit] = info
        fps: list = []
        attempt_iso = now.isoformat(timespec="seconds")
        status_row = dict(src=meta["src"], interval_min=iv, last_attempt_at=attempt_iso)
        try:
            if i:
                sleep(gap)
            # 公路局：先 HEAD，Last-Modified 沒變就不下載（仍算成功：伺服器確認過沒變）
            lm_head = None
            # 跨日（台北日期）不走 HEAD 捷徑：upcoming／permitted 狀態與過期濾除都依今日，檔案沒變也要重算
            same_day = str(us.get("last_ok_at") or "")[:10] == today
            if meta.get("head") and session is not None and not args.all and us.get("last_modified") and same_day:
                lm_head = head_last_modified(session, meta["urls"][0], (10, 15))
                if lm_head and lm_head == us.get("last_modified") and us.get("last_ok_at"):
                    info["skipped_head"] = True
                    sleep(gap)
            if info["skipped_head"]:
                status_row.update(last_ok_at=attempt_iso, state="ok", error_count=0, note="HEAD 未變，沿用上一份",
                                  source_last_modified=_parse_http_date(lm_head))
                if conn is not None:
                    S.write_status_only(conn, unit, status_row)
                us.update(last_ok_at=attempt_iso, fail_streak=0, last_attempt_at=attempt_iso)
                us.pop("next_try_at", None)
                us.pop("first_fail_at", None)
                continue
            lms = []
            for j, url in enumerate(meta["urls"]):
                if j:
                    sleep(gap)
                d = (downloader or (lambda u, k: download(session, u, k, tmpdir)))(url, meta["kind"])
                fps.append(d["fp"])
                lms.append(d.get("last_modified"))
            stats: Counter = Counter()
            spans = list(RE.parse_unit(unit, fps, today, stats))
            if not spans and int(us.get("last_rows") or 0) >= int(meta.get("min_prev_rows") or 10 ** 9):
                raise FetchError(f"可疑的 0 筆（上一輪 {us.get('last_rows')} 筆）：沿用上一份、不關閉")
            prev_rows = int(us.get("last_rows") or 0)
            if is_suspicious_drop(prev_rows, len(spans)):
                streak_low = int(us.get("suspect_streak") or 0) + 1
                if streak_low < int(cfg("ROAD_EXCAVATION_DROP_ACCEPT_AFTER")):
                    us["suspect_streak"] = streak_low
                    raise FetchError(f"可疑的筆數驟降（上一輪 {prev_rows} 筆 → {len(spans)} 筆，第 {streak_low} 次）：沿用上一份、不關閉")
                log.warning(f"{unit}: 筆數驟降 {prev_rows}→{len(spans)} 連續 {streak_low} 次，視為真實結案，接受")
            info["rows"] = len(spans)
            info["stats"] = dict(stats)
            snap_hash = _set_hash(spans)
            changed = snap_hash != us.get("snap_hash")
            lm_src = _parse_http_date(lms[0]) if lms and lms[0] else None
            status_row.update(last_ok_at=attempt_iso, state="ok", rows=len(spans), error_count=0,
                              source_last_modified=lm_src, note=_note(stats))
            if conn is not None:
                prev = prev_ok.get(unit)
                st = S.write_unit(conn, unit, spans, now, today, prev, status_row, execute_values, execute_json)
                info["db"] = st
                wrote.update({"inserted": st["inserted"], "closed": st["closed"]})
                db_state = "ok"
            # ── 以下只在 DB 成功（或 dry-run）後才推進本機狀態 ──
            if changed:
                write_snapshot(Path(args.out) if args.dry_run and args.out else data_dir, unit, now, spans)
            hour = now.strftime("%Y%m%d%H")
            if changed and us.get("raw_hour") != hour and not args.dry_run:
                save_sanitized_raw(data_dir, unit, now, fps)
                us["raw_hour"] = hour
            us.update(last_ok_at=attempt_iso, fail_streak=0, last_attempt_at=attempt_iso, last_rows=len(spans),
                      snap_hash=snap_hash, last_modified=lms[0] if lms and lms[0] else us.get("last_modified"))
            us.pop("next_try_at", None)
            us.pop("first_fail_at", None)
            us.pop("last_error", None)
            us.pop("suspect_streak", None)
            log.info(f"{unit}: rows={len(spans)} " + (f"db={info.get('db')} " if conn is not None else "")
                     + f"stats={dict(stats)}")
        except Exception as e:  # noqa: BLE001
            if _is_db_error(e):
                # DB 失敗不算來源失敗：不動該單位的本機狀態，下一輪重抓重算（差異以 DB 為準）
                db_state = "fail"
                info["error"] = "db: " + type(e).__name__ + ": " + redact_secrets(e)[:160]
                log.error(unit + ": DB 寫入失敗 " + info["error"])
                record_runner_event(health, now, "db_fail")
                _rollback(conn)
                if conn is not None and getattr(conn, "closed", 0):
                    conn = None
                continue
            err = redact_secrets(e)[:160] if isinstance(e, FetchError) else type(e).__name__ + ": " + redact_secrets(e)[:160]
            info["error"] = err
            streak = int(us.get("fail_streak") or 0) + 1
            us.update(fail_streak=streak, last_attempt_at=attempt_iso, last_error=err,
                      next_try_at=(now + timedelta(minutes=backoff_minutes(streak))).isoformat(timespec="seconds"))
            us.setdefault("first_fail_at", attempt_iso)
            log.warning(f"{unit}: 失敗 {err}（連續 {streak} 次，{backoff_minutes(streak)} 分後再試）")
            if conn is not None:
                try:
                    status_row.update(state="error", error_count=streak, note=err[:200])
                    S.write_status_only(conn, unit, status_row)
                    # 連續失敗超過 7 天：一次關閉該單位開著的列（last_seen ＝ last_ok_at），避免永遠不被清理
                    lo = prev_ok.get(unit)
                    if lo is not None and (now - lo) > timedelta(days=STALE_CLOSE_DAYS) and not us.get("stale_closed"):
                        n = S.close_stale_unit(conn, unit, lo)
                        us["stale_closed"] = True
                        us.pop("last_modified", None)  # 恢復後不可走 HEAD 捷徑，要重新下載把現行列開回來
                        log.error(f"{unit}: 連續失敗超過 {STALE_CLOSE_DAYS} 天，已關閉 {n} 個開著的列（last_seen＝{lo}）")
                except Exception as e2:  # noqa: BLE001
                    log.warning(f"{unit}: source_status 更新失敗 {type(e2).__name__}: {str(e2)[:120]}")
                    _rollback(conn)
        else:
            us.pop("stale_closed", None)
        finally:
            for fp in fps:
                try:
                    fp.close()
                except Exception:  # noqa: BLE001
                    pass
    if conn is not None:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass

    # 結束：逾時判定、健康檔、單行摘要
    elapsed = round(time.monotonic() - t_start, 1)
    if elapsed > float(cfg("OVERRUN_SEC")):
        runner["overrun_streak"] = int(runner.get("overrun_streak") or 0) + 1
        runner["normal_streak"] = 0
        record_runner_event(health, now, "overrun")
    else:
        runner["overrun_streak"] = 0
        runner["normal_streak"] = int(runner.get("normal_streak") or 0) + 1
        if runner["normal_streak"] >= RECOVER_AFTER and level > 0:
            runner["degrade_level"] = level - 1
            runner["normal_streak"] = 0
            log.info(f"連續 {RECOVER_AFTER} 輪正常，回升一級：間隔 ×{2 ** (level - 1)}")
            if level - 1 == 0:
                (state_dir / "ALERT_degraded").unlink(missing_ok=True)
    runner.pop("running", None)
    _save_json(runner_path, runner)
    _save_json(units_path, units_state)
    rss = peak_rss_mb()
    health.setdefault("runner", {}).update(
        degrade_level=runner.get("degrade_level", 0),
        last_round={"at": now.isoformat(timespec="seconds"), "elapsed_s": elapsed, "rss_mb": rss, "units": len(per_unit),
                    "deferred": deferred, "db": db_state})
    alerts, warnings = evaluate_health(health, units_state, now, disabled)
    health.update(updated_at=now.isoformat(timespec="seconds"), alerts=alerts, warnings=warnings,
                  units={u: {k: v for k, v in s.items() if k in ("last_ok_at", "fail_streak", "last_rows", "last_error")}
                         for u, s in units_state.items()})
    _save_json(health_path, health)
    ok_n = sum(1 for v in per_unit.values() if v["error"] is None)
    written = wrote["inserted"] + wrote["closed"]
    (state_dir / "last_round.txt").write_text(
        f"{now.isoformat(timespec='seconds')} elapsed={elapsed}s rss={rss}MB units={len(per_unit)} db={db_state}\n",
        encoding="utf-8")
    log.info(f"本輪結束 units={len(per_unit)} ok={ok_n} fail={len(per_unit) - ok_n} deferred={len(deferred)} "
             f"new={wrote['inserted']} closed={wrote['closed']} db={db_state} written={written} elapsed={elapsed}s rss={rss}MB")
    return 0 if db_state != "fail" else 1


class DbError(Exception):
    pass


def _is_db_error(e: Exception) -> bool:
    mod = type(e).__module__ or ""
    return mod.startswith("psycopg2") or isinstance(e, DbError)


def _rollback(conn) -> None:
    try:
        if conn is not None:
            conn.rollback()
    except Exception:  # noqa: BLE001
        pass


def _set_hash(spans: list[dict]) -> str:
    import hashlib
    h = hashlib.sha1()
    for s in sorted(spans, key=lambda x: x["segment_id"]):
        h.update(s["segment_id"].encode())
        h.update(s["content_hash"].encode())
    return h.hexdigest()[:16]


def _note(stats: Counter) -> str | None:
    keep = {k: v for k, v in stats.items() if k != "rows" and v}
    return json.dumps(keep, ensure_ascii=False, separators=(",", ":"))[:200] if keep else None


def _parse_http_date(s: str | None):
    if not s:
        return None
    from email.utils import parsedate_to_datetime
    try:
        return parsedate_to_datetime(s).isoformat()
    except (TypeError, ValueError):
        return None


def dry_check() -> int:
    """只檢查 .env 的 key 名稱與 DB 連線（SELECT 1；不寫入、不印值）。"""
    need = ["SUPABASE_DB_URL", "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_BUCKET"]
    missing = [k for k in need if not os.environ.get(k)]
    print("env keys:", {k: bool(os.environ.get(k)) for k in need})
    if "SUPABASE_DB_URL" in missing:
        return 1
    try:
        conn = connect_db()
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('live.road_excavation_spans') IS NOT NULL, "
                        "to_regclass('live.road_excavation_source_status') IS NOT NULL")
            exists = cur.fetchone()
            print("tables exist (spans, source_status):", exists)
        conn.close()
    except Exception as e:  # noqa: BLE001
        print("DB 連線失敗:", type(e).__name__, redact_secrets(e)[:120])
        return 1
    return 1 if missing or not all(exists) else 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="不連 DB；快照輸出到 --out")
    ap.add_argument("--dry-check", action="store_true", help="只檢查 .env key 與 DB 連線")
    ap.add_argument("--out", help="dry-run 輸出目錄")
    ap.add_argument("--all", action="store_true", help="忽略排程與略過時段，所有單位各抓一次")
    ap.add_argument("--only", help="只抓這些單位（逗號分隔，例 tpe,txg）")
    ap.add_argument("--deadline", type=float, help="覆寫 SOFT_DEADLINE_SEC")
    ap.add_argument("--state-dir")
    ap.add_argument("--data-dir")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    try:
        from dotenv import load_dotenv
        load_dotenv(APP_DIR / ".env")
    except ImportError:
        pass
    if args.dry_check:
        return dry_check()
    try:
        return run_round(args)
    except Exception as exc:  # noqa: BLE001
        log.error(f"FAILED: {type(exc).__name__}: {exc}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
