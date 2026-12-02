#!/usr/bin/env python3
"""高公局交通資料庫 HiCloud VM 收集器入口。

  freeway_tisv_run.py tdcs                 # 每日：抓 M03A～M08A（最近 TDCS_LOOKBACK_DAYS 天）→ 建車速資料包 → 發布 R2
  freeway_tisv_run.py motc20               # 每日：抓前一天 CMS／VD 抽樣（含漏掉的日子，最多 MOTC20_CATCHUP_DAYS 天）
  freeway_tisv_run.py motc20 --backfill-start 2026-06-02 --backfill-end 2026-12-01   # 回補，舊到新、可中斷續跑、每天抓完立即歸檔
  freeway_tisv_run.py archive              # 每日：定稿日／完成日打包 S3、核對、刪本機
  freeway_tisv_run.py replay [--init] [--dry-run]   # 只建包＋發布（不抓），--dry-run 只印合併後 index 摘要、不寫 R2

每次執行結束固定印一行 `<name>: ok` 或 `<name>: FAILED`（health_report 的 run_pattern 用），並寫 collector_status 執行收據。
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
from datetime import timedelta
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(APP_DIR))

import motc20  # noqa: E402
import replay  # noqa: E402
import tdcs  # noqa: E402
import tisv_common as T  # noqa: E402


RECEIPT_NAMES = {"tdcs": "freeway_tdcs", "replay": "freeway_gantry_replay", "freeway_motc20": "freeway_motc20",
                 "archive": "freeway_tisv_archive"}   # motc20_backfill 不寫收據（一次性）


def _finish(name: str, ok: bool, detail: str, records: int = 0, source_date: str | None = None, expected_min: int = 1440) -> int:
    if ok:
        logging.info(f"{name}: ok {detail}")
    else:
        logging.error(f"{name}: FAILED: {detail}")
    run = {"expected_interval_min": expected_min}
    if source_date:
        run["source_date"] = source_date
    receipt = RECEIPT_NAMES.get(name)
    if receipt:
        T.report_receipt(receipt, ok, records=records, error=None if ok else detail, run=run)
    return 0 if ok else 1


def _s3(c):
    return T.s3_client(c) if c["bucket"] else None


def cmd_tdcs(c, a) -> int:
    now = T.now()
    st = tdcs.load_state(c)
    rc = 0
    with T.JobLock(c["state"], "tdcs") as lock:
        if not lock.ok:
            logging.info("tdcs: busy（上一輪還在跑），略過")
            return 0
        client = T.Client(c["state"])
        s3 = _s3(c)
        try:
            summary = tdcs.fetch_window(client, c, st, now, s3)
            rc |= _finish("tdcs", True, f"days={summary['days']} skipped={summary['skipped']} requests={client.n} bytes={client.bytes}",
                          records=client.n, source_date=T.day_str(now - timedelta(days=1)))
        except T.TooManyErrors as e:
            tdcs.save_state(c, st)
            rc |= _finish("tdcs", False, f"連續失敗，停手：{e}")
        except Exception as e:  # noqa: BLE001
            tdcs.save_state(c, st)
            rc |= _finish("tdcs", False, f"{type(e).__name__}: {e}")
        tdcs.save_state(c, st)
        rc |= _replay(c, st, now, client, a)
        tdcs.save_state(c, st)
    return rc


def _replay(c, st, now, client, a, dry_run=False, init=False) -> int:
    r2 = T.r2_client()
    if r2 is None:
        logging.info("replay: skipped（沒有 R2_* 環境變數）")
        return 0
    try:
        s = replay.run(c, r2, st, now, client=client, init=init or getattr(a, "init", False), dry_run=dry_run)
        detail = f"built={s['built']} uploaded={s['uploaded_files']} days_in_index={s['days_in_index']} final_through={s['final_through']}"
        if s["warnings"]:
            detail += f" warnings={len(s['warnings'])}"
        return _finish("replay", True, detail, records=s["built"], source_date=s["final_through"] and s["final_through"].replace("-", "")[:8])
    except Exception as e:  # noqa: BLE001
        return _finish("replay", False, f"{type(e).__name__}: {e}")


def cmd_replay(c, a) -> int:
    st = tdcs.load_state(c)
    with T.JobLock(c["state"], "replay") as lock:
        if not lock.ok:
            logging.info("replay: busy，略過")
            return 0
        rc = _replay(c, st, T.now(), T.Client(c["state"]), a, dry_run=a.dry_run, init=a.init)
        if not a.dry_run:
            tdcs.save_state(c, st)
        return rc


def cmd_motc20(c, a) -> int:
    now = T.now()
    st = motc20.load_state(c)
    backfill = bool(a.backfill_start)
    with T.JobLock(c["state"], "motc20") as lock:
        if not lock.ok:
            logging.info("motc20: busy（回補或上一輪還在跑），略過")
            return 0
        client = T.Client(c["state"])
        s3 = _s3(c)
        days = motc20.backfill_days(a.backfill_start, a.backfill_end) if backfill else motc20.daily_days(c, st, now)
        name = "motc20_backfill" if backfill else "motc20"

        def _term(*_):
            raise KeyboardInterrupt
        signal.signal(signal.SIGTERM, _term)
        try:
            res = motc20.run_days(client, c, days, st, now, s3=s3, archive_each=backfill)
            ok = res["failed"] == 0
            return _finish("freeway_motc20" if not backfill else name, ok,
                           f"days={len(days)} {res} requests={client.n} bytes={client.bytes}", records=client.n,
                           source_date=days[-1] if days else None)
        except KeyboardInterrupt:
            logging.warning(f"{name}: 中斷（可續跑；已完成的日子記在 state/motc20_state.json）")
            return 130
        except T.TooManyErrors as e:
            return _finish("freeway_motc20", False, f"連續失敗，停手：{e}")
        except Exception as e:  # noqa: BLE001
            return _finish("freeway_motc20", False, f"{type(e).__name__}: {e}")


def cmd_archive(c, a) -> int:
    if not c["bucket"]:
        return _finish("archive", False, "S3_BUCKET 未設定")
    now = T.now()
    s3 = _s3(c)
    rc = 0
    st = tdcs.load_state(c)
    try:
        r1 = tdcs.archive_pass(s3, c, st, now)
        tdcs.save_state(c, st)
        ms = motc20.load_state(c)
        r2 = motc20.archive_pass(s3, c, ms, now)
        detail = f"tdcs={r1['archived']} blocked={len(r1['blocked'])} motc20={r2['archived']}"
        if r1["blocked"]:
            logging.warning("archive blocked: " + "; ".join(r1["blocked"][:10]))
        rc = _finish("archive", r1["failed"] == 0 and r2["failed"] == 0, detail)
    except Exception as e:  # noqa: BLE001
        rc = _finish("archive", False, f"{type(e).__name__}: {e}")
    return rc


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    try:
        from dotenv import load_dotenv
        load_dotenv(APP_DIR / ".env")
    except ImportError:
        pass
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("tdcs")
    m = sub.add_parser("motc20")
    m.add_argument("--backfill-start", help="YYYY-MM-DD")
    m.add_argument("--backfill-end", help="YYYY-MM-DD")
    sub.add_parser("archive")
    r = sub.add_parser("replay")
    r.add_argument("--init", action="store_true", help="允許 R2 沒有 index.json 時從空開始（首次種子前不要用）")
    r.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    if a.cmd == "motc20" and bool(a.backfill_start) != bool(a.backfill_end):
        ap.error("--backfill-start 與 --backfill-end 要一起給")
    a.init = getattr(a, "init", False)
    c = T.cfg()
    if os.environ.get("FREEWAY_DRY_CHECK"):
        logging.info(f"設定 OK：{ {k: str(v) for k, v in c.items()} }")
        return 0
    return {"tdcs": cmd_tdcs, "motc20": cmd_motc20, "archive": cmd_archive, "replay": cmd_replay}[a.cmd](c, a)


if __name__ == "__main__":
    sys.exit(main())
