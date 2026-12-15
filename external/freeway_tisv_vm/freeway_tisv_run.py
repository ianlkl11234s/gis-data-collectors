#!/usr/bin/env python3
"""高公局交通資料庫 HiCloud VM 收集器入口。

  freeway_tisv_run.py tdcs                 # 每日：抓 M03A～M08A（最近 TDCS_LOOKBACK_DAYS 天）→ 建車速資料包 → 發布 R2
  freeway_tisv_run.py motc20               # 每日：抓前一天 CMS／VD 抽樣（含漏掉的日子，最多 MOTC20_CATCHUP_DAYS 天）
  freeway_tisv_run.py motc20 --backfill-start 2026-06-02 --backfill-end 2026-12-01   # 回補，舊到新、可中斷續跑、每天抓完立即歸檔
  freeway_tisv_run.py archive              # 每日：定稿日／完成日打包 S3、核對、刪本機
  freeway_tisv_run.py replay [--init] [--dry-run]   # 只建包＋發布（不抓），--dry-run 只印合併後 index 摘要、不寫 R2
  freeway_tisv_run.py cms [--day YYYY-MM-DD] [--init] [--dry-run]   # 只產國道看板文字回放包＋發布（motc20 每日抓完後也會自動跑一次）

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

import cms_replay  # noqa: E402
import motc20  # noqa: E402
import replay  # noqa: E402
import tdcs  # noqa: E402
import tisv_common as T  # noqa: E402


RECEIPT_NAMES = {"tdcs": "freeway_tdcs", "replay": "freeway_gantry_replay", "freeway_motc20": "freeway_motc20",
                 "archive": "freeway_tisv_archive", "archive_motc20": "freeway_tisv_archive_motc20",
                 "motc20_backfill": "freeway_motc20_backfill",   # 回補獨立名稱，不列入 health_report DEFAULT_TARGETS
                 "freeway_cms_replay": "freeway_cms_replay"}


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


def _busy(name: str, why: str) -> int:
    """鎖被占用：印一行 ok（health_report 的 success_pattern 才不會因為回補佔鎖整天沒成功行而紅燈）並寫收據；
    detail 帶 busy-skipped 好辨識。真正卡住會由執行中那支的 FAILED／滯留告警抓到。"""
    return _finish(name, True, f"busy-skipped: {why}")


def _s3(c):
    return T.s3_client(c) if c["bucket"] else None


def cmd_tdcs(c, a) -> int:
    now = T.now()
    st = tdcs.load_state(c)
    rc = 0
    with T.JobLock(c["state"], "tdcs") as lock:
        if not lock.ok:
            return _busy("tdcs", "上一輪或手動 replay 還在跑")
        client = T.Client(c["state"])
        s3 = _s3(c)
        try:
            summary = tdcs.fetch_window(client, c, st, now, s3)
            rc |= _finish("tdcs", True, f"days={summary['days']} skipped={summary['skipped']} requests={client.n} bytes={client.bytes}",
                          records=client.n, source_date=T.day_str(now - timedelta(days=1)))
        except T.TooManyErrors as e:
            tdcs.save_state(c, st)
            rc |= _finish("tdcs", False, f"連續失敗，停手：{redact_secrets(e)}")
        except Exception as e:  # noqa: BLE001
            tdcs.save_state(c, st)
            rc |= _finish("tdcs", False, f"{type(e).__name__}: {redact_secrets(e)}")
        tdcs.save_state(c, st)
        if rc == 0:
            rc |= _replay(c, st, now, client, a)
        else:
            logging.warning("replay: 略過（本輪 tdcs 抓取失敗，原始檔可能不齊）")
        tdcs.save_state(c, st)
    return rc


def _replay(c, st, now, client, a, dry_run=False, init=False) -> int:
    r2 = T.r2_client()
    if r2 is None:
        # 未設 R2（種子完成前刻意不給）：印 ok 行，health_report 才不會天天報 replay 沒成功
        return _finish("replay", True, "skipped（沒有 R2_* 環境變數，未發布）")
    try:
        s = replay.run(c, r2, st, now, client=client, init=init or getattr(a, "init", False), dry_run=dry_run)
        detail = f"built={s['built']} uploaded={s['uploaded_files']} days_in_index={s['days_in_index']} final_through={s['final_through']}"
        if s["warnings"]:
            detail += f" warnings={len(s['warnings'])}"
        return _finish("replay", True, detail, records=s["built"], source_date=s["final_through"] and s["final_through"].replace("-", "")[:8])
    except Exception as e:  # noqa: BLE001
        return _finish("replay", False, f"{type(e).__name__}: {redact_secrets(e)}")


def cmd_replay(c, a) -> int:
    st = tdcs.load_state(c)
    with T.JobLock(c["state"], "tdcs") as lock:   # 與 tdcs 同一把鎖（tdcs 內建 replay、兩邊都改同一份 state 與 R2 index）
        if not lock.ok:
            return _busy("replay", "tdcs 或另一個 replay 還在跑")
        rc = _replay(c, st, T.now(), T.Client(c["state"]), a, dry_run=a.dry_run, init=a.init)
        if not a.dry_run:
            tdcs.save_state(c, st)
        return rc


def _cms(c, st, now, days, init=False, dry_run=False) -> int:
    """國道看板文字回放：產包＋發布。呼叫端要已持有 motc20 鎖（同時只跑一份、擋住 03:41 歸檔刪檔）。
    自成一份收據 freeway_cms_replay；任何失敗只影響它自己。"""
    name = "freeway_cms_replay"
    try:
        r2 = T.r2_client()
        if r2 is None:
            return _finish(name, True, "skipped（沒有 R2_* 環境變數，未發布）")
        s = cms_replay.run(c, r2, st, now, days, init=init, dry_run=dry_run)
        detail = (f"built={s['built']} uploaded={s['uploaded_files']} index_written={s['index_written']} "
                  f"days_in_index={s['days_in_index']} skipped={len(s['skipped'])}" + (" dry-run" if dry_run else ""))
        return _finish(name, True, detail, records=s["built"], source_date=s["last_date"] and s["last_date"].replace("-", ""))
    except cms_replay.LowMemory as e:
        return _busy(name, f"{redact_secrets(e)}，本輪略過")
    except Exception as e:  # noqa: BLE001
        return _finish(name, False, f"{type(e).__name__}: {redact_secrets(e)}")


def cmd_cms(c, a) -> int:
    st = motc20.load_state(c)
    now = T.now()
    with T.JobLock(c["state"], "motc20") as lock:
        if not lock.ok:
            return _busy("freeway_cms_replay", "motc20（含回補）或另一個 cms 還在跑")
        days = [a.day.replace("-", "")] if a.day else cms_replay.candidate_days(c, st)
        return _cms(c, st, now, days, init=a.init, dry_run=a.dry_run)


def cmd_motc20(c, a) -> int:
    now = T.now()
    st = motc20.load_state(c)
    backfill = bool(a.backfill_start)
    with T.JobLock(c["state"], "motc20") as lock:
        name = "motc20_backfill" if backfill else "freeway_motc20"
        if not lock.ok:
            if backfill:
                logging.info("motc20_backfill: busy（每日任務或另一個回補在跑），略過")
                return 0
            return _busy(name, "回補或上一輪還在跑")
        client = T.Client(c["state"])
        s3 = _s3(c)
        days = motc20.backfill_days(a.backfill_start, a.backfill_end) if backfill else motc20.daily_days(c, st, now)

        def _term(*_):
            raise KeyboardInterrupt
        signal.signal(signal.SIGTERM, _term)
        try:
            res = motc20.run_days(client, c, days, st, now, s3=s3, archive_each=backfill)
            ok = res["failed"] == 0
            rc = _finish(name, ok,
                         f"days={len(days)} {res} requests={client.n} bytes={client.bytes}", records=client.n,
                         source_date=days[-1] if days else None)
        except KeyboardInterrupt:
            logging.warning(f"{name}: 中斷（可續跑；已完成的日子記在 state/motc20_state.json）")
            return 130
        except T.TooManyErrors as e:
            rc = _finish(name, False, f"連續失敗，停手：{redact_secrets(e)}")
        except Exception as e:  # noqa: BLE001
            rc = _finish(name, False, f"{type(e).__name__}: {redact_secrets(e)}")
        if not backfill:   # 回補每天歸檔就刪檔，不在這裡產包（歷史日子走種子）
            try:
                have = set(cms_replay.candidate_days(c, st))
            except Exception as e:  # noqa: BLE001  掃目錄失敗也不能影響 motc20 的結果
                have = set()
                _finish("freeway_cms_replay", False, f"{type(e).__name__}: {redact_secrets(e)}")
            else:
                # 不只今天排到的 days：本機還在的 complete 日子都要試（R2/記憶體當下失敗的日子下輪才補得到；
                # 同日同檔 index 會略過，重跑無副作用）
                _cms(c, st, now, sorted(have))
        return rc


def cmd_archive(c, a) -> int:
    if not c["bucket"]:
        return _finish("archive", False, "S3_BUCKET 未設定")
    now = T.now()
    s3 = _s3(c)
    rc = 0
    # 歸檔會刪本機檔：各段只拿自己那條線的鎖（TDCS 段拿 tdcs 鎖、motc20 段拿 motc20 鎖），
    # busy 只略過自己那段，所以 motc20 回補期間 TDCS（含 M06A）照常歸檔、不在 VM 堆積。
    with T.JobLock(c["state"], "tdcs") as lock:
        if not lock.ok:
            rc |= _busy("archive", "tdcs 或手動 replay 還在跑，TDCS 下次再歸檔")
        else:
            st = tdcs.load_state(c)
            try:
                r1 = tdcs.archive_pass(s3, c, st, now)
                tdcs.save_state(c, st)
                if r1["blocked"]:
                    logging.warning("archive blocked: " + "; ".join(r1["blocked"][:10]))
                rc |= _finish("archive", r1["failed"] == 0, f"tdcs={r1['archived']} blocked={len(r1['blocked'])}")
            except Exception as e:  # noqa: BLE001
                rc |= _finish("archive", False, f"{type(e).__name__}: {redact_secrets(e)}")
    with T.JobLock(c["state"], "motc20") as lock:
        if not lock.ok:
            rc |= _busy("archive_motc20", "motc20（含回補）還在跑，motc20 下次再歸檔")
        else:
            ms = motc20.load_state(c)
            try:
                r2 = motc20.archive_pass(s3, c, ms, now)
                rc |= _finish("archive_motc20", r2["failed"] == 0, f"motc20={r2['archived']}")
            except Exception as e:  # noqa: BLE001
                rc |= _finish("archive_motc20", False, f"{type(e).__name__}: {redact_secrets(e)}")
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
    k = sub.add_parser("cms")
    k.add_argument("--day", help="YYYY-MM-DD；不給＝本機還在的所有 complete 日子")
    k.add_argument("--init", action="store_true", help="允許 R2 沒有 index.json 時從空開始（首次種子前不要用）")
    k.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    if a.cmd == "motc20" and bool(a.backfill_start) != bool(a.backfill_end):
        ap.error("--backfill-start 與 --backfill-end 要一起給")
    a.init = getattr(a, "init", False)
    c = T.cfg()
    if os.environ.get("FREEWAY_DRY_CHECK"):
        logging.info(f"設定 OK：{ {k: str(v) for k, v in c.items()} }")
        return 0
    return {"tdcs": cmd_tdcs, "motc20": cmd_motc20, "archive": cmd_archive, "replay": cmd_replay, "cms": cmd_cms}[a.cmd](c, a)


if __name__ == "__main__":
    sys.exit(main())
