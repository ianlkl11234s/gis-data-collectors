#!/usr/bin/env python3
"""重算日彙總前，先列出哪些日子的原始資料已被保留期吃掉一部分（唯讀）。

用法：
    python3 scripts/check_day_complete.py --table live.satellite_passes --ts pass_start_utc \\
        --start 2026-11-18 --end 2026-12-15
    # 船位：--table live.ship_positions --ts collected_at
有不完整的日子時 exit 1，方便在一次性重算腳本裡 `|| exit` 擋下（或改成只重算完整的日子）。
"""
import argparse
import os
import sys
from datetime import date

import psycopg2

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utils.day_coverage import DEFAULT_SLACK_MINUTES, date_range, describe, incomplete_days  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--table", required=True)
    ap.add_argument("--ts", required=True, help="時間欄位（timestamptz）")
    ap.add_argument("--start", required=True, help="台北日 YYYY-MM-DD")
    ap.add_argument("--end", required=True, help="台北日 YYYY-MM-DD（含）")
    ap.add_argument("--slack-minutes", type=float, default=DEFAULT_SLACK_MINUTES)
    ap.add_argument("--tz", default="Asia/Taipei")
    a = ap.parse_args(argv)
    from config import SUPABASE_DB_URL
    conn = psycopg2.connect(os.getenv("DATABASE_POOL_URL") or SUPABASE_DB_URL)
    try:
        with conn.cursor() as cur:
            cur.execute("BEGIN READ ONLY")
            cur.execute("SET LOCAL statement_timeout = '60s'")
        bad = incomplete_days(conn, a.table, a.ts,
                              date_range(date.fromisoformat(a.start), date.fromisoformat(a.end)),
                              a.slack_minutes, a.tz)
        conn.rollback()
    finally:
        conn.close()
    print(describe(bad))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
