"""
中國衛星每日通過台灣彙總（legacy bbox + audited ISR 領海聚合）

每日跑一次，補算「昨天 + 前天」（前天用來蓋掉昨天跑時 TLE 還沒到齊的）：
1. 從 live.satellite_tle_history 撈出當天每顆中國軍偵衛星最新 TLE
2. SGP4 採樣 30s 一整天，偵測進出台灣 bbox → 寫進 live.satellite_passes
3. UPDATE counties[] = 對 spatial.county_boundaries 做 ST_Intersects
4. 重算 live.satellite_passes_daily 那兩天的 legacy bbox 彙總
5. 呼叫 public.refresh_isr_satellite_passes_daily()，以 registry + 12 浬
   領海 polygon 重建 Monitor 使用的 pre-aggregate

這個 collector 不寫 supabase_writer 表（直接用 SQL），run() 回 dict 給 base 統計用。
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta, timezone

import config
from collectors.base import BaseCollector
from storage.db import connect_supabase, local_statement_timeout

# 重用 scripts/ 內的核心函數，避免邏輯重複
SCRIPT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'scripts')
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)
from backfill_satellite_passes import (  # noqa: E402
    fetch_cn_tles_for_day, insert_passes, update_counties_for_range,
    rebuild_daily, detect_passes_for_day,
)
from sgp4.api import Satrec  # noqa: E402

logger = logging.getLogger(__name__)


class SatellitePassesDailyCollector(BaseCollector):
    """每日中國衛星通過彙總（補昨天 + 前天）。"""

    name = "satellite_passes_daily"
    interval_minutes = config.SATELLITE_PASSES_DAILY_INTERVAL
    # SGP4 ~40s + UPDATE/SP，最壞 1-3 分鐘；給 10 分鐘 budget 觸發超時 warning
    COLLECT_TIMEOUT = 600
    # 5 分鐘：容納 update_counties_for_range 空間 join＋rebuild_daily SP。
    STATEMENT_TIMEOUT_MS = 300_000
    ISR_TIER_MODES = (
        "confirmed_only",
        "confirmed_plus_dual_use",
        "all_non_excluded",
    )

    def collect(self) -> dict:
        if not config.SUPABASE_DB_URL:
            raise RuntimeError("SUPABASE_DB_URL 未設定")

        # 算昨天 + 前天兩天，蓋掉前一日跑時 TLE 不齊的 row
        today_utc = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0)
        days = [today_utc - timedelta(days=2), today_utc - timedelta(days=1)]

        # autocommit=True：避免 SGP4 那段 ~40s 純 Python idle 落在 transaction
        # 內被 idle_in_transaction_session_timeout 砍掉（Supavisor SSL 斷線根因）。
        # statement_timeout 拉長到 5 分鐘：容納 update_counties_for_range 空間 join
        # + rebuild_daily SP。
        conn = connect_supabase(autocommit=True, statement_timeout_ms=self.STATEMENT_TIMEOUT_MS)
        # 啟動參數的 timeout 經 pooler 會被丟棄，每段 DB 工作另用 SET LOCAL（with-conn-timeout）。

        def bounded():
            return local_statement_timeout(conn, self.STATEMENT_TIMEOUT_MS)
        try:
            stats = {
                'days_processed': [],
                'total_passes_inserted': 0,
                'counties_updated': 0,
                'daily_rows_rebuilt': 0,
                'isr_daily_rows_refreshed': 0,
                'sgp4_errors': 0,
            }

            for day in days:
                with bounded():
                    sats = fetch_cn_tles_for_day(conn, day, groups=None)
                if not sats:
                    logger.warning(f"[{self.name}] {day.date()} 無 TLE 可用")
                    continue

                day_passes = []
                bad = 0
                for s in sats:
                    try:
                        sr = Satrec.twoline2rv(s['tle_line1'], s['tle_line2'])
                    except Exception:
                        bad += 1
                        continue
                    day_passes.extend(detect_passes_for_day(sr, day, s))

                with bounded():
                    inserted = insert_passes(conn, day_passes)
                stats['days_processed'].append({
                    'date': day.date().isoformat(),
                    'sats': len(sats),
                    'passes_computed': len(day_passes),
                    'passes_inserted': inserted,
                    'sgp4_errors': bad,
                })
                stats['total_passes_inserted'] += inserted
                stats['sgp4_errors'] += bad
                logger.info(
                    f"[{self.name}] {day.date()} sats={len(sats)} "
                    f"passes={len(day_passes)} inserted={inserted}")

            # 補 counties[] + 重建 daily
            with bounded():
                stats['counties_updated'] = update_counties_for_range(
                    conn, days[0], days[-1])
            with bounded():
                stats['daily_rows_rebuilt'] = rebuild_daily(conn, days[0], days[-1])
            with bounded():
                stats['isr_daily_rows_refreshed'] = self._refresh_isr_daily(conn, days)
            self._report_direct_write_heartbeat(
                conn, stats['isr_daily_rows_refreshed'])
            logger.info(
                f"[{self.name}] counties updated={stats['counties_updated']} "
                f"daily_rebuilt={stats['daily_rows_rebuilt']} "
                f"isr_daily_refreshed={stats['isr_daily_rows_refreshed']}")
        finally:
            conn.close()

        return {
            'fetch_time': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),
            'data': [],  # 不走 supabase_writer，這裡留空避免被當作未知 table 寫入
            **stats,
        }

    def _refresh_isr_daily(self, conn, days: list[datetime]) -> int:
        """重建 audited ISR 領海日彙總；advisory lock 由 DB function 保護。"""
        refreshed = 0
        with conn.cursor() as cur:
            for day in days:
                for tier_mode in self.ISR_TIER_MODES:
                    cur.execute(
                        "SELECT public.refresh_isr_satellite_passes_daily(%s::date, %s, %s)",
                        (day.date(), "twmain_12nm", tier_mode),
                    )
                    row = cur.fetchone()
                    refreshed += int(row[0] or 0) if row else 0
        return refreshed

    def _report_direct_write_heartbeat(self, conn, records: int) -> None:
        """直接 SQL collector 沒有 writer records，需自行留下成功 heartbeat。"""
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT public.report_collector_heartbeat(%s, %s, %s, %s)",
                    (self.name, True, records, None),
                )
        except Exception as exc:  # heartbeat 與 SupabaseWriter 一樣採 best-effort
            logger.warning("[%s] heartbeat 回報失敗: %s", self.name, exc)
