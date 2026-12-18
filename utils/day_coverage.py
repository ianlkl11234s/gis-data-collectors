"""重算前檢查「這一天的原始資料是否完整」。

保留期是滾動刪除：最舊的那一天，前幾個小時常已被清掉。這時重算日彙總會比原值少
（2026-12-17 船位 06-20、2026-12-18 ISR 11-18 兩次都是這樣，事後才還原）。
重算過去的日子前，先看該日第一筆的時間；晚於當日開始＋slack 的日子視為不完整，跳過並列出。
"""
from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Iterable

_IDENT = re.compile(r"^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$")
DEFAULT_SLACK_MINUTES = 30


def _ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"不合法的表或欄位名稱：{name!r}")
    return name


def first_record_minutes(conn, table: str, ts_col: str, day: date, tz: str = "Asia/Taipei") -> float | None:
    """該日（tz 當地日）第一筆距當日 00:00 幾分鐘；整天沒有資料回 None。

    單日 ORDER BY ... LIMIT 1，走 ts 欄位索引，大表也只讀一列。
    """
    sql = (
        f"SELECT EXTRACT(EPOCH FROM ({_ident(ts_col)} AT TIME ZONE %(tz)s) - %(day)s::timestamp) / 60 "
        f"FROM {_ident(table)} "
        f"WHERE {_ident(ts_col)} >= (%(day)s::timestamp AT TIME ZONE %(tz)s) "
        f"AND {_ident(ts_col)} < ((%(day)s::date + 1)::timestamp AT TIME ZONE %(tz)s) "
        f"ORDER BY {_ident(ts_col)} LIMIT 1"
    )
    with conn.cursor() as cur:
        cur.execute(sql, {"tz": tz, "day": day.isoformat()})
        row = cur.fetchone()
    return None if row is None else float(row[0])


def incomplete_days(conn, table: str, ts_col: str, days: Iterable[date],
                    slack_minutes: float = DEFAULT_SLACK_MINUTES, tz: str = "Asia/Taipei") -> dict[date, float | None]:
    """回傳不完整的日子 → 第一筆的分鐘數（None＝整天沒資料）。完整的日子不列。"""
    out: dict[date, float | None] = {}
    for d in days:
        m = first_record_minutes(conn, table, ts_col, d, tz)
        if m is None or m > slack_minutes:
            out[d] = m
    return out


def date_range(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def describe(bad: dict[date, float | None]) -> str:
    if not bad:
        return "全部完整"
    parts = []
    for d, m in sorted(bad.items()):
        parts.append(f"{d}（整天沒資料）" if m is None else f"{d}（第一筆在 {int(m // 60):02d}:{int(m % 60):02d}）")
    return "不完整、跳過：" + "、".join(parts)
