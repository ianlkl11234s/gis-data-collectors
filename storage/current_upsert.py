"""`*_current` 表 upsert 的 SQL 產生器（含「資料值沒變就不寫」opt-in）。

背景：current 表每輪全量 `ON CONFLICT DO UPDATE`，沒變的列也產生新版本與 WAL。
開啟 `current_skip_unchanged` 的表，只在下列任一條件成立時才更新該列：

1. 資料欄位有變（`IS DISTINCT FROM`，NULL 安全）；
2. 輪替槽（heartbeat）：每輪強制寫入 key 雜湊落在本輪槽位的列（約 1/slots 的列），
   所以**表層級的 max(時間欄) 每輪都會前進**（health_snapshot／日報／staleness 的
   新鮮度判斷靠它），不論資料有沒有變；
3. 列的時間欄超過 `max_age_min` 沒更新（硬上限，不論槽位對不對得上）。

設定（TABLE_MAP 的 `current_skip_unchanged`，缺省或 None＝關閉，SQL 與舊版逐字相同）：
- ignore_cols：不參與比較的欄位。時間欄（collected_at 等）自動排除；
  「上游時間」欄（如 data_collect_time）只有確認沒有任何讀者用 current 的該欄才能列入。
  geom 不可參與比較（geometry 的 `=` 語意不明確），要列入 ignore_cols，改比 lat/lng。
- cadence_min：槽位寬度（分鐘），填 collector 的執行間隔。
- slots：槽數（每輪約強制寫 1/slots 的列；每列至少每 slots×cadence 分鐘寫一次）。
- max_age_min：每列最久多久沒寫就強制寫（建議 ≥ slots×cadence_min）。
- ts_col：時間欄，預設 collected_at。

模運算在 SQL 文字裡寫成 `%%`（bulk／psycopg2 以參數執行，單獨的 `%` 會被當格式字元，2026-11-30 本機實測踩到）。

不可與 `current_prune_by` 並用（prune 以 collected_at 刪「本輪沒 upsert 到」的列，會誤刪被略過的列）。
"""
from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence

_REQUIRED = ('cadence_min', 'slots', 'max_age_min')


def validate_skip_config(cfg: Mapping[str, Any], *, prune_by: Optional[str] = None) -> None:
    missing = [k for k in _REQUIRED if k not in cfg]
    if missing:
        raise ValueError(f'current_skip_unchanged 缺少設定：{missing}')
    for k in _REQUIRED:
        v = cfg[k]
        if not isinstance(v, int) or isinstance(v, bool) or v < 1:
            raise ValueError(f'current_skip_unchanged.{k} 必須是正整數：{v!r}')
    if prune_by:
        raise ValueError('current_skip_unchanged 不可與 current_prune_by 並用')


def build_current_upsert_sql(
    table: str,
    columns: Sequence[str],
    key: str,
    *,
    touch_updated_at: bool = False,
    skip_unchanged: Optional[Mapping[str, Any]] = None,
    prune_by: Optional[str] = None,
) -> str:
    """回傳 `INSERT ... VALUES %s ON CONFLICT (key) DO UPDATE ...`（交給 bulk.execute_values）。"""
    cols = list(columns)
    keys = key.split(',')
    update_set = ','.join(f'{c}=EXCLUDED.{c}' for c in cols if c not in keys)
    if touch_updated_at:
        update_set += ',updated_at=now()'
    col_names = ','.join(cols)
    if not skip_unchanged:
        # 與舊版逐字相同（opt-in 關閉時行為不變）
        return f"INSERT INTO {table} ({col_names}) VALUES %s ON CONFLICT ({key}) DO UPDATE SET {update_set}"

    validate_skip_config(skip_unchanged, prune_by=prune_by)
    if len(keys) > 1:
        raise ValueError(f'{table}: current_skip_unchanged 不支援複合鍵')
    ts = skip_unchanged.get('ts_col', 'collected_at')
    ignore = set(skip_unchanged.get('ignore_cols', ())) | {key, ts}
    compare = [c for c in cols if c not in ignore]
    if not compare:
        raise ValueError(f'{table}: current_skip_unchanged 沒有可比較的資料欄')
    if 'geom' in compare:
        raise ValueError(f'{table}: geom 不可參與比較，請列入 ignore_cols（改比 lat/lng）')
    slots = skip_unchanged['slots']
    slot_sec = skip_unchanged['cadence_min'] * 60
    max_age = skip_unchanged['max_age_min']
    changed = f"({', '.join('t.' + c for c in compare)}) IS DISTINCT FROM ({', '.join('EXCLUDED.' + c for c in compare)})"
    slot = f"(abs(hashtext(t.{key}::text)::bigint) %% {slots}) = ((extract(epoch FROM now())::bigint / {slot_sec}) %% {slots})"
    aged = f"t.{ts} IS NULL OR t.{ts} < now() - interval '{max_age} minutes'"
    return (
        f"INSERT INTO {table} AS t ({col_names}) VALUES %s ON CONFLICT ({key}) DO UPDATE SET {update_set} "
        f"WHERE ({changed}) OR ({slot}) OR ({aged}) RETURNING 1"
    )
