"""earthquake_catalog._existing_count：查詢邊界要與入庫的 occurred_at 同為 +08:00 口徑。"""
from __future__ import annotations

from unittest.mock import MagicMock

from collectors.earthquake_catalog import EarthquakeCatalogCollector


def test_existing_count_normalizes_naive_bounds_to_taipei():
    c = EarthquakeCatalogCollector.__new__(EarthquakeCatalogCollector)
    cur = MagicMock()
    cur.fetchone.return_value = (5,)
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cur
    w = MagicMock()
    w.with_conn.return_value.__enter__.return_value = conn
    c.supabase_writer = w

    assert c._existing_count("2026-01-01 00:00:00", "2026-01-02 12:30:00") == 5
    params = cur.execute.call_args[0][1]
    assert params == ("2026-01-01 00:00:00+08:00", "2026-01-02 12:30:00+08:00")
