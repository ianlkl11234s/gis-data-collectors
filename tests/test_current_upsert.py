"""storage/current_upsert.py：current 表「資料值沒變就不寫」（逐表 opt-in）。

守門重點：
1. 關閉時 SQL 與舊版逐字相同（行為不變）；
2. 開啟的表是明確白名單（每張都有讀者盤點，見 PR 描述；新增要改這份測試＝逼人看盤點）；
3. 開啟時的 SQL 形狀（比較欄、輪替槽、硬上限、RETURNING）；
4. 收到列數與實際寫入列數分開：統計（收據、mark_write）仍用收到的列數。
"""
import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from storage import bulk
from storage.current_upsert import build_current_upsert_sql, validate_skip_config
from storage.supabase_tables import TABLE_MAP
from tests.test_supabase_writer import writer_with_mock_pool  # noqa: F401  (fixture)

ROOT = Path(__file__).resolve().parent.parent

# 讀者盤點確認可開的表（collector → current 表）。新增請先補盤點並更新這份。
EXPECTED_ENABLED = {
    'youbike': 'live.youbike_current',
    'bus': 'live.bus_current',
    'bus_intercity': 'live.bus_intercity_current',
    'road_congestion': 'live.road_sections_current',
    'parking': 'live.parking_segments_current',
    'parking_offstreet': 'live.parking_lots_current',
    'ship_ais': 'live.ship_current',
    'freeway_vd': 'live.freeway_sections_current',
}


def _legacy_sql(table, cols, key, touch=False):
    update_set = ','.join(f'{c}=EXCLUDED.{c}' for c in cols if c != key)
    if touch:
        update_set += ',updated_at=now()'
    return f"INSERT INTO {table} ({','.join(cols)}) VALUES %s ON CONFLICT ({key}) DO UPDATE SET {update_set}"


def test_opt_in_whitelist_is_exact():
    enabled = {name: cfg for name, cfg in TABLE_MAP.items() if cfg.get('current_skip_unchanged')}
    assert set(enabled) == set(EXPECTED_ENABLED)
    for name, cfg in enabled.items():
        if name == 'freeway_vd':
            continue
        assert cfg['current'] == EXPECTED_ENABLED[name]


def test_all_configs_valid_and_never_with_prune():
    for name, cfg in TABLE_MAP.items():
        skip = cfg.get('current_skip_unchanged')
        if not skip:
            continue
        validate_skip_config(skip, prune_by=cfg.get('current_prune_by'))
        # 硬上限不可小於一整圈輪替，否則槽位形同虛設
        assert skip['max_age_min'] >= skip['slots'] * skip['cadence_min'], name
        if name == 'freeway_vd':
            build_current_upsert_sql('live.freeway_sections_current',
                                     ['section_id', 'travel_speed', 'travel_time', 'congestion_level', 'collected_at'],
                                     'section_id', skip_unchanged=skip)
        else:
            cols = cfg.get('current_columns', cfg['columns'])
            build_current_upsert_sql(cfg['current'], cols, cfg['current_key'],
                                     touch_updated_at=bool(cfg.get('current_touch_updated_at')),
                                     skip_unchanged=skip)


def test_satellite_and_prune_tables_are_not_enabled():
    sat = TABLE_MAP['satellite']
    assert sat.get('current_prune_by') and not sat.get('current_skip_unchanged')
    with pytest.raises(ValueError):
        build_current_upsert_sql('live.x', ['k', 'a', 'collected_at'], 'k',
                                 skip_unchanged={'cadence_min': 1, 'slots': 2, 'max_age_min': 5},
                                 prune_by='collected_at')


def test_disabled_tables_sql_is_byte_identical_to_legacy():
    checked = 0
    for name, cfg in TABLE_MAP.items():
        if not cfg.get('current') or cfg.get('current_skip_unchanged'):
            continue
        if ',' in cfg['current_key']:
            continue  # 複合鍵是後來才有的形狀，舊版沒有對照（test_colife_pm25 另測）
        cols = cfg.get('current_columns', cfg['columns'])
        touch = bool(cfg.get('current_touch_updated_at'))
        got = build_current_upsert_sql(cfg['current'], cols, cfg['current_key'], touch_updated_at=touch)
        assert got == _legacy_sql(cfg['current'], cols, cfg['current_key'], touch), name
        checked += 1
    assert checked >= 5


def test_enabled_sql_shape():
    cfg = TABLE_MAP['road_congestion']
    sql = build_current_upsert_sql(cfg['current'], cfg['columns'], cfg['current_key'],
                                   skip_unchanged=cfg['current_skip_unchanged'])
    assert sql.startswith('INSERT INTO live.road_sections_current AS t (')
    assert 'ON CONFLICT (section_uid) DO UPDATE SET' in sql
    assert sql.endswith('RETURNING 1')
    # 比較欄：不含 key、collected_at、被忽略的 data_collect_time
    cmp_part = sql.split('WHERE ((')[1].split(') IS DISTINCT FROM')[0]
    cols = [c.strip() for c in cmp_part.split(',')]
    assert 't.section_uid' not in cols and 't.collected_at' not in cols and 't.data_collect_time' not in cols
    assert 't.travel_speed' in cols and 't.travel_time' in cols and 't.congestion_level' in cols
    # 輪替槽與硬上限
    assert 'hashtext(t.section_uid::text)' in sql and '%% 4' in sql and '/ 300' in sql
    assert "t.collected_at < now() - interval '60 minutes'" in sql
    # SET 子句仍更新 collected_at（被強制寫入的列時間戳要前進）
    assert 'collected_at=EXCLUDED.collected_at' in sql


def test_geom_must_be_ignored_explicitly():
    with pytest.raises(ValueError, match='geom'):
        build_current_upsert_sql('live.x', ['k', 'lat', 'geom', 'collected_at'], 'k',
                                 skip_unchanged={'cadence_min': 1, 'slots': 2, 'max_age_min': 5})
    sql = build_current_upsert_sql('live.x', ['k', 'lat', 'geom', 'collected_at'], 'k',
                                   skip_unchanged={'cadence_min': 1, 'slots': 2, 'max_age_min': 5,
                                                   'ignore_cols': ['geom']})
    assert 'geom=EXCLUDED.geom' in sql  # 被寫入時 geom 一起更新
    assert 't.geom' not in sql


def test_touch_updated_at_and_custom_ts_col():
    sql = build_current_upsert_sql('live.x', ['k', 'a'], 'k', touch_updated_at=True,
                                   skip_unchanged={'cadence_min': 60, 'slots': 3, 'max_age_min': 180,
                                                   'ts_col': 'updated_at'})
    assert ',updated_at=now() WHERE' in sql
    assert 't.updated_at IS NULL OR t.updated_at < now()' in sql
    assert '(t.a) IS DISTINCT FROM (EXCLUDED.a)' in sql


@pytest.mark.parametrize('bad', [{}, {'cadence_min': 5, 'slots': 0, 'max_age_min': 10},
                                 {'cadence_min': '5', 'slots': 2, 'max_age_min': 10},
                                 {'cadence_min': 5, 'slots': 2}])
def test_invalid_config_rejected(bad):
    with pytest.raises(ValueError):
        validate_skip_config(bad)


def test_bulk_accepts_generated_sql():
    """產生的 SQL 要能被 storage.bulk 的固定形狀轉換（alias、tail 無參數）。"""
    cfg = TABLE_MAP['youbike']
    sql = build_current_upsert_sql(cfg['current'], cfg['columns'], cfg['current_key'],
                                   skip_unchanged=cfg['current_skip_unchanged'])
    types = {c: ('text', 'text') for c in cfg['columns']}
    fixed, spec = bulk.build_insert_sql(sql, types)
    assert fixed.startswith('INSERT INTO live.youbike_current AS t (')
    assert 'json_to_recordset(%s::json)' in fixed
    assert fixed.count('%s') == 1


def test_vm_ship_sql_matches_main_repo(monkeypatch):
    monkeypatch.setenv('SUPABASE_DB_URL', 'postgresql://invalid/none')
    monkeypatch.syspath_prepend(str(ROOT / 'external' / 'vm_common'))
    monkeypatch.syspath_prepend(str(ROOT / 'external' / 'ship_ais_vm'))
    sys.modules.pop('ship_ais_collect', None)
    import ship_ais_collect as S

    cfg = TABLE_MAP['ship_ais']
    for flag, skip in ((False, None), (True, cfg['current_skip_unchanged'])):
        expected = build_current_upsert_sql(cfg['current'], cfg['current_columns'], cfg['current_key'],
                                            skip_unchanged=skip)
        assert S.build_current_sql(flag) == expected
    assert S.SKIP_UNCHANGED is False  # 預設關閉


# ── 寫入路徑：收到列數／實際寫入列數分開 ───────────────────────────────

def _writer(writer_with_mock_pool):
    writer, mock_pool = writer_with_mock_pool
    mock_pool.statement_timeout_ms = 30_000
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = MagicMock()
    conn.cursor.return_value.__exit__.return_value = None
    return writer, conn


def test_generic_path_enabled_logs_received_vs_written(writer_with_mock_pool, monkeypatch, caplog):
    writer, conn = _writer(writer_with_mock_pool)
    calls = []

    def fake(cur, sql, values, page_size=100, template=None, fetch=False):
        calls.append((sql, len(values), fetch))
        return [(1,)] if fetch else None

    monkeypatch.setattr('storage.supabase_writer.execute_values', fake)
    records = [{'station_uid': f'S{i}', 'city': 'Taipei', 'available_rent': 1, 'available_return': 2,
                'total': 3, 'collected_at': '2026-09-01T12:00:00+08:00'} for i in range(5)]
    with caplog.at_level('INFO'):
        rows = writer._write_to_db(conn, 'youbike', records, datetime(2026, 9, 1, 12, 0, 0))
    cur_calls = [c for c in calls if 'youbike_current' in c[0]]
    assert len(cur_calls) == 1 and cur_calls[0][2] is True and 'IS DISTINCT FROM' in cur_calls[0][0]
    assert cur_calls[0][1] == 5
    assert '收到 5 列／實際寫入 1 列' in caplog.text
    # history 照寫、回傳的新增列數（給收據）與關閉時相同＝送出列數 5
    hist = [c for c in calls if 'youbike_snapshots' in c[0]]
    assert hist and hist[0][1] == 5
    assert rows == (5, 'append')


def test_generic_path_disabled_table_unchanged(writer_with_mock_pool, monkeypatch):
    writer, conn = _writer(writer_with_mock_pool)
    calls = []

    def fake(cur, sql, values, page_size=100, template=None):  # 沒有 fetch 參數：若被傳入會 TypeError
        calls.append(sql)

    monkeypatch.setattr('storage.supabase_writer.execute_values', fake)
    records = [{'plate_numb': 'P1', 'operator_id': 'O', 'route_uid': 'R', 'sub_route_uid': 'SR',
                'sub_route_name': 'n', 'taiwan_trip_name': 't', 'direction': 0, 'lat': 1.0, 'lng': 2.0,
                'speed': 3, 'azimuth': 4, 'gps_time': '2026-09-01T12:00:00+08:00',
                'collected_at': '2026-09-01T12:00:00+08:00'}]
    writer._write_to_db(conn, 'tourist_shuttle', records, datetime(2026, 9, 1, 12, 0, 0))
    cur_sql = [s for s in calls if 'tourist_shuttle_current' in s]
    assert cur_sql == [_legacy_sql('live.tourist_shuttle_current',
                                   TABLE_MAP['tourist_shuttle']['columns'], 'plate_numb')]


def test_freeway_path_uses_skip_sql_and_keeps_counts(writer_with_mock_pool, monkeypatch, caplog):
    writer, conn = _writer(writer_with_mock_pool)
    calls = []

    def fake(cur, sql, values, page_size=100, template=None, fetch=False):
        calls.append((sql, len(values), fetch))
        return [] if fetch else None

    monkeypatch.setattr('storage.supabase_writer.execute_values', fake)
    sections = [{'_type': 'section', 'section_id': f'F{i}', 'travel_speed': 90.0, 'travel_time': 10,
                 'congestion_level': 1, 'collected_at': '2026-09-01T12:00:00+08:00'} for i in range(3)]
    with caplog.at_level('INFO'):
        writer._write_multi_table(conn, 'freeway_vd', sections)
    cur_calls = [c for c in calls if 'freeway_sections_current' in c[0]]
    assert len(cur_calls) == 1 and cur_calls[0][2] is True and 'IS DISTINCT FROM' in cur_calls[0][0]
    hist = [c for c in calls if 'INTO live.freeway_sections (' in c[0]]
    assert hist and hist[0][1] == 3  # history 照常全量
    assert '收到 3 列／實際寫入 0 列' in caplog.text
