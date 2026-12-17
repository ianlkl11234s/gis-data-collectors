"""0 筆心跳的尾巴（COL-ZERO-1）：「因例外而空」不可寫成功心跳，「正常抓到 0 筆」照寫。

走真的 collect() → BaseCollector.run() → SupabaseWriter.write()，只 mock 上游抓取與連線池，
用 _report_heartbeat 的呼叫紀錄判斷 metadata.collector_status 會收到什麼。
"""

from unittest.mock import MagicMock, patch

import pytest
import requests

from tests.test_supabase_writer import writer_with_mock_pool  # noqa: F401（pytest fixture）


def _prepare(collector_cls, writer):
    """繞過 BaseCollector.__init__（不建 storage／不連線），接上測試用 writer。"""
    c = collector_cls.__new__(collector_cls)
    c.storage = MagicMock()
    c.storage.save.return_value = '/tmp/fake.json'
    c.supabase_writer = writer
    c.last_run = None
    c.last_success_at = None
    c.run_count = 0
    c.error_count = 0
    c.consecutive_errors = 0
    return c


def _run(c, writer):
    with patch.object(writer, '_report_heartbeat') as hb, \
            patch('collectors.base.notify_error'), patch('collectors.base.notify_success'):
        stats = c.run()
    return stats, [call.args[:3] for call in hb.call_args_list]


# ── 代表 1：collect() 直接吞例外（wic_sewer；同型 wic_evacuate／wic_pumb／tpml_seat／uswg）──

def test_wic_sewer_fetch_exception_no_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.wic_sewer import WicSewerCollector
    c = _prepare(WicSewerCollector, writer)
    c._fetch = MagicMock(side_effect=requests.ConnectionError('reset'))
    stats, hbs = _run(c, writer)
    assert 'error' in stats and c.last_success_at is None
    assert not any(success for _, success, _ in hbs)


def test_wic_sewer_normal_zero_rows_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.wic_sewer import WicSewerCollector
    c = _prepare(WicSewerCollector, writer)
    c._fetch = MagicMock(return_value=[])
    stats, hbs = _run(c, writer)
    assert 'error' not in stats
    assert hbs == [(c.name, True, 0)]


# ── 代表 2：多來源迴圈，每個來源都拋例外（youbike；同型 bus／parking／road_congestion…）──

def _youbike(writer, fetch):
    from collectors.youbike import YouBikeCollector
    c = _prepare(YouBikeCollector, writer)
    c.cities = ['Taipei', 'NewTaipei']
    c._fetch_city = MagicMock(side_effect=fetch)
    return c


@patch('collectors.youbike.time.sleep')
def test_youbike_all_cities_fail_no_success_heartbeat(_sleep, writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    c = _youbike(writer, requests.Timeout('timed out'))
    stats, hbs = _run(c, writer)
    assert 'error' in stats
    assert not any(success for _, success, _ in hbs)


@patch('collectors.youbike.time.sleep')
def test_youbike_cities_ok_but_empty_success_heartbeat(_sleep, writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    c = _youbike(writer, lambda city: [])
    stats, hbs = _run(c, writer)
    assert 'error' not in stats
    assert hbs == [(c.name, True, 0)]


# ── 代表 3：列表抓取失敗被吞成空清單（pla_activity_daily）──

def test_pla_activity_list_failure_no_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.pla_activity_daily import PlaActivityDailyCollector
    c = _prepare(PlaActivityDailyCollector, writer)
    c._fetch_list_ids = MagicMock(side_effect=requests.ConnectionError('reset'))
    stats, hbs = _run(c, writer)
    assert 'error' in stats
    assert not any(success for _, success, _ in hbs)


def test_pla_activity_empty_list_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.pla_activity_daily import PlaActivityDailyCollector
    c = _prepare(PlaActivityDailyCollector, writer)
    c._fetch_list_ids = MagicMock(return_value=[])
    stats, hbs = _run(c, writer)
    assert 'error' not in stats
    assert hbs == [(c.name, True, 0)]


# ── 代表 4：helper 吞例外回 None（jtwc RSS）vs 上游正常但沒有颱風 ──

def test_jtwc_rss_failure_no_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.global_climate.jtwc import JtwcCollector
    c = _prepare(JtwcCollector, writer)
    c._fetch_text = MagicMock(return_value=None)
    stats, hbs = _run(c, writer)
    assert 'error' in stats
    assert not any(success for _, success, _ in hbs)


def test_jtwc_no_active_storm_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.global_climate.jtwc import JtwcCollector
    c = _prepare(JtwcCollector, writer)
    c._fetch_text = MagicMock(return_value='<rss><channel></channel></rss>')
    stats, hbs = _run(c, writer)
    assert 'error' not in stats
    assert hbs == [(c.name, True, 0)]


def test_collector_error_with_zero_rows_writes_one_failure_heartbeat(writer_with_mock_pool):  # noqa: F811
    """帶 _collector_error 且 0 筆：writer 記一次失敗心跳（原本整輪不動，#203 副作用），
    run() 不再重複補報。"""
    writer, _ = writer_with_mock_pool
    from collectors.wic_pumb import WicPumbCollector
    c = _prepare(WicPumbCollector, writer)
    c._fetch = MagicMock(side_effect=requests.ConnectionError('reset'))
    stats, hbs = _run(c, writer)
    assert 'error' in stats and c.last_success_at is None
    assert hbs == [(c.name, False, 0)]


def test_zero_rows_failure_heartbeat_error_redacted_and_truncated(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    with patch.object(writer, '_report_heartbeat') as hb:
        assert writer.write('wic_pumb', {'data': [], '_collector_error': _LEAKY + 'x' * 500}, None) is True
    (name, success, records, error), = [call.args for call in hb.call_args_list]
    assert (name, success, records) == ('wic_pumb', False, 0)
    assert 'SECRET123' not in error and len(error) <= 200


# ── 不經 writer 回報心跳的 opt-in collector（heartbeat_without_writer）──

def _jma_typhoon(writer, fetch_json):
    from collectors.global_climate.jma_typhoon import JmaTyphoonCollector
    c = _prepare(JmaTyphoonCollector, writer)
    c._fetch_json = fetch_json
    return c


def test_typhoon_no_active_storm_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    c = _jma_typhoon(writer, lambda url: [])
    stats, hbs = _run(c, writer)
    assert 'error' not in stats and stats['status'] == 'no_active_storm'
    assert hbs == [(c.name, True, 0)]
    c.storage.save.assert_not_called()


def test_typhoon_fetch_exception_failure_heartbeat_only(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.global_climate.jma_typhoon import JmaFetchError

    def fail(url):
        raise JmaFetchError('timeout')
    c = _jma_typhoon(writer, fail)
    stats, hbs = _run(c, writer)
    assert 'error' in stats and c.last_success_at is None
    assert hbs == [(c.name, False, 0)]


def test_typhoon_with_rows_heartbeat_from_writer_only(writer_with_mock_pool):  # noqa: F811
    """有 data 且有 transformer → 心跳由 writer 發，base 不重複。"""
    writer, _ = writer_with_mock_pool
    c = _jma_typhoon(writer, lambda url: [])
    c.collect = MagicMock(return_value={'status': 'ok', 'data': []})
    _, hbs = _run(c, writer)
    assert hbs == [(c.name, True, 0)]


def test_tra_static_success_heartbeat_without_db_write(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.tra_static import TRAStaticCollector
    c = _prepare(TRAStaticCollector, writer)
    c.collect = MagicMock(return_value={'fetch_time': 't', 'data': {'stations': {'count': 0, 'data': []}}})
    stats, hbs = _run(c, writer)
    assert 'error' not in stats
    assert hbs == [(c.name, True, 0)]


def test_tra_static_exception_failure_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.tra_static import TRAStaticCollector
    c = _prepare(TRAStaticCollector, writer)
    c.collect = MagicMock(side_effect=requests.ConnectionError(_LEAKY))
    stats, hbs = _run(c, writer)
    assert 'error' in stats
    assert hbs == [(c.name, False, 0)]


def test_opt_out_collector_without_data_gets_no_base_heartbeat(writer_with_mock_pool):  # noqa: F811
    """未 opt-in 的 collector 行為不變：不帶 data 的成功輪次不發心跳。"""
    writer, _ = writer_with_mock_pool
    from collectors.wic_pumb import WicPumbCollector
    c = _prepare(WicPumbCollector, writer)
    assert WicPumbCollector.heartbeat_without_writer is False
    c.collect = MagicMock(return_value={'status': 'idle'})
    _, hbs = _run(c, writer)
    assert hbs == []


# ── 存檔不可帶金鑰：collect() 的 result 會原樣存本機 JSON 並歸檔 S3（base.run → storage.save）──

_LEAKY = 'HTTPSConnectionPool: https://opendata.cwa.gov.tw/api?Authorization=SECRET123&format=JSON'


def _saved_text(c):
    import json
    return json.dumps([call.args for call in c.storage.save.call_args_list], ensure_ascii=False, default=str)


def test_wic_sewer_error_fields_redacted_in_saved_result(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.wic_sewer import WicSewerCollector
    c = _prepare(WicSewerCollector, writer)
    c._fetch = MagicMock(side_effect=requests.ConnectionError(_LEAKY))
    stats, _ = _run(c, writer)
    saved = _saved_text(c)
    assert 'Authorization=' in saved          # 確實存了錯誤欄位
    assert 'SECRET123' not in saved and 'SECRET123' not in str(stats)


def test_pla_activity_list_error_redacted_in_saved_result(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.pla_activity_daily import PlaActivityDailyCollector
    c = _prepare(PlaActivityDailyCollector, writer)
    c._fetch_list_ids = MagicMock(side_effect=requests.ConnectionError(_LEAKY))
    stats, _ = _run(c, writer)
    saved = _saved_text(c)
    assert '_collector_error' in saved
    assert 'SECRET123' not in saved and 'SECRET123' not in str(stats)


# ── COL-ZERO-2：寫了幾筆但帶錯誤、以及三支沒有 transformer 的收集器 ──

def test_rows_written_with_collector_error_reports_failure_once(writer_with_mock_pool):  # noqa: F811
    """部分城市失敗但仍寫入幾筆：writer 直接記一次失敗（含筆數），不先記成功（COL-ZERO-2）。
    連跑兩輪都只有失敗心跳 → consecutive_errors 會累加到告警門檻、一輪只一張執行收據。"""
    writer, _ = writer_with_mock_pool
    from collectors.wic_pumb import WicPumbCollector
    c = _prepare(WicPumbCollector, writer)
    c.collect = MagicMock(return_value={'data': [{'x': 1}], '_collector_error': 'city B down'})
    with patch.object(writer, '_transform', return_value=[{'x': 1}, {'x': 2}]), \
            patch.object(writer, '_write_to_db', return_value=2):
        for _ in range(2):
            stats, hbs = _run(c, writer)
            assert 'error' in stats
            assert hbs == [(c.name, False, 2)]

def test_parking_ref_all_sources_failed_is_failure(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    import config
    from collectors.parking_ref import ParkingRefCollector
    c = _prepare(ParkingRefCollector, writer)
    c._fetch = MagicMock(side_effect=requests.ConnectionError('tdx down'))
    with patch.object(config, 'SUPABASE_DB_URL', 'postgres://x'), \
            patch('collectors.parking_ref.connect_supabase') as conn:
        stats, hbs = _run(c, writer)
    assert 'error' in stats and not conn.called
    assert hbs == [(c.name, False, 0)]


def test_parking_ref_success_gets_base_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.parking_ref import ParkingRefCollector
    c = _prepare(ParkingRefCollector, writer)
    c.collect = MagicMock(return_value={'fetch_time': 't', 'data': [], 'lots_upserted': 3})
    stats, hbs = _run(c, writer)
    assert 'error' not in stats
    assert hbs == [(c.name, True, 0)]


def test_climate_bake_partial_success_heartbeat(writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    from collectors.global_climate.climate_bake import ClimateBakeCollector
    c = _prepare(ClimateBakeCollector, writer)
    c.collect = MagicMock(return_value={'baked': [{}], 'failed': [{'dataset': 'dust'}], 'ok_count': 1})
    stats, hbs = _run(c, writer)
    assert hbs == [(c.name, True, 0)]
    c.collect = MagicMock(side_effect=RuntimeError('全部烤圖失敗'))
    stats, hbs = _run(c, writer)
    assert hbs == [(c.name, False, 0)]


def _waste(writer, osrm_exc):
    from collectors.waste_match import WasteMatchCollector, Trip
    c = _prepare(WasteMatchCollector, writer)
    from datetime import date
    c.target_days = [date(2026, 12, 16)]
    c.cities = ['tainan']
    trip = Trip(city='tainan', vehicle_no='A', route_id=None, trip_id=1,
                started_at='s', ended_at='e', points=[object(), object()])
    c._connect = MagicMock()
    c._find_unmatched_trips = MagicMock(return_value=[trip])
    c._record_attempt = MagicMock()
    c._call_osrm = MagicMock(side_effect=osrm_exc)
    return c


@patch('collectors.waste_match.time.sleep')
@patch('collectors.waste_match._chunks_with_overlap', return_value=[(0, ['p'])])
def test_waste_match_osrm_unreachable_is_failure(_chunks, _sleep, writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    c = _waste(writer, requests.ConnectionError('osrm down'))
    stats, hbs = _run(c, writer)
    assert 'error' in stats
    assert hbs == [(c.name, False, 0)]
    # 連不上的趟次不寫 attempt，下輪會重試
    c._record_attempt.assert_not_called()


@patch('collectors.waste_match.time.sleep')
@patch('collectors.waste_match._chunks_with_overlap', return_value=[(0, ['p'])])
def test_waste_match_nomatch_is_still_success(_chunks, _sleep, writer_with_mock_pool):  # noqa: F811
    writer, _ = writer_with_mock_pool
    c = _waste(writer, RuntimeError('OSRM match failed: NoMatch'))
    stats, hbs = _run(c, writer)
    assert 'error' not in stats
    assert hbs == [(c.name, True, 0)]
    c._record_attempt.assert_called_once()


@patch('collectors.waste_match.time.sleep')
@patch('collectors.waste_match._chunks_with_overlap', return_value=[(0, ['p']), (1, ['q'])])
def test_waste_match_partly_unreachable_trip_not_marked(_chunks, _sleep, writer_with_mock_pool):  # noqa: F811
    """同一趟一段 NoMatch、一段 OSRM 連不上：不寫 attempt（下輪整趟重試），否則連不上的那段永遠不會再試。"""
    writer, _ = writer_with_mock_pool
    c = _waste(writer, [RuntimeError('OSRM match failed: NoMatch'), requests.ConnectionError('osrm down')])
    _run(c, writer)
    c._record_attempt.assert_not_called()
