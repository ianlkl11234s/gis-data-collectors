"""COL-REDACT-1：collect() 結果與 VM buffer log 裡的例外文字不可含金鑰。

requests 的例外訊息帶完整 URL（?api_key=...&token=...），result 會原樣存本機 JSON 並歸檔 S3，
所以寫進 result 前一律要過 utils.redact.redact_secrets。
"""

import importlib
import json
import logging
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests

SECRET = 'SECRET123'
URL = f'https://example.gov.tw/api?api_key={SECRET}&format=JSON'
ERRORS = [
    requests.ConnectionError(f'HTTPSConnectionPool: Max retries exceeded with url: {URL}'),
    requests.ConnectionError(f'bad url https://x.tw/a?token={SECRET}'),
    RuntimeError(f'Authorization: Bearer {SECRET}abcdefgh failed'),
    RuntimeError(f'connect postgresql://user:{SECRET}@db.example.com/postgres failed'),
]


def _bare(cls):
    c = cls.__new__(cls)
    c.storage = MagicMock()
    return c


@pytest.mark.parametrize('exc', ERRORS)
def test_iot_wra_per_type_error_redacted(exc):
    from collectors.iot_wra import IotWraCollector
    c = _bare(IotWraCollector)
    c._fetch = MagicMock(side_effect=exc)
    result = c.collect()
    dumped = json.dumps(result, ensure_ascii=False)
    assert SECRET not in dumped
    assert all('error' in s for s in result['per_type'].values())


@pytest.mark.parametrize('exc', ERRORS)
def test_parking_by_city_error_redacted(exc):
    from collectors.parking import ParkingCollector
    c = _bare(ParkingCollector)
    c.cities = ['Taipei']
    c._fetch_city = MagicMock(side_effect=exc)
    with patch('collectors.parking.time.sleep'):
        result = c.collect()
    assert SECRET not in json.dumps(result, ensure_ascii=False)
    assert 'error' in result['by_city']['Taipei']


@pytest.mark.parametrize('exc', ERRORS)
def test_waste_positions_by_city_error_redacted(exc):
    from collectors.waste_positions import WastePositionsCollector
    c = _bare(WastePositionsCollector)
    c.cities = ['kaohsiung']
    c._check_quiet_hours = MagicMock(return_value=None)
    c._fetch_kaohsiung = MagicMock(side_effect=exc)
    c.FETCHERS = {'kaohsiung': '_fetch_kaohsiung'}
    result = c.collect()
    assert SECRET not in json.dumps(result, ensure_ascii=False)
    assert 'error' in result['by_city']['kaohsiung']


def test_precipitation_raster_errors_redacted():
    from utils.redact import redact_secrets
    msg = redact_secrets(f'ch=01: {ERRORS[0]}')
    assert SECRET not in msg and '<REDACTED>' in msg


# ── vm_buffer：log 不印完整例外 ──

def _vm_buffer():
    sys.path.insert(0, str(Path(__file__).parent.parent / 'external' / 'vm_common'))
    import vm_buffer
    return vm_buffer


def test_vm_buffer_flush_failure_log_redacted(tmp_path, caplog):
    vb = _vm_buffer()
    vb.save_batch(tmp_path, 'x', {'records': []})

    def boom(conn, payload):
        raise RuntimeError(f'connect failed {URL}')

    with caplog.at_level(logging.WARNING):
        vb.flush_pending(MagicMock(), tmp_path, boom)
    assert 'buffer 補寫失敗' in caplog.text
    assert SECRET not in caplog.text


def test_vm_buffer_connect_retry_log_redacted(caplog, monkeypatch):
    vb = _vm_buffer()
    monkeypatch.setattr(vb.time, 'sleep', lambda s: None)

    def fail():
        raise RuntimeError(f'could not connect: {URL}')

    with caplog.at_level(logging.WARNING), pytest.raises(RuntimeError):
        vb.connect_with_retry(fail, retries=1, wait_seconds=0)
    assert 'DB 連線失敗' in caplog.text
    assert SECRET not in caplog.text


def test_vm_buffer_fallback_when_utils_missing(monkeypatch):
    """VM 單檔部署沒有 utils/redact.py：自備保守版仍要遮掉金鑰與 URL。"""
    monkeypatch.setitem(sys.modules, 'utils.redact', None)  # import 會丟 ImportError
    path = Path(__file__).parent.parent / 'external' / 'vm_common' / 'vm_buffer.py'
    spec = importlib.util.spec_from_file_location('vm_buffer_fallback', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    for exc in ERRORS:
        assert SECRET not in mod.redact_secrets(exc)


# ── 第二輪：workers／external 單檔 VM 收集器 ──

def test_ripe_ris_worker_last_error_redacted():
    import threading
    from workers.ripe_ris_live import RipeRisLiveWorker, WorkerStats
    w = RipeRisLiveWorker.__new__(RipeRisLiveWorker)
    w.stats = WorkerStats()
    w.stop_event = threading.Event()
    w.spool = None
    w._lock_file = None
    w.prepare = lambda: None
    w._mark_gap = lambda reason: None

    def boom():
        w.stop_event.set()
        raise requests.ConnectionError(f'wss failed {URL}')

    w._connect_and_consume = boom
    w.run()
    assert w.stats.last_error and SECRET not in w.stats.last_error


def _load_external(name, rel):
    path = Path(__file__).parent.parent / 'external' / rel
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


@pytest.mark.parametrize('exc', ERRORS)
def test_vm_collector_inline_redact_without_utils(monkeypatch, exc):
    """VM 單檔部署（沒有 utils/、沒有 vm_buffer）：immigration collector 自備保守版也要遮。"""
    monkeypatch.setitem(sys.modules, 'utils.redact', None)
    monkeypatch.setitem(sys.modules, 'vm_buffer', None)
    monkeypatch.setenv('SUPABASE_DB_URL', 'postgresql://u:p@localhost/x')
    mod = _load_external('imm_collect_t', 'immigration_apis_airport_vm/immigration_apis_airport_collect.py')
    assert SECRET not in mod.redact_secrets(exc)


def test_health_report_error_fields_redacted(monkeypatch):
    monkeypatch.setitem(sys.modules, 'utils.redact', None)
    mod = _load_external('health_report_t', '_shared/health_report.py')
    assert SECRET not in mod.redact_secrets(ERRORS[0])
