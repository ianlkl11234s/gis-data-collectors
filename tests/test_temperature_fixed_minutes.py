"""溫度網格每小時固定抓兩次（pulse-board #422）。

氣象署的新檔約 :10～:13 換上；:12 趕 DB cron :15 的畫面彙總，:28 補 :12 拿到舊檔的那次。
"""
import random

import pytest
import schedule

import main
from collectors.cwa_marine_alerts import CwaMarineAlertsCollector
from collectors.cwa_marine_observation import CwaMarineObservationCollector
from collectors.temperature import TemperatureGridCollector
from storage.supabase_tables import TABLE_MAP
from tests.test_temperature_once_per_observed import T15, T16, FakeDb, _records, _writer


class _Sched:
    def submit(self, _collector):
        return None


def _scheduled_minutes():
    schedule.clear()
    try:
        main._schedule_collector(object.__new__(TemperatureGridCollector), _Sched())
        jobs = schedule.get_jobs()
        assert all(job.unit == 'hours' for job in jobs)
        return sorted(job.at_time.minute for job in jobs)
    finally:
        schedule.clear()


def test_minutes_same_after_restart():
    random.seed(1)
    first = _scheduled_minutes()
    random.seed(2)
    assert first == _scheduled_minutes() == [12, 28]


def test_minutes_avoid_db_cron_and_other_fixed_collectors():
    minutes = set(TemperatureGridCollector.fixed_minutes)
    assert not minutes & {14, 15, 40}
    assert not minutes & (set(CwaMarineObservationCollector.fixed_minutes) | set(CwaMarineAlertsCollector.fixed_minutes))


def test_twice_an_hour_requires_once_per_observed():
    """一小時抓兩次時，擋重複的開關必須開著，否則每格變兩筆、整張圖錯位（#416）。"""
    assert len(TemperatureGridCollector.fixed_minutes) > 1
    assert TABLE_MAP['temperature'].get('history_once_per_observed_at') is True


@pytest.mark.parametrize('at_12, at_28, added', [
    (T15, T16, (0, 3)),  # :12 還是舊檔 → 不寫；:28 新檔 → 寫一份
    (T16, T16, (3, 0)),  # 兩次都是新檔 → 第二次不寫
])
def test_two_runs_write_new_hour_once(monkeypatch, at_12, at_28, added):
    db = FakeDb()
    w = _writer(db, monkeypatch)
    w._write_to_db(None, 'temperature', _records(w, T15), None)  # 上一小時已寫過
    got = tuple(w._write_to_db(None, 'temperature', _records(w, t), None)[0] for t in (at_12, at_28))
    assert got == added
    assert len(db.rows) == 6  # 15 時、16 時各一份
