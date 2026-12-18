"""COL-ISR-BBOX-1：30 秒取樣約 200 km，軌跡只留 bbox 內的點時，靠邊界的東引、亮島會被截掉。

過境的起訖、時長仍只看 bbox 內的點；軌跡（track）前後各補一個 bbox 外的相鄰取樣點，
讓線段跨過邊界，ISR 用 ST_Intersects 才算得到邊界附近的限制水域。
"""
from datetime import datetime, timedelta, timezone

from scripts import backfill_satellite_passes as bsp

DAY = datetime(2026, 12, 1, tzinfo=timezone.utc)
DONGYIN_LAT = 26.37  # 東引島約 26.37N, 120.49E
LNG = 120.49
# 往北走，每 30 秒 1.8 度：20.2（外）→ 22.0、23.8、25.6（內）→ 27.4（外）→ 29.2（外）
TRACK = {0: 20.2, 1: 22.0, 2: 23.8, 3: 25.6, 4: 27.4, 5: 29.2}
META = {'norad_id': 1, 'name': 'YAOGAN-TEST', 'cn_group': 'YAOGAN',
        'constellation': None, 'orbit_type': 'LEO'}


def _fake_sgp4(_sat, ts):
    k = int((ts - DAY).total_seconds() // bsp.SAMPLE_SEC)
    if k in TRACK:
        return TRACK[k], LNG, 500.0
    return 0.0, 0.0, 500.0  # 其餘時間在赤道，bbox 外


def _lats(wkt):
    pts = wkt[len('LINESTRING('):-1].split(',')
    return [float(p.split()[1]) for p in pts]


def test_track_crosses_north_edge_past_dongyin(monkeypatch):
    monkeypatch.setattr(bsp, 'sgp4_latlng', _fake_sgp4)
    passes = bsp.detect_passes_for_day(object(), DAY, META)
    assert len(passes) == 1
    p = passes[0]
    lats = _lats(p['track_wkt'])
    assert max(lats) > DONGYIN_LAT, '軌跡要延伸過北界，才會和東引的限制水域相交'
    assert lats == [20.2, 22.0, 23.8, 25.6, 27.4]


def test_pass_timing_still_uses_inside_samples_only(monkeypatch):
    monkeypatch.setattr(bsp, 'sgp4_latlng', _fake_sgp4)
    p = bsp.detect_passes_for_day(object(), DAY, META)[0]
    assert p['pass_start_utc'] == DAY + timedelta(seconds=30)
    assert p['pass_end_utc'] == DAY + timedelta(seconds=90)
    assert p['duration_sec'] == 60


def test_insert_refreshes_track_on_conflict():
    """每天重算昨天＋前天；同一筆過境（norad_id, pass_start_utc）要更新成新軌跡，不能 DO NOTHING。"""
    import inspect
    src = inspect.getsource(bsp.insert_passes)
    assert 'DO UPDATE SET track = EXCLUDED.track' in src
