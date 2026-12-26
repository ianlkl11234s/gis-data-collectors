"""scripts/backfill_pelyr_vessel_rounds.py：解析、去重、缺值、預設不寫。船位皆為合成資料。"""
import io
import json
import tarfile
from datetime import date, datetime, timedelta

from scripts import backfill_pelyr_vessel_rounds as bf

DAY = datetime.now(bf.TAIPEI).date() - timedelta(days=1)


def _row(mmsi, obs, **kw):
    return {"mmsi": mmsi, "observed_at": obs.isoformat(), "latitude": 35.123456, "longitude": 139.7,
            "speed_knots": None, "course_deg": None, "ship_name": None, **kw}


def _archive(files):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for name, rows in files.items():
            raw = json.dumps({"data": rows}).encode()
            info = tarfile.TarInfo(name)
            info.size = len(raw)
            tar.addfile(info, io.BytesIO(raw))
    return buf.getvalue()


def _t(hh, mm, ss=0, day=DAY):
    return datetime(day.year, day.month, day.day, hh, mm, ss, tzinfo=bf.TAIPEI)


def test_iter_rounds_sorts_and_ignores_other_files():
    blob = _archive({"pelyr_vessels_0110.json": [1], "pelyr_vessels_0100.json": [2], "latest.json": [3]})
    assert list(bf.iter_rounds(DAY, blob)) == [(_t(1, 0), [2]), (_t(1, 10), [1])]


def test_build_round_dedupes_and_keeps_nulls():
    seen = {}
    first = bf.build_round(_t(1, 0), [_row("799999002", _t(0, 58), speed_knots=12.34, course_deg=359.9),
                                      _row("799999001", _t(0, 59), speed_knots=0, course_deg=0)], seen)
    assert first == {"mmsi": [799999001, 799999002], "lat_e5": [3512346] * 2, "lng_e5": [13970000] * 2,
                     "age_s": [60, 120], "sog_dkn": [0, 123], "cog_deg": [0, 359]}
    # 001 同一筆、002 前進但來源沒給速度
    second = bf.build_round(_t(1, 10), [_row("799999001", _t(0, 59)), _row("799999002", _t(1, 9))], seen)
    assert second["mmsi"] == [799999002] and second["sog_dkn"] == [None] and second["cog_deg"] == [None]
    assert bf.build_round(_t(1, 20), [_row("799999002", _t(1, 9))], seen) is None


def test_profiles_keep_last_known_value():
    p = {}
    bf.merge_profiles(p, _t(1, 0), [_row("799999001", _t(1, 0), ship_name="SYNTH")])
    bf.merge_profiles(p, _t(1, 10), [_row("799999001", _t(1, 9))])
    assert p[799999001]["ship_name"] == "SYNTH" and p[799999001]["seen"] == _t(1, 10)
    assert p[799999001]["_seen"]["ship_name"] == _t(1, 0)  # 欄位時間不被後來的空值推進


def test_profile_field_provenance_codex_scenario():
    """Codex PR #323：名稱 OLD@10:00、12:00 名稱為空 → 欄位時間 10:00、整艘 12:00。"""
    p = {}
    bf.merge_profiles(p, _t(10, 0), [_row("799999001", _t(10, 0), ship_name="OLD")])
    bf.merge_profiles(p, _t(12, 0), [_row("799999001", _t(12, 0))])
    v = p[799999001]
    assert v["ship_name"] == "OLD" and v["_seen"] == {"ship_name": _t(10, 0)} and v["seen"] == _t(12, 0)


def test_default_is_dry_run(tmp_path, monkeypatch, capsys):
    (tmp_path / f"{DAY}.tar.gz").write_bytes(_archive({"pelyr_vessels_0100.json": [_row("799999001", _t(0, 59))]}))
    monkeypatch.setattr(bf, "write_day", lambda *a: (_ for _ in ()).throw(AssertionError("演練不可寫入")))
    assert bf.main(["--from", str(DAY), "--to", str(DAY), "--archive-dir", str(tmp_path)]) == 0
    assert "要補 1 輪／1 點／1 艘 → 演練" in capsys.readouterr().out


def test_missing_and_expired_days(tmp_path, capsys):
    old = date.today() - timedelta(days=30)
    assert bf.main(["--from", str(old), "--to", str(old), "--archive-dir", str(tmp_path)]) == 0
    assert bf.main(["--from", str(DAY), "--to", str(DAY), "--archive-dir", str(tmp_path)]) == 1
    out = capsys.readouterr().out
    assert "超過保留期" in out and "沒有歸檔" in out


def test_profiles_upsert_prefers_newer_and_keeps_known_values(monkeypatch):
    """逐日由舊到新補：後面日子的新名稱／last_seen_at 要推進，但不可蓋掉比歸檔更新的現有資料（Codex review PR #322）。"""
    import sys
    import types
    from unittest.mock import MagicMock

    calls = []

    def fake_execute_values(cur, sql, rows, **kw):
        calls.append((sql, rows))
        return [(1,)] * len(rows) if kw.get("fetch") else None
    extras = types.ModuleType("psycopg2.extras")
    extras.execute_values = fake_execute_values
    monkeypatch.setitem(sys.modules, "psycopg2", types.ModuleType("psycopg2"))
    monkeypatch.setitem(sys.modules, "psycopg2.extras", extras)

    conn = MagicMock()
    conn.__enter__ = MagicMock(return_value=conn)
    conn.__exit__ = MagicMock(return_value=False)
    p = {}
    bf.merge_profiles(p, _t(1, 0), [_row("799999001", _t(1, 0), ship_name="NEW")])
    bf.write_day(conn, [], p)

    sql, rows = calls[-1]
    assert "DO NOTHING" in sql and "UPDATE live.pelyr_vessel_profiles AS t" in sql
    for c in bf.PROFILE_COLS:  # 欄位自己的時間比現有 last_seen_at 新才採用；缺值保留舊值
        assert f"{c} = CASE WHEN v.{c}_seen > t.last_seen_at THEN COALESCE(v.{c}, t.{c}) ELSE t.{c} END" in sql
    assert "last_seen_at = GREATEST(t.last_seen_at, v.seen)" in sql
    assert "COALESCE(EXCLUDED" not in sql and "WHERE t.last_seen_at < EXCLUDED" not in sql
    assert rows[0][0] == 799999001 and rows[0][1] == "NEW" and rows[0][-1] == _t(1, 0)
    assert len(rows[0]) == 1 + 2 * len(bf.PROFILE_COLS) + 1
    assert rows[0][1 + len(bf.PROFILE_COLS)] == _t(1, 0)  # ship_name_seen
    assert rows[0][2 + len(bf.PROFILE_COLS)] is None      # ship_type 從未看到
    assert bf.PROFILES_UPSERT_TEMPLATE.count("%s") == len(rows[0])
