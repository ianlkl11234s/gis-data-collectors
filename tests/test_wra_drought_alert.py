from contextlib import contextmanager
from unittest.mock import MagicMock

import pytest

from collectors.wra_drought_alert import WraDroughtAlertCollector, _parse_drought_html


def page(date="115年5月26日", items="", has_list=True):
    block = f'<div class="info-list"><ul>{items}</ul></div>' if has_list else ""
    return f'<div class="updatetime"><div class="date">{date}</div></div>{block}'


def item(region, kind="type-3", label="減壓供水"):
    return f'<li><div class="locate">{region}</div><div class="current {kind}">{label}</div></li>'


def make(html, current=(), stored_hash="old", fail=False):
    """current：DB 裡仍亮燈且公告較舊的地區。"""
    c = WraDroughtAlertCollector.__new__(WraDroughtAlertCollector)
    c._fetch_html = lambda: html
    c._check_existing_hash = lambda: stored_hash
    cur = MagicMock()
    cur.__enter__.return_value = cur
    cur.fetchall.return_value = [(r,) for r in current]
    if fail:
        cur.execute.side_effect = RuntimeError("db down")
    conn = MagicMock()
    conn.cursor.return_value = cur

    @contextmanager
    def with_conn():
        yield conn

    c.supabase_writer = MagicMock(with_conn=with_conn)
    return c, cur


def test_empty_list_lifts_regions_left_in_current():
    c, cur = make(page(), current=["台中地區", "新竹地區"])
    rows = c.collect()["data"]
    assert [(r["region_name"], r["alert_level"], r["alert_label"], r["published_date"]) for r in rows] == [
        ("台中地區", "藍燈", "正常", "2026-05-26"), ("新竹地區", "藍燈", "正常", "2026-05-26")]
    assert cur.execute.call_args[0][1][0] == "藍燈"  # 已是藍燈的不重寫


def test_only_regions_no_longer_listed_are_lifted():
    c, _ = make(page(items=item("台中地區")), current=["台中地區", "新竹地區"])
    assert {r["region_name"]: r["alert_level"] for r in c.collect()["data"]} == {"台中地區": "黃燈", "新竹地區": "藍燈"}


@pytest.mark.parametrize("html", [page(has_list=False), page(date=""), "<html>Request Rejected</html>"])
def test_broken_page_never_lifts(html):
    c, cur = make(html, current=["台中地區"])
    assert c.collect()["data"] == []
    cur.execute.assert_not_called()


def test_unchanged_page_writes_nothing():
    html = page()
    c, cur = make(html, current=["台中地區"], stored_hash=_parse_drought_html(html)["source_hash"])
    assert c.collect()["data"] == []
    cur.execute.assert_not_called()


def test_lookup_failure_fails_the_round():
    c, _ = make(page(items=item("台中地區")), fail=True)
    with pytest.raises(RuntimeError):
        c.collect()


@pytest.mark.parametrize("items", [
    '<li><span class="locate">台中地區</span><span class="current type-5">停水</span></li>',  # div 改成 span
    item("新竹地區") + "<li><p>台中地區 紅燈</p></li>",  # 兩筆中一筆解析不到
    "<p>台中地區 紅燈</p>",  # 沒有 li 但有內容
])
def test_unparsed_item_fails_the_round_before_any_write(items):
    c, cur = make(page(items=items), current=["台中地區"])
    with pytest.raises(ValueError, match="解析不到"):
        c.collect()
    cur.execute.assert_not_called()


def test_region_name_variant_keeps_one_row():
    c, _ = make(page(items=item("臺中地區")), current=["台中地區"])
    assert [(r["region_name"], r["alert_level"]) for r in c.collect()["data"]] == [("台中地區", "黃燈")]


def test_renamed_region_leaves_old_name_as_normal():
    c, _ = make(page(items=item("台中市")), current=["台中地區"])
    assert {r["region_name"]: r["alert_level"] for r in c.collect()["data"]} == {"台中市": "黃燈", "台中地區": "藍燈"}
