import io
import zipfile
from datetime import datetime, timedelta

import pytest

from utils import monitor_signals as M

NOW = datetime(2026, 12, 22, 12, 0, tzinfo=M.TAIPEI)


def test_transit_normal_and_verbatim_alert():
    assert M.parse_transit({"Alerts": [{"Title": "全線營運正常", "Status": 1}]}, NOW) == []
    assert M.parse_transit([{"Title": "全線營運正常(Normal)", "Status": "", "StartTime": "0001-01-01T00:00:00+08:06"}], NOW) == []
    got = M.parse_transit({"Alerts": [
        {"Title": "板南線號誌異常", "Description": "列車間距加大", "Status": 2, "StartTime": "2026-12-22T11:00:00+08:00"},
        {"Title": "已結束", "Status": 2, "EndTime": "2026-12-22T10:00:00+08:00"}]}, NOW)
    assert [(a["title"], a["text"], a["status"]) for a in got] == [("板南線號誌異常", "列車間距加大", 2)]


@pytest.mark.parametrize("doc", [[], {"Alerts": []}, {"Alerts": [{"Status": 1}]}])
def test_transit_empty_is_not_normal(doc):
    with pytest.raises(ValueError):
        M.parse_transit(doc, NOW)


def _blood(level="偏低", centers=4):
    stock = "".join(f'<li><div class="text">{t}</div><div class="icon"><img alt="{level if t == "A" else "正常"}"></div></li>' for t in ("A", "B", "O", "AB"))
    item = f'<li><div class="item"><div class="titleBar"><div class="icon"><img alt="x"></div><a>台北捐血中心</a></div><ul>{stock}</ul></div></li>'
    return ('<section class="IndexInventory"><div class="date">最新更新時間： 2026年12月22日 07時31分</div>'
            f'<ul class="InventoryList">{item * centers}</ul></section>')


def test_blood():
    d = M.parse_blood(_blood())
    assert d["source_at"] == "2026-12-22T07:31:00+08:00"
    assert d["centers"][0] == {"name": "台北捐血中心", "stock": {"A": "low", "B": "normal", "O": "normal", "AB": "normal"}}
    for bad in (_blood("不明"), _blood(centers=2), "<html></html>"):
        with pytest.raises(ValueError):
            M.parse_blood(bad)


def _zip(rows, header=",".join(M.OUTAGE_COLUMNS)):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("101.csv", "\ufeff" + header + "\n" + "\n".join(rows))
        z.writestr("manifest.csv", "name,schema\n101.csv,schema-101.csv")
        z.writestr("schema-101.csv", "name,title")
    return buf.getvalue()


def test_outage_merges_areas_of_one_job():
    d = M.parse_outages(_zip([
        "基隆區,H1,遷移工程,2026/12/22 09:00~15:00,無,新北市汐止區長江街",
        "基隆區,H1,遷移工程,2026/12/22 09:00~15:00,無,新北市汐止區汐萬路一段",
        "基隆區,H2,換線,2026/12/20 09:00~15:00,2026/12/23 09:00~10:00,台北市信義區松仁路",
        "基隆區,H3,換線,2126/12/22 09:00~15:00,無,基隆市安樂區"]), "2026-12-22")
    assert [(x["day"], x["jobs"], x["counties"]) for x in d["days"]] == [
        ("2026-12-22", 1, {"新北市": 1}), ("2026-12-23", 1, {"臺北市": 1}), ("2026-12-24", 0, {})]
    assert d["days"][0]["top"][0] == {"county": "新北市", "town": "汐止區", "work": "遷移工程", "time": "09:00~15:00", "areas": 2}
    with pytest.raises(ValueError, match="columns"):
        M.parse_outages(_zip(["a,b"], "甲,乙"), "2026-12-22")
    with pytest.raises(ValueError, match="no planned"):
        M.parse_outages(_zip(["基隆區,H1,x,2026/11/01 09:00~15:00,無,基隆市"]), "2026-12-22")


def test_cable_rowspan():
    html = """<table class="cable-table"><thead><tr><th>障礙<br>情形</th></tr></thead><tbody>
    <tr><td rowspan="2">1</td><td rowspan="2">臺馬二號海纜<br>( TDM2 )</td><td>114/10/7</td><td>受損甲</td><td>臺馬三號</td><td>116/1/29</td></tr>
    <tr><td>115/7/26</td><td>受損乙</td><td>臺馬三號</td><td>評估中</td></tr>
    <tr><td>2</td><td>某海纜</td><td>115/8/1</td><td>斷線</td><td>無</td><td>115/12/30</td></tr></tbody></table>"""
    f = M.parse_cables(html)["faults"]
    assert [(x["name"], x["since"], x["repair"], x["repair_text"]) for x in f] == [
        ("臺馬二號海纜", "2025-10-07", "2027-01-29", "116/1/29"), ("臺馬二號海纜", "2026-07-26", None, "評估中"),
        ("某海纜", "2026-08-01", "2026-12-30", "115/12/30")]
    with pytest.raises(ValueError):
        M.parse_cables("<p>改版</p>")


def _fraud(date="2026-12-20T16:00:00Z"):
    return {"isSuccess": True, "body": {"Date": date, "TotalCases": 487, "TotalLosses": 27650.0,
            "TopFive": [{"Name": "假網拍詐騙", "Cases": 114, "Losses": 1085.5}], "Cities": [{"Name": "新北市", "Cases": 67, "Losses": 5762.0}]}}


def test_fraud_day_is_taiwan_day_and_history_replaces_same_day():
    d = M.parse_fraud(_fraud(), _fraud())
    assert (d["day"], d["cases"], d["loss_wan"]) == ("2026-12-21", 487, 27650.0)
    with pytest.raises(ValueError):
        M.parse_fraud(_fraud(), _fraud("2026-12-19T16:00:00Z"))
    h = M.merge_history([{"day": "2026-12-20", "cases": 1}, {"day": "2026-12-21", "cases": 2}], {"day": "2026-12-21", "cases": 3})
    assert h == [{"day": "2026-12-20", "cases": 1}, {"day": "2026-12-21", "cases": 3}]
    assert len(M.merge_history([{"day": f"2026-{m:02d}-{d:02d}"} for m in (9, 10, 11) for d in range(1, 29)], {"day": "2026-12-01"})) == 60


class _R2:
    def __init__(self, saved=None):
        self.saved, self.puts = saved, []

    def get_json(self, _key):
        return self.saved

    def put_json(self, _key, payload, _cc):
        self.puts.append(payload)


def _collector(saved=None, fail=()):
    from collectors.monitor_signals import EVERY_MIN, MonitorSignalsCollector
    c = object.__new__(MonitorSignalsCollector)
    c._r2, c._sections = _R2(saved), None

    def make(key):
        def run(_now, _old):
            if key in fail:
                raise ValueError("changed")
            return {"v": key}
        return run
    for k in EVERY_MIN:
        setattr(c, f"_{k}", make(k))
    return c


def test_collector_keeps_last_good_section_and_only_errors_when_stale():
    recent = (datetime.now(M.TAIPEI) - timedelta(hours=2)).isoformat()
    saved = {"sections": {"blood": {"v": "old", "retrieved_at": recent}}}
    c = _collector(saved, fail={"blood"})
    r = c.collect()
    assert "_collector_error" not in r and set(r["section_errors"]) == {"blood"}
    blood = c._r2.puts[0]["sections"]["blood"]
    assert (blood["v"], blood["retrieved_at"]) == ("old", recent) and "changed" in blood["error"]
    assert c.collect()["refreshed"] == []  # 還沒到期的段不重抓

    r = _collector(None, fail={"cable"}).collect()  # 從沒成功過 → 報錯，但其他段照樣留在 data
    assert "cable" in r["_collector_error"] and len(r["data"]) == 4


def test_registered_disabled_by_default():
    import config
    from collectors.registry import get_entry_by_name
    assert get_entry_by_name("monitor_signals") is not None
    assert config.MONITOR_SIGNALS_ENABLED is False
