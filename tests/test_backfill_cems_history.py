import io
import json
import tarfile
import zipfile
from datetime import date, datetime

import pytest

from collectors.base import TAIPEI_TZ
from collectors.cems_stack_monitoring import parse_cems_records
from scripts import backfill_cems_history as bf
from tasks.archive import is_host_copy_key

D = date(2026, 12, 24)
NOW = datetime(2027, 1, 2, 11, 43, tzinfo=TAIPEI_TZ)


def rec(hour, value="5.10", point="P001", field="polno"):
    return {"epb_county": "高雄市", "cno": "E1", "abbr": "甲廠", field: point, "itemdesc": "氮氧化物", "item": "223",
            "m_time": f"2026-12-24T{hour:02d}:00:00", "m_value": value, "std": "-1.00", "unit": "ppm",
            "code2": "NA10", "std_s": "無", "code2desc": "數值未逾限"}


def write_zip(path, rows):
    buf = io.StringIO()
    buf.write(",".join(rows[0]) + "\r\n")
    for r in rows:
        buf.write(",".join(r.values()) + "\r\n")
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("x.csv", "\ufeff" + buf.getvalue())
        z.writestr("hash.txt", "ignored")
    return path


def write_archive(path, records):
    data = parse_cems_records(records, "stack_1h", "polno", datetime(2026, 12, 1, tzinfo=TAIPEI_TZ), NOW)
    body = json.dumps({"data": data}).encode()
    with tarfile.open(path, "w:gz") as tar:
        info = tarfile.TarInfo("cems_stack_monitoring_0100.json")
        info.size = len(body)
        tar.addfile(info, io.BytesIO(body))


@pytest.fixture
def files(tmp_path):
    arch = tmp_path / "arch"
    arch.mkdir()
    # 收集日 12-25 的檔，內容仍是 12-24 01 時：缺口要看 observed_at，不看檔名
    write_archive(arch / "2026-12-24.tar.gz", [rec(1)])
    write_archive(arch / "2026-12-25.tar.gz", [rec(1)])
    stack = write_zip(tmp_path / "s.zip", [rec(1), rec(2), rec(2), rec(4, value="")])
    flare = write_zip(tmp_path / "f.zip", [rec(1, point="A01", field="flareno")])
    return arch, stack, flare


def load(files):
    arch, stack, flare = files
    hist = {**bf.read_history(stack, "stack_1h", D, D, NOW), **bf.read_history(flare, "flare_1h", D, D, NOW)}
    return hist, bf.read_archives(arch, D, D)[0]


def test_gap_uses_observed_at_and_dedups(files):
    hist, arch = load(files)
    got = {(g["source"], g["hour"][-2:]): (g["history"], g["archive"], g["missing"])
           for g in bf.gap_table(hist, arch, D, D)}
    assert got["stack_1h", "01"] == (1, 1, 0)
    assert got["stack_1h", "02"] == (1, 0, 1)   # 月檔重複列只算一筆
    assert got["stack_1h", "03"] == (0, 0, 0)   # 來源本來就沒有
    assert got["flare_1h", "01"] == (1, 0, 1)


def test_compare_reports_field_differences(files):
    hist, arch = load(files)
    assert bf.compare(hist, arch)["stack_1h"]["field_mismatch"] == {}
    arch[next(iter(arch))]["value"] = 9.9
    assert bf.compare(hist, arch)["stack_1h"]["field_mismatch"] == {"value": 1}


def test_build_only_writes_missing_rows_with_provenance(files, tmp_path):
    hist, arch = load(files)
    prov = {"downloaded_at": NOW.isoformat()}
    out = tmp_path / "out"
    (m,) = bf.build(hist, arch, out, prov)
    assert m["rows"] == 3 and m["hours"] == 3
    assert is_host_copy_key(f"cems_stack_monitoring/archives/{m['file']}")
    with tarfile.open(out / m["file"]) as tar:
        docs = {n: json.load(tar.extractfile(n)) for n in tar.getnames()}
    assert sorted(docs) == [f"cems_stack_monitoring_{h}00.json" for h in ("01", "02", "04")]
    assert all(d["backfill"] == prov for d in docs.values())
    assert docs["cems_stack_monitoring_0400.json"]["data"][0]["value"] is None  # 缺值保留，不補零
    (again,) = bf.build(hist, arch, tmp_path / "out2", prov)
    assert again["sha256"] == m["sha256"]
    with pytest.raises(FileExistsError):
        bf.build(hist, arch, out, prov)


def test_refuses_without_archives(files, tmp_path):
    _, stack, flare = files
    with pytest.raises(SystemExit):
        bf.main(["gaps", "--archives", str(tmp_path / "none"), "--stack", str(stack), "--flare", str(flare),
                 "--start", "2026-12-24", "--end", "2026-12-24"])
