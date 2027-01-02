#!/usr/bin/env python3
"""用環境部「歷史資料下載」的月檔補 cems_stack_monitoring 歸檔缺口（pulse-board #384）。

只讀寫本機檔，不連 S3、不連 DB；歸檔 tar 要先用核准的唯讀管道下載到 --archives 目錄。
S3 歸檔的檔名是「收集日期」，來源停更時每天仍有檔、內容卻是同一段觀測，
所以缺口一律看檔案裡的 observed_at，不看檔名或檔案大小。

    # 1. 歸檔裡每小時實際有幾筆（和月檔對照）
    python3 scripts/backfill_cems_history.py gaps    --archives DIR --stack A.zip --flare B.zip --start 2026-12-23 --end 2026-12-31
    # 2. 兩邊都有的讀數，逐欄比對
    python3 scripts/backfill_cems_history.py compare --archives DIR --stack A.zip --flare B.zip --start 2026-12-20 --end 2026-12-21
    # 3. 只輸出歸檔沒有的讀數，依觀測日各一個 tar.gz
    python3 scripts/backfill_cems_history.py build   --archives DIR --stack A.zip --flare B.zip --start 2026-12-24 --end 2026-12-30 \
        --downloaded-at 2027-01-02T11:43:31+08:00 --out OUTDIR

--start／--end 是觀測日（台北時間，含頭尾）。月檔沒有的時次不補零、不內插。
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import sys
import tarfile
import zipfile
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Iterator

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from collectors.base import TAIPEI_TZ  # noqa: E402
from collectors.cems_stack_monitoring import CEMS_SOURCES, parse_cems_records  # noqa: E402

COLLECTOR = "cems_stack_monitoring"
LABEL = "backfill-moenv-monthly"  # <date>.<label>.tar.gz：讀歸檔的程式依 is_host_copy_key() 略過，不和原日檔混淆
SOURCE_PAGE = "https://data.moenv.gov.tw/dataset/detail/{code}"
Key = tuple[str, str]  # (reading_key, observed_at)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def read_history(zip_path: Path, source: str, start: date, end: date, collected_at: datetime) -> dict[Key, dict]:
    """串流讀月檔 zip 裡的 CSV，只留 start～end；欄位轉換沿用 collector 的 parse_cems_records。"""
    lo, hi = start.isoformat(), (end + timedelta(days=1)).isoformat()
    cutoff = datetime(start.year, start.month, start.day, tzinfo=TAIPEI_TZ)
    out: dict[Key, dict] = {}
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            if not info.filename.lower().endswith(".csv"):
                continue
            with z.open(info) as raw:
                reader = csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
                rows = (r for r in reader if lo <= (r.get("m_time") or "") < hi)
                for r in rows:
                    for p in parse_cems_records([r], source, CEMS_SOURCES[source]["point_field"], cutoff, collected_at):
                        out[(p["reading_key"], p["observed_at"])] = p
    return out


def iter_archive_rows(archives: Path) -> Iterator[dict]:
    """依收集日期、時間順序讀出原日檔（<date>.tar.gz）的每一筆；另存檔不讀。"""
    for path in sorted(archives.glob("????-??-??.tar.gz")):
        with tarfile.open(path, "r:gz") as tar:
            for member in sorted((m for m in tar if m.isfile() and m.name.endswith(".json")), key=lambda m: m.name):
                yield from json.load(tar.extractfile(member)).get("data") or []


def read_archives(archives: Path, start: date, end: date) -> tuple[dict[Key, dict], int]:
    """同一讀數會被連續幾輪收到，留最後一次；回傳 (讀數, 後來數值有變的次數)。"""
    lo, hi = start.isoformat(), (end + timedelta(days=1)).isoformat()
    out: dict[Key, dict] = {}
    revised = 0
    for r in iter_archive_rows(archives):
        if not lo <= r["observed_at"] < hi:
            continue
        key = (r["reading_key"], r["observed_at"])
        old = out.get(key)
        revised += old is not None and (old["value"], old["code2"]) != (r["value"], r["code2"])
        out[key] = r
    return out, revised


def hourly(rows: dict[Key, dict]) -> Counter:
    return Counter((r["source"], r["observed_at"][:13]) for r in rows.values())


def gap_table(history: dict[Key, dict], archive: dict[Key, dict], start: date, end: date) -> list[dict]:
    hist, arch = hourly(history), hourly(archive)
    missing = hourly({k: v for k, v in history.items() if k not in archive})
    table = []
    for source in CEMS_SOURCES:
        t = datetime(start.year, start.month, start.day)
        while t.date() <= end:
            h = t.strftime("%Y-%m-%dT%H")
            table.append({"source": source, "hour": h, "history": hist[source, h],
                          "archive": arch[source, h], "missing": missing[source, h]})
            t += timedelta(hours=1)
    return table


def compare(history: dict[Key, dict], archive: dict[Key, dict]) -> dict:
    """兩邊都有的讀數逐欄比對（collected_at 本來就不同，不比）。"""
    result: dict[str, dict] = {}
    for source in CEMS_SOURCES:
        h = {k: v for k, v in history.items() if v["source"] == source}
        a = {k: v for k, v in archive.items() if v["source"] == source}
        both = h.keys() & a.keys()
        fields: Counter = Counter()
        samples: dict[str, list] = defaultdict(list)
        for k in sorted(both):
            for f in h[k]:
                if f != "collected_at" and h[k][f] != a[k].get(f):
                    fields[f] += 1
                    if len(samples[f]) < 5:
                        samples[f].append({"key": k, "history": h[k][f], "archive": a[k].get(f)})
        result[source] = {"both": len(both), "history_only": len(h.keys() - a.keys()),
                          "archive_only": len(a.keys() - h.keys()),
                          "field_mismatch": dict(fields), "samples": dict(samples)}
    return result


def build(history: dict[Key, dict], archive: dict[Key, dict], out_dir: Path, provenance: dict) -> list[dict]:
    """每個觀測日一個 <date>.<LABEL>.tar.gz，內含每小時一個 JSON；只放歸檔沒有的讀數。已有同名檔就拒絕。"""
    days: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    for key in sorted(history.keys() - archive.keys(), key=lambda k: (k[1], k[0])):
        row = history[key]
        days[row["observed_at"][:10]][row["observed_at"][11:13]].append(row)
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = []
    for day, hours in sorted(days.items()):
        path = out_dir / f"{day}.{LABEL}.tar.gz"
        with path.open("xb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz, \
                tarfile.open(fileobj=gz, mode="w") as tar:
            for hour, rows in sorted(hours.items()):
                per_source = Counter(r["source"] for r in rows)
                body = json.dumps({
                    "data": rows, "row_count": len(rows), "facility_count": len({r["cno"] for r in rows}),
                    "exceed_count": sum(1 for r in rows if r["is_exceed"]), "per_source": dict(per_source),
                    "collected_at": provenance["downloaded_at"], "backfill": provenance,
                }, ensure_ascii=False, indent=2).encode("utf-8")
                info = tarfile.TarInfo(f"{COLLECTOR}_{hour}00.json")
                info.size = len(body)
                tar.addfile(info, io.BytesIO(body))
        manifest.append({"file": path.name, "bytes": path.stat().st_size, "sha256": sha256_file(path),
                         "hours": len(hours), "rows": sum(map(len, hours.values())),
                         "per_source": dict(Counter(r["source"] for rows in hours.values() for r in rows))})
    return manifest


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("gaps", "compare", "build"))
    ap.add_argument("--archives", type=Path, required=True, help="已下載的 <收集日>.tar.gz 目錄")
    ap.add_argument("--stack", type=Path, required=True, help="aqx_p_187 月檔 zip")
    ap.add_argument("--flare", type=Path, required=True, help="aqx_p_493 月檔 zip")
    ap.add_argument("--start", type=date.fromisoformat, required=True)
    ap.add_argument("--end", type=date.fromisoformat, required=True)
    ap.add_argument("--downloaded-at", type=datetime.fromisoformat, help="build 必填：月檔下載時間（含時區）")
    ap.add_argument("--out", type=Path, help="build 必填：輸出目錄")
    args = ap.parse_args(argv)
    if args.command == "build" and (args.out is None or args.downloaded_at is None or args.downloaded_at.tzinfo is None):
        ap.error("build 需要 --out 與帶時區的 --downloaded-at")
    if not any(args.archives.glob("????-??-??.tar.gz")):
        ap.error(f"{args.archives} 沒有 <日期>.tar.gz；沒有歸檔就無法判斷缺口")

    stamp = args.downloaded_at or datetime.now(tz=TAIPEI_TZ)
    zips = {"stack_1h": args.stack, "flare_1h": args.flare}
    history: dict[Key, dict] = {}
    for source, path in zips.items():
        history.update(read_history(path, source, args.start, args.end, stamp))
    archive, revised = read_archives(args.archives, args.start, args.end)

    if args.command == "gaps":
        print("source\thour\thistory\tarchive\tmissing")
        for g in gap_table(history, archive, args.start, args.end):
            print("\t".join(str(v) for v in g.values()))
    elif args.command == "compare":
        print(json.dumps({"archive_revised": revised, **compare(history, archive)}, ensure_ascii=False, indent=2))
    else:
        provenance = {
            "ticket": "pulse-board #384", "origin": "環境部環境資料開放平臺 歷史資料下載（月檔）",
            "downloaded_at": stamp.isoformat(),
            "files": [{"source": s, "page": SOURCE_PAGE.format(code=CEMS_SOURCES[s]["code"]),
                       "bytes": p.stat().st_size, "sha256": sha256_file(p)} for s, p in zips.items()],
        }
        manifest = build(history, archive, args.out, provenance)
        text = json.dumps({"provenance": provenance, "archives": manifest}, ensure_ascii=False, indent=2)
        (args.out / "manifest.json").write_text(text + "\n", encoding="utf-8")
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
