#!/usr/bin/env python3
"""日本周邊船舶航跡補歷史：S3 pelyr_vessels/archives/ → live.pelyr_vessel_rounds（gis-platform mig 598）。

平常由 live.pelyr_vessels_current 的觸發器寫入；本腳本只補「觸發器上線前」或漏掉的輪次。
可重跑：資料庫已經有那一分鐘的輪次就跳過，不更新也不刪除既有列。
預設只演練（讀檔、統計，不寫）；加 --apply 才寫。只補保留期（8 天）內，更早的寫了隔天也會被清掉。

  python3 scripts/backfill_pelyr_vessel_rounds.py --from 2026-12-24 --to 2026-12-25            # 演練
  python3 scripts/backfill_pelyr_vessel_rounds.py --from 2026-12-24 --to 2026-12-25 --apply
  --archive-dir <目錄>：改讀本機的 YYYY-MM-DD.tar.gz，不連 S3

⚠️ 船位受 Pelyr Data Licence 2.0 限制，下載的歸檔不可留在公開位置；本腳本只在記憶體處理，不落地。
"""
from __future__ import annotations

import argparse
import io
import json
import re
import sys
import tarfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TAIPEI = timezone(timedelta(hours=8))
KEEP_DAYS = 8
MAX_AGE_SEC = 3 * 3600
MEMBER_RE = re.compile(r"(?:^|/)pelyr_vessels_(\d{2})(\d{2})\.json$")
PROFILE_COLS = ("ship_name", "ship_type", "imo", "call_sign", "destination", "length_m", "source_id")


def iter_rounds(day: date, blob: bytes) -> Iterator[tuple[datetime, list[dict]]]:
    """一天的 tar.gz → 依時間排序的（收集時間, 船位列）。檔名只到分鐘，所以收集時間也只到分鐘。"""
    with tarfile.open(fileobj=io.BytesIO(blob), mode="r:gz") as tar:
        members = sorted((m for m in tar.getmembers() if m.isfile() and MEMBER_RE.search(m.name)), key=lambda m: m.name)
        for m in members:
            hh, mm = map(int, MEMBER_RE.search(m.name).groups())
            payload = json.load(tar.extractfile(m))
            yield datetime(day.year, day.month, day.day, hh, mm, tzinfo=TAIPEI), payload.get("data") or []


def build_round(collected_at: datetime, rows: list[dict], last_seen: dict[int, datetime]) -> Optional[dict]:
    """一輪 → 一列陣列（規則同 mig 598 觸發器）：observed_at 沒前進的不存，缺值留 None。會更新 last_seen。"""
    pts = []
    for r in rows:
        mmsi, obs = int(r["mmsi"]), datetime.fromisoformat(r["observed_at"].replace("Z", "+00:00"))
        age = round((collected_at - obs).total_seconds())
        if abs(age) > MAX_AGE_SEC or (mmsi in last_seen and obs <= last_seen[mmsi]):
            continue
        last_seen[mmsi] = obs
        sog, cog = r.get("speed_knots"), r.get("course_deg")
        pts.append((mmsi, round(r["latitude"] * 1e5), round(r["longitude"] * 1e5), age,
                    None if sog is None else round(sog * 10), None if cog is None else int(cog)))
    if not pts:
        return None
    pts.sort()
    return dict(zip(("mmsi", "lat_e5", "lng_e5", "age_s", "sog_dkn", "cog_deg"), map(list, zip(*pts))))


def merge_profiles(profiles: dict[int, dict], collected_at: datetime, rows: list[dict]) -> None:
    """每個欄位保留最後一個非空值，並記下「該欄位」是何時看到的（_seen[col]）；seen＝整艘最後出現時間。
    欄位時間必須分開記：舊名稱 10:00、12:00 名稱為空 → 名稱是 (舊, 10:00)，不是 (舊, 12:00)（Codex review PR #323）。"""
    for r in rows:
        p = profiles.setdefault(int(r["mmsi"]), {**dict.fromkeys(PROFILE_COLS), "_seen": {}})
        for c in PROFILE_COLS:
            if r.get(c) is not None:
                p[c] = r[c]
                p["_seen"][c] = collected_at
        p["seen"] = collected_at


def existing_minutes(cur, start: datetime, end: datetime) -> set[datetime]:
    cur.execute("SELECT DISTINCT date_trunc('minute', collected_at) FROM live.pelyr_vessel_rounds"
                " WHERE collected_at >= %s AND collected_at < %s", (start, end))
    return {r[0].astimezone(TAIPEI) for r in cur.fetchall()}


_SEEN_COLS = [f"{c}_seen" for c in PROFILE_COLS]
# 單一語句：UPDATE 既有列（每個欄位只有「該欄位的歸檔時間」比現有 last_seen_at 新才採用歸檔值，缺值保留舊值），
# 沒有既有列的才 INSERT。對應 mig 598 觸發器的 COALESCE 規則，但不讓舊歸檔值蓋過較新的線上值（Codex review PR #323）。
PROFILES_UPSERT_SQL = (
    f"WITH v (mmsi, {', '.join(PROFILE_COLS)}, {', '.join(_SEEN_COLS)}, seen) AS (VALUES %s),"
    " upd AS (UPDATE live.pelyr_vessel_profiles AS t SET "
    + ", ".join(f"{c} = CASE WHEN v.{c}_seen > t.last_seen_at THEN COALESCE(v.{c}, t.{c}) ELSE t.{c} END"
                for c in PROFILE_COLS)
    + ", changed_at = GREATEST(t.changed_at, v.seen), last_seen_at = GREATEST(t.last_seen_at, v.seen)"
    " FROM v WHERE t.mmsi = v.mmsi RETURNING t.mmsi)"
    f" INSERT INTO live.pelyr_vessel_profiles (mmsi, {', '.join(PROFILE_COLS)}, changed_at, last_seen_at)"
    f" SELECT v.mmsi, {', '.join('v.' + c for c in PROFILE_COLS)}, v.seen, v.seen FROM v"
    " WHERE NOT EXISTS (SELECT 1 FROM upd WHERE upd.mmsi = v.mmsi) ON CONFLICT (mmsi) DO NOTHING")
PROFILES_UPSERT_TEMPLATE = (
    "(%s::integer,%s::text,%s::smallint,%s::text,%s::text,%s::text,%s::real,%s::text,"
    + ",".join(["%s::timestamptz"] * len(PROFILE_COLS)) + ",%s::timestamptz)")


def write_day(conn, rounds: list[tuple[datetime, dict]], profiles: dict[int, dict]) -> int:
    from psycopg2.extras import execute_values
    with conn, conn.cursor() as cur:   # 一天一個交易
        written = execute_values(
            cur,
            "INSERT INTO live.pelyr_vessel_rounds (collected_at, seq, n_points, mmsi, lat_e5, lng_e5, age_s, sog_dkn, cog_deg)"
            " VALUES %s ON CONFLICT DO NOTHING RETURNING 1",
            [(t, 0, len(r["mmsi"]), r["mmsi"], r["lat_e5"], r["lng_e5"], r["age_s"], r["sog_dkn"], r["cog_deg"]) for t, r in rounds],
            template="(%s,%s,%s,%s::integer[],%s::integer[],%s::integer[],%s::smallint[],%s::smallint[],%s::smallint[])",
            page_size=20, fetch=True)
        # 規則同 mig 598 觸發器：缺值保留舊值（COALESCE）；逐欄比較「該欄位歸檔時間」與現有 last_seen_at，
        # 由舊到新逐日補時後面的日子會往前推，已有更新的線上資料則不被蓋掉（Codex review PR #322、#323）
        if profiles:
            execute_values(cur, PROFILES_UPSERT_SQL,
                           [(m, *(p[c] for c in PROFILE_COLS), *(p["_seen"].get(c) for c in PROFILE_COLS), p["seen"])
                            for m, p in profiles.items()],
                           template=PROFILES_UPSERT_TEMPLATE)
        return len(written)


def _s3_reader():
    import boto3
    import config
    s3 = boto3.client("s3", aws_access_key_id=config.S3_ACCESS_KEY, aws_secret_access_key=config.S3_SECRET_KEY,
                      region_name=config.S3_REGION or "ap-northeast-1")

    def read(name: str) -> Optional[bytes]:
        buf = io.BytesIO()
        try:
            s3.download_fileobj(config.S3_BUCKET, f"pelyr_vessels/archives/{name}", buf)
        except s3.exceptions.ClientError as e:
            if e.response["Error"]["Code"] in ("404", "NoSuchKey"):
                return None
            raise
        return buf.getvalue()
    return read


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from", dest="d_from", type=date.fromisoformat, required=True)
    ap.add_argument("--to", dest="d_to", type=date.fromisoformat, required=True)
    ap.add_argument("--apply", action="store_true", help="真的寫入；沒加就只演練")
    ap.add_argument("--archive-dir", type=Path, help="改讀本機歸檔目錄")
    ap.add_argument("--db-url", help="預設用 config.SUPABASE_DB_URL；演練不連資料庫")
    args = ap.parse_args(argv)
    if args.d_to < args.d_from:
        ap.error("--to 不可早於 --from")

    if args.archive_dir:
        def read(name: str) -> Optional[bytes]:
            f = args.archive_dir / name
            return f.read_bytes() if f.exists() else None
    else:
        read = _s3_reader()

    conn = None
    if args.apply:
        import psycopg2
        if not args.db_url:
            import config
            args.db_url = config.SUPABASE_DB_URL
        conn = psycopg2.connect(args.db_url)

    oldest = datetime.now(TAIPEI).date() - timedelta(days=KEEP_DAYS - 1)
    last_seen: dict[int, datetime] = {}
    missing = 0
    try:
        for i in range((args.d_to - args.d_from).days + 1):
            day = args.d_from + timedelta(days=i)
            if day < oldest:
                print(f"{day} 超過保留期 {KEEP_DAYS} 天，略過")
                continue
            blob = read(f"{day}.tar.gz")
            if blob is None:
                print(f"{day} 沒有歸檔（當天的歸檔隔天才會產生）")
                missing += 1
                continue
            start = datetime(day.year, day.month, day.day, tzinfo=TAIPEI)
            have: set[datetime] = set()
            if conn:
                with conn, conn.cursor() as cur:
                    have = existing_minutes(cur, start, start + timedelta(days=1))
            rounds, profiles, seen = [], {}, 0
            for t, rows in iter_rounds(day, blob):
                seen += 1
                r = build_round(t, rows, last_seen)   # 已存在的輪次也要跑，去重才接得上
                merge_profiles(profiles, t, rows)
                if r and t not in have:
                    rounds.append((t, r))
            points = sum(len(r["mmsi"]) for _, r in rounds)
            done = f"已寫入 {write_day(conn, rounds, profiles)} 輪" if conn and rounds else ("沒有要補的" if conn else "演練，未寫入")
            print(f"{day} 歸檔 {seen} 輪，要補 {len(rounds)} 輪／{points:,} 點／{len(profiles):,} 艘 → {done}")
    finally:
        if conn:
            conn.close()
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
