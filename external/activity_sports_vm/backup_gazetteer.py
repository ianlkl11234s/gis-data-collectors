"""地點字典每週備份到 S3（VM 為正本；Mac 用 pulse-secret-run activity-gazetteer-pull 拉 latest）。

    python3 backup_gazetteer.py [--db 路徑] [--dry-run]

- sqlite backup API 取一致快照（管線跑一半也不會拿到半寫的檔），integrity_check 通過才上傳。
- 上傳兩份：activity-sports/gazetteer/places_YYYYMMDD.sqlite 與 places_latest.sqlite，metadata 帶 sha256、列數、快照時間。
- 上傳後逐份讀回（get_object）比對大小與 sha256，任一不符 → exit 1。
- 憑證只讀環境變數 S3_ACCESS_KEY／S3_SECRET_KEY／S3_BUCKET／S3_REGION（包裝腳本從 app 環境檔載入），不印值。
- 成功印「[INFO] backup: ok …」，失敗由包裝腳本記「[ERROR] backup: FAILED」（健康報告看這兩行）。
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

PREFIX = "activity-sports/gazetteer"
TAIPEI = timezone(timedelta(hours=8))


def snapshot(db: Path, out: Path) -> int:
    src = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    dst = sqlite3.connect(str(out))
    try:
        src.backup(dst)
        ok = dst.execute("PRAGMA integrity_check").fetchone()[0]
        if ok != "ok":
            raise RuntimeError(f"integrity_check：{ok}")
        return dst.execute("SELECT count(*) FROM places").fetchone()[0]
    finally:
        dst.close()
        src.close()


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="地點字典備份到 S3")
    ap.add_argument("--db", default="/opt/activity-sports/data/gazetteer/places.sqlite")
    ap.add_argument("--dry-run", action="store_true", help="只做快照與檢查，不上傳")
    a = ap.parse_args(argv)
    now = datetime.now(TAIPEI)
    with tempfile.TemporaryDirectory(prefix="activity-gz-") as td:
        snap = Path(td) / "places.sqlite"
        rows = snapshot(Path(a.db), snap)
        size, digest = snap.stat().st_size, sha256(snap)
        keys = [f"{PREFIX}/places_{now:%Y%m%d}.sqlite", f"{PREFIX}/places_latest.sqlite"]
        if a.dry_run:
            print(f"[dry-run] 快照 {rows} 筆、{size} bytes、sha256 {digest}；會上傳 {', '.join(keys)}")
            return 0
        import boto3
        bucket = os.environ.get("S3_BUCKET")
        if not bucket or not os.environ.get("S3_ACCESS_KEY"):
            print("缺 S3_BUCKET 或 S3_ACCESS_KEY，不上傳", file=sys.stderr)
            return 2
        s3 = boto3.client("s3", region_name=os.environ.get("S3_REGION") or None,
                          aws_access_key_id=os.environ.get("S3_ACCESS_KEY"),
                          aws_secret_access_key=os.environ.get("S3_SECRET_KEY"))
        meta = {"sha256": digest, "rows": str(rows), "snapshot-at": now.isoformat(timespec="seconds")}
        for key in keys:
            s3.upload_file(str(snap), bucket, key,
                           ExtraArgs={"ContentType": "application/vnd.sqlite3", "Metadata": meta})
        for key in keys:
            obj = s3.get_object(Bucket=bucket, Key=key)
            h, n = hashlib.sha256(), 0
            for chunk in obj["Body"].iter_chunks(1 << 20):
                h.update(chunk)
                n += len(chunk)
            if n != size or h.hexdigest() != digest:
                print(f"讀回不一致：{key} size {n}／{size} sha256 {h.hexdigest()[:12]}／{digest[:12]}", file=sys.stderr)
                return 1
        print(f"[INFO] backup: ok rows={rows} size={size} sha256={digest} keys={','.join(keys)}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
