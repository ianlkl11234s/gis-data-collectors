"""集會活動：當天完整清單上 S3 歸檔，監看檔與圖層檔寫 R2 固定檔名。

    python3 publish_gatherings.py [--out 目錄] [--dry-run]

- 守門：檔案必須是這兩小時內產生、圖層至少 MIN_PLACES 個地點；不過就不發布、exit 1，線上保留上一份。
- 先歸檔 S3（唯一歷史），成功才換 R2。每個日期資料夾上傳成功後寫 .archived；之前沒傳成功的日期這輪一起補。
- 憑證只讀環境變數 S3_*／R2_*（包裝腳本從 app 環境檔載入），不印值。
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

TAIPEI = timezone(timedelta(hours=8))
S3_PREFIX = "activity-sports/public_gatherings"
R2_PREFIX = "live/tw/public_gatherings"
R2_CACHE = "public, max-age=600"
MIN_PLACES = 50
MAX_AGE = timedelta(hours=2)


def check(monitor: dict, layer: dict, now: datetime) -> None:
    for name, at in (("monitor", monitor["generated_at"]), ("layer", layer["meta"]["generated_at"])):
        age = now - datetime.fromisoformat(at.replace("Z", "+00:00"))
        if not timedelta(minutes=-5) <= age <= MAX_AGE:
            raise RuntimeError(f"{name} 不是這一輪產生的（{at}）")
    if not isinstance(monitor.get("activities"), list):
        raise RuntimeError("monitor 沒有 activities")
    if len(layer["features"]) < MIN_PLACES:
        raise RuntimeError(f"圖層只有 {len(layer['features'])} 個地點，少於 {MIN_PLACES}")


def pending_days(out: Path) -> list:
    """還沒歸檔，或歸檔後又重跑過的日期資料夾。"""
    days = []
    for d in sorted(out.glob("20??-??-??")):
        src, mark = d / "activities.json", d / ".archived"
        if src.exists() and (not mark.exists() or mark.stat().st_mtime < src.stat().st_mtime):
            days.append(d)
    return days


def archive(s3, bucket: str, out: Path) -> int:
    days = pending_days(out)
    for d in days:
        s3.put_object(Bucket=bucket, Key=f"{S3_PREFIX}/activities_{d.name.replace('-', '')}.json.gz",
                      Body=gzip.compress((d / "activities.json").read_bytes()), ContentType="application/gzip")
        (d / ".archived").touch()
    return len(days)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="集會活動發布")
    ap.add_argument("--out", default="/opt/activity-sports/output/activity/public_gatherings")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    out, now = Path(a.out), datetime.now(TAIPEI)
    monitor, layer = (json.loads((out / n).read_text(encoding="utf-8")) for n in ("monitor.json", "layer.geojson"))
    check(monitor, layer, now)
    summary = f"監看 {len(monitor['activities'])} 場、圖層 {len(layer['features'])} 個地點"
    if a.dry_run:
        print(f"[dry-run] {summary}")
        return 0
    import boto3
    s3 = boto3.client("s3", region_name=os.environ["S3_REGION"], aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                      aws_secret_access_key=os.environ["S3_SECRET_KEY"])
    archived = archive(s3, os.environ["S3_BUCKET"], out)
    r2 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT_URL"], region_name="auto",
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    for key, obj, ctype in (("layer.geojson", layer, "application/geo+json; charset=utf-8"),
                            ("latest.json", monitor, "application/json; charset=utf-8")):
        r2.put_object(Bucket=os.environ["R2_BUCKET"], Key=f"{R2_PREFIX}/{key}", CacheControl=R2_CACHE, ContentType=ctype,
                      Body=json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    print(f"[INFO] 已發布：{summary}；S3 歸檔 {archived} 天")
    return 0


if __name__ == "__main__":
    sys.exit(main())
