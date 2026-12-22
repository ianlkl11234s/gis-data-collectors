#!/usr/bin/env python3
"""tw_live_archive 每日歸檔：本機早於保留期的日期目錄 → S3 tar.gz → 核對大小 → 刪本地。

  - 來源 : <DATA_DIR>/<source>/YYYY/MM/DD/*（原始檔 *.gz 與 heartbeat.jsonl；*.tmp 不收）
  - 目的 : s3://<BUCKET>/<source>/archives/YYYY-MM-DD.tar.gz（日期＝台北時間）
  - 掃本機所有日期目錄（不只最近幾天），漏跑或 S3 失敗的日期下次自動補
  - S3 已有同名物件：不覆寫、本地保留並記錯誤（health_report 會以滯留告警）
  - 上傳後 head_object 大小一致才刪本地；任何一步失敗都不刪本地
  - 保留天數至少 1（今天還在寫，不歸檔）；與 tw_live_snapshots_vm 不同：這裡的檔不是 *.json，什麼副檔名都要打包，
    只有「完全沒有檔案」的目錄才當空目錄刪掉
"""
from __future__ import annotations

import gzip
import logging
import os
import shutil
import sys
import tarfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent / ".env")
except ImportError:  # pragma: no cover
    pass

SOURCES = ("tpe_flights", "tymc_trains", "wra_catchment_rain", "office_queues", "yushan_trails",
           "wra_river_alert_levels")
DATA_DIR = Path(os.environ.get("DATA_DIR", "/var/lib/tw-live-archive/data"))
BUCKET = os.environ.get("S3_BUCKET")
REGION = os.environ.get("S3_REGION", "ap-southeast-2")
RETENTION_DAYS = max(1, int(os.environ.get("ARCHIVE_RETENTION_DAYS", "1")))  # 本機保留最近 N 天（含今天）
TAIPEI_TZ = timezone(timedelta(hours=8))


def s3_client():
    import boto3  # 延後 import：離線測試不需要
    return boto3.client("s3", region_name=REGION,
                        aws_access_key_id=os.environ.get("S3_ACCESS_KEY"),
                        aws_secret_access_key=os.environ.get("S3_SECRET_KEY"))


def local_due_dates(source_dir: Path, today: datetime, keep_days: int) -> list[datetime]:
    cutoff = today - timedelta(days=keep_days)
    out = []
    for day_dir in source_dir.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]"):
        if not day_dir.is_dir():
            continue
        try:
            day = datetime.strptime("/".join(day_dir.parts[-3:]), "%Y/%m/%d").replace(tzinfo=today.tzinfo)
        except ValueError:
            continue
        if day <= cutoff:
            out.append(day)
    return sorted(out)


def s3_object_size(s3, key: str):
    from botocore.exceptions import ClientError
    try:
        return int(s3.head_object(Bucket=BUCKET, Key=key)["ContentLength"])
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def archive_one_day(s3, source: str, day: datetime, head=s3_object_size) -> str:
    date_str = day.strftime("%Y-%m-%d")
    date_dir = DATA_DIR / source / day.strftime("%Y/%m/%d")
    files = sorted(f for f in date_dir.iterdir() if f.is_file() and not f.name.endswith(".tmp"))
    if not files:
        if any(date_dir.iterdir()):  # 只剩 .tmp 等殘件：不刪，留給人看
            raise RuntimeError(f"{date_dir} 沒有可打包的檔案但目錄非空，保留")
        shutil.rmtree(date_dir, ignore_errors=True)
        return f"{date_str}: 空目錄，已刪"
    key = f"{source}/archives/{date_str}.tar.gz"
    existing = head(s3, key)
    if existing is not None:
        raise RuntimeError(f"S3 已有 {key}（{existing:,} B），不覆寫；本地保留待人工處理")
    tmp = DATA_DIR / f".tmp_{source}_{date_str}.tar.gz"
    try:
        # 串流寫檔、不整包放記憶體（VM 只有約 1GB RAM）；mtime=0 讓同內容產生同檔
        with tmp.open("wb") as out, gzip.GzipFile(fileobj=out, mode="wb", mtime=0) as gz, \
                tarfile.open(fileobj=gz, mode="w") as tar:
            for f in files:
                tar.add(str(f), arcname=f.name)
        size = tmp.stat().st_size
        s3.upload_file(str(tmp), BUCKET, key, ExtraArgs={"ContentType": "application/gzip"})
        remote = head(s3, key)
        if remote != size:
            raise RuntimeError(f"上傳後大小不符（本地 {size}、S3 {remote}），保留本地")
    finally:
        tmp.unlink(missing_ok=True)
    shutil.rmtree(date_dir)
    return f"{date_str}: 上傳 {len(files)} 檔 → {key} ({size:,} bytes)，本地刪除"


def archive_all(s3, today: datetime, sources=SOURCES, keep_days: int = RETENTION_DAYS, head=s3_object_size) -> int:
    log = logging.getLogger("archive")
    failed = 0
    for source in sources:
        targets = local_due_dates(DATA_DIR / source, today, keep_days)
        if not targets:
            log.info(f"{source}: 無到期日期")
        for day in targets:
            try:
                log.info(f"{source} " + archive_one_day(s3, source, day, head))
            except Exception as exc:
                log.error(f"{source} {day.date()}: 失敗 — {exc}")
                failed += 1
    return failed


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")
    if not BUCKET:
        logging.error("S3_BUCKET 未設定")
        return 1
    today = datetime.now(TAIPEI_TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    return 1 if archive_all(s3_client(), today) else 0


if __name__ == "__main__":
    sys.exit(main())
