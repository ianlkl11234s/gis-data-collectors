#!/usr/bin/env python3
"""VM health snapshot — 每天 07:00 跑，把本機健康度推 S3 給 pulse-host daily_report 撈。

設計目標：
  - VM 自己看自己，產 JSON 推 s3://<BUCKET>/_external_vm_health/<HOST>/YYYY-MM-DD.json
  - pulse-host 端 tasks/daily_report.py 的 _section_external_vm_health 撈這份 JSON
  - 若 VM 死透無法 push，pulse-host 端用 snapshot age > 26h 反推「VM 失聯」

統計範圍：
  - 各 collector log 過去 24h: runs / success / last_success / last_count
  - VM uptime / load avg / disk usage / 記憶體（MemAvailable、swap、PSI）/ data dir 各子目錄大小
  - Outbound 健檢：對 ship_ais / waste_positions 的來源 API 各 ping 一次
    （提早發現「IP 又被擋」這種大事）
  - 告警檢查（2026-11-08 加，結果放 snapshot["alerts"]，daily_report 會在 Telegram 日報標 🔴）：
      · 根目錄磁碟使用率 > DISK_ALERT_PCT（80%）
      · 有日期目錄超過「保留天數 + 2 天」仍留在本機（歸檔卡住）
      · MemAvailable < 150 MB 紅、< 250 MB 黃；swap > 1024 MB 黃；PSI memory full avg300 > 10 黃（讀不到記 None，MemAvailable 讀不到＝黃）
      · target 有 status_file（收集器自己寫的紅黃燈，fire119 起）：alerts 併入紅燈、warnings 另列黃燈

部署：
  - 程式位置 : /opt/external-health/health_report.py
  - cron     : 0 7 * * * 跑（早 1 小時於 pulse-host daily_report，08:00 撈得到）
  - .env     : 共用 /opt/ship-ais/.env 的 S3 key（或自己一份）

可由 ENV `EXTERNAL_VM_HEALTH_CONFIG` 指定 yaml 自訂監測 collector 清單；
無指定時 fallback 到下方 DEFAULT_TARGETS（ship_ais + waste_positions）。
"""
from __future__ import annotations

import gzip
import json
import os
import re
import socket
import subprocess
import sys
import time as _time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

try:
    import yaml  # 選用，沒裝就走 DEFAULT_TARGETS
except ImportError:
    yaml = None  # type: ignore

import boto3
from dotenv import load_dotenv

APP_DIR = Path(__file__).resolve().parent
# 共用 ship_ais 的 .env（同一 VM、同一組 S3 key）；不存在就讀自己目錄
for candidate in (Path("/opt/ship-ais/.env"), APP_DIR / ".env"):
    if candidate.exists():
        load_dotenv(candidate)
        break

TAIPEI_TZ = timezone(timedelta(hours=8))
BUCKET = os.environ.get("S3_BUCKET")
REGION = os.environ.get("S3_REGION", "ap-southeast-2")
S3_PREFIX = "_external_vm_health"

# fallback 監測清單（與 external/*_vm/ 對齊）
DEFAULT_TARGETS: list[dict] = [
    {
        "name": "ship_ais",
        "log_path": "/var/log/ship-ais/collect.log",
        "data_dir": "/var/lib/ship-ais/data/ship_ais",
        "outbound": [
            {"label": "mpbais", "host": "mpbais.motcmpb.gov.tw", "path": "/aismpb/tools/geojsonais.ashx"},
        ],
        # run_pattern：每一輪恰好命中一行（成功抓到或抓取失敗），對照 ship_ais_collect.py main()
        "run_pattern": r"\[INFO\] 抓到 \d+ 艘船|\[ERROR\] FAILED: ",
        "success_pattern": r"Supabase 寫入: history=(\d+)",
        "expected_interval_min": 10,
    },
    {
        "name": "waste_positions",
        "log_path": "/var/log/waste-positions/collect.log",
        "data_dir": "/var/lib/waste-positions/data/waste_positions",
        "outbound": [
            {"label": "kcg",       "host": "openapi.kcg.gov.tw",  "path": "/"},
            {"label": "ntpc",      "host": "data.ntpc.gov.tw",    "path": "/"},
            {"label": "tainan",    "host": "soa.tainan.gov.tw",   "path": "/"},
        ],
        # 每城市各印一行，不能拿城市行算輪數；snapshot 行／FAILED 每輪恰好一行（quiet_hours 不算一輪）
        "run_pattern": r"\[INFO\] snapshot → |\[ERROR\] FAILED: ",
        # 收集器印「Supabase 送出: N 筆」；保留舊字樣「寫入」相容舊版
        "success_pattern": r"Supabase (?:送出|寫入): (\d+) 筆",
        "expected_interval_min": 2,
    },
    {
        "name": "isohe_port_marine",
        "log_path": "/var/log/isohe-port-marine/collect.log",
        "data_dir": "/var/lib/isohe-port-marine/data/isohe_port_marine",
        "outbound": [
            {"label": "isohe_tp_wave", "host": "isohe.ihmt.gov.tw", "path": "/opendata/Wave?port=TP&format=JSON"},
        ],
        "run_pattern": r"\[INFO\] Fetched stations=|\[ERROR\] Fetch or local snapshot failed"
                       r"|\[ERROR\] Another collect run still holds the lock",
        # 收集器印「readings_sent=a/b」（舊版 readings=）；本輪已由 buffer 補寫也算成功（沒有筆數）
        "success_pattern": r"Supabase 寫入: stations=(\d+) readings(?:_sent)?=|Current batch was already written by buffer flush",
        "expected_interval_min": 10,
    },
    {
        "name": "fire119",
        "log_path": "/var/log/fire119/collect.log",
        "data_dir": "/var/lib/fire119/data/fire119",
        "outbound": [
            {"label": "tfd119", "host": "service119.tfd.gov.tw", "path": "/"},
            {"label": "pbs", "host": "rtr.pbs.gov.tw", "path": "/"},
        ],
        # 每輪恰好一行「本輪結束」（記憶體不足跳過、flock 被占用不算一輪）；致命錯誤印 FAILED
        "run_pattern": r"\[INFO\] 本輪結束 |\[ERROR\] FAILED: ",
        # db=ok（寫入成功）或 db=none（沒有變化、不必連 DB）才算成功；buffered／fail 不算
        "success_pattern": r"\[INFO\] 本輪結束 .* db=(?:ok|none) written=(\d+)",
        "expected_interval_min": 1,
        # runner 自己算好的各來源紅黃燈（fire119_collect.evaluate_health），超過 15 分鐘沒更新＝runner 停了
        "status_file": "/var/lib/fire119/state/source_health.json",
        "status_stale_min": 15,
    },
    {
        # road_excavation（2026-12-02）：25 個抓取單位、cron 每 30 分鐘（不排 00:53／01:23／03:23），每輪恰好一行「本輪結束」
        "name": "road_excavation",
        "log_path": "/var/log/road-excavation/collect.log",
        "data_dir": "/var/lib/road-excavation/data/road_excavation",
        "outbound": [
            {"label": "thb", "host": "dgs.thb.gov.tw", "path": "/"},
            {"label": "tpe", "host": "tpnco.blob.core.windows.net", "path": "/"},
            {"label": "ntpc", "host": "data.ntpc.gov.tw", "path": "/"},
            {"label": "txg", "host": "newdatacenter.taichung.gov.tw", "path": "/"},
            {"label": "pthg", "host": "e-road.pthg.gov.tw", "path": "/"},
            {"label": "khh", "host": "openapi.kcg.gov.tw", "path": "/"},
        ],
        "run_pattern": r"\[INFO\] 本輪結束 |\[ERROR\] FAILED: ",
        # db=ok（有寫入）或 db=none（沒有到期單位／只更新狀態）才算成功；fail 不算
        "success_pattern": r"\[INFO\] 本輪結束 .* db=(?:ok|none) written=(\d+)",
        "expected_interval_min": 30,
        "status_file": "/var/lib/road-excavation/state/source_health.json",
        "status_stale_min": 100,
    },
    # tw_live_snapshots（2026-11-22）：同一支 collect_tw_snapshots.py、同一份 log，每輪恰好一行「<which>: features=」；
    # 失敗時印「<which>: FAILED: …」（2026-11-23 起，兩個來源各自一種，共用 log 不會互相算到）；
    # max_success_age_min：超過這麼久沒有成功行就紅燈（連 cron 沒跑、被 timeout 殺掉都抓得到）。
    # nav 內容沒變時不存檔，data_dir 新鮮度不代表有跑
    {
        "name": "motcmpb_nav_notices",
        "log_path": "/var/log/tw-live-snapshots/collect.log",
        "data_dir": "/var/lib/tw-live-snapshots/data/motcmpb_nav_notices",
        "outbound": [
            {"label": "aton", "host": "aton.motcmpb.gov.tw", "path": "/navmark/get_notice_opendata/"},
        ],
        "run_pattern": r"\[INFO\] nav: features=|\[ERROR\] nav: FAILED: ",
        "success_pattern": r"\[INFO\] nav: features=(\d+) ",
        "expected_interval_min": 60,
        "max_success_age_min": 180,
    },
    {
        "name": "cdc_dengue_cluster",
        "log_path": "/var/log/tw-live-snapshots/collect.log",
        "data_dir": "/var/lib/tw-live-snapshots/data/cdc_dengue_cluster",
        "outbound": [
            {"label": "cdc_od", "host": "od.cdc.gov.tw", "path": "/eic/DengueCluster/DengueCluster_all.json"},
        ],
        "run_pattern": r"\[INFO\] dengue: features=|\[ERROR\] dengue: FAILED: ",
        # 非流行季 0 筆是正常的，只要有跑完就算成功
        "success_pattern": r"\[INFO\] dengue: features=(\d+) ",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,  # log 只讀 24h，等於「過去 24 小時要有一次成功」
    },
    {
        "name": "tfda_drug_shortage",
        "log_path": "/var/log/tw-live-snapshots/collect.log",
        "data_dir": "/var/lib/tw-live-snapshots/data/tfda_drug_shortage",
        "outbound": [
            {"label": "tfda_dsms", "host": "dsms.fda.gov.tw", "path": "/"},
        ],
        "run_pattern": r"\[INFO\] drug: features=|\[ERROR\] drug: FAILED: ",
        # 0 筆＝首頁沒有短缺公告，有跑完就算成功
        "success_pattern": r"\[INFO\] drug: features=(\d+) ",
        "expected_interval_min": 360,
        "max_success_age_min": 780,  # 每 6 小時一次，漏兩輪才紅
    },
    # tw-live-archive（2026-12-18，尚未部署）：live_archive.py 每輪一行「<source>: ok …／FAILED: …」，五個來源共用一份 log。
    # 內容沒變不存檔（只記 heartbeat），所以 data_dir 新鮮度不代表有跑，一律看成功行。
    # office_queues 只在週一到週五 08:00–17:55 跑：週末空窗約 62 小時，window_h／max_success_age_min 放寬到涵蓋它。
    {
        "name": "tpe_flights",
        "log_path": "/var/log/tw-live-archive/collect.log",
        "data_dir": "/var/lib/tw-live-archive/data/tpe_flights",
        "run_pattern": r"\[(?:INFO|ERROR)\] tpe_flights: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] tpe_flights: ok",
        "expected_interval_min": 5,
        "max_success_age_min": 30,
    },
    {
        "name": "tymc_trains",
        "log_path": "/var/log/tw-live-archive/collect.log",
        "data_dir": "/var/lib/tw-live-archive/data/tymc_trains",
        "run_pattern": r"\[(?:INFO|ERROR)\] tymc_trains: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] tymc_trains: ok",
        "expected_interval_min": 1,
        "max_success_age_min": 15,
    },
    {
        "name": "wra_catchment_rain",
        "log_path": "/var/log/tw-live-archive/collect.log",
        "data_dir": "/var/lib/tw-live-archive/data/wra_catchment_rain",
        "run_pattern": r"\[(?:INFO|ERROR)\] wra_catchment_rain: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] wra_catchment_rain: ok",
        "expected_interval_min": 360,
        "max_success_age_min": 780,
    },
    {
        "name": "office_queues",
        "log_path": "/var/log/tw-live-archive/collect.log",
        "data_dir": "/var/lib/tw-live-archive/data/office_queues",
        "run_pattern": r"\[(?:INFO|ERROR)\] office_queues: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] office_queues: ok",
        "window_h": 96,
        "expected_interval_min": 5,
        "max_success_age_min": 4500,
    },
    {
        "name": "yushan_trails",
        "log_path": "/var/log/tw-live-archive/collect.log",
        "data_dir": "/var/lib/tw-live-archive/data/yushan_trails",
        "run_pattern": r"\[(?:INFO|ERROR)\] yushan_trails: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] yushan_trails: ok",
        "expected_interval_min": 60,
        "max_success_age_min": 240,
    },
    {
        "name": "wra_river_alert_levels",
        "log_path": "/var/log/tw-live-archive/collect.log",
        "data_dir": "/var/lib/tw-live-archive/data/wra_river_alert_levels",
        "run_pattern": r"\[(?:INFO|ERROR)\] wra_river_alert_levels: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] wra_river_alert_levels: ok",
        "expected_interval_min": 360,
        "max_success_age_min": 780,
    },
    # taipower（2026-11-30）：taipower_run.py 每支每輪印一行「<name>: ok」或「<name>: FAILED」（log_result），
    # 三支共用一份 log；lightning_events 上游空檔、0 筆仍算 ok。
    {
        "name": "power_taipower",
        "log_path": "/var/log/taipower/collect.log",
        "data_dir": "/var/lib/taipower/data/power_taipower",
        "outbound": [
            {"label": "taipower", "host": "service.taipower.com.tw",
             "path": "/data/opendata/apply/file/d006020/001.json"},
        ],
        "run_pattern": r"\[(?:INFO|ERROR)\] power_taipower: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] power_taipower: ok",
        "expected_interval_min": 10,
        "max_success_age_min": 60,
    },
    {
        "name": "nuclear_radiation",
        "log_path": "/var/log/taipower/collect.log",
        "data_dir": "/var/lib/taipower/data/nuclear_radiation",
        "run_pattern": r"\[(?:INFO|ERROR)\] nuclear_radiation: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] nuclear_radiation: ok",
        "expected_interval_min": 15,
        "max_success_age_min": 90,
    },
    {
        "name": "lightning_events",
        "log_path": "/var/log/taipower/collect.log",
        "data_dir": "/var/lib/taipower/data/lightning_events",
        "run_pattern": r"\[(?:INFO|ERROR)\] lightning_events: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] lightning_events: ok",
        "expected_interval_min": 30,
        "max_success_age_min": 180,
    },
    # er-hospital（2026-12-11）：er_hospital_run.py 每輪印一行「er_hospital_realtime: ok／FAILED」（log_result）。
    # 不設 outbound：NHI 憑證缺 Subject Key Identifier，這裡的 urllib 會驗證失敗而誤報（collector 本身用 verify=False）。
    {
        "name": "er_hospital_realtime",
        "log_path": "/var/log/er-hospital/collect.log",
        "data_dir": "/var/lib/er-hospital/data/er_hospital_realtime",
        "run_pattern": r"\[(?:INFO|ERROR)\] er_hospital_realtime: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] er_hospital_realtime: ok",
        "expected_interval_min": 15,
        "max_success_age_min": 90,
    },
    # taichung-microsensors（2026-12-11）：taichung_microsensors_run.py 每輪印一行「taichung_microsensors: ok／FAILED」。
    # 上游凍結時 collector 不寫 DB 但仍回成功（資料新鮮度由 DB 端 freshness 管），這裡看的是 runner 有沒有在跑。
    {
        "name": "taichung_microsensors",
        "log_path": "/var/log/taichung-microsensors/collect.log",
        "data_dir": "/var/lib/taichung-microsensors/data/taichung_microsensors",
        "outbound": [
            {"label": "taichung_opendata", "host": "newdatacenter.taichung.gov.tw",
             "path": "/api/v1/no-auth/resource.download?rid=5a16b622-95ca-4e80-9d9f-e62a42962f4e"},
        ],
        "run_pattern": r"\[(?:INFO|ERROR)\] taichung_microsensors: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] taichung_microsensors: ok",
        "expected_interval_min": 10,
        "max_success_age_min": 60,
    },
    # wra（2026-11-30）：wra_run.py 每支每輪印一行「<name>: ok／FAILED」，5 支共用一份 log。
    # 每日兩支一天跑 2 次（10:43、16:43）；燈號沒變時整批不寫仍算 ok。
    {
        "name": "river_water_level",
        "log_path": "/var/log/wra/collect.log",
        "data_dir": "/var/lib/wra/data/river_water_level",
        "outbound": [
            {"label": "wra_opendata", "host": "opendata.wra.gov.tw", "path": "/api/v2/73c4c3de-4045-4765-abeb-89f9f9cd5ff0?format=JSON"},
        ],
        "run_pattern": r"\[(?:INFO|ERROR)\] river_water_level: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] river_water_level: ok",
        "expected_interval_min": 10,
        "max_success_age_min": 60,
    },
    {
        "name": "groundwater_level",
        "log_path": "/var/log/wra/collect.log",
        "data_dir": "/var/lib/wra/data/groundwater_level",
        "run_pattern": r"\[(?:INFO|ERROR)\] groundwater_level: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] groundwater_level: ok",
        "expected_interval_min": 60,
        "max_success_age_min": 180,
    },
    {
        "name": "water_reservoir",
        "log_path": "/var/log/wra/collect.log",
        "data_dir": "/var/lib/wra/data/water_reservoir",
        "run_pattern": r"\[(?:INFO|ERROR)\] water_reservoir: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] water_reservoir: ok",
        "expected_interval_min": 60,
        "max_success_age_min": 180,
    },
    {
        "name": "water_reservoir_daily_ops",
        "log_path": "/var/log/wra/collect.log",
        "data_dir": "/var/lib/wra/data/water_reservoir_daily_ops",
        "run_pattern": r"\[(?:INFO|ERROR)\] water_reservoir_daily_ops: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] water_reservoir_daily_ops: ok",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,
    },
    {
        "name": "wra_drought_alert",
        "log_path": "/var/log/wra/collect.log",
        "data_dir": "/var/lib/wra/data/wra_drought_alert",
        "outbound": [
            {"label": "wra_www", "host": "www.wra.gov.tw", "path": "/EarlyWarning.aspx?n=18804&sms=9114"},
        ],
        "run_pattern": r"\[(?:INFO|ERROR)\] wra_drought_alert: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] wra_drought_alert: ok",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,
    },
    # freeway_tisv（2026-12-02，尚未部署）：freeway_tisv_run.py 每輪固定一行「<name>: ok／FAILED」；
    # tdcs＋replay 06:11、motc20 01:17 同寫 collect.log，archive 03:41 寫 archive.log。replay 另會印 NETWORK_STALE 警告（收據仍 ok）。
    {
        "name": "freeway_tdcs",
        "log_path": "/var/log/freeway-tisv/collect.log",
        "data_dir": "/var/lib/freeway-tisv/data/freeway_tdcs",
        "run_pattern": r"\[(?:INFO|ERROR)\] tdcs: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] tdcs: ok",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,
    },
    {
        "name": "freeway_gantry_replay",
        "log_path": "/var/log/freeway-tisv/collect.log",
        "data_dir": "/var/lib/freeway-tisv/data/freeway_tdcs",
        "run_pattern": r"\[(?:INFO|ERROR)\] replay: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] replay: ok",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,
    },
    {
        "name": "freeway_motc20",
        "log_path": "/var/log/freeway-tisv/collect.log",
        "data_dir": "/var/lib/freeway-tisv/data/freeway_motc20",
        "run_pattern": r"\[(?:INFO|ERROR)\] freeway_motc20: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] freeway_motc20: ok",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,
    },
    {
        # 國道看板文字回放（FWY-5）：motc20 每日抓完後同一把鎖內接著跑
        "name": "freeway_cms_replay",
        "log_path": "/var/log/freeway-tisv/collect.log",
        "data_dir": "/var/lib/freeway-tisv/data/freeway_motc20",
        "run_pattern": r"\[(?:INFO|ERROR)\] freeway_cms_replay: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] freeway_cms_replay: ok",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,
    },
    {
        "name": "freeway_tisv_archive",
        "log_path": "/var/log/freeway-tisv/archive.log",
        "data_dir": "/var/lib/freeway-tisv/data/freeway_tdcs",
        "run_pattern": r"\[(?:INFO|ERROR)\] archive: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] archive: ok",
        "expected_interval_min": 1440,
        "max_success_age_min": 1440,
    },
    # activity-sports（2026-12-17）：運動賽事每日管線 05:13，run_activity_sports.sh 每輪寫「daily: ok」或「daily: FAILED」，
    # 記憶體不足／上一輪還在跑會寫 WARNING 並跳過。看 48 小時：連續 2 天沒有 ok → 紅燈；24 小時內有失敗或跳過 → 黃燈。
    {
        "name": "activity_sports_daily",
        "log_path": "/var/log/activity-sports/daily.log",
        "data_dir": "/var/lib/activity-sports/data",
        "run_pattern": r"\[(?:INFO|ERROR)\] daily: (?:ok|FAILED)|\[WARNING\] (?:記憶體不足|daily：上一輪還在跑)",
        "success_pattern": r"\[INFO\] daily: ok",
        "warn_pattern": r"\[ERROR\] daily: FAILED|\[WARNING\] (?:記憶體不足|daily：上一輪還在跑)",
        "window_h": 48,
        "expected_interval_min": 1440,
        "max_success_age_min": 2880,
    },
    # 集會與活動（2026-12-22）：每天 05:34、16:34；gatherings: ok＝收集與發布都成功
    {
        "name": "public_gatherings",
        "log_path": "/var/log/activity-sports/gatherings.log",
        "data_dir": "/var/lib/activity-sports/output/activity/public_gatherings",
        "run_pattern": r"\[(?:INFO|ERROR)\] (?:gatherings: (?:ok|FAILED)|collect: FAILED)|\[WARNING\] (?:記憶體不足|gatherings：上一輪還在跑)",
        "success_pattern": r"\[INFO\] gatherings: ok",
        "warn_pattern": r"\[ERROR\] (?:gatherings|collect): FAILED|\[WARNING\] (?:記憶體不足|gatherings：上一輪還在跑)",
        "window_h": 48,
        "expected_interval_min": 720,
        "max_success_age_min": 1800,
    },
    # 地點字典每週一 09:00 備份到 S3（weekly 模式第一步）
    {
        "name": "activity_sports_gazetteer_backup",
        "log_path": "/var/log/activity-sports/weekly.log",
        "data_dir": "/var/lib/activity-sports/data/gazetteer",
        "run_pattern": r"\[(?:INFO|ERROR)\] backup: (?:ok|FAILED)",
        "success_pattern": r"\[INFO\] backup: ok",
        "warn_pattern": r"\[ERROR\] backup: FAILED",
        "window_h": 192,
        "expected_interval_min": 10080,
        "max_success_age_min": 11520,
    },
    # 待查通知（weekly 模式第二步，備份之後）：Slack token 失效、bot 進不了頻道時寫「weekly: FAILED」，
    # 備份照樣 ok，所以要獨立看，不然通知壞掉不會出現在健康報告。上一輪還在跑而跳過也算黃燈。
    {
        "name": "activity_sports_weekly_notify",
        "log_path": "/var/log/activity-sports/weekly.log",
        "data_dir": "/var/lib/activity-sports/data",
        "run_pattern": r"\[(?:INFO|ERROR)\] weekly: (?:ok|FAILED)|\[WARNING\] weekly：上一輪還在跑",
        "success_pattern": r"\[INFO\] weekly: ok",
        "warn_pattern": r"\[ERROR\] weekly: FAILED|\[WARNING\] weekly：上一輪還在跑",
        "window_h": 192,
        "expected_interval_min": 10080,
        "max_success_age_min": 11520,
    },
]


DISK_ALERT_PCT = int(os.environ.get("VM_DISK_ALERT_PCT", "80"))
STALE_GRACE_DAYS = 2

# 記憶體（2026-12-11 加；VM 只有 920 MB、可用約 350 MB，14 個 app 共用）
MEM_ALERT_MB = int(os.environ.get("VM_MEM_ALERT_MB", "150"))    # MemAvailable < 此值 → 紅燈
MEM_WARN_MB = int(os.environ.get("VM_MEM_WARN_MB", "250"))      # MemAvailable < 此值 → 黃燈
SWAP_WARN_MB = int(os.environ.get("VM_SWAP_WARN_MB", "1024"))   # swap 使用 > 此值 → 黃燈
PSI_WARN = float(os.environ.get("VM_PSI_MEM_FULL_WARN", "10"))  # /proc/pressure/memory full avg300 > 此值 → 黃燈

# 歸檔滯留檢查：每支 app 的資料根目錄、保留天數來源（app .env 的 ARCHIVE_RETENTION_DAYS）
# keep_extra：archive 腳本實際多留的天數（immigration 保留 N+1 天）
ARCHIVE_TARGETS: list[dict] = [
    {"app": "ship-ais", "root": "/var/lib/ship-ais/data", "collectors": ["ship_ais"], "default_retention": 7},
    {"app": "waste-positions", "root": "/var/lib/waste-positions/data", "collectors": ["waste_positions"], "default_retention": 7},
    {"app": "isohe-port-marine", "root": "/var/lib/isohe-port-marine/data", "collectors": ["isohe_port_marine"], "default_retention": 3},
    {"app": "immigration-apis-airport", "root": "/var/lib/immigration-apis-airport/data",
     "collectors": ["immigration_apis_airport"], "default_retention": 7, "keep_extra": 1},
    {"app": "cdc-public-health", "root": "/var/lib/cdc-public-health/data",
     "collectors": ["cdc_public_health_weekly"], "default_retention": 1},
    # moa-opendata：data/ 底下每個子目錄都是一支 collector（buffer、.archive-receipts 除外）
    {"app": "moa-opendata", "root": "/var/lib/moa-opendata/data", "collectors": "*", "default_retention": 7},
    # fire119：解析後的列（原始回應在 /var/lib/fire119/raw，不歸檔、3 天後刪，不在這裡檢查）
    {"app": "fire119", "root": "/var/lib/fire119/data", "collectors": ["fire119", "pbs_road_events"],
     "default_retention": 2},
    # road-excavation：正規化快照＋去個資原始檔（ARCHIVE_RETENTION_DAYS=3）
    {"app": "road-excavation", "root": "/var/lib/road-excavation/data", "collectors": ["road_excavation"],
     "default_retention": 3},
    {"app": "tw-live-snapshots", "root": "/var/lib/tw-live-snapshots/data",
     "collectors": ["cdc_dengue_cluster", "motcmpb_nav_notices", "tfda_drug_shortage"], "default_retention": 7},
    {"app": "tw-live-archive", "root": "/var/lib/tw-live-archive/data",
     "collectors": ["tpe_flights", "tymc_trains", "wra_catchment_rain", "office_queues", "yushan_trails",
                    "wra_river_alert_levels"],
     "default_retention": 1},
    {"app": "taipower", "root": "/var/lib/taipower/data",
     "collectors": ["power_taipower", "nuclear_radiation", "lightning_events"], "default_retention": 3},
    {"app": "er-hospital", "root": "/var/lib/er-hospital/data",
     "collectors": ["er_hospital_realtime"], "default_retention": 3},
    {"app": "taichung-microsensors", "root": "/var/lib/taichung-microsensors/data",
     "collectors": ["taichung_microsensors"], "default_retention": 3},
    {"app": "wra", "root": "/var/lib/wra/data",
     "collectors": ["river_water_level", "groundwater_level", "water_reservoir",
                    "water_reservoir_daily_ops", "wra_drought_alert"], "default_retention": 3},
    # freeway-tisv：TDCS 要等資料日 +5 天定稿才歸檔，retention 要含這段（app 環境檔設 ARCHIVE_RETENTION_DAYS=10）
    {"app": "freeway-tisv", "root": "/var/lib/freeway-tisv/data",
     "collectors": ["freeway_tdcs", "freeway_motc20"], "default_retention": 10},
]
_NON_COLLECTOR_DIRS = {"buffer", "state", ".archive-receipts", "weather_raw"}


try:  # 主 repo 用 utils.redact；VM 優先用同目錄 vm_buffer；都沒有就用保守版（舊版 vm_buffer 也不會 import 失敗）
    from utils.redact import redact_secrets
except ImportError:
    try:
        from vm_buffer import redact_secrets
    except ImportError:
        import re as _re

        def redact_secrets(text) -> str:
            return _re.sub(
                r"(?i)([a-z][a-z0-9+.\-]*://)\S+|((?:key|token|secret|passw\w*|auth\w*|sig\w*)\w*\s*[=:]\s*(?:(?:bearer|basic)\s+)?)\S+",
                lambda m: f"{m.group(1)}<URL>" if m.group(1) else f"{m.group(2)}<REDACTED>",
                "" if text is None else str(text))

def app_retention_days(app: str, default: int) -> int:
    env_file = Path(f"/opt/{app}/.env")
    try:
        from dotenv import dotenv_values
        value = dotenv_values(env_file).get("ARCHIVE_RETENTION_DAYS") if env_file.exists() else None
        return int(value) if value else default
    except (ValueError, OSError):
        return default


def stale_date_dirs(collector_dir: Path, keep_days: int, today: datetime) -> list[str]:
    """回傳超過 keep_days + STALE_GRACE_DAYS 天仍在本機的日期（YYYY-MM-DD，舊到新）。"""
    out = []
    for day_dir in collector_dir.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]"):
        if not day_dir.is_dir():
            continue
        try:
            day = datetime.strptime("/".join(day_dir.parts[-3:]), "%Y/%m/%d").date()
        except ValueError:
            continue
        if (today.date() - day).days > keep_days + STALE_GRACE_DAYS:
            out.append(day.isoformat())
    return sorted(out)


def run_checks(system: dict, targets: list[dict] | None = None, today: datetime | None = None) -> tuple[dict, list[str]]:
    """磁碟與歸檔滯留檢查；回傳 (checks 明細, alerts 文字清單)。"""
    today = today or datetime.now(TAIPEI_TZ)
    alerts: list[str] = []
    disk = system.get("disk_used_pct")
    if disk is None:
        alerts.append("無法讀取磁碟使用率")
    elif disk > DISK_ALERT_PCT:
        alerts.append(f"磁碟使用率 {disk}% > {DISK_ALERT_PCT}%（剩 {system.get('disk_avail')}）")

    stale: dict[str, dict] = {}
    for t in targets if targets is not None else ARCHIVE_TARGETS:
        root = Path(t["root"])
        if not root.exists():
            continue
        keep = app_retention_days(t["app"], t["default_retention"]) + t.get("keep_extra", 0)
        if t["collectors"] == "*":
            names = sorted(p.name for p in root.iterdir() if p.is_dir() and p.name not in _NON_COLLECTOR_DIRS)
        else:
            names = t["collectors"]
        for name in names:
            dates = stale_date_dirs(root / name, keep, today)
            if dates:
                stale[name] = {"keep_days": keep, "dates": dates}
                shown = ", ".join(dates[:5]) + (f" …共 {len(dates)} 天" if len(dates) > 5 else "")
                alerts.append(f"{name} 有日期目錄超過保留 {keep}+{STALE_GRACE_DAYS} 天未清：{shown}")
    return {"disk_alert_pct": DISK_ALERT_PCT, "stale_date_dirs": stale}, alerts


def memory_checks(system: dict) -> tuple[dict, list[str], list[str]]:
    """記憶體告警；回 (明細, alerts 紅, warnings 黃)。讀不到的指標記 None，不當成正常或 0。

    MemAvailable < MEM_ALERT_MB 紅、< MEM_WARN_MB 黃；swap 使用 > SWAP_WARN_MB 黃；PSI full avg300 > PSI_WARN 黃。
    MemAvailable 讀不到＝無法判斷 → 黃燈；PSI 讀不到（核心未開 PSI）只在明細標 None，不告警。
    """
    alerts: list[str] = []
    warnings: list[str] = []
    avail = system.get("mem_available_mb")
    swap = system.get("swap_used_mb")
    psi = system.get("psi_mem_full_avg300")
    if avail is None:
        warnings.append("無法讀取 MemAvailable（/proc/meminfo），記憶體狀態未知")
    elif avail < MEM_ALERT_MB:
        alerts.append(f"可用記憶體 {avail} MB < {MEM_ALERT_MB} MB（收集器開始跳過、有 OOM 風險）")
    elif avail < MEM_WARN_MB:
        warnings.append(f"可用記憶體 {avail} MB < {MEM_WARN_MB} MB")
    if swap is not None and swap > SWAP_WARN_MB:
        warnings.append(f"swap 使用 {swap} MB > {SWAP_WARN_MB} MB")
    if psi is not None and psi > PSI_WARN:
        warnings.append(f"記憶體壓力 PSI full avg300 = {psi} > {PSI_WARN:g}")
    detail = {
        "mem_alert_mb": MEM_ALERT_MB, "mem_warn_mb": MEM_WARN_MB, "swap_warn_mb": SWAP_WARN_MB,
        "psi_warn": PSI_WARN, "mem_available_mb": avail, "swap_used_mb": swap, "psi_mem_full_avg300": psi,
    }
    return detail, alerts, warnings


def status_file_checks(targets: list[dict], now: datetime | None = None) -> tuple[dict, list[str], list[str]]:
    """讀 target 的 status_file（收集器自己算好的紅黃燈）；回 (明細, alerts 紅, warnings 黃)。

    檔案不存在：該收集器還沒部署，略過。超過 status_stale_min 分鐘沒更新：runner 停了 → 紅。
    """
    now = now or datetime.now(TAIPEI_TZ)
    detail: dict[str, dict] = {}
    alerts: list[str] = []
    warnings: list[str] = []
    for t in targets:
        path = t.get("status_file")
        if not path or not Path(path).exists():
            continue
        name = t["name"]
        try:
            status = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            alerts.append(f"{name} 狀態檔讀取失敗：{redact_secrets(exc)}")
            continue
        age_min = (now.timestamp() - Path(path).stat().st_mtime) / 60
        stale = t.get("status_stale_min", 15)
        if age_min > stale:
            alerts.append(f"{name} 狀態檔 {age_min:.0f} 分鐘沒更新（> {stale}），runner 可能停了")
        alerts.extend(f"{name}: {a}" for a in status.get("alerts") or [])
        warnings.extend(f"{name}: {w}" for w in status.get("warnings") or [])
        detail[name] = {"updated_at": status.get("updated_at"),
                        "last_round": (status.get("runner") or {}).get("last_round")}
    return detail, alerts, warnings


def freshness_alerts(targets: list[dict], collectors: dict[str, dict], now: datetime | None = None) -> list[str]:
    """target 設了 max_success_age_min：過去沒有成功行、或最後成功太久以前 → 紅燈。

    log 讀不到（error）也要報，不能因為沒有統計就當正常。沒設該欄位的 target 不檢查。
    """
    now = now or datetime.now(TAIPEI_TZ)
    alerts: list[str] = []
    for t in targets:
        limit = t.get("max_success_age_min")
        if not limit:
            continue
        c = collectors.get(t["name"]) or {}
        if "error" in c:
            alerts.append(f"{t['name']} 無法確認新鮮度：{c['error']}")
            continue
        last = c.get("last_success_at")
        if not last:
            alerts.append(f"{t['name']} 過去 {t.get('window_h', 24)} 小時沒有任何成功紀錄（要求 {limit} 分鐘內）")
            continue
        age = (now - datetime.fromisoformat(last)).total_seconds() / 60
        if age > limit:
            alerts.append(f"{t['name']} 已 {age:.0f} 分鐘沒有成功紀錄（> {limit}）")
    return alerts


def warn_line_warnings(collectors: dict[str, dict]) -> list[str]:
    """target 設了 warn_pattern：24 小時內有失敗或跳過的行 → 黃燈（成功行之外的異常也要看得到）。"""
    out: list[str] = []
    for name, c in collectors.items():
        if c.get("warn_24h"):
            out.append(f"{name} 24 小時內有 {c['warn_24h']} 筆失敗或跳過：{c.get('last_warn') or ''}")
    return out


def load_targets() -> list[dict]:
    cfg_path = os.environ.get("EXTERNAL_VM_HEALTH_CONFIG")
    if cfg_path and yaml is not None and Path(cfg_path).exists():
        with open(cfg_path, encoding="utf-8") as f:
            return yaml.safe_load(f) or DEFAULT_TARGETS
    return DEFAULT_TARGETS


# ────────────────────────────────────────────────────────────────────
# 系統指標
# ────────────────────────────────────────────────────────────────────
def read_memory_metrics(meminfo: str = "/proc/meminfo", psi: str = "/proc/pressure/memory") -> dict:
    """MemAvailable／swap 使用量（MB）與 PSI full avg300；任何一項讀不到就是 None（不是 0）。"""
    out: dict = {"mem_available_mb": None, "swap_used_mb": None, "psi_mem_full_avg300": None}
    try:
        kb: dict[str, int] = {}
        with open(meminfo, encoding="utf-8") as f:
            for line in f:
                key, _, rest = line.partition(":")
                if key in ("MemAvailable", "SwapTotal", "SwapFree"):
                    kb[key] = int(rest.split()[0])
        if "MemAvailable" in kb:
            out["mem_available_mb"] = kb["MemAvailable"] // 1024
        if "SwapTotal" in kb and "SwapFree" in kb:
            out["swap_used_mb"] = max(kb["SwapTotal"] - kb["SwapFree"], 0) // 1024
    except (OSError, ValueError, IndexError):
        pass
    try:
        with open(psi, encoding="utf-8") as f:
            for line in f:
                if line.startswith("full "):
                    fields = dict(p.split("=", 1) for p in line.split()[1:] if "=" in p)
                    out["psi_mem_full_avg300"] = float(fields["avg300"])
    except (OSError, ValueError, KeyError):
        pass
    return out


def system_metrics() -> dict:
    out: dict = {"hostname": socket.gethostname()}
    try:
        with open("/proc/uptime", encoding="utf-8") as f:
            up_sec = float(f.read().split()[0])
        out["uptime_days"] = round(up_sec / 86400, 2)
    except Exception:
        out["uptime_days"] = None
    try:
        load1, _load5, _load15 = os.getloadavg()
        out["load_avg_1m"] = round(load1, 2)
    except Exception:
        out["load_avg_1m"] = None
    out.update(read_memory_metrics())
    try:
        res = subprocess.run(["df", "-h", "/"], capture_output=True, text=True, timeout=5)
        line = res.stdout.splitlines()[1].split()
        out["disk_used_pct"] = int(line[4].rstrip("%"))
        out["disk_avail"] = line[3]
    except Exception:
        out["disk_used_pct"] = None
    return out


# ────────────────────────────────────────────────────────────────────
# Collector log 分析（過去 24h）
# ────────────────────────────────────────────────────────────────────
LOG_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\s")
# 舊版共用的輪數標記（沒有 run_pattern 的自訂 target 才用）
LEGACY_RUN_PATTERN = r"\[INFO\] (抓到|高雄市|新北市|臺南市|開始)"


def _read_lines(path: Path) -> list[str]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8", errors="replace") as f:
        return f.readlines()


MAX_ROTATED_FILES = 14   # 往回讀的輪替檔上限（daily 輪替 ≈ 14 天），避免異常時無限往回讀


def _first_log_ts(lines: list[str]) -> datetime | None:
    for line in lines:
        m = LOG_TS_RE.match(line)
        if m:
            try:
                return datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=TAIPEI_TZ)
            except ValueError:
                continue
    return None


def _read_rotated_first(log_path: str, cutoff: datetime) -> list[str]:
    """由新到舊讀 .1、.2…（.N 或 .N.gz），直到某個檔的第一行已早於 cutoff（再舊的不需要）或達上限；回傳由舊到新的行。"""
    chunks: list[list[str]] = []
    for n in range(1, MAX_ROTATED_FILES + 1):
        rotated = next((q for q in (Path(f"{log_path}.{n}"), Path(f"{log_path}.{n}.gz")) if q.exists()), None)
        if rotated is None:
            break
        lines = _read_lines(rotated)
        chunks.append(lines)
        first = _first_log_ts(lines)
        if first is not None and first < cutoff:
            break
    out: list[str] = []
    for lines in reversed(chunks):
        out.extend(lines)
    return out


def analyze_log(log_path: str, success_pattern: str, run_pattern: str | None = None,
                now: datetime | None = None, window_h: int = 24, warn_pattern: str | None = None) -> dict:
    """統計過去 24h 的 runs / success / last_success / last_count。

    若 VM 設了 logrotate（_vm_template/logrotate.example：daily + copytruncate），
    07:00 時 collect.log 只有午夜後的 7 小時，前一天在 collect.log.1（或 .1.gz）。
    所以輪替檔存在就一起讀，再用 window_h 的 cutoff 濾掉更早的行；沒有輪替檔就只讀本檔。
    window_h 大於 24（例：office_queues 週末空窗 96h）時繼續往回讀 .2、.3…，直到涵蓋視窗（上限 14 個檔）。
    """
    p = Path(log_path)
    if not p.exists():
        return {"error": "log file not found"}

    now_ts = now or datetime.now(TAIPEI_TZ)
    cutoff = now_ts - timedelta(hours=window_h)
    warn_cutoff = now_ts - timedelta(hours=24)
    warn_re = re.compile(warn_pattern) if warn_pattern else None
    warns = 0
    last_warn = None
    runs = 0
    successes = 0
    last_success_at = None
    last_count = None
    earliest_ts = None
    success_re = re.compile(success_pattern)
    run_re = re.compile(run_pattern or LEGACY_RUN_PATTERN)

    try:
        lines = _read_rotated_first(log_path, cutoff)
        lines.extend(_read_lines(p))
        for line in lines:
            m = LOG_TS_RE.match(line)
            if not m:
                continue
            try:
                ts = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=TAIPEI_TZ)
            except ValueError:
                continue
            if ts < cutoff:
                continue
            if earliest_ts is None:
                earliest_ts = ts
            if run_re.search(line):
                runs += 1
            if warn_re and ts >= warn_cutoff and warn_re.search(line):
                warns += 1
                last_warn = redact_secrets(line.strip())[:200]
            sm = success_re.search(line)
            if sm:
                successes += 1
                last_success_at = ts
                count = next((g for g in sm.groups() if g is not None), None)
                last_count = int(count) if count is not None and count.isdigit() else None
    except Exception as exc:
        return {"error": f"log parse failed: {redact_secrets(exc)}"}

    return {
        "runs_24h": runs,
        "success_24h": successes,
        "last_success_at": last_success_at.isoformat() if last_success_at else None,
        "last_count": last_count,
        # 24h 窗內解析到的最早一行：遠晚於 cutoff 代表 log 被截斷／輪替，runs 會偏低
        "earliest_log_at": earliest_ts.isoformat() if earliest_ts else None,
        **({"window_h": window_h} if window_h != 24 else {}),
        **({"warn_24h": warns, "last_warn": last_warn} if warn_re else {}),
    }


# ────────────────────────────────────────────────────────────────────
# 資料目錄大小
# ────────────────────────────────────────────────────────────────────
def dir_size_mb(path: str) -> int | None:
    try:
        res = subprocess.run(["du", "-sm", path], capture_output=True, text=True, timeout=30)
        return int(res.stdout.split()[0])
    except Exception:
        return None


# ────────────────────────────────────────────────────────────────────
# Outbound 健檢
# ────────────────────────────────────────────────────────────────────
def check_outbound(host: str, path: str = "/", timeout: int = 10) -> dict:
    out: dict = {"host": host}
    try:
        t = _time.time()
        s = socket.create_connection((host, 443), timeout=timeout)
        out["tcp_ms"] = int((_time.time() - t) * 1000)
        s.close()
    except Exception as exc:
        out["tcp_ms"] = None
        out["error"] = f"tcp: {redact_secrets(exc)}"
        return out
    try:
        req = urllib.request.Request(f"https://{host}{path}", method="HEAD",
                                     headers={"User-Agent": "Mozilla/5.0"})
        r = urllib.request.urlopen(req, timeout=timeout)
        out["http_status"] = r.status
    except urllib.error.HTTPError as e:
        out["http_status"] = e.code  # 4xx/5xx 也算有回應
    except Exception as exc:
        out["http_status"] = None
        out["error"] = f"http: {redact_secrets(exc)}"
    return out


# ────────────────────────────────────────────────────────────────────
# Egress IP
# ────────────────────────────────────────────────────────────────────
def egress_ip() -> str | None:
    try:
        return urllib.request.urlopen("https://api.ipify.org", timeout=10).read().decode().strip()
    except Exception:
        return None


# ────────────────────────────────────────────────────────────────────
# 組裝 + 上傳
# ────────────────────────────────────────────────────────────────────
def build_snapshot() -> dict:
    targets = load_targets()
    collectors_report: dict[str, dict] = {}
    outbound_report: dict[str, dict] = {}
    for t in targets:
        c = analyze_log(t["log_path"], t["success_pattern"], t.get("run_pattern"),
                        window_h=t.get("window_h", 24), warn_pattern=t.get("warn_pattern"))
        c["snapshot_dir_mb"] = dir_size_mb(t["data_dir"])
        c["expected_interval_min"] = t.get("expected_interval_min")
        collectors_report[t["name"]] = c
        for ob in t.get("outbound", []):
            label = ob.get("label", ob["host"])
            outbound_report[label] = check_outbound(ob["host"], ob.get("path", "/"))

    system = system_metrics()
    checks, alerts = run_checks(system)
    checks["status_files"], st_alerts, warnings = status_file_checks(targets)
    alerts.extend(st_alerts)
    checks["memory"], mem_alerts, mem_warnings = memory_checks(system)
    alerts.extend(mem_alerts)
    warnings.extend(mem_warnings)
    alerts.extend(freshness_alerts(targets, collectors_report))
    warnings.extend(warn_line_warnings(collectors_report))
    return {
        "host": os.environ.get("VM_HOSTNAME") or socket.gethostname(),
        "generated_at": datetime.now(TAIPEI_TZ).isoformat(),
        "egress_ip": egress_ip(),
        "system": system,
        "collectors": collectors_report,
        "outbound_health": outbound_report,
        "checks": checks,
        "alerts": alerts,
        # 黃燈（2026-11-16 加，fire119 起）：日報標 🟡，不讓 host 變紅
        "warnings": warnings,
    }


def upload_snapshot(snapshot: dict) -> str:
    if not BUCKET:
        raise RuntimeError("S3_BUCKET 未設定")
    today = datetime.now(TAIPEI_TZ).strftime("%Y-%m-%d")
    host = snapshot["host"]
    key = f"{S3_PREFIX}/{host}/{today}.json"
    s3 = boto3.client("s3", region_name=REGION,
                      aws_access_key_id=os.environ.get("S3_ACCESS_KEY"),
                      aws_secret_access_key=os.environ.get("S3_SECRET_KEY"))
    s3.put_object(Bucket=BUCKET, Key=key,
                  Body=json.dumps(snapshot, ensure_ascii=False, indent=2).encode("utf-8"),
                  ContentType="application/json")
    return f"s3://{BUCKET}/{key}"


def main() -> int:
    snapshot = build_snapshot()
    print(json.dumps(snapshot, ensure_ascii=False, indent=2))
    for alert in snapshot["alerts"]:
        print(f"⚠️ ALERT: {alert}")
    for warning in snapshot.get("warnings") or []:
        print(f"🟡 WARNING: {warning}")
    if not snapshot["alerts"]:
        print("✓ checks: 磁碟、歸檔滯留與記憶體皆正常")
    try:
        s3_path = upload_snapshot(snapshot)
        print(f"\n✓ uploaded → {s3_path}")
        return 0
    except Exception as exc:
        print(f"\n✗ upload failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
