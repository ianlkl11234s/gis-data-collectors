# AWS 資源清冊

**Last updated**: 2026-08-31
**範圍**：data-collectors 專案使用到的所有 AWS 資源
**用途**：避免忘記 AWS 上有哪些資料、各自的儲存等級、是否仍在使用

> ⚠️ **動到 AWS 後請更新此文件**（轉 storage class、刪除 prefix、新增 bucket、改 lifecycle policy 等）

---

## 1. AWS 服務概覽

| 服務 | 用途 | 配置位置 |
|---|---|---|
| **S3** | Collector 歷史資料歸檔（tar.gz）+ 早期 raw JSON | `.env` 的 `S3_BUCKET` / `S3_ACCESS_KEY` |
| **Redshift** | 資料倉儲（dbt pipeline，與 data-collectors 解耦） | `.env` 的 `REDSHIFT_*` |
| **IAM** | S3 access key 對應的 IAM user | （AWS Console 管理） |

> Redshift 由 dbt pipeline 使用，與 data-collectors 的即時收集主路徑無關（主路徑寫 Supabase）。

---

## 2. S3 Bucket 配置

| 項目 | 值 |
|---|---|
| Bucket | `migu-gis-data-collector` |
| Region | `ap-southeast-2` (Sydney) |
| 總容量 | **91.32 GB** / 80,657 objects（2026-05-11 snapshot） |

### Lifecycle Policy（套用整個 bucket，Prefix=""）

```
Rule ID: tiered-cold-storage
  30 天後  → STANDARD_IA
  90 天後  → GLACIER_IR (Glacier Instant Retrieval)
  Multipart upload >7 天未完成 → 中止
```

`flight_fr24/` **不適用此規則**（已手動全部轉 DEEP_ARCHIVE，見下方）。

```
Rule ID: supabase-snapshots-realtime-tiering（Prefix=supabase-snapshots/realtime/）
  30 天 → STANDARD_IA、90 天 → GLACIER_IR、180 天 → DEEP_ARCHIVE

Rule ID: archive-deep-270d:{collector}（每個 collector 一條，Prefix={collector}/archives/）
  270 天後 → DEEP_ARCHIVE（2026-10-09 新增 86 條；ADR-0021，使用者指定 270 天）
```

- 2026-10-09 起：所有 ArchiveTask 歸檔 `{collector}/archives/` 走 IA 30 → GIR 90 → **DEEP_ARCHIVE 270**。`deploy-assets/` 等非歸檔前綴不受影響（仍是 IA 30 → GIR 90）。
- **新增 collector 時要補一條 `archive-deep-270d:{name}` 規則**，否則它的歸檔停在 GLACIER_IR。補法：讀出現有設定、append 一條 `{"ID":"archive-deep-270d:{name}","Filter":{"Prefix":"{name}/archives/"},"Status":"Enabled","Transitions":[{"Days":270,"StorageClass":"DEEP_ARCHIVE"}]}`，再整份 `put-bucket-lifecycle-configuration`（這個 API 是整份覆寫，不可只送新規則）。
- 2026-10-12：規則共 94 條（新增 jma_raster、jma_seasonal、jma_lightning、jma_forecast、env_jp_wbgt 的 archives/，晚間再新增 `archive-deep-270d:jma_ocean_env`，對應 collector `jma_ocean_env`，說明見 `docs/JMA_OCEAN_ENV.md`）。改規則前的設定備份：10-09 的原始備份放在 session 暫存區，已遺失；10-12 的備份同樣只在暫存區。以本節文字為規則全貌的權威紀錄。
- 2026-10-17：規則共 96 條（新增 `archive-deep-270d:global_climate_cwa_typhoon`、`archive-deep-270d:global_climate_ncdr_typhoon_routes`，對應 G02 颱風兩個新 collector，gis-platform mig 476）。改規則前的完整設定備份（94 條原樣 JSON）放在 repo：[`docs/aws-lifecycle-backups/2026-10-17-before-g02-typhoon.md`](aws-lifecycle-backups/2026-10-17-before-g02-typhoon.md)；put 後重讀比對，既有 94 條 0 變動。此後改規則前的備份一律放進 `docs/aws-lifecycle-backups/`，不要只放暫存區。
- 2026-11-20：規則共 101 條（新增 `archive-deep-270d:openaq`、`archive-deep-270d:metoffice_warnings`、`archive-deep-270d:metoffice_obs`，對應 gis-platform mig 561／562 的三支新 collector）。改前 98 條（10-17 之後另有 2 條由其他工作新增，未記於本節）。改前完整設定備份：[`docs/aws-lifecycle-backups/2026-11-20-before-openaq-metoffice.json`](aws-lifecycle-backups/2026-11-20-before-openaq-metoffice.json)；put 後重讀比對，既有 98 條 0 變動。工具：`pulse-secret-run s3-lifecycle-add`（只追加、自動備份與比對）。
- 2026-11-30：規則共 105 條（新增 `archive-deep-270d:taichung_microsensors`，對應臺中市微型感測 collector，data-collectors #239、gis-platform mig 573）。改前 104 條（11-20 之後另有 3 條由其他工作新增，未記於本節）。改前完整設定備份：[`docs/aws-lifecycle-backups/2026-11-30-before-taichung.json`](aws-lifecycle-backups/2026-11-30-before-taichung.json)；工具回報既有規則 0 變動。
- 2026-11-30（COL-LIFE-1，已寫入）：規則共 107 條。新增 `archive-deep-365d:fire119`、`archive-deep-365d:pbs_road_events`；`archive-deep-270d:cwa_marine_alerts`、`archive-deep-270d:cdc_dengue_cluster`、`archive-deep-270d:motcmpb_nav_notices` 的天數改為 **365 天**（規則 ID 保留舊名，前綴不變）。改前完整設定備份：[`2026-11-30-before-365d-fire119.json`](aws-lifecycle-backups/2026-11-30-before-365d-fire119.json)（105 條）、[`2026-11-30-before-365d-batch2.json`](aws-lifecycle-backups/2026-11-30-before-365d-batch2.json)（106 條）；重讀比對只有上述 5 條改變。工具：`pulse-secret-run s3-lifecycle-add --days／--retime`。
- 2026-12-02（國道 TDCS／MOTC20，freeway_tisv_vm 上線，data-collectors #258／#259）：新增三條與預設 270 天不同的規則，**這幾個前綴的歸檔要比其他 collector 更早轉 DEEP_ARCHIVE，讀取前需先 restore**。(1) `archive-deep-365d:freeway_tdcs`（`freeway_tdcs/archives/`，**365 天**）；(2) `archive-deep-365d:freeway_motc20`（`freeway_motc20/archives/`，**365 天**）；(3) M06A 旅次路徑另包前綴 `freeway_tdcs_m06a/archives/`，**30 天**轉 DEEP_ARCHIVE（站主 12-02 決定；每日約 134 MB，見 `docs/handbook/sources/gov-misc.md`）。改規則前的完整設定備份：[`2026-12-02-before-freeway-365d.json`](aws-lifecycle-backups/2026-12-02-before-freeway-365d.json)（107 條）、[`2026-12-02-before-freeway-m06a-30d.json`](aws-lifecycle-backups/2026-12-02-before-freeway-m06a-30d.json)（109 條）。備份只含「改前」狀態，M06A 30 天那條的規則 ID 以線上實際設定為準（寫入時未另留改後備份）；下次動 lifecycle 時順便核對並補上確切 ID。
- 2026-12-04：規則共 111 條（新增 `archive-deep-270d:road_excavation`，前綴 `road_excavation/archives/`，270 天轉 DEEP_ARCHIVE；對應道路挖掘施工 collector，data-collectors #260、gis-platform mig 585）。改前 110 條（11-30 之後另有 3 條由其他工作新增，未記於本節）。改前完整設定備份：[`2026-12-04-before-road-excavation.json`](aws-lifecycle-backups/2026-12-04-before-road-excavation.json)。條數與新增規則依 PR #265 紀錄補登，本次補文件時未重新讀取 AWS 驗證。
- 2026-12-18：規則共 116 條（新增 `archive-deep-270d:tpe_flights`、`tymc_trains`、`wra_catchment_rain`、`office_queues`、`yushan_trails`，前綴皆為 `{name}/archives/`，270 天轉 DEEP_ARCHIVE；對應 HiCloud VM `external/tw_live_archive_vm/`，data-collectors #297）。改前 111 條，其餘規則 0 變動。改前完整設定備份：[`docs/aws-lifecycle-backups/2026-12-18-before-tw-live-archive.json`](./aws-lifecycle-backups/2026-12-18-before-tw-live-archive.json)
- 2026-12-22：規則共 117 條（新增 `archive-deep-270d:taoyuan_water_level`，前綴 `taoyuan_water_level/archives/`，270 天轉 DEEP_ARCHIVE；其餘 116 條 0 變動，改前備份 `docs/aws-lifecycle-backups/2026-12-22-before-taoyuan-water-level.json`）。
- 2026-12-22：規則共 118 條（新增 `archive-deep-270d:colife_pm25`，前綴 `colife_pm25/archives/`，270 天轉 DEEP_ARCHIVE；其餘 117 條 0 變動，改前備份 `docs/aws-lifecycle-backups/2026-12-22-before-colife-pm25.json`）。
- 2026-12-24：規則共 119 條（新增 `archive-deep-270d:pelyr_vessels`，前綴 `pelyr_vessels/archives/`，270 天轉 DEEP_ARCHIVE；其餘 118 條 0 變動，改前備份 `docs/aws-lifecycle-backups/20261224-before-pelyr-vessels.json`）。
- 讀 270 天以前的歸檔（例如 `scripts/backfill_vessel_watch.py`）要先 restore，見下方 Deep Archive 取回指令。

---

## 3. 各 Prefix 用途與狀態

### 🟢 活躍 collector（最新 ≤ 7 天，每天 archive）

| Prefix | 對應 collector | 容量 | Objects | 備註 |
|---|---|---|---|---|
| `ship_ais/` | ship_ais (AIS 船舶) | 13.94 GB | 3,566 | 大宗 |
| `aisstream/raw/v1/` | AISStream raw WebSocket NDJSON + manifest | 待首次啟用盤點 | — | **永久冷 archive；不設定 prefix expiration；預設 GLACIER_IR；以 SHA-256 + HEAD 驗證後才清理本地 spool** |
| `road_excavation/archives/` | road_excavation（道路挖掘施工，HiCloud VM） | 待首次歸檔盤點 | — | 每日 `YYYY-MM-DD.tar.gz`（內容有變才產生，非逐日；今日 −3 天以前才歸檔）；lifecycle `archive-deep-270d:road_excavation`（見上方 2026-12-04 紀錄）；S3 為唯一歷史正本 |
| `colife_pm25/archives/` | colife_pm25（環境部 PM2.5 微型感測，pulse-host，2026-12-22 啟用） | 估計約 35 MB／日（單輪 gzip 0.25 MB × 144） | — | 每日 `YYYY-MM-DD.tar.gz`；lifecycle `archive-deep-270d:colife_pm25`；S3 為唯一歷史正本 |
| `pelyr_vessels/archives/` | pelyr_vessels（日本周邊即時船位，pulse-host，2026-12-24 啟用） | 尚未量測（第一份歸檔後補） | — | 每日 `YYYY-MM-DD.tar.gz`；lifecycle `archive-deep-270d:pelyr_vessels`；S3 為唯一歷史正本；授權不得對外提供檔案 |
| `tpe_flights/archives/`、`tymc_trains/archives/`、`wra_catchment_rain/archives/`、`office_queues/archives/`、`yushan_trails/archives/` | 即時資料只存原始檔（HiCloud VM `external/tw_live_archive_vm/`，2026-12-18 部署） | 部署後首次歸檔盤點（估計合計約 15 MB／日，其中航班約 12 MB） | — | 每日 `YYYY-MM-DD.tar.gz`（內含 `*.gz` 原始檔＋`heartbeat.jsonl`；今日以前才歸檔，本機只留 1 天）；`office_queues` 只有週一到週五。lifecycle `archive-deep-270d:{name}` 五條已建立（見上方 2026-12-18 紀錄）；S3 為唯一歷史正本 |
| `taoyuan_water_level/archives/` | taoyuan_water_level（桃園市自建水位站，pulse-host，2026-12-22 啟用） | 待首次歸檔盤點 | — | 每日 `YYYY-MM-DD.tar.gz`；lifecycle `archive-deep-270d:taoyuan_water_level`；DB 只留 30 天，S3 為永久正本 |
| `activity-sports/public_gatherings/` | 集會與活動（activity-sports，HiCloud VM，2026-12-22 啟用） | 待首次盤點 | — | `activities_YYYYMMDD.json.gz`，每天 05:34、16:34 各寫一次、同日覆寫；每份約 0.5 MB；未設 lifecycle；S3 是唯一歷史 |
| `monitor_signals/archives/` | monitor_signals（監看模式公開訊號，pulse-host，2026-12-22 啟用） | 待首次歸檔盤點 | — | 每日 `YYYY-MM-DD.tar.gz`；未設 lifecycle；S3 是唯一歷史 |
| `tfda_drug_shortage/archives/` | 食藥署缺藥公告（tw-live-snapshots，HiCloud VM，2026-12-22 啟用） | 待首次歸檔盤點 | — | 每日打包，本機留 7 天才上傳；未設 lifecycle；S3 是唯一歷史 |
| `ski-snow/jp/v1/` | jp_ski_snow（日本雪場現在雪況，`JP_SKI_SNOW` 預設 off，尚未啟用） | 啟用後盤點 | — | `latest.json`（每日覆寫）與 `daily/YYYYMMDD.json`（immutable，已存在不覆寫），皆 STANDARD；同 key 在 R2 另有發布副本，S3 為正本。**目前無 lifecycle 規則**，檔案極小（約數百 KB／日）；啟用前如需歸檔天數要另補規則（AWS 變更須使用者拍板）。合約見 `docs/JMA_RASTER_CONTRACT.md` |
| （尚未建立） | GFW `public-global-presence` raw response | — | — | **Legacy raw archive 仍受 license gate 限制且保持 disabled；有 backend token 不等於允許永久保存 raw response** |
| `deploy-assets/global-maritime/gfw-hourly/` | GFW unified derived releases（AIS grid/tracks + SAR unmatched） | v2 first release `2026-08-20`; v3 remains shadow-only | 待下次完整 inventory | **successful derived releases are retained; no raw GFW response is stored.** Reader root only indexes current + previous release for rollback and is 60s/SWR300; immutable release objects are retained even after leaving that bounded index. Zeabur daily 08:30 Asia/Taipei; Cloudflare root-edge cache remains unverified. |
| `deploy-assets/global-maritime/gfw-hourly/v3-shadow/` | GFW v3 full-fidelity PMTiles/detail shadow candidate | `2026-08-21` root schema 3 / `full_fidelity` audit 完成 | 約 995 MB / 3,313 files（candidate measurement） | root bytes/hash 一致；full 3,311/3,311 HEAD audit 完成，missing/head_errors/bytes/sha mismatches 均 0、`timed_out=false`。migration 377 applied；Supabase `e00` succeeded/is_current、schema 3 shadow、asset/counter 一致。**code 未 deploy，canonical v2 unchanged** |
| `youbike/` | youbike (3 城) | 12.60 GB | 7,235 | 大宗 |
| `bus/` | bus (六都公車) | 6.23 GB | 72 | 全 archives |
| `satellite/` | satellite | 2.72 GB | 44 | 全 archives |
| `tra_train/` | tra_train | 2.37 GB | 43,736 | 物件多但小 |
| `bus_intercity/` | bus_intercity | 1.30 GB | 27 | 全 archives |
| `weather/` | weather (CWA) | 1.21 GB | 1,884 | |
| `cwa_satellite/` | cwa_satellite (PNG) | 0.92 GB | 34 | |
| `tra_static/` | tra_static | 0.80 GB | 160 | |
| `iot_wra/` | iot_wra | 0.53 GB | 17 | |
| `freeway_vd/` | freeway_vd | 0.48 GB | 69 | |
| `temperature/` | temperature (CWA grid) | 0.15 GB | 1,635 | |
| `rain_gauge_realtime/` | rain_gauge_realtime | 0.14 GB | 22 | |
| `air_quality_microsensors/` | air_quality_microsensors (LASS) | 0.13 GB | 27 | |
| `launch/` | launch (火箭發射) | 0.10 GB | 41 | |
| `flight_fr24_zone/` | flight_fr24_zone (FR24 空域) | 0.08 GB | 69 | |
| `air_quality_imagery/` | air_quality_imagery (PNG) | 0.07 GB | 27 | |
| `rail_timetable/` | rail_timetable | 0.04 GB | 69 | |
| `flight_opensky/` | flight_opensky | 0.04 GB | 69 | |
| `ncdr_alerts/` | ncdr_alerts | 0.02 GB | 34 | |
| `cloudflare_radar/` | cloudflare_radar | 2026-08-30 首次 S3 archive smoke/readback 成功 | 待下次完整 inventory | **main 5a371bf 已部署、production 5min；2026-08-31 03:17 首輪 partial/stale 7 observations。freshness calibration、跨來源 detector 尚未完成；raw archive 僅供內部復原** |
| `ioda_internet_health/` | ioda_internet_health | 2026-08-30 首次 S3 archive smoke/readback 成功 | 待下次完整 inventory | **main 5a371bf 已部署、production 5min；2026-08-31 03:17 首輪 succeeded 159 observations。IODA raw 僅內部收集、不公開再散布；公開排除由 platform contract 強制；alerts/composite detector 未完成** |
| `ripe_atlas_internet_health/` | ripe_atlas_internet_health | 62,888 bytes create-only smoke object | 1 verified smoke；daily inventory 待更新 | **deployment 6a954164... RUNNING；migration 383 gates 全綠。production one-shot 9d6d032c... succeeded 913/56/0，keys 1001/2001 與 SHA-256 readback 通過；scheduled f97ce10e... succeeded 916/56/0，5min enabled。raw 僅供 private S3 復原，public RPC 0 rows** |
| `ripe_ris_live/raw/v1/` | ripe_ris_live | bounded smoke 2 gzip（2,033 / 112 records）＋ production automatic 1 gzip（1,292 records） | 完整 inventory 待更新 | **2026-08-31 bounded 18min smoke：1 startup partial、2 succeeded，2 gzip + manifest 全量 GET/SHA-256/readback 通過。Zeabur Settings Replicas=1、Overview 1/1，production flags true/gate=1；截至 15:05 UTC 正式排程 3 runs（partial 1 / succeeded 2），成功窗各 6 unknown observations，current 6/6 fresh、public 0；production automatic archive 1 個亦通過 full GET/SHA/manifest。無 distributed lease、internal-only** |
| `road_event_live/` | road_event_live | 0.02 GB | 2 | |
| `waste_positions/` | waste_positions (垃圾車) | 0.02 GB | 7 | |
| `groundwater_level/` | groundwater_level | 0.01 GB | 21 | |
| `river_water_level/` | river_water_level | 0.01 GB | 22 | |
| `earthquake/` | earthquake | 0.003 GB | 66 | |
| `water_reservoir/` | water_reservoir | 0.003 GB | 23 | |
| `air_quality/` | air_quality (MOENV 77 站) | 0.003 GB | 27 | |
| `road_event_planned/` | road_event_planned | 0.001 GB | 1 | |
| `water_reservoir_daily_ops/` | water_reservoir_daily_ops | <0.001 GB | 20 | |

### 🟡 已停用 collector（殭屍 prefix — 留歷史，不會再寫入）

| Prefix | 對應 collector | 容量 | Objects | 最後寫入 | 狀態 |
|---|---|---|---|---|---|
| `flight_fr24/` | flight_fr24 | **32.38 GB** | 2,541 | 2026-05-04 | **IP 被封鎖，已停**；全部 DEEP_ARCHIVE |
| `parking/` | parking | 10.43 GB | 3,781 | 2026-02-03 (97d) | 已停（registry 還在但 toggle off） |
| `vd/` | vd | 1.60 GB | 5,592 | 2026-01-14 (117d) | 已停 |
| `ship_tdx/` | ship_tdx | 0.05 GB | 8,483 | 2026-02-15 (85d) | 已停 |

### 🔵 非 collector 用途 prefix（應用端 / 部署）

| Prefix | 用途 | 容量 |
|---|---|---|
| `flight-arc/` | 應用端使用 | 2.11 GB |
| `deploy-assets/` | 部署資產（含 `climate/*_latest.{png,json}` 單幀 + `climate/frames/` 多幀時間軸 PNG＋manifest.json，由 global_climate_bake 每 6h 產出、pulse container sync）| 0.42 GB |
| `pulse-db/` | 應用端 | 0.29 GB |
| `mini-taipei/` | 應用端（mini taipei publish task） | 0.05 GB |
| `rail-data/` | 應用端 rail 相關 | 0.05 GB |
| `weather-raw/` | **ADR-0021 T3 冷層**（collector `jma_raster`，待上線）：`weather-raw/{source}/{product}/{YYYY}/{MM}/{YYYYMMDD}.tar`，每產品每日 1 個不壓縮 tar（磚級 sha256 去重＋manifest.json），上傳時直接 **DEEP_ARCHIVE**、永久；`_smoke/` 只放測試物件，驗證後即刪 | 0（2026-10-10） |
| `weather-grid/` | **ADR-0021 T2**：`weather-grid/{source}/{product}/{YYYYMMDD}/{HH}.npz`，每幀解碼網格每小時一檔，**永久**；lifecycle 待加「90 天轉 GLACIER_IR」（不可設到期刪除） | 0 |
| `weather-daily/` | **ADR-0021 T1**：`weather-daily/{source}/{product}/{YYYY}/{YYYYMMDD}.npz` 每日彙總（衍生物，可由 T2 重算），STANDARD 永久；`weather-daily/jma/_analysis/{family}/{period_id}/{YYYYMMDD}.npz` 為分析圖累積快照（2026-10-16，可由 T1 重算，物件 metadata `sig`），走全桶 lifecycle | 0 |
| `weather-obs/` | **ADR-0021 S 型冷層**（collector `jma_amedas`，第二批 2026-10-11）：`weather-obs/jma/amedas/{YYYY}/{MM}/{YYYYMMDD}.parquet`，每 JST 日一份每站×10 分 Parquet（zstd，約 2.3 MB／18.5 萬列），STANDARD 上傳、走全桶 lifecycle 轉 IA／GIR，**永久**（不可設到期刪除）；head 驗大小＋sha256，本機 receipt 防重傳 | 0（2026-10-11） |
| `global_events/archives/semantic_links/` | **collector `global_events` 語意連結正本**（gis-platform mig 580；`GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED` 預設關，開啟前尚無物件）：`global_events/archives/semantic_links/{YYYY}/{MM}/{DD}/{YYYYmmddTHHMMSSZ}_links_{run}.json`，每輪一檔（新向量 float32 base64＋新連結），**永久**、走全桶 lifecycle＋ `archive-deep-*:global_events`（365 天轉 Deep Archive；不可設到期刪除）；DB 連結 180 天後由此重灌 | 0（2026-11-30） |
| `_external_vm_health/` | **監控**：HiCloud VM + 本機 Mac 每日推 health snapshot JSON。被 `tasks/daily_report.py` 撈來顯示「VM 健康」段。**勿手動改 / 勿加 lifecycle** | < 0.01 GB |

---

## 4. 特殊狀態 — flight_fr24 Deep Archive

### 為何在 Deep Archive
- `flight_fr24` collector 因 **IP 被 FR24 封鎖**而停用（最後寫入 2026-05-04）
- 32.38 GB 歷史資料想保留以備日後解封後分析使用
- 已從 STANDARD/STANDARD_IA 手動轉 **DEEP_ARCHIVE**（2026-05-11 操作）

### 月費對照
| Tier | 月費 |
|---|---|
| 原 STANDARD_IA | ~$0.40 USD/月 |
| 現 DEEP_ARCHIVE | **~$0.032 USD/月** |

### 注意事項
- **180 天 minimum 計費**：2026-05-11 起算，11/07 之前刪除或轉走會被收剩餘天數費用
- 取出需要 5-12 小時（Bulk 模式）
- 物件本身 metadata 仍可隨時查（list、headobject 都是即時的，只有讀內容才需 restore）

### 救資料指令
```bash
# 1. 發起 restore 請求（單檔）
aws s3api restore-object \
  --bucket migu-gis-data-collector \
  --key 'flight_fr24/archives/2026-05-04.tar.gz' \
  --restore-request '{"Days":7,"GlacierJobParameters":{"Tier":"Bulk"}}'

# 2. 等 5-12 小時，檢查 restore 狀態
aws s3api head-object \
  --bucket migu-gis-data-collector \
  --key 'flight_fr24/archives/2026-05-04.tar.gz' \
  --query 'Restore'
# 出現 ongoing-request="false" 表示可下載

# 3. 下載
aws s3 cp 's3://migu-gis-data-collector/flight_fr24/archives/2026-05-04.tar.gz' .
```

**整批救（2,541 物件）成本**：Bulk $0.0025/GB × 32.38 GB ≈ **$0.08 USD**

---

## 5. 常用操作 cheatsheet

### 看整個 bucket 用量
```bash
python3 -c "
import boto3, os
from dotenv import load_dotenv; load_dotenv('.env')
s3 = boto3.client('s3', region_name=os.environ['S3_REGION'],
    aws_access_key_id=os.environ['S3_ACCESS_KEY'],
    aws_secret_access_key=os.environ['S3_SECRET_KEY'])
total_n=0; total_b=0
for p in s3.get_paginator('list_objects_v2').paginate(Bucket=os.environ['S3_BUCKET']):
    for o in p.get('Contents',[]):
        total_n+=1; total_b+=o['Size']
print(f'{total_n} objs / {total_b/1024/1024/1024:.2f} GB')
"
```

### 看某個 prefix 用量
```bash
aws s3 ls s3://migu-gis-data-collector/flight_fr24/ --recursive --summarize | tail
```

### 看 lifecycle policy
```bash
aws s3api get-bucket-lifecycle-configuration --bucket migu-gis-data-collector
```

### 把某個 prefix 全部轉到 Deep Archive
```python
# 完整腳本見 docs/AWS_INVENTORY.md §4 的 flight_fr24 移轉案例
import boto3, os
from concurrent.futures import ThreadPoolExecutor
s3 = boto3.client('s3', ...)
for obj in s3.get_paginator('list_objects_v2').paginate(Bucket='...', Prefix='xxx/'):
    for o in obj.get('Contents',[]):
        s3.copy_object(
            Bucket='...', Key=o['Key'],
            CopySource={'Bucket': '...', 'Key': o['Key']},
            StorageClass='DEEP_ARCHIVE',
            MetadataDirective='COPY')
```

### 刪除整個 prefix（不可逆，需確認！）
```bash
# 殭屍 prefix 真的不要時才執行
aws s3 rm s3://migu-gis-data-collector/parking/ --recursive
```

---

## 6. 何時要更新此文件

**動到 AWS 的任何下列操作後，請更新此文件對應段落**：

| 操作 | 要更新的段落 |
|---|---|
| 啟用 / 停用某個 collector（toggle on/off） | §3（移動到對應分類） |
| 手動轉某個 prefix 的 storage class | §3 + §4 案例補一節 |
| 改 bucket lifecycle policy | §2 |
| 新增 / 刪除 prefix | §3 |
| 刪除殭屍 prefix | §3 移除該行 |
| 更換 bucket / region | §2 |

**最低限度**：每季掃一次（執行 §5 第一條腳本），確認用量沒突然暴增。

> AISStream 特別規則：`aisstream/raw/v1/` 由常駐 worker 直接上傳每小時 gzip
> NDJSON，不經 `tasks/archive.py`，且不適用本 bucket 的「本地保留後歸檔」清理語意。
> 不得新增 S3 expiration / delete lifecycle；若要改 storage class 或 bucket policy，
> 必須先更新本檔並驗證既有 raw manifest 可讀。

---

## 7. 相關文件

- [S3_SETUP.md](S3_SETUP.md) — Bucket/IAM 初始設定
- [ARCHITECTURE.md](ARCHITECTURE.md) — 整體架構
- [`tasks/archive.py`](../tasks/archive.py) — daily archive 流程實作
- [`storage/s3.py`](../storage/s3.py) — S3Storage class
