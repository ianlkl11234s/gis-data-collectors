# 外部 Collectors（台灣 IP 必需）

> VM 位址與登入帳號不放在公開 repo：文中的 `<VM_HOST>`、`<帳號>` 請見私人筆記。

> 此文件記錄**因網路限制無法在主機（2026-11-07 起 pulse-host／Akamai Linode 東京，之前是 Zeabur）跑、必須在台灣 ISP 機房跑**的 collector 們，
> 以及未來新增此類 collector 的標準流程。

## TL;DR

部分台灣政府 API（例如航港局 AIS）對 firewall 白名單**只放台灣 ISP 的 AS**
（HiNet / SeedNet / TFN / 遠傳 / 台灣大 / 是方 / 亞太），擋掉所有國際雲商
（Linode/Zeabur、Google Cloud、AWS、Azure 等）。

解決方式：在中華電信 **HiCloud** 開最小規格 VM（NT$ 480/月），cron 跑單檔 collector，
寫入同一個 Supabase + 同一個 S3 bucket，與主 repo 的儲存規格完全對齊。

---

## 目前清單

| Collector | 來源 API | 部署位置 | 子目錄 |
|---|---|---|---|
| `ship_ais` | `mpbais.motcmpb.gov.tw` (航港局) | HiCloud VM `<VM_HOST>` | [`external/ship_ais_vm/`](../external/ship_ais_vm/) |
| `waste_positions` | 高雄/新北/台南 GPS 三家 | 同上 VM | [`external/waste_positions_vm/`](../external/waste_positions_vm/) |
| `cdc_public_health_weekly` | 疾管署 `od.cdc.gov.tw` | 同上 VM：`/opt/cdc-public-health/`，cron 每週四 11:00（`/var/log/cdc-public-health/collect.log`），2026-10-24 驗證在跑；Zeabur 版 `CDC_PUBLIC_HEALTH_WEEKLY_ENABLED=false`（Zeabur IP 連不到 od.cdc）。B235 修正：任一疾病 HTTP 非 2xx／空檔／欄位缺失即標 `error` 並以 exit 1 告警（其他疾病好資料照寫），不再記 0 筆；登革熱上游已下架（UDI-0001，`Weekly_Age_County_Gender_061.csv` 404），VM `.env` 設 `CDC_PUBLIC_HEALTH_WEEKLY_DISABLED=dengue`（2026-10-24），`live.public_health_weekly` 的 dengue 停在最後成功日。2026-11-07 程式補上 S3 歸檔（快照改存完整 data＋`archive_cdc_public_health_weekly.py` 每日 03:20 上傳到 `cdc_public_health_weekly/archives/`），**VM 尚未部署**，步驟見該目錄 README「既有 VM 升級步驟」 | [`external/cdc_public_health_weekly_vm/`](../external/cdc_public_health_weekly_vm/) |
| `isohe_port_marine` | ISOHE 商港 Wave/Current/Tide/Wind | 同上 VM（部署前需 Taiwan egress smoke） | [`external/isohe_port_marine_vm/`](../external/isohe_port_marine_vm/) |
| `food_prices`、`animal_adoption`、`animal_shelter_outcomes`、`animal_shelter_pressure`、`animal_veterinary_clinics`、`animal_licensed_pet_businesses`、`animal_protection_offices` | 農業部 `data.moa.gov.tw` | 同上 VM（2026-10-23 起）；**不重寫**，runner 直接跑主 repo 的 collector class | [`external/moa_opendata_vm/`](../external/moa_opendata_vm/) |
| `fire119`（即時 119 案件＋警廣路況） | 18 縣市 119 民眾版案件清單、新北送醫中救護車、警廣 `rtr.pbs.gov.tw` | 同上 VM（2026-11-16 部署，migration 555）。單一 runner 每分鐘 cron、內部 1／2／5 分分頻；flock＋timeout＋nice／ionice＋MemoryMax＋記憶體門檻＋自動降頻。**主 repo 沒有對應 collector**（cross_layer_map 登記為 hicloud_vm、列在 NON_COLLECTOR_TASKS） | [`external/fire119_vm/`](../external/fire119_vm/README.md) |
| `road_excavation`（道路挖掘施工） | 公路局 `dgs.thb.gov.tw` KML、北市 Azure blob、新北／臺中／屏東／高雄開放資料 | 同上 VM（待部署，migration 585）。單一 runner 每 30 分鐘 cron、25 個抓取單位各有間隔；flock＋timeout＋nice／ionice＋MemoryMax＋記憶體門檻＋自動降頻＋略過時段。**主 repo 沒有對應 collector**（cross_layer_map 登記為 hicloud_vm、列在 NON_COLLECTOR_TASKS），解析在 `utils/road_excavation.py`。寫 `live.road_excavation_spans`（期間表，只寫有變化的版本） | [`external/road_excavation_vm/`](../external/road_excavation_vm/) |
| `correctional_daily_snapshot` | 法務部矯正署 `prisonmuseum.moj.gov.tw` | 同上 VM（2026-11-07 起，借用 moa_opendata runner）；Linode 主機連線被拒。**2026-11-07 暫停**：上游自 2026-05-15 未更新，runner 內已註解 | [`external/moa_opendata_vm/`](../external/moa_opendata_vm/) |
| `power_taipower`、`nuclear_radiation`、`lightning_events` | 台電 `service.taipower.com.tw` | 同上 VM（2026-11-30 部署 86177e6：`/opt/taipower/`）；**不重寫**，runner 直接跑主 repo 的 collector class（照 moa_opendata_vm）。2026-11-27 起對 pulse-host 讀取逾時、台灣 IP 正常；pulse-host 端 3 個 `*_ENABLED` 設 false | [`external/taipower_vm/`](../external/taipower_vm/README.md) |
| `er_hospital_realtime`（急診壅塞） | 健保署 `info.nhi.gov.tw` | 同上 VM（2026-12-11 開 PR，**尚未部署**）：`/opt/er-hospital/`；做法同 taipower_vm（直接跑主 repo collector class）。對 pulse-host 連線被重置、台灣 IP 正常；pulse-host 端 `ER_HOSPITAL_REALTIME_ENABLED` 設 false。cron `:02／:17／:32／:47`、歸檔 03:35 | [`external/er_hospital_vm/`](../external/er_hospital_vm/README.md) |
| `taichung_microsensors`（臺中微型感測，`live.micro_sensor_readings` source='taichung'） | 臺中市政府 `newdatacenter.taichung.gov.tw` | 同上 VM（2026-12-11 開 PR，**尚未部署**）：`/opt/taichung-microsensors/`；做法同上。對 pulse-host 連線逾時、台灣 IP 正常；pulse-host 端 `TAICHUNG_MICROSENSORS_ENABLED` 設 false。cron `:05／:15／…／:55`、歸檔 03:39 | [`external/taichung_microsensors_vm/`](../external/taichung_microsensors_vm/README.md) |
| `river_water_level`、`groundwater_level`、`water_reservoir`、`water_reservoir_daily_ops`、`wra_drought_alert` | 水利署 `opendata.wra.gov.tw`、`www.wra.gov.tw` | 同上 VM（2026-11-30 開 PR，**尚未部署**）；做法同 taipower_vm。2026-11-27 起 F5 對 pulse-host 回「Request Rejected」、台灣 IP 正常；`iot.wra.gov.tw` 系列沒被擋、留在 pulse-host | [`external/wra_vm/`](../external/wra_vm/README.md) |
| `freeway_tdcs`（TDCS 六表）、`freeway_tdcs_m06a`、`freeway_motc20`（CMS／VD 抽樣）、車速回放資料包 | 高公局 `tisvcloud.freeway.gov.tw`（官方 TDCS 只留 35 天） | 同上 VM（2026-12-02 部署，`/opt/freeway-tisv`；R2 發布待種子後開）；新寫的單檔 runner（非主 repo collector class）：原始檔歸檔 S3、車速資料包寫 R2 `freeway-gantry/v1/`，不寫 Supabase。含 motc20 回補指令 | [`external/freeway_tisv_vm/`](../external/freeway_tisv_vm/README.md) |
| `activity_sports`（運動賽事每日收集＋地點字典待查週報；非 collector、不寫 DB） | 跑者廣場、運動筆記、irunner、ctyeh、觀光署活動檔、i運動 API、Nominatim | 同上 VM（2026-12-17 部署，`/opt/activity-sports`）：程式來自 taipei-gis-analytics 指定 SHA（`pipelines/activity`、`src/activity_sourcing`），本 repo 只放打包／包裝／排程。每日 06:30、週一 09:00；輸出留在 VM 本地，不寫 Supabase／S3／R2 | [`external/activity_sports_vm/`](../external/activity_sports_vm/README.md) |
| `tpe_flights`、`tymc_trains`、`wra_catchment_rain`、`office_queues`、`yushan_trails`、`wra_river_alert_levels`（即時資料只存原始檔，不寫 DB；`tpe_flights` 與 `wra_river_alert_levels` 另放最新檔到 R2 給網站 Monitor） | 桃機 `odp.taoyuan-airport.com`、桃捷 `opendata.tycg.gov.tw`、水利署 `opendata.wra.gov.tw`（178988／178989／178990）、新北戶政索引 `data.ntpc.gov.tw`＋外交部領事局 RSS、內政部 `opdadm.moi.gov.tw` | 同上 VM（2026-12-18 部署）：`/opt/tw-live-archive/`。**單一小 runner、只用標準函式庫**，每個來源各自 cron、各自一把 flock、timeout＋nice／ionice＋MemoryMax；原始位元組 gzip 落檔、內容 sha256 沒變不重存但記 heartbeat，歸檔 03:43。水利署 F5 擋 pulse-host（必須 VM）；其餘四組放 VM 是為了與單一 runner 一起管理，若要移到 pulse-host 只需換 cron 位置。**主 repo 沒有對應 collector**（cross_layer_map 登記為 hicloud_vm、`enabled: false`，隔天首次歸檔驗收後改 true、列在 NON_COLLECTOR_TASKS） | [`external/tw_live_archive_vm/`](../external/tw_live_archive_vm/) |

主 repo 對應 collector 的 `*_ENABLED` 環境變數**必須在 pulse-host 的 `/opt/pulse-host/env/collector.env` 設為 `false`**（避免雙跑、避免無意義的 timeout 錯誤刷 log）。新增 VM 收集器照 [`external/_vm_template/`](../external/_vm_template/README.md)。

---

## 怎麼判斷一個 collector 是否需要走外部？

### 症狀
- Collector 在 Zeabur 連續 timeout、但本機（HiNet）測 curl 正常 → **大概率 IP 封鎖**

### 確認步驟
1. **本機**測 `curl -I <API URL>`，看 HTTP status
2. **Zeabur 容器內**測連線：
   ```bash
   zeabur service exec --id <SVC_ID> -- python3 -c \
     "import socket,urllib.request; \
      print(socket.gethostbyname('<HOST>')); \
      print(urllib.request.urlopen('https://api.ipify.org',timeout=10).read())"
   ```
3. 若 DNS 通但 TCP 443 timeout → **IP 被擋**
4. 若 Zeabur 出口 IP 是 Linode/Akamai 段、本機是 HiNet → **AS 被擋**（最常見）

### 推測規則
| 政府網域 | 風險 |
|---|---|
| `*.motcmpb.gov.tw`（航港局）| 高 |
| `*.afa.gov.tw`（空中航管） | 推測高 |
| `od.cdc.gov.tw`（疾管署 CSV 下載）| **高**（2026-06-16 實證 Zeabur timeout，雖然 `data.cdc.gov.tw` CKAN API 仍開放）|
| `data.moa.gov.tw`（農業部開放資料）| **高**（2026-10-23 實證 Zeabur JP IP ConnectTimeout，`www.moa.gov.tw` 仍可連）|
| `service.taipower.com.tw`（台電開放資料）| **高**（2026-11-27 實證 pulse-host Read timed out，台灣 IP 200）|
| `opendata.wra.gov.tw`、`www.wra.gov.tw`（水利署）| **高**（2026-11-27 實證 pulse-host 收到 F5「Request Rejected」；`iot.wra.gov.tw` 仍可連）|
| `info.nhi.gov.tw`（健保署）| **高**（2026-12-11 實證 pulse-host Connection reset，台灣 IP 200）|
| `newdatacenter.taichung.gov.tw`（臺中市資料平台）| **高**（2026-12-11 實證 pulse-host 逾時，台灣 IP 200）|
| `*.cwa.gov.tw`（氣象） | 中（部分 API 仍開放） |
| `data.gov.tw` | 低（國際 IP 多半 OK） |
| `tdx.transportdata.tw` | 低（明確開放 API 給開發者） |

**對策**：新增 collector 第一次部署到 pulse-host 後，先觀察 24 小時錯誤率，若是這類 timeout pattern 就切外部。

---

## 新增「外部 collector」的 SOP

### Step 1：在主 repo 照常實作
依照 `.claude/CLAUDE.md` 的 12 步流程把 collector 寫好（registry、config、table_map、transform、data-inventory…）。
**不要為了「反正會放外部」而簡化 — 主 repo 仍要有完整實作**，理由：
- transform 邏輯 + table schema 是 **唯一真相來源**，VM 的單檔版照抄它
- 如果哪天封鎖解除，主 repo 改回 `_ENABLED=true` 就能直接跑

### Step 2：Zeabur 設 `_ENABLED=false`
部署到 Zeabur 但**預設關閉**。
在 collector 的 docstring 標註 `⚠️ Taiwan IP required, runs on external VM`。

### Step 3：在 `external/<name>_vm/` 寫單檔版
參考 [`external/ship_ais_vm/`](../external/ship_ais_vm/) 的結構：

```
external/<name>_vm/
├── README.md                # 該 collector 在 VM 的部署文件
├── <name>_collect.py        # 主 collector（單檔，fetch + transform + DB write）
├── archive_<name>.py        # 每日 S3 歸檔（如需要）
├── setup_vm.sh              # 一鍵裝環境
├── setup_cron.sh            # 安裝 cron
├── test_<host>.py           # 驗證 VM 能連得到目標 API
├── test_s3.py               # 驗證 S3 key
└── .env.example             # env 範本
```

另外 **`external/vm_common/vm_buffer.py` 是所有 VM collector 共用的必帶檔**（本地 buffer +
連線 retry，DB 掛掉時該輪資料存本地、下輪自動補寫）。collector 內用
`from vm_buffer import ...` import，部署時跟主檔放同一個 app dir 即可。

選用：**`external/vm_common/run_receipt.py`**（2026-11-18，gis-platform mig 558）提供 `report_run(conn, name, success, records, error, run)`，回報執行收據（實際新增列數、上游資料時間、來源日期、解析結果；沒填記未知），新函式不存在時自動退回舊 `report_collector_heartbeat`。VM 腳本目前仍呼叫舊心跳（558 起它是相容包裝，新增列數記未知），改用 `report_run` 時要一起 scp 這個檔。

### Step 4：部署到 VM
- 共用同一台 HiCloud VM（資源充足前都堆同台、降低成本）
- App dir 分開：`/opt/<name>/`
- **記得一起 scp `external/vm_common/vm_buffer.py` 到 app dir**（與 collector 主檔同目錄）
- Cron 加新規則（用 `# ─── <name> cron BEGIN/END ───` 標記方便將來移除）
- log 分流：`/var/log/<name>/*.log`

### Step 5：更新文件
- 把該 collector 加進本檔的「目前清單」表格
- 更新 `gis-platform/docs/data-inventory.md`（標註 deployment = External VM）
- 在 `.claude/CLAUDE.md` 也提一下（已內建在外部 collector 章節）

---

## VM 維運常識

### 共用一台 VM 的容量規劃
HiCloud b.1c1g（1vCPU/1GB/30GB）能撐到大約：
- 5–10 個 collector（依資料量、interval）
- 磁碟主要花在 7 天 snapshot retention（每 collector ~50–500 MB/天）
- 滿了再升級 `b.2c4g` 或加掛 storage

### log 輪替
TODO：尚未設 logrotate。`/var/log/ship-ais/collect.log` 一年約 50MB，先不急，超過 100MB 再加：
```
/etc/logrotate.d/ship-ais
```

### 本地 buffer（DB outage 防丟資料，2026-07-02 加）
所有 VM collector 都掛 `vm_buffer.py`：DB 寫入失敗 → 該輪資料存
`<DATA_DIR>/buffer/*.json` → 下輪 cron 開頭自動補寫（成功才刪檔）。
保留 3 天（cdc 週跑型 30 天）、單目錄上限 200 檔，超過丟最舊。
補寫時資料庫明確回報資料不合法（SQLSTATE 23514 CHECK〔排除分區錯誤〕、23502、22P02、22007、22003、42804）
的檔移到 `buffer/quarantine/`、不再重試，後面的檔照補；隔離檔保留 30 天後刪（2026-11-13 COL-GE-2，同主 repo #202）。
**這項改動要部署才生效**：把新版 `external/vm_common/vm_buffer.py` 覆蓋到用它的四個 app dir
（ship_ais、waste_positions、cdc_public_health_weekly、isohe_port_marine），collector 主檔不用動。

驗證指令（VM 上）：
```bash
ls -lt /var/lib/ship-ais/data/buffer/          # 有積壓檔 = DB 曾寫入失敗
grep -E "buffer (補寫|存)" /var/log/ship-ais/collect.log | tail   # 補寫紀錄
```
buffer 目錄持續累積不消化 = DB 一直連不上，去看 Supabase 狀態。

### 監控
TODO：目前依賴主 repo 的 `notify_error`。VM 沒有 notify hook，得想辦法把錯誤 push 出來（簡單做法：cron 失敗自動 mail，或寫個 healthcheck endpoint）。

### 帳號 / 帳單
- HiCloud 帳號：repo owner 的個人帳號（登入資訊見私人筆記）
- 月結，刷信用卡
- Console: https://hicloud.hinet.net/

### 災害復原
完整流程在每個 `external/<name>_vm/README.md` 都有「Deploy 流程」一節，照走 10 分鐘可在新 VM 復原。
重點：scp 6 個檔（+ 共用的 `vm_common/vm_buffer.py`）→ 跑 setup_vm.sh → 填 .env → 跑 setup_cron.sh。**不需要 git clone、不需要 GitHub 認證**。

---

## 為什麼不用其他方案？

| 方案 | 否決理由 |
|---|---|
| AWS / GCP / Azure 任一 region | 即使在台灣機房，出口 IP 仍是雲商自己的 AS，被白名單擋 |
| Cloudflare Workers | Workers egress 走 Cloudflare anycast IP，不是台灣 ISP |
| 家裡電腦 + Cloudflare Tunnel | 0 成本但 SLA 不可控（停電/搬家/換 ISP 就掛） |
| 跟主 repo 共用 Zeabur 容器 + 加 proxy | 還是要找台灣 proxy，問題回到原點 |
| 跟航港局申請白名單 | 可以平行嘗試，但通常流程慢、不保證過 |

驗證過程記錄於本檔 commit 2026-06-06。
