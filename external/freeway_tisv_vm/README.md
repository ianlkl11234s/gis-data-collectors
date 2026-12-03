# external/freeway_tisv_vm — 高公局「交通資料庫」每日收集（HiCloud VM）

> 2026-12-02 開 PR，**尚未部署**。來源 `tisvcloud.freeway.gov.tw`（官方只留 TDCS 35 天；來源規格見 analytics `docs/api-platforms/freeway_tisv/`）。
> 計畫書：GIS `.gis-agent-system/projects/2026-12-02-freeway-layers/PLAN.md` 第 7～9 段。邏輯由 analytics `pipelines/transportation/freeway_gantry_replay/` 搬來（保留：初步／更新版判斷、35 天補抓、節流、連續 3 次失敗停手）。
> VM 慣例見 `external/_vm_template/README.md`；S3 是正本、VM 只是暫存。

## 做什麼

| 工作 | 指令 | cron | 產出 |
|---|---|---|---|
| TDCS 六表 M03A～M08A | `freeway_tisv_run.py tdcs` | 每日 06:11 | 本機 → 定稿後歸檔 S3 |
| 車速回放資料包（M05A＋M03A） | 同上（tdcs 結尾自動接 replay） | 同上 | R2 `freeway-gantry/v1/` |
| motc20 CMS 看板文字＋VD 逐車道抽樣 | `freeway_tisv_run.py motc20` | 每日 01:17（抓前一天） | 本機 → 歸檔 S3 |
| 國道看板文字回放包（CMS） | `freeway_tisv_run.py cms [--day YYYY-MM-DD] [--init] [--dry-run]`；motc20 每日抓完後自動接著跑 | 不另開 cron（跟著 01:17 的 motc20） | R2 `freeway-cms/v1/` |
| 歸檔 | `freeway_tisv_run.py archive` | 每日 03:41 | S3 |
| motc20 回補 | `freeway_tisv_run.py motc20 --backfill-start 2026-06-02 --backfill-end 2026-12-01` | 手動、背景跑 | S3（每抓完一天立刻歸檔） |

```
tdcs：每天看最近 35 天（舊→新）→ 只抓「還沒有」或「剛被更新版取代」的檔 → 本機 DATA/freeway_tdcs/YYYY/MM/DD/<表>/{realtime,revised}/…csv.gz
      → 建 M05A＋M03A 日包 → 合併 R2 index → 發布 R2
archive：資料日 +5 天起、六表每一格都是更新版（定稿）→ 打包 → S3 不覆寫 → head_object 大小一致 → 刪本機
```

### S3（bucket 同其他 collector）
- `freeway_tdcs/archives/YYYY-MM-DD.tar.gz`：M03A、M04A、M05A、M07A、M08A 五表一天一包，成員為更新版 `.csv.gz`＋各表 manifest.json。
- `freeway_tdcs_m06a/archives/YYYY-MM-DD.tar`：M06A 另包（站主 12-02 決定）。外層不再壓縮；成員預設壓成 `.csv.xz`（`M06A_MEMBER_COMPRESSION=xz`）。
  實測（M06A 2026-11-20 08 時一檔，原 52.0 MB）：gzip 10.34 MB、xz 5.10 MB（省 51%）；對 gz 成員外層再 xz 只省 0.03%，所以改的是成員壓縮、外層維持 `.tar`。單檔樣本（尖峰時段），整天比例以首次實跑為準。想回 gz 設 `M06A_MEMBER_COMPRESSION=gz`。
- `freeway_motc20/archives/YYYY-MM-DD.tar.gz`：當天 CMS／VD 抽樣檔＋靜態檔，原樣 `.xml.gz`（不重壓、不解析）。
- 不寫 Supabase；M06A 不寫 R2。

### 版別與「定稿」
- M03A～M05A：`Last-Modified − 檔名時間 > 12 小時` = 更新版（D+3 04:30–04:45 整天覆寫）。
- **M06A～M08A 改用 `Last-Modified >= D+3 00:00`**：這三表 D+1 06:22 才一次產出初版（和檔名差 20 多小時，12 小時規則會把初版誤判成更新版），更新版 D+4 04:20–05:00 覆寫（2026-12-02 實測 M07A 目錄頁）。
- 定稿（`tdcs.product_final`）：資料日 +5 天已過；目錄頁是在「D+3／D+4 覆寫後 +5 小時」之後看的；每格要嘛有更新版，要嘛「該小時夾 mtime 已 >= 覆寫日而這格 404」；小時夾不存在視為官方沒有；完全沒有更新版 → 不算。M06A 關閉時只看其餘五表。
- **不完整的日子不會自動歸檔**（S3 不能覆寫）：留在本機，health_report 滯留告警會響，由人決定。已定稿／已歸檔的日子不再打目錄頁。

### 節流
- 所有請求單線程、任兩次 ≥ 3 秒、同網址 ≥ 40 秒、固定 User-Agent；**跨程序**：整個請求（含下載）包在 `state/throttle.lock` 的 flock 裡，上次結束時間在 `state/throttle.last`，tdcs 與回補同時跑也只會有一個請求在飛。
- 04:20–05:00 的保護在請求迴圈裡（睡到 05:00），不只啟動時檢查。
- 連續 3 次失敗（逾時／403／5xx）停手，log 印 `FAILED`；下次 cron 接續。404 不算失敗。
- 每日請求數：tdcs 約 2,450（四個 5 分表各約 576＝即時版一輪＋更新版一輪、M06A／M07A 各約 48、目錄頁約 30、門架表 1）、motc20 約 290（CMS／VD 各 144 檔＋2 靜態＋2 目錄頁，10 分抽樣）；合計約 2,750／天，純節流 2.3 小時，加下載約 3 小時。
- **首次部署不是穩態**：VM 沒歷史，35 天六表約 4 萬次請求、純節流 1.4 天；`TDCS_LOOKBACK_DAYS` 可先設小分段補，cron timeout 到了會中斷，下次接續（寫檔 tmp＋rename，可續跑）。motc20 回補 183 天約 5.3 萬次請求、連跑約 2.3 天，會和每日工作交錯（各慢一半）。

### motc20 抽樣
- 先抓目錄頁解析實際有的檔，再取每個「間隔分鐘」桶裡第一個存在的 `CMSLive_HHMM`／`VDLive_HHMM`；靜態檔是同日夾的 `CMS_0000`／`VD_0000`。間隔用 `MOTC20_SAMPLE_MINUTES`（可用 `MOTC20_CMS_SAMPLE_MINUTES`／`MOTC20_VD_SAMPLE_MINUTES` 分別設）。
- 每日工作補漏：從上次完成日的隔天補到昨天（最多 `MOTC20_CATCHUP_DAYS`＝7 天）。
- 回補：舊→新，已完成（state 或 S3 已有）的日子跳過；中斷（Ctrl-C／SIGTERM）可續跑；不要和每日 cron 同時開第二個回補（同一把 job lock，後到的會印 busy 離開）。

### 車速資料包與 network 的取捨
- 輸出格式與 analytics `frontend-contract.md` 相同（`index.json` 覆寫、max-age=300；`days/<日期>.<雜湊>.json`／`.bin.gz` immutable、`.bin.gz` 不加 Content-Encoding）。
- **network 不搬進收集器**：`network.py` 要 OSM pbf＋subprocess 建圖，VM 約 1 GB RAM 不適合。路網檔（`network/pairs.*.geojson`、`gantries.*.geojson`、`network/network.json`）仍由 analytics 產生發布到 R2；收集器只讀：每輪讀 R2 的 `network/network.json` 寫進 index 的 `network` 欄（讀不到就沿用舊 index 的值）。
  告警（log `NETWORK_STALE`，收據仍 ok）：① 當日 `pairs` 有不在 R2 路網 pairs 檔的門架對；② 門架座標表（freeway.gov.tw，每輪 1 個請求）內容雜湊和 VM 上一份不同（第一次只記錄）。出現時到 analytics 重建路網並發布到 R2。
- **index 合併（保守）**：先讀 R2 現有 `index.json`，本機只「補或更新」日子，不是只列 VM 有的日子。定稿不被初步蓋；兩邊都定稿時只有缺格嚴格較少才取代；讀 R2 index 失敗（非 NoSuchKey）一律不寫；R2 沒有 index 也拒絕，除非明確 `replay --init`。雜湊檔先 head、存在不重傳；順序 days → index 最後。
- **每日塞車量**：index 每天多 `congested_km_h`（公里·小時）、`congested_pair_slots`、`congested_km_h_cross`、`congested_pair_slots_cross`、`congested_slots_no_length`（全部車種車速 < 40 km/h 的門架對×5 分鐘格 × 線形長度；前兩者不含 `kind=cross` 轉接路徑——線形與主線重疊、會重複計長度——cross 另列 `_cross`；定義見 analytics `frontend-contract.md`，公式與 analytics `build.congestion_summary` 相同）。只放 index、不進 meta（meta 檔名不含 meta 內容雜湊，R2 immutable）。線形長度讀 R2 `network/pairs.*.geojson`（與路網警告共用一次讀取）；本機建的日子直接算，R2 既有但缺欄位（舊 index）的日子從 R2 的 meta＋bin 回算，讀不到就保持原樣並警告，路網長度讀不到時 `congested_km_h` 為 null、下一輪補（不寫 0）。
- 初步數字日轉更新版時換檔名（內容雜湊變），舊檔留在 R2（immutable，不刪）。

### 國道看板文字回放包（`cms_replay.py`，R2 `freeway-cms/v1/`）
- 契約 `pulse-freeway-cms-day-v1`／`index-v1`；解析與日檔產出逐字移植自 analytics `pipelines/transportation/freeway_cms_replay/build.py`，**同一天同一組輸入檔，日檔位元組與 analytics 版相同**（檔名 hash 一樣；測試 `tests/test_freeway_cms_vm.py` 以合成資料比對、本機另以 11-26～12-02 七天真實資料比對）。
- 輸入：motc20 剛抓好的本機檔 `DATA/freeway_motc20/YYYY/MM/DD/CMS/`（不讀 S3 tar：tar 還含 VD，要整包拉回費錢又吃記憶體；本機檔在抓完到 03:41 歸檔刪檔之間都在，01:17 的 motc20 後立即產包剛好落在這段）。只產「motc20 該日 `complete`、manifest 已 complete、CMS 抽樣間隔＝10 分鐘、有 `CMS_0000`」的日子（144 格都已抓完或確定 404 缺檔；缺的格記 `slot_src=null`）；不符的日子略過並記 log。缺 `CMS_0000` 或 gz 壞掉＝這天 FAILED，不發布。
- 輸出（日檔純 JSON、不壓縮、不加 Content-Encoding；`Cache-Control: public, max-age=31536000, immutable`）：`days/<YYYYMMDD>.<sha256 前 12 碼>.json` → 最後才寫 `index.json`（`max-age=300`）。index 合併：同日同檔且 entry 相同＝略過（全部略過就不重寫 index）；同日 hash 不同＝換新檔、更新 index（舊檔留在 R2 不刪）；日期由舊到新。
- **R2 沒有 `index.json` 時拒絕自己初始化**（要先有種子；`cms --init` 才從空開始，首次種子前不要用）；讀 index 失敗（非 NoSuchKey）一律不寫。未設 `R2_*` 環境變數 → 印 `freeway_cms_replay: ok skipped（沒有 R2_* 環境變數，未發布）`，不報錯。R2 前綴可用 `CMS_R2_PREFIX` 覆蓋（預設 `freeway-cms/v1/`，**與門架的 `R2_PREFIX` 分開**）。
- 鎖與收據：`cms` 子指令與 motc20 共用 `motc20` job lock（同時只跑一份、擋住 03:41 歸檔刪檔；代價是回補期間手動 `cms` 會印 busy）。motc20 每日工作結束後（回補模式不跑）在同一把鎖內自動跑，**自成一份收據 `freeway_cms_replay`**、log 行 `freeway_cms_replay: ok／FAILED`；失敗不影響 `freeway_motc20` 的收據與結束碼。
- 記憶體（主機只有 ~920 MB）：XML 用 `iterparse` 邊讀邊丟；144 格不全載，每格只留 (Status, MessageStatus, 第一則有字訊息, 有字訊息數) 且訊息物件共用。開跑前讀 `/proc/meminfo`：`MemAvailable < 200 MB` → 本輪略過，印 `freeway_cms_replay: ok busy-skipped: 可用記憶體 … 本輪略過`（讀不到＝未知，照跑）。實測（macOS，12-02 一天，約 1,006 塊看板、143 格）：Python 物件峰值 **約 29 MB**（tracemalloc，七天各一次皆 28–29 MB）、程序 maxrss **約 89 MB**（`/usr/bin/time -l` maximum resident set size，含 tracemalloc 額外開銷與 Python 直譯器，未 import boto3/numpy；VM 上 boto3 import 另加數十 MB），遠低於 150 MB 目標。
- 種子之後才有 VM 版：種子涵蓋的最後一天到 VM 首跑之間，若本機 CMS 檔已被歸檔刪除，VM 版產不出來（要靠補種子，或從 S3 tar 另行處理）。

### 一次性種子（VM 起始沒有歷史）
1. 由主 agent／站主把 analytics 本機資料包（`output/freeway_gantry_replay/`，42 天）整個上傳到 R2 `freeway-gantry/v1/`（含 `index.json`、`days/`、`network/`）。這步不由收集器做。
2. 確認 R2 有 `index.json` 後，VM 才跑 `python3 freeway_tisv_run.py replay --dry-run`（印合併摘要、不寫 R2）→ 正式 `replay`。之後 10-21 起的舊日會留在 index 裡，VM 只更新自己有原始檔的近 35 天。
3. 本機原始檔備份（`freeway_tdcs/seed/…`）另案處理，本收集器不碰。

## 環境變數（key 名稱；值由站主填入 `/opt/freeway-tisv/` 的環境檔，不進 repo）
- S3：`S3_BUCKET`、`S3_REGION`、`S3_ACCESS_KEY`、`S3_SECRET_KEY`
- R2（沒設就跳過發布，歸檔也不等發布）：`R2_ACCESS_KEY_ID`、`R2_SECRET_ACCESS_KEY`、`R2_ENDPOINT_URL`、`R2_BUCKET`；可選 `R2_PREFIX`（預設 `freeway-gantry/v1/`）、`CMS_R2_PREFIX`（預設 `freeway-cms/v1/`）
- 收據：`SUPABASE_DB_URL`（沒設只是不寫收據）
- 目錄：`DATA_DIR`（預設 `/var/lib/freeway-tisv/data`）、`STATE_DIR`、`FREEWAY_ROOT`
- 保留：`ARCHIVE_RETENTION_DAYS`（health_report 滯留檢查讀它，建議 10）、`TDCS_LOCAL_KEEP_DAYS`（預設 0＝歸檔核對後立刻刪）、`TDCS_M06A_LOCAL_KEEP_DAYS`（預設 0）
- 開關／量：`TDCS_M06A_ENABLED`（預設 1）、`M06A_MEMBER_COMPRESSION`（xz／gz，預設 xz）、`TDCS_LOOKBACK_DAYS`（預設 35）、`MOTC20_SAMPLE_MINUTES`（預設 10）、`MOTC20_CMS_SAMPLE_MINUTES`、`MOTC20_VD_SAMPLE_MINUTES`、`MOTC20_CATCHUP_DAYS`（預設 7）

## 部署步驟（站主同意後）
1. 本機：`bash external/freeway_tisv_vm/deploy.sh`（打包，只印 scp/ssh 指令）→ scp 到 VM → `sudo tar -xzf … -C /tmp && sudo bash /tmp/freeway_tisv/setup_vm.sh`（裝檔、建目錄；不裝 cron、不覆蓋環境檔）。
2. 填環境檔（S3 可 `pulse-secret-run vm-env-sync --src <既有 app> --dst freeway-tisv --keys S3_ACCESS_KEY,S3_SECRET_KEY,S3_BUCKET,S3_REGION`；R2 沿用 tw-live-snapshots 的方案 A，**先確認該 token 能寫 `freeway-gantry/`**）。
3. 手動驗證（依序）：`FREEWAY_DRY_CHECK=1 python3 freeway_tisv_run.py tdcs`（只印設定）→ `TDCS_LOOKBACK_DAYS=1 python3 freeway_tisv_run.py tdcs`（約 1 小時）→ `python3 freeway_tisv_run.py archive`（應印 ok）→ `python3 freeway_tisv_run.py motc20`。
4. 完成「一次性種子」後再開 R2 發布。
5. cron：`sudo bash /opt/freeway-tisv/setup_cron.sh`（先備份 crontab、只替換自己的 BEGIN/END 區塊）。
6. logrotate：`/var/log/freeway-tisv/*.log` 加進 `/etc/logrotate.d/pulse-collectors`，`logrotate -d` 驗證。
7. health_report、S3 lifecycle、登記檔由主 agent 接線（見 PR 描述）。
8. 回補：`nohup python3 freeway_tisv_run.py motc20 --backfill-start 2026-06-02 --backfill-end 2026-12-01 >> /var/log/freeway-tisv/backfill.log 2>&1 &`（背景、可中斷續跑）。

## VM 磁碟
- 穩態：本機只留資料日 D～D+5 約 6 天，約 0.5 GB（五表約 16 MB／天、M06A xz 約 65 MB／天〔推估〕）。
- 首次補 35 天：定稿日要等 03:41 歸檔才會釋出，峰值約 3 GB；回補每天歸檔後刪，幾十 MB。建議空出 ≥ 5 GB。
- 記憶體：M06A 單檔解壓後約 50 MB，一律串流壓縮寫檔，不整檔放記憶體。

## 日誌與告警
- `/var/log/freeway-tisv/{collect,archive}.log`；每輪固定一行 `tdcs: ok`／`tdcs: FAILED: …`、`replay: ok`／`FAILED`、`freeway_motc20: ok`／`FAILED`、`archive: ok`／`FAILED`。
- 執行收據（`collector_status`）名稱：`freeway_tdcs`、`freeway_gantry_replay`、`freeway_cms_replay`、`freeway_motc20`、`freeway_tisv_archive`（回補不寫）；是否要先在登記表／cross_layer_map 登記由主 agent 接線。

## 已知限制
- 官方 TDCS 打包（tar.gz）停在 10-05，資料夾被輪掉又沒打包的日子拿不到；程式照原邏輯（資料日 ≥30 天才試 tar）。
- 12-02 本機 analytics 用同一支舊 fetch.py 抓的 M06A～M08A，版別標籤可能有「初版被標成 revised」的問題（12 小時規則）；種子備份前建議照新規則重判（`tisv_common.edition_of`）。
