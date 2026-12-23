# external/tw_live_archive_vm — 6 組即時資料「只存原始檔」收集器（HiCloud VM）

> **2026-12-18 15:11 已部署 HiCloud VM**（#297，`/opt/tw-live-archive/`，版本見 REVISION）。部署當天實測：五個來源從 VM 都抓得到（水利署沒擋），峰值 RSS 25–38 MB；cron 備份 `/root/crontab.bak.20261218`。一支小 runner（`live_archive.py <來源>`，只用標準函式庫），不寫 Supabase、不寫 R2，
> 只做「本機落原始檔 → 每日打包上 S3」；S3 `<來源>/archives/` 是唯一歷史正本（這些來源都不留歷史）。
> 沿用 `external/tw_live_snapshots_vm/` 與 `external/_vm_template/` 的做法（日期目錄、每日歸檔、不覆寫、大小核對才刪）。

| 來源 | 內容 | 頻率（cron，VM 本機時間） | 單次大小（2026-12-18 實測） |
|---|---|---|---|
| `tpe_flights` | 桃機整日航班表 CSV（2,583 列） | 每 5 分（:04/:09/…，+50 秒） | 381 KB（gz 42.7 KB） |
| `tymc_trains` | 桃捷列車位置 JSON（`TRAIN_xxx`，19 列車） | 每分鐘（+45 秒） | 4.7 KB（gz 0.5 KB） |
| `wra_catchment_rain` | 水利署 178988／178989／178990 三份 JSON（598／7,566／676 列，各 26 個時次） | 05:47、11:47、17:47、23:47 | 174 KB／2.1 MB／189 KB（gz 4.4／49.6／4.7 KB） |
| `office_queues` | 新北戶政 27 個不重複網址（28 所）＋外交部領事局 RSS＋索引 CSV | 週一到五 08:00–17:55 每 5 分（:03/:08/…，+15 秒） | 單輪約 22 KB（gz 6.6 KB），29 個請求約 12 秒 |
| `yushan_trails` | 玉山路線狀態 JSON（18 條） | 每小時 :37 | 24 KB（gz 4 KB） |
| `wra_river_alert_levels` | 水利署河川警戒水位 JSON（200 站） | 每 6 小時 :52 | 47 KB |

### 給網站讀的最新檔（2026-12-22）

`tpe_flights` 與 `wra_river_alert_levels` 每輪抓到好內容就覆寫一份原始檔到 R2：`live/tw/tpe_flights/latest.csv`、`live/tw/wra_river_alert_levels/latest.json`。

- 內容沒變也覆寫，所以物件的 Last-Modified 就是最後一次抓成功的時間；網站（mini 的 `deploy/cloudflare/src/worker.js`）看它判斷是否過期。
- 抓取失敗時不動 R2。R2 寫入失敗記 `r2: failed`，整輪算失敗（健康報告看得到），本機原始檔與 S3 歸檔不受影響。
- 環境檔需要 `R2_ACCESS_KEY_ID`、`R2_SECRET_ACCESS_KEY`、`R2_ENDPOINT_URL`、`R2_BUCKET`；沒設就略過（心跳記 `skipped`）。

## 本機檔案與心跳

```
/var/lib/tw-live-archive/data/<來源>/YYYY/MM/DD/            日期＝台北時間
    <來源>_<UTC 時間 20261218T055516Z>[_<part>].<csv|json|xml>.gz   來源回應的原始位元組（gzip，解壓後與來源一字不差）
    heartbeat.jsonl                                          每輪一行，時間一律 UTC 且標 Z
/var/lib/tw-live-archive/state/<來源>.json                   各 part 最後一次的 sha256、成功／變動／存檔時間
```

- **內容 sha256 沒變就不重存**，但 heartbeat 記 `unchanged`，所以「沒變」（有抓、內容同）和「沒抓」（沒有 heartbeat 行或 `failed`）分得出來。
  每個台北日的第一份好內容一定存（所以每天的 tarball 自足，不會只剩心跳）。
- **失敗、空回應、HTML 攔截頁、格式不符**：該 part 不存檔、**不動 state 的 hash**（好資料不被蓋）、heartbeat 記 `failed`＋原因，整輪 exit 1，log 印 `[ERROR] <來源>: FAILED: …`（health_report 以此判斷）。
  驗證是「解析成預期形狀」：CSV 表頭＋最少列數、JSON 型別與必要鍵、RSS 根節點與 item；HTTP 200 不夠。
- `heartbeat.jsonl` 欄位：`run_at_utc`、`status`（ok／failed）、`elapsed_s`、`parts[]`（`part`、`status`＝saved／unchanged／empty_ok／failed、`sha256`、`bytes`、`http_status`、`file`、`error`，以及該來源的 `rows`／`latest_obs`／`latest_ts` 等）。
- 只抓 **https 且主機在白名單內**的網址，redirect 每一跳都重檢查；單一回應上限 8 MB（傳輸與解壓後）；來源網址都寫在 `live_archive.py`，不從環境變數讀。

### 個別來源的判斷

- **tymc_trains 收班**：台北 00:00–05:30 內「有效 JSON 但 0 列車」記 `empty_ok`（不存檔、不算失敗）；營運時段空物件、0 位元組、非 JSON、非物件都算失敗。窗口在 `live_archive.py` 的 `TYMC_OFF_SERVICE`，**夜間實際回應尚未觀察**（見「沒驗到」）。
- **wra_catchment_rain**：網址只用 `?format=JSON`，不可帶 `sort=`（F5 會擋）；每次約 26 個時次、相鄰兩次重疊，6 小時一次不會漏。三份循序抓、間隔 2 秒。
- **office_queues**：新北索引一個台北日抓一次並快取各所網址（28 列、27 個不重複網址；`樹林北大工作站`與`三峽北大工作站`共用同一網址，只抓一次，心跳 `shared_urls` 記下是哪兩所）。**只發 https**：白名單 `OFFICE_HOSTS` 逐一列出 18 個實際主機名（不用萬用字元），索引裡 http 的 `*.url.tw` 網址對白名單內主機升級成 https 再抓（2026-12-18 站主實測 http 會 302、https 回 200；UA 必須是 `GIS-DataCollectors/1.0 (…)`，curl 預設 UA 會 500）；redirect 每跳重檢查。不在白名單的新主機、非 http／https 的網址略過，記在心跳的 `skipped_policy`（清單在抓到索引那輪的 `skipped_policy_detail`）。Big5 回應照原位元組存，驗證時可解 Big5（cp950）。臺北市不做。
  - 逾時防護：各所 timeout 8 秒、不重試、間隔 0.3 秒；領事局先抓；**整輪預算 180 秒**（wrapper 的 timeout 是 240 秒，SIGTERM 不會跑 finally），超過就把剩下的記為 failed（原因 `budget`、心跳 `budget_exhausted: true`），照常寫 state 與 heartbeat 後結束。
  - 告警門檻：只有**領事局失敗、索引失敗且無快取、或各所失敗超過 20%** 才 exit 1（`FAILED`）；其餘（少數小站壞、索引失敗但有快取）心跳記 `status=partial`、log 印 `[INFO] office_queues: ok …` 加一行 `[WARNING] office_queues: partial: …`、exit 0，health_report 的成功行判讀不用改。

## 資源（VM 1 核 920 MB，忙時可用不到 300 MB）

- 水利署 3 份各最壞 281 秒（3 次×90 秒逾時＋退避 3、8 秒），wrapper timeout 設 900 秒、整輪預算 840 秒（cron 每 6 小時，不會重疊）；第 1 份逾時不會讓後 2 份沒被嘗試、state／heartbeat 也照寫。其餘來源最壞耗時皆小於各自的 wrapper timeout（tpe_flights 123／280、yushan 191／280、tymc 30／45），`tests/test_tw_live_archive_vm.py` 會擋。
- 一次一個來源、跑完就結束；每個來源**各自一把 flock**（`office_queues` 的間隔請求不會擋住每分鐘的 `tymc_trains`）；`nice 10`＋`ionice -c3`＋`timeout`＋`systemd-run MemoryMax=100M`（`run_live_archive.sh`，可用 `TW_LIVE_ARCHIVE_*` 環境變數覆寫）。
- 本機實測（macOS、`/usr/bin/time -l`，含 Python 直譯器本身；Linux 上通常更低）：最大常駐 35 MB（航班／桃捷／玉山）、50 MB（wra，含 2.1 MB 回應）、38 MB（等候人數）；耗時 0.2–5.8 秒。VM 上要再量一次（見部署步驟 4）。
- 排程避開既有整點：`crontab.example` 開頭註解列出現況；水利署排 05:47／11:47／17:47／23:47，避開 06:11–08:40 的 freeway tdcs 大下載與 07:00 健康報告；歸檔 03:43。

## 每日量級（估計）

| 來源 | 每日檔案 | 每日 gz 量 |
|---|---|---|
| tpe_flights | 288 份（每份都不同的上限） | 約 12.3 MB |
| tymc_trains | 1,440 份 | 約 0.75 MB |
| wra_catchment_rain | 12 份 | 約 0.23 MB |
| office_queues | 約 120 輪 × 28 份（平日；各所內容多半每輪都在變） | 約 0.8 MB |
| yushan_trails | 最多 24 份 | 最多 0.1 MB |
| heartbeat.jsonl（五個合計） | — | 壓縮前約 1.2 MB |
| **合計** | | **約 15 MB／日（約 5 GB／年）**；本機最多 2 個日期目錄約 30 MB |

航班若多數輪內容相同，量會低很多（首次上線後看實際 `unchanged` 比例再回填）。

## 歸檔（`archive_live_archive.py`，每日 03:43）

- 掃本機**所有**早於保留期的日期目錄，漏跑或 S3 失敗的日子下次自動補；`ARCHIVE_RETENTION_DAYS` 預設且最小為 **1**（今天還在寫，不打包；設 0 也會被拉回 1）。
- 打包日期目錄內**所有**非 `.tmp` 檔（`*.gz`、`heartbeat.jsonl`，不挑副檔名）→ `s3://<bucket>/<來源>/archives/YYYY-MM-DD.tar.gz`。
- S3 已有同名物件：**不覆寫**、本地保留並記錯誤。上傳後 `head_object` 大小一致才刪本地；上傳失敗、大小不符都不刪。只有「完全沒有檔案」的目錄才當空目錄刪；只剩 `.tmp` 的目錄保留並算失敗（留給人看）。
- 復原：`aws s3 cp s3://<bucket>/<來源>/archives/YYYY-MM-DD.tar.gz - | tar xz`，再 `gunzip` 即得原始回應。

## 部署步驟（站主同意後；Claude 不連 VM）

1. 本機：`scp live_archive.py archive_live_archive.py run_live_archive.sh crontab.example <VM_HOST>:/opt/tw-live-archive/`
2. VM：`mkdir -p /var/lib/tw-live-archive/{data,state} /var/log/tw-live-archive && chmod +x /opt/tw-live-archive/run_live_archive.sh`；collect 只用標準函式庫，歸檔需 `boto3`、`python-dotenv`（其他 VM app 已裝）。
3. 環境檔：`pulse-secret-run vm-env-sync --src <既有 app> --dst tw-live-archive --keys S3_ACCESS_KEY,S3_SECRET_KEY,S3_BUCKET,S3_REGION`，再加 `ARCHIVE_RETENTION_DAYS=1`。確認 VM 時區是 `Asia/Taipei`（`timedatectl`），否則 `crontab.example` 的時間要換算。
4. 手動各跑一次並看 log 與資源：`/usr/bin/time -v python3 live_archive.py tpe_flights`（其餘四個同）、`python3 archive_live_archive.py`（應印「無到期日期」）；**特別確認 `wra_catchment_rain` 從 VM 打得通**（若回 HTML「Request Rejected」代表被擋，log 會是 FAILED）。
5. cron：先 `crontab -l > /root/crontab.bak.<日期>`，再把 `crontab.example` 的 BEGIN／END 區塊加進 root crontab。
6. logrotate：`/var/log/tw-live-archive/*.log` 加進 `/etc/logrotate.d/pulse-collectors`，`logrotate -d` 驗證。
7. S3 lifecycle：`pulse-secret-run s3-lifecycle-add --names tpe_flights,tymc_trains,wra_catchment_rain,office_queues,yushan_trails,wra_river_alert_levels --backup <worktree>/docs/aws-lifecycle-backups/<日期>.json`（整份覆寫、先備份；規則名 `archive-deep-270d:{name}`），完成後更新 `docs/AWS_INVENTORY.md` 的規則條數與紀錄（第六個來源 `wra_river_alert_levels` 已登記在前綴表，規則建立前標「待建」）。
8. health_report：本分支已把五個來源加進 `DEFAULT_TARGETS`／`ARCHIVE_TARGETS`；把 `external/_shared/health_report.py` 部署到 VM 後手動跑一次看 `alerts`。
9. `config/cross_layer_map.yaml` 五筆 `enabled: false` 改 `true`（驗收一天後）；pulse-host 不需要任何設定（主 repo 沒有對應 collector）。

## 回復／停用

- 停用：從 root crontab 刪掉 `tw_live_archive cron BEGIN／END` 區塊即可（單一區塊，不影響其他 app）；程式與資料可留著，歸檔也停就不會再上傳。
- 重置某來源的比對基準：刪 `/var/lib/tw-live-archive/state/<來源>.json`（下一輪多存一份，不丟資料）。state 壞掉也是同樣處理（讀到壞檔會當空）。
- 本機檔案遺失：已打包的日子從 S3 取回（見上）；當天未歸檔的資料沒有第二份。
- 回報時的一般判讀：log 出現 `FAILED` 先看 `heartbeat.jsonl` 該行的 `error`；`unchanged` 連續很多輪不是故障，是來源內容沒變。

## 沒驗到（部署前後要補）

- 桃捷 2026-12-18 的 529 輪中，44 輪 HTTP 200 卻回 HTML，12 輪連線中斷、2 輪逾時。12-19 的 1,440 輪均有回應，含 unchanged 840 輪。收班時應另看 latest_ts，成功不保證內容新鮮。
- 桃捷沿用 HTTP 有界重試，單次 socket timeout 17 秒，首次連線失敗、逾時、5xx 或 429 後退避 3 秒，最多再試一次。整輪仍由 wrapper 限制 45 秒。收到 HTML 不重試、不入檔。部署後看至少一整天的失敗、缺輪和來源時間。
- VM 上的實測：Linux RSS、`systemd-run MemoryMax=100M` 是否足夠、wra 從 VM 出口是否被擋、VM 時區。
- 航班內容實際每 5 分鐘變動的比例（影響每日量級）。
- 假日／國定假日的戶政人數（只靠 cron 的週一到週五，不判斷國定假日）。
- 27 個戶政所網址從 VM 出口是否都回 200（本機＋站主實測是 200）；各所平日白天以外的回應與長期失敗率（20% 門檻是估的）。
