# external/road_excavation_vm — 道路挖掘施工（HiCloud VM）

> VM 位址與登入帳號不放在公開 repo：文中的 `<VM_HOST>`、`<帳號>` 見私人筆記。

**一句話**：單一 runner 每 30 分鐘由 cron 叫起，抓 25 個「抓取單位」（公路局 20 個縣市 KML、臺北市今日施工、新北全量＋即時、
臺中當日、屏東、高雄），落地前剔除個資，只把「新段／內容有變／消失」寫進 `live.road_excavation_spans`（期間表，gis-platform migration 585），
正規化快照與去個資原始檔每日打包上 S3。前端圖層 `roadExcavation` 經公開 RPC `get_road_excavation_day` 讀取，可回看今天往前 6 天。

**狀態**：**尚未部署**（要先 migration 585 apply；部署當下由主 agent／站主操作）。

- 設計書：gis-agent-system `projects/2026-12-01-tw-layers-tobacco-civic/road-excavation/DESIGN.md`（v2）
- 表與保留期：gis-platform `migrations/585_road_excavation_spans.sql`（37 天依 `last_seen_at` 清；開著的列 NULL 不刪）
- 為什麼放 VM：公路局在 Imperva 後、新北／高雄在 F5 後（境外 IP 會被擋，水利署同型），七個來源有三個高風險，整支放 VM

## 檔案

| 檔案 | 用途 |
|---|---|
| `road_excavation_collect.py` | runner（排程、保護、串流抓取、寫入、健康狀態）；`--dry-run` 不連 DB、`--dry-check` 只檢查 key 與表 |
| `road_excavation_store.py` | 期間模型的差異（`diff_unit`，純函式）與 SQL（固定形狀，R5） |
| `archive_road_excavation.py` | 每日歸檔（照 `_vm_template/archive_template.py`） |
| `run_road_excavation.sh` | cron 包裝：秒偏移、flock、記憶體上限、nice／ionice、timeout |
| `vmstat_monitor.sh` | 第一天監測：每分鐘記 `free -m`、load、上一輪耗時與峰值 RSS |
| `setup_vm.sh`／`setup_cron.sh` | 安裝檔案與套件（含 logrotate）／安裝、關監測、移除 crontab 區塊 |
| `deploy.sh` | 在操作者電腦打包（含 `REVISION`），只印 scp／ssh 指令 |
| `measure_peak.py` | 用合成資料（12-02 量級）量解析＋差異的峰值 RSS |

解析邏輯在主 repo `utils/road_excavation.py`（純 Python TM2 反算，**不裝 pyproj**；`deploy.sh` 打包時複製成 `road_excavation.py`）。
另需 `external/vm_common/bulk.py`、`vm_buffer.py`（同目錄部署）。依賴：requests、psycopg2、boto3、python-dotenv、**ijson**（VM 上缺就由 `setup_vm.sh` 補裝）。

## 抓取單位與頻率

正本是 `utils/road_excavation.UNITS`。cron 每 30 分鐘一輪，runner 依各單位的 `interval` 挑到期的（寬限 3 分鐘）。

| 單位 | 間隔 | 做法 |
|---|---|---|
| `tpe`（臺北今日施工）、`ntpc`（新北全量＋即時）、`txg`（臺中） | 30 分 | 每輪下載；新北兩個檔每輪都抓（合成同一單位，任一失敗整源本輪不動） |
| `thb:<縣市檔>` ×20 | 120 分 | 先 `HEAD`：Last-Modified 沒變就不下載（仍算成功） |
| `pthg`（屏東）、`khh`（高雄） | 360 分 | 每 6 小時 |

單執行緒、請求間隔 ≥ 2 秒、connect 10 秒／read 30 秒、固定 UA。公路局檔名用「台」（台北市、台中市、台南市、台東縣），「臺」開頭回 404。

> 與設計書的差異：設計書寫新北全量 6 小時才抓一次；實作改成與即時檔每輪一起抓（約 1.7 MB／30 分），因為兩檔要在同一輪聯集，
> 只抓即時檔會把全量的點誤判為「消失」。DB 失敗時**不存 vm_buffer**（設計書列的做法）：差異以 DB 為準，下一輪重抓重算等價於補寫，
> 且 buffer 存的是舊快照、補寫時 first_seen 反而不準。

## 期間模型（寫 DB 的規則）

- 一個抓取單位一個交易、`SET LOCAL statement_timeout = '30s'`；先關舊列、再開新列、最後更新 `source_status`。
- 新段／內容有變 → 開新列；內容變了 → 舊列 `last_seen_at` ＝ 新列 `first_seen_at`（同一時間點交棒）。
- 段消失 → `last_seen_at` ＝ 該單位**前一次成功**時間（不是現在）；核准訖日已過 → 訖日 23:59:59+08（北市例外：來源仍列今日施工就保留，props 標 `past_end`）。
- 抓取失敗 → 該單位不寫、不關，只更新 `source_status`（`state=error`、連續失敗數），本機退避 30 分 × 2ⁿ（上限 6 小時）。
- 「可疑的 0 筆」（上一輪 ≥ 20 筆、這輪 0 筆）當失敗，不關閉。
- 某單位連續失敗超過 7 天 → 一次關閉其開著的列並記 ERROR；7 天內恢復則照常接續。
- DB 失敗不算來源失敗：不動該單位的本機排程狀態，下一輪重抓重算。

## 個資

白名單輸出（`build_span` 遇到未列欄位會丟例外）；自由文字欄去電話並截 120 字；`applicant`／`contractor` 用組織字樣反向白名單（其餘「未顯示」）。
不讀進 span 的欄位：公路局連絡人與各電話、北市 Tc_Ma／Tc_Tl／Tc_Ma3／Tc_Tl3、新北 construction／supervise／qc 的人名與電話、constname、remark、
臺中承辦人／承辦人電話／廠商電話／工程名稱、高雄 contractorPhone。
下載先進**無名暫存檔**（不留路徑）；本機與 S3 的「原始檔」是去個資版（`save_sanitized_raw`），每單位每小時最多一份。S3 只放私有 bucket，不進 R2。

## VM 資源防護（設計書 §5.3）

| 防護 | 做法 |
|---|---|
| 不重疊 | `flock -n -E 75 /run/lock/road-excavation.lock`；被占用記 WARNING 跳過 |
| 單次逾時 | `timeout -k 15 300`；runner 自己 240 秒軟期限，超過就把剩下的單位留到下一輪 |
| 記憶體上限 | `systemd-run --scope -p MemoryMax=120M -p MemorySwapMax=0`；VM 沒有 systemd／cgroup v2 時改 `ROAD_EXCAVATION_MEM_MODE=ulimit`。**200 MB ＝ CI Linux 峰值 × 1.5 以上**（見下） |
| 記憶體門檻 | 啟動讀 `/proc/meminfo`，`MemAvailable < 200 MB` 就跳過本輪並記錄（2026-12-03 站主同意：VM 有長時間補抓工作，可用記憶體常在 300 MB 上下，上限收緊到 120 MB、門檻降到 200 MB） |
| 低優先 | `nice -n 10`、`ionice -c3` |
| 串流解析 | 下載 `stream=True` 寫暫存檔、單檔上限 20 MB；KML／XML 用 `iterparse` 逐筆 `clear()`、JSON 用 `ijson`、CSV 逐列；一次一個單位 |
| 略過時段 | cron 不排 00:53、01:23（moa 00:53 起最長 55 分鐘）、03:23（03:00–03:37 各收集器歸檔）；runner 另有 `SKIP_WINDOWS=00:50-01:50,03:00-03:40` |
| 自動降頻 | 上一輪「開始但沒結束」（被 timeout／OOM 砍）或本輪 > 180 秒各記一次；連續 3 次間隔 ×2（最多 ×4）並寫 `state/ALERT_degraded`；連續 24 輪正常回升一級 |
| 日誌 | `/var/log/road-excavation/{collect,archive,vmstat}.log`，`setup_vm.sh` 會加進 `/etc/logrotate.d/pulse-collectors`（daily、rotate 30、compress、copytruncate） |
| 告警 | `health_report.py` 的 `DEFAULT_TARGETS`（30 分間隔、run／success pattern、`source_health.json`）與 `ARCHIVE_TARGETS` 各一筆 |

### 記憶體峰值

`python3 measure_peak.py` 用合成資料（北市 1,050 段、新北 1,900＋50、臺中 2,050、屏東 740、公路局桃園 500 段）跑完整串流解析＋差異計算：

| 環境 | 峰值 RSS |
|---|---|
| macOS 本機（Python 3.13，不含 psycopg2） | 約 50 MB（3 倍量約 92 MB） |
| 本機實跑一輪（含 psycopg2、真資料 4,912 段） | 約 75 MB |
| CI Linux（ubuntu、Python 3.11，2026-12-02 PR CI 實測） | **37.4 MB**（解析＋差異；runner 另載 psycopg2／boto3 約再 +25 MB，預估整輪 < 70 MB）。MemoryMax 200 MB ≥ 5 倍，部署後看第一天 `rss=` 再決定要不要降到 120 MB。`tests/test_road_excavation_vm.py::test_peak_rss_measurement_script` 會把數字留在 CI 的 warnings summary；> 130 MB 就失敗，提醒重新評估 MemoryMax。Linux 讀 `/proc/self/status` 的 VmHWM（`ru_maxrss` 在大行程 fork＋exec 的子行程會帶入父行程高水位，第一次 CI 就因此量到 508 MB 的假值） |

## 部署前檢查（站主用唯讀 ssh；門檻不符就先別部署，設計書 §5.4）

| 項目 | 指令（唯讀） | 門檻 |
|---|---|---|
| 記憶體 | `free -m`；fire119 `vmstat.log` 近 24 小時 `avail` 最小值 | 最小 MemAvailable ≥ 350 MB；swap used < 500 MB |
| CPU／負載 | `nproc`、`uptime`、`vmstat.log` load | :23／:53 前後 1 分鐘 load 平均 < 0.7 |
| cgroup／systemd | `stat -fc %T /sys/fs/cgroup`、`systemctl --version` | `cgroup2fs`；不是就改 ulimit 模式 |
| cron 佔用 | `crontab -l \| grep -v '^#'`；`tail -200 /var/log/isohe-port-marine/collect.log` | :23、:53、03:31 沒有新增重工作；isohe 平常 < 2 分鐘 |
| 磁碟 | `df -h /var/lib /var/log` | 剩餘 ≥ 2 GB 且使用率 < 80% |
| Python 套件 | `python3 -c "import requests, psycopg2, boto3, ijson"` | 缺的由 `setup_vm.sh` 補裝 |
| egress | 部署後 `--dry-run --all` 看 25 個單位是否都 200 | 擋頁會顯示「HTML 擋頁或非預期內容」 |

## 金鑰

沿用 VM 既有收集器的 `SUPABASE_DB_URL`（psycopg 直連、表 owner；連線角色推定為 owner，apply 前確認）與 S3 key，從既有 app 帶入（操作者電腦，只寫名稱）：

```
pulse-secret-run vm-env-sync --src moa-opendata --dst road-excavation --keys SUPABASE_DB_URL,S3_ACCESS_KEY,S3_SECRET_KEY,S3_BUCKET,S3_REGION
```

不需要 R2 金鑰；不新增 DB 角色與密碼。

## 部署（主 agent／站主，須使用者同意；本 PR 不做）

1. migration 585 已 apply（`python3 road_excavation_collect.py --dry-check` 會檢查表存在）。
2. 操作者電腦：`bash external/road_excavation_vm/deploy.sh` → 照它印的 `scp`／`ssh` 指令；VM 上 `sudo bash /tmp/road-excavation/setup_vm.sh`。
3. `vm-env-sync`（上方）→ `--dry-check` → `--dry-run --all --out /tmp/re-dry`（看 25 個單位筆數與 egress）→ 手動正式跑一輪（`run_road_excavation.sh`）→ `setup_cron.sh`。
4. 第一天看 `vmstat.log`；一天後 `setup_cron.sh --no-monitor`。S3 lifecycle `archive-deep-270d:road_excavation` 另行申請。
5. `config/cross_layer_map.yaml` 的 `road_excavation.enabled` 部署後改 true。

## 部署後觀察（第一天，設計書 §5.5）

| 指標 | 來源 | 正常 | 要處理 |
|---|---|---|---|
| 每輪耗時 | collect.log「本輪結束 … elapsed=」 | p95 < 60 秒（含請求間隔 2 秒 × 25） | > 180 秒或出現降頻 |
| 峰值 RSS | 同上 `rss=` | < 上限的 75% | 接近上限或 exit 137 |
| MemAvailable／swap／load | vmstat.log | 最小 ≥ 200 MB；load < 1.0 | < 200 MB 本支開始跳過；< 150 MB 停排程 |
| flock 跳過、exit 137、exit 124 | collect.log | 0 | 任何一次都要看原因 |
| 每輪寫入列數 | collect.log「new=… closed=…」 | 白天每輪數十列 | 每輪數千列（＝hash 不穩定，會灌爆表）；**北市換日是否整批重來**（設計書 §10）看隔天 0 點前後 |
| 其他收集器 | health_report 日報 | 無新紅燈 | fire119／waste 成功率下降 |
