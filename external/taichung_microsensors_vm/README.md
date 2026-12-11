# taichung-microsensors on HiCloud VM（臺中市微型感測 1 個 collector）

> VM 位址與登入帳號不放在公開 repo：`<VM_HOST>`、`<帳號>` 見私人筆記。
> 狀態：2026-12-11 開 PR，**尚未部署**。部署與 pulse-host 停用都要站主同意。

## 為什麼在 VM

`newdatacenter.taichung.gov.tw`（臺中市資料平台）從 pulse-host（Akamai Linode，境外 IP）連線逾時；同一個端點從
HiCloud VM（台灣 IP）GET 正常 200 → 判斷擋境外 IP，搬到 VM。

| collector | 主 repo 模組 | 端點 | interval | 寫入 |
|---|---|---|---|---|
| `taichung_microsensors` | `collectors/taichung_microsensors.py`（繼承 `collectors/air_quality_microsensors.py`）| `https://newdatacenter.taichung.gov.tw/api/v1/no-auth/resource.download?rid=5a16b622-…`（JSON 陣列，約 1,160 點）| 10 分（`TAICHUNG_MICROSENSORS_INTERVAL`）| `live.micro_sensor_readings`，`source='taichung'` |

S3 歸檔前綴維持 `taichung_microsensors/archives/`（lifecycle 規則與備份稽核靠這個對）。
上游凍結守門（`TAICHUNG_MICROSENSORS_MAX_AGE_MIN`，預設 60）與離群值剔除（`TAICHUNG_MICROSENSORS_PM25_OUTLIER`，預設 500）
是 collector 本身的邏輯，隨主 repo 程式一起帶上 VM，環境檔沒設就用預設值；VM 與 pulse-host 的行為一致。

## 做法：照 taipower_vm，不重寫

和 [`external/taipower_vm/`](../taipower_vm/README.md) 相同：主 repo 程式原樣帶上 VM，`taichung_microsensors_run.py`
import 真正的 collector class 呼叫 `BaseCollector.run()`；LocalStorage、`SupabaseWriter`、`metadata.collector_status` 心跳、
run ledger、S3 歸檔都與 pulse-host **同一份程式**。與 taipower_vm 的差別：只有 1 支 collector，另外加了 cron 包裝
（記憶體上限）與記憶體門檻。

| 項目 | 值 |
|---|---|
| 程式 | `/opt/taichung-microsensors/` |
| 資料 | `/var/lib/taichung-microsensors/data/taichung_microsensors/YYYY/MM/DD/…`；state 與 lock 在 `/var/lib/taichung-microsensors/state/` |
| 日誌 | `/var/log/taichung-microsensors/{collect,archive}.log` |
| 額外依賴 | 無（VM 既有的 `requests`、`psycopg2`、`boto3`）|

## 排程與防護

| cron（Asia/Taipei） | 動作 |
|---|---|
| `5-59/10 * * * *`（:05／:15／…／:55）| `run_taichung_microsensors.sh --all-due`（依本地 state 判斷到期；elapsed ≥ interval × 0.9）|
| `39 3 * * *` | `taichung_microsensors_run.py --archive`：前一天以前的日期目錄 → `s3://…/taichung_microsensors/archives/YYYY-MM-DD.tar.gz`，receipt 驗證後刪除超過 `ARCHIVE_RETENTION_DAYS` 的本地目錄 |

分鐘避開 VM 現有排程：ship `*/10`（:x0）、isohe `:x8`、wra `:x9`、taipower（:x1／:x6）、immigration `:07`、tw-live `:27`、
road-excavation `:23／:53`；`:x5` 全為奇數分，也避開 waste `*/2`；與 er-hospital（`:02／:17／:32／:47`）錯開。
歸檔 03:39 避開 03:00/05/10/15/20/21/25/27/29/31/33/35/37/41。fire119 每分鐘都跑，無法避開。

| 防護 | 做法 |
|---|---|
| 單例 | runner 內非阻塞 flock（`/var/lib/taichung-microsensors/state/run.lock`），搶不到 exit 3；歸檔與收集共用 |
| 逾時 | 子行程 `TAICHUNG_VM_CHILD_TIMEOUT_SEC`（預設 150s）；cron 外層 `timeout -k 15 280`（< 10 分鐘）；歸檔外層 `timeout -k 60 900` |
| 低優先 | `nice -n 10`、`ionice -c3` |
| 記憶體上限 | `systemd-run --scope -p MemoryMax=200M -p MemorySwapMax=0`（`TAICHUNG_VM_MEM_MAX_MB` 可改）；無 systemd 時記 WARNING 並不套上限，可改 `TAICHUNG_VM_MEM_MODE=ulimit`／`off` |
| 記憶體門檻 | 每輪啟動讀 `/proc/meminfo`：MemAvailable < `TAICHUNG_VM_MIN_MEM_AVAILABLE_MB`（預設 150）就跳過本輪、不更新 state、印 `[WARNING] 記憶體不足…`；不算成功也不算失敗，連續跳過由 health_report 新鮮度告警（> 60 分鐘沒成功）抓到；讀不到 `/proc/meminfo` 時照跑 |
| fail closed | 子行程把 `require_db_write` 設為 True：沒有 Supabase writer 或寫入失敗都 exit 1、不更新 state，下一輪重試 |
| 日誌 | `/var/log/taichung-microsensors/*.log` 由 `setup_vm.sh` 加進 `/etc/logrotate.d/pulse-collectors`（daily、rotate 30、compress、copytruncate）|
| 告警 | `external/_shared/health_report.py`：`DEFAULT_TARGETS`（10 分、60 分鐘沒成功告警、outbound HEAD 檢查 `newdatacenter.taichung.gov.tw`）與 `ARCHIVE_TARGETS`（滯留）各一筆。上游凍結時 collector 不寫 DB 但仍回成功，資料新鮮度由 DB 端 freshness 管 |

## 記憶體峰值

`python3 measure_peak.py`：合成 1,160 點 JSON（量級對齊 2026-11-30 實測 1,157 點）跑完整 `collector.run()`
（抓取、解析、本機存檔）並載入 psycopg2／boto3。Linux 讀 `/proc/self/status` 的 `VmHWM`
（路徑與 road_excavation 的量法相同）。

| 環境 | 峰值 RSS |
|---|---|
| macOS 本機（Python 3.15，含 psycopg2／boto3，2026-12-11 實測） | **60.2 MB** |
| Linux（CI，ubuntu、Python 3.11，2026-12-11 PR #272 實測，VmHWM） | **49.9 MB**（含 psycopg2／boto3；`tests/test_er_taichung_vm.py::test_peak_rss_measurement_script` 的 warnings summary 可再看；> 130 MB 就失敗）|

實際一輪是「父 runner（不載入 psycopg2／boto3；macOS 實測約 23 MB）＋子行程」，MemoryMax 200 MB 約為峰值 3 倍以上。部署後第一天再看實際值；
VM 上可直接跑 `python3 /opt/taichung-microsensors/measure_peak.py`。

## 部署（站主執行）

### 1. 打包、上傳、安裝

```bash
# 操作者電腦，repo 根目錄（已合併的乾淨 checkout）
bash external/taichung_microsensors_vm/deploy.sh /tmp
scp /tmp/taichung-microsensors-<rev>.tar.gz <帳號>@<VM_HOST>:/tmp/taichung-microsensors.tar.gz

# VM
sudo tar -xzf /tmp/taichung-microsensors.tar.gz -C /tmp
sudo bash /tmp/taichung-microsensors/setup_vm.sh     # 建 /opt/taichung-microsensors、/var/lib/…、/var/log/…、加 logrotate
sudo -e /opt/taichung-microsensors/.env              # 首次才需要；之後更新不會覆蓋
sudo logrotate -d /etc/logrotate.d/pulse-collectors  # 驗證 logrotate 設定
```

### 2. 環境變數（只列名稱；值由站主填，範本見 `.env.example`）

| 名稱 | 說明 |
|---|---|
| `SUPABASE_ENABLED` | 設 `true`（**必填**，漏了只會寫本地、不寫 DB、不回報 collector_status）|
| `SUPABASE_DB_URL` | 與其他 VM app 相同的連線字串；值含 `&`、`#` 要加單引號 |
| `SUPABASE_POOL_MIN`、`SUPABASE_POOL_MAX` | 一次性 process，`1`／`2` |
| `S3_BUCKET`、`S3_REGION`、`S3_ACCESS_KEY`、`S3_SECRET_KEY` | 歸檔用，與其他 VM app 同一組 |
| `DATA_DIR` | `/var/lib/taichung-microsensors/data` |
| `ARCHIVE_RETENTION_DAYS` | 本地保留天數，建議 `3` |
| `INSTANCE_NAME` | `hicloud-vm`（**必填**：歸檔另存 `YYYY-MM-DD.hicloud-vm.tar.gz` 不覆蓋 pulse-host 同日檔）|
| `TELEGRAM_BOT_TOKEN`、`TELEGRAM_CHAT_ID`、`SLACK_*` | 選填 |
| `TAICHUNG_MICROSENSORS_MAX_AGE_MIN`、`TAICHUNG_MICROSENSORS_PM25_OUTLIER` | 選填，沿用 pulse-host 現值則不必設（預設 60／500）|
| `TAICHUNG_VM_MIN_MEM_AVAILABLE_MB`、`TAICHUNG_VM_MEM_MAX_MB`、`TAICHUNG_VM_MEM_MODE` | 選填，預設 150／200／systemd |

### 3. 驗證 → 裝 cron

```bash
tm() { sudo bash -c 'cd /opt/taichung-microsensors && set -a && . ./.env && set +a && python3 taichung_microsensors_run.py "$@"' _ "$@"; }
tm --dry-check                  # import、實例化、印 interval／due／MemAvailable；不連 DB、不碰 S3
curl -sS -o /dev/null -w '%{http_code} %{time_total} %{size_download}\n' 'https://newdatacenter.taichung.gov.tw/api/v1/no-auth/resource.download?rid=5a16b622-95ca-4e80-9d9f-e62a42962f4e'   # 預期 200
tm taichung_microsensors        # 手動跑一次（會真的寫 DB）；exit 0 才往下
sudo bash /opt/taichung-microsensors/setup_cron.sh   # 先備份 crontab 到 /root/crontab.bak.<時間>
```

### 4. pulse-host 關掉這 1 支（cron 裝好、VM 第一輪成功後才做）

在 pulse-host 的 collector 環境設定把 `TAICHUNG_MICROSENSORS_ENABLED` 設為 `false`，重新部署 collector（本 PR 不改任何
部署中的環境檔）。順序不能反；兩邊都開的幾分鐘只是重複寫入（去重行為以 `storage/supabase_writer.py` 對 `micro_sensor_readings` 的寫法為準，部署前可再確認）。
**注意**：`air_quality_microsensors`（LASS，同一張表、`source='lass_airbox'`）不在這次搬遷範圍，留在 pulse-host。

### 5. 部署後確認（唯讀）

- `metadata.collector_status`：`taichung_microsensors` 的 `last_success_at` 更新、`consecutive_errors = 0`。
- `live.micro_sensor_readings` 的 `source='taichung'` 約每 10 分鐘有新 `observed_at`（上游若凍結則 collector 記 `upstream_stale`，屬預期）。
- `/var/log/taichung-microsensors/collect.log` 每 10 分鐘一行 `[INFO] taichung_microsensors: ok`，沒有 `記憶體不足`。
- 隔天 03:39 後看 `/var/log/taichung-microsensors/archive.log` 與 S3 `taichung_microsensors/archives/` 有前一天的 tar.gz。
- 隔天 07:00 的 VM 健康報告出現 `taichung_microsensors`、沒有紅燈。
- 新目標與記憶體指標（`mem avail`、MemAvailable／swap／PSI 告警）要 **重新部署 `external/_shared/health_report.py` 到 VM**（`/opt/external-health/`，見 `external/_shared/README.md`）；日報那行的 `mem avail` 要 pulse-host 的 daily_report 重新部署後才看得到。VM 若用 `EXTERNAL_VM_HEALTH_CONFIG` 自訂 yaml，新 target 不會自動出現，要手動加。

## 回滾

1. VM：`sudo crontab -e` 刪掉 `# ─── taichung-microsensors cron BEGIN ───` 到 `END` 整段（`/opt/taichung-microsensors` 可留著）。
2. pulse-host：把 `TAICHUNG_MICROSENSORS_ENABLED` 設回 `true`（只在臺中市平台對 pulse-host 恢復可連時才有意義）。
