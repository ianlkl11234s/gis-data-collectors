# er-hospital on HiCloud VM（健保署急診即時量能 1 個 collector）

> VM 位址與登入帳號不放在公開 repo：`<VM_HOST>`、`<帳號>` 見私人筆記。
> 狀態：2026-12-11 開 PR，**尚未部署**。部署與 pulse-host 停用都要站主同意。

## 為什麼在 VM

`info.nhi.gov.tw`（健保署）從 pulse-host（Akamai Linode，境外 IP）連線被重置（Connection reset）或逾時；
同一個端點從 HiCloud VM（台灣 IP）GET 正常 200 → 判斷擋境外 IP，搬到 VM。

| collector | 主 repo 模組 | 端點（`info.nhi.gov.tw/api/inae4000/inae4001s01/…`） | interval | 寫入 |
|---|---|---|---|---|
| `er_hospital_realtime` | `collectors/er_hospital_realtime.py` | `SQL0001`（縣市）、`SQL0003`（層級）、`SQL0002`（POST，縣市×層級逐一） | 15 分（`ER_HOSPITAL_REALTIME_INTERVAL`）| `live.er_hospital_status`（時序）、`live.er_hospital_current`（最新）|

S3 歸檔前綴維持 `er_hospital_realtime/archives/`（lifecycle 規則與備份稽核靠這個對）。來源整點更新。

## 做法：照 taipower_vm，不重寫

和 [`external/taipower_vm/`](../taipower_vm/README.md) 相同：主 repo 程式原樣帶上 VM，`er_hospital_run.py` import 真正的
collector class 呼叫 `BaseCollector.run()`；LocalStorage、`SupabaseWriter`、`metadata.collector_status` 心跳、run ledger、
S3 歸檔都與 pulse-host **同一份程式**，解析邏輯沒有分叉。改 collector 只改主 repo，重新打包部署。
與 taipower_vm 的差別：只有 1 支 collector，另外加了 cron 包裝（記憶體上限）與記憶體門檻。

| 項目 | 值 |
|---|---|
| 程式 | `/opt/er-hospital/` |
| 資料 | `/var/lib/er-hospital/data/er_hospital_realtime/YYYY/MM/DD/…`；state 與 lock 在 `/var/lib/er-hospital/state/` |
| 日誌 | `/var/log/er-hospital/{collect,archive}.log` |
| 額外依賴 | 無（VM 既有的 `requests`、`psycopg2`、`boto3`）|

## 排程與防護

| cron（Asia/Taipei） | 動作 |
|---|---|
| `2,17,32,47 * * * *` | `run_er_hospital.sh --all-due`（依本地 state 判斷到期；elapsed ≥ interval × 0.9）|
| `35 3 * * *` | `er_hospital_run.py --archive`：前一天以前的日期目錄 → `s3://…/er_hospital_realtime/archives/YYYY-MM-DD.tar.gz`，receipt 驗證後刪除超過 `ARCHIVE_RETENTION_DAYS` 的本地目錄 |

分鐘避開 VM 現有排程：ship `*/10`、isohe `:x8`、wra `:x9`、taipower `:01/:06/…`、immigration `:07`、tw-live `:27`、
road-excavation `:23／:53`；歸檔 03:35 避開 03:00/05/10/15/20/21/25/27/29/31/33/37/41。fire119（每分鐘）與 waste（`*/2`）
無法避開，:02／:32 與 waste 同分鐘（本 runner 很輕）。與 taichung-microsensors（`:05／:15／…`）也錯開。

| 防護 | 做法 |
|---|---|
| 單例 | runner 內非阻塞 flock（`/var/lib/er-hospital/state/run.lock`），搶不到 exit 3；歸檔與收集共用，歸檔期間的收集輪次跳過、下一輪補跑 |
| 逾時 | 子行程 `ER_HOSPITAL_VM_CHILD_TIMEOUT_SEC`（預設 240s）；cron 外層 `timeout -k 15 280`（< 15 分鐘）；歸檔外層 `timeout -k 60 900` |
| 低優先 | `nice -n 10`、`ionice -c3` |
| 記憶體上限 | `systemd-run --scope -p MemoryMax=200M -p MemorySwapMax=0`（`ER_HOSPITAL_VM_MEM_MAX_MB` 可改）；無 systemd 時記 WARNING 並不套上限，可改 `ER_HOSPITAL_VM_MEM_MODE=ulimit`／`off` |
| 記憶體門檻 | 每輪啟動讀 `/proc/meminfo`：MemAvailable < `ER_HOSPITAL_VM_MIN_MEM_AVAILABLE_MB`（預設 150）就跳過本輪、不更新 state、印 `[WARNING] 記憶體不足…`；不印 ok／FAILED，所以不算成功也不算失敗，連續跳過由 health_report 新鮮度告警（> 90 分鐘沒成功）抓到。讀不到 `/proc/meminfo` 時照跑 |
| fail closed | 子行程把 `require_db_write` 設為 True：沒有 Supabase writer 或寫入失敗都 exit 1、不更新 state，下一輪重試 |
| 日誌 | `/var/log/er-hospital/*.log` 由 `setup_vm.sh` 加進 `/etc/logrotate.d/pulse-collectors`（daily、rotate 30、compress、copytruncate）|
| 告警 | `external/_shared/health_report.py`：`DEFAULT_TARGETS`（15 分、90 分鐘沒成功告警）與 `ARCHIVE_TARGETS`（滯留）各一筆；NHI 憑證缺 SKI，不設 outbound HEAD 檢查（避免誤報）|

## 記憶體峰值

`python3 measure_peak.py`：合成資料（22 縣市 × 3 層級的 POST、約 60 家醫院，量級對齊 collector docstring）跑完整
`collector.run()`（抓取、解析、本機存檔）並載入 psycopg2／boto3。Linux 讀 `/proc/self/status` 的 `VmHWM`
（`ru_maxrss` 在 fork＋exec 的子行程會帶入父行程高水位，路徑與 road_excavation 的量法相同）。

| 環境 | 峰值 RSS |
|---|---|
| macOS 本機（Python 3.15，含 psycopg2／boto3，2026-12-11 實測） | **60.9 MB** |
| Linux（CI，ubuntu、Python 3.11，2026-12-11 PR #272 實測，VmHWM） | **48.4 MB**（含 psycopg2／boto3；`tests/test_er_taichung_vm.py::test_peak_rss_measurement_script` 的 warnings summary 可再看；> 130 MB 就失敗）|

實際一輪是「父 runner（不載入 psycopg2／boto3；macOS 實測約 23 MB）＋子行程」，MemoryMax 200 MB 約為峰值 3 倍以上。
部署後第一天再用 `ps`／health 看實際值；VM 上也可直接跑 `python3 /opt/er-hospital/measure_peak.py`。

## 部署（站主執行）

### 1. 打包、上傳、安裝

```bash
# 操作者電腦，repo 根目錄（已合併的乾淨 checkout）
bash external/er_hospital_vm/deploy.sh /tmp          # 印出 tarball 路徑與下列指令
scp /tmp/er-hospital-<rev>.tar.gz <帳號>@<VM_HOST>:/tmp/er-hospital.tar.gz

# VM
sudo tar -xzf /tmp/er-hospital.tar.gz -C /tmp
sudo bash /tmp/er-hospital/setup_vm.sh               # 建 /opt/er-hospital、/var/lib/er-hospital、/var/log/er-hospital、加 logrotate
sudo -e /opt/er-hospital/.env                        # 首次才需要；之後更新不會覆蓋
sudo logrotate -d /etc/logrotate.d/pulse-collectors  # 驗證 logrotate 設定
```

### 2. 環境變數（只列名稱；值由站主填，範本見 `.env.example`）

| 名稱 | 說明 |
|---|---|
| `SUPABASE_ENABLED` | 設 `true`（**必填**，漏了只會寫本地、不寫 DB、不回報 collector_status）|
| `SUPABASE_DB_URL` | 與其他 VM app 相同的連線字串；值含 `&`、`#` 要加單引號 |
| `SUPABASE_POOL_MIN`、`SUPABASE_POOL_MAX` | 一次性 process，`1`／`2` |
| `S3_BUCKET`、`S3_REGION`、`S3_ACCESS_KEY`、`S3_SECRET_KEY` | 歸檔用，與其他 VM app 同一組 |
| `DATA_DIR` | `/var/lib/er-hospital/data` |
| `ARCHIVE_RETENTION_DAYS` | 本地保留天數，建議 `3` |
| `INSTANCE_NAME` | `hicloud-vm`（**必填**：搬遷當天 pulse-host 若也有同日檔，歸檔會另存 `YYYY-MM-DD.hicloud-vm.tar.gz` 而不覆蓋）|
| `TELEGRAM_BOT_TOKEN`、`TELEGRAM_CHAT_ID`、`SLACK_*` | 選填 |
| `ER_HOSPITAL_VM_MIN_MEM_AVAILABLE_MB`、`ER_HOSPITAL_VM_MEM_MAX_MB`、`ER_HOSPITAL_VM_MEM_MODE` | 選填，預設 150／200／systemd |

### 3. 驗證 → 裝 cron

```bash
eh() { sudo bash -c 'cd /opt/er-hospital && set -a && . ./.env && set +a && python3 er_hospital_run.py "$@"' _ "$@"; }
eh --dry-check                  # import、實例化、印 interval／due／MemAvailable；不連 DB、不碰 S3
curl -sS -o /dev/null -k -w '%{http_code} %{time_total}\n' 'https://info.nhi.gov.tw/api/inae4000/inae4001s01/SQL0001'   # 預期 200（-k：NHI 憑證缺 SKI）
eh er_hospital_realtime         # 手動跑一次（會真的寫 DB）；exit 0 才往下
sudo bash /opt/er-hospital/setup_cron.sh              # 先備份 crontab 到 /root/crontab.bak.<時間>
```

### 4. pulse-host 關掉這 1 支（cron 裝好、VM 第一輪成功後才做）

在 pulse-host 的 collector 環境設定把 `ER_HOSPITAL_REALTIME_ENABLED` 設為 `false`，重新部署 collector（流程見
`docs/` 的 pulse-host 部署說明；本 PR 不改任何部署中的環境檔）。順序不能反：先關 pulse-host 會多一段空窗；兩邊都開的
幾分鐘無害（`er_hospital_status` 是 `UNIQUE(hosp_id, observed_at)` ON CONFLICT DO NOTHING，`current` 是 UPSERT）。

### 5. 部署後確認（唯讀）

- `metadata.collector_status`：`er_hospital_realtime` 的 `last_success_at` 更新、`consecutive_errors = 0`。
- `live.er_hospital_current` 的 `observed_at` 在整點更新；`live.er_hospital_status` 每小時有新列。
- `/var/log/er-hospital/collect.log` 每 15 分鐘一行 `[INFO] er_hospital_realtime: ok`，沒有 `記憶體不足`。
- 隔天 03:35 後看 `/var/log/er-hospital/archive.log` 與 S3 `er_hospital_realtime/archives/` 有前一天的 tar.gz。
- 隔天 07:00 的 VM 健康報告出現 `er_hospital_realtime`、沒有紅燈。
- 新目標與記憶體指標（`mem avail`、MemAvailable／swap／PSI 告警）要 **重新部署 `external/_shared/health_report.py` 到 VM**（`/opt/external-health/`，見 `external/_shared/README.md`）；日報那行的 `mem avail` 要 pulse-host 的 daily_report 重新部署後才看得到。VM 若用 `EXTERNAL_VM_HEALTH_CONFIG` 自訂 yaml，新 target 不會自動出現，要手動加。

## 回滾

1. VM：`sudo crontab -e` 刪掉 `# ─── er-hospital cron BEGIN ───` 到 `END` 整段（`/opt/er-hospital` 可留著）。
2. pulse-host：把 `ER_HOSPITAL_REALTIME_ENABLED` 設回 `true`（只在健保署對 pulse-host 恢復可連時才有意義）。
