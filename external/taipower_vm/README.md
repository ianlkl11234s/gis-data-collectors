# taipower on HiCloud VM（台電開放資料 3 個 collector）

> VM 位址與登入帳號不放在公開 repo：`<VM_HOST>`、`<帳號>` 見私人筆記。

## 為什麼在 VM

2026-11-27 約 09:1x UTC 起，`service.taipower.com.tw` 對 pulse-host（Akamai Linode 東京）一律 `Read timed out`（30s），
3 支台電 collector 連續失敗、對應 `live.*` 表停更。2026-11-30 在台灣 IP 實測 3 個端點都回 200、內容正常
→ 判斷擋境外 IP（與 `data.moa.gov.tw`、`od.cdc.gov.tw` 同型），搬到 HiCloud VM（台灣 IP）。

| collector | 主 repo 模組 | 端點（`service.taipower.com.tw/data/opendata/apply/file/…`） | interval | 寫入 |
|---|---|---|---|---|
| `power_taipower` | `collectors/power_taipower.py` | `d006020/001.json`、`d006001/001.json`、`d006019/001.csv` | 10 分 | `live.power_system_status`、`live.power_generation_unit`、`live.power_region_demand` |
| `nuclear_radiation` | `collectors/nuclear_radiation.py` | `d525001/001.csv` | 15 分 | `live.nuclear_radiation_measurements`、`live.nuclear_radiation_stations` |
| `lightning_events` | `collectors/lightning_events.py` | `d546005/001.csv` | 30 分 | `live.lightning_events`（`source='taipower'`）|

`lightning_events` 上游自 2026-07-10 起只回標題行，每輪 0 筆是預期（writer 仍回報成功心跳）。

## 做法：照 moa_opendata_vm，不重寫

和 [`external/moa_opendata_vm/`](../moa_opendata_vm/README.md) 相同：把主 repo 程式原樣帶上 VM，`taipower_run.py`
import 真正的 collector class 呼叫 `BaseCollector.run()`，LocalStorage、`SupabaseWriter`、`metadata.collector_status`
心跳、run ledger、S3 歸檔都與 pulse-host **同一份程式**。改 collector 邏輯只改主 repo，重新打包部署即可。
runner 細節（空殼 package、子行程、flock、buffer flush、fail-closed、已知的 Telegram 告警差異）見 moa README。

獨立成一個 app，**不併進 moa runner**：moa 每天 00:53 一輪可能持有 lock 近一小時，會擋住這裡每 10 分鐘的收集。

| 項目 | 值 |
|---|---|
| 程式 | `/opt/taipower/` |
| 資料 | `/var/lib/taipower/data/<collector>/YYYY/MM/DD/…`；state 與 lock 在 `/var/lib/taipower/state/` |
| 日誌 | `/var/log/taipower/{collect,archive}.log` |
| 額外依賴 | 無（VM 既有的 `requests`、`psycopg2`、`boto3`）|

## 排程與到期判斷

| cron（Asia/Taipei） | 動作 |
|---|---|
| `1-59/5 * * * *` | `--all-due`：依本地 state 跑到期的 collector（power 10 分、nuclear 15 分、lightning 30 分；elapsed ≥ interval × 0.9 即到期）|
| `29 3 * * *` | `--archive`：`tasks/archive.py`，前一天以前的日期目錄 → `s3://…/<collector>/archives/YYYY-MM-DD.tar.gz`，receipt 驗證後刪除超過 `ARCHIVE_RETENTION_DAYS` 的本地目錄 |

- 子行程上限 `TAIPOWER_CHILD_TIMEOUT_SEC`（預設 120s），整輪外層 `timeout 280`（短於 5 分鐘）＋`nice -n 10`。
- 歸檔子行程上限 `TAIPOWER_ARCHIVE_TIMEOUT_SEC`（預設 600s），cron 外層 `timeout 900`；不再共用收集的 120s（2026-12-12～12-15 曾連 4 晚逾時）。
- 分鐘 :01／:06／…／:56 避開 ship（:00）、isohe（:x8）、immigration（:07）、:13、:27；fire119 每分鐘都跑，避不開但本 runner 每輪只有 1～5 個小請求。
- 歸檔與收集共用 lock；歸檔那幾分鐘的收集輪次會 exit 3 跳過，下一輪補跑。

## 部署（站主執行）

### 1. 打包、上傳、安裝

```bash
# 操作者電腦，repo 根目錄（已合併的乾淨 checkout）
bash external/taipower_vm/deploy.sh /tmp          # 印出 tarball 路徑與下列指令
scp /tmp/taipower-<rev>.tar.gz <帳號>@<VM_HOST>:/tmp/taipower.tar.gz

# VM
sudo tar -xzf /tmp/taipower.tar.gz -C /tmp
sudo bash /tmp/taipower/setup_vm.sh                # 建 /opt/taipower、/var/lib/taipower、/var/log/taipower
sudo -e /opt/taipower/.env                         # 首次才需要；之後更新不會覆蓋
```

### 2. 環境變數（只列名稱；值由站主填）

範本見 `.env.example`。

| 名稱 | 說明 |
|---|---|
| `SUPABASE_ENABLED` | 設 `true`（**必填**，漏了只會寫本地、不寫 DB、不回報 collector_status）|
| `SUPABASE_DB_URL` | 與其他 VM app 相同的連線字串；值含 `&`、`#` 要加單引號 |
| `SUPABASE_POOL_MIN`、`SUPABASE_POOL_MAX` | 一次性 process，`1`／`2` |
| `S3_BUCKET`、`S3_REGION`、`S3_ACCESS_KEY`、`S3_SECRET_KEY` | 歸檔用，與其他 VM app 同一組 |
| `DATA_DIR` | `/var/lib/taipower/data` |
| `ARCHIVE_RETENTION_DAYS` | 本地保留天數，建議 `3` |
| `INSTANCE_NAME` | `hicloud-vm`（**必填**：搬遷當天 pulse-host 若也有同日檔，歸檔會另存 `YYYY-MM-DD.hicloud-vm.tar.gz` 而不覆蓋）|
| `TELEGRAM_BOT_TOKEN`、`TELEGRAM_CHAT_ID` | 選填 |

### 3. 驗證 → 裝 cron

```bash
tp() { sudo bash -c 'cd /opt/taipower && set -a && . ./.env && set +a && python3 taipower_run.py "$@"' _ "$@"; }
tp --dry-check                  # import、實例化、印 interval／due；不連 DB、不碰 S3
curl -sS -o /dev/null -w '%{http_code} %{time_total}\n' 'https://service.taipower.com.tw/data/opendata/apply/file/d006020/001.json'
tp power_taipower               # 手動跑一次（會真的寫 DB）；exit 0 才往下
tp nuclear_radiation
tp lightning_events             # 上游空檔，0 筆、exit 0 是正常
sudo bash /opt/taipower/setup_cron.sh
```

logrotate：把 `/var/log/taipower/*.log` 加進 `/etc/logrotate.d/pulse-collectors` 第一段（見 `_vm_template/logrotate.example`），`sudo logrotate -d /etc/logrotate.d/pulse-collectors` 驗證。

### 4. pulse-host 關掉這 3 支（cron 裝好、VM 第一輪成功後才做）

在 pulse-host 的 collector 環境設定把下面 3 個設為 `false`，重建 collector 容器：

`POWER_TAIPOWER_ENABLED`、`NUCLEAR_RADIATION_ENABLED`、`LIGHTNING_EVENTS_ENABLED`

順序不能反：先關 pulse-host 會多一段空窗；兩邊都開的幾分鐘無害（寫入都是 ON CONFLICT 去重），
但 pulse-host 那邊的逾時失敗會繼續刷 `collector_status`，所以 VM 驗證後就要關。

### 5. 部署後確認（唯讀）

- `metadata.collector_status` 這 3 支 `last_success_at` 更新、`consecutive_errors = 0`。
- `live.power_system_status` 每 10 分一筆新資料；`live.nuclear_radiation_measurements` 有新 `observed_at`。
- 隔天 03:29 後看 `/var/log/taipower/archive.log` 與 S3 `<collector>/archives/` 有前一天的 tar.gz。
- 隔天 07:00 的 VM 健康報告（`external/_shared/health_report.py`）出現 `taipower` 三支、沒有紅燈。

## 回滾

1. VM：`crontab -e` 刪掉 `# ─── taipower cron BEGIN ───` 到 `END` 整段（`/opt/taipower` 可留著）。
2. pulse-host：把上面 3 個 `*_ENABLED` 設回 `true`（只在台電對 pulse-host 恢復可連時才有意義）。
