# wra on HiCloud VM（經濟部水利署 5 個 collector）

> VM 位址與登入帳號不放在公開 repo：`<VM_HOST>`、`<帳號>` 見私人筆記。

## 為什麼在 VM

2026-11-27 約 10–11 UTC 起，水利署 `opendata.wra.gov.tw` 對 pulse-host（Akamai Linode 東京）回
`200 text/html`、約 246 bytes、標題「Request Rejected」（F5 的擋 IP 頁），collector 解析 JSON 失敗（`Expecting value`）；
`www.wra.gov.tw`（水情燈號頁）同時失效。2026-11-30 台灣 IP 實測 5 支用到的端點都回正常資料 → 擋 pulse-host IP，搬到 HiCloud VM。

同屬水利署的 `iot.wra.gov.tw` 系列（`iot_wra`、`uswg_realtime`、`precipitation_raster`）沒有被擋，**留在 pulse-host**。

| collector | 主 repo 模組 | 來源 | 排程 | 寫入 |
|---|---|---|---|---|
| `river_water_level` | `collectors/river_water_level.py` | api/v2 `73c4c3de…`（data.gov.tw 25768）| `--all-due`，10 分 | `live.river_water_level` |
| `groundwater_level` | `collectors/groundwater_level.py` | api/v2 `58a7aa39…`（161082，一輪約 1MB）| `--all-due`，60 分 | `live.groundwater_level_readings` |
| `water_reservoir` | `collectors/water_reservoir.py` | api/v2 `2be9044c…`（45501）＋基本資料 `708a43b0…` | `--all-due`，60 分 | `live.reservoir_status`、`public.water_reservoirs` |
| `water_reservoir_daily_ops` | `collectors/water_reservoir_daily_ops.py` | api/v2 `51023e88…`（41568）| 每天 10:43、16:43 | `live.reservoir_daily_ops` |
| `wra_drought_alert` | `collectors/wra_drought_alert.py` | `www.wra.gov.tw/EarlyWarning.aspx`（HTML）| 每天 10:43、16:43 | `public.drought_alert_current`、`public.drought_alert_history` |

程式與 schema 都不改，資料、表、前端完全不變。

## 做法：與 taipower_vm 相同

和 [`external/taipower_vm/`](../taipower_vm/README.md)（源自 [`moa_opendata_vm`](../moa_opendata_vm/README.md)）一樣，
`wra_run.py` 直接 import 主 repo 的 collector class 呼叫 `BaseCollector.run()`。獨立一個 app（自己的 lock／state／cron），
不併進 taipower runner：地下水一輪較重，共用 lock 會讓台電 10 分鐘的輪次被跳過。

| 項目 | 值 |
|---|---|
| 程式 | `/opt/wra/` |
| 資料 | `/var/lib/wra/data/<collector>/YYYY/MM/DD/…`；state 與 lock 在 `/var/lib/wra/state/` |
| 日誌 | `/var/log/wra/{collect,archive}.log` |
| 額外依賴 | **`bs4`（beautifulsoup4）**，`wra_drought_alert` 解析 HTML 用；`setup_vm.sh` 缺了會補裝（台電沒有這項）|

## 排程

| cron（Asia/Taipei） | 動作 |
|---|---|
| `9-59/10 * * * *` | `--all-due`：river 10 分、groundwater／reservoir 60 分（elapsed ≥ interval × 0.9 即到期）|
| `43 10,16 * * *` | 指定名稱跑 `water_reservoir_daily_ops`、`wra_drought_alert`（不看 due；兩支寫入都去重）|
| `37 3 * * *` | `--archive`（`tasks/archive.py`）|

- 每日兩支不進 `--all-due`（runner 的 `NAMED_ONLY`）：0.9 倍到期判斷配 10 分 cron 會讓執行時刻每天提早約 2.4 小時。
- 分鐘全是奇數且非 x8，避開 waste、ship、isohe、immigration、:13、:27 與 taipower（:x1／:x6）。
- 子行程上限 `WRA_CHILD_TIMEOUT_SEC`（預設 240s），整輪外層 `timeout 540`＋`nice -n 10`。
- `water_reservoir` 的基本資料「每次程式啟動同步一次」，一次性 runner 等於每小時多抓一次約 32KB，可接受。
- `wra_drought_alert` 每輪先讀 DB 最新 `source_hash`，沒變就整批不寫（0 筆燈號也是正常結果）。

## 部署（站主執行）

### 1. 打包、上傳、安裝

```bash
# 操作者電腦，repo 根目錄（已合併的乾淨 checkout）
bash external/wra_vm/deploy.sh /tmp
scp /tmp/wra-<rev>.tar.gz <帳號>@<VM_HOST>:/tmp/wra.tar.gz

# VM
sudo tar -xzf /tmp/wra.tar.gz -C /tmp
sudo bash /tmp/wra/setup_vm.sh       # 建目錄、補裝 bs4；首次把 .env.example 複製成 /opt/wra/.env
```

### 2. 環境變數（只列名稱）

非機密值已在 `.env.example` 給預設值（`SUPABASE_ENABLED=true`、`SUPABASE_POOL_MIN`／`MAX`、`DATA_DIR`、
`ARCHIVE_RETENTION_DAYS`、`INSTANCE_NAME=hicloud-vm`），首次安裝會直接成為 `.env`。
機密值從同台 VM 的 moa-opendata 帶入（操作者電腦執行）：

```bash
pulse-secret-run vm-env-sync --src moa-opendata --dst wra \
  --keys SUPABASE_DB_URL,S3_ACCESS_KEY,S3_SECRET_KEY,S3_BUCKET,S3_REGION
```

選填：`TELEGRAM_BOT_TOKEN`、`TELEGRAM_CHAT_ID`。

### 3. 驗證 → 裝 cron

```bash
wr() { sudo bash -c 'cd /opt/wra && set -a && . ./.env && set +a && python3 wra_run.py "$@"' _ "$@"; }
wr --dry-check
curl -s 'https://opendata.wra.gov.tw/api/v2/73c4c3de-4045-4765-abeb-89f9f9cd5ff0?format=JSON' | head -c 120   # 要看到 JSON，不是 Request Rejected
wr river_water_level             # 手動各跑一次（會真的寫 DB）；exit 0 才往下
wr groundwater_level
wr water_reservoir
wr water_reservoir_daily_ops
wr wra_drought_alert             # 燈號沒變時整批不寫、exit 0 是正常
sudo bash /opt/wra/setup_cron.sh
```

logrotate：把 `/var/log/wra/*.log` 加進 `/etc/logrotate.d/pulse-collectors` 第一段，`sudo logrotate -d /etc/logrotate.d/pulse-collectors` 驗證。
VM 上的 `external-health/health_report.py` 要換成含 wra 的版本才會報這 5 支。

### 4. pulse-host 關掉這 5 支（VM 第一輪成功後）

pulse-host 的 collector 環境設定把下列設為 `false`，重建 collector 容器：

`RIVER_WATER_LEVEL_ENABLED`、`GROUNDWATER_LEVEL_ENABLED`、`WATER_RESERVOIR_ENABLED`、`WATER_RESERVOIR_DAILY_OPS_ENABLED`、`WRA_DROUGHT_ALERT_ENABLED`

### 5. 部署後確認（唯讀）

- `metadata.collector_status` 這 5 支 `last_success_at` 更新、`consecutive_errors = 0`。
- `live.river_water_level` 每 10 分有新資料；`live.reservoir_status`、`live.groundwater_level_readings` 每小時有新資料。
- 隔天 10:43 後 `live.reservoir_daily_ops` 有新日期；03:37 後 S3 `<collector>/archives/` 有前一天的 tar.gz。

## 回滾

1. VM：`crontab -e` 刪掉 `# ─── wra cron BEGIN ───` 到 `END` 整段。
2. pulse-host：上面 5 個 `*_ENABLED` 設回 `true`（只在水利署對 pulse-host 解除封鎖時才有意義）。
