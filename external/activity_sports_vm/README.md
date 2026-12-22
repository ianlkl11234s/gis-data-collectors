# activity-sports on HiCloud VM（運動賽事每日收集＋待查地點每週通知）

> VM 位址與登入帳號不放在公開 repo：`<VM_HOST>`、`<帳號>` 見私人筆記。
> 狀態：2026-12-17 站主同意後部署（analytics `c85662bb2a0027ec6a25982fa274977135301636`，PR #626 合併點），cron 已裝。
> 12-17 第二輪：daily 改 05:13、週一 09:00 字典備份 S3＋待查通知、Mac 每週一 10:30 拉回字典、登記健康報告。
> 週報 Slack：頻道 `pulse-活動收集`（ID `C0CU2R52JBS`，寫在 activity.conf）；token 由站主 12-17 用 push_slack_token.sh 推上 VM，測試訊息 ok。

## 是什麼

程式在 taipei-gis-analytics（不在本 repo）：`pipelines/activity/sports_events/`（每日管線）、`src/activity_sourcing/`（地點字典）、
`pipelines/activity/notify_pending_slack.py`（待查通知）。本目錄只放 VM 的打包、安裝、排程與包裝腳本；改程式在 analytics 改，再用新 SHA 重新打包。

| 來源 | 網域 | 2026-12-17 從 VM 實打（GET 一頁） |
|---|---|---|
| tpm 跑者廣場 | `www.taipeimarathon.org.tw` | 200，6.9 秒（2027 年頁面回 500＝尚未開放，程式已處理）|
| biji 運動筆記 | `running.biji.co` | 200，1.6 秒 |
| irunner | `irunner.biji.co` | 200，0.4 秒 |
| ctyeh | `ctyeh.com` | 200，0.8 秒 |
| tourism 觀光署活動檔 | `media.taiwan.net.tw` | 200，0.2 秒 |
| isports i運動 API | `isports.sa.gov.tw` | 200，0.2 秒 |
| Nominatim（新地點才打）| `nominatim.openstreetmap.org` | 200，0.9 秒 |

六個來源從 VM 都打得通，全部啟用（`ACTIVITY_SOURCES` 留空）。analytics 的 `preflight_sources.sh` 可在 VM 上重驗。
VM 版一律 `--skip-offline-address`（不載入 tw-address-geocoder 的 455k 快取，那要約 600 MB），不打 Google（Google 批次留在 Mac 由站主執行）。

## 路徑

| 項目 | 位置 |
|---|---|
| 程式 | `/opt/activity-sports/{pipelines,src}`（每次部署整包替換）、`vendor/`（shapely）、`run_activity_sports.sh`、`REVISION` |
| 資料 | `/var/lib/activity-sports/data`（`/opt/activity-sports/data` 是 symlink）：`gazetteer/places.sqlite`、`intermediate/activity/sports_events/`（狀態檔、`snapshot_latest.json`、`snapshots/`）、`raw/activity/sports_events/<日期>/`、兩個靜態輸入檔、`p1_routes/`（路線輸入，見下）|
| 輸出 | `/var/lib/activity-sports/output/activity/sports_events/`（`latest.geojson`、`venues_latest.geojson`、`routes_latest.geojson` 等；`/opt/activity-sports/output` 是 symlink）|
| 日誌 | `/var/log/activity-sports/{daily,weekly}.log`；logrotate 自己一份 `/etc/logrotate.d/activity-sports`（weekly、5 MB 提前輪替、留 8 份）|
| 鎖 | `/var/lib/activity-sports/state/run.lock`（daily、weekly 共用）|

依賴：系統 python3（3.10）＋系統 numpy 2.2.6＋**shapely 2.1.2 裝在 `/opt/activity-sports/vendor/`**（`pip3 --target --no-deps --only-binary`，
約 11 MB，不動系統套件）。縣市界落點檢查要用 shapely，沒有它管線遇到有縣市的座標會 ImportError 中止。pyproj 只有匯入 TGOS 結果時用，VM 不需要。

## 排程與防護

| cron（Asia/Taipei） | 動作 |
|---|---|
| `13 5 * * *` | `run_activity_sports.sh daily`：每日管線；成功才接著跑 `routes.py` 產 `routes_latest.geojson`；最後清理本地保留期限 |
| `0 9 * * 1` | `run_activity_sports.sh weekly`：① 地點字典備份到 S3 ② 待查通知（頻道與 token 都有值才送 Slack，否則只寫 log）|

crontab 區塊不加 `SHELL`／`PATH` 行，包裝腳本全用絕對路徑。

為什麼是 05:13（2026-12-17 依 crontab 與各 log 的實際起訖）：00:53 moa（約 1 分鐘）、01:17–01:33 motc20、03:00–03:45 各 app 歸檔、
週一 04:30 pulse-detect、06:11–08:40 freeway tdcs 下載。07:00 健康報告的 MemAvailable 近幾天是 239–285 MB，正是 tdcs 期間；
沒有大工作時量到 340–394 MB（01:08、01:18、09:30、10:2x）。05:13 在歸檔之後、tdcs 之前，且完成需 2–6 分鐘，一定在 06:11 前結束。
VM 沒有記憶體時序紀錄（無 sysstat），所以 daily 每輪開頭把 MemAvailable 寫進 log（`daily 啟動時 MemAvailable N MB`），
累積一兩週後可再確認；門檻維持 250 MB。

**集會與活動（gatherings，2026-12-22 起）**：`34 5,16 * * *`，程式在 analytics `pipelines/activity/public_gatherings/`，與運動賽事共用地點字典和同一把鎖。
收集成功才跑 `publish_gatherings.py`：完整清單歸檔 S3 `activity-sports/public_gatherings/activities_YYYYMMDD.json.gz`（同日覆寫），
再寫 R2 `live/tw/public_gatherings/latest.json`（監看模式）與 `layer.geojson`（地圖圖層）。R2 金鑰用 `pulse-secret-run vm-env-sync --src tw-live-snapshots --dst activity-sports --keys …` 同步。

| 防護 | 做法 |
|---|---|
| 單例 | `flock -n`，搶不到 exit 3 並寫 WARNING |
| 記憶體門檻 | daily 啟動讀 `/proc/meminfo`：MemAvailable < `ACTIVITY_VM_MIN_MEM_AVAILABLE_MB`（預設 250）就跳過本輪，exit 4 |
| 記憶體上限 | `systemd-run --scope -p MemoryMax=250M -p MemorySwapMax=0`（`ACTIVITY_VM_MEM_MAX_MB`）|
| 逾時 | daily `timeout -k 60 1800`、routes `300`（`ACTIVITY_ROUTES_TIMEOUT_SEC`）、backup `600`、weekly 通知 `300`（都帶 `-k 60`）|
| 低優先 | `nice -n 10`、`ionice -c3` |
| 日誌 | 每步一行 `<daily／routes／backup／weekly>: ok（N 秒）` 或 `…: FAILED rc=…`；健康報告看這幾行 |
| 本地保留 | 原始快照 `raw/<日期>/` 14 天、每日 diff 快照 `snapshots/` 180 天、output 逐日檔（`changes_／review_／run_report_／venue_*_<日期>`）90 天；`latest*`、狀態檔、字典不刪。以上可用環境檔覆寫 |

S3 只放地點字典的每週備份（見「地點字典同步」）；原始快照與輸出不上 S3。

### 路線檔（routes）

daily 成功（rc=0）後接著跑 `pipelines/activity/sports_events/routes.py --p1-dir /opt/activity-sports/data/p1_routes`，把 P1 路線對到當天 `latest.geojson` 的活動，寫 `routes_latest.geojson`。

- routes 的成敗只寫 log，**不改 daily 的結束碼**：`routes: ok`、`[ERROR] routes: FAILED rc=…`，rc=3（檔案已寫出，但有 P1 路線對不上活動）寫 `[WARNING] routes: ok，但有路線對不上活動`。健康報告的 `activity_sports_daily` 只看 `daily:` 行，路線失敗不會讓它變黃紅；要追路線請看 daily.log。
- 輸入 `data/p1_routes/` 是手動放的四個檔（`events_2026_geo.csv`、`routes_2026.geojson`、`routes_2026_mymaps.geojson`、`routes_2026_progress.csv`，來源是 analytics P1 的 `output/sports_events/`），部署不會覆寫；P1 更新時手動 scp 覆蓋。缺 `events_2026_geo.csv` 時跳過並寫 `[WARNING] routes：缺 …`。

## 資源預算（實測）

| 環境 | 峰值 RSS | 牆鐘 |
|---|---|---|
| macOS 本機 Python 3.10.16＋shapely 2.1.2，`--skip-offline-address`，2026-12-17 | 195 MB（`/usr/bin/time -l` maxrss）| 334 秒（HTTP 251 次）|
| HiCloud VM（經包裝腳本、MemoryMax 250M），2026-12-17 01:19 手動跑 | **134.8 MB**（`/usr/bin/time -v`）| 332 秒 |
| HiCloud VM weekly（只印）| 23 MB | 0.6 秒 |

VM 部署前 MemAvailable 394／348 MB（兩次量），手動跑期間最低 293 MB，跑完 313–370 MB。
12-17 06:30 第一次由 cron 跑：ok，131 秒（biji 狀態已接續，比首跑快）。磁碟：程式＋vendor 約 11 MB、資料約 50 MB，
之後每天約 0.9 MB（raw 0.7 MB 留 14 天、snapshot 0.15 MB、output 0.3 MB）。

## 部署

### 首次

```bash
# 操作者電腦（本 repo 根目錄或 worktree）
bash external/activity_sports_vm/deploy.sh <analytics 40 碼 SHA> /tmp
bash external/activity_sports_vm/pack_seed.sh <analytics 有資料的 checkout／worktree> /tmp   # 字典、狀態檔、縣市界、內政部地名；來源只讀
scp /tmp/activity-sports-<sha9>.tar.gz <帳號>@<VM_HOST>:/tmp/activity-sports.tar.gz
scp /tmp/activity-sports-seed-<日期>.tar.gz <帳號>@<VM_HOST>:/tmp/activity-sports-seed.tar.gz

# VM
rm -rf /tmp/activity-sports /tmp/activity-sports-seed
tar -xzf /tmp/activity-sports.tar.gz -C /tmp && tar -xzf /tmp/activity-sports-seed.tar.gz -C /tmp
bash /tmp/activity-sports/setup_vm.sh      # 逐檔 sha256 比對、裝程式與 vendor、只放 VM 還沒有的種子、logrotate、環境檔範本、activity.conf
```

種子讓 VM 從 Mac 的現況接續：第一次跑的 diff 只有真正新增（2026-12-17 為 11 筆），不會把 1,069 場當新增。
`changed` 會有約 930 筆，幾乎全是 `status_evidence` 裡的「今天 YYYY-MM-DD」日期字串每天變；analytics PR #634 修正後
（比對時忽略這段日期）同一組資料是 changed 2 筆。PR 合併後用新 SHA 重新打包。

### 驗證 → 裝 cron

```bash
/usr/bin/time -v /opt/activity-sports/run_activity_sports.sh daily     # 約 5–6 分鐘；看 daily.log 最後一行 ok
cat /var/lib/activity-sports/output/activity/sports_events/run_report_$(date +%F).json | head -40   # activities、diff、errors
/opt/activity-sports/run_activity_sports.sh weekly                      # 頻道未設＝只印到 weekly.log，不記通知時間
ACTIVITY_CRON_BACKUP=/root/crontab.bak_<日期>_activity bash /opt/activity-sports/setup_cron.sh
diff /root/crontab.bak_<日期>_activity <(crontab -l)                    # 只應多出 activity-sports 區塊
```

### 更新程式

照「首次」打包新 SHA，不必傳種子（`setup_vm.sh` 不會覆蓋既有字典與狀態檔）。`REVISION` 記 analytics 與本 repo 的版本。

### 回滾

- 停排程：`crontab /root/crontab.bak_<日期>_activity`（還原部署前 crontab），或刪掉 `activity-sports cron BEGIN/END` 區塊。
- 換回舊版程式：用舊 SHA 重跑 `deploy.sh`＋`setup_vm.sh`。
- 完全移除：停排程後 `rm -rf /opt/activity-sports /var/lib/activity-sports /var/log/activity-sports /etc/logrotate.d/activity-sports`
  （先把要留的 `places.sqlite` 與 output 拉回 Mac）。不影響其他 app。

## Slack（週報）

| 設定 | 位置 | 說明 |
|---|---|---|
| `SLACK_BOT_TOKEN` | 環境檔 `/opt/activity-sports/.env`（chmod 600）| bot token；空白＝不發 |
| `ACTIVITY_SLACK_CHANNEL` | `/opt/activity-sports/activity.conf`（非祕密，部署不覆蓋）| 頻道 **ID**；空白＝不發 |
| `S3_*` | 環境檔 | 字典備份用，`pulse-secret-run vm-env-sync --src er-hospital` 同步 |
| `ACTIVITY_SOURCES` | 環境檔 | 選填，只跑部分來源 |

activity.conf 在環境檔之後載入，所以環境檔裡就算有空白的 `ACTIVITY_SLACK_CHANNEL=`，也以 activity.conf 為準。
頻道與 token 都有值時包裝腳本才帶 `--send --mark-notified`，並以 `SLACK_CHANNEL_DAILY=$ACTIVITY_SLACK_CHANNEL` 傳給 analytics 的通知腳本；
任何地方原有的 `SLACK_CHANNEL_DAILY` 都會先被清掉，不會誤發到日報頻道。未啟用時 log 裡 `[dry-run] … 會送到頻道 pulse-日報` 那行是
通知腳本的預設文字，實際不會發送。

token 放法：VM 上沒有任何 app 有 `SLACK_BOT_TOKEN`（12-17 用 vm-env-sync 試過 11 個 app 都沒有），所以由站主在 Mac 跑
`bash external/activity_sports_vm/push_slack_token.sh`（依序找本機幾個 repo 的環境檔，都沒有就讀剪貼簿；值只走 ssh 標準輸入，不印）。之後：

```bash
/opt/activity-sports/run_activity_sports.sh slack-lookup pulse-活動收集   # 印頻道 ID（需 channels:read；目前 bot 沒有此權限會回 missing_scope）
# 沒有 channels:read 時：先把 ACTIVITY_SLACK_CHANNEL 設成頻道名跑 slack-test，回應裡的 channel= 就是 ID，再改回 ID
sed -i -E 's/^ACTIVITY_SLACK_CHANNEL=.*/ACTIVITY_SLACK_CHANNEL=<頻道 ID>/' /opt/activity-sports/activity.conf
/opt/activity-sports/run_activity_sports.sh slack-test                   # 測試訊息：說明一行＋待查摘要，不記通知時間
```

## 地點字典同步（VM 為正本）

| 時間 | 誰 | 做什麼 |
|---|---|---|
| 每天 05:13 | VM daily | 更新 `/var/lib/activity-sports/data/gazetteer/places.sqlite` |
| 每週一 09:00 | VM weekly ① | sqlite backup API 取快照 → integrity_check → 上傳 `s3://<S3_BUCKET>/activity-sports/gazetteer/places_YYYYMMDD.sqlite` 與 `places_latest.sqlite`（metadata 帶 sha256、列數、快照時間）→ 逐份讀回比對大小與 sha256 |
| 每週一 10:30 | Mac launchd `com.gis.activity_gazetteer_pull` | `pulse-secret-run activity-gazetteer-pull`：下載 latest、比 sha256、integrity_check，舊檔備份成 `places.sqlite.bak_<時間>` 再覆蓋 analytics 主 checkout 的 `data/gazetteer/places.sqlite`；同一版就不動 |

plist 原始檔在本目錄 `com.gis.activity_gazetteer_pull.plist`（安裝與移除指令寫在檔頭）；log 在 `~/Library/Logs/gis-activity-gazetteer-pull.log`。

### 送 Google 之後推回 VM（手動）

VM 每天只在 05:13 寫字典，所以整個流程要在同一天 05:20 之後到隔天 05:13 之前做完，否則 VM 當天新增的地點會被蓋掉。

1. VM：`/opt/activity-sports/run_activity_sports.sh backup`（拿最新快照）；Mac：`pulse-secret-run activity-gazetteer-pull`。
2. Mac（analytics 主 checkout）：照週報的 export-pending → Google 批次（站主 `!` 執行）→ import-results。
3. 推回前確認 VM 字典在步驟 1 之後沒被改過：VM 上 `stat -c %y /var/lib/activity-sports/data/gazetteer/places.sqlite` 早於步驟 1 的備份時間。
4. 推回：`scp data/gazetteer/places.sqlite <帳號>@<VM_HOST>:/tmp/places.sqlite.new`，VM 上：
   ```bash
   cd /var/lib/activity-sports/data/gazetteer && cp places.sqlite places.sqlite.bak_$(date +%Y%m%d%H%M) \
     && flock /var/lib/activity-sports/state/run.lock install -m 644 /tmp/places.sqlite.new places.sqlite \
     && /opt/activity-sports/run_activity_sports.sh backup
   ```
   最後那次 backup 讓 S3 latest 與 VM 一致；VM 上的 `.bak_*` 確認沒問題後手動刪。

## 部署後確認

- 每天 05:13 後 `/var/log/activity-sports/daily.log` 有一行 `daily: ok`，接著一行 `routes: ok`，沒有 `記憶體不足`、`FAILED`。
- `run_report_<日期>.json` 的 `errors` 為空、`activities.total_current` 與前一天相近、`diff.disappeared_needs_review` 不暴增。
- VM 健康報告（`external/_shared/health_report.py`）登記三個 target：
  - `activity_sports_daily`：看 48 小時；24 小時內有 `daily: FAILED`、`記憶體不足`、`上一輪還在跑` → 黃燈；超過 2880 分鐘（2 天）沒有 `daily: ok` → 紅燈。
  - `activity_sports_gazetteer_backup`：看 8 天；超過 11520 分鐘沒有 `backup: ok` → 紅燈，`backup: FAILED` → 黃燈。
  - `activity_sports_weekly_notify`：看 8 天；超過 11520 分鐘沒有 `weekly: ok` → 紅燈，`weekly: FAILED`（例如 Slack token 失效）或 `weekly：上一輪還在跑` → 黃燈。備份成功不代表通知成功，所以分開看。
  - 要 **把新版 health_report.py 換上 VM**（`/opt/external-health/`，先 `.bak_<日期>`；不要跑 setup_health.sh，它會重複加 cron）才生效。
