# activity-sports on HiCloud VM（運動賽事每日收集＋待查地點每週通知）

> VM 位址與登入帳號不放在公開 repo：`<VM_HOST>`、`<帳號>` 見私人筆記。
> 狀態：2026-12-17 站主同意後部署（analytics `c85662bb2a0027ec6a25982fa274977135301636`，PR #626 合併點），cron 已裝。
> 週報 Slack 尚未啟用（頻道名與 token 待站主設定，見「Slack」）。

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
| 資料 | `/var/lib/activity-sports/data`（`/opt/activity-sports/data` 是 symlink）：`gazetteer/places.sqlite`、`intermediate/activity/sports_events/`（狀態檔、`snapshot_latest.json`、`snapshots/`）、`raw/activity/sports_events/<日期>/`、兩個靜態輸入檔 |
| 輸出 | `/var/lib/activity-sports/output/activity/sports_events/`（`latest.geojson` 等；`/opt/activity-sports/output` 是 symlink）|
| 日誌 | `/var/log/activity-sports/{daily,weekly}.log`；logrotate 自己一份 `/etc/logrotate.d/activity-sports`（weekly、5 MB 提前輪替、留 8 份）|
| 鎖 | `/var/lib/activity-sports/state/run.lock`（daily、weekly 共用）|

依賴：系統 python3（3.10）＋系統 numpy 2.2.6＋**shapely 2.1.2 裝在 `/opt/activity-sports/vendor/`**（`pip3 --target --no-deps --only-binary`，
約 11 MB，不動系統套件）。縣市界落點檢查要用 shapely，沒有它管線遇到有縣市的座標會 ImportError 中止。pyproj 只有匯入 TGOS 結果時用，VM 不需要。

## 排程與防護

| cron（Asia/Taipei） | 動作 |
|---|---|
| `30 6 * * *` | `run_activity_sports.sh daily`：每日管線，之後清理本地保留期限 |
| `0 9 * * 1` | `run_activity_sports.sh weekly`：待查通知；頻道與 token 都有值才送 Slack，否則只寫 log |

crontab 區塊不加 `SHELL`／`PATH` 行，包裝腳本全用絕對路徑。06:11 起 freeway-tisv 的 tdcs 下載會跑到約 08:40（網路為主），
06:30 與它重疊；本管線 CPU 很輕（本機實測 5.5 秒 CPU／334 秒牆鐘），記憶體有上限與門檻保護。

| 防護 | 做法 |
|---|---|
| 單例 | `flock -n`，搶不到 exit 3 並寫 WARNING |
| 記憶體門檻 | daily 啟動讀 `/proc/meminfo`：MemAvailable < `ACTIVITY_VM_MIN_MEM_AVAILABLE_MB`（預設 250）就跳過本輪，exit 4 |
| 記憶體上限 | `systemd-run --scope -p MemoryMax=250M -p MemorySwapMax=0`（`ACTIVITY_VM_MEM_MAX_MB`）|
| 逾時 | daily `timeout -k 60 1800`、weekly `timeout -k 30 300` |
| 低優先 | `nice -n 10`、daily 加 `ionice -c3` |
| 日誌 | 每輪一行 `daily: ok（N 秒）` 或 `daily: FAILED rc=…` |
| 本地保留 | 原始快照 `raw/<日期>/` 14 天、每日 diff 快照 `snapshots/` 180 天、output 逐日檔（`changes_／review_／run_report_／venue_*_<日期>`）90 天；`latest*`、狀態檔、字典不刪。以上可用環境檔覆寫 |

沒有 S3 歸檔（既有範本的 S3 是 collector 原始資料歸檔；本 app 不新增 S3 路徑）。

## 資源預算（實測）

| 環境 | 峰值 RSS | 牆鐘 |
|---|---|---|
| macOS 本機 Python 3.10.16＋shapely 2.1.2，`--skip-offline-address`，2026-12-17 | 195 MB（`/usr/bin/time -l` maxrss）| 334 秒（HTTP 251 次）|
| HiCloud VM（經包裝腳本、MemoryMax 250M），2026-12-17 01:19 手動跑 | **134.8 MB**（`/usr/bin/time -v`）| 332 秒 |
| HiCloud VM weekly（只印）| 23 MB | 0.6 秒 |

VM 部署前 MemAvailable 394／348 MB（兩次量），手動跑期間最低 293 MB，跑完 313–370 MB。
⚠ 近幾天 07:00 健康報告的 MemAvailable 是 239–285 MB（tdcs 下載期間），常低於門檻 250 MB，06:30 那輪可能被跳過
（`daily.log` 會有「記憶體不足」）。要調門檻（`ACTIVITY_VM_MIN_MEM_AVAILABLE_MB`）或改時段，由站主決定。磁碟：程式＋vendor 約 11 MB、資料約 50 MB，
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
bash /tmp/activity-sports/setup_vm.sh      # 逐檔 sha256 比對、裝程式與 vendor、只放 VM 還沒有的種子、logrotate、.env 範本
```

種子讓 VM 從 Mac 的現況接續：第一次跑的 diff 只有真正新增（2026-12-17 為 11 筆），不會把 1,069 場當新增。
`changed` 會有約 930 筆，幾乎全是 `status_evidence` 裡的「今天 YYYY-MM-DD」日期字串每天變（analytics 程式行為，與部署無關）。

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

| 環境檔 `/opt/activity-sports/.env`（chmod 600） | 說明 |
|---|---|
| `ACTIVITY_SLACK_CHANNEL` | 頻道名；空白＝不發 |
| `SLACK_BOT_TOKEN` | bot token；空白＝不發 |
| `ACTIVITY_SOURCES` | 選填，只跑部分來源 |

兩個都有值時包裝腳本才帶 `--send --mark-notified`，並以 `SLACK_CHANNEL_DAILY=$ACTIVITY_SLACK_CHANNEL` 傳給 analytics 的通知腳本；
任何地方原有的 `SLACK_CHANNEL_DAILY` 都會先被清掉，不會誤發到日報頻道。未啟用時 log 裡 `[dry-run] … 會送到頻道 pulse-日報` 那行是
通知腳本的預設文字，實際不會發送。`pulse-secret-run vm-env-sync` 的允許清單沒有 `SLACK_BOT_TOKEN`，token 由站主填入。

⚠ 週報裡「要送 Google」的指令是寫給 Mac 的 analytics 根目錄，但待查清單來自 **VM 的字典**。部署後 Mac 與 VM 各有一份
`places.sqlite` 各自演進；`import-results` 以 `places.id` 對列，把 VM 匯出的批次結果匯回 Mac 的字典（或反過來）可能對到別筆。
正本與回灌方式定案前，不要跨機器匯入。

## 部署後確認

- 每天 06:30 後 `/var/log/activity-sports/daily.log` 有一行 `daily: ok`，沒有 `記憶體不足`、`FAILED`。
- `run_report_<日期>.json` 的 `errors` 為空、`activities.total_current` 與前一天相近、`diff.disappeared_needs_review` 不暴增。
- VM 健康報告（`external/_shared/health_report.py`）目前沒有登記本 app；要納入新鮮度告警需另開 PR 並重新部署健康報告。
