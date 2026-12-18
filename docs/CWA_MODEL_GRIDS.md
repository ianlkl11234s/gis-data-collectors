# 氣象署模式格點存檔（cwa_model_grids）

氣象署公開 S3 的 `Model/` 只放**最新一輪**，下一輪發布就蓋掉同名檔，沒有歷史。map-atelier 的流線動畫（風場×氣溫、海流×水溫）需要連續多天，所以本收集器每天把兩份模式資料裁成台灣周邊、只留需要的變數，存成小檔**永久**放 S3。

- 程式：`collectors/global_climate/cwa_model_grids.py`（collector 名 `cwa_model_grids`，env 開關 `CWA_MODEL_GRIDS_ENABLED`，repo 預設 false）
- 測試：`tests/test_cwa_model_grids.py`（key 命名、冪等跳過、時段選擇、LCC 重採樣）
- 放哪（ADR-0026）：離線動畫用、不需即時查詢 → **只寫 S3**（永久正本），不寫 Supabase、不寫 R2。不需要 DB 資料表或 migration。

## 來源

bucket 根 `https://cwaopendata.s3.ap-northeast-1.amazonaws.com/`，公開、免金鑰；資料不需要台灣 IP。同一個 bucket 的 `cwa_marine_alerts` 已在 pulse-host 實證可連，所以放 pulse-host、不走 HiCloud VM（本資料集的 `Model/` 路徑本次只從本機實測，上線第一輪要看 log 確認）。

| 資料 | 檔案 | 說明 |
|---|---|---|
| WRF 3 km（M-A0064） | `Model/M-A0064-{FFF}.grb2`，FFF = 000, 006, …, 084（15 檔），每檔約 180 MB，無 .idx | Lambert（LoV 120°E、標準緯線 10／40°N、球面半徑 6371229 m），1158×673，3 km；同名 `.json` 的 `dataset.datasetInfo.InitialTime` 是這一輪初始時間（UTC，`YYYYMMDDHHmm`） |
| OCM 海流（M-B0071） | `Model/M-B0071-000.nc`，約 127 MB | NetCDF4，0.1°，**實際範圍 110–126E／7–36N**（161×291），time 97 個（`hours since <初始> UTC`，hour 0–96），變數 SST、UC、VC、SPD、DIR、SSH、SAL，陸地 NaN；一天一輪（init 00Z） |

### WRF 一天幾輪

**4 輪（00／06／12／18Z），相鄰兩輪間隔 6 小時。** 證據（2026-12-18 實測）：

1. 同一時刻 bucket 內同時有兩個初始時間：`+0／+6` 是 12-18 00Z，`+12…+84` 還是 12-17 18Z，兩輪相隔 6 小時（換檔進行中）。
2. 檔案 LastModified：12-17 18Z 輪的 +12…+84 在 12-17 23:04–23:58Z 寫入、12-18 00Z 輪的 +0 在 04:51Z、+6 在 05:03Z 寫入 → **每輪約在初始時間後 4 小時 51 分開始換檔、約 1 小時換完**，換檔批次相隔 6 小時。
3. map-atelier 的 `wind_parts` 快取抓過的初始時間是 12-17 00Z 與 12-17 18Z（只在那兩個時間點抓，所以只看過 00／18）。

⚠ **沒直接證實 06Z／12Z 這兩輪存在**（寫文件時只看得到 00Z、18Z 兩輪發布；06Z 輪要到 10:51Z 才會出現）。程式不依賴這點：每 3 小時輪詢，只存「`000.json` 現在的那一輪」；若實際只有 00Z／18Z 兩個初始時間，頭段會少 4 → 2 個／日，其餘行為不變。上線後第一天用 `aws s3 ls`（或看 collector log）確認一天有 4 個 `wrf3km_i…` 的 +0 檔，沒有就把 `WRF_RUN_INTERVAL_H` 改成實測間隔。

## 存什麼

範圍：**經度 115–127E、緯度 19–29N**。

### WRF（`wrf3km`）

- 重投影成等經緯 **0.02°**（601×501，雙線性，格點值取在 115.00＋0.02·i 這些「節點」上；GDAL 預設的像素中心慣例會差半格 0.01°，比對時要換算）。
- 變數：`u10`、`v10`（m/s）、`t2m`（°C）、`rh2m`（%）、`msl`（hPa）。
- 沒存降雨：GRIB 內是「自初始時間起累積」，每檔 +0.2 MB，放進去每日會超過 20 MB。要的話在 `WRF_VARS` 加一行 `(0,1,8,"surface",0)`；6 小時雨量 = 同一輪相鄰兩個有效時間相減。
- 量化：NetCDF4 zlib＋bit-grooming（`least_significant_digit`）只為壓小：風 0.1 m/s、氣溫 0.1°C、濕度 1%、海平面氣壓 0.1 hPa。

### OCM（`ocm`）

- 維持原 0.1° 格直接裁切，**NaN 保留不填值**（陸地／模式遮罩外，約 28%）；因來源東界只到 126E，輸出是 115–126E × 19–29N（111×101）。
- 變數：`SST`（°C）、`UC`、`VC`（m/s，東／北）、`SSH`（m）、`SAL`（psu）；沒存 SPD、DIR（可由 UC／VC 算）。
- 量化：SST／SAL 0.1、UC／VC／SSH 0.01。

### 風向（u/v 是格網方向還是地理方向）

**地理方向（相對正東／正北），不需要轉正北。** 依據：

- GRIB 的 `resolutionAndComponentFlags = 48`（二進位 110000，第 5 位「u/v 相對格網」= 0），eccodes `uvRelativeToGrid = 0`。
- 實測交叉核對（見下節）：本收集器輸出與 map-atelier GDAL 參考（同樣沒轉向）的 10 m 風，風向差中位數 −0.003°、平均絕對 0.26°（含量化），**沒有**旋轉的跡象。
- 防呆：程式讀 `uvRelativeToGrid`，若哪天來源改成 1 就用 `n·(lon−LoV)` 轉回正北（`rotate_grid_to_north`；n = ln(cos φ1/cos φ2)/ln(tan(π/4+φ2/2)/tan(π/4+φ1/2)) ≈ 0.4276）；取景範圍內這個角度只有 −1.2°～+1.7°。
- 另有網格守門：第一次讀檔時用 eccodes 自己的經緯度陣列檢查四角＋中心，LCC 公式與來源不一致（或投影改了）就整檔拒收。

## 存檔策略（只增不刪）

| | 頭段（每一輪都存） | 最新一輪另存 |
|---|---|---|
| WRF | **+0**（下一輪起點前只有這一個有效時間；每 6 小時一個，接起來就是連續序列） | +6～+84（14 檔），只對 init 小時在 `CWA_MODEL_GRIDS_FULL_INIT_HOURS` 的那一輪做；**預設空＝不存**（站主 2026-12-18 選精簡：只存每輪起始場，每日下載約 0.85 GB、新增約 8.5 MB）；設 `0` 可讓 00Z 輪存全程預報（每日下載約 3.4 GB、新增約 21 MB） |
| OCM | hour 0–23 | hour 24–96（97 個有效時間全存）；OCM 一天一輪、bucket 裡永遠只有最新一輪，所以實際上每天存滿 97 個 |

- 舊的完整預報會被隔天的頭段取代，但**不刪舊檔**；同一個有效時間有多輪時，消費端取較新的初始時間（key 與檔內 attribute 都有 `init_time_utc`／`valid_time_utc`）。
- 預設只存頭段：做回顧型動畫時，每 6 小時一個起始場接起來就是連續序列，預報段用不到。要存預報把 env 設 `0`（00Z 輪全程）或 `0,6,12,18`（4 輪全存，每天多寫約 35 MB、多下載約 7 GB）。

## S3 key 與檔案格式

```
cwa_model_grids/wrf3km/{初始時間 UTC 日 YYYY/MM/DD}/wrf3km_i{初始 YYYYMMDDHH}_v{有效 YYYYMMDDHH}.nc
cwa_model_grids/ocm/{初始時間 UTC 日 YYYY/MM/DD}/ocm_i{初始 YYYYMMDDHH}_v{有效 YYYYMMDDHH}.nc
```

例：`cwa_model_grids/wrf3km/2026/12/18/wrf3km_i2026121800_v2026121806.nc`。時間一律 UTC。

NetCDF4：維度 `time`(1)、`lat`、`lon`（升冪，南→北、西→東）；變數 `(time, lat, lon)` float32（缺值 NaN），每個變數帶 `units`、`long_name`；全域 attribute：`source`、`source_dataid`（`M-A0064-006` 等）、`source_url`、`init_time_utc`、`valid_time_utc`、`forecast_hour`、`grid`、`resampling`、`wind_convention`（WRF）、`missing_data`、`collected_at_utc`。Content-Type `application/x-netcdf`。

不在 `{collector}/archives/` 底下，所以**不需要**補 lifecycle 規則（全桶預設 IA 30 天 → Glacier IR 90 天；要讀時會是 Glacier IR 但可即時讀取）。

## 冪等與健康

- 先算出這一輪要存的 key，S3 `head_object` 已存在就跳過（只有 404 算不存在，其他錯誤讓該輪失敗，避免誤判後覆寫）。
- 尾段檔案若 `.json` 的 InitialTime 還是上一輪（換檔中）就延後到下一輪；`.json` 比 `.grb2` 早幾秒更新，所以下載後還會比對 GRIB 內的初始／有效時間，不符也視為「還沒換好」跳過。有效時間不符同一輪才算錯誤。
- 不寫 Supabase，`heartbeat_without_writer = True`：成功／失敗由 base 補心跳；WRF、OCM 任一支失敗整輪 raise（另一支照常做完）；`_upstream_max_at` 帶最新一輪初始時間，供停更偵測。

## 資源與排程

- **一次只處理一個檔**，下載串流寫到暫存目錄、轉完立刻刪；實測單檔處理約 1.3–3.3 秒、峰值記憶體約 200 MB（遠低於 500 MB 預算；OCM 一次開一個 127 MB 的 nc、逐時切片）。
- 排程：`CWA_MODEL_GRIDS_INTERVAL=180`（每 3 小時一輪；main.py 的 interval 排程是 `every(180).minutes` ＋ 0～15 分鐘 jitter）。氣象署約在初始時間後 4 小時 51 分開始換檔、約 1 小時換完，頭段在下一次換檔（6 小時後）前都可取到，3 小時一次能在 collector 重啟、換檔進行中、短暫失敗時自己補回。沒有新資料的輪次只打 2 個小 `.json`＋97＋15 次 HEAD，幾乎沒負載。
  - 想錯開主機忙時：本程式沒有固定分鐘設定（`fixed_minutes`）；pulse-host 啟動相位決定實際時刻，部署時避開整點與 03:00 歸檔即可。
- 每日下載量（4 輪／天，預設只存頭段）：頭段 4×180 MB = 0.72 GB＋OCM 127 MB → **約 0.85 GB／日**（env 設 `0` 時 00Z 輪全程預報另 14×180 MB = 2.5 GB，合計約 3.4 GB）。
- 每日 S3 新增（預設）：WRF 頭段 4×約 0.7 MB ≈ 3 MB；OCM 97×約 0.065 MB ≈ 6.4 MB → **約 9 MB／日**（一年約 3.3 GB，STANDARD 約 US$0.08／月）。env 設 `0` 時 00Z 輪全程另 14×約 0.8 MB ≈ 11 MB／日。

## 部署（尚未部署）

1. 合併 PR → `publish-image.yml` 發 image（不需新增套件：`eccodes`、`netCDF4`、`numpy`、`scipy`、`requests`、`boto3` 都已在 requirements／Dockerfile；程式直接用 `eccodes`，它是 `cfgrib` 的相依套件）。
2. pulse-host `/opt/pulse-host/env/collector.env` 加 `CWA_MODEL_GRIDS_ENABLED=true`（`CWA_MODEL_GRIDS_INTERVAL`、`CWA_MODEL_GRIDS_FULL_INIT_HOURS` 用預設即可）；需要已有 `S3_BUCKET` 與寫入權限（跟其他 collector 同一組）。
3. 重建容器（`collector-deploy.sh <SHA>`），避開整點與 03:00 歸檔。
4. 驗收：容器內 `config.CWA_MODEL_GRIDS_ENABLED` 為 True；第一輪後 S3 有 `cwa_model_grids/wrf3km/…/*_v…00.nc`（該輪 +0）與 `ocm/…` 97 檔；24 小時後確認一天有 4 個 WRF +0、00Z 輪有 15 個；再跑一輪確認「已存在跳過」（log 無新上傳）。
5. `config/cross_layer_map.yaml` 的 `enabled`、`deployment` 依實況改。

## 本機 dry-run

```
python3 -m collectors.global_climate.cwa_model_grids --dry-run --out /private/tmp/cwa_model_grids_dry
# --wrf-hours 0,12  只處理指定預報時數；--full 當作全程預報日；--no-wrf／--no-ocm
```

下載、裁切、重投影、輸出小檔到本機目錄（不連 S3／DB）並印出每檔大小、變數 min／max、NaN 比例。

## 限制

- 只有「從開始收集那天起」的資料，**無法回補**氣象署已蓋掉的舊輪。
- 沒存降雨；WRF 範圍外的 115–127E 邊角若超出 WRF 網格會是 NaN（實測 NaN 0%）；OCM 東界 126E。
- 06Z／12Z 輪是否存在見上方「一天幾輪」警告。
- 0.02° 是 3 km 模式的內插結果，局部放大看到的細節是平滑內插，不是更細的模式解析度。
- 與 map-atelier 舊 GDAL 流程的差異：格點座標差半格（0.01°）、數值量化（風 0.1 m/s）。
