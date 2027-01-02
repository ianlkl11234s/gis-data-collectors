# 政府雜項與其他：急診、台電、新聞、國際事件、股市、農產價格、共機、公衛、移民、矯正、交通事故、動保、圖書館、垃圾車、POI、即時 119

**一句話**：這一類來源各自獨立、格式五花八門（HTML、CSV、XML、RSS、LLM 抽取），沒有共用機制可依賴；最大的坑是「低頻、事件型或只在特定時段有資料」的來源停擺沒人發現，以及政府網站擋雲端 IP，必須改跑 HiCloud VM。

清單與寫入表以 [collectors.md](../collectors.md) 為準。上游細節能連的都連到 taipei-gis-analytics（private）`docs/api-platforms/`：`taipower/`、`cdc_tw/`、`immigration/`、`npa/`、`tpml/`、`moa/`、`moj/`、`huggingface/`；健保署、國防部、TWSE、GDELT、YouTube 目前沒有對應頁。

## 共通機制

- **擋雲端 IP 的政府網站跑 HiCloud VM**：ConnectTimeout（不是 403／404）優先懷疑 IP 被擋。高雄、臺南、航港局、移民署、疾管署都擋雲端 ASN。做法：程式在主 repo 保留完整實作（transform 與 schema 的單一真相），production 改由 `external/<name>_vm/` 的 VM 版 cron 跑，Zeabur 端 `*_ENABLED` 維持 false。VM 是**手動 scp 部署**，git push 不會生效；VM 寫入繞過主程式的 writer，**心跳不可信**，健康要直接看表。部署與監控方式見 [EXTERNAL_COLLECTORS.md](../../EXTERNAL_COLLECTORS.md)（主機以 `<VM_HOST>` 表示）。換機房前要從新機實際 curl 目標 API，不能只測連通。
- **完整快照型 collector**：失敗時要回 `_collector_error` 讓本輪算失敗（`collectors/base.py`），不能用空清單假裝成功；動保系列只有完整成功才呼叫 finalize RPC 更新 current。
- **0 筆是合法結果**：沒共機、沒新事故、休市、閉館都會是 0；用 ledger 表或第二來源判斷健康，不要用「這輪有沒有資料」（本 repo `.claude/pitfalls/2026-08-07-silent-upstream-outage.md`，同日查出台電落雷、警政署 A1、共機航跡三支同病）。
- **改解析邏輯等於改資料契約**：回填要和部署一起排，否則線上舊版 collector 會把修好的資料蓋回去（共機 `raw_text` 曾因此反覆被截斷；mini-taiwan-pulse `.claude/memory/INCIDENTS.md` §2026-08-01/02）。判斷新版有沒有生效，看「只有新版才會產生的內容特徵」，不看 `updated_at`。

## 醫療、公衛、社會

### er_hospital_realtime
健保署重度級急診即時量能。每 15 分鐘，Zeabur；寫 `live.er_hospital_status`、`live.er_hospital_current`（`current_touch_updated_at`：每輪 touch 當心跳）。上游沒有歷史，我們不收就沒有；憑證缺 SKI，`verify=False`。

### cdc_public_health_weekly
疾管署公衛週報 CSV（流感、登革熱、腸病毒）。

- 頻率／位置：**跑在 HiCloud VM**（od.cdc.gov.tw 從 Zeabur 連線逾時），每週四 11:00 一次；Zeabur 端必須 false。repo 預設間隔 360 分只是程式預設，清冊監控門檻 7 日。
- 寫入：`live.public_health_weekly`；upsert 是 `DO UPDATE`。
- 已知坑：唯一約束曾包含恆為 NULL 的 `is_imported` 欄，`NULL <> NULL` 讓 `ON CONFLICT DO NOTHING` 永遠不觸發，174,002 列對 14,730 個唯一鍵，數字被灌水約 13 倍。修正時去重保留 `collected_at` 最新的一筆，因為 CDC **會回修數字**（原註解寫「不會回修」是錯的），並改成 `DO UPDATE`（mini-taiwan-pulse `.claude/memory/INCIDENTS.md` §2026-08-21/22）。設計唯一鍵時要確認每個欄位都不會是 NULL，見 [new-collector.md](../new-collector.md)。VM 的 buffer 保留比其他 VM collector 長（週資料）。

### correctional_daily_snapshot
法務部矯正署每日收容（`today.xml`，全國總計一天一列）。每日，Zeabur；寫 `live.prison_population_daily`（`upsert_strategy=update`）。曾經只有一列測試資料、從未排程，直到 2026-07-03 才正式啟用：migration 存在不代表有資料，上線要看 DB 實際列數。

### immigration_apis_airport
移民署機場入出境 APIS（6–8 個端點）。

- 頻率／位置：**跑在 HiCloud VM**，每小時 :07；Zeabur 端維持 false（移民署擋國際雲商 IP）。
- 寫入：`live.border_airport_snapshot`。上游沒有時間戳。

### npa_traffic_accident_a1
警政署即時 A1 交通事故（24 小時內死亡）。

- 頻率／位置：每 12 小時，Zeabur。
- 寫入：`live.traffic_accidents_a1`；上游是年度累積 feed，以 hash 去重，沒有新事故的日子不會有新列。
- 資料延遲：來源約晚 9 天才發布新事故（2026-12-27 查：最新事故 12-15，12-24 才拿到）。12 小時是檢查頻率，不是資料新鮮度；落後數天屬正常。
- 已知坑：**一列是一個當事人，不是一起事故**，下游算件數要去重。2026-08-07 查出曾停約 6 週而沒有告警（與台電落雷同一天查出）。

### animal_adoption
農業部待認領養動物完整快照。每日，HiCloud VM（2026-10-23 起；`data.moa.gov.tw` 擋 Zeabur，見 [`external/moa_opendata_vm/`](../../../external/moa_opendata_vm/README.md)）；寫 `live.animal_adoption_snapshot_runs`、`animal_adoption_snapshots`、`animal_adoption_current` 與 `analytics.animal_adoption_daily`。只有完整成功的 run 才呼叫 `live.finalize_animal_adoption_snapshot` 更新 current 與每日彙總；raw JSON 留本地，由 archive 每日上 S3。`COLLECT_TIMEOUT` 120 秒。

### animal_shelter_outcomes
農業部收容成果月報（datagov 41236，整份歷史快照）。每 30 日，VM（同上）；寫 `live.animal_shelter_outcome_runs`、`live.animal_shelter_outcomes`，完整 root array 才 finalize。與 `animal_shelter_pressure` 共用表。

### animal_shelter_pressure
農業部收容壓力／去向月報（datagov 73396）。每 30 日，VM（同上）；與 `animal_shelter_outcomes` 共用表，保留同月同縣市的 revision。

### animal_veterinary_clinics
農業部獸醫開業執照（datagov 8705）。每 180 日，VM（同上）；寫 `live.animal_welfare_point_runs`、`live.animal_welfare_point_snapshots`（三支動保點位共用）。**不寫負責獸醫姓名**。

### animal_licensed_pet_businesses
農業部合法特定寵物業（datagov 97070）。每 365 日，VM（同上）；共用動保點位表。**不寫負責人姓名**（`own_name`、`bos_name`）。

### animal_protection_offices
農業部動物保護機關（datagov 134283，22 縣市）。每 90 日，VM（同上）；共用動保點位表。

動保點位三支的頻率很低（90–365 日），表級新鮮度門檻也跟著拉長；它們共用表，一支停掉要很久才會從表上看出來。

## 能源、市場、價格

### power_taipower
台電即時電力（系統供需、各機組、區域用電三個端點）。每 10 分鐘，Zeabur；寫 `live.power_system_status`、`live.power_generation_unit`、`live.power_region_demand`（多表）。免金鑰；憑證缺 SKI。

### twse_market_index
證交所加權指數（MIS `getStockInfo`）。每 1 分鐘，Zeabur；寫 `live.market_index_tick`（tick 表大，`MAX()` 貴，由 current 代監控）、`live.market_index_current`。需帶 Referer header；**只有盤中有資料**，清冊門檻放寬到 1 日（3 倍＝3 天，蓋過週末），連假仍可能誤報屬預期。

### food_prices
農業部四類批發價（蔬果、漁產、毛豬、家禽）。

- 頻率／位置：每日，HiCloud VM（2026-10-23 起；`data.moa.gov.tw` 擋 Zeabur，見 [`external/moa_opendata_vm/`](../../../external/moa_opendata_vm/README.md)）（上游 T+1 更新）。
- 寫入：`live.food_price_daily`。
- 已知坑：四支 API 的分頁與日期規則互不相容，而且誤用不報錯：蔬果單次上限 1,000 筆、`Page` 參數無效、`Next:true` 是假訊號，要用「市場 × 類別 × 自適應時間窗遞迴切分」；數值欄會混入「休市」字串，要當成無觀測，不是 0；土雞資料集 2014-03 起停更但仍回 200 加 1,253 筆舊資料。**不可共用 helper**。2026-08-03 併入時漏加清冊，CI 紅了四天。詳細：gis-wiki `inbox/2026-08-06-…四套互不相容的API規則.md`、analytics `docs/topic-research/food_prices/`。

## 新聞與情勢

### news_events
新聞事件（RSS 29 個 feed＋LLM 地名抽取與相關性評估）。

- 頻率／位置：每 10 分鐘，Zeabur；`COLLECT_TIMEOUT` 600 秒。
- 寫入：`live.news_events`；simhash 去重。
- 守門：LLM 金鑰依 `NEWS_EVENTS_LLM_PROVIDER` 在執行期驗證（所以 registry 不宣告 `required_env`，避免 OpenRouter 被 Gemini 的檢查擋掉）。
- LLM 標註逐批（15 則）處理：單批失敗（API 錯誤、JSON 壞掉、缺 idx、欄位不合法）只跳過該批，該批不入庫、下一輪重送；全部批次失敗才整輪失敗。log 的「⚠ LLM 標註 N 批失敗」帶原因類別；結果欄 `llm_failed_batches`、`llm_skipped_items`（I-05）。
- 供應商（阿里雲）會審查輸出：一批裡有一則中國政治相關新聞，整批就 403（`data_inspection_failed`）或輸出中斷。這類失敗會對切重送（每輪最多 60 次呼叫）；單獨送仍被擋的改送 `NEWS_EVENTS_OPENROUTER_FALLBACK_MODEL`（預設 `google/gemini-3.1-flash-lite`，走同一把 OpenRouter 金鑰，每則約 0.002 美元；則數在 `llm_fallback_items`，設空字串停用）。備援也失敗滿 3 次就擱置、不入庫，留在暫存區到過期（預設 3 天），則數在 `llm_parked_items`。2026-12-14 以前沒有備援，這之前的資料對中國政治相關新聞有系統性缺漏。
- 已知坑：2026-10-16 OpenRouter 額度用完停 4 天，加值後又被舊的全有全無邏輯卡 9 小時；10/17–10/20 的新聞已從 RSS 消失，補不回來（[pitfall](../../../.claude/pitfalls/2026-10-21-news-llm-all-or-nothing.md)）。額度不足時 OpenRouter 回 402。

### global_events
GDELT masterfilelist（只取 metadata）＋OpenRouter Qwen 第一階段評估。

- 頻率／位置：每小時，Zeabur；`COLLECT_TIMEOUT` 1800 秒。需 `OPENROUTER_API_KEY`。
- 寫入：`intel` schema 的 `global_event_collector_batches`、`global_event_collector_run_receipts`、`global_event_candidate_observations`（表級監控看後兩張）；pending TTL 48 小時，本地 raw 保留 72 小時；handoff 檔上 S3 `global_events/handoff/`。
- 語意連結（gis-platform migration 580，`GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED` 預設關）：候選寫入成功後，對 `assessed` 且有中文標題的候選用 OpenRouter `google/gemini-embedding-001` 算向量（文字＝中文標題＋摘要＋英文標題），cosine ≥0.87、同國或同分類、observed_at 相差 ≤48 小時就連一條，經 `ingest_global_event_candidate_links` 寫進 `intel.global_event_candidate_links`（每次 ≤100 條）。程式在 `collectors/global_event_links.py`。向量只留本機 `semantic_links_state.npz` 72 小時；每輪新向量與新連結一檔上 S3 `global_events/archives/semantic_links/YYYY/MM/DD/`（永久正本）。嵌入、S3、DB 任一失敗只記 log，下輪從本機狀態補，不影響候選寫入。
- 地點：AI 沒選出地點時，標題有寫城市就只收標題提到的地點（城市，加上標題點名的其他國家）；標題沒寫城市才收 GDELT 在內文標到的全部地名。
- 翻譯：標題是對空鳴槍（aerial firing、celebratory gunfire）時，只對那一則附用語說明；譯文仍寫空襲、轟炸或砲擊就退件，改顯示原文標題、狀態待判讀。共用提示詞不要加規則，會降低 AI 選對地點的比例（[評測](../../investigations/GLOBAL_EVENTS_PROMPT_V4_EVAL.md)）。
- 已知坑：
  - 2026-09-05 前清冊把它標 `enabled: false`，結果 pipeline 停滯 29 小時，日報完全沒掃到。清冊的 enabled 要反映 production 實況。
  - 國際新聞標題可能合法含西里爾字母，不可放進寫入層亂碼防護名單（見 [cwa-ncdr.md#ncdr_alerts](cwa-ncdr.md#ncdr_alerts)）。
  - GDELT 國碼是 FIPS 10-4，兩個剛果和 ISO 相反：FIPS `CF`＝剛果共和國（ISO CG）、FIPS `CG`＝剛果民主共和國（ISO CD）。標題只寫「Congo」時 GDELT 給國家層級 `1#Congo#CF`，剛果民主共和國的新聞會被畫到剛果共和國。候選同時有 FIPS `CG` 證據時，公開地點會丟掉這個單獨的 CF「Congo」國家點（`ambiguous_congo_evidence_ids`）；CF 城市與沒有 CG 證據的候選不動。
  - 固定 publisher、GitHub archive 與 production gate 尚未完成，handoff 維持 `production_publishable=false`（清冊 notes）。
- 調查（時點性）：[地理品質調查](../../investigations/GLOBAL_EVENTS_GEO_QUALITY.md)、[prompt v4 評測](../../investigations/GLOBAL_EVENTS_PROMPT_V4_EVAL.md)。後者引用的 `scripts/eval_global_event_prompt_ab.py` 不在 repo 內。

### yt_live_video_resolver
YouTube 14 家新聞台直播 videoId（YouTube Data API v3）。

- 頻率／位置：每 5 分鐘，Zeabur。需 `YOUTUBE_API_KEY`。
- 寫入：`live.yt_live_history`（由 current 代監控）、`live.yt_live_current`。
- 守門：**sticky 寫入**：API 失敗（網路、5xx、配額）一律保留上次的 video_id，只寫 `last_error`；只有確定下播且搜不到替代、或連續 48 小時無法驗證才清空。`search.list` 是獨立配額桶（每專案每日 100 次），collector 自設 80 次上限。
- 已知坑：2026-07-26 前是 HTML 爬取，被反爬蟲擋到成功率約 0.2%，而且失敗時清空 video_id，結果 24 小時直播一天只有幾分鐘有值。這是「現值表失敗時不可清空有效值」原則的反例，見 [principles.md](../principles.md)。

### pla_activity_daily
國防部「中共解放軍臺海周邊海、空域動態」每日通報（mnd.gov.tw HTML）。

- 頻率／位置：每 30 分鐘檢查當天有沒有發布（約 08–10 點），Zeabur；清冊門檻 1 日。
- 寫入：`live.pla_activity_daily`（PK＝report_date，upsert）。
- 守門：現行句型＋舊句型 fallback regex；未逾越中線時原文沒有「逾越中線」字樣，記為 0 逾越。用官方語彙，不用「擾台」。
- 已知坑：`raw_text` 曾被截在 2,000 字，修好後又被線上舊版覆蓋回去（見共通機制「改解析邏輯等於改資料契約」）。

### pla_tracks_vectorize
共機航跡示意圖向量化（CV＋OCR，不是 API）。

- 頻率／位置：每日，Zeabur；`COLLECT_TIMEOUT` 1200 秒。需要系統 tesseract（Dockerfile）。
- 寫入：`spatial.pla_tracks`、`live.pla_activity_items`、`spatial.pla_tracks_runs`（ledger）；原圖上 S3 `pla/track_charts/`。
- 守門：**監控看 ledger `spatial.pla_tracks_runs`，不看 `pla_tracks`**：「共機 0 架次」那天 `pla_tracks` 沒有任何列是合法結果，拿它當心跳會把「沒共機」誤判成「沒跑」（`tests/test_cross_layer_sync.py` 豁免清單有說明）。
- 已知坑：2026-08-06 前是 analytics 的手動批次腳本，曾斷 5 天沒告警。

## 地方服務

### tpml_seat
臺北市立圖書館座位即時（6 分館 29 區）。每 10 分鐘，Zeabur；寫 `live.tpml_seat_status`、`live.tpml_seat_current`。來源沒有時間戳，`observed_at` 用收集時刻；閉館時全部是 0，記 `is_closed=true` 而不是當成「沒人」；憑證缺 SKI。

### waste_positions
垃圾車 GPS（高雄、新北、臺南）。

- 頻率／位置：**跑在 HiCloud VM**（高雄、臺南擋雲端 IP），每 2 分鐘、01:00–06:00 跳過；Zeabur 端必須 false。critical。
- 寫入：`spatial.waste_positions_realtime`。
- 守門：**冪等寫入（2026-10-15，#148）**：來源每次回傳最近 N 分鐘的 GPS，2 分鐘輪詢會和上一輪的時間窗重疊，同一城市重複抓到同一點（臺南約 2.5 倍），不是跨城市重複。VM 版 INSERT 改成**不指定目標**的 `ON CONFLICT DO NOTHING`，搭配 gis-platform migration 458 的 `(city, vehicle_no, observed_at)` 唯一索引。**部署順序：先部署 collector，再建唯一索引**；反過來的話，舊版含重複點的整批 INSERT 會撞唯一鍵失敗，資料卡在 buffer 一直重送。VM 部署時保留舊檔備份（`.bak_<日期>`），選離峰時段。
- 已知坑：VM 寫入繞過主程式 writer，心跳停在 06 月但表有當天資料（2026-10-05 調查）；VM 部署說明在 `external/waste_positions_vm/README.md`。

### waste_match
垃圾車軌跡 OSRM map-matching（讀 `spatial.waste_positions_realtime`，輸出每日預聚合）。清冊標停用。需 `OSRM_TOKEN`（舊 token 曾寫死在公開 repo，2026-10-05 已更換，現在一律讀環境變數，沒設就報錯）；用獨立連線。

- 已知坑：「寫成功才標記」的批次，NoMatch 或低信心的 trip 不會寫結果，下一輪又被當成未處理，每天剛好 LIMIT 筆永遠重試；gis-platform migration 075 加 `waste_match_attempts` 記錄嘗試（mini-taiwan-pulse `.claude/memory/INCIDENTS.md` §2026-05-09）。

### foursquare_poi
Foursquare 開放 POI（Hugging Face `foursquare/fsq-os-places`，DuckDB 讀遠端 Parquet）。每 30 日，清冊標停用；需 `HF_TOKEN`；寫 `reference.foursquare_poi`（約 42 萬列）。

### fire119
即時 119 案件＋警廣路況：18 縣市 119 民眾版案件清單（DTS 系統與各縣市自家頁面，多為 HTML）、新北送醫中救護車、警廣即時路況。**只有 VM 版**（`external/fire119_vm/`），主 repo 沒有 collector；[collectors.md](../collectors.md) 以排程 task 列出（`NON_COLLECTOR_TASKS`）。

- 頻率／位置：HiCloud VM，cron 每分鐘一次、runner 內依來源 1／2／5 分鐘分頻；寫 `live.fire119_incidents`、`live.pbs_road_events`（gis-platform migration 555，站主限定）。2026-11-16 部署。
- 寫入：只寫新案件或有變化的列，`last_seen_at` 每 30 分鐘批次推；DB 端 `status_history` append、分隊聯集、`WHERE EXCLUDED.updated_at > t.updated_at` 擋重放。
- 精度：只有臺北給座標（精確／站方模糊點），其他來源靠路名對照表給路段中點（`road`，不是事發地），對不到降行政區級，不猜。
- 已知坑：原始回應含隱私欄位（臺北隱藏點、新北救護車軌跡），落地前就剔除；解析器先找表頭／容器，版面改了算「解析失敗」，不會變成 0 筆；宜蘭、澎湖、臺東常態 0 筆。來源細節在 analytics `docs/topic-research/realtime_incidents/`；部署與保護措施見該目錄 README。

### road_excavation
道路挖掘施工：公路局申挖 KML（20 個縣市檔）、臺北市今日施工、新北道路挖掘全量＋即時、臺中當日施工、屏東、高雄（data.gov.tw 96513／145614／122989／177913／105203／177357／127967）。**只有 VM 版**（`external/road_excavation_vm/`），解析在 `utils/road_excavation.py`，主 repo 沒有 collector；[collectors.md](../collectors.md) 以排程 task 列出（`NON_COLLECTOR_TASKS`）。

- 頻率／位置：HiCloud VM，cron 每 30 分鐘（:23／:53，不排 00:53／01:23／03:23）；25 個抓取單位各有間隔（北市／新北／臺中 30 分、公路局 2 小時且先 HEAD、屏東／高雄 6 小時）。寫 `live.road_excavation_spans`（期間表）、`live.road_excavation_source_status`（gis-platform migration 585，公開 RPC `get_road_excavation_day`）。
- 寫入：只寫有變化的版本（新段、內容變更、消失／過期），內容沒變不寫；開著的列 `last_seen_at` 為 NULL，「仍看得到」看 source_status.last_ok_at；抓取失敗不寫、不關。保留 37 天。
- 已知坑：公路局縣市檔名用「台」、「臺」開頭 404；KML 面＋點成對、有完全重複的面；北市日期是 `115/12/02` 斜線格式、主幾何在 Positions；新北全量與即時要聯集；臺中同許可證多面；來源面在 6 位小數下可能退化成細縫（降成線／點）；個資欄（承辦人、電話、申請人姓名、臺中／新北工程名稱）落地前剔除，申請／施工單位用組織字樣反向白名單。VM 資源防護見該目錄 README。

### freeway_tdcs
高公局「交通資料庫」`tisvcloud.freeway.gov.tw`：TDCS 門架統計 M03A～M08A（官方只留 35 天）與路況標準 2.0 的 CMS 看板文字、VD 逐車道抽樣（2026-12-02 PR #258，**尚未部署**）。**只有 VM 版**（`external/freeway_tisv_vm/`），主 repo 沒有 collector；[collectors.md](../collectors.md) 以排程 task 列出（`NON_COLLECTOR_TASKS`）。

- 頻率／位置：HiCloud VM；tdcs 每日 06:11、motc20 每日 01:17、歸檔 03:41。不寫 Supabase；原始檔歸檔 S3（`freeway_tdcs/archives/`、`freeway_tdcs_m06a/archives/`、`freeway_motc20/archives/`），M05A＋M03A 車速資料包寫 R2 `freeway-gantry/v1/`。
- 寫入：資料日 +5 天六表都是更新版才歸檔（不覆寫、大小核對後刪本機）；M06A 另包。
- 已知坑：M06A～M08A 版別不能用 12 小時規則；不完整的日子不自動歸檔；路網由 analytics 發布，收集器只告警。細節見該目錄 README。

### freeway_tdcs_m06a
TDCS M06A 旅次路徑（逐趟，約 134 MB gz／天）：與 `freeway_tdcs` 同一支 runner，站主 12-02 決定另包歸檔 `freeway_tdcs_m06a/archives/YYYY-MM-DD.tar`（外層不壓，成員 `.csv.xz`），不寫 R2。`TDCS_M06A_ENABLED`、本機保留天數可設；30 天轉深層封存。

### freeway_motc20
路況標準 2.0 CMS 看板文字（`CMSLive`）與 VD 偵測器逐車道（`VDLive`）：每日抓前一天，每 10 分取一檔（間隔可設）加靜態檔，原樣 `.xml.gz` 歸檔 `freeway_motc20/archives/`；`motc20 --backfill-start/--backfill-end` 可回補（2026-06-02～12-01），舊到新、可續跑。實際檔名先抓目錄頁解析，不假設分鐘存在。

### cdc_dengue_cluster
疾管署近兩週本土登革熱病例聚集區（data.gov.tw 179291；22 縣市檔＋`DengueCluster_all.json`）（2026-11-21 B8；2026-11-22 部署）。

- 頻率／位置：每日 1 次；od.cdc.gov.tw 擋境外 IP，跑在 HiCloud VM（`external/tw_live_snapshots_vm/`，2026-11-22 起），pulse-host 的 `CDC_DENGUE_CLUSTER_ENABLED` 維持 false。
- 寫入：不寫 DB。R2 `live/tw/dengue_cluster/latest.geojson`＋`status.json`；S3 `cdc_dengue_cluster/archives/` 是唯一的歷史正本（來源只給近兩週）。
- 守門：非流行季整天 0 筆是正常的，健康看 23 檔都 200、都是 FeatureCollection、`_all` 與縣市聯集一致。TLS 只放寬 `VERIFY_X509_STRICT`，不關驗證。

### tpe_flights
桃園機場航班動態（開放資料 `odp.taoyuan-airport.com/dataset/2025102001?format=csv`，整日航班表約 2,600 列、380 KB）。**只有 VM 版**（`external/tw_live_archive_vm/`，與下面四組同一支 runner），主 repo 沒有 collector；[collectors.md](../collectors.md) 以排程 task 列出（`NON_COLLECTOR_TASKS`）。

- 頻率／位置：HiCloud VM，cron 每 5 分鐘。**只存原始 CSV**（gzip，位元組不改）；不寫 Supabase／R2；S3 `tpe_flights/archives/YYYY-MM-DD.tar.gz` 是唯一歷史正本。
- 內容 sha256 沒變就不重存，但每輪在 `heartbeat.jsonl`（UTC）記 saved／unchanged／failed；每個台北日第一份好內容一定存。失敗、空、HTML 攔截頁、表頭不符一律不存、exit 1。

### tymc_trains
桃園捷運列車位置（`opendata.tycg.gov.tw` 下載檔，JSON，鍵為 `TRAIN_xxx`，約 19 列車、4.7 KB）。VM 版、只存原始檔。

- 頻率：每分鐘。台北 00:00–05:30 回空物件視為收班（`empty_ok`，不存檔、不算錯）；營運時段空物件、0 位元組、非 JSON 都算失敗。夜間實際長相尚未實測。

### wra_catchment_rain
水利署集水區即時降雨量三份（data.gov.tw 178988 水庫集水區、178989 水位站上游集水區、178990 流域集水區；`opendata.wra.gov.tw/api/v2/<uuid>?format=JSON`）。VM 版、只存原始檔。

- 頻率：每 6 小時。每次回約 26 個時次（約 25 小時），相鄰兩次重疊，所以不會漏。2026-12-18 實測 598／7,566／676 列。
- 已知坑：網址不可帶 `sort=`（F5 防火牆會擋，回 HTML「Request Rejected」＝失敗）；水利署擋 pulse-host，所以放 VM。

### office_queues
戶政事務所與領事事務局現場等候人數：新北戶政索引（data.ntpc.gov.tw，`waiting_number` 欄為各所 JSON 網址）＋外交部領事事務局 RSS。VM 版、只存原始檔。

- 頻率：週一到週五 08:00–17:55 每 5 分鐘；索引一個台北日抓一次並快取。各所請求循序（單所 8 秒逾時、不重試、間隔 0.3 秒、整輪預算 180 秒）；只發 https，白名單內主機的 http 網址升級成 https。
- 已知坑：索引 28 列、27 個不重複網址（兩個北大工作站共用一個，心跳 `shared_urls` 有記）；25 列原為 `http://*.url.tw`（Big5 編碼，須 https＋自訂 UA，curl 預設 UA 回 500），升級 https 後 2026-12-18 全部 200。只有領事局失敗、索引失敗且無快取、或各所失敗超過 20% 才 exit 1，少數小站壞記 `partial`（exit 0）。臺北市不做。

### yushan_trails
玉山路線狀態（內政部 `opdadm.moi.gov.tw` 開放資料，JSON，約 18 條路線）。VM 版、只存原始檔；每小時，內容多半不變。

### wra_river_alert_levels
水利署河川水位站一、二、三級警戒水位（`opendata.wra.gov.tw`，JSON，2026-12-22 實測 200 站）。VM 版；每 6 小時，原始檔歸檔 S3，最新檔放 R2 `live/tw/wra_river_alert_levels/latest.json` 給網站 Monitor 讀。

### twc_supply_system_monthly
台水主要供水系統每月供水戶數與供水量（data.gov.tw 152911；`https://www.water.gov.tw/opendata/syst8.csv`，約 141 個系統）（2026-12-01）。

- 頻率／位置：每日 1 次（來源每月才換一期）；`TWC_SUPPLY_SYSTEM_MONTHLY_ENABLED` 預設 false。water.gov.tw 是否擋境外 IP 尚未在 pulse-host 實測，逾時再改走 HiCloud VM。
- 寫入：不寫 DB。S3 `twc_supply_system_monthly/periods/<西元年>-<月>.csv`（原檔，sha256 在物件 metadata）；來源只給最新一期，S3 是唯一的歷史正本。
- 冪等：同期已存在且內容相同略過；上游回修同一期則另存 `.rev-<sha8>.csv`，不覆寫。欄位改名、系統數低於 50、年月壞掉都 raise，不寫 0。
- 注意：舊的一次性匯入表 `public.twc_supply_system_monthly`（gis-platform mig 100）是別條路，本 collector 不碰它。

## 收這類資料要注意

- ConnectTimeout 先懷疑 IP 被擋；擋雲端 IP 的來源放 VM，主 repo 保留完整實作，Zeabur 端保持關閉，VM 用手動部署並另外看表確認健康。
- VM 寫入要冪等；要加唯一索引時先部署 collector、再建索引。
- 唯一鍵不要包含可能是 NULL 的欄位；上游會回修的資料用 `DO UPDATE` 保留最新。
- 只在特定時段有資料（盤中、開館、季節、事件）的來源，要在清冊 notes 寫清楚預期的空窗，並放寬監控門檻。
- 「0 筆是合法結果」的來源要有 ledger 表當心跳（pla_tracks_runs 是範例）。
- 現值表（video_id 這類）失敗時保留舊值，搭配 TTL，不可清空。
- 個資欄位（負責人、獸醫姓名）不寫進 DB。
- 清冊的 enabled 要反映 production 實況，否則日報不會掃它（global_events 29 小時事件）。

### monitor_signals
監看模式用的公開訊號（2026-12-22 寫好，尚未部署）。一檔多段，各自成敗。

| 段 | 來源 | 頻率 | 注意 |
|---|---|---|---|
| transit | TDX 台鐵、高鐵、四捷運、船班通阻 | 10 分 | 代碼沒有官方說明，只認標題「正常營運／營運正常」為正常，其餘原文照登；空清單當讀不到 |
| blood | 台灣血液基金會首頁血液庫存 | 1 小時 | 只有三級：正常 7 日以上、偏低 4–7 日、急缺 4 日以下；沒有精確天數 |
| outage | 台電計畫性工作停電 d077004 | 6 小時 | 上游每日 01:00 更新；沒有戶數；同一請求號數有多列範圍，要合併計算 |
| cable | 數位部海纜障礙表 | 6 小時 | HTML 表有 rowspan；民國年 |
| fraud | 165 打詐儀錶板 | 3 小時 | Date 是 UTC；財損單位萬元；是受理件數，不是發生日 |
| tsa | TDX 松山機場 FIDS | 10 分 | 只存未來 3 小時的班數、延誤、取消 |
| fuel | 中油主產品牌價（政府資料開放授權） | 6 小時 | 只有現價，歷史靠隨檔累積 |
| lng | 能源署 LNG 月進口量 | 每日 | 進口量不是存量；政府沒有公布即時存量天數 |
| talk | 維基台灣熱門條目、Cofacts | 1 小時 | 維基晚兩天；Cofacts 只取查核為不實者，並去掉網址、帳號、電話；不收 Google 熱搜（含點名真人的未查證傳聞） |
| gps | gpsjam.org 日檔 | 12 小時 | 晚一到兩天；首次補 14 天；未見授權標示，須標註來源 |

使用條款（2026-12-22 查）：台灣血液基金會網站寫明「未經同意不得轉載」，站主 2026-12-22 決定照常顯示庫存狀態並附來源連結；對方若反映就撤下。

- 寫入：不寫 DB。R2 `live/tw/monitor_signals/latest.json`（`max-age=300`）；本機 JSON 每日歸檔 S3 `monitor_signals/archives/`。
- 守門：某段失敗時保留上次內容與 `retrieved_at`，並記 `error`；連續 6 輪失敗才讓收集器報錯。啟動時從 R2 讀回上次檔案接續歷史。

### tfda_drug_shortage
缺藥徵求公告（食藥署藥品供應平台，`dsms.fda.gov.tw`）擋境外 IP，pulse-host 逾時，所以放 HiCloud VM：`external/tw_live_snapshots_vm/collect_tw_snapshots.py drug` → R2 `live/tw/drug_shortage/latest.json`，每 6 小時。只列首頁最近十來則公告，不是完整缺藥清單。
