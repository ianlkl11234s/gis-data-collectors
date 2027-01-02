"""
共用設定模組

從環境變數讀取所有設定，提供預設值。
"""

import os
from pathlib import Path

# 載入 .env 檔案
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass  # dotenv 未安裝時略過

# ============================================================
# 環境偵測
# ============================================================

# 正式環境＝PULSE_ENV=production（pulse-host image 內建）
IS_PRODUCTION = os.getenv('PULSE_ENV', '').lower() == 'production' \
    or os.getenv('ZEABUR') or os.getenv('PRODUCTION')  # 2026-11 過渡，主機 env 改名後移除 ZEABUR／PRODUCTION
IS_DEBUG = os.getenv('DEBUG', '').lower() in ('true', '1', 'yes')

# 實例名稱（用於多實例部署時辨識來源）
INSTANCE_NAME = os.getenv('INSTANCE_NAME', '')

# ============================================================
# TDX API 設定
# ============================================================

TDX_APP_ID = os.getenv('TDX_APP_ID')
TDX_APP_KEY = os.getenv('TDX_APP_KEY')
TDX_AUTH_URL = "https://tdx.transportdata.tw/auth/realms/TDXConnect/protocol/openid-connect/token"
TDX_API_BASE = "https://tdx.transportdata.tw/api/basic"

# TDX 全域 rate limit (req/sec/金鑰)
# TDX 免費/專業方案多為 5 req/sec/金鑰，預設 4 留 1 req/sec buffer
# 所有 TDX collector 的 HTTP 請求（含 token refresh）都會共用此節流器
# 詳見 docs/handbook/sources/tdx.md
TDX_RATE_LIMIT = float(os.getenv('TDX_RATE_LIMIT', '4'))

# ============================================================
# CWA 氣象局 API 設定
# ============================================================

CWA_API_KEY = os.getenv('CWA_API_KEY')
CWA_API_BASE = "https://opendata.cwa.gov.tw/api"
CWA_FILE_API_BASE = "https://opendata.cwa.gov.tw/fileapi/v1/opendataapi"

# ============================================================
# 環境部 MOENV API 設定 (空氣品質)
# ============================================================
# 公開 key 已發布於 data.gov.tw 各資料集頁面，專屬申請：https://data.moenv.gov.tw/
MOENV_API_KEY = os.getenv('MOENV_API_KEY')

# ============================================================
# OpenAQ v3（多國空品測站；X-API-Key，限流 60 次/分、2,000 次/時）
# ============================================================
OPENAQ_API_KEY = os.getenv('OPENAQ_API_KEY')

# ============================================================
# 英國 Met Office Weather DataHub（header apikey；警報與陸地觀測是兩把不同的 key）
# ============================================================
METOFFICE_WARNINGS_API_KEY = os.getenv('METOFFICE_WARNINGS_API_KEY')  # NSWWS 警報，免費 20,000 次/日
METOFFICE_OBS_API_KEY = os.getenv('METOFFICE_OBS_API_KEY')            # Land Observations，免費 360 次/日

# ============================================================
# 水利署 IoT 水資源物聯網 OAuth2（都市淹水感知器 USWG）
# ============================================================
# 註冊：https://iot.wra.gov.tw/SignUp.jsp
# Swagger: https://iot.wra.gov.tw/swagger/v1/swagger.json
IOW_CLIENT_ID     = os.getenv('IOW_CLIENT_ID')
IOW_CLIENT_SECRET = os.getenv('IOW_CLIENT_SECRET')

# === 全球氣候 plan-misty-fog（2026-06-28）===
# CMEMS (Copernicus Marine) — 帳號 username + password (非 email)
COPERNICUSMARINE_SERVICE_USERNAME = os.getenv('COPERNICUSMARINE_SERVICE_USERNAME')
COPERNICUSMARINE_SERVICE_PASSWORD = os.getenv('COPERNICUSMARINE_SERVICE_PASSWORD')
# CAMS (Copernicus Atmosphere Monitoring) — ADS API key
CAMS_API_KEY = os.getenv('CAMS_API_KEY')

# ============================================================
# YouTube Data API v3（yt_live_video_resolver）
# ============================================================
# GCP 專案需啟用 YouTube Data API v3，建 API key 並限制到該 service。
# 配額：search.list 獨立桶 100 calls/day/專案；其餘端點共用 10,000 units/day，PT 午夜重置。
YOUTUBE_API_KEY = os.getenv('YOUTUBE_API_KEY')

# ============================================================
# 儲存設定
# ============================================================

# S3 設定
S3_BUCKET = os.getenv('S3_BUCKET')
S3_ACCESS_KEY = os.getenv('S3_ACCESS_KEY') or os.getenv('AWS_ACCESS_KEY_ID')
S3_SECRET_KEY = os.getenv('S3_SECRET_KEY') or os.getenv('AWS_SECRET_ACCESS_KEY')
S3_REGION = os.getenv('S3_REGION', 'ap-southeast-2')
S3_ENDPOINT = os.getenv('S3_ENDPOINT')  # 用於 MinIO 等相容服務

# Cloudflare R2 設定（影像 CDN 雙寫，AR-11 read-path-cdn）
# 與上方 AWS S3（歸檔）分離，避免影響既有歸檔路徑；R2 走 S3 相容 API（boto3 + endpoint）。
# 4 個變數任一未設 → R2 功能停用（安全 rollout / best-effort，不因 CDN 壞掉丟資料）。
R2_ACCESS_KEY_ID = os.getenv('R2_ACCESS_KEY_ID')
R2_SECRET_ACCESS_KEY = os.getenv('R2_SECRET_ACCESS_KEY')
R2_ENDPOINT_URL = os.getenv('R2_ENDPOINT_URL')
R2_BUCKET = os.getenv('R2_BUCKET', 'mini-tw-pulse')

# === Supabase → S3 backup system (tasks/backup_supabase.py) ===
BACKUP_ENABLED = os.getenv('BACKUP_ENABLED', 'false').lower() == 'true'
BACKUP_DRY_RUN = os.getenv('BACKUP_DRY_RUN', 'false').lower() == 'true'
BACKUP_MANIFEST_PATH = Path(__file__).parent / 'config' / 'backup_manifest.yaml'
# 備份在子行程跑（utils/isolated_task.py）；超過此秒數強制結束（排程的 1200s 只告警）
BACKUP_KILL_TIMEOUT_SEC = int(os.getenv('BACKUP_KILL_TIMEOUT_SEC', '3600'))
# 每日檢查「今天備份有沒有成功」的時間（台北）；要晚於 03:30＋重任務佇列＋kill timeout
BACKUP_WATCHDOG_TIME = os.getenv('BACKUP_WATCHDOG_TIME', '06:30')
# collector thread pool 上限；0＝用 main.py 的預設公式 min(max(10, N+8), 32)
COLLECTOR_POOL_MAX_WORKERS = int(os.getenv('COLLECTOR_POOL_MAX_WORKERS', '0'))
# 主迴圈每隔幾秒呼叫一次 glibc malloc_trim(0)；0＝停用
MALLOC_TRIM_INTERVAL_SEC = int(os.getenv('MALLOC_TRIM_INTERVAL_SEC', '600'))
# 本機磁碟護欄（utils/disk_guard.py）：分警告／嚴重兩級 Telegram 告警，只自動清可丟的輔助檔
DISK_GUARD_ENABLED = os.getenv('DISK_GUARD_ENABLED', 'true').lower() in ('true', '1', 'yes')
DISK_GUARD_INTERVAL_MIN = int(os.getenv('DISK_GUARD_INTERVAL_MIN', '30'))
DISK_GUARD_DATA_WARN_GB = float(os.getenv('DISK_GUARD_DATA_WARN_GB', '0'))   # 0＝不檢查總量
DISK_GUARD_DATA_CRIT_GB = float(os.getenv('DISK_GUARD_DATA_CRIT_GB', '0'))
DISK_GUARD_FREE_WARN_PCT = float(os.getenv('DISK_GUARD_FREE_WARN_PCT', '15'))
DISK_GUARD_FREE_CRIT_PCT = float(os.getenv('DISK_GUARD_FREE_CRIT_PCT', '10'))
DISK_GUARD_TMP_MAX_AGE_HOURS = float(os.getenv('DISK_GUARD_TMP_MAX_AGE_HOURS', '24'))
DISK_GUARD_MEMWATCH_KEEP_DAYS = int(os.getenv('DISK_GUARD_MEMWATCH_KEEP_DAYS', '14'))
DISK_GUARD_RECEIPT_KEEP_DAYS = int(os.getenv('DISK_GUARD_RECEIPT_KEEP_DAYS', '30'))
DISK_GUARD_REALERT_HOURS = float(os.getenv('DISK_GUARD_REALERT_HOURS', '6'))
DISK_GUARD_RESUME_MARGIN_PCT = float(os.getenv('DISK_GUARD_RESUME_MARGIN_PCT', '3'))  # 嚴重時暫停寫原始檔；需回復到門檻再多此百分點才恢復
BACKUP_STATIC_STORAGE_CLASS = os.getenv('BACKUP_STATIC_STORAGE_CLASS', 'GLACIER_IR')
BACKUP_REALTIME_STORAGE_CLASS = os.getenv('BACKUP_REALTIME_STORAGE_CLASS', 'STANDARD')
BACKUP_STATEMENT_TIMEOUT_MS = int(os.getenv('BACKUP_STATEMENT_TIMEOUT_MS', '300000'))

# === 每日軌跡凍結匯出 (scripts/export_daily_trails.py) ===
# Supabase 的 live.*_trails_daily 是滾動視窗（bus / bus_intercity 3 天、ship 7 天、
# flight 7~9 天），不每天凍結成 S3 靜態檔就永久遺失。
# ⚠️ 預設 false 且只能在「單一實例」開：這個 job 打共用 DB、寫共用 manifest
#    （get → merge → put 非原子），兩個實例同時跑會互相覆蓋掉對方寫的 dates。
TRAILS_EXPORT_ENABLED = os.getenv('TRAILS_EXPORT_ENABLED', 'false').lower() in ('true', '1', 'yes')
# 02:00 為容器本地時間，Dockerfile 已設 TZ=Asia/Taipei。
# 依據：summary 表 refreshed_at 顯示每日資料 01:00~01:20 才定版，早於此會匯到半成品。
TRAILS_EXPORT_TIME = os.getenv('TRAILS_EXPORT_TIME', '02:00')
# 軌跡匯出在子行程跑；超過此秒數強制結束（排程的 1200s 只告警）
TRAILS_EXPORT_KILL_TIMEOUT_SEC = int(os.getenv('TRAILS_EXPORT_KILL_TIMEOUT_SEC', '3600'))

# === 全球重大事件每月期別檔 (tasks/global_event_months.py) ===
# 候選表只在 Supabase 留 180 天；每天唯讀產「本月（未完結）＋上個月」的期別檔，寫 S3 deploy-assets/static-rpc/
# （正本）並在 R2_* 齊全時同寫 R2 site/static-rpc/（網站 /static-rpc/ 公開）。
# ⚠️ 預設 false：部署後不會自己開始寫檔。開啟方式：pulse-host 環境設定加 GLOBAL_EVENT_MONTHS_ENABLED=true 後重啟容器。
GLOBAL_EVENT_MONTHS_ENABLED = os.getenv('GLOBAL_EVENT_MONTHS_ENABLED', 'false').lower() in ('true', '1', 'yes')
# 容器本地時間（TZ=Asia/Taipei）；避開 02:00 軌跡匯出與整點收集
GLOBAL_EVENT_MONTHS_TIME = os.getenv('GLOBAL_EVENT_MONTHS_TIME', '04:30')
# 公開空間（R2）保留最近幾個月（含本月）；更早的月檔由本工作從 R2 移除，S3 正本不刪（站主 2026-11-24「最多留六個月」）
GLOBAL_EVENT_MONTHS_KEEP_MONTHS = int(os.getenv('GLOBAL_EVENT_MONTHS_KEEP_MONTHS', '6'))

# === 城市聲景（sound_atlas/；設計見 docs/sound-atlas-live/DESIGN.md）===
# 兩個開關預設都關。開了也只寫本機目錄（dry-run），要上傳 R2 另開 SOUND_ATLAS_UPLOAD_ENABLED。
# ⚠️ 只能在單一實例開：分片 key 依時間決定，兩個實例會搶同一個 key。
SOUND_ATLAS_LIVE_ENABLED = os.getenv('SOUND_ATLAS_LIVE_ENABLED', 'false').lower() in ('true', '1', 'yes')
SOUND_ATLAS_DAILY_ENABLED = os.getenv('SOUND_ATLAS_DAILY_ENABLED', 'false').lower() in ('true', '1', 'yes')
SOUND_ATLAS_UPLOAD_ENABLED = os.getenv('SOUND_ATLAS_UPLOAD_ENABLED', 'false').lower() in ('true', '1', 'yes')
# 即時每 10 分在 :x9 跑（雨量站、VD 都在 :x0 前後收、雷達幀約晚 5–10 分才公開）
SOUND_ATLAS_LIVE_MINUTE_OFFSET = int(os.getenv('SOUND_ATLAS_LIVE_MINUTE_OFFSET', '9'))
# 每日檔：等 02:00 軌跡凍結匯出（trails/flights/<D>.json.gz），以及 HiCloud VM 03:37 上傳河川水位歸檔
# （river_water_level 11-30 起搬到 VM，主機沒有本機檔，只能讀 S3 歸檔）之後。2026-12-18 由 02:40 改 04:10。
SOUND_ATLAS_DAILY_TIME = os.getenv('SOUND_ATLAS_DAILY_TIME', '04:10')
SOUND_ATLAS_DAILY_KILL_TIMEOUT_SEC = int(os.getenv('SOUND_ATLAS_DAILY_KILL_TIMEOUT_SEC', '1800'))
# 即時讀 live.flight_positions（唯讀、有時間窗與 LIMIT）；關掉＝飛機族標 disabled（前端無法判斷）
# 預設關（2026-11-16 使用者決定：要讀，但部署時明確開）
SOUND_ATLAS_AVIATION_LIVE_ENABLED = os.getenv('SOUND_ATLAS_AVIATION_LIVE_ENABLED', 'false').lower() in ('true', '1', 'yes')
# 雷達幀公開網址（O-A0058-005 已由 cwa_satellite 收集器上傳 R2 公開網域）
SOUND_ATLAS_RADAR_BASE_URL = os.getenv('SOUND_ATLAS_RADAR_BASE_URL', 'https://data.itsmigu.com/imagery/cwa')
# R2 保留（只在 SOUND_ATLAS_UPLOAD_ENABLED 時由每日段清理；只刪 sound-atlas/v1/live|daily/<日期>/ 前綴）
SOUND_ATLAS_LIVE_RETENTION_DAYS = int(os.getenv('SOUND_ATLAS_LIVE_RETENTION_DAYS', '14'))
SOUND_ATLAS_DAILY_RETENTION_DAYS = int(os.getenv('SOUND_ATLAS_DAILY_RETENTION_DAYS', '180'))
SOUND_ATLAS_PRUNE_MAX_DATES = int(os.getenv('SOUND_ATLAS_PRUNE_MAX_DATES', '7'))
# 即時某一族連續 error 幾次才告警（6 次＝1 小時）
SOUND_ATLAS_FAMILY_ERROR_ALERT_RUNS = int(os.getenv('SOUND_ATLAS_FAMILY_ERROR_ALERT_RUNS', '6'))

# 歸檔設定
ARCHIVE_ENABLED = os.getenv('ARCHIVE_ENABLED', 'true').lower() in ('true', '1', 'yes')
ARCHIVE_RETENTION_DAYS = int(os.getenv('ARCHIVE_RETENTION_DAYS', '7'))  # 本地保留天數（預設全域）
ARCHIVE_TIME = os.getenv('ARCHIVE_TIME', '03:00')  # 每日歸檔時間 (HH:MM)

# 單一 collector 的本地保留天數覆寫（留空則套用 ARCHIVE_RETENTION_DAYS）
# 環境變數格式：{NAME}_ARCHIVE_RETENTION_DAYS，例如 IOT_WRA_ARCHIVE_RETENTION_DAYS=3
# 目錄名稱（collector_name）→ retention 天數
COLLECTOR_RETENTION_OVERRIDES = {
    name: int(os.environ[f'{name.upper()}_ARCHIVE_RETENTION_DAYS'])
    for name in ('iot_wra', 'bus', 'bus_intercity', 'youbike', 'train',
                 'jma_amedas', 'jma_warnings', 'jma_quake', 'jma_raster', 'jma_seasonal', 'jma_ocean_env',
                 'ship_ais', 'flight_fr24', 'flight_fr24_zone', 'freeway_vd',
                 'satellite', 'cwa_satellite', 'temperature', 'weather',
                 'air_quality', 'air_quality_microsensors', 'taichung_microsensors', 'air_quality_imagery',
                 'foursquare_poi', 'ncdr_alerts', 'rain_gauge_realtime',
                 'river_water_level', 'groundwater_level', 'water_reservoir',
                 'water_reservoir_daily_ops', 'news_events', 'cwa_marine_observation',
                 'isohe_port_marine', 'cloudflare_radar', 'ioda_internet_health',
                 'ripe_atlas_internet_health', 'global_events',
                 'colife_pm25', 'pelyr_vessels')
    if os.getenv(f'{name.upper()}_ARCHIVE_RETENTION_DAYS')
}
# High-volume marine snapshots use the documented three-day local recovery
# window even when the deployment dashboard omits an explicit override.
COLLECTOR_RETENTION_OVERRIDES.setdefault('cwa_marine_observation', 3)
COLLECTOR_RETENTION_OVERRIDES.setdefault('isohe_port_marine', 3)
# JMA：本地只需撐到隔天 03:00 歸檔驗證完成；冷資料在 S3（ADR-0021，2026-10-09）
for _jma_name in ('jma_amedas', 'jma_warnings', 'jma_quake', 'jma_raster', 'jma_seasonal', 'jma_ocean_env'):
    COLLECTOR_RETENTION_OVERRIDES.setdefault(_jma_name, 2)
# colife_pm25 一輪約 1 萬列 JSON、每 10 分鐘一輪：本地只撐到歸檔驗證完成
COLLECTOR_RETENTION_OVERRIDES.setdefault('colife_pm25', 2)
COLLECTOR_RETENTION_OVERRIDES.setdefault('pelyr_vessels', 2)  # 同上：每 10 分鐘約 2 千列
COLLECTOR_RETENTION_OVERRIDES.setdefault('cloudflare_radar', 3)
COLLECTOR_RETENTION_OVERRIDES.setdefault('ioda_internet_health', 3)
COLLECTOR_RETENTION_OVERRIDES.setdefault('ripe_atlas_internet_health', 3)
COLLECTOR_RETENTION_OVERRIDES.setdefault('global_events', 3)


def get_retention_days(collector_name: str) -> int:
    """回傳特定 collector 的本地保留天數，fallback 到全域設定。"""
    return COLLECTOR_RETENTION_OVERRIDES.get(collector_name, ARCHIVE_RETENTION_DAYS)

# Global events production handoff. Safe defaults keep the collector disabled.
OPENROUTER_API_KEY = os.getenv('OPENROUTER_API_KEY', '')
GLOBAL_EVENTS_RAW_RETENTION_HOURS = int(os.getenv('GLOBAL_EVENTS_RAW_RETENTION_HOURS', '72'))
GLOBAL_EVENTS_MAX_FILES_PER_STREAM = int(os.getenv('GLOBAL_EVENTS_MAX_FILES_PER_STREAM', '8'))
# 落後超過 CATCHUP_LAG_HOURS 時，單輪放寬到 CATCHUP_FILES_PER_STREAM 檔以追回進度
GLOBAL_EVENTS_CATCHUP_FILES_PER_STREAM = int(os.getenv('GLOBAL_EVENTS_CATCHUP_FILES_PER_STREAM', '24'))
GLOBAL_EVENTS_CATCHUP_LAG_HOURS = float(os.getenv('GLOBAL_EVENTS_CATCHUP_LAG_HOURS', '6'))
# master index 真實缺洞：單輪最多跳過幾個 slot（避免大洞讓單輪掃太久）
GLOBAL_EVENTS_MAX_SKIP_SLOTS = int(os.getenv('GLOBAL_EVENTS_MAX_SKIP_SLOTS', '96'))
# 已進 index 但超過此時數仍抓不到 ZIP → 視為缺洞跳過，不再永久卡住 cursor
GLOBAL_EVENTS_ARTIFACT_STALE_HOURS = float(os.getenv('GLOBAL_EVENTS_ARTIFACT_STALE_HOURS', '6'))
# 待評估佇列保鮮期；過期候選只記 receipt 不再送 LLM（新鮮度優先）
GLOBAL_EVENTS_PENDING_TTL_HOURS = int(os.getenv('GLOBAL_EVENTS_PENDING_TTL_HOURS', '48'))
# 單輪 Stage1 送件軟預算（秒），留餘裕給 COLLECT_TIMEOUT=1800
GLOBAL_EVENTS_STAGE1_BUDGET_SECONDS = int(os.getenv('GLOBAL_EVENTS_STAGE1_BUDGET_SECONDS', '1200'))
GLOBAL_EVENTS_INITIAL_SLOTS = int(os.getenv('GLOBAL_EVENTS_INITIAL_SLOTS', '4'))
GLOBAL_EVENTS_PRODUCER_GIT_COMMIT = os.getenv('GLOBAL_EVENTS_PRODUCER_GIT_COMMIT', '')
# 「AI 未判讀」機器欄位 assessment_note：gis-platform migration 566 套用後才可設 true，
# 否則舊版 ingest 白名單會整批拒收。未開啟時只寫白話 reason_zh_tw（固定句，前端逐字比對）。
GLOBAL_EVENTS_ASSESSMENT_NOTE_ENABLED = os.getenv('GLOBAL_EVENTS_ASSESSMENT_NOTE_ENABLED', 'false').lower() in ('true', '1', 'yes')
# 語意連結（gis-platform migration 580）：候選寫入成功後，對已判讀候選算 embedding、寫連結。
# 預設關；部署前須站主同意。需 OPENROUTER_API_KEY；向量存 DATA_DIR/global_events/，副本與連結上 S3 global_events/archives/semantic_links/。
GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED = os.getenv('GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED', 'false').lower() in ('true', '1', 'yes')
GLOBAL_EVENTS_QWEN_MODEL = os.getenv('GLOBAL_EVENTS_QWEN_MODEL', 'qwen/qwen3.7-flash')
# OpenRouter models fallback（逗號分隔）；留空＝行為與請求 body 完全不變
GLOBAL_EVENTS_QWEN_FALLBACK_MODELS = os.getenv('GLOBAL_EVENTS_QWEN_FALLBACK_MODELS', '')
GLOBAL_EVENTS_QWEN_TIMEOUT = int(os.getenv('GLOBAL_EVENTS_QWEN_TIMEOUT', '90'))
GLOBAL_EVENTS_QWEN_MAX_CANDIDATES = int(os.getenv('GLOBAL_EVENTS_QWEN_MAX_CANDIDATES', '100'))
GLOBAL_EVENTS_QWEN_CHUNK_SIZE = int(os.getenv('GLOBAL_EVENTS_QWEN_CHUNK_SIZE', '10'))
GLOBAL_EVENTS_QWEN_MAX_OUTPUT_TOKENS = int(os.getenv('GLOBAL_EVENTS_QWEN_MAX_OUTPUT_TOKENS', '8192'))
# Post-hoc provider-cost alert, not a hard pre-request spend ceiling.
GLOBAL_EVENTS_QWEN_MAX_COST_USD = float(os.getenv('GLOBAL_EVENTS_QWEN_MAX_COST_USD', '0.02'))
GLOBAL_EVENTS_STANDARD_INDEX = os.getenv('GLOBAL_EVENTS_STANDARD_INDEX', 'https://data.gdeltproject.org/gdeltv2/masterfilelist.txt')
GLOBAL_EVENTS_TRANSLATION_INDEX = os.getenv('GLOBAL_EVENTS_TRANSLATION_INDEX', 'https://data.gdeltproject.org/gdeltv2/masterfilelist-translation.txt')

# 本地儲存路徑
# pulse-host 把 /srv/pulse/collector 掛載在 /data，優先使用環境變數 DATA_DIR
if os.getenv('DATA_DIR'):
    LOCAL_DATA_DIR = Path(os.getenv('DATA_DIR'))
elif IS_PRODUCTION:
    LOCAL_DATA_DIR = Path('/data')  # pulse-host 容器掛載點
else:
    LOCAL_DATA_DIR = Path(__file__).parent / 'data'

# ============================================================
# Supabase 設定
# ============================================================

SUPABASE_ENABLED = os.getenv('SUPABASE_ENABLED', 'false').lower() in ('true', '1', 'yes')
SUPABASE_DB_URL = os.getenv('SUPABASE_DB_URL')  # Supavisor Transaction mode (port 6543)
SUPABASE_BUFFER_INTERVAL = int(os.getenv('SUPABASE_BUFFER_INTERVAL', '5'))  # buffer 重試間隔（分鐘）
# Buffer 目錄檔數上限（比照 external/vm_common/vm_buffer.py 的 MAX_BUFFER_FILES 模式）：
# DB 長時間不可用時，寫新 buffer 檔前超量先刪最舊並記 warning，防 /data volume 塞爆。
# 3 天 age 丟棄邏輯（BUFFER_MAX_AGE_DAYS）另行保留，兩者獨立。
SUPABASE_BUFFER_MAX_FILES = int(os.getenv('SUPABASE_BUFFER_MAX_FILES', '500'))
# 寫入韌性：避免 DB hang 時整條寫入鏈卡死（單連線 + 單 RLock）
SUPABASE_CONNECT_TIMEOUT = int(os.getenv('SUPABASE_CONNECT_TIMEOUT', '10'))        # 建線 timeout（秒）
SUPABASE_STATEMENT_TIMEOUT_MS = int(os.getenv('SUPABASE_STATEMENT_TIMEOUT_MS', '30000'))  # 單筆語句 timeout（毫秒）
# marine canonical write: only rows within N hours of the latest valid DB observation per station/metric are sent
# (docs/investigations/2026-10-12-marine-write-stall.md). Corrections older than this window stay only in the raw archive.
MARINE_WRITE_LOOKBACK_HOURS = float(os.getenv('MARINE_WRITE_LOOKBACK_HOURS', '3'))
# CWA 海象固定觸發分鐘（避開 DB cron :14 ship trails／:15 temperature／:40 marine hourly）
CWA_MARINE_OBSERVATION_MINUTES = tuple(
    int(m) for m in os.getenv('CWA_MARINE_OBSERVATION_MINUTES', '7,22,37,52').split(',') if m.strip()
)
# CWA 大潮／長浪：data.gov.tw 標每 1 小時；2026-11-21 觀察到 16:50、17:10 各更新一次（過去 8 小時視窗）→ 每小時 :56 抓即可
CWA_MARINE_ALERTS_MINUTES = tuple(
    int(m) for m in os.getenv('CWA_MARINE_ALERTS_MINUTES', '56').split(',') if m.strip()
)
# 溫度網格固定觸發分鐘：氣象署每小時的新檔約 :10～:13 換上，在這附近抓會拿到舊檔、漏掉那一小時
# （pulse-board #422）。:12 趕 DB cron :15 的畫面彙總，:28 補漏。一小時抓兩次要靠
# TABLE_MAP['temperature'] 的 history_once_per_observed_at 擋重複，兩者不可拆開。
TEMPERATURE_MINUTES = tuple(
    int(m) for m in os.getenv('TEMPERATURE_MINUTES', '12,28').split(',') if m.strip()
)
# 連線池：取代舊「一條 conn + RLock」設計，避免單條連線 wedge 連鎖卡住所有 collector
SUPABASE_POOL_MIN = int(os.getenv('SUPABASE_POOL_MIN', '2'))                       # pool 最小連線數
# 預設 15；主站（Zeabur data-collectors-gomn）env 覆寫為 30。2026-07-05：db.py borrow()
# 加 pool pre-ping（PR #33）修掉 connection already closed 後，殘留錯誤轉為「borrow timeout
# — 所有連線都 busy」（尖峰 15 條不夠 + pre-ping 每次多一次 SELECT 1 往返）。Postgres
# max_connections=90、實際僅用 ~24，餘量足 → 拉到 30。若之後仍 borrow timeout，改走
# idle-threshold pre-ping（熱連線跳過 SELECT 1），別再無腦加大。
SUPABASE_POOL_MAX = int(os.getenv('SUPABASE_POOL_MAX', '15'))                      # pool 最大連線數（並發上限）
SUPABASE_BORROW_TIMEOUT_SEC = float(os.getenv('SUPABASE_BORROW_TIMEOUT_SEC', '5')) # 借連線 timeout（秒）— 借不到就 buffer
# Watchdog：主迴圈 heartbeat 超過此秒數沒更新 → 判定卡死
HEALTH_MAX_LOOP_SILENCE = int(os.getenv('HEALTH_MAX_LOOP_SILENCE', '120'))
# 進程內 watchdog：心跳過期時 os._exit(1) 自我了斷 → 容器崩潰 → 平台重啟
# （Zeabur 不會因 runtime unhealthy 重啟容器，但會重啟崩潰的進程，故走自殺式）
HEALTH_WATCHDOG_ENABLED = os.getenv('HEALTH_WATCHDOG_ENABLED', 'true').lower() in ('true', '1', 'yes')

# ============================================================
# API 設定
# ============================================================

API_KEY = os.getenv('API_KEY')  # 用於 HTTP API 認證
API_PORT = int(os.getenv('API_PORT', '8080'))

# ============================================================
# 通知設定
# ============================================================

# 2026-11 起只走 Telegram：主機 collector.env 沒有 WEBHOOK_URL／LINE_TOKEN，
# webhook 與 LINE Notify 路徑已移除（LINE Notify 服務本身也已於 2025-03 終止）。
SLACK_WEBHOOK = os.getenv('SLACK_WEBHOOK')

# Telegram Bot
TELEGRAM_BOT_TOKEN = os.getenv('TELEGRAM_BOT_TOKEN')
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID')

# 每日報告
DAILY_REPORT_ENABLED = os.getenv('DAILY_REPORT_ENABLED', 'true').lower() in ('true', '1', 'yes')
DAILY_REPORT_TIME = os.getenv('DAILY_REPORT_TIME', '08:00')  # 每日報告時間 (HH:MM)
# 每週 DB 效能體檢（tasks/db_efficiency_audit.py）：週一在日報前跑，有發現才併進當天日報 🟡
DB_AUDIT_ENABLED = os.getenv('DB_AUDIT_ENABLED', 'true').lower() in ('true', '1', 'yes')
DB_AUDIT_TIME = os.getenv('DB_AUDIT_TIME', '07:30')  # 週一 HH:MM（容器時區，與 DAILY_REPORT_TIME 同）

# 告警分級（utils/alerting.py；規則見 docs/handbook/operations.md §1）
# 收集器即時告警只看「多久沒新資料」（tasks/staleness_watch.py；門檻 alerting.staleness_threshold_min）
STALE_ALERT_ENABLED = os.getenv('STALE_ALERT_ENABLED', 'true').lower() in ('true', '1', 'yes')
STALE_CHECK_INTERVAL_MIN = int(os.getenv('STALE_CHECK_INTERVAL_MIN', '15'))
# 以下只決定日報 🟡「現在還壞的」（連續失敗本身不發即時訊息）：
# 高頻 collector：連續 N 次且第一次失敗至今 ≥ ALERT_MIN_DURATION_MIN 分鐘
CONSECUTIVE_ERROR_THRESHOLD = int(os.getenv('CONSECUTIVE_ERROR_THRESHOLD', '3'))
ALERT_MIN_DURATION_MIN = int(os.getenv('ALERT_MIN_DURATION_MIN', '15'))
# 間隔 ≥ 這麼多分鐘算「每日類」：改用 ALERT_DAILY_N，不加時間條件
ALERT_DAILY_INTERVAL_MIN = int(os.getenv('ALERT_DAILY_INTERVAL_MIN', '360'))
ALERT_DAILY_N = int(os.getenv('ALERT_DAILY_N', '2'))
# 已知常瞬斷上游的放寬門檻：「name:N:分鐘」，逗號分隔
ALERT_OVERRIDES = os.getenv('ALERT_OVERRIDES', 'news_events:6:60,twse_market_index:5:30')
# 🔴 進 alerting 後超過這麼多小時仍未恢復，補送一次「仍未恢復」，之後只在日報出現
ALERT_STILL_DOWN_HOURS = float(os.getenv('ALERT_STILL_DOWN_HOURS', '24'))
# 日報送出後 ping（healthchecks.io 死人開關）；空值跳過
HC_DAILY_REPORT_PING_URL = os.getenv('HC_DAILY_REPORT_PING_URL', '')

# 磁碟空間告警門檻（MB）
DISK_ALERT_THRESHOLD_MB = int(os.getenv('DISK_ALERT_THRESHOLD_MB', '35000'))  # 預設 35GB

# S3 費用估算（USD/GB/月，ap-southeast-2 2026 定價）
# S3_PRICE_PER_GB 保留為舊介面（=Standard 價），供 fallback
S3_PRICE_PER_GB = float(os.getenv('S3_PRICE_PER_GB', '0.025'))
# 按 storage class 分級估算；未列出的 class 會 fallback 到 STANDARD 價
# 對應 bucket lifecycle：0-30d STANDARD → 30-90d STANDARD_IA → 90+ GLACIER_IR
S3_PRICE_BY_STORAGE_CLASS = {
    'STANDARD': float(os.getenv('S3_PRICE_STANDARD', '0.025')),
    'STANDARD_IA': float(os.getenv('S3_PRICE_STANDARD_IA', '0.0138')),
    'ONEZONE_IA': float(os.getenv('S3_PRICE_ONEZONE_IA', '0.011')),
    'INTELLIGENT_TIERING': float(os.getenv('S3_PRICE_INTELLIGENT_TIERING', '0.025')),
    'GLACIER_IR': float(os.getenv('S3_PRICE_GLACIER_IR', '0.005')),
    'GLACIER': float(os.getenv('S3_PRICE_GLACIER', '0.0045')),
    'DEEP_ARCHIVE': float(os.getenv('S3_PRICE_DEEP_ARCHIVE', '0.002')),
    'REDUCED_REDUNDANCY': float(os.getenv('S3_PRICE_REDUCED_REDUNDANCY', '0.024')),
}

# ============================================================
# 收集器設定
# ============================================================
# 每個 collector 的 {PREFIX}_ENABLED / {PREFIX}_INTERVAL 改由 _COLLECTOR_TOGGLES
# 迴圈生成，降低重複樣板。新增 collector 時：
#   1. 在 _COLLECTOR_TOGGLES 加一筆 (prefix, default_enabled, default_interval)
#   2. 對照的 class / required_env 在 collectors/registry.py 定義
# 特殊變數（*_CITIES、*_AIRPORTS、bbox、憑證等）仍保留個別宣告。

def _env_bool(key: str, default: bool) -> bool:
    return os.getenv(key, 'true' if default else 'false').lower() in ('true', '1', 'yes')


# (prefix, enabled_default, interval_default_minutes)
_COLLECTOR_TOGGLES = (
    ('YOUBIKE',                      True,  10),  # 2026-06 擴張至全台 12 城（實測有 YouBike/Moovo 站點），interval 15→10
    ('WEATHER',                      True,  60),
    ('VD',                           False, 5),
    ('FREEWAY_VD',                   True,  10),
    ('ROAD_CONGESTION',              False, 5),    # 省道全國 + 市區 5 縣市實測堪用
    ('TEMPERATURE',                  True,  60),
    ('PARKING',                      False, 15),  # OnStreet 路邊（既有，221 補 Supabase 寫入）
    ('PARKING_OFFSTREET',            False, 15),  # OffStreet 路外場館 3 變體（City/SA/Tourism）
    ('PARKING_REF',                  False, 43200),  # 停車靜態座標 ref（月更），直接 SQL 寫 spatial.parking_segments_ref / parking_lots_ref
    ('BUS',                          True,  2),    # 22 城擴充後預設 2 分鐘
    ('BUS_INTERCITY',                False, 2),
    ('TOURIST_SHUTTLE',              False, 2),  # 台灣好行 A1 全國單一端點
    ('TRA_TRAIN',                    True,  2),
    ('TRA_STATIC',                   True,  1440),
    ('RAIL_TIMETABLE',               True,  240),  # Today 班表會日內修訂；每 4 小時刷新並允許 degraded fallback 後重試
    ('SHIP_TDX',                     False, 2),
    ('SHIP_AIS',                     False, 10),  # ⚠️ Taiwan IP required — 跑在 HiCloud VM，Zeabur 端強制關閉，見 docs/EXTERNAL_COLLECTORS.md
    ('AISSTREAM',                    False, 1),   # 常駐 WebSocket；由 main.py 另行啟動，不走 interval scheduler
    ('GFW_VESSEL_PRESENCE',          False, 1440), # GFW 4Wings daily; token + license gate required
    ('FLIGHT_FR24',                  False, 5),
    ('FLIGHT_FR24_ZONE',             False, 5),
    ('FLIGHT_OPENSKY',               False, 5),
    ('EARTHQUAKE',                   True,  15),   # 有感地震報告 + 逐站觀測 + 海嘯資訊（事件驅動，15 分鐘才追得上）
    ('EARTHQUAKE_CATALOG',           False, 1440), # CWA E-A0073-001 本年度正式地震目錄（含無感，半年更新一批）；每日比對有新才寫
    ('EARTHQUAKE_TOWN_INTENSITY',    False, 15),   # CWA E-A0015-005 全台 368 鄉鎮震度（S3 免金鑰，只留最新一次 → 靠本表存歷史）
    ('EARTHQUAKE_SHAKEMAP_GRID',     False, 15),   # NCDR EQ1 全台 2.5km 網格 4,377 格（免金鑰，只留最新一次；event_time 守門避免重寫）
    ('EARTHQUAKE_MOMENT_TENSOR',     False, 30),   # 中研院 AutoBATS 震源機制解（無清單端點，靠 CWA 事件清單逐一查；UTC 秒級對時）
    ('SATELLITE',                    False, 120),  # TLE 每 8-24h 更新，2 小時足夠
    ('LAUNCH',                       False, 15),  # LL2 免費 tier ~15 calls/hr，15min 安全（4 calls/hr）
    ('CWA_SATELLITE',                True,  10),
    ('CWA_MARINE_OBSERVATION',       False, 15),  # O-B0076 + O-B0075 rolling 48h; CWA 官方整合入口
    ('CWA_MARINE_ALERTS',            False, 60),  # B8 N16：O-B0069 大潮＋O-B0070 長浪警戒（公開 S3、免金鑰）→ R2 live/tw/cwa_tide_swell_alerts/，不寫 DB
    ('MONITOR_SIGNALS',              False, 10),  # 監看模式：營運通阻、血液庫存、計畫停電、海纜障礙、165 詐騙 → R2 live/tw/monitor_signals/，不寫 DB
    ('CDC_DENGUE_CLUSTER',           False, 1440), # B8 N02：疾管署登革熱聚集區（擋境外 IP，正式跑 HiCloud VM；pulse-host 維持 false）→ R2 live/tw/dengue_cluster/
    ('MOTCMPB_NAV_NOTICES',          False, 60),  # B8 N03：航港局航船布告（擋境外 IP，正式跑 HiCloud VM；pulse-host 維持 false）→ R2 live/tw/nav_notices/
    ('ISOHE_PORT_MARINE',            False, 10),  # Taiwan IP required; production runs through external HiCloud mirror
    ('NCDR_ALERTS',                  True,  15),
    ('CLOUDFLARE_RADAR',             False, 5),   # repo safe default false；production env 自 2026-08-31 啟用 5min
    ('IODA_INTERNET_HEALTH',         False, 5),   # repo safe default false；production env 5min；raw internal only
    ('RIPE_ATLAS_INTERNET_HEALTH',    False, 5),   # reviewed public measurements only；raw/internal aggregates 不公開
    ('RIPE_RIS_LIVE',                 False, 5),   # 常駐 WebSocket；main.py 另行啟動，replicas=1 hard gate
    ('FOURSQUARE_POI',               False, 43200),  # 每 30 天
    ('AIR_QUALITY_IMAGERY',          False, 60),
    ('AIR_QUALITY',                  False, 60),
    ('AIR_QUALITY_MICROSENSORS',     False, 5),
    ('COLIFE_PM25',                  False, 10),  # 民生公共物聯網環境部 PM2.5 微型感測 → live.micro_sensor_current source='colife_epa'（只留最新值；先套 gis-platform mig 595 再開）
    ('PELYR_VESSELS',                False, 10),  # 日本周邊即時船位（Pelyr 免費版，站主限定）→ live.pelyr_vessels_current（只留最新值；先套 gis-platform mig 597 再開）
    ('TAICHUNG_MICROSENSORS',        False, 10),  # ⚠️ 2026-12-11 起改跑 HiCloud VM（external/taichung_microsensors_vm/），VM 驗證後 pulse-host 設 false。COL-MICRO-1：臺中市微型感測（data.gov.tw 152428，免金鑰，上游每 10 分鐘）→ live.micro_sensor_readings source='taichung'
    ('WATER_RESERVOIR',              False, 60),   # ⚠️ 2026-11-30 起跑 HiCloud VM（external/wra_vm/），pulse-host 維持 false；水庫水情＋基本資料
    ('RIVER_WATER_LEVEL',            False, 10),   # ⚠️ 2026-11-30 起跑 HiCloud VM（external/wra_vm/），pulse-host 維持 false；河川水位
    ('RAIN_GAUGE_REALTIME',          False, 10),
    ('GROUNDWATER_LEVEL',            False, 60),  # ⚠️ 2026-11-30 起跑 HiCloud VM（external/wra_vm/），pulse-host 維持 false；原始每 10 分鐘更新，但資料量大
    ('WATER_RESERVOIR_DAILY_OPS',    False, 1440),  # ⚠️ 2026-11-30 起跑 HiCloud VM（external/wra_vm/），pulse-host 維持 false；官方 09:30 前更新
    ('WRA_DROUGHT_ALERT',            False, 1440),  # ⚠️ 2026-11-30 起跑 HiCloud VM（external/wra_vm/），pulse-host 維持 false；水情燈號 daily（上游不定期，hash 比對去重）
    ('WATER_OUTAGE',                 False, 60),   # 台水停水公告（無金鑰；上游只給目前公告中的案件）；gis-platform mig 593
    ('TAOYUAN_WATER_LEVEL',          False, 10),   # 桃園市自建水位站 148 站（無金鑰；上游只給各站最新一筆）；gis-platform mig 594
    ('IOT_WRA',                      False, 60),   # 水利署 IoT 7 類站點整合收集（河川/地下水/閘門/沖刷/流量/堤防/揚塵）；repo 預設 60，正式 env 覆寫為 10（live.iot_wra_measurements.collected_at 每 10 分一批）
    ('USWG',                         False, 10),   # 都市淹水感知器（OAuth2，1999 站全國淹水深度即時，rain-impact 用）
    ('PRECIPITATION_RASTER',         False, 60),   # 水利署累積雨量柵格圖 PNG（共用 IOW_CLIENT_*，每小時 4 張 ch=1/3/6/24）
    ('WASTE_POSITIONS',              False, 2),    # ⚠️ 跑在 HiCloud VM（Zeabur 端強制關閉，見 docs/EXTERNAL_COLLECTORS.md）— 對齊 NTPC 官方 2 分頻率
    ('WASTE_MATCH',                  False, 5),    # 垃圾車 OSRM map-matching，輸出 matched daily pre-aggregate
    ('ROAD_EVENT_LIVE',              False, 5),    # TDX RoadEvent LiveEvent (freeway+highway+city)
    ('ROAD_EVENT_PLANNED',           False, 720),  # TDX RoadEvent Event/City（預告型，12 hr）
    ('ER_HOSPITAL_REALTIME',         False, 15),   # ⚠️ 2026-12-11 起改跑 HiCloud VM（external/er_hospital_vm/），VM 驗證後 pulse-host 設 false。健保署重度級急診即時量能（來源每 15 分更新，無金鑰，無歷史）
    ('POWER_TAIPOWER',               False, 10),   # 台電即時電力供需（系統供需+各機組+區域用電，來源每 10 分更新，無金鑰）；⚠️ 2026-11-30 起跑 HiCloud VM（external/taipower_vm/），pulse-host 維持 false
    # ⚠️ 上游自 2026-07-10 起靜默斷供（端點 200 但永遠只有標題行）→ interval 1→30 省請求。
    #    **恢復時必須立刻調回 1**：端點是 1min 整檔覆寫，每批只存在 60 秒，30 分鐘會漏 29/30。
    #    collector 偵測到恢復會發 Telegram 提醒（_maybe_notify_recovery）。替代源見 LIGHTNING_CWA。
    ('LIGHTNING_EVENTS',             False, 30),   # ⚠️ 跑 HiCloud VM（external/taipower_vm/）。台電落雷即時 (nid 61139；event_id+dedup_hash 去重；S3 archive 3 天/Supabase raw 7 天 + analytics.lightning_daily_summary 永久)
    ('LIGHTNING_CWA',                False, 5),    # 氣象署落雷 O-A0039-001（KMZ，滾動 1hr 視窗每 5 分更新）；寫同表 source='cwa'。台電自 2026-07-10 起端點活著但永遠空檔 → 本源為替代兼交叉驗證
    ('NUCLEAR_RADIATION',            False, 15),   # ⚠️ 跑 HiCloud VM（external/taipower_vm/）。核設施環境輻射劑量 (nid 42326，51 站，UTF-8 BOM，>30min stale；S3 archive 14 天/Supabase measurements 30 天 + analytics.nuclear_radiation_daily 永久)
    ('WIC_SEWER',                    False, 10),   # 北市雨水下水道水位 (233 站，wic.gov.taipei，無金鑰)
    ('WIC_EVACUATE',                 False, 10),   # 北市疏散門狀態 (35 站，wic.gov.taipei，無金鑰)
    ('WIC_PUMB',                     False, 10),   # 北市抽水站運轉 (97 站，heopublic.gov.taipei，無金鑰)
    ('NEWS_EVENTS',                  False, 10),   # 新聞事件 RSS + Gemini 地點抽取 + GIS 相關性評估（v2 prompt）
    ('GLOBAL_EVENTS',                False, 60),   # GDELT metadata-only + Qwen Stage1; pending migration/handoff gate
    ('SATELLITE_PASSES_DAILY',       False, 1440), # 中國衛星過境每日彙總（legacy bbox + audited ISR 領海；補昨+前天）
    ('TWSE_MARKET_INDEX',            False, 1),    # TWSE 加權指數 ticker（盤中 5s 更新，1 分 polling 已遠快於前端需要）
    ('PLA_ACTIVITY_DAILY',           False, 30),   # 共機 @MoNDefense 每日通報（每 30 分鐘抓推特看當天有沒有更新）
    ('PLA_TRACKS_VECTORIZE',         False, 1440), # 共機航跡示意圖向量化（CV，非 API）；補齊 pla_activity_daily 已抓到 track_chart_url 但尚未向量化的日子，1 row/day 到 spatial.pla_tracks_runs
    ('TWC_SUPPLY_SYSTEM_MONTHLY',    False, 1440), # 台水主要供水系統月資料（data.gov.tw 152911）→ 只存 S3 periods/；每日 head 一次，換期才寫
    ('CDC_PUBLIC_HEALTH_WEEKLY',     False, 360),  # ⚠️ Taiwan IP required — Zeabur 必設 false（od.cdc.gov.tw 連線 timeout）；實際走 external/cdc_public_health_weekly_vm/
    ('YT_LIVE_VIDEO_RESOLVER',       False, 5),    # YouTube 14 家新聞台當前直播 videoId 解析（cron 5min，video_id 約 1-7 天換一次）
    ('CORRECTIONAL_DAILY_SNAPSHOT',  False, 1440), # 矯正機關每日收容動態（prisonmuseum.moj.gov.tw/jqw_pub/today.xml，全國總計 1 row/day，無金鑰）
    ('ANIMAL_ADOPTION',              False, 1440), # 農業部待認領養動物完整快照；成功全量才更新 current/daily，保留 S3 raw archive
    # 農業部動物福利月報：兩個官方資料集各自獨立 job，均為完整歷史月報快照。
    ('ANIMAL_SHELTER_OUTCOMES',      False, 43200), # datagov:41236 收容成果（約月更）
    ('ANIMAL_SHELTER_PRESSURE',      False, 43200), # datagov:73396 收容壓力/滯留（約月更）
    ('ANIMAL_VETERINARY_CLINICS',    False, 259200), # datagov:8705 獸醫師/佐開業執照（180日）
    ('ANIMAL_LICENSED_PET_BUSINESSES', False, 525600), # datagov:97070 合法特定寵物業（365日）
    ('ANIMAL_PROTECTION_OFFICES',     False, 129600), # datagov:134283 動物保護機關（90日）
    ('IMMIGRATION_APIS_AIRPORT',     False, 60),   # 移民署機場入出境 6 端點 demographic snapshot（無時間戳，每細格 paxCnt，無金鑰）
    ('NPA_TRAFFIC_ACCIDENT_A1',      False, 720),  # 警政署即時 A1 交通事故（24h 死亡，累積年度，每日 1-2 次抓 dedup by hash）
    ('TPML_SEAT',                    False, 10),   # 北市圖座位即時 (seat.tpml.edu.tw，6 分館 29 區，無金鑰；來源無 timestamp → observed_at=收集時刻；閉館全 0 → is_closed)
    # 環境即時測站 wave2（2026-10-02；gis-platform 419–422）
    ('NUSC_GAMMA_RADIATION',         False, 15),   # 核安會全國環境輻射 63 站（datagov 119233，上游 5 分；與台電 NUCLEAR_RADIATION 不同網路）；measurements 30 天
    ('WATER_EFFLUENT_MONITORING',    False, 60),   # 放流水 CWMS 22 縣市 wqx_p_*（需 MOENV_API_KEY；滾動視窗 1–2h）；readings 7 天
    ('CEMS_STACK_MONITORING',        False, 60),   # CEMS 煙道 aqx_p_187 + 燃燒塔 aqx_p_493 1h 值（需 MOENV_API_KEY；上游延遲 4–5h，回看 6h）；readings 7 天
    ('OPENAQ',                       False, 60),
    ('METOFFICE_WARNINGS',           False, 10),   # 英國 NSWWS 天氣警報（需 METOFFICE_WARNINGS_API_KEY；feed 有變才抓 issued／updated，約 150 次/日）；gis-platform mig 562
    ('METOFFICE_OBS',                False, 60),   # 英國 Met Office 陸地測站逐時觀測（需 METOFFICE_OBS_API_KEY；每日硬上限 METOFFICE_OBS_DAILY_CAP）；gis-platform mig 562   # OpenAQ v3 多國空品測站（需 OPENAQ_API_KEY；國家 OPENAQ_COUNTRIES 預設 PH；PH 每輪約 86 次呼叫）；gis-platform mig 561
    ('CWA_UV_DAILY',                 False, 720),  # CWA 每日紫外線最大值 O-A0005-001（前一日值，需 CWA_API_KEY）；730 天
    ('FOOD_PRICES',                  False, 1440), # 農業部四類批發價（蔬果/漁產/毛豬/家禽，無金鑰）；T+1 更新故每日 1 次即可，約 52 次請求/日、~2,000 row/日
    # === 全球氣候（plan-misty-fog 2026-06-28）===
    ('GLOBAL_CLIMATE_USGS_EARTHQUAKE', False, 60),  # USGS hourly feed M≥任意（無認證、GeoJSON），全球地震寫 live.earthquakes_global；台灣周邊 1y M≥4.0 約 172 筆
    ('GLOBAL_CLIMATE_JMA_TYPHOON',     False, 180), # JMA RSMC Tokyo 颱風（無認證、JSON）；targetTc.json 空就 idle；展開為 typhoon_positions row source='jma'
    ('GLOBAL_CLIMATE_JTWC',            False, 360), # JTWC 颱風（無認證、RSS+ATCF 文字）；同 typhoon_positions source='jtwc'
    ('GLOBAL_CLIMATE_CWA_TYPHOON',     False, 60),  # 氣象署 W-C0034-005 颱風路徑＋7/10 級風圈＋70% 機率圈（需 CWA_API_KEY）；typhoon_positions source='cwa'（mig 476）；無颱風 idle
    ('GLOBAL_CLIMATE_NCDR_TYPHOON_ROUTES', False, 30),  # NCDR 各國颱風預測 KML（JTWC/JMA/NMC/CWA/KMA，免金鑰）→ live.typhoon_agency_forecasts（mig 476）；無颱風 idle
    ('GLOBAL_CLIMATE_CMEMS',           False, 1440), # CMEMS 海洋模式（CMEMS account 必設 USERNAME/_PASSWORD）；binary 走 S3 + Supabase digest
    ('GLOBAL_CLIMATE_CAMS',            False, 1440), # CAMS 大氣（CAMS_API_KEY 必設 + dataset licence accept）；排隊 5-30 min
    ('GLOBAL_CLIMATE_NOAA_GFS',        False, 1440), # NOAA GFS 全球風場（無認證 AWS Open Data）；HTTP Range pull
    ('GLOBAL_CLIMATE_BAKE',            False, 360),  # 烤圖：GFS/CMEMS/CAMS 最新實況場 → deploy-assets/climate/*_latest.{png,json}（前端粒子/raster）；每 6h 重烤取最新
    ('CWA_MODEL_GRIDS',                False, 180),  # 氣象署 WRF 3 km 風溫場＋OCM 海流水溫 → 裁切小檔永久存 S3（公開 AWS S3、免金鑰；不寫 Supabase）；每 3h 輪詢、InitialTime 沒變就不下載，詳見 docs/CWA_MODEL_GRIDS.md
    # === 日本氣象廳 JMA P0（2026-10-09；gis-platform migration 435；ADR-0021）===
    ('JAPAN_JMA_AMEDAS',             False, 10),   # AMeDAS 約 1,286 站 10 分值（免金鑰）；current 全量 upsert、observations 只寫整點（保留期見 metadata.retention_policies，gis-platform mig 436 起）
    ('JAPAN_JMA_WARNINGS',           False, 5),    # R8 警報・注意報 map_time 有變才抓 map.json（禁用舊 warning/data/warning/）；保留期見 metadata.retention_policies（mig 436／438）
    ('JAPAN_JMA_QUAKE',              False, 2),    # 地震 list + 津波 list + 火山 warning.json（DO NOTHING，永久）
    ('JAPAN_JMA_SEASONAL',           False, 360),  # 季節觀測：生物季節 HTML＋XML VGSK55／山頂初冠雪／梅雨速報；只記變動、永久（migration 439）   # 網格圖磚 G 型（雷達/解析雨量/キキクル/積雪/ひまわり）；spool→S3 T1–T3（migration 437；ADR-0021）
    ('JAPAN_JMA_RASTER',             False, 60),   # 網格圖磚 G 型（雷達/解析雨量/キキクル/積雪/ひまわり）；spool→S3 T1–T3（migration 437；ADR-0021）
    # === JMA 落雷／預報＋環境省 WBGT（2026-10-12；gis-platform migration 440）===
    ('JAPAN_JMA_LIGHTNING',          False, 5),    # LIDEN 5 分幀 → live.lightning_events source='jma'；自產格點補抓缺幀（上游留約 4–5 天）
    ('JAPAN_JMA_FORECAST',           False, 360),  # map.json 比對各 office 短期／週間 reportDatetime，有變才抓 {office}.json＋早期注意 r8
    ('JAPAN_ENV_WBGT',               False, 60),   # 環境省 WBGT 實況月檔＋預報 yohou_all（季節月份外不抓）
    # === JMA 海洋・環境網格 C8（2026-10-12；不需新 migration，沿用 437/438 狀態表）===
    ('JAPAN_JMA_OCEAN_ENV',          False, 60),   # 海溫 him/mgd、海冰（12–5 月）、UV 解析圖磚、黃砂預測圖 → S3 T3(DA)／T2／T1＋live.weather_raster_*
)

for _prefix, _en_default, _intv_default in _COLLECTOR_TOGGLES:
    globals()[f'{_prefix}_ENABLED'] = _env_bool(f'{_prefix}_ENABLED', _en_default)
    globals()[f'{_prefix}_INTERVAL'] = int(os.getenv(f'{_prefix}_INTERVAL', str(_intv_default)))

# JMA 網格圖磚（jma_raster）：產品清單、z8 下鑽磚數上限（ADR 請求預算：48＋15×16＝288 req/幀）、並發、首跑回看
# JMA AMeDAS 每日 Parquet（JST 日結後上傳 S3 weather-obs/jma/amedas/，第二批 2026-10-11）
JAPAN_JMA_AMEDAS_DAILY_PARQUET = _env_bool('JAPAN_JMA_AMEDAS_DAILY_PARQUET', True)
# JMA 發布幀（jma_raster／jma_ocean_env）：T2 網格 → LA PNG → R2 imagery/jma/…，前端時間軸用；R2 未設定自動略過
JAPAN_JMA_IMAGERY_PUBLISH = _env_bool('JAPAN_JMA_IMAGERY_PUBLISH', True)
# JMA 分析圖（jma_raster 每輪尾端）：T1 每日彙總 → 季／月至今每日一張 count_la_v1 PNG（ana_snow_first、ana_snow_days、
# ana_rain_days、ana_risk_land_hours、ana_risk_inund_hours）；需 S3＋R2，且 JAPAN_JMA_IMAGERY_PUBLISH 為 true
JAPAN_JMA_ANALYSIS_MAPS = _env_bool('JAPAN_JMA_ANALYSIS_MAPS', True)
JAPAN_JMA_ANALYSIS_EPOCH = os.getenv('JAPAN_JMA_ANALYSIS_EPOCH', '2026-10-10')       # T1 最早可用日；之前的日不計入經過量
JAPAN_JMA_ANALYSIS_LOOKBACK_DAYS = int(os.getenv('JAPAN_JMA_ANALYSIS_LOOKBACK_DAYS', '7'))  # 每輪檢查近 N 天（遲到的 T1）
JAPAN_JMA_ANALYSIS_MIN_COVERAGE = float(os.getenv('JAPAN_JMA_ANALYSIS_MIN_COVERAGE', '0.5'))
JAPAN_JMA_ANALYSIS_MAX_SECONDS = int(os.getenv('JAPAN_JMA_ANALYSIS_MAX_SECONDS', '180'))
JAPAN_JMA_RASTER_PRODUCTS = os.getenv(
    'JAPAN_JMA_RASTER_PRODUCTS',
    'radar,rasrf,risk_land,risk_inund,risk_flood,snow_depth,himawari_b13')
JAPAN_JMA_RASTER_MAX_FINE_TILES = int(os.getenv('JAPAN_JMA_RASTER_MAX_FINE_TILES', '15'))
JAPAN_JMA_RASTER_CONCURRENCY = int(os.getenv('JAPAN_JMA_RASTER_CONCURRENCY', '4'))
JAPAN_JMA_RASTER_INITIAL_LOOKBACK_MIN = int(os.getenv('JAPAN_JMA_RASTER_INITIAL_LOOKBACK_MIN', '60'))
# 補抓段（backlog）：即時段只下鑽回波最多的 15 磚，其餘有內容的粗層磚在上游保留期內以低速率補抓細層
JAPAN_JMA_RASTER_BACKLOG_RPS = float(os.getenv('JAPAN_JMA_RASTER_BACKLOG_RPS', '0.5'))
JAPAN_JMA_RASTER_BACKLOG_PRODUCTS = os.getenv(
    'JAPAN_JMA_RASTER_BACKLOG_PRODUCTS', 'radar,rasrf,risk_land,risk_inund,risk_flood')
JAPAN_JMA_RASTER_BACKLOG_MAX_SECONDS = int(os.getenv('JAPAN_JMA_RASTER_BACKLOG_MAX_SECONDS', '2700'))
# T2 每小時網格檔的 zip 壓縮：deflate／lzma（皆標準庫；實測見 docs）
JAPAN_JMA_RASTER_GRID_COMPRESSION = os.getenv('JAPAN_JMA_RASTER_GRID_COMPRESSION', 'deflate')
# 第二批（2026-10-11）：每產品取樣間隔（分鐘，須為上游原生間隔的整數倍；只收 validtime 落在格點上的幀）
#   キキクル原生 10 分、上游留 5.5h → 每 30 分一幀（:00／:30），每小時一輪足夠
JAPAN_JMA_RASTER_CADENCE = os.getenv(
    'JAPAN_JMA_RASTER_CADENCE', 'risk_land=30,risk_inund=30,risk_flood=30')
# 季節開關（JST 月份；季外不抓、不產生 frames 列、不算缺幀）
JAPAN_JMA_RASTER_SEASON = os.getenv('JAPAN_JMA_RASTER_SEASON', 'snow_depth=10,11,12,1,2,3,4,5')
# 先看粗圖（z4）再抓細圖：off／shadow（照舊全抓 z6，記 z4 全空但 z6 非空的 miss）／on（z4 全空區跳過 z6、z8）
JAPAN_JMA_RASTER_COARSE_PROBE = os.getenv('JAPAN_JMA_RASTER_COARSE_PROBE', 'shadow').strip().lower()

# JMA 海洋・環境網格（jma_ocean_env，C8）：產品清單、季節月份（JST）、首跑回看天數（上游有完整歷史，加大即回補）、
#   日檔產品逾幾天仍 404 定案 missing、每輪每產品最多處理幾個日檔（控記憶體與時間）
JAPAN_JMA_OCEAN_ENV_PRODUCTS = os.getenv('JAPAN_JMA_OCEAN_ENV_PRODUCTS', 'sst_him,sst_mgd,sea_ice,uv_anal,kosa_fcst')
JAPAN_JMA_OCEAN_ENV_SEASON = os.getenv('JAPAN_JMA_OCEAN_ENV_SEASON', 'sea_ice=12,1,2,3,4,5')
JAPAN_JMA_OCEAN_ENV_INITIAL_LOOKBACK_DAYS = int(os.getenv('JAPAN_JMA_OCEAN_ENV_INITIAL_LOOKBACK_DAYS', '3'))
JAPAN_JMA_OCEAN_ENV_MISSING_AFTER_DAYS = int(os.getenv('JAPAN_JMA_OCEAN_ENV_MISSING_AFTER_DAYS', '7'))
JAPAN_JMA_OCEAN_ENV_MAX_DAYS_PER_RUN = int(os.getenv('JAPAN_JMA_OCEAN_ENV_MAX_DAYS_PER_RUN', '4'))

# JMA 落雷（jma_lightning）：補抓視窗（小時，須小於上游約 4–5 天保留期）、每輪最多幾幀、剛出爐幾分鐘內的幀下輪再抓一次
JAPAN_JMA_LIGHTNING_BACKFILL_HOURS = int(os.getenv('JAPAN_JMA_LIGHTNING_BACKFILL_HOURS', '48'))
JAPAN_JMA_LIGHTNING_MAX_FRAMES = int(os.getenv('JAPAN_JMA_LIGHTNING_MAX_FRAMES', '36'))

# CDC 公衛週報：逗號分隔，停用個別疾病（influenza,dengue,enterovirus）；預設空＝全啟用。
#   用於上游已下架的疾病（例：dengue，UDI-0001），避免每輪告警。VM 版讀同名 env。
CDC_PUBLIC_HEALTH_WEEKLY_DISABLED = os.getenv('CDC_PUBLIC_HEALTH_WEEKLY_DISABLED', '')
JAPAN_JMA_LIGHTNING_SETTLE_MINUTES = int(os.getenv('JAPAN_JMA_LIGHTNING_SETTLE_MINUTES', '10'))
# 環境省 WBGT（env_jp_wbgt）：收集月份（JST；服務期約 4 月第 4 個週三～10 月 21 日）、首跑回看天數
JAPAN_ENV_WBGT_SEASON_MONTHS = os.getenv('JAPAN_ENV_WBGT_SEASON_MONTHS', '4,5,6,7,8,9,10')
JAPAN_ENV_WBGT_INITIAL_LOOKBACK_DAYS = int(os.getenv('JAPAN_ENV_WBGT_INITIAL_LOOKBACK_DAYS', '7'))

# Internet health — provider jobs remain independent but write one canonical
# contract.  Country-level TW is the MVP; ASN coverage is added only after a
# reviewed provider roster, never by inventing geometry.
CLOUDFLARE_RADAR_API_TOKEN = os.getenv('CLOUDFLARE_RADAR_API_TOKEN', '')
INTERNET_HEALTH_LOCATION = os.getenv('INTERNET_HEALTH_LOCATION', 'TW').strip().upper()
INTERNET_HEALTH_LOOKBACK_MINUTES = int(os.getenv('INTERNET_HEALTH_LOOKBACK_MINUTES', '180'))
CLOUDFLARE_RADAR_STALE_AFTER_SECONDS = int(os.getenv('CLOUDFLARE_RADAR_STALE_AFTER_SECONDS', '2700'))
IODA_STALE_AFTER_SECONDS = int(os.getenv('IODA_STALE_AFTER_SECONDS', '3600'))
# /v2/outages/alerts timed out during source validation and its response schema
# is not yet proven.  Do not enable ingestion merely because the URL exists.
IODA_ALERTS_ENABLED = _env_bool('IODA_ALERTS_ENABLED', False)

# RIPE Atlas / RIS Live share a reviewed, versioned non-secret roster.  An
# empty or pending-review roster fails closed even when an enable flag is set.
RIPE_INTERNET_HEALTH_ROSTER_PATH = os.getenv(
    'RIPE_INTERNET_HEALTH_ROSTER_PATH',
    str(Path(__file__).parent / 'config' / 'ripe_internet_health.yaml'),
)
RIPE_ATLAS_API_KEY = os.getenv('RIPE_ATLAS_API_KEY', '')
RIPE_ATLAS_LOOKBACK_MINUTES = int(os.getenv('RIPE_ATLAS_LOOKBACK_MINUTES', '30'))
RIPE_ATLAS_OVERLAP_MINUTES = int(os.getenv('RIPE_ATLAS_OVERLAP_MINUTES', '10'))
RIPE_ATLAS_STALE_AFTER_SECONDS = int(os.getenv('RIPE_ATLAS_STALE_AFTER_SECONDS', '900'))

# RIS Live must run in exactly one Zeabur replica.  The local lock prevents a
# duplicate worker inside one container but deliberately does not pretend to
# provide a distributed lease across replicas.
RIPE_RIS_LIVE_WS_URL = os.getenv(
    'RIPE_RIS_LIVE_WS_URL',
    'wss://ris-live.ripe.net/v1/ws/?client=gis-data-collectors',
)
RIPE_RIS_REPLICA_COUNT = int(os.getenv('RIPE_RIS_REPLICA_COUNT', '0'))
RIPE_RIS_RECONNECT_MAX_SECONDS = float(os.getenv('RIPE_RIS_RECONNECT_MAX_SECONDS', '60'))
RIPE_RIS_PING_INTERVAL_SECONDS = float(os.getenv('RIPE_RIS_PING_INTERVAL_SECONDS', '30'))
RIPE_RIS_PONG_TIMEOUT_SECONDS = float(os.getenv('RIPE_RIS_PONG_TIMEOUT_SECONDS', '15'))
RIPE_RIS_IDLE_TIMEOUT_SECONDS = float(os.getenv('RIPE_RIS_IDLE_TIMEOUT_SECONDS', '120'))
RIPE_RIS_SPOOL_ROTATE_MINUTES = int(os.getenv('RIPE_RIS_SPOOL_ROTATE_MINUTES', '15'))
RIPE_ORIGIN_CACHE_MAX = int(os.getenv('RIPE_ORIGIN_CACHE_MAX', '500000'))  # origin_changes 比對快取(LRU)上限
RIPE_RIS_SPOOL_MAX_MB = int(os.getenv('RIPE_RIS_SPOOL_MAX_MB', '10240'))
RIPE_RIS_S3_STORAGE_CLASS = os.getenv('RIPE_RIS_S3_STORAGE_CLASS', 'GLACIER_IR')
RIPE_RIS_S3_PREFIX = os.getenv('RIPE_RIS_S3_PREFIX', 'ripe_ris_live/raw/v1')
RIPE_RIS_STALE_AFTER_SECONDS = int(os.getenv('RIPE_RIS_STALE_AFTER_SECONDS', '900'))

# AISStream 常駐 WebSocket worker（獨立於既有 ship_ais / SupabaseWriter pipeline）
# 預設關閉；啟用前需先完成 gis-platform migration、S3 權限與 Zeabur smoke test。
AISSTREAM_ENABLED = _env_bool('AISSTREAM_ENABLED', False)
AISSTREAM_API_KEY = os.getenv('AISSTREAM_API_KEY', '')
AISSTREAM_WS_URL = os.getenv('AISSTREAM_WS_URL', 'wss://stream.aisstream.io/v0/stream')
AISSTREAM_CAMPAIGN_DAYS = int(os.getenv('AISSTREAM_CAMPAIGN_DAYS', '14'))
AISSTREAM_RECONNECT_MAX_SECONDS = float(os.getenv('AISSTREAM_RECONNECT_MAX_SECONDS', '60'))
# 連線正常但這麼久沒有任何訊息就重連（平時約每小時 40 筆，15 分鐘空窗偶爾會有，重連無害）
AISSTREAM_IDLE_RECONNECT_SECONDS = float(os.getenv('AISSTREAM_IDLE_RECONNECT_SECONDS', '900'))
AISSTREAM_QUEUE_MAXSIZE = int(os.getenv('AISSTREAM_QUEUE_MAXSIZE', '10000'))
AISSTREAM_SPOOL_ROTATE_MINUTES = int(os.getenv('AISSTREAM_SPOOL_ROTATE_MINUTES', '60'))
AISSTREAM_SPOOL_MAX_MB = int(os.getenv('AISSTREAM_SPOOL_MAX_MB', '10240'))
AISSTREAM_DB_BATCH_SIZE = int(os.getenv('AISSTREAM_DB_BATCH_SIZE', '100'))
AISSTREAM_DB_FLUSH_SECONDS = float(os.getenv('AISSTREAM_DB_FLUSH_SECONDS', '5'))
# 船舶靜態資料（船名、IMO…）快取上限（LRU，依 MMSI）；約 1KB／筆
AISSTREAM_STATIC_CACHE_MAX = int(os.getenv('AISSTREAM_STATIC_CACHE_MAX', '50000'))
AISSTREAM_S3_STORAGE_CLASS = os.getenv('AISSTREAM_S3_STORAGE_CLASS', 'GLACIER_IR')
AISSTREAM_S3_PREFIX = os.getenv('AISSTREAM_S3_PREFIX', 'aisstream/raw/v1')
AISSTREAM_HEALTH_INTERVAL_SECONDS = int(os.getenv('AISSTREAM_HEALTH_INTERVAL_SECONDS', '60'))

# Global Fishing Watch backend token。Legacy DAILY DB presence collector 維持 disabled；
# production 由下方 unified hourly publisher 的獨立 enable + redistribution 雙閘門控制。
GFW_ACCESS_TOKEN = os.getenv('GFW_ACCESS_TOKEN', '')
GFW_RAW_ARCHIVE_ENABLED = _env_bool('GFW_RAW_ARCHIVE_ENABLED', False)  # license gate; not implemented until approved
GFW_REPORT_URL = os.getenv('GFW_REPORT_URL', 'https://gateway.api.globalfishingwatch.org/v3/4wings/report')
GFW_DATA_LAG_DAYS = int(os.getenv('GFW_DATA_LAG_DAYS', '5'))
if not 4 <= GFW_DATA_LAG_DAYS <= 30:
    raise ValueError('GFW_DATA_LAG_DAYS 必須介於 4 與 30 天（dataset 約落後 96 小時）')

# GFW hourly unified release：AIS grid + approximate tracks 共用一次 normalized
# rolling fetch；SAR unmatched 是語意獨立的 sequential report。這是可重新散佈的
# CDN product，因此 enable 與 redistribution approval 必須同時明確開啟。
GFW_HOURLY_PUBLISH_ENABLED = _env_bool('GFW_HOURLY_PUBLISH_ENABLED', False)
GFW_HOURLY_REDISTRIBUTION_APPROVED = _env_bool('GFW_HOURLY_REDISTRIBUTION_APPROVED', False)
# 08:30 Asia/Taipei is safely after the UTC date boundary; keep the 5-day
# source lag conservative so a manual post-08:00 release is not duplicated.
GFW_HOURLY_PUBLISH_TIME = os.getenv('GFW_HOURLY_PUBLISH_TIME', '08:30')
GFW_HOURLY_BBOX = os.getenv(
    'GFW_HOURLY_BBOX', '122.43400,23.22953,132.85274,34.35812'
)
GFW_HOURLY_ROLLING_DAYS = int(os.getenv('GFW_HOURLY_ROLLING_DAYS', '7'))
GFW_HOURLY_TILE_SIZE_DEGREES = float(os.getenv('GFW_HOURLY_TILE_SIZE_DEGREES', '3'))
GFW_HOURLY_EXPECTED_TILE_COUNT = int(os.getenv('GFW_HOURLY_EXPECTED_TILE_COUNT', '16'))
GFW_HOURLY_TRACK_GAP_HOURS = float(os.getenv('GFW_HOURLY_TRACK_GAP_HOURS', '2'))
GFW_HOURLY_MAX_SPEED_KNOTS = float(os.getenv('GFW_HOURLY_MAX_SPEED_KNOTS', '80'))
GFW_HOURLY_RELEASES_TO_KEEP = int(os.getenv('GFW_HOURLY_RELEASES_TO_KEEP', '2'))
GFW_HOURLY_FAILED_SPOOL_RETENTION_DAYS = int(
    os.getenv('GFW_HOURLY_FAILED_SPOOL_RETENTION_DAYS', '7')
)
GFW_HOURLY_S3_PREFIX = os.getenv(
    'GFW_HOURLY_S3_PREFIX', 'deploy-assets/global-maritime/gfw-hourly'
).strip('/')
# Must map exactly to the public Cloudflare origin path ending in
# /global-maritime/gfw-hourly; no public default is safe to guess.
GFW_HOURLY_PUBLIC_URL_PREFIX = os.getenv('GFW_HOURLY_PUBLIC_URL_PREFIX', '').rstrip('/')
# Schema v3 is shadow-only until the public consumer and data contract are
# explicitly promoted.  It must never write the existing v2 root manifest.
GFW_HOURLY_SHADOW_S3_PREFIX = os.getenv(
    'GFW_HOURLY_SHADOW_S3_PREFIX', 'deploy-assets/global-maritime/gfw-hourly/v3-shadow'
).strip('/')
GFW_HOURLY_SHADOW_PUBLIC_URL_PREFIX = os.getenv(
    'GFW_HOURLY_SHADOW_PUBLIC_URL_PREFIX', ''
).rstrip('/')
GFW_HOURLY_SPOOL_DIR = LOCAL_DATA_DIR / 'gfw_hourly_publish_spool'

# AISStream BoundingBoxes 格式為 [[[lat_min, lon_min], [lat_max, lon_max]], ...]。
# 五個區域刻意保留獨立標籤，日後可依區域比較涵蓋率；collector 仍只開一條 WebSocket。
AISSTREAM_BBOXES = os.getenv(
    'AISSTREAM_BBOXES',
    '[{"name":"taiwan_north_east","box":[[23.3,120.5],[26.5,123.5]]},'
    '{"name":"yonaguni_ishigaki","box":[[23.5,122.0],[25.5,125.5]]},'
    '{"name":"miyako_okinawa","box":[[24.4,124.0],[27.6,129.0]]},'
    '{"name":"amami","box":[[27.0,127.0],[30.2,131.0]]},'
    '{"name":"kyushu_southwest","box":[[30.0,128.5],[34.5,132.8]]}]'
)

# ------------------------------------------------------------
# 各 collector 的「額外設定」（city list、API 金鑰、參數）
# ------------------------------------------------------------

# 食品價格（農業部四類批發價）
# 每次抓最近 N 天而非只抓昨天——上游偶有補登；DB 端 UNIQUE DO NOTHING 吸收重複。
# 加大此值會等比放大請求數（蔬果走市場 × 類別迴圈），7 天約 52 次請求。
FOOD_PRICES_LOOKBACK_DAYS = int(os.getenv('FOOD_PRICES_LOOKBACK_DAYS', '7'))

# 動物認領養：首輪（2026-08-19）為 8,190 rows、root JSON array，不能把 API 異常
# 或部分回應當作真實 0。啟用前可依上游長期基準調整，但不得設為 0。
ANIMAL_ADOPTION_MIN_ROWS = int(os.getenv('ANIMAL_ADOPTION_MIN_ROWS', '1000'))
ANIMAL_ADOPTION_HTTP_RETRIES = int(os.getenv('ANIMAL_ADOPTION_HTTP_RETRIES', '3'))
TWC_SUPPLY_SYSTEM_MONTHLY_HTTP_RETRIES = int(os.getenv('TWC_SUPPLY_SYSTEM_MONTHLY_HTTP_RETRIES', '3'))

# 動物收容成果／壓力月報：不能把上游空殼或部分回應當成「全國 0」。
ANIMAL_SHELTER_OUTCOMES_MIN_ROWS = int(os.getenv('ANIMAL_SHELTER_OUTCOMES_MIN_ROWS', '3000'))
ANIMAL_SHELTER_PRESSURE_MIN_ROWS = int(os.getenv('ANIMAL_SHELTER_PRESSURE_MIN_ROWS', '1800'))
ANIMAL_SHELTER_HTTP_RETRIES = int(os.getenv('ANIMAL_SHELTER_HTTP_RETRIES', '3'))
ANIMAL_VETERINARY_CLINICS_MIN_ROWS = int(os.getenv('ANIMAL_VETERINARY_CLINICS_MIN_ROWS', '1800'))
ANIMAL_LICENSED_PET_BUSINESSES_MIN_ROWS = int(os.getenv('ANIMAL_LICENSED_PET_BUSINESSES_MIN_ROWS', '5000'))
ANIMAL_PROTECTION_OFFICES_MIN_ROWS = int(os.getenv('ANIMAL_PROTECTION_OFFICES_MIN_ROWS', '22'))
ANIMAL_WELFARE_POINTS_HTTP_RETRIES = int(os.getenv('ANIMAL_WELFARE_POINTS_HTTP_RETRIES', '3'))

# YouBike — 2026-06 實測 12 縣市有 YouBike/Moovo 站點（共 ~9,100 站）
# 其他 10 縣市（Keelung/Changhua/Yunlin/Pingtung/NantouCounty/YilanCounty/HualienCounty/PenghuCounty/KinmenCounty/LienchiangCounty）TDX 回 0 站
YOUBIKE_CITIES = os.getenv(
    'YOUBIKE_CITIES',
    'Taipei,NewTaipei,Taoyuan,Taichung,Tainan,Kaohsiung,Hsinchu,HsinchuCounty,Chiayi,ChiayiCounty,MiaoliCounty,TaitungCounty'
).split(',')

# Weather
WEATHER_STATIONS = os.getenv('WEATHER_STATIONS', '').split(',') if os.getenv('WEATHER_STATIONS') else []

# VD 車輛偵測器（縣市道路）
VD_CITIES = os.getenv('VD_CITIES', 'Taipei,NewTaipei').split(',')

# Road Event 縣市清單（Phase 1 EDA 驗證有資料的 10 縣市）
ROAD_EVENT_CITIES = os.getenv(
    'ROAD_EVENT_CITIES',
    'Taipei,NewTaipei,Taoyuan,Taichung,Tainan,Kaohsiung,Keelung,ChiayiCounty,YilanCounty,KinmenCounty'
).split(',')

# 溫度網格資料集編號（CWA）
TEMPERATURE_DATASET = 'O-A0038-003'  # 小時溫度觀測分析格點資料

# 路邊停車
PARKING_CITIES = os.getenv('PARKING_CITIES', 'Taipei,NewTaipei,Taichung').split(',')

# 省道+市區路況 — 市區實測 2026-06-19 僅 5 縣市有及時資料（Taoyuan/Taichung/Tainan/Keelung/YilanCounty）
# 其他縣市多回 0 段或 TravelTime=-99；北市 6/16 三天前停滯。用戶後續要全收只需設 env 覆寫。
ROAD_CONGESTION_CITIES = os.getenv(
    'ROAD_CONGESTION_CITIES',
    'Taoyuan,Taichung,Tainan,Keelung,YilanCounty'
).split(',')

# 路外停車場（OffStreet）— 預設 19 縣市（2026-06-19 實測 Changhua/Yunlin/Pingtung 端點回 HTTP 400 移出）
PARKING_OFFSTREET_CITIES = os.getenv(
    'PARKING_OFFSTREET_CITIES',
    'Taipei,NewTaipei,Taoyuan,Taichung,Tainan,Kaohsiung,Keelung,Hsinchu,HsinchuCounty,'
    'MiaoliCounty,Chiayi,ChiayiCounty,NantouCounty,YilanCounty,'
    'HualienCounty,TaitungCounty,PenghuCounty,KinmenCounty,LienchiangCounty'
).split(',')

# 停車靜態座標 ref（半靜態月更）— 路邊三城（台北有 POLYGON geom）
PARKING_REF_ONSTREET_CITIES = os.getenv(
    'PARKING_REF_ONSTREET_CITIES', 'Taipei,NewTaipei,Taichung'
).split(',')
# 場外高覆蓋城市（PK1 驗證命中率 99%+：台中/高雄/台南/花蓮/金門/桃園/宜蘭；台北 10% 也收）
# 另固定抓國道服務區(NFB) + 觀光景點(TBROC) 兩個全國端點
PARKING_REF_OFFSTREET_CITIES = os.getenv(
    'PARKING_REF_OFFSTREET_CITIES',
    'Taichung,Kaohsiung,Tainan,HualienCounty,KinmenCounty,Taoyuan,YilanCounty,Taipei'
).split(',')

# 公車即時位置（TDX Bus RealTimeByFrequency）
# 預設涵蓋全台 22 縣市（6 直轄市 + 3 省轄市 + 10 縣 + 3 離島縣）
# 調整配額：22 城 × 2 分鐘 = 15,840 req/日，超過 TDX 免費 10k 日配額
#   - 免費 key：調高 BUS_INTERVAL 至 3-5 分鐘，或縮減 BUS_CITIES
#   - 付費 key（1M/日）：預設即可
BUS_CITIES_DEFAULT = (
    # 直轄市 (6)
    'Taipei,NewTaipei,Taoyuan,Taichung,Tainan,Kaohsiung,'
    # 省轄市 (3)
    'Keelung,Hsinchu,Chiayi,'
    # 縣 (10)
    'HsinchuCounty,MiaoliCounty,ChanghuaCounty,NantouCounty,YunlinCounty,'
    'ChiayiCounty,PingtungCounty,YilanCounty,HualienCounty,TaitungCounty,'
    # 離島 (3)
    'PenghuCounty,KinmenCounty,LienchiangCounty'
)
BUS_CITIES = os.getenv('BUS_CITIES', BUS_CITIES_DEFAULT).split(',')
# 單一 collector 內部並行抓取的城市數上限（避免超出 TDX rate limit）
BUS_FETCH_WORKERS = int(os.getenv('BUS_FETCH_WORKERS', '5'))

# FlightRadar24 航班軌跡
FLIGHT_FR24_AIRPORTS = os.getenv('FLIGHT_FR24_AIRPORTS', 'RCTP,RCSS,RCKH,RCMQ,RCNN,RCYU,RCBS,RCFN,RCQC,RCFG,RCMT,RCLY,RCKU,RCKW,RCGI,RCCM,RCWA').split(',')
FLIGHT_FR24_TRAIL_DELAY = float(os.getenv('FLIGHT_FR24_TRAIL_DELAY', '3'))  # trail 請求間隔秒數

# FR24 Zone 空域快照 bbox（台灣周邊）
FLIGHT_FR24_ZONE_LAMIN = float(os.getenv('FLIGHT_FR24_ZONE_LAMIN', '20.8'))
FLIGHT_FR24_ZONE_LAMAX = float(os.getenv('FLIGHT_FR24_ZONE_LAMAX', '27.5'))
FLIGHT_FR24_ZONE_LOMIN = float(os.getenv('FLIGHT_FR24_ZONE_LOMIN', '116.2'))
FLIGHT_FR24_ZONE_LOMAX = float(os.getenv('FLIGHT_FR24_ZONE_LOMAX', '124.5'))

# OpenSky 空域快照
FLIGHT_OPENSKY_CLIENT_ID = os.getenv('FLIGHT_OPENSKY_CLIENT_ID', '')      # OAuth2（新帳號）
FLIGHT_OPENSKY_CLIENT_SECRET = os.getenv('FLIGHT_OPENSKY_CLIENT_SECRET', '')
FLIGHT_OPENSKY_USERNAME = os.getenv('FLIGHT_OPENSKY_USERNAME', '')        # Basic Auth（舊帳號）
FLIGHT_OPENSKY_PASSWORD = os.getenv('FLIGHT_OPENSKY_PASSWORD', '')

# 衛星軌道追蹤 — Space-Track 憑證
# 改用 Space-Track 原因：Zeabur 出口 IP 被 CelesTrak 封鎖（2026-04 起），切換到源頭資料供應者
# 註冊：https://www.space-track.org/
SPACETRACK_USERNAME = os.getenv('SPACETRACK_USERNAME', '')
SPACETRACK_PASSWORD = os.getenv('SPACETRACK_PASSWORD', '')

# 太空發射 (Launch Library 2)
LAUNCH_API_TOKEN = os.getenv('LAUNCH_API_TOKEN', '')  # Patreon 付費 token（可選）

# CWA 衛星雲圖 + 雷達回波 PNG
CWA_SATELLITE_DATASETS = (
    os.getenv('CWA_SATELLITE_DATASETS', '').split(',')
    if os.getenv('CWA_SATELLITE_DATASETS') else []
)  # 空 list = 使用 collector 內的 DEFAULT_DATASETS

# Foursquare OS Places POI
FOURSQUARE_POI_RELEASE_DT = os.getenv('FOURSQUARE_POI_RELEASE_DT', '')  # 指定 release 日期，如 2026-03-18
HF_TOKEN = os.getenv('HF_TOKEN', '')  # HuggingFace access token

# 空氣品質 - airtw 全台色階圖 PNG
AIR_QUALITY_IMAGERY_PRODUCTS = (
    os.getenv('AIR_QUALITY_IMAGERY_PRODUCTS', '').split(',')
    if os.getenv('AIR_QUALITY_IMAGERY_PRODUCTS') else []
)  # 空 list = 使用 DEFAULT_PRODUCTS (AQI/PM25/PM10/O3/NO2)

# 空氣品質 - LASS AirBox 微型感測器
# OpenAQ（collectors/openaq.py）：國家清單（ISO 3166-1 alpha-2，逗號分隔）、最新值最長回看、呼叫最小間隔
OPENAQ_COUNTRIES = os.getenv('OPENAQ_COUNTRIES', 'PH')
OPENAQ_MAX_AGE_HOURS = int(os.getenv('OPENAQ_MAX_AGE_HOURS', '48'))       # 超過的「最新值」不寫、測站不打 /latest
OPENAQ_MIN_INTERVAL_SEC = float(os.getenv('OPENAQ_MIN_INTERVAL_SEC', '1.1'))  # 60 次/分限流 → 至少 1 秒
# Met Office 陸地觀測（collectors/metoffice_obs.py）：免費版每日 360 次，程式硬上限預設 330（留 30 給人工）
METOFFICE_OBS_DAILY_CAP = min(int(os.getenv('METOFFICE_OBS_DAILY_CAP', '330')), 360)
METOFFICE_OBS_DISCOVERY_PER_RUN = int(os.getenv('METOFFICE_OBS_DISCOVERY_PER_RUN', '20'))  # 每輪最多打幾次 /nearest
METOFFICE_OBS_RESCAN_PER_WEEK = int(os.getenv('METOFFICE_OBS_RESCAN_PER_WEEK', '30'))      # 首次掃描完後每週重掃點數
METOFFICE_OBS_MIN_INTERVAL_SEC = float(os.getenv('METOFFICE_OBS_MIN_INTERVAL_SEC', '1.0'))
AIR_QUALITY_MICROSENSORS_PM25_OUTLIER = float(os.getenv('AIR_QUALITY_MICROSENSORS_PM25_OUTLIER', '500'))  # μg/m³ 超過此值視為異常
# 上游整份資料最新觀測時間比現在舊超過這麼多分鐘 → 視為上游凍結，不寫 DB（COL-MICRO-1：LASS 2026-09-01 起凍結仍回 200）
AIR_QUALITY_MICROSENSORS_MAX_AGE_MIN = int(os.getenv('AIR_QUALITY_MICROSENSORS_MAX_AGE_MIN', '60'))
# 臺中市微型感測（collectors/taichung_microsensors.py）：同一套離群與上游凍結守門
TAICHUNG_MICROSENSORS_PM25_OUTLIER = float(os.getenv('TAICHUNG_MICROSENSORS_PM25_OUTLIER', '500'))
TAICHUNG_MICROSENSORS_MAX_AGE_MIN = int(os.getenv('TAICHUNG_MICROSENSORS_MAX_AGE_MIN', '60'))

# 民生公共物聯網 PM2.5 微型感測（collectors/colife_pm25.py）：約 11 頁／輪
COLIFE_PM25_OUTLIER = float(os.getenv('COLIFE_PM25_OUTLIER', '500'))
COLIFE_PM25_MAX_AGE_MIN = int(os.getenv('COLIFE_PM25_MAX_AGE_MIN', '60'))
COLIFE_PM25_MAX_PAGES = int(os.getenv('COLIFE_PM25_MAX_PAGES', '30'))

# 日本周邊即時船位（collectors/pelyr_vessels.py）：免費方案每分鐘 2 次，一輪呼叫上限要能在間隔內跑完
PELYR_API_KEY = os.getenv('PELYR_API_KEY', '')
PELYR_VESSELS_MAX_CALLS = int(os.getenv('PELYR_VESSELS_MAX_CALLS', '12'))

# 垃圾車 GPS — 城市清單與 quiet hours
# 已驗證可打的 3 個城市：Kaohsiung / NewTaipei / Tainan（台北無公開 GPS API）
WASTE_POSITIONS_CITIES = os.getenv('WASTE_POSITIONS_CITIES', 'Kaohsiung,NewTaipei,Tainan').split(',')
# 凌晨幾乎零信號 → 預設 01-06 跳過此 tick；可設 'none' / 'off' / '' 關閉
# 格式 'HH-HH'（前閉後開，可跨午夜，例 '22-06'）
WASTE_POSITIONS_QUIET_HOURS = os.getenv('WASTE_POSITIONS_QUIET_HOURS', '01-06')

# 垃圾車 OSRM map-matching
OSRM_URL = os.getenv('OSRM_URL', 'http://localhost:5000').rstrip('/')
# 若走 osrm-proxy 跨 project 對外 endpoint，需帶 Bearer token；同 project 內網直連可空
OSRM_TOKEN = os.getenv('OSRM_TOKEN', '').strip()
WASTE_MATCH_CITIES = os.getenv('WASTE_MATCH_CITIES', '高雄市').split(',')
WASTE_MATCH_TARGET_DAYS = int(os.getenv('WASTE_MATCH_TARGET_DAYS', '2'))  # today + yesterday
WASTE_MATCH_MAX_TRIPS = int(os.getenv('WASTE_MATCH_MAX_TRIPS', '80'))
WASTE_MATCH_MAX_POINTS = int(os.getenv('WASTE_MATCH_MAX_POINTS', '100'))  # OSRM default max matching size
WASTE_MATCH_RADIUS_M = int(os.getenv('WASTE_MATCH_RADIUS_M', '50'))
WASTE_MATCH_MIN_CONFIDENCE = float(os.getenv('WASTE_MATCH_MIN_CONFIDENCE', '0.35'))

# 新聞事件 LLM 地點抽取（預設 Gemini；OpenRouter 為顯式 opt-in）
GEMINI_API_KEY = os.getenv('GEMINI_API_KEY')
GEMINI_MODEL = os.getenv('GEMINI_MODEL', 'gemini-3.1-flash-lite-preview')
NEWS_EVENTS_LLM_PROVIDER = os.getenv('NEWS_EVENTS_LLM_PROVIDER', 'openrouter')  # SEC-16：Gemini 金鑰 2026-12-14 已失效.strip().lower()
NEWS_EVENTS_OPENROUTER_MODEL = os.getenv(
    'NEWS_EVENTS_OPENROUTER_MODEL', 'qwen/qwen3.7-flash'
)
# 內容審查擋下的單則改送這個模型（走同一把 OpenRouter 金鑰）；設空字串即停用
NEWS_EVENTS_OPENROUTER_FALLBACK_MODEL = os.getenv(
    'NEWS_EVENTS_OPENROUTER_FALLBACK_MODEL', 'google/gemini-3.1-flash-lite'
).strip()
NEWS_EVENTS_OPENROUTER_TIMEOUT = int(os.getenv('NEWS_EVENTS_OPENROUTER_TIMEOUT', '60'))
NEWS_EVENTS_OPENROUTER_MAX_TOKENS = int(os.getenv('NEWS_EVENTS_OPENROUTER_MAX_TOKENS', '4096'))
NEWS_EVENTS_OPENROUTER_REASONING_ENABLED = os.getenv(
    'NEWS_EVENTS_OPENROUTER_REASONING_ENABLED', 'false'
).lower() in ('true', '1', 'yes')
# LLM 不可用時的待標註暫存區（{DATA_DIR}/news_events/pending.jsonl）：上限則數、過期天數、每輪最多補標則數
NEWS_EVENTS_PENDING_MAX_ITEMS = int(os.getenv('NEWS_EVENTS_PENDING_MAX_ITEMS', '5000'))
NEWS_EVENTS_PENDING_MAX_DAYS = float(os.getenv('NEWS_EVENTS_PENDING_MAX_DAYS', '3'))
NEWS_EVENTS_PENDING_REPLAY_MAX = int(os.getenv('NEWS_EVENTS_PENDING_REPLAY_MAX', '300'))

# Mini Taipei 每日時刻表發布
MINI_TAIPEI_PUBLISH_ENABLED = os.getenv('MINI_TAIPEI_PUBLISH_ENABLED', 'true').lower() in ('true', '1', 'yes')
MINI_TAIPEI_PUBLISH_TIME = os.getenv('MINI_TAIPEI_PUBLISH_TIME', '07:00')  # 每日發布時間
MINI_TAIPEI_S3_PREFIX = os.getenv('MINI_TAIPEI_S3_PREFIX', 'mini-taipei')  # S3 路徑前綴

# 日本雪場現在雪況每日小 JSON（tasks/jp_ski_snow.py；R2＋S3 ski-snow/jp/v1/）。預設 off：部署與 R2 寫入須站主同意
JP_SKI_SNOW = os.getenv('JP_SKI_SNOW', 'off').strip().lower()
JP_SKI_SNOW_TIME = os.getenv('JP_SKI_SNOW_TIME', '06:00')  # 容器時間（Asia/Taipei）；06:00＝JST 07:00

# ============================================================
# 全域設定
# ============================================================

# 預設請求逾時（秒）
REQUEST_TIMEOUT = int(os.getenv('REQUEST_TIMEOUT', '30'))

# 請求間隔（秒）
REQUEST_INTERVAL = float(os.getenv('REQUEST_INTERVAL', '0.2'))

# 日誌等級
LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')


def validate_config():
    """驗證必要的設定"""
    errors = []

    if not TDX_APP_ID or not TDX_APP_KEY:
        errors.append("TDX_APP_ID 和 TDX_APP_KEY 未設定")

    if GFW_HOURLY_PUBLISH_ENABLED:
        if not GFW_HOURLY_REDISTRIBUTION_APPROVED:
            errors.append("GFW hourly publish 需明確設 GFW_HOURLY_REDISTRIBUTION_APPROVED=true")
        if GFW_VESSEL_PRESENCE_ENABLED:
            errors.append(
                "GFW_HOURLY_PUBLISH_ENABLED 與舊 GFW_VESSEL_PRESENCE_ENABLED 不得同時開啟"
            )
        required = {
            'GFW_ACCESS_TOKEN': GFW_ACCESS_TOKEN,
            'SUPABASE_DB_URL': SUPABASE_DB_URL,
            'S3_BUCKET': S3_BUCKET,
            'GFW_HOURLY_PUBLIC_URL_PREFIX': GFW_HOURLY_PUBLIC_URL_PREFIX,
        }
        missing = [name for name, value in required.items() if not value]
        if missing:
            errors.append(f"GFW hourly publish 缺少: {', '.join(missing)}")

    if errors:
        print("⚠️  設定錯誤:")
        for error in errors:
            print(f"   - {error}")
        return False

    return True


def print_config():
    """顯示目前設定（隱藏敏感資訊）"""
    print("=" * 50)
    print("📋 設定")
    print("=" * 50)
    print(f"   環境: {'Production' if IS_PRODUCTION else 'Development'}")
    print(f"   TDX: {'✓' if TDX_APP_ID else '✗'}")
    print(f"   CWA: {'✓' if CWA_API_KEY else '✗'}")
    print(f"   S3:  {'✓ ' + S3_BUCKET if S3_BUCKET else '✗ (使用本地儲存)'}")
    print(f"   Supabase: {'✓' if SUPABASE_ENABLED and SUPABASE_DB_URL else '✗ (未啟用)'}")
    print(f"   API: {'✓ Port ' + str(API_PORT) if API_KEY else '✗ (未設定 API_KEY)'}")
    print(f"   通知: {f'✓ Telegram (日報 {DAILY_REPORT_TIME})' if TELEGRAM_BOT_TOKEN else '✗'}")
    print(f"   資料目錄: {LOCAL_DATA_DIR}")
    print("=" * 50)
