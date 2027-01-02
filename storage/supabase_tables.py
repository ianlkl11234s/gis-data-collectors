"""Supabase 寫入的表對應設定

把 collector_name → (history_table, current_table, columns) 的對應從
SupabaseWriter class 拆出，讓 writer 專注在寫入邏輯、設定集中管理。

配置欄位：
- history: 歷史（append-only / 分區）表名；省略＝只寫 current
- columns: history INSERT 欄位順序
- current: 最新狀態表名（可選）
- current_key: current 表的唯一鍵（配合 UPSERT）；複合鍵寫 'a,b'（不支援 current_skip_unchanged）
- current_columns: current 欄位順序（可選，省略則同 columns）
- upsert_key: history 表的唯一鍵（ON CONFLICT 使用）
- upsert_strategy: 'do_nothing' 則 ON CONFLICT DO NOTHING
- keep_on_null: DO UPDATE 時，列出的欄位新值為 NULL 則保留既有值（COALESCE）
- current_prune_by: 寫完 current 後刪掉該欄位 < 本批次 ts 的 stale rows
- is_reference: True 代表 collector 走自訂的 reference 寫入流程（不用此 map）
- is_multi_table: True 代表 collector 有特殊多表寫入邏輯（由 writer 內 _write_multi_table 處理）
- current_skip_unchanged: 選填 dict。current 表 upsert「資料值沒變就不寫」（逐表 opt-in，缺省＝每輪全量寫）。
  設定項與安全條件見 storage/current_upsert.py 檔頭；逐表讀者盤點見 gis-agent-system
  projects/2026-11-30-db-stability/C1-reader-inventory.md。只有確認沒有讀者依賴「列的時間戳」才能開。
- upstream_time_col: 選填。上游資料本身的時間欄（不是收集時間）；writer 取本輪最大值放進執行收據的
  upstream_max_at（gis-platform mig 558），pulse-data 用它分辨「有跑但沒新資料」。沒填＝未知
"""


# collector_name → 配置 dict
TABLE_MAP = {
    'youbike': {
        'history': 'live.youbike_snapshots',
        'current': 'live.youbike_current',
        'current_key': 'station_uid',
        'columns': ['station_uid', 'city', 'available_rent', 'available_return', 'total', 'collected_at'],
        'current_skip_unchanged': {'cadence_min': 10, 'slots': 3, 'max_age_min': 60},
    },
    'bus': {
        'history': 'live.bus_positions',
        'current': 'live.bus_current',
        'current_key': 'plate_numb',
        'columns': ['plate_numb', 'route_uid', 'route_name', 'direction', 'bus_lat', 'bus_lng', 'speed', 'city', 'collected_at'],
        'current_skip_unchanged': {'cadence_min': 2, 'slots': 4, 'max_age_min': 30},
    },
    'bus_intercity': {
        'history': 'live.bus_intercity_positions',
        'current': 'live.bus_intercity_current',
        'current_key': 'plate_numb',
        'columns': ['plate_numb', 'route_uid', 'route_name', 'direction', 'bus_lat', 'bus_lng', 'speed', 'city', 'collected_at'],
        'current_skip_unchanged': {'cadence_min': 2, 'slots': 4, 'max_age_min': 30},
    },
    'weather': {
        'history': 'live.weather_observations',
        'current': 'live.weather_current',
        'current_key': 'station_id',
        'columns': ['station_id', 'station_name', 'temperature', 'humidity', 'pressure', 'wind_speed', 'wind_direction', 'rainfall', 'observed_at', 'collected_at', 'geom'],
        'current_columns': ['station_id', 'station_name', 'temperature', 'humidity', 'pressure', 'wind_speed', 'wind_direction', 'rainfall', 'observed_at', 'geom'],
    },
    'temperature': {
        'history': 'live.temperature_grids',
        'columns': ['grid_lat', 'grid_lng', 'temperature', 'observed_at', 'collected_at'],
        # 氣象署還沒更新時會抓到同一個觀測時間；表沒有唯一限制，重寫會讓每格變兩筆、
        # 前端整張圖錯位（pulse-board #416）。已寫過的觀測時間就略過，查 DB 判斷，重啟後也有效。
        'history_once_per_observed_at': True,
    },
    'tra_train': {
        'history': 'live.train_positions',
        'columns': ['train_no', 'train_type', 'station_id', 'delay_minutes', 'collected_at'],
    },
    'tourist_shuttle': {
        'history': 'live.tourist_shuttle_positions',
        'current': 'live.tourist_shuttle_current',
        'current_key': 'plate_numb',
        'columns': [
            'plate_numb', 'operator_id', 'route_uid', 'sub_route_uid',
            'sub_route_name', 'taiwan_trip_name', 'direction',
            'lat', 'lng', 'speed', 'azimuth', 'gps_time', 'collected_at',
        ],
    },
    'parking': {
        # OnStreet 路邊停車（既有 collector parking.py，221 補 Supabase 寫入）
        'history': 'live.parking_segments_availability',
        'current': 'live.parking_segments_current',
        'current_key': 'segment_id',
        'columns': [
            'segment_id', 'segment_name', 'city',
            'total_spaces', 'available_spaces', 'occupancy',
            'full_status', 'service_status', 'charge_status',
            'space_types', 'data_collect_time', 'collected_at',
        ],
        # data_collect_time 是上游時間，RPC get_parking_segments_current 不讀 → 不參與比較
        'current_skip_unchanged': {'ignore_cols': ['data_collect_time'], 'cadence_min': 15, 'slots': 3, 'max_age_min': 90},
    },
    'road_congestion': {
        # 省道+市區即時路況統一表（source/city 分流）
        'history': 'live.road_sections_live',
        'current': 'live.road_sections_current',
        'current_key': 'section_uid',
        'columns': [
            'section_uid', 'section_id', 'source', 'city', 'authority_code',
            'travel_time', 'travel_speed', 'congestion_level', 'congestion_level_id',
            'data_sources', 'data_collect_time', 'collected_at',
        ],
        # history dedup：(congestion_level, travel_speed, travel_time) 任一變動，
        # 或該 section_uid 首次出現才寫 history；current 仍每輪全量 upsert。
        # 見 _write_to_db 的通用 dedup 邏輯（比照 road_event_live 的 content-diff 作法）。
        'history_dedup_cols': ['congestion_level', 'travel_speed', 'travel_time'],
        # current 沒變不寫：讀者只有 refresh_road_congestion_daily 的 section 清單（不讀時間欄）
        # 與表層級 max(collected_at) 監控（輪替槽維持）。data_collect_time 沒有讀者 → 不比較。
        'current_skip_unchanged': {'ignore_cols': ['data_collect_time'], 'cadence_min': 5, 'slots': 4, 'max_age_min': 60},
    },
    'parking_offstreet': {
        # OffStreet 路外場館（新 collector parking_offstreet.py，City/SA/Tourism 3 變體）
        'history': 'live.parking_lots_availability',
        'current': 'live.parking_lots_current',
        'current_key': 'car_park_uid',
        'columns': [
            'car_park_uid', 'car_park_id', 'car_park_name',
            'source_category', 'authority_code', 'sub_category',
            'total_spaces', 'available_spaces',
            'full_status', 'service_status', 'charge_status',
            'space_types', 'data_collect_time', 'collected_at',
        ],
        'current_skip_unchanged': {'ignore_cols': ['data_collect_time'], 'cadence_min': 15, 'slots': 3, 'max_age_min': 90},
    },
    'ship_ais': {
        'history': 'live.ship_positions',
        'current': 'live.ship_current',
        'current_key': 'mmsi',
        'columns': ['mmsi', 'ship_name', 'ship_type', 'lat', 'lng', 'speed', 'heading', 'collected_at', 'geom'],
        'current_columns': ['mmsi', 'ship_name', 'ship_type', 'lat', 'lng', 'speed', 'heading', 'collected_at', 'geom'],
        # geom 由 lat/lng 衍生 → 比 lat/lng。max_age 遠小於 cleanup-ship-current 的 7 天門檻。
        # 實際在 HiCloud VM 跑的是 external/ship_ais_vm（以 SHIP_CURRENT_SKIP_UNCHANGED=1 開啟，預設關）。
        'current_skip_unchanged': {'ignore_cols': ['geom'], 'cadence_min': 10, 'slots': 6, 'max_age_min': 180},
    },
    'gfw_vessel_presence': {
        # GFW run ledger + daily presence snapshots + vessel current are one atomic unit.
        'is_multi_table': True,
    },
    'earthquake': {
        # 一支 collector 寫 3 張表（gis-platform migration 321）：
        #   live.earthquake_events      UNIQUE(event_id)              DO UPDATE（報告會修訂）
        #   live.earthquake_station_obs UNIQUE(event_id, station_id)  DO NOTHING
        #   live.tsunami_alerts         UNIQUE(tsunami_no, report_no, issued_at) DO NOTHING
        'is_multi_table': True,
    },
    'animal_adoption': {
        # 一輪完整名單需原子寫 run ledger + snapshots，再由 platform function
        # 更新 current / analytics daily；不能走通用 current_prune。
        'is_multi_table': True,
    },
    'animal_shelter_outcomes': {
        # 農業部 41236 月報：run ledger + immutable source rows。
        'is_multi_table': True,
    },
    'animal_shelter_pressure': {
        # 農業部 73396 月報：ID 唯一，但同月/縣市 revision 必須保留。
        'is_multi_table': True,
    },
    'animal_veterinary_clinics': {'is_multi_table': True},
    'animal_licensed_pet_businesses': {'is_multi_table': True},
    'animal_protection_offices': {'is_multi_table': True},
    'earthquake_catalog': {
        # CWA E-A0073-001 完整地震目錄（含無感）— 與 earthquake 共用 earthquake_events，
        # 靠 report_type='catalog' 區分；event_id 沿用 cat_{OriginTime}_{lat}_{lon}
        'history': 'live.earthquake_events',
        'columns': ['event_id', 'magnitude', 'depth_km', 'epicenter_lat', 'epicenter_lng', 'location_desc', 'occurred_at', 'report_type', 'geom', 'raw_data'],
        'upsert_key': 'event_id',
        'upsert_strategy': 'do_nothing',
    },
    'earthquake_town_intensity': {
        # CWA E-A0015-005 鄉鎮震度（368 列/次）— UNIQUE(origin_time, town_code)
        'history': 'live.earthquake_town_intensity',
        'columns': [
            'origin_time', 'report_id', 'earthquake_no', 'magnitude', 'depth_km',
            'epicenter_lat', 'epicenter_lon',
            'county_name', 'county_code', 'county_max_intensity',
            'town_name', 'town_code', 'lat', 'lon',
            'intensity', 'intensity_value', 'geom', 'collected_at',
        ],
        'upsert_key': 'origin_time,town_code',
        'upsert_strategy': 'do_nothing',
    },
    'earthquake_shakemap_grid': {
        # NCDR EQ1 2.5km 網格（4,377 列/次）— UNIQUE(event_time, lon, lat)
        'history': 'live.earthquake_shakemap_grid',
        'columns': [
            'event_name', 'event_time', 'magnitude', 'eq_lon', 'eq_lat', 'depth',
            'lon', 'lat', 'pga', 'pgv', 'intensity', 'geom', 'collected_at',
        ],
        'upsert_key': 'event_time,lon,lat',
        'upsert_strategy': 'do_nothing',
    },
    'earthquake_moment_tensor': {
        # AutoBATS 震源機制解 — UNIQUE(origin_time_utc, solution_type)
        # 走 DO UPDATE：Final(A) 解晚到、Quick(R) 解重算都要能覆蓋
        'history': 'live.earthquake_moment_tensor',
        'columns': [
            'origin_time_utc', 'origin_time_local', 'event_id', 'lat', 'lon',
            'ml', 'mw', 'm0',
            'strike1', 'dip1', 'rake1', 'strike2', 'dip2', 'rake2',
            'centroid_depth', 'cwb_depth', 'clvd_pct', 'iso_pct',
            'misfit', 'gap', 'nsta', 'quality', 'tensor',
            'solution_type', 'beachball_url', 'raw', 'geom', 'collected_at',
        ],
        'upsert_key': 'origin_time_utc,solution_type',
    },
    'rail_timetable': {
        'is_reference': True,
    },
    'flight_fr24': {
        'is_multi_table': True,  # 特殊處理：trail 寫入 flight_trails
    },
    'flight_fr24_zone': {
        'history': 'live.flight_positions',
        'columns': ['flight_id', 'callsign', 'aircraft_type', 'origin', 'destination', 'lat', 'lng', 'altitude', 'speed', 'heading', 'collected_at', 'geom'],
    },
    'flight_opensky': {
        'history': 'live.flight_positions',
        'columns': ['flight_id', 'callsign', 'aircraft_type', 'origin', 'destination', 'lat', 'lng', 'altitude', 'speed', 'heading', 'collected_at', 'geom'],
    },
    'freeway_vd': {
        'is_multi_table': True,  # 特殊處理：sections + vd 分兩張表
        # 只作用於 live.freeway_sections_current（supabase_writer._write_multi_table）；
        # 讀者只 JOIN 取路段名稱／幾何，不讀時間欄。
        'current_skip_unchanged': {'cadence_min': 10, 'slots': 3, 'max_age_min': 90},
    },
    'satellite': {
        'history': 'live.satellite_positions',
        'current': 'live.satellite_current',
        'current_key': 'norad_id',
        'columns': ['norad_id', 'name', 'constellation', 'orbit_type', 'lat', 'lng', 'altitude_km', 'velocity_kms', 'inclination', 'period_min', 'tle_epoch', 'collected_at', 'geom'],
        'current_columns': ['norad_id', 'name', 'constellation', 'orbit_type', 'lat', 'lng', 'altitude_km', 'velocity_kms', 'inclination', 'period_min', 'tle_epoch', 'collected_at', 'geom'],
        # 寫完 current 後把本批次沒更新到的 stale rows 刪掉，維持 current 語意為「最新快照」
        'current_prune_by': 'collected_at',
    },
    'launch': {
        'is_multi_table': True,  # 特殊處理：launches + pads + events 分三張表
    },
    'ncdr_alerts': {
        'history': 'live.disaster_alerts',
        'columns': [
            'identifier', 'sender', 'sender_name', 'author', 'category', 'event', 'event_term',
            'urgency', 'severity', 'certainty', 'status', 'msg_type', 'scope',
            'headline', 'description', 'instruction', 'area_desc', 'geocodes',
            'sent', 'effective', 'onset', 'expires', 'cap_url',
            'feed_title', 'feed_summary', 'geom', 'collected_at',
        ],
        'upsert_key': 'identifier',
    },
    'cwa_satellite': {
        'history': 'live.cwa_imagery_frames',
        'columns': [
            'dataset_id', 'observed_at', 'image_bytes', 'mime_type',
            'lon_min', 'lon_max', 'lat_min', 'lat_max',
            'width', 'height', 'image_size', 'product_url', 'resource_desc',
            'image_key', 'collected_at',
        ],
        # 複合 PK (dataset_id, observed_at)：用 ON CONFLICT DO NOTHING
        # 因為同一觀測時間的 PNG 內容固定，重複抓不需更新
        'upsert_key': 'dataset_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'cloudflare_radar': {
        # Provider run ledger + canonical observations are one atomic write;
        # the migration trigger projects current.  Cloudflare's multiple
        # signals remain one family and do not directly create incidents.
        'is_multi_table': True,
    },
    'ioda_internet_health': {
        # Same canonical tables as Cloudflare, under an independent provider
        # job and evidence_family.  Missing/trailing-null values stay NULL.
        'is_multi_table': True,
    },
    'ripe_atlas_internet_health': {
        # Reviewed Atlas results are aggregated before this boundary.  Raw
        # provider rows stay in the private local/S3 archive.
        'is_multi_table': True,
    },
    'ripe_ris_live': {
        # Five-minute stream windows write only source_runs + canonical
        # observations.  Raw BGP JSON remains in the private durable spool/S3.
        'is_multi_table': True,
    },
    'cwa_marine_observation': {
        # reference station + long history + current cache + orphan quarantine are one transaction.
        'is_multi_table': True,
    },
    'isohe_port_marine': {
        # Same canonical tables as CWA; source_network makes instruments non-overwriting.
        'is_multi_table': True,
    },
    'foursquare_poi': {
        'history': 'reference.foursquare_poi',
        'columns': [
            'fsq_place_id', 'name', 'category', 'subcategory',
            'city', 'district', 'address', 'geom',
            'tel', 'website', 'fsq_category_ids',
            'date_refreshed', 'date_closed', 'properties', 'imported_at',
        ],
        'upsert_key': 'fsq_place_id',
    },
    'air_quality_imagery': {
        'history': 'live.aqi_imagery_frames',
        'columns': [
            'product_type', 'observed_at', 'image_bytes', 'mime_type',
            'image_size', 'product_url', 'image_key', 'collected_at',
        ],
        # PK (product_type, observed_at)：同小時同產品重複抓不寫入
        'upsert_key': 'product_type,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'air_quality': {
        'history': 'live.air_quality_observations',
        'current': 'live.air_quality_current',
        'current_key': 'station_id',
        'columns': [
            'station_id', 'station_name', 'county', 'aqi', 'pollutant', 'status',
            'pm25', 'pm10', 'o3', 'o3_8hr', 'no2', 'so2', 'co', 'co_8hr',
            'nox', 'no', 'pm25_avg', 'pm10_avg', 'so2_avg',
            'wind_speed', 'wind_direction',
            'observed_at', 'collected_at', 'geom',
        ],
        'current_columns': [
            'station_id', 'station_name', 'county', 'aqi', 'pollutant', 'status',
            'pm25', 'pm10', 'o3', 'o3_8hr', 'no2', 'so2', 'co', 'co_8hr',
            'nox', 'no', 'pm25_avg', 'pm10_avg', 'so2_avg',
            'wind_speed', 'wind_direction',
            'observed_at', 'geom',
        ],
    },
    'air_quality_microsensors': {
        'history': 'live.micro_sensor_readings',
        'columns': [
            'device_id', 'source', 'site_name', 'area', 'app',
            'pm25', 'pm10', 'pm1', 'temperature', 'humidity',
            'observed_at', 'collected_at', 'geom',
        ],
        'upstream_time_col': 'observed_at',  # 執行收據：感測器觀測時間（上游凍結時才看得出來）
    },
    'taichung_microsensors': {
        'history': 'live.micro_sensor_readings',  # 與 air_quality_microsensors 同表，source='taichung'
        'columns': [
            'device_id', 'source', 'site_name', 'area', 'app',
            'pm25', 'pm10', 'pm1', 'temperature', 'humidity',
            'observed_at', 'collected_at', 'geom',
        ],
        'upstream_time_col': 'observed_at',
    },
    'colife_pm25': {
        # 只有 current（沒有 history：歷史在 S3 colife_pm25/archives/）；複合鍵 (source, device_id)
        'current': 'live.micro_sensor_current',
        'current_key': 'source,device_id',
        'columns': [
            'source', 'device_id', 'device_name', 'site_name', 'area', 'pm25',
            'observed_at', 'collected_at', 'geom',
        ],
        'upstream_time_col': 'observed_at',
    },
    'pelyr_vessels': {
        # 只有 current（歷史在 S3 pelyr_vessels/archives/）；站主限定，不給 AI 倉庫
        'current': 'live.pelyr_vessels_current',
        'current_key': 'mmsi',
        'columns': [
            'mmsi', 'ship_name', 'ship_type', 'imo', 'call_sign', 'destination', 'length_m',
            'nav_status', 'speed_knots', 'course_deg', 'heading_deg', 'plausibility', 'source_id',
            'observed_at', 'collected_at', 'geom',
        ],
        'upstream_time_col': 'observed_at',
    },
    'water_reservoir': {
        'history': 'live.reservoir_status',
        'columns': [
            'reservoir_id', 'snapshot_at',
            'water_level_m', 'effective_storage_wan_m3',
            'inflow_cms', 'total_outflow_cms', 'spillway_outflow_cms',
            'basin_rainfall_mm', 'hourly_rainfall_mm',
            'status_type', 'collected_at',
        ],
        'upsert_key': 'reservoir_id,snapshot_at',
        'upsert_strategy': 'do_nothing',
        'upstream_time_col': 'snapshot_at',  # 執行收據：水庫觀測時間
    },
    'river_water_level': {
        'history': 'live.river_water_level',
        'columns': ['station_id', 'observed_at', 'water_level_m', 'check_result', 'collected_at'],
        'upsert_key': 'station_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'rain_gauge_realtime': {
        'history': 'live.rain_gauge_readings',
        'columns': [
            'station_id', 'station_name', 'county', 'town', 'lat', 'lng',
            'precipitation_10min', 'precipitation_1hr', 'precipitation_3hr',
            'precipitation_6hr', 'precipitation_12hr', 'precipitation_24hr',
            'observed_at', 'collected_at', 'geom',
        ],
        'upsert_key': 'station_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'npa_traffic_accident_a1': {
        'history': 'live.traffic_accidents_a1',
        'columns': [
            'accident_class', 'occurred_at', 'agency', 'location',
            'lat', 'lon', 'weather', 'light', 'road_type', 'speed_limit',
            'accident_type_major', 'accident_type_sub',
            'cause_main_major', 'cause_main_sub',
            'death_injury', 'party_order', 'party_type_major', 'party_type_sub',
            'party_gender', 'party_age', 'is_hit_and_run',
            'dedup_hash', 'geom', 'collected_at',
        ],
        'upsert_key': 'dedup_hash',
        'upsert_strategy': 'do_nothing',
        'upstream_time_col': 'occurred_at',  # 執行收據：事故發生時間
    },
    'immigration_apis_airport': {
        'history': 'live.border_airport_snapshot',
        'columns': [
            'airport', 'terminal', 'in_out', 'in_out_code',
            'gender', 'nationality', 'age_band', 'pax_count',
            'endpoint_code', 'collected_at',
        ],
        # append-only：每次 snapshot 全寫進去（無 upsert key）
    },
    'correctional_daily_snapshot': {
        'history': 'live.prison_population_daily',
        'columns': [
            'observed_date', 'total_inmates', 'male_inmates', 'female_inmates',
            'approved_capacity', 'over_capacity_pct', 'new_in_count', 'new_out_count',
            'collected_at',
        ],
        'upsert_key': 'observed_date',
        'upsert_strategy': 'update',  # 同日多次抓取覆寫，最新值勝
    },
    'er_hospital_realtime': {
        'history': 'live.er_hospital_status',
        'current': 'live.er_hospital_current',
        'current_key': 'hosp_id',
        'columns': [
            'hosp_id', 'hosp_name', 'area_no', 'area_name', 'cont_type', 'level_name',
            'inform', 'wait_see_cnt', 'wait_bed_cnt', 'wait_general_cnt', 'wait_icu_cnt',
            'source_url', 'observed_at', 'collected_at',
        ],
        'current_columns': [
            'hosp_id', 'hosp_name', 'area_no', 'area_name', 'cont_type', 'level_name',
            'inform', 'wait_see_cnt', 'wait_bed_cnt', 'wait_general_cnt', 'wait_icu_cnt',
            'source_url', 'observed_at',
        ],
        'upsert_key': 'hosp_id,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'tpml_seat': {
        'history': 'live.tpml_seat_status',
        'current': 'live.tpml_seat_current',
        'current_key': 'area_id',
        'columns': [
            'area_id', 'branch_name', 'floor_name', 'area_name',
            'free_count', 'total_count', 'is_closed',
            'observed_at', 'collected_at',
        ],
        'current_columns': [
            'area_id', 'branch_name', 'floor_name', 'area_name',
            'free_count', 'total_count', 'is_closed',
            'observed_at',
        ],
        'upsert_key': 'area_id,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'groundwater_level': {
        'history': 'live.groundwater_level_readings',
        'columns': [
            'station_id', 'well_name', 'agency_unit',
            'water_level_m', 'voltage',
            'observed_at', 'collected_at',
        ],
        'upsert_key': 'station_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'water_reservoir_daily_ops': {
        'history': 'live.reservoir_daily_ops',
        'columns': [
            'reservoir_id', 'reservoir_name', 'observed_at',
            'effective_capacity_wan', 'dead_water_level_m', 'normal_water_level_max',
            'basin_rainfall_mm', 'inflow_wan_m3', 'crossflow_wan_m3',
            'outflow_discharge_wan', 'outflow_total_wan',
            'regulatory_discharge_wan', 'outflow_wan',
            'collected_at',
        ],
        'upsert_key': 'reservoir_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'wra_drought_alert': {
        # history: ON CONFLICT (region_name, published_date) DO NOTHING（同公告日去重）
        # current: UPSERT by region_name（每縣市最新狀態）
        'history': 'public.drought_alert_history',
        'current': 'public.drought_alert_current',
        'current_key': 'region_name',
        'columns': [
            'region_name', 'alert_level', 'alert_label', 'alert_color',
            'published_date', 'source_hash', 'source_url', 'fetched_at',
        ],
        'upsert_key': 'region_name,published_date',
        'upsert_strategy': 'do_nothing',
    },
    'iot_wra': {
        'history': 'live.iot_wra_measurements',
        'columns': [
            'iow_station_id', 'physical_quantity_id', 'station_type',
            'observed_at', 'name', 'full_name', 'si_unit', 'value',
            'collected_at',
        ],
        'upsert_key': 'iow_station_id,physical_quantity_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'uswg': {
        'history': 'live.uswg_measurements',
        'columns': [
            'iow_station_id', 'physical_quantity_id', 'observed_at',
            'name', 'si_unit', 'value', 'collected_at',
        ],
        'upsert_key': 'iow_station_id,physical_quantity_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'wic_sewer': {
        'history': 'live.taipei_sewer_measurements',
        'columns': [
            'station_no', 'observed_at', 'level_out', 'ground_far', 'voltage', 'collected_at',
        ],
        'upsert_key': 'station_no,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'wic_evacuate': {
        'history': 'live.taipei_evacuate_status',
        'columns': [
            'station_no', 'observed_at',
            'fo01', 'fc01', 'flt01', 'fo02', 'fc02', 'flt02', 'collected_at',
        ],
        'upsert_key': 'station_no,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'wic_pumb': {
        'history': 'live.taipei_pumb_status',
        'columns': [
            'stn_id', 'observed_at', 'inner_value', 'outer_value',
            'pumb_status', 'door_status', 'collected_at',
        ],
        'upsert_key': 'stn_id,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'precipitation_raster': {
        'history': 'live.precipitation_raster_frames',
        'columns': [
            'cumulative_hours', 'observed_at', 'image_bytes', 'mime_type',
            'image_size', 'ul_lat', 'ul_lng', 'br_lat', 'br_lng',
            'width_m', 'height_m', 'is_empty', 'source_url', 'collected_at',
        ],
        'upsert_key': 'cumulative_hours,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'waste_positions': {
        # 表 schema 見 gis-platform/migrations/065_waste_management.sql §5.5
        # append-only history；前端用 DISTINCT ON (vehicle_no) ORDER BY observed_at DESC 取最新位置。
        # 輪詢時間窗重疊會抓到同一點 → gis-platform 458 加 (city, vehicle_no, observed_at)
        # 唯一索引；do_nothing 產生不指定目標的 ON CONFLICT DO NOTHING，索引建好前後都能寫。
        # 正式寫入走 HiCloud VM（external/waste_positions_vm/），此路徑在 Zeabur 停用，保持兩邊一致。
        'history': 'spatial.waste_positions_realtime',
        'columns': [
            'city', 'vehicle_no', 'route_id', 'status',
            'geometry', 'observed_at', 'source_url',
        ],
        'upsert_key': 'city,vehicle_no,observed_at',
        'upsert_strategy': 'do_nothing',
    },
    'road_event_live': {
        # 表 schema 見 gis-platform/migrations/078_road_events.sql
        # 同表 history append + current upsert (PK: event_id, source)
        # 走 is_multi_table 自訂寫入（既有 current_key 不支援複合 PK）
        'is_multi_table': True,
    },
    'road_event_planned': {
        'is_multi_table': True,
    },
    'news_events': {
        # 表 schema 見 gis-platform/migrations/162（live.news_events）+ 164（v2 三維度）
        # geom 不由 collector 提供：DB trigger 由 admin_code 查 township centroid
        # url_norm 有 UNIQUE constraint → ON CONFLICT DO NOTHING（重複抓不更新）
        'history': 'live.news_events',
        'columns': [
            'source', 'url', 'url_norm', 'title', 'summary', 'category',
            'location_name', 'county', 'admin_code',
            'published_ts', 'confidence', 'title_simhash',
            # v2（2026-06-13）：LLM 評估的 GIS 相關性 / 嚴重度 / 是否為事件
            'gis_relevance', 'severity', 'is_event',
        ],
        'upsert_key': 'url_norm',
        'upsert_strategy': 'do_nothing',
    },
    'global_events': {
        # Migration 389 prepares immutable Collector batch/run receipts only.
        # Event current/version publishing remains a separate fixed publisher.
        'is_multi_table': True,
        'contract': 'global-events/supabase-lifecycle-v1-migration-389',
    },
    'power_taipower': {
        # 台電即時電力供需：單一 collector 寫 3 張表
        #   live.power_system_status   UNIQUE(observed_at)             DO NOTHING
        #   live.power_generation_unit UNIQUE(unit_name, observed_at)  DO NOTHING
        #   live.power_region_demand   UNIQUE(region, observed_at)     DO NOTHING
        # 表 schema 見 gis-platform/migrations/145_power_taipower_realtime.sql
        'is_multi_table': True,
    },
    'global_climate_usgs_earthquake': {
        # USGS 全球地震 hourly feed — gis-platform migration 261
        # UNIQUE(event_id) + UNIQUE(dedup_hash) 雙保險，ON CONFLICT DO NOTHING
        'history': 'live.earthquakes_global',
        'columns': [
            'event_id', 'mag', 'place', 'observed_at', 'depth_km',
            'raw_json', 'dedup_hash', 'geom', 'collected_at',
        ],
        'upsert_key': 'event_id',
        'upsert_strategy': 'do_nothing',
    },
    'global_climate_jma_typhoon': {
        # JMA RSMC Tokyo 颱風 time-point decomposed — gis-platform migration 261
        # UNIQUE(storm_id, source, valid_at, point_type, advisory_number) DO NOTHING
        'history': 'live.typhoon_positions',
        'columns': [
            'storm_id', 'source', 'valid_at', 'point_type', 'advisory_number',
            'advisory_issued_at', 'name_local', 'name_en',
            'center_lat', 'center_lon', 'center_pressure_hpa', 'max_wind_kt',
            'gale_radius_km', 'storm_radius_km', 'geom', 'raw_json', 'collected_at',
            # migration 476
            'max_wind_ms', 'max_gust_ms', 'prob70_radius_km', 'wind_radii', 'storm_key',
        ],
        'upsert_key': 'storm_id,source,valid_at,point_type,advisory_number',
        'upsert_strategy': 'do_nothing',
    },
    'global_climate_jtwc': {
        # JTWC ATCF 颱風 time-point decomposed — gis-platform migration 261
        # 跟 jma 共表，靠 source='jtwc' 區分
        'history': 'live.typhoon_positions',
        'columns': [
            'storm_id', 'source', 'valid_at', 'point_type', 'advisory_number',
            'advisory_issued_at', 'name_local', 'name_en',
            'center_lat', 'center_lon', 'center_pressure_hpa', 'max_wind_kt',
            'gale_radius_km', 'storm_radius_km', 'geom', 'raw_json', 'collected_at',
            # migration 476
            'max_wind_ms', 'max_gust_ms', 'prob70_radius_km', 'wind_radii', 'storm_key',
        ],
        'upsert_key': 'storm_id,source,valid_at,point_type,advisory_number',
        'upsert_strategy': 'do_nothing',
    },
    'global_climate_cwa_typhoon': {
        # 氣象署 W-C0034-005 — gis-platform migration 476；跟 jma／jtwc 共表，source='cwa'
        'history': 'live.typhoon_positions',
        'columns': [
            'storm_id', 'source', 'valid_at', 'point_type', 'advisory_number',
            'advisory_issued_at', 'name_local', 'name_en',
            'center_lat', 'center_lon', 'center_pressure_hpa', 'max_wind_kt',
            'gale_radius_km', 'storm_radius_km', 'geom', 'raw_json', 'collected_at',
            'max_wind_ms', 'max_gust_ms', 'prob70_radius_km', 'wind_radii', 'storm_key',
        ],
        'upsert_key': 'storm_id,source,valid_at,point_type,advisory_number',
        'upsert_strategy': 'do_nothing',
    },
    'global_climate_ncdr_typhoon_routes': {
        # NCDR 各國颱風預測 KML — gis-platform migration 476；同一版重抓 DO NOTHING
        'history': 'live.typhoon_agency_forecasts',
        'columns': [
            'agency', 'track_index', 'issued_at', 'issued_label', 'lead_hour', 'valid_at',
            'center_lat', 'center_lon', 'geom', 'collected_at',
        ],
        'upsert_key': 'agency,issued_at,lead_hour,track_index',
        'upsert_strategy': 'do_nothing',
    },
    'global_climate_cmems': {
        # CMEMS NetCDF digest — gis-platform migration 261
        # 每 time slice 一筆 row
        'history': 'live.global_climate_grids',
        'columns': [
            'dataset_id', 'observed_at', 'init_at', 'leadtime_hr',
            'bbox', 'digest', 's3_uri', 'pmtiles_uri', 'raw_size_bytes', 'collected_at',
        ],
        'upsert_key': 'dataset_id,observed_at',
        # do_update（不可改回 do_nothing）：唯一鍵是 (dataset_id, observed_at)，
        # 舊 cycle 的長 leadtime 預報會先佔住某個 valid-time，do_nothing 會讓新 cycle
        # 的 f000 實況被靜默拒絕 → analysis 幀永遠寫不進來（2026-08-14 診斷：近 14 天
        # leadtime_hr=0 零筆，前端風場/海流顯示 +1~3 天預報冒充實況）。
        # 覆蓋方向天然安全：同一 valid-time 一定是較新 cycle 後寫，f000 最後落地。
        'upsert_strategy': 'do_update',
    },
    'global_climate_cams': {
        'history': 'live.global_climate_grids',
        'columns': [
            'dataset_id', 'observed_at', 'init_at', 'leadtime_hr',
            'bbox', 'digest', 's3_uri', 'pmtiles_uri', 'raw_size_bytes', 'collected_at',
        ],
        'upsert_key': 'dataset_id,observed_at',
        'upsert_strategy': 'do_update',  # 理由同 global_climate_cmems
    },
    'global_climate_noaa_gfs': {
        'history': 'live.global_climate_grids',
        'columns': [
            'dataset_id', 'observed_at', 'init_at', 'leadtime_hr',
            'bbox', 'digest', 's3_uri', 'pmtiles_uri', 'raw_size_bytes', 'collected_at',
        ],
        'upsert_key': 'dataset_id,observed_at',
        'upsert_strategy': 'do_update',  # 理由同 global_climate_cmems
    },
    'lightning_events': {
        # 台電落雷 nid 61139（snapshot 1 分鐘覆寫，collector 5 分 cron 去重累積）
        # 表 schema 見 gis-platform/migrations/183_realtime_lightning_events.sql
        #             + 338_lightning_dual_source.sql（加 source，UNIQUE 改含 source）
        # UNIQUE(source, event_id) + UNIQUE(source, dedup_hash) 雙保險，ON CONFLICT DO NOTHING
        'history': 'live.lightning_events',
        'columns': [
            'event_id', 'strike_time', 'lon', 'lat',
            'intensity_ka', 'strike_type', 'dedup_hash', 'source',
            'geom', 'observed_at', 'collected_at',
        ],
        'upsert_key': 'source,event_id',
        'upsert_strategy': 'do_nothing',
    },
    'lightning_cwa': {
        # 氣象署落雷 O-A0039-001（滾動 1 小時視窗，每 5 分更新）— 寫**同一張表**，
        # 靠 source='cwa' 區分。台電自 2026-07-10 起端點活著但永遠回空檔，
        # 這一源同時是替代與交叉驗證（單邊靜默斷供會立刻現形）。
        'history': 'live.lightning_events',
        'columns': [
            'event_id', 'strike_time', 'lon', 'lat',
            'intensity_ka', 'strike_type', 'dedup_hash', 'source',
            'geom', 'observed_at', 'collected_at',
        ],
        'upsert_key': 'source,event_id',
        'upsert_strategy': 'do_nothing',
    },
    'nuclear_radiation': {
        # 核設施環境輻射劑量 nid 42326（51 站，15 分 cron）
        # 表 schema 見 gis-platform/migrations/184_realtime_nuclear_radiation.sql
        # history: live.nuclear_radiation_measurements UNIQUE(station_id, observed_at) DO NOTHING
        # current: live.nuclear_radiation_stations PK=station_id UPSERT
        'history': 'live.nuclear_radiation_measurements',
        'current': 'live.nuclear_radiation_stations',
        'current_key': 'station_id',
        'columns': [
            'station_id', 'station_name', 'dose_usvh', 'observed_at',
            'lon', 'lat', 'is_stale', 'geom', 'collected_at',
        ],
        'current_columns': [
            'station_id', 'station_name', 'dose_usvh', 'observed_at',
            'lon', 'lat', 'is_stale', 'geom',
        ],
        'upsert_key': 'station_id,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'openaq': {
        # OpenAQ v3 多國空品測站 — gis-platform migration 561
        # 測站 metadata 由 collector 呼叫 writer._upsert_openaq_locations() 寫 live.openaq_locations（有變才 UPDATE）
        'history': 'live.openaq_measurements',
        'columns': ['observed_at', 'sensor_id', 'location_id', 'parameter', 'units', 'value', 'collected_at'],
        'upsert_key': 'observed_at,sensor_id',
        'upsert_strategy': 'do_nothing',
        'upstream_time_col': 'observed_at',
    },
    'water_outage': {
        # 台水停水公告每小時彙總 — gis-platform migration 593（每小時第一筆為準，DO NOTHING）
        'history': 'live.water_outage_hourly',
        'columns': ['observed_hour', 'observed_at', 'cases', 'planned_cases', 'households', 'unlisted_cases',
                    'by_county', 'collected_at'],
        'upsert_key': 'observed_hour',
        'upsert_strategy': 'do_nothing',
        'upstream_time_col': 'observed_at',
    },
    'taoyuan_water_level': {
        # 桃園市自建水位站時序 — gis-platform migration 594（上游未更新的站同鍵略過，DO NOTHING）
        'history': 'live.taoyuan_water_level',
        'columns': ['observed_at', 'station_id', 'water_level_m', 'collected_at'],
        'upsert_key': 'observed_at,station_id',
        'upsert_strategy': 'do_nothing',
        'upstream_time_col': 'observed_at',
    },
    'metoffice_warnings': {
        # 英國 Met Office NSWWS 警報版本 — gis-platform migration 562（只寫沒見過的版本，DO NOTHING）
        'history': 'live.metoffice_warning_events',
        'columns': ['modified_at', 'warning_id', 'warning_version', 'warning_status', 'warning_level',
                    'weather_types', 'warning_likelihood', 'warning_impact', 'valid_from', 'valid_to',
                    'issued_at', 'headline', 'update_description', 'region_codes', 'affected_areas',
                    'properties', 'geom', 'geometry_type', 'source', 'source_uuid', 'feed_updated_at',
                    'collected_at'],
        'upsert_key': 'modified_at,warning_id,warning_version,warning_status',
        'upsert_strategy': 'do_nothing',
        'upstream_time_col': 'modified_at',
    },
    'metoffice_obs': {
        # 英國 Met Office 陸地測站逐時觀測 — gis-platform migration 562
        # 站表由 collector 呼叫 writer._upsert_metoffice_obs_stations() 寫 live.metoffice_obs_stations（有變才 UPDATE）
        'history': 'live.metoffice_obs_measurements',
        'columns': ['observed_at', 'geohash', 'temperature', 'humidity', 'mslp', 'visibility',
                    'wind_speed', 'wind_gust', 'weather_code', 'wind_direction', 'pressure_tendency',
                    'extra', 'collected_at'],
        'upsert_key': 'observed_at,geohash',
        'upsert_strategy': 'do_nothing',
        'upstream_time_col': 'observed_at',
    },
    'nusc_gamma_radiation': {
        # 核安會全國環境輻射 datagov 119233 — gis-platform migration 419
        'history': 'live.nusc_gamma_measurements',
        'current': 'live.nusc_gamma_stations',
        'current_key': 'station_id',
        'columns': [
            'station_id', 'station_name', 'dose_usvh', 'observed_at',
            'lon', 'lat', 'is_stale', 'geom', 'collected_at',
        ],
        'current_columns': [
            'station_id', 'station_name', 'dose_usvh', 'observed_at',
            'lon', 'lat', 'is_stale', 'geom',
        ],
        'upsert_key': 'station_id,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'water_effluent_monitoring': {
        # 放流水 CWMS 22 縣市 wqx_p_* — gis-platform migration 420
        # records 已依 observed_at 升冪 → current 同 key 保留最新
        'history': 'live.water_effluent_readings',
        'current': 'live.water_effluent_current',
        'current_key': 'reading_key',
        'columns': [
            'reading_key',
            'cno',
            'facility_name',
            'county',
            'outlet_no',
            'item_name',
            'value',
            'unit',
            'status',
            'is_exceed',
            'std1',
            'std2',
            'std_note',
            'observed_at',
            'lon',
            'lat',
            'source_dataset',
            'collected_at',
        ],
        'current_columns': [
            'reading_key',
            'cno',
            'facility_name',
            'county',
            'outlet_no',
            'item_name',
            'value',
            'unit',
            'status',
            'is_exceed',
            'std1',
            'std2',
            'std_note',
            'observed_at',
            'lon',
            'lat',
            'source_dataset',
        ],
        'upsert_key': 'reading_key,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'cems_stack_monitoring': {
        # CEMS 煙道 aqx_p_187 + 燃燒塔 aqx_p_493 — gis-platform migration 421
        'history': 'live.cems_stack_readings',
        'current': 'live.cems_stack_current',
        'current_key': 'reading_key',
        'columns': [
            'reading_key',
            'source',
            'cno',
            'facility_name',
            'county',
            'point_no',
            'item_code',
            'item_name',
            'value',
            'unit',
            'std_value',
            'std_law',
            'code2',
            'code2_desc',
            'is_exceed',
            'observed_at',
            'collected_at',
        ],
        'current_columns': [
            'reading_key',
            'source',
            'cno',
            'facility_name',
            'county',
            'point_no',
            'item_code',
            'item_name',
            'value',
            'unit',
            'std_value',
            'std_law',
            'code2',
            'code2_desc',
            'is_exceed',
            'observed_at',
        ],
        'upsert_key': 'reading_key,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'cwa_uv_daily': {
        # CWA 每日紫外線最大值 O-A0005-001 — gis-platform migration 422
        # 同站同日重抓 DO UPDATE（上游補值時覆寫）
        'history': 'live.cwa_uv_daily',
        'columns': [
            'station_id', 'station_name', 'county', 'obs_date', 'observed_at',
            'uv_index', 'uv_raw', 'lon', 'lat', 'geom', 'collected_at',
        ],
        'upsert_key': 'station_id,obs_date',
        # meta 取得失敗時這些欄位為 NULL，不得覆蓋既有值
        'keep_on_null': ['station_name', 'county', 'lon', 'lat', 'geom'],
    },
    'twse_market_index': {
        # TWSE 加權指數 ticker — gis-platform migration 204
        # history: live.market_index_tick UNIQUE(index_code, observed_at) DO NOTHING
        # current: live.market_index_current PK=index_code UPSERT
        'history': 'live.market_index_tick',
        'current': 'live.market_index_current',
        'current_key': 'index_code',
        'columns': [
            'index_code', 'index_name', 'current_value', 'prev_close',
            'open_value', 'high_value', 'low_value',
            'volume_lots', 'value_thousands', 'is_market_open',
            'observed_at', 'collected_at',
        ],
        'current_columns': [
            'index_code', 'index_name', 'current_value', 'prev_close',
            'open_value', 'high_value', 'low_value',
            'volume_lots', 'value_thousands', 'is_market_open',
            'observed_at',
        ],
        'upsert_key': 'index_code,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'food_prices': {
        # 農業部四類批發價（蔬果/漁產/毛豬/家禽）— gis-platform migration 334
        # 單表 append-only；同一 (source, trade_date, category, item_name, market_name)
        # 只保留首次寫入（上游 T+1 定版後不再變動，重抓視為重複）
        'history': 'live.food_price_daily',
        'columns': [
            'trade_date', 'category', 'item_code', 'item_name', 'market_name',
            'price_avg', 'price_high', 'price_mid', 'price_low',
            'quantity', 'unit', 'source', 'collected_at',
        ],
        'upsert_key': 'source,trade_date,category,item_name,market_name',
        'upsert_strategy': 'do_nothing',
    },
    'pla_activity_daily': {
        # 共機每日通報 — gis-platform migration 205
        # 單表，PK = report_date，每日重抓同一日要 UPSERT（內容可能修正）
        'history': 'live.pla_activity_daily',
        'columns': [
            'report_date', 'period_start', 'period_end',
            'aircraft_sorties', 'crossed_median_line_cnt',
            'plan_vessels', 'official_ships',
            'adiz_north', 'adiz_central', 'adiz_southwestern', 'adiz_eastern',
            'raw_text', 'track_chart_url', 'activity_chart_url',
            'source_lang', 'source_url', 'collected_at',
        ],
        'upsert_key': 'report_date',
        'upsert_strategy': 'update',
    },
    'pla_tracks_vectorize': {
        # 共機航跡圖向量化：單一 collector 寫 3 張表
        #   spatial.pla_tracks       活動區多邊形 — 先 DELETE 該日再 INSERT（避免幽靈形狀）
        #   live.pla_activity_items  表格 OCR 項次 — PK(report_date, item_no) UPSERT
        #   spatial.pla_tracks_runs  ledger — PK(report_date) UPSERT，本 collector 的心跳
        # 表 schema 見 gis-platform/migrations/330（tracks）／333（items）／337（runs）
        'is_multi_table': True,
    },
    'yt_live_video_resolver': {
        # YouTube 14 家新聞台直播 videoId 解析 — gis-platform migration 209
        # history: live.yt_live_history UNIQUE(handle, video_id, observed_at) DO NOTHING
        # current: live.yt_live_current PK=handle UPSERT
        'history': 'live.yt_live_history',
        'current': 'live.yt_live_current',
        'current_key': 'handle',
        'columns': [
            'handle', 'channel_id', 'video_id', 'title',
            'is_live', 'view_count', 'last_error',
            'observed_at', 'collected_at',
        ],
        'current_columns': [
            'handle', 'channel_id', 'video_id', 'title',
            'is_live', 'view_count', 'last_error', 'observed_at',
        ],
        'upsert_key': 'handle,video_id,observed_at',
        'upsert_strategy': 'do_nothing',
        'current_touch_updated_at': True,
    },
    'cdc_public_health_weekly': {
        # CDC 公衛週報 — gis-platform migration 206、去重與約束修正見 migration 367
        # UNIQUE NULLS NOT DISTINCT(disease_code, iso_year, iso_week, county_code,
        #                           township_code, age_group, gender, is_imported)
        #
        # ⚠️ 2026-08-21 由 do_nothing 改成 DO UPDATE（拿掉 upsert_strategy 即是）：
        #   1. 原註解「CDC 確認後不會回修」**是錯的** —— 同一 key 的多份副本值不同
        #      （例：2026-W29 台南市 65+ 431 vs 432），CDC 確實會回修。
        #      DO NOTHING 會讓數值永遠凍在第一次抓到的未修訂值。
        #   2. 舊約束的 NULL <> NULL 讓 rods 來源（is_imported 恆為 NULL）
        #      的 ON CONFLICT 永遠不觸發 → 每週多存一份完整快照，
        #      2026-08-21 清出 174,002 列 vs 14,730 唯一鍵，畫面數值被灌水 13 倍。
        #      約束已於 migration 367 改成 NULLS NOT DISTINCT，重複才擋得住。
        'history': 'live.public_health_weekly',
        'columns': [
            'disease_code', 'iso_year', 'iso_week',
            'county_code', 'county_name', 'township_code', 'township_name',
            'age_group', 'gender', 'is_imported',
            'metric_value', 'source_dataset', 'collected_at',
        ],
        'upsert_key': 'disease_code,iso_year,iso_week,county_code,township_code,age_group,gender,is_imported',
        # 不設 upsert_strategy = 走 DO UPDATE（更新 county_name / township_name /
        # metric_value / source_dataset / collected_at，key 欄位不動）
    },
    # === 日本氣象廳 JMA P0 — gis-platform migration 435 ===
    'jma_amedas': {
        # live.jma_amedas_current（PK station_id，upsert）＋ live.jma_amedas_observations
        # （PK (station_id, observed_at)，只寫整點，DO NOTHING）— 寫入邏輯見 _write_multi_table
        'is_multi_table': True,
    },
    'jma_warnings': {
        # R8 警報・注意報「只記變動」（migration 438，2026-10-11 起）：start／status_change／end
        # UNIQUE (control_datetime, area_code, kind_code, change_type) DO NOTHING；永久保留
        # 舊 live.jma_warnings（每輪全量快照）停寫，保留讓 7 天資料自然清空
        'history': 'live.jma_warning_events',
        'columns': [
            'control_datetime', 'office_code', 'office_name', 'area_code', 'area_name',
            'area_level', 'kind_code', 'kind_name', 'status', 'report_datetime', 'collected_at',
            'change_type',
        ],
        'upsert_key': 'control_datetime,area_code,kind_code,change_type',
        'upsert_strategy': 'do_nothing',
    },
    'jma_quake': {
        # live.jma_quake_reports / live.jma_tsunami_reports / live.jma_volcano_warnings
        # 全部 DO NOTHING — 寫入邏輯見 _write_multi_table
        'is_multi_table': True,
    },
    'jma_seasonal': {
        # migration 439：live.jma_phenology_observations / jma_snowcap / jma_snowcap_status / jma_rainy_season
        # 全部 DO NOTHING（只記變動）— 寫入邏輯見 _write_multi_table
        'is_multi_table': True,
    },
    'jma_raster': {
        # live.weather_raster_frames（PK source,product,valid_time；status 只升不降（例外：定案 partial 可蓋暫定 ok）upsert）
        # live.weather_raster_daily（PK source,product,obs_date；upsert）— migration 437
        'is_multi_table': True,
    },
    'jma_ocean_env': {
        # 與 jma_raster 同表、同寫法：live.weather_raster_frames／weather_raster_daily（source='jma'，
        # product=sst_him/sst_mgd/sea_ice/uv_anal/kosa_fcst）— 沿用 migration 437/438，不需新 migration
        'is_multi_table': True,
    },
    'jma_forecast': {
        # live.jma_forecasts（PK report_datetime,area_code,target_date,series）
        # live.jma_forecast_probabilities（PK report_datetime,area_code,series,prob_type）
        # 全部 DO NOTHING；每次發表都保留 — 寫入邏輯見 _write_multi_table（migration 440）
        'is_multi_table': True,
    },
    'env_jp_wbgt': {
        # live.env_jp_wbgt_observations（PK station_id,observed_at；值有變才 DO UPDATE）
        # live.env_jp_wbgt_forecasts（PK station_id,issued_at；DO NOTHING）— migration 440
        'is_multi_table': True,
    },
    'jma_lightning': {
        # JMA LIDEN 落雷 → 與台電／氣象署同表 live.lightning_events，source='jma'
        # source_type＝上游 properties.type 原值（4=対地雷、0=雲放電；migration 440 新增欄）
        # strike_type 沿用表語意 0=雲對地／1=雲中（4→0、0→1、未知→NULL）
        'history': 'live.lightning_events',
        'columns': [
            'event_id', 'strike_time', 'lon', 'lat',
            'intensity_ka', 'strike_type', 'dedup_hash', 'source',
            'geom', 'observed_at', 'collected_at', 'source_type',
        ],
        'upsert_key': 'source,event_id',
        'upsert_strategy': 'do_nothing',
    },
}
