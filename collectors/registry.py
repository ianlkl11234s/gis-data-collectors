"""Collector Registry — 集中註冊所有 collector 的 metadata

新增 collector 只需在 COLLECTOR_REGISTRY 加一筆：
    CollectorEntry(MyCollector, "我的 收集器", "MY_COLLECTOR")

Registry 會自動被 main.py / collectors/__init__.py / supabase_writer.py 使用，
不需要手動同步多處。
"""

from dataclasses import dataclass
from typing import Tuple, Type

from .base import BaseCollector
from .air_quality import AirQualityCollector
from .air_quality_imagery import AirQualityImageryCollector
from .air_quality_microsensors import AirQualityMicroSensorCollector
from .taichung_microsensors import TaichungMicroSensorCollector
from .colife_pm25 import ColifePm25Collector
from .bus import BusCollector
from .bus_intercity import BusIntercityCollector
from .cwa_satellite import CWASatelliteCollector
from .cwa_marine_observation import CwaMarineObservationCollector
from .cwa_marine_alerts import CwaMarineAlertsCollector
from .monitor_signals import MonitorSignalsCollector
from .cdc_dengue_cluster import CdcDengueClusterCollector
from .twc_supply_system_monthly import TwcSupplySystemMonthlyCollector
from .motcmpb_nav_notices import MotcmpbNavNoticesCollector
from .isohe_port_marine import IsohePortMarineCollector
from .earthquake import EarthquakeCollector
from .earthquake_catalog import EarthquakeCatalogCollector
from .earthquake_town_intensity import EarthquakeTownIntensityCollector
from .earthquake_shakemap_grid import EarthquakeShakemapGridCollector
from .earthquake_moment_tensor import EarthquakeMomentTensorCollector
from .er_hospital_realtime import ERHospitalRealtimeCollector
from .twse_market_index import TwseMarketIndexCollector
from .food_prices import FoodPricesCollector
from .pla_activity_daily import PlaActivityDailyCollector
from .pla_tracks_vectorize import PlaTracksVectorizeCollector
from .cdc_public_health_weekly import CdcPublicHealthWeeklyCollector
from .yt_live_video_resolver import YtLiveVideoResolverCollector
from .flight_fr24 import FlightFR24Collector
from .flight_fr24_zone import FlightFR24ZoneCollector
from .flight_opensky import FlightOpenSkyCollector
from .foursquare_poi import FoursquarePOICollector
from .freeway_vd import FreewayVDCollector
from .groundwater_level import GroundwaterLevelCollector
from .iot_wra import IotWraCollector
from .launch import LaunchCollector
from .ncdr_alerts import NCDRAlertsCollector
from .internet_health import CloudflareRadarCollector, IodaInternetHealthCollector
from .ripe_atlas_internet_health import RipeAtlasInternetHealthCollector
from .ripe_ris_live import RipeRisLiveCollector
from .news_events import NewsEventsCollector
from .global_events import GlobalEventsCollector
from .parking import ParkingCollector
from .parking_offstreet import ParkingOffStreetCollector
from .parking_ref import ParkingRefCollector
from .power_taipower import PowerTaipowerCollector
from .lightning_events import LightningEventsCollector
from .lightning_cwa import LightningCwaCollector
from .nuclear_radiation import NuclearRadiationCollector
from .rail_timetable import RailTimetableCollector
from .rain_gauge_realtime import RainGaugeRealtimeCollector
from .river_water_level import RiverWaterLevelCollector
from .road_congestion import RoadCongestionCollector
from .road_event_live import RoadEventLiveCollector
from .road_event_planned import RoadEventPlannedCollector
from .satellite import SatelliteCollector
from .satellite_passes_daily import SatellitePassesDailyCollector
from .ship_ais import ShipAISCollector
from .aisstream import AISStreamCollector
from .pelyr_vessels import PelyrVesselsCollector
from .gfw_vessel_presence import GFWVesselPresenceCollector
from .ship_tdx import ShipTDXCollector
from .temperature import TemperatureGridCollector
from .tourist_shuttle import TouristShuttleCollector
from .tpml_seat import TpmlSeatCollector
from .nusc_gamma_radiation import NuscGammaRadiationCollector
from .water_effluent_monitoring import WaterEffluentMonitoringCollector
from .cems_stack_monitoring import CemsStackMonitoringCollector
from .cwa_uv_daily import CwaUvDailyCollector
from .openaq import OpenAQCollector
from .metoffice_warnings import MetofficeWarningsCollector
from .metoffice_obs import MetofficeObsCollector
from .tra_static import TRAStaticCollector
from .tra_train import TRATrainCollector
from .vd import VDCollector
from .waste_positions import WastePositionsCollector
from .waste_match import WasteMatchCollector
from .precipitation_raster import PrecipitationRasterCollector
from .uswg_realtime import UswgCollector
from .wic_sewer import WicSewerCollector
from .wic_evacuate import WicEvacuateCollector
from .wic_pumb import WicPumbCollector
from .water_reservoir import WaterReservoirCollector
from .water_reservoir_daily_ops import WaterReservoirDailyOpsCollector
from .weather import WeatherCollector
from .wra_drought_alert import WraDroughtAlertCollector
from .water_outage import WaterOutageCollector
from .taoyuan_water_level import TaoyuanWaterLevelCollector
from .youbike import YouBikeCollector
from .correctional_daily_snapshot import CorrectionalDailySnapshotCollector
from .animal_adoption import AnimalAdoptionCollector
from .animal_shelter_outcomes import AnimalShelterOutcomesCollector, AnimalShelterPressureCollector
from .animal_welfare_points import AnimalVeterinaryClinicsCollector, AnimalLicensedPetBusinessesCollector, AnimalProtectionOfficesCollector
from .immigration_apis_airport import ImmigrationApisAirportCollector
from .npa_traffic_accident_a1 import NpaTrafficAccidentA1Collector
from .global_climate.usgs_earthquake import UsgsEarthquakeCollector
from .global_climate.jma_typhoon import JmaTyphoonCollector
from .global_climate.jtwc import JtwcCollector
from .global_climate.cwa_typhoon import CwaTyphoonCollector
from .global_climate.ncdr_typhoon_routes import NcdrTyphoonRoutesCollector
from .global_climate.cmems import CmemsCollector
from .global_climate.cams import CamsCollector
from .global_climate.noaa_gfs import NoaaGfsCollector
from .global_climate.cwa_model_grids import CwaModelGridsCollector
from .global_climate.climate_bake import ClimateBakeCollector
from .global_climate.jma_amedas import JmaAmedasCollector
from .global_climate.jma_warnings import JmaWarningsCollector
from .global_climate.jma_quake import JmaQuakeCollector
from .global_climate.jma_seasonal import JmaSeasonalCollector
from .global_climate.jma_raster import JmaRasterCollector
from .global_climate.jma_lightning import JmaLightningCollector
from .global_climate.jma_forecast import JmaForecastCollector
from .global_climate.env_jp_wbgt import EnvJpWbgtCollector
from .global_climate.jma_ocean_env import JmaOceanEnvCollector


@dataclass(frozen=True)
class CollectorEntry:
    """單一 collector 的註冊 metadata"""

    cls: Type[BaseCollector]
    display_name: str
    config_prefix: str
    required_env: Tuple[str, ...] = ()
    persistent: bool = False


# 順序 = main.py 啟動訊息的顯示順序（沿用重構前的既有順序）
COLLECTOR_REGISTRY: Tuple[CollectorEntry, ...] = (
    CollectorEntry(YouBikeCollector, "YouBike 收集器", "YOUBIKE"),
    CollectorEntry(WeatherCollector, "Weather 收集器", "WEATHER", ("CWA_API_KEY",)),
    CollectorEntry(VDCollector, "VD 收集器", "VD"),
    CollectorEntry(FreewayVDCollector, "Freeway VD 收集器", "FREEWAY_VD"),
    CollectorEntry(RoadCongestionCollector, "省道+市區路況 收集器", "ROAD_CONGESTION"),
    CollectorEntry(TemperatureGridCollector, "Temperature Grid 收集器", "TEMPERATURE", ("CWA_API_KEY",)),
    CollectorEntry(ParkingCollector, "Parking 路邊 收集器", "PARKING"),
    CollectorEntry(ParkingOffStreetCollector, "Parking 路外場館 收集器", "PARKING_OFFSTREET"),
    CollectorEntry(ParkingRefCollector, "Parking 靜態座標 ref 收集器", "PARKING_REF"),
    CollectorEntry(BusCollector, "Bus 收集器", "BUS"),
    CollectorEntry(BusIntercityCollector, "Bus InterCity 收集器", "BUS_INTERCITY"),
    CollectorEntry(TouristShuttleCollector, "台灣好行 收集器", "TOURIST_SHUTTLE"),
    CollectorEntry(TRATrainCollector, "TRA Train 收集器", "TRA_TRAIN"),
    CollectorEntry(TRAStaticCollector, "TRA Static 收集器", "TRA_STATIC"),
    CollectorEntry(RailTimetableCollector, "Rail Timetable 收集器", "RAIL_TIMETABLE"),
    CollectorEntry(ShipTDXCollector, "Ship TDX 收集器", "SHIP_TDX"),
    CollectorEntry(ShipAISCollector, "Ship AIS 收集器", "SHIP_AIS"),
    CollectorEntry(AISStreamCollector, "AISStream 長駐收集器", "AISSTREAM", ("AISSTREAM_API_KEY",), True),
    CollectorEntry(PelyrVesselsCollector, "日本周邊即時船位（Pelyr）收集器", "PELYR_VESSELS", ("PELYR_API_KEY",)),
    CollectorEntry(GFWVesselPresenceCollector, "GFW 船舶 presence 每日收集器", "GFW_VESSEL_PRESENCE", ("GFW_ACCESS_TOKEN",)),
    CollectorEntry(FlightFR24Collector, "Flight FR24 收集器", "FLIGHT_FR24"),
    CollectorEntry(FlightFR24ZoneCollector, "FR24 Zone 收集器", "FLIGHT_FR24_ZONE"),
    CollectorEntry(EarthquakeCollector, "Earthquake 收集器", "EARTHQUAKE", ("CWA_API_KEY",)),
    CollectorEntry(EarthquakeCatalogCollector, "地震目錄（含無感）收集器", "EARTHQUAKE_CATALOG", ("CWA_API_KEY",)),
    CollectorEntry(EarthquakeTownIntensityCollector, "鄉鎮震度收集器", "EARTHQUAKE_TOWN_INTENSITY"),
    CollectorEntry(EarthquakeShakemapGridCollector, "地震網格 shakemap 收集器", "EARTHQUAKE_SHAKEMAP_GRID"),
    CollectorEntry(EarthquakeMomentTensorCollector, "震源機制解（AutoBATS）收集器", "EARTHQUAKE_MOMENT_TENSOR", ("CWA_API_KEY",)),
    CollectorEntry(FlightOpenSkyCollector, "OpenSky 收集器", "FLIGHT_OPENSKY"),
    CollectorEntry(SatelliteCollector, "Satellite 收集器", "SATELLITE"),
    CollectorEntry(SatellitePassesDailyCollector, "中國衛星過境每日彙總（含 ISR 領海）", "SATELLITE_PASSES_DAILY"),
    CollectorEntry(LaunchCollector, "Launch 收集器", "LAUNCH"),
    CollectorEntry(CWASatelliteCollector, "CWA Satellite 影像收集器", "CWA_SATELLITE", ("CWA_API_KEY",)),
    CollectorEntry(CwaMarineObservationCollector, "CWA 海洋浮標/潮位觀測收集器", "CWA_MARINE_OBSERVATION", ("CWA_API_KEY",)),
    CollectorEntry(CwaMarineAlertsCollector, "CWA 大潮／長浪警戒收集器", "CWA_MARINE_ALERTS"),
    CollectorEntry(MonitorSignalsCollector, "監看模式公開訊號收集器", "MONITOR_SIGNALS"),
    CollectorEntry(CdcDengueClusterCollector, "疾管署登革熱聚集區收集器（VM）", "CDC_DENGUE_CLUSTER"),
    CollectorEntry(TwcSupplySystemMonthlyCollector, "台水主要供水系統月資料收集器", "TWC_SUPPLY_SYSTEM_MONTHLY"),
    CollectorEntry(MotcmpbNavNoticesCollector, "航港局航船布告收集器（VM）", "MOTCMPB_NAV_NOTICES"),
    CollectorEntry(IsohePortMarineCollector, "ISOHE 商港海氣象收集器（HiCloud）", "ISOHE_PORT_MARINE"),
    CollectorEntry(NCDRAlertsCollector, "NCDR Alerts 收集器", "NCDR_ALERTS"),
    # Token absence is written as a source_run config_missing ledger instead of
    # being silently skipped by required_env.
    CollectorEntry(CloudflareRadarCollector, "Cloudflare Radar 網路健康收集器", "CLOUDFLARE_RADAR"),
    CollectorEntry(IodaInternetHealthCollector, "IODA 網路健康收集器", "IODA_INTERNET_HEALTH"),
    CollectorEntry(RipeAtlasInternetHealthCollector, "RIPE Atlas 網路健康收集器", "RIPE_ATLAS_INTERNET_HEALTH"),
    CollectorEntry(RipeRisLiveCollector, "RIPE RIS Live 長駐網路健康收集器", "RIPE_RIS_LIVE", (), True),
    CollectorEntry(FoursquarePOICollector, "Foursquare POI 收集器", "FOURSQUARE_POI", ("HF_TOKEN",)),
    CollectorEntry(AirQualityImageryCollector, "Air Quality Imagery 收集器", "AIR_QUALITY_IMAGERY"),
    CollectorEntry(AirQualityCollector, "Air Quality 觀測收集器", "AIR_QUALITY", ("MOENV_API_KEY",)),
    CollectorEntry(AirQualityMicroSensorCollector, "Air Quality MicroSensors 收集器", "AIR_QUALITY_MICROSENSORS"),
    CollectorEntry(ColifePm25Collector, "民生公共物聯網 PM2.5 微型感測收集器", "COLIFE_PM25"),
    CollectorEntry(TaichungMicroSensorCollector, "臺中市微型感測器收集器", "TAICHUNG_MICROSENSORS"),
    CollectorEntry(WaterReservoirCollector, "水庫水情收集器", "WATER_RESERVOIR"),
    CollectorEntry(RiverWaterLevelCollector, "河川水位收集器", "RIVER_WATER_LEVEL"),
    CollectorEntry(RainGaugeRealtimeCollector, "即時雨量站收集器", "RAIN_GAUGE_REALTIME", ("CWA_API_KEY",)),
    CollectorEntry(GroundwaterLevelCollector, "地下水水位收集器", "GROUNDWATER_LEVEL"),
    CollectorEntry(WaterReservoirDailyOpsCollector, "水庫每日營運資料收集器", "WATER_RESERVOIR_DAILY_OPS"),
    CollectorEntry(WraDroughtAlertCollector, "水情燈號 daily 收集器", "WRA_DROUGHT_ALERT"),
    CollectorEntry(WaterOutageCollector, "台水停水公告每小時收集器", "WATER_OUTAGE"),
    CollectorEntry(TaoyuanWaterLevelCollector, "桃園市自建水位站收集器", "TAOYUAN_WATER_LEVEL"),
    CollectorEntry(IotWraCollector, "水利署 IoT 水文感測收集器", "IOT_WRA"),
    CollectorEntry(UswgCollector, "都市淹水感知器收集器（USWG）", "USWG", ("IOW_CLIENT_ID", "IOW_CLIENT_SECRET")),
    CollectorEntry(PrecipitationRasterCollector, "累積雨量柵格圖收集器", "PRECIPITATION_RASTER", ("IOW_CLIENT_ID", "IOW_CLIENT_SECRET")),
    CollectorEntry(WastePositionsCollector, "垃圾車 GPS 收集器", "WASTE_POSITIONS"),
    CollectorEntry(WasteMatchCollector, "垃圾車 OSRM map-matching 收集器", "WASTE_MATCH"),
    CollectorEntry(RoadEventLiveCollector, "Road Event Live 收集器", "ROAD_EVENT_LIVE"),
    CollectorEntry(RoadEventPlannedCollector, "Road Event Planned 收集器", "ROAD_EVENT_PLANNED"),
    CollectorEntry(ERHospitalRealtimeCollector, "急診即時量能收集器", "ER_HOSPITAL_REALTIME"),
    CollectorEntry(PowerTaipowerCollector, "台電即時電力供需收集器", "POWER_TAIPOWER"),
    CollectorEntry(LightningEventsCollector, "台電落雷即時收集器", "LIGHTNING_EVENTS"),
    CollectorEntry(LightningCwaCollector, "氣象署落雷即時收集器", "LIGHTNING_CWA",
                   ("CWA_API_KEY",)),
    CollectorEntry(NuclearRadiationCollector, "核設施環境輻射劑量收集器", "NUCLEAR_RADIATION"),
    CollectorEntry(WicSewerCollector, "北市雨水下水道水位收集器", "WIC_SEWER"),
    CollectorEntry(WicEvacuateCollector, "北市疏散門狀態收集器", "WIC_EVACUATE"),
    CollectorEntry(WicPumbCollector, "北市抽水站運轉收集器", "WIC_PUMB"),
    # LLM key depends on NEWS_EVENTS_LLM_PROVIDER; the collector validates the
    # selected provider at runtime so OpenRouter is not blocked by Gemini preflight.
    CollectorEntry(NewsEventsCollector, "News Events 新聞事件收集器", "NEWS_EVENTS"),
    CollectorEntry(GlobalEventsCollector, "GDELT Global Events metadata/Qwen 收集器", "GLOBAL_EVENTS", ("OPENROUTER_API_KEY",)),
    CollectorEntry(TwseMarketIndexCollector, "TWSE 加權指數即時收集器", "TWSE_MARKET_INDEX"),
    CollectorEntry(FoodPricesCollector, "食品價格（菜/魚/肉/蛋批發價）收集器", "FOOD_PRICES"),
    CollectorEntry(PlaActivityDailyCollector, "中共解放軍臺海周邊動態每日收集器", "PLA_ACTIVITY_DAILY"),
    CollectorEntry(PlaTracksVectorizeCollector, "共機航跡示意圖向量化收集器", "PLA_TRACKS_VECTORIZE"),
    CollectorEntry(CdcPublicHealthWeeklyCollector, "CDC 公衛週報收集器", "CDC_PUBLIC_HEALTH_WEEKLY"),
    CollectorEntry(YtLiveVideoResolverCollector, "YouTube 新聞直播 videoId 解析器", "YT_LIVE_VIDEO_RESOLVER",
                   ("YOUTUBE_API_KEY",)),
    CollectorEntry(CorrectionalDailySnapshotCollector, "矯正機關每日收容動態收集器", "CORRECTIONAL_DAILY_SNAPSHOT"),
    CollectorEntry(AnimalAdoptionCollector, "農業部待認領養動物完整快照收集器", "ANIMAL_ADOPTION"),
    CollectorEntry(AnimalShelterOutcomesCollector, "農業部收容成果月報收集器", "ANIMAL_SHELTER_OUTCOMES"),
    CollectorEntry(AnimalShelterPressureCollector, "農業部收容壓力月報收集器", "ANIMAL_SHELTER_PRESSURE"),
    CollectorEntry(AnimalVeterinaryClinicsCollector, "農業部獸醫開業執照收集器", "ANIMAL_VETERINARY_CLINICS"),
    CollectorEntry(AnimalLicensedPetBusinessesCollector, "農業部合法特定寵物業收集器", "ANIMAL_LICENSED_PET_BUSINESSES"),
    CollectorEntry(AnimalProtectionOfficesCollector, "農業部動物保護機關收集器", "ANIMAL_PROTECTION_OFFICES"),
    CollectorEntry(ImmigrationApisAirportCollector, "移民署機場入出境 APIS 收集器", "IMMIGRATION_APIS_AIRPORT"),
    CollectorEntry(NpaTrafficAccidentA1Collector, "警政署即時 A1 交通事故收集器", "NPA_TRAFFIC_ACCIDENT_A1"),
    CollectorEntry(TpmlSeatCollector, "北市圖座位即時收集器", "TPML_SEAT"),
    # === 環境即時測站 wave2（2026-10-02，gis-platform migrations 419–422）===
    CollectorEntry(NuscGammaRadiationCollector, "核安會全國環境輻射即時收集器", "NUSC_GAMMA_RADIATION"),
    CollectorEntry(WaterEffluentMonitoringCollector, "放流水連線自動監測收集器", "WATER_EFFLUENT_MONITORING",
                   ("MOENV_API_KEY",)),
    CollectorEntry(CemsStackMonitoringCollector, "CEMS 煙道/燃燒塔 1 小時值收集器", "CEMS_STACK_MONITORING",
                   ("MOENV_API_KEY",)),
    CollectorEntry(CwaUvDailyCollector, "CWA 每日紫外線指數收集器", "CWA_UV_DAILY", ("CWA_API_KEY",)),
    # === OpenAQ 多國空品測站（2026-11-20，gis-platform migration 561；PH C098 起）===
    CollectorEntry(OpenAQCollector, "OpenAQ 多國空品測站收集器", "OPENAQ", ("OPENAQ_API_KEY",)),
    # === 英國 Met Office（2026-11-20，gis-platform migration 562）===
    CollectorEntry(MetofficeWarningsCollector, "Met Office NSWWS 天氣警報收集器", "METOFFICE_WARNINGS",
                   ("METOFFICE_WARNINGS_API_KEY",)),
    CollectorEntry(MetofficeObsCollector, "Met Office 陸地測站逐時觀測收集器", "METOFFICE_OBS",
                   ("METOFFICE_OBS_API_KEY",)),
    # === 全球氣候（plan-misty-fog 2026-06-28）===
    CollectorEntry(UsgsEarthquakeCollector, "USGS 全球地震 hourly 收集器", "GLOBAL_CLIMATE_USGS_EARTHQUAKE"),
    CollectorEntry(JmaTyphoonCollector, "JMA RSMC Tokyo 颱風收集器", "GLOBAL_CLIMATE_JMA_TYPHOON"),
    CollectorEntry(JtwcCollector, "JTWC 颱風 ATCF 收集器", "GLOBAL_CLIMATE_JTWC"),
    CollectorEntry(CwaTyphoonCollector, "氣象署颱風路徑＋風圈收集器", "GLOBAL_CLIMATE_CWA_TYPHOON", ("CWA_API_KEY",)),
    CollectorEntry(NcdrTyphoonRoutesCollector, "NCDR 各國颱風預報路徑收集器", "GLOBAL_CLIMATE_NCDR_TYPHOON_ROUTES"),
    CollectorEntry(CmemsCollector, "CMEMS 海洋模式收集器", "GLOBAL_CLIMATE_CMEMS",
                   ("COPERNICUSMARINE_SERVICE_USERNAME", "COPERNICUSMARINE_SERVICE_PASSWORD")),
    CollectorEntry(CamsCollector, "CAMS 大氣化學收集器", "GLOBAL_CLIMATE_CAMS", ("CAMS_API_KEY",)),
    CollectorEntry(NoaaGfsCollector, "NOAA GFS 風場收集器", "GLOBAL_CLIMATE_NOAA_GFS"),
    CollectorEntry(CwaModelGridsCollector, "氣象署模式格點存檔收集器（WRF 風溫＋OCM 海流）", "CWA_MODEL_GRIDS"),
    CollectorEntry(ClimateBakeCollector, "全球氣候烤圖收集器", "GLOBAL_CLIMATE_BAKE"),
    # === 日本氣象廳 JMA P0（2026-10-09，gis-platform migration 435）===
    CollectorEntry(JmaAmedasCollector, "JMA AMeDAS 10 分觀測收集器", "JAPAN_JMA_AMEDAS"),
    CollectorEntry(JmaWarningsCollector, "JMA 警報・注意報收集器", "JAPAN_JMA_WARNINGS"),
    CollectorEntry(JmaQuakeCollector, "JMA 地震・津波・火山情報收集器", "JAPAN_JMA_QUAKE"),
    # migration 437；S3 為 T1–T3 必要（沒 S3 只會累積 spool、無法日結）
    CollectorEntry(JmaRasterCollector, "JMA 網格圖磚收集器（雷達/解析雨量/キキクル/積雪/ひまわり）", "JAPAN_JMA_RASTER",
                   ("S3_BUCKET",)),
    # migration 439；生物季節／初冠雪／梅雨速報，只記變動
    CollectorEntry(JmaSeasonalCollector, "JMA 季節觀測收集器（生物季節／初冠雪／梅雨）", "JAPAN_JMA_SEASONAL"),
    # === JMA 落雷（2026-10-12，gis-platform migration 440）===
    CollectorEntry(JmaLightningCollector, "JMA 雷ナウキャスト LIDEN 落雷收集器", "JAPAN_JMA_LIGHTNING"),
    CollectorEntry(JmaForecastCollector, "JMA 府縣天氣預報＋早期注意收集器", "JAPAN_JMA_FORECAST"),
    CollectorEntry(EnvJpWbgtCollector, "環境省 熱中症 WBGT 實況／預報收集器", "JAPAN_ENV_WBGT"),
    # === JMA 海洋・環境網格 C8（2026-10-12；沿用 migration 437/438 的 live.weather_raster_*）===
    CollectorEntry(JmaOceanEnvCollector, "JMA 海洋・環境網格收集器（海溫/海冰/UV/黃砂）", "JAPAN_JMA_OCEAN_ENV",
                   ("S3_BUCKET",)),
)


def get_entry_by_name(collector_name: str) -> "CollectorEntry | None":
    """依 collector 的 `name` 類屬性查找（例如 'youbike' → YouBike entry）"""
    for entry in COLLECTOR_REGISTRY:
        if entry.cls.name == collector_name:
            return entry
    return None
