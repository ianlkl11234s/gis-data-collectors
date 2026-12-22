"""cross_layer_map.yaml ↔ config.py collector 清冊一致性測試（AR-05）。

守門目標：config._COLLECTOR_TOGGLES 新增 collector 卻忘了同步
config/cross_layer_map.yaml 時，這條測試要變紅 —— 否則漏掉的 collector
會被 daily_report silent 略過、壞了沒人知道。

修法：跑 `python3 scripts/sync_cross_layer_map.py` 自動回填缺的 entry。
"""

from pathlib import Path

import pytest
import yaml

from scripts.sync_cross_layer_map import (
    compute_drift,
    derive_deployment,
    derive_tables,
    load_config_collectors,
    load_yaml_keys,
)


def test_no_missing_collectors():
    """每個 config._COLLECTOR_TOGGLES 的 collector 都要在 cross_layer_map.yaml 有 entry。

    有缺 → daily_report 會 silent 略過 → 補 yaml（或跑 sync 腳本）。
    """
    missing, _orphan = compute_drift()
    assert not missing, (
        f"cross_layer_map.yaml 缺 {len(missing)} 個 collector：{missing}\n"
        "→ 跑 `python3 scripts/sync_cross_layer_map.py` 自動回填。"
    )


def test_no_orphan_entries():
    """yaml 不該有 config._COLLECTOR_TOGGLES 已移除的 collector（orphan）。

    orphan 代表 collector 從 config 拿掉但 yaml 忘了清，monitoring 會查一個不存在的 collector。
    """
    _missing, orphan = compute_drift()
    assert not orphan, (
        f"cross_layer_map.yaml 有 {len(orphan)} 個 orphan（config 已無此 collector）：{orphan}\n"
        "→ 人工確認後從 yaml 移除。"
    )


def test_config_collectors_map_to_registry_names():
    """每個 toggle 都能對到 registry 的 collector name（sync 靠這個推導 yaml key）。"""
    collectors = load_config_collectors()
    # load 過程若有 toggle 對不到 registry 會走 prefix 小寫兜底；這裡確保沒有那種情況
    yaml_keys = load_yaml_keys()
    # 所有 config collector name 都應在 yaml（已 sync 過），順帶驗證 name 對得起來
    assert set(collectors) <= yaml_keys


def test_derive_deployment_reproduces_convention():
    """deployment 推導規則要能重現既有 41 筆 entry 的慣例。"""
    # HiCloud VM 3 例外
    assert derive_deployment("ship_ais", True) == "hicloud_vm"
    assert derive_deployment("waste_positions", True) == "hicloud_vm"
    assert derive_deployment("cdc_public_health_weekly", True) == "hicloud_vm"
    # enabled → zeabur，未 enabled → disabled
    assert derive_deployment("youbike", True) == "pulse_host"
    assert derive_deployment("flight_fr24", False) == "disabled"


def test_derive_tables_from_table_map():
    """supabase_tables 從 TABLE_MAP 推導：一般表回 list、multi_table/無對應回 None。"""
    # 一般 history+current
    assert derive_tables("road_congestion") == [
        "live.road_sections_live",
        "live.road_sections_current",
    ]
    # is_multi_table → 無法推導
    assert derive_tables("power_taipower") is None
    # 不在 TABLE_MAP → None
    assert derive_tables("global_climate_bake") is None


# ─────────────────────────────────────────────────────────
# cross_layer_map.yaml ↔ realtime_tables.yaml 同步守門（2026-07-07 稽核補上）
# ─────────────────────────────────────────────────────────

# 刻意不列入 realtime_tables.yaml 的表（每張都有 current / 心跳表代為監控，
# 或本質恆空）。新增豁免前先確認：該表壞掉時，誰會發現？
_REALTIME_TABLES_EXEMPT = {
    "live.market_index_tick":              # tick 表大、MAX() 貴；由 market_index_current 代監控
        "market_index_current 代監控",
    "live.tourist_shuttle_positions":      # 由 tourist_shuttle_current 代監控
        "tourist_shuttle_current 代監控",
    "live.parking_lots_availability":      # 由 parking_lots_current 代監控
        "parking_lots_current 代監控",
    "live.parking_segments_availability":  # 由 parking_segments_current 代監控
        "parking_segments_current 代監控",
    "public.drought_alert_history":            # 與 current 同批寫入（hash 去重、事件驅動），單獨列只會 DEAD 噪音
        "drought_alert_current 代監控",
    # Successful publication freshness is checked separately through the public RPC;
    # MAX(started_at) would hide repeated failures. Covered by test_gfw_monitoring.py.
    "live.gfw_hourly_publish_runs":
        "public.get_gfw_hourly_publish_health() 代監控成功發布與來源日期",
    "live.road_sections_live":             # MAX() 會 timeout；只監控 road_sections_current
        "road_sections_current 代監控",
    "live.yt_live_history":                # 由 yt_live_current 代監控
        "yt_live_current 代監控",
    "live.nuclear_radiation_measurements": # 由 nuclear_radiation_stations（updated_at touch 心跳）代監控
        "nuclear_radiation_stations 代監控",
    "live.nusc_gamma_measurements":        # 由 nusc_gamma_stations（updated_at touch 心跳）代監控
        "nusc_gamma_stations 代監控",
    "live.water_effluent_readings":        # 由 water_effluent_current（updated_at touch 心跳）代監控
        "water_effluent_current 代監控",
    "live.cems_stack_readings":            # 由 cems_stack_current（updated_at touch 心跳）代監控；collected_at 無索引
        "cems_stack_current 代監控",
    "live.metoffice_obs_stations":         # 只在發現新站時寫，不是心跳；新鮮度看 metoffice_obs_measurements.observed_at
        "metoffice_obs_measurements（observed_at，主鍵開頭）代監控",
    "live.taoyuan_water_stations":         # 站點與警戒值有變才 UPDATE，不是心跳；新鮮度看 taoyuan_water_level.observed_at
        "taoyuan_water_level（observed_at，主鍵開頭）代監控",
    "live.openaq_locations":               # 測站 metadata 有變才 UPDATE，不是心跳；新鮮度看 openaq_measurements.observed_at
        "openaq_measurements（observed_at，主鍵開頭）代監控",
    "live.flight_trails":                  # partitioned parent 恆空，NEVER 是預期，已刻意移除
        "partitioned parent 恆空，刻意移除",
    # 共機航跡向量化：「共機 0 架次」是合法的 0 形狀，那天這兩張表沒有任何 row —— 拿它們
    # 當心跳會把「沒共機」誤判成「沒跑」。ledger spatial.pla_tracks_runs 每個處理過的日子
    # 必有一列，已列入 realtime_tables.yaml 代監控。
    "spatial.pla_tracks":
        "pla_tracks_runs（ledger）代監控；0 形狀是合法結果",
    "live.pla_activity_items":
        "pla_tracks_runs（ledger）代監控；0 項次是合法結果",
    # accepted run 才會寫 batch，failed run 依 migration 389 的 CHECK 不得佔用
    # batch_id —— 拿它當心跳會把「連續失敗」誤讀成「沒跑」。run_receipts 每輪
    # 必有一列（accepted/failed 都寫），已列入 realtime_tables.yaml 代監控。
    "intel.global_event_collector_batches":
        "global_event_collector_run_receipts 代監控；failed run 依設計不寫 batch",
}

_CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"


def _load_yaml(name: str):
    with open(_CONFIG_DIR / name, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def test_supabase_tables_covered_by_realtime_tables():
    """enabled collector 的每張 supabase 表都要在 realtime_tables.yaml（或豁免名單）。

    漏列 → daily_report 的 RPC 新鮮度檢查（_section_supabase_realtime）撈不到
    該表 → 壞了沒人知道。新增 collector 忘了步驟 8（補 realtime_tables.yaml）
    時，這條測試要變紅。

    只檢查 enabled collector：disabled 的表本來就刻意從 realtime_tables 移除，
    避免天天顯示 DEAD 干擾（見 realtime_tables.yaml 內 drought_alert 註解）。
    重新啟用 collector 時本測試會轉紅，逼你把表加回清冊 —— 這正是守門目的。
    """
    cmap = _load_yaml("cross_layer_map.yaml")
    rt = _load_yaml("realtime_tables.yaml").get("tables", [])
    rt_set = {f"{t['schema']}.{t['table']}" for t in rt}

    missing = []
    for name, cfg in cmap.items():
        if not cfg.get("enabled"):
            continue
        for table in cfg.get("supabase_tables") or []:
            if table not in rt_set and table not in _REALTIME_TABLES_EXEMPT:
                missing.append(f"{name}: {table}")

    assert not missing, (
        f"以下 {len(missing)} 張表在 cross_layer_map.yaml 有列但 realtime_tables.yaml 沒有：\n  "
        + "\n  ".join(missing)
        + "\n→ 補進 config/realtime_tables.yaml（daily_report 新鮮度檢查靠它），"
        "或確認有 current/心跳表代監控後加入本檔 _REALTIME_TABLES_EXEMPT 並附理由。"
    )


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v"]))


def test_table_map_tables_are_listed_in_cross_layer_map():
    """TABLE_MAP 推導出的表必須都在 cross_layer_map.yaml 該 collector 的 supabase_tables（手冊清單只讀 yaml）。"""
    from storage.supabase_tables import TABLE_MAP

    clm = yaml.safe_load((Path(__file__).resolve().parent.parent / "config" / "cross_layer_map.yaml").read_text())
    clm = clm.get("collectors", clm)
    drift = {}
    for name in TABLE_MAP:
        derived = derive_tables(name)
        if not derived or name not in clm:
            continue
        missing = sorted(set(derived) - set(clm[name].get("supabase_tables") or []))
        if missing:
            drift[name] = missing
    assert not drift, f"TABLE_MAP 有表未登記在 cross_layer_map.yaml supabase_tables：{drift}"
