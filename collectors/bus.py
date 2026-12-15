"""
公車即時位置收集器

從 TDX API 取得公車即時定頻資料 (RealTimeByFrequency / A1)。
以 GPS 回報為準（不依賴 DutyStatus/BusStatus，各縣市業者填寫習慣不一致）。

預設涵蓋全台 22 縣市（6 直轄市 + 3 省轄市 + 10 縣 + 3 離島）。
城市 API 呼叫採 ThreadPoolExecutor 內部平行化，避免串行累積耗時。

夜間暫停策略（NIGHT_PAUSE_HOURS = 00:00-04:59 台北時間）：
  依凌晨 01-04 GPS 位移分析（>2km 視為真運行），17 縣市停駛比例 70-100%，
  絕大多數回傳值為車輛停在車庫、GPS 仍回報假 speed。
  僅保留 5 都 24hr 抓取（真運行 ≥ 7 台或有深夜公車路線）：
    Taipei / NewTaipei / Taichung / Tainan / Kaohsiung
  預計省 ~2,550 call/day（~16%）。
"""

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

import config
from utils.auth import TDXAuth
from utils.redact import redact_secrets
from utils.tdx_session import TDXSession
from .base import BaseCollector

logger = logging.getLogger(__name__)

TAIPEI_TZ = ZoneInfo('Asia/Taipei')
# 夜間暫停時段（台北時間 00:00-04:59）— 保留組以外的縣市在此時段跳過
NIGHT_PAUSE_HOURS = frozenset(range(0, 5))
# 夜間保留組：有深夜公車路線、凌晨真運行台數 ≥ 7 台
NIGHT_KEEP_CITIES = frozenset({'Taipei', 'NewTaipei', 'Taichung', 'Tainan', 'Kaohsiung'})


class BusCollector(BaseCollector):
    """公車即時位置收集器"""

    name = "bus"
    interval_minutes = config.BUS_INTERVAL
    # 22 城市平行抓取，配合 BUS_FETCH_WORKERS=5 預估 ~10-15 秒可完成
    # 保留 2 分鐘 timeout 以應對 TDX 偶發慢回應
    COLLECT_TIMEOUT = 120

    def __init__(self):
        super().__init__()
        # TDXSession 會自動通過全域 TDX rate limiter（4 req/sec 預設）
        # 所以即使 BUS_FETCH_WORKERS=5 平行呼叫 _fetch_city，實際送出仍被節流
        self._session = TDXSession()
        self.auth = TDXAuth(session=self._session)

    def _fetch_city(self, city: str) -> dict:
        """取得單一城市公車即時位置。

        回傳 {'city': str, 'raw': list, 'active': list, 'error': Optional[str]}
        保證不拋 exception，錯誤以 error 欄位回傳。
        """
        url = f"{config.TDX_API_BASE}/v2/Bus/RealTimeByFrequency/City/{city}"
        try:
            headers = self.auth.get_auth_header()
            response = self._session.get(
                url,
                headers=headers,
                params={'$format': 'JSON'},
                timeout=config.REQUEST_TIMEOUT,
            )
            response.raise_for_status()
            raw = response.json()
            active = self._has_gps(raw)
            return {'city': city, 'raw': raw, 'active': active, 'error': None}
        except requests.exceptions.HTTPError as e:
            status = e.response.status_code if e.response is not None else 'N/A'
            return {'city': city, 'raw': [], 'active': [], 'error': f'HTTP {status}'}
        except requests.exceptions.Timeout:
            return {'city': city, 'raw': [], 'active': [], 'error': 'Timeout'}
        except Exception as e:
            return {'city': city, 'raw': [], 'active': [], 'error': redact_secrets(e)[:200]}

    @staticmethod
    def _has_gps(buses: list) -> list:
        """保留有經緯度的車輛。

        不再依賴 DutyStatus / BusStatus — 北中南業者填寫習慣不一致
        （桃中高把 0 當執勤中，很多 BusStatus 為 null），實際以 GPS 回報為準。
        """
        result = []
        for b in buses:
            pos = b.get('BusPosition') or {}
            if isinstance(pos, dict) and pos.get('PositionLat') and pos.get('PositionLon'):
                result.append(b)
        return result

    def collect(self) -> dict:
        """收集全台縣市公車即時位置（內部平行抓取）"""
        fetch_time = datetime.now()
        fetch_iso = fetch_time.isoformat()
        all_buses = []
        city_stats = {}

        cities = list(config.BUS_CITIES)

        # 夜間暫停：17 縣市凌晨停駛比例 >70%，只保留 5 都
        hour = datetime.now(TAIPEI_TZ).hour
        if hour in NIGHT_PAUSE_HOURS:
            paused = [c for c in cities if c not in NIGHT_KEEP_CITIES]
            cities = [c for c in cities if c in NIGHT_KEEP_CITIES]
            for c in paused:
                city_stats[c] = {'skipped': 'night_pause'}
            if paused:
                print(f"   夜間暫停（{hour:02d}時）：跳過 {len(paused)} 縣市，只抓 {len(cities)} 個保留縣市")

        if not cities:
            print(f"   ✓ 合計: 0 台公車（夜間全暫停，{hour:02d}時）")
            return {
                'fetch_time': fetch_iso,
                'total_active': 0,
                'by_city': city_stats,
                'data': [],
            }

        workers = max(1, min(config.BUS_FETCH_WORKERS, len(cities)))

        print(f"   平行抓取 {len(cities)} 城市 (workers={workers})")

        # 內部 ThreadPoolExecutor 抓取所有城市
        # 注意：這是 scheduler 內部的 pool，與外層 CollectorScheduler 是兩層
        # 因 HTTP I/O 為主，max_workers=5 的額外負擔很小
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix='bus-fetch') as pool:
            future_map = {pool.submit(self._fetch_city, city): city for city in cities}

            for future in as_completed(future_map):
                city = future_map[future]
                try:
                    # result 本身不應該拋 exception（_fetch_city 已包過），但留個保險
                    result = future.result(timeout=config.REQUEST_TIMEOUT + 10)
                except Exception as e:
                    logger.error(f"[bus] {city} future 異常: {e}")
                    city_stats[city] = {'error': f'future exception: {redact_secrets(e)}'}
                    continue

                if result['error']:
                    city_stats[city] = {'error': result['error']}
                    print(f"   {city}: ✗ {result['error']}")
                    continue

                active = result['active']
                raw_count = len(result['raw'])
                active_count = len(active)

                # 標記城市與抓取時間（保留原欄位名稱與下游 transform 相容）
                for bus in active:
                    bus['_city'] = city
                    bus['_fetch_time'] = fetch_iso

                city_stats[city] = {'raw': raw_count, 'active': active_count}
                all_buses.extend(active)
                print(f"   {city}: {active_count}/{raw_count} 台有 GPS")

        total = len(all_buses)
        succeeded = sum(1 for s in city_stats.values() if 'error' not in s and 'skipped' not in s)
        failed = sum(1 for s in city_stats.values() if 'error' in s)
        skipped = sum(1 for s in city_stats.values() if 'skipped' in s)
        msg = f"   ✓ 合計: {total} 台公車（{succeeded}/{len(cities)} 城市成功"
        if failed:
            msg += f"，{failed} 失敗"
        if skipped:
            msg += f"，{skipped} 夜間暫停"
        msg += "）"
        print(msg)

        result = {
            'fetch_time': fetch_iso,
            'total_active': total,
            'by_city': city_stats,
            'data': all_buses,
        }
        if not all_buses and failed:  # 因例外而空 → 本輪算失敗、不寫成功心跳
            result['_collector_error'] = f"0 台且 {failed} 城市抓取失敗"
        return result
