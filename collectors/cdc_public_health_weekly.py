"""
CDC 公衛週報收集器（類流感 / 登革熱 / 腸病毒）

⚠️⚠️⚠️  Taiwan IP required — runs on external VM  ⚠️⚠️⚠️
   Zeabur 出口 IP 連 od.cdc.gov.tw timeout（2026-06-16 實證）。
   主 repo 此 collector 在 Zeabur 必設 CDC_PUBLIC_HEALTH_WEEKLY_ENABLED=false，
   實際 schedule 由 external/cdc_public_health_weekly_vm/ 在 HiCloud VM 跑。
   本檔仍保留完整實作 = schema / parser SSOT，VM 版照抄。
   詳見 docs/EXTERNAL_COLLECTORS.md。

資料來源：data.cdc.gov.tw 開放資料平台
  下載走 od.cdc.gov.tw/eic/{dataset_id}.csv（CSV 直下載，免認證）

  3 個 dataset：
    rods-influenza                類流感急診就診（年/週/年齡/縣市/就診數）
    aagstable-weekly-dengue       登革熱週確診（年/週/縣市/鄉鎮/性別/境外/年齡/病例數）
    rods-enteroviral-infection    腸病毒急診（年/週/年齡/縣市/就診數）

每週四發布上週資料。

⚠ CDC 端點同 NHI 憑證缺 SKI → verify=False 必開。

寫入：
  - live.public_health_weekly（UPSERT by 複合 key）
"""

from __future__ import annotations

from utils.redact import redact_secrets
import csv
import io
from datetime import date, datetime, timedelta
from typing import Optional

import requests
import urllib3

import config
from collectors.base import BaseCollector, TAIPEI_TZ

# CDC 同 NHI 憑證缺 SKI
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

CDC_CSV_BASE = "https://od.cdc.gov.tw/eic"


def iso_week_monday(iso_year: int, iso_week: int) -> date:
    """ISO 年週的週一（純日期算術，不因週 53 不存在而失敗）；與 gis-platform 544 的 SQL 公式一致。"""
    jan4 = date(iso_year, 1, 4)
    return jan4 - timedelta(days=jan4.isoweekday() - 1) + timedelta(weeks=iso_week - 1)

# (disease_code, dataset_filename, column_mapping)
# 檔名取自 data.cdc.gov.tw CKAN package_show 真實 resources[].url
DATASETS = [
    {
        "disease_code":  "influenza",
        "filename":      "RODS_Influenza_like_illness.csv",
        "dataset_id":    "rods-influenza",
        "kind":          "rods",     # 年/週/年齡/縣市/就診數/縣市碼
    },
    {
        "disease_code":  "dengue",
        "filename":      "Weekly_Age_County_Gender_061.csv",
        "dataset_id":    "aagstable-weekly-dengue",
        "kind":          "dengue",   # 多欄含鄉鎮/性別/境外
    },
    {
        "disease_code":  "enterovirus",
        "filename":      "RODS_EnteroviralInfection.csv",
        "dataset_id":    "rods-enteroviral-infection",
        "kind":          "rods",
    },
]


# 各 kind 的必要欄位（任一別名存在即可）；用於格式改變時指出缺哪些欄
_REQUIRED_COLUMNS = {
    "rods": {
        "年": ["年", "Year", "year"],
        "週": ["週", "Week", "week"],
        "就診人次": ["類流感急診就診人次", "腸病毒急診就診人次", "就診數", "Cases", "cases"],
    },
    "dengue": {
        "發病年份": ["發病年份", "年", "Year", "year"],
        "發病週別": ["發病週別", "週", "Week", "week"],
        "確定病例數": ["確定病例數", "病例數", "Cases", "cases"],
    },
}


def _disabled_diseases() -> set[str]:
    """CDC_PUBLIC_HEALTH_WEEKLY_DISABLED=dengue,... 停用個別疾病（預設空＝全啟用）"""
    raw = getattr(config, "CDC_PUBLIC_HEALTH_WEEKLY_DISABLED", "") or ""
    return {x.strip() for x in raw.split(",") if x.strip()}


def _num(v) -> Optional[float]:
    try:
        if v is None or v == "" or v == "-":
            return None
        return float(str(v).strip())
    except (TypeError, ValueError):
        return None


def _int(v) -> Optional[int]:
    f = _num(v)
    return int(f) if f is not None else None


def _bool(v) -> Optional[bool]:
    if v is None or v == "":
        return None
    s = str(v).strip()
    if s in ("1", "Y", "y", "是", "true", "True"):
        return True
    if s in ("0", "N", "n", "否", "false", "False"):
        return False
    return None


def _norm_field(row: dict, *keys: str) -> str | None:
    """從 row 找第一個非空欄位。CDC 表頭中英文混用，兩邊都試。"""
    for k in keys:
        v = row.get(k)
        if v is not None and str(v).strip() not in ("", "-"):
            return str(v).strip()
    return None


def _parse_rods(row: dict, disease_code: str, dataset_id: str) -> dict | None:
    """類流感 / 腸病毒共用解析：年/週/年齡別/縣市/{類流感|腸病毒}急診就診人次/縣市別代碼"""
    year = _int(_norm_field(row, "年", "Year", "year"))
    week = _int(_norm_field(row, "週", "Week", "week"))
    # 流感欄名「類流感急診就診人次」、腸病毒「腸病毒急診就診人次」
    cnt  = _num(_norm_field(row,
                            "類流感急診就診人次", "腸病毒急診就診人次",
                            "就診數", "Cases", "cases"))
    county_name = _norm_field(row, "縣市", "County", "county")
    county_code = _norm_field(row, "縣市別代碼", "縣市碼", "CountyCode", "county_code")
    age_group   = _norm_field(row, "年齡別", "年齡", "AgeGroup", "age")
    if not year or not week or cnt is None:
        return None
    return {
        "disease_code":    disease_code,
        "iso_year":        year,
        "iso_week":        week,
        "county_code":     county_code or "",
        "county_name":     county_name,
        "township_code":   "",          # rods 無鄉鎮粒度
        "township_name":   None,
        "age_group":       age_group or "",
        "gender":          "",
        "is_imported":     None,
        "metric_value":    cnt,
        "source_dataset":  dataset_id,
    }


def _parse_dengue(row: dict, disease_code: str, dataset_id: str) -> dict | None:
    """登革熱：確定病名/發病年份/發病週別/縣市/鄉鎮/性別/是否為境外移入/年齡層/確定病例數/縣市別代碼/鄉鎮別代碼"""
    year = _int(_norm_field(row, "發病年份", "年", "Year", "year"))
    week = _int(_norm_field(row, "發病週別", "週", "Week", "week"))
    cnt  = _num(_norm_field(row, "確定病例數", "病例數", "Cases", "cases"))
    if not year or not week or cnt is None:
        return None
    county_name   = _norm_field(row, "縣市", "County", "county")
    county_code   = _norm_field(row, "縣市別代碼", "縣市碼", "CountyCode", "county_code")
    township_name = _norm_field(row, "鄉鎮", "Township", "township")
    township_code = _norm_field(row, "鄉鎮別代碼", "鄉鎮碼", "TownshipCode", "township_code")
    gender        = _norm_field(row, "性別", "Sex", "gender")
    is_imported   = _bool(_norm_field(row, "是否為境外移入", "境外", "Imported", "imported"))
    age_group     = _norm_field(row, "年齡層", "年齡", "AgeGroup", "age")
    return {
        "disease_code":    disease_code,
        "iso_year":        year,
        "iso_week":        week,
        "county_code":     county_code or "",
        "county_name":     county_name,
        "township_code":   township_code or "",
        "township_name":   township_name,
        "age_group":       age_group or "",
        "gender":          gender or "",
        "is_imported":     is_imported,
        "metric_value":    cnt,
        "source_dataset":  dataset_id,
    }


class CdcPublicHealthWeeklyCollector(BaseCollector):
    """CDC 公衛週報 3 疾病收集器（每週四 11:00 抓一次即可）"""

    name = "cdc_public_health_weekly"
    interval_minutes = config.CDC_PUBLIC_HEALTH_WEEKLY_INTERVAL

    def __init__(self):
        super().__init__()
        self._session = requests.Session()
        self._session.headers.update({
            "User-Agent": "GIS-DataCollectors/1.0 (cdc-public-health-weekly)",
            "Accept": "text/csv, application/csv, */*",
        })
        self._session.verify = False  # CDC SSL SKI 缺失

    def _fetch_csv(self, filename: str) -> list[dict]:
        url = f"{CDC_CSV_BASE}/{filename}"
        resp = self._session.get(url, timeout=config.REQUEST_TIMEOUT)
        resp.raise_for_status()
        text = resp.content.decode("utf-8-sig", errors="replace")
        reader = csv.DictReader(io.StringIO(text))
        return list(reader)

    # 只寫週起日在近 N 天內的週（gis-platform 544：live.public_health_weekly 原始只留 60 天，
    # 去年同週比較改讀永久週彙總 analytics.public_health_weekly_national；
    # 舊版寫近 2 年會把清掉的週每輪寫回）。
    KEEP_DAYS = 60

    def _fetch_one(self, ds: dict, cutoff: date) -> list[dict]:
        """抓並解析單一疾病。任何異常 / 空檔 / 格式改變一律 raise（呼叫端標 error，不當 0 筆）。"""
        rows = self._fetch_csv(ds["filename"])   # HTTP 非 2xx → HTTPError
        if not rows:
            raise ValueError("CSV 解析 0 列（空檔或上游下架頁面）")
        required = _REQUIRED_COLUMNS[ds["kind"]]
        header = set(rows[0].keys())
        missing = [name for name, aliases in required.items() if not header & set(aliases)]
        parser = _parse_dengue if ds["kind"] == "dengue" else _parse_rods
        parsed = [n for n in (parser(r, ds["disease_code"], ds["dataset_id"]) for r in rows) if n]
        if not parsed:
            raise ValueError(
                f"{len(rows)} 列全部解析失敗（格式疑似改變）；缺必要欄位: {missing or '無（值格式異常）'}；"
                f"表頭: {sorted(header)[:12]}")
        return [n for n in parsed if iso_week_monday(n["iso_year"], n["iso_week"]) >= cutoff]

    def collect(self) -> dict:
        now = datetime.now(tz=TAIPEI_TZ)
        cutoff = now.date() - timedelta(days=self.KEEP_DAYS)
        disabled = _disabled_diseases()
        all_records: list[dict] = []
        dataset_stats: dict[str, int | str] = {}
        errors: dict[str, str] = {}

        for ds in DATASETS:
            code = ds["disease_code"]
            if code in disabled:
                dataset_stats[code] = "disabled"
                continue
            try:
                recs = self._fetch_one(ds, cutoff)
            except Exception as e:  # noqa: BLE001 — 任何失敗都要標 error，不可變 0
                msg = f"{type(e).__name__}: {redact_secrets(e)[:200]}"
                print(f"[{self.name}] ✗ {code} ({ds['filename']}) 失敗: {msg}")
                dataset_stats[code] = f"error: {msg}"
                errors[code] = msg
                continue
            all_records.extend(recs)
            dataset_stats[code] = len(recs)

        result = {
            "data":           all_records,
            "dataset_stats":  dataset_stats,
            "total_rows":     len(all_records),
            "collected_at":   now.isoformat(),
        }
        if errors:
            # 好資料照寫（base.run 先寫 DB 再檢查此欄），但本輪判失敗 → notify_error
            result["_collector_error"] = f"cdc 疾病來源失敗 {sorted(errors)}: {errors}"
        return result
