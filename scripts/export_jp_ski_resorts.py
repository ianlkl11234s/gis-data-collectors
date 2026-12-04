"""匯出日本公開雪場清單 → config/jp_ski_resorts.json（tasks/jp_ski_snow 的輸入）。

來源：taipei-gis-analytics data/processed/recreation/jp/ski_areas_osm/ski_area_points.geojson
（線上圖磚同一份，504 處，皆含 OSM 來源）。接合鍵用 osm_id（openskimap_id 是雜湊，重建會變）。
記錄來源檔 sha256 與建置日期；清單改動時重跑本腳本並 commit。

用法：python3 scripts/export_jp_ski_resorts.py <ski_area_points.geojson> [--out config/jp_ski_resorts.json]
"""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _num(v):
    return None if v is None else round(float(v), 1)


def export(src: Path, built: str | None = None) -> dict:
    raw = src.read_bytes()
    fc = json.loads(raw)
    resorts = []
    for f in fc["features"]:
        p, (lng, lat) = f["properties"], f["geometry"]["coordinates"][:2]
        resorts.append({
            "osm_id": p["osm_id"], "name": p.get("name"),
            "lat": round(lat, 6), "lng": round(lng, 6),
            "min_elev_m": _num(p.get("min_elev_m")), "max_elev_m": _num(p.get("max_elev_m")),
        })
    resorts.sort(key=lambda r: r["osm_id"])
    ids = [r["osm_id"] for r in resorts]
    if len(set(ids)) != len(ids):
        raise ValueError("osm_id 重複")
    return {"schema": "jp_ski_resorts_v1", "source": src.name, "source_sha256": hashlib.sha256(raw).hexdigest(),
            "built": built or date.today().isoformat(), "count": len(resorts), "resorts": resorts}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("src", type=Path)
    ap.add_argument("--out", type=Path, default=ROOT / "config" / "jp_ski_resorts.json")
    a = ap.parse_args()
    out = export(a.src)
    a.out.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    nel = sum(1 for r in out["resorts"] if r["min_elev_m"] is None)
    print(f"{out['count']} 處 → {a.out}（無海拔 {nel}）sha256={out['source_sha256'][:12]}")


if __name__ == "__main__":
    main()
