#!/usr/bin/env python3
"""道路挖掘 runner 記憶體峰值量測（用合成資料，量級對齊 2026-12-02 實測：北市 1,022 段 2.8 MB、新北 1,914 案＋即時、
臺中 2,022 列 1.8 MB、屏東 736 列、公路局 20 檔合計約 500 段 3.7 MB）。

用法：python3 measure_peak.py [--scale 1.0]   → 最後一行印 `peak_rss_mb=<數字>`（ru_maxrss，Linux 為 KB、macOS 為 bytes 已換算）。
不連網路、不連 DB；走和 runner 相同的串流解析（road_excavation.parse_unit）＋差異計算（road_excavation_store.diff_unit）。
MemoryMax 以「Linux 峰值 × 1.5」定案（設計書 §5.3）；CI 的 tests/test_road_excavation_vm.py 會在 Linux 上跑一次並記錄。
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import resource
import sys
import tempfile
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
for _p in (APP_DIR, APP_DIR.parent.parent / "utils"):
    if str(_p) not in sys.path:
        sys.path.append(str(_p))

import road_excavation as RE  # noqa: E402
import road_excavation_store as S  # noqa: E402

TODAY = "2026-12-02"
NOW = datetime(2026, 12, 2, 14, 23, tzinfo=RE.TZ)


def _kml(n: int) -> str:
    out = ['<?xml version="1.0" encoding="UTF-8"?>\n<kml xmlns="http://www.opengis.net/kml/2.2"><Document><Folder>']
    for i in range(n):
        ring = " ".join(f"{120.9 + i * 1e-4 + k * 1e-5:.6f},{24.8 + k * 1e-5:.6f},0" for k in range(5))
        desc = ("<html><body><table>"
                f"<tr><td>縣市別</td><td>桃園市&nbsp;</td><td>路線別</td><td>省道台{i % 60}線&nbsp;</td></tr>"
                f"<tr><td>起點樁位</td><td>{i}k+000&nbsp;</td><td>終點樁位</td><td>{i}k+500&nbsp;</td></tr>"
                "<tr><td>核准期間起</td><td>1150618&nbsp;</td><td>核准期間訖</td><td>1161217&nbsp;</td></tr>"
                "<tr><td>管線種類</td><td>自來水&nbsp;</td></tr>"
                "<tr><td>申請挖掘單位</td><td>台灣自來水股份有限公司北區工程處&nbsp;</td></tr>"
                "<tr><td>單位連絡人</td><td>王小明&nbsp;</td><td>連絡人電話</td><td>0912345678&nbsp;</td></tr>"
                "<tr><td>施工單位</td><td>盛河營造&nbsp;</td></tr>"
                "<tr><td>申請事宜</td><td>" + "埋設管線、" * 20 + "&nbsp;</td></tr>"
                "</table></body></html>")
        out.append(f"<Placemark><name>路段{i}</name><description><![CDATA[{desc}]]></description><Polygon><outerBoundaryIs>"
                   f"<LinearRing><coordinates>{ring}</coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark>")
    out.append("</Folder></Document></kml>")
    return "".join(out)


def _tpe(n: int) -> bytes:
    feats = []
    for i in range(n):
        x, y = 309000 + i * 3, 2770000 + i * 2
        pos = [[[x + k * 10, y + k * 7] for k in range(30)]]
        feats.append({"type": "Feature", "geometry": {"type": "Point", "coordinates": [x, y]}, "properties": {
            "Ac_no": f"A{i // 3}", "sno": str(i % 3), "X": str(x), "Y": str(y), "App_Name": "臺北市政府工務局新建工程處",
            "C_Name": "信義", "Addr": "測試路" * 10, "Cb_Da": "115/01/24", "Ce_Da": "116/12/31", "Co_Ti": "日夜間施工。",
            "Tc_Na": "某某營造股份有限公司", "Tc_Ma": "蔡ＯＯ", "Tc_Tl": "0912338345", "NPurp": "市政建設", "DLen": "120.5",
            "WItem": "", "Positions_type": "MultiLineString", "Positions": json.dumps(pos)}})
    return json.dumps({"type": "FeatureCollection", "features": feats}, ensure_ascii=False).encode("utf-8")


def _ntpc(n: int, rt: bool) -> bytes:
    buf = io.StringIO(newline="")
    cols = ["caseid", "casetype", "licno", "constname", "digsite", "district", "digarea", "casestartdate_yyymmddroc",
            "caseenddate_yyymmddroc", "constructionunit", "supervise", "twd97x", "twd97y", "purpose",
            "constructiongeomtype", "constructiongeomtext"]
    w = csv.DictWriter(buf, fieldnames=cols)
    w.writeheader()
    for i in range(n):
        x, y = 294000 + i * 5, 2763000 + i * 3
        geom = json.dumps([[[[x, y], [x + 20, y], [x + 20, y + 20], [x, y + 20], [x, y]]]]) if rt else ""
        w.writerow(dict(caseid=f"{('R' if rt else 'C')}{i}", casetype="計畫", licno=str(i), constname="工程名稱" * 8,
                        digsite="土城區某里中央路二段252號", district="土城區", digarea="總面積 6867 平方公尺" * 3,
                        casestartdate_yyymmddroc="1151101", caseenddate_yyymmddroc="1161231", constructionunit="某某工程有限公司",
                        supervise="新北市政府水利局", twd97x=x, twd97y=y, purpose="自來水工程",
                        constructiongeomtype="MultiPolygon" if rt else "", constructiongeomtext=geom))
    return b"\xef\xbb\xbf" + buf.getvalue().encode("utf-8")


def _txg(n: int) -> bytes:
    recs = []
    for i in range(n):
        lon, lat = 120.6 + i * 1e-4, 24.1 + i * 1e-4
        wkt = "POLYGON (( " + ", ".join(f"{lon + k * 1e-5:.9f} {lat + (k % 2) * 1e-5:.9f}" for k in range(8)) + f", {lon:.9f} {lat:.9f}))"
        recs.append({"申請書編號": f"T{i // 2}", "許可證編號": f"U{i}", "核准起日期": "1150101", "核准迄日期": "1161201",
                     "申請單位": "中華電信股份有限公司臺中營運處", "工程名稱": "賴OO CTL251086", "案件類別": "一般用戶申裝", "管線工程類別": "電信",
                     "區域名稱": "西區", "地點": "美村路一段69號旁", "是否開工": "是" if i % 5 == 0 else "否", "承辦人": "廖先生/小姐",
                     "承辦人電話": "04-23447367", "廠商名稱": "高明營造", "廠商電話": "04-24701300", "經度": str(lon),
                     "緯度": str(lat), "施工範圍坐標": wkt})
    return json.dumps(recs, ensure_ascii=False).encode("utf-8")


def _pthg(n: int) -> bytes:
    rows = []
    for i in range(n):
        rows.append(f"<屏東縣道路挖掘施工案件><申請單位>中華電信股份有限公司屏東營運處</申請單位><核准機關>九如鄉公所</核准機關>"
                    f"<施工原因>配合FTTH寬頻工程提升手孔</施工原因><挖掘地點>九如鄉，九明街３３號旁_提升手孔1座</挖掘地點>"
                    f"<道路挖掘許可證字號>P{i // 3}</道路挖掘許可證字號><核准施工起始日期>1151130</核准施工起始日期>"
                    f"<核准施工終止日期>1161228</核准施工終止日期><X座標_TWD97>{197000 + i}</X座標_TWD97>"
                    f"<Y座標_TWD97>{2514000 + i}</Y座標_TWD97></屏東縣道路挖掘施工案件>")
    return ("<屏東縣道路挖掘施工資訊>" + "".join(rows) + "</屏東縣道路挖掘施工資訊>").encode("utf-8")


def _peak_rss_mb() -> float:
    """Linux 讀 VmHWM；ru_maxrss 在「大行程 fork 後 exec」的子行程會帶入父行程高水位（CI 的 pytest 約 500 MB），不能用。"""
    try:
        with open("/proc/self/status", encoding="ascii") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return round(int(line.split()[1]) / 1024, 1)
    except (OSError, ValueError, IndexError):
        pass
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss / (1024 * 1024 if sys.platform == "darwin" else 1024), 1)


def run(scale: float = 1.0) -> dict:
    n = lambda v: max(1, int(v * scale))  # noqa: E731
    cases = [
        ("thb:桃園市", [_kml(n(500)).encode("utf-8")]),
        ("tpe", [_tpe(n(1050))]),
        ("ntpc", [_ntpc(n(1900), False), _ntpc(n(50), True)]),
        ("txg", [_txg(n(2050))]),
        ("pthg", [_pthg(n(740))]),
    ]
    sizes, total, t0 = {}, 0, time.monotonic()
    open_rows: list[dict] = []
    for unit, blobs in cases:
        fps = []
        for b in blobs:
            fp = tempfile.TemporaryFile()  # runner 也是無名暫存檔
            fp.write(b)
            fp.seek(0)
            fps.append(fp)
        sizes[unit] = sum(len(b) for b in blobs)
        stats: Counter = Counter()
        spans = list(RE.parse_unit(unit, fps, TODAY, stats))
        ins, closes, _ = S.diff_unit(open_rows, spans, NOW, None, TODAY)
        [S.insert_tuple(s, unit, NOW) for s in ins]  # 組 DB 參數（不連 DB）
        total += len(spans)
        del spans, ins, closes
        for fp in fps:
            fp.close()
    rss_mb = _peak_rss_mb()
    return {"peak_rss_mb": rss_mb, "spans": total, "input_bytes": sizes, "elapsed_s": round(time.monotonic() - t0, 2)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=float, default=1.0, help="筆數倍率（1.0＝12-02 實測量級）")
    r = run(ap.parse_args().scale)
    print(json.dumps(r, ensure_ascii=False))
    print(f"peak_rss_mb={r['peak_rss_mb']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
