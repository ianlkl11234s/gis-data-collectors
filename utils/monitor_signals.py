"""監看模式公開訊號的解析（純函式，不連網）：營運通阻、血液庫存、計畫停電、海纜障礙、詐騙。

原則：來源欄位對不上就 raise，不補 0、不猜；沒看過的狀態原文照登，由讀者判斷。
"""
from __future__ import annotations

import csv
import io
import re
import zipfile
from datetime import datetime, timedelta, timezone

from bs4 import BeautifulSoup

TAIPEI = timezone(timedelta(hours=8))
HISTORY_DAYS = 60

TRANSIT = {
    "tra": ("台鐵", "/v3/Rail/TRA/Alert"),
    "thsr": ("高鐵", "/v2/Rail/THSR/AlertInfo"),
    "trtc": ("臺北捷運", "/v2/Rail/Metro/Alert/TRTC"),
    "krtc": ("高雄捷運", "/v2/Rail/Metro/Alert/KRTC"),
    "tymc": ("桃園捷運", "/v2/Rail/Metro/Alert/TYMC"),
    "tmrt": ("臺中捷運", "/v2/Rail/Metro/Alert/TMRT"),
    "ship": ("船班", "/v3/Ship/Alert"),
}


def _time(value) -> datetime | None:
    try:
        t = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if t.year < 2000:  # 高鐵沒有事件時填 0001-01-01
        return None
    return t if t.tzinfo else t.replace(tzinfo=TAIPEI)


# 整句比對：「尚未恢復正常營運」「無法正常營運」都含「正常營運」，不可當成正常
NORMAL_TITLE = re.compile(r"(全線)?(營運正常|正常營運)\s*([(（]Normal[)）])?[。．.]?")


def parse_transit(doc, now: datetime) -> list[dict]:
    """回傳進行中的異常；空 list＝來源明說正常。

    TDX 沒有公開說明 Status 代碼，所以只認標題整句就是「正常營運／營運正常」為正常，其餘原文照登。
    """
    alerts = doc if isinstance(doc, list) else doc["Alerts"]
    if not alerts:
        raise ValueError("no alert rows")  # 正常時也會有一筆「正常營運」，空的無法判斷
    out = []
    for a in alerts:
        title = str(a.get("Title") or "").strip()
        if not title:
            raise ValueError("alert without title")
        if NORMAL_TITLE.fullmatch(title):
            continue
        start, end = _time(a.get("StartTime")), _time(a.get("EndTime"))
        if (end and end < now) or (start and start > now):
            continue
        text = str(a.get("Description") or "").strip()
        out.append({"title": title[:120], "text": "" if text == title else text[:300],
                    "status": a.get("Status"), "start": start.isoformat() if start else None})
    return out


BLOOD_LEVELS = {"正常": "normal", "偏低": "low", "急缺": "urgent"}


def parse_blood(html: str) -> dict:
    box = BeautifulSoup(html, "html.parser").select_one(".IndexInventory")
    if box is None:
        raise ValueError("inventory block not found")
    m = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日\s*(\d{1,2})時(\d{1,2})分", box.get_text(" "))
    if not m:
        raise ValueError("inventory time not found")
    centers = []
    for item in box.select(".InventoryList .item"):
        stock = {}
        for li in item.select("ul > li"):
            img = li.select_one(".icon img")
            alt = str(img.get("alt") if img else "").strip()
            if alt not in BLOOD_LEVELS:
                raise ValueError(f"unknown stock level: {alt[:20]}")
            stock[li.select_one(".text").get_text(strip=True)] = BLOOD_LEVELS[alt]
        if sorted(stock) != ["A", "AB", "B", "O"]:
            raise ValueError(f"blood types incomplete: {sorted(stock)}")
        centers.append({"name": item.select_one(".titleBar a").get_text(strip=True), "stock": stock})
    if len(centers) < 4:
        raise ValueError(f"only {len(centers)} centers")
    return {"source_at": datetime(*map(int, m.groups()), tzinfo=TAIPEI).isoformat(), "centers": centers}


OUTAGE_COLUMNS = ("營業區處", "請求號數", "工作概述", "第一次停電時間", "第二次停電時間", "停電範圍")
_SLOT = re.compile(r"(\d{4})/(\d{2})/(\d{2})\s+(\d{2}:\d{2})~(\d{2}:\d{2})")


def parse_outages(blob: bytes, today: str) -> dict:
    """台電計畫停電 zip → 今天起 3 天，每天的工程數、各縣市工程數、範圍最大的幾件。"""
    rows = []
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        for info in z.infolist():
            if not re.search(r"(^|/)\d+\.csv$", info.filename):  # 另有 manifest.csv、schema-*.csv
                continue
            reader = csv.DictReader(io.StringIO(z.read(info).decode("utf-8-sig")))
            if not set(OUTAGE_COLUMNS) <= set(reader.fieldnames or []):
                raise ValueError(f"outage columns changed: {info.filename}")
            rows += [{k: r[k] or "" for k in OUTAGE_COLUMNS} for r in reader]
    first = datetime.strptime(today, "%Y-%m-%d")
    days = [(first + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(3)]
    jobs: dict[str, dict] = {d: {} for d in days}
    for r in rows:
        for slot in (r["第一次停電時間"], r["第二次停電時間"]):
            m = _SLOT.search(slot)
            day = "-".join(m.groups()[:3]) if m else None
            if day not in jobs:
                continue
            place = re.match(r"(.{2}[縣市])(.{1,3}?[區鄉鎮市])?", r["停電範圍"].strip())
            j = jobs[day].setdefault((r["營業區處"], r["請求號數"]), {
                "county": place.group(1).replace("台", "臺") if place else None, "town": (place.group(2) or "") if place else "",
                "work": r["工作概述"][:40], "time": f"{m.group(4)}~{m.group(5)}", "areas": 0})
            j["areas"] += 1
    if not any(jobs.values()):
        raise ValueError("no planned outages in the next 3 days")  # 全台三天零件不合理，視為檔案過期
    out = []
    for d in days:
        counties: dict[str, int] = {}
        for j in jobs[d].values():
            counties[j["county"] or "未列"] = counties.get(j["county"] or "未列", 0) + 1
        out.append({"day": d, "jobs": len(jobs[d]), "counties": dict(sorted(counties.items(), key=lambda x: -x[1])),
                    "top": sorted(jobs[d].values(), key=lambda j: -j["areas"])[:5]})
    return {"days": out}


def _roc(text: str) -> str | None:
    m = re.search(r"(\d{2,3})/(\d{1,2})/(\d{1,2})", text)
    return f"{int(m[1]) + 1911}-{int(m[2]):02d}-{int(m[3]):02d}" if m else None


def parse_cables(html: str) -> dict:
    """數位部海纜障礙表；同一條海纜用 rowspan 合併，先展開再讀。"""
    soup = BeautifulSoup(html, "html.parser")
    table = soup.select_one("table.cable-table")
    if table is None or "障礙情形" not in re.sub(r"\s", "", table.get_text()):
        raise ValueError("cable table not found")
    carry: dict[int, tuple[int, str]] = {}
    faults = []
    for tr in table.select("tbody tr"):
        cells, line, col = tr.find_all("td"), [], 0
        while cells or col in carry:
            if col in carry:
                left, text = carry.pop(col)
                if left > 1:
                    carry[col] = (left - 1, text)
            else:
                td = cells.pop(0)
                text = re.sub(r"\s+", " ", td.get_text(" ", strip=True))
                if int(td.get("rowspan") or 1) > 1:
                    carry[col] = (int(td["rowspan"]) - 1, text)
            line.append(text)
            col += 1
        if len(line) != 6:
            raise ValueError(f"cable row has {len(line)} cells")
        faults.append({"name": re.sub(r"\s*[(（].*?[)）]", "", line[1]).strip(), "since": _roc(line[2]), "what": line[3][:120],
                       "backup": line[4][:60], "repair": _roc(line[5]), "repair_text": line[5][:40]})
    return {"faults": faults}


def parse_fraud(method: dict, city: dict) -> dict:
    """165 儀錶板；Date 是 UTC，換成台灣日。財損單位是萬元。"""
    if not (method.get("isSuccess") and city.get("isSuccess")):
        raise ValueError("dashboard returned failure")
    a, b = method["body"], city["body"]
    if a["Date"] != b["Date"]:
        raise ValueError("dashboard dates differ")
    return {
        "day": _time(a["Date"]).astimezone(TAIPEI).strftime("%Y-%m-%d"),
        "cases": int(a["TotalCases"]), "loss_wan": float(a["TotalLosses"]),
        "methods": [{"name": m["Name"], "cases": int(m["Cases"]), "loss_wan": float(m["Losses"])} for m in a["TopFive"]],
        "cities": [{"name": c["Name"], "cases": int(c["Cases"]), "loss_wan": float(c["Losses"])} for c in b["Cities"]],
    }


def merge_history(old: list[dict] | None, row: dict) -> list[dict]:
    """同一天以新值覆蓋，只留最近 60 天。"""
    days = {r["day"]: r for r in old or []}
    days[row["day"]] = row
    return [days[d] for d in sorted(days)][-HISTORY_DAYS:]


# ── 第二批：油價、大家在關心什麼、松山機場、GPS 干擾、天然氣進口 ──
def parse_fuel(xml: str) -> dict:
    """中油零售牌價；只取一般加油站的汽柴油。"""
    prices, effective = {}, None
    for row in re.findall(r"<tbTable\b.*?</tbTable>", xml, re.S):
        f = dict(re.findall(r"<([^\s<>/]+)>([^<]*)</\1>", row))
        name = {"92無鉛汽油": "92", "95無鉛汽油": "95", "98無鉛汽油": "98", "超級柴油": "柴油"}.get(f.get("產品名稱", "").strip())
        if name and f.get("型別名稱", "").strip() == "汽柴油零售" and name not in prices:
            prices[name] = float(f["參考牌價"])
            effective = max(effective or "", f["牌價生效時間"][:10])
    if set(prices) != {"92", "95", "98", "柴油"} or not all(5 < p < 100 for p in prices.values()):
        raise ValueError(f"fuel prices incomplete: {sorted(prices)}")
    return {"day": effective, "prices": prices}


_SKIP_PAGE = re.compile(r"^(Special|Wikipedia|Portal|Help|File|Category|Template|User|特殊|維基百科|首頁|首页|Main_Page)\b|^[^:]{2,12}:(搜[尋索]|首[頁页])|^(Main_Page|-)$")


def parse_wiki(doc: dict) -> dict:
    it = doc["items"][0]
    top = [{"title": a["article"].replace("_", " ")[:40], "views": a["views_ceil"]} for a in it["articles"]
           if a["project"] == "zh.wikipedia" and not _SKIP_PAGE.search(a["article"])]
    if not top:
        raise ValueError("no wiki articles")
    return {"day": f"{it['year']}-{it['month']}-{it['day']}", "top": top[:8]}


COFACTS_QUERY = """{ ListArticles(filter:{replyRequestCount:{GTE:2},hasArticleReplyWithMorePositiveFeedback:true,
createdAt:{GTE:"now-7d"}},orderBy:[{replyRequestCount:DESC}],first:20){ edges{ node{ id text replyRequestCount
articleReplies(status:NORMAL){ reply{type} positiveFeedbackCount negativeFeedbackCount } } } } }"""


def parse_cofacts(doc: dict) -> list[dict]:
    """只列已有人查核為「不實」且正評較多的；去掉網址、帳號、電話，免得替詐騙訊息打廣告。"""
    out = []
    for e in doc["data"]["ListArticles"]["edges"]:
        n = e["node"]
        if not any(r["reply"]["type"] == "RUMOR" and r["positiveFeedbackCount"] > r["negativeFeedbackCount"] for r in n["articleReplies"]):
            continue
        text = re.sub(r"https?://\S+|\S*@\S+|\+?\d[\d\- ]{7,}\d|(?i:line)\s*(?i:id)?\s*[:：]\s*\S+", " ", n["text"] or "")
        text = re.sub(r"\s+", " ", text).strip()
        if len(text) >= 8:
            out.append({"text": text[:36] + ("…" if len(text) > 36 else ""), "asked": n["replyRequestCount"], "id": n["id"]})
    return out[:5]


def parse_songshan(doc: list, now: datetime) -> dict:
    """未來 3 小時表訂起降；算法和網站的桃機相同（晚 15 分鐘以上才算延誤、共掛班號會重複算）。"""
    d = doc[0]
    rows = []
    for key, p in (("FIDSDeparture", "Departure"), ("FIDSArrival", "Arrival")):
        for r in d[key]:
            at = _time(r.get(f"Schedule{p}Time"))
            if at:
                rows.append((p, r["AirlineID"] + r["FlightNumber"], at, _time(r.get(f"Estimated{p}Time")), str(r.get(f"{p}Remark") or "")))
    if not any(r[2].date() == now.date() for r in rows):
        raise ValueError("no flights scheduled today")
    soon = {r[:3]: r for r in rows if now <= r[2] < now + timedelta(hours=3) and not re.search("已飛|出發|抵達", r[4])}.values()
    valid = [r for r in soon if r[3] and not re.search("取消|停飛|未定", r[4])]
    return {"total": len(soon), "valid": len(valid), "cancelled": sum(bool(re.search("取消|停飛", r[4])) for r in soon),
            "delayed": sum(r[3] - r[2] >= timedelta(minutes=15) for r in valid)}


def parse_gps(text: str, cells: frozenset) -> dict:
    """GPSJAM 日檔 → 台灣周邊有多少格受干擾。至少 10 架次、超過 2% 導航精度變差才算（GPSJAM 的黃色門檻）。"""
    seen = bad = 0
    for r in csv.DictReader(io.StringIO(text)):
        if r["hex"] not in cells:
            continue
        good, worse = int(r["count_good_aircraft"]), int(r["count_bad_aircraft"])
        if good + worse >= 10:
            seen += 1
            bad += worse / (good + worse) > 0.02
    if seen < 50:
        raise ValueError(f"only {seen} cells with traffic")
    return {"cells": seen, "bad": bad}


def parse_lng(text: str) -> dict:
    """能源署液化天然氣月進口量（千公噸）。"""
    rows = {r["日期(年/月)"]: r["液化天然氣進口量合計(數值)"] for r in csv.DictReader(io.StringIO(text.lstrip("\ufeff"))) if r.get("日期(年/月)")}
    month = max(rows)
    last_year = rows.get(str(int(month) - 100))
    return {"month": f"{month[:4]}-{month[4:]}", "kt": float(rows[month]), "kt_last_year": float(last_year) if last_year else None}
