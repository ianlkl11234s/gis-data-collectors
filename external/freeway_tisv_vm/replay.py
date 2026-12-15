"""國道車速回放資料包（freeway-gantry/v1）：由本機 M05A＋M03A 建每日包，合併 R2 既有 index 後發布。

邏輯移植自 taipei-gis-analytics pipelines/transportation/freeway_gantry_replay/{build,update}.py，
輸出格式（schema pulse-freeway-gantry-day-v1／index-v1）與 frontend-contract.md 完全相同。

與 analytics 版的差異（刻意）：
  - 不產路網：network.py 要 OSM pbf＋subprocess，VM 約 1 GB RAM 不適合。路網檔（network/*.geojson、network/network.json）
    仍由 analytics 發布到 R2；本模組每輪讀 R2 的 network/network.json（讀不到沿用舊 index 的 network 欄），
    並只做告警：當日 pairs 不在 R2 路網 pairs 檔裡、或門架表內容和 VM 上一份不同 → NETWORK_STALE。
  - index.json 只由 VM 寫，且與 R2 現有 index「合併」，不是只列 VM 本機有的日子（見 merge_index）。
  - 雜湊檔先 head、存在就不 put（meta 的 generated_at 每次不同）；順序：days → index 最後。
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import logging
import os
import tarfile
from datetime import datetime, timedelta

import numpy as np

import tisv_common as T
import tdcs

log = logging.getLogger("tisv.replay")
SCHEMA = "pulse-freeway-gantry-day-v1"
INDEX_SCHEMA = "pulse-freeway-gantry-index-v1"
SLOT_MIN, SLOTS = 5, 288
VEHICLE_TYPES = (31, 32, 41, 42, 5)
VEHICLE_LABELS = {31: "小客車", 32: "小貨車", 41: "大客車", 42: "大貨車", 5: "聯結車"}
SPEED_MISSING, SPEED_MAX = 255, 254
VOL_MISSING, VOL_MAX = 65535, 65534
MIN_SLOTS = 12
VT_INDEX = {str(v): i for i, v in enumerate(VEHICLE_TYPES)}
V = len(VEHICLE_TYPES) + 1
ALL = V - 1


CONGESTED_BELOW_KMH = 40     # 「塞」＝全部車種車速 < 40 km/h（用打包後的整數車速判斷，和前端看到的值一致）


try:  # 主 repo 用 utils.redact；VM 優先用同目錄 vm_buffer；都沒有就用保守版（舊版 vm_buffer 也不會 import 失敗）
    from utils.redact import redact_secrets
except ImportError:
    try:
        from vm_buffer import redact_secrets
    except ImportError:
        import re as _re

        def redact_secrets(text) -> str:
            return _re.sub(
                r"(?i)([a-z][a-z0-9+.\-]*://)\S+|((?:key|token|secret|passw\w*|auth\w*|sig\w*)\w*\s*[=:]\s*(?:(?:bearer|basic)\s+)?)\S+",
                lambda m: f"{m.group(1)}<URL>" if m.group(1) else f"{m.group(2)}<REDACTED>",
                "" if text is None else str(text))

def congestion_summary(speed_all, pairs, info) -> dict:
    """每日塞車量（與 analytics build.congestion_summary 同一公式，契約見 frontend-contract.md）。

    speed_all：uint8 [P][T]＝「全部車種」車速（255＝沒有車速，不算）；info＝{pair: (長度 km, kind)}。
    kind=cross（轉接路徑）線形與主線重疊，分開算：
    congested_pair_slots / congested_km_h             不含 cross：車速 < 40 的（門架對, 5 分鐘）格數；Σ 線形長度(km) × 5/60（公里·小時）
    congested_pair_slots_cross / congested_km_h_cross 只含 cross
    沒有線形長度的門架對另列 congested_slots_no_length；整份長度表讀不到時 km_h 為 None，不寫 0。
    """
    per_pair = (speed_all < CONGESTED_BELOW_KMH).sum(axis=1)      # 255 不會 < 40，缺值自然排除
    out = {"congested_km_h": None, "congested_pair_slots": 0, "congested_km_h_cross": None,
           "congested_pair_slots_cross": 0, "congested_slots_no_length": 0}
    if info is None:
        out["congested_pair_slots"] = int(per_pair.sum())
        return out
    km = kmx = 0.0
    for p, n in zip(pairs, per_pair):
        n = int(n)
        if n == 0:
            continue
        if p not in info:
            out["congested_slots_no_length"] += n
            continue
        length, kind = info[p]
        if kind == "cross":
            out["congested_pair_slots_cross"] += n
            kmx += length * n * SLOT_MIN / 60
        else:
            out["congested_pair_slots"] += n
            km += length * n * SLOT_MIN / 60
    out["congested_km_h"], out["congested_km_h_cross"] = round(km, 2), round(kmx, 2)
    return out


def pair_lengths(fc) -> dict | None:
    """路網 pairs geojson → {pair: (長度 km, kind)}；沒有 geojson 回 None。"""
    if fc is None:
        return None
    return {f["properties"]["pair"]: (f["properties"]["length_m"] / 1000, f["properties"].get("kind"))
            for f in fc.get("features", []) if f["properties"].get("length_m") is not None}


class IndexUnavailable(Exception):
    pass


def _next_day(day: str) -> str:
    return (T.parse_day(day) + timedelta(days=1)).strftime("%Y%m%d")


def _slot_of_key(key: str) -> int:
    return (int(key[:2]) * 60 + int(key[2:4])) // SLOT_MIN


def _read_member(p) -> bytes:
    return gzip.decompress(p.read_bytes())


def sources(c: dict, product: str, day: str):
    """回傳 (route, {slot: (edition, 讀檔函式, 檔名)})。"""
    out = {}
    tp = tdcs.tar_path(c, product, day)
    if tp.exists():
        with tarfile.open(tp) as tf:
            for m in tf:
                if m.isfile() and m.name.endswith(".csv"):
                    data = tf.extractfile(m).read()
                    out[_slot_of_key(m.name.rsplit("_", 1)[1][:6])] = (T.REVISED, (lambda d=data: d), m.name)
        return "tar", out
    base = tdcs.pdir(c, product, day)
    for p in sorted((base / T.REALTIME).glob("*.csv.gz")):
        s = _slot_of_key(p.name.split("_")[3][:6]) - 1      # 即時版：檔名時間是區間結尾
        if s >= 0:
            out[s] = (T.REALTIME, (lambda p=p: _read_member(p)), p.name)
    nd = _next_day(day)
    p = tdcs.pdir(c, product, nd) / T.REALTIME / f"TDCS_{product}_{nd}_000000.csv.gz"
    if p.exists():
        out[SLOTS - 1] = (T.REALTIME, (lambda p=p: _read_member(p)), p.name)
    for p in sorted((base / T.REVISED).glob("*.csv.gz")):   # 更新版蓋過即時版
        out[_slot_of_key(p.name.split("_")[3][:6])] = (T.REVISED, (lambda p=p: _read_member(p)), p.name)
    return "folder", out


def read_day(c: dict, product: str, day: str) -> dict:
    route, src = sources(c, product, day)
    is_pair = product == "M05A"
    keys, recs = {}, []
    ts_mismatch = dup = rows = bad_rows = 0
    ed_count = {T.REVISED: 0, T.REALTIME: 0}
    for s in sorted(src):
        ed, reader, _name = src[s]
        ed_count[ed] += 1
        expect = (s if ed == T.REVISED else (s + 1) % SLOTS) * SLOT_MIN
        expect_hm = f"{expect // 60:02d}:{expect % 60:02d}"
        for row in csv.reader(io.StringIO(reader().decode("utf-8", "replace"))):
            try:
                if is_pair:
                    ts, a, b, vt, speed, vol = row
                    k, speed, vol = (a, b), int(speed), int(vol)
                else:
                    ts, gid, _direction, vt, vol = row
                    k, speed, vol = gid, 0, int(vol)
                vi = VT_INDEX[vt]
            except (ValueError, KeyError):
                bad_rows += 1
                continue
            rows += 1
            if ts[-5:] != expect_hm:
                ts_mismatch += 1
            ki = keys.setdefault(k, len(keys))
            recs.append((ki, vi, s, speed, vol))
    order = sorted(keys)
    remap = np.zeros(max(1, len(keys)), dtype=np.int64)
    for new, k in enumerate(order):
        remap[keys[k]] = new
    n = len(order)
    vol = np.full((n, V, SLOTS), VOL_MISSING, dtype=np.int64)
    spd = np.full((n, V, SLOTS), SPEED_MISSING, dtype=np.int64)
    st = {"route": route, "rows": rows, "bad_rows": bad_rows, "timestamp_mismatch_rows": ts_mismatch,
          "slots_revised": ed_count[T.REVISED], "slots_realtime": ed_count[T.REALTIME],
          "slots_missing": SLOTS - len(src),
          "slot_editions": "".join(("v" if src[s][0] == T.REVISED else "r") if s in src else "-" for s in range(SLOTS))}
    if recs:
        r = np.array(recs, dtype=np.int64)
        ki, vi, si, sp, vo = remap[r[:, 0]], r[:, 1], r[:, 2], r[:, 3], r[:, 4]
        flat = (ki * V + vi) * SLOTS + si
        dup = len(flat) - len(np.unique(flat))
        st["volume_over_max"] = int((vo > VOL_MAX).sum())
        vol[ki, vi, si] = np.minimum(vo, VOL_MAX)
        if is_pair:
            has = vo > 0
            st["zero_volume_rows"] = int((~has).sum())
            st["zero_volume_ratio"] = round(float((~has).mean()), 4)
            st["speed_zero_with_volume"] = int((has & (sp <= 0)).sum())
            st["speed_over_254"] = int((has & (sp > SPEED_MAX)).sum())
            st["speed_over_200"] = int((has & (sp > 200)).sum())
            st["speed_raw_max"] = int(sp.max())
            ok = has & (sp > 0)
            spd[ki[ok], vi[ok], si[ok]] = np.minimum(sp[ok], SPEED_MAX)
        part_v = vol[:, :ALL, :]
        present = part_v != VOL_MISSING
        tot = np.where(present, part_v, 0).sum(axis=1)
        vol[:, ALL, :] = np.where(present.any(axis=1), np.minimum(tot, VOL_MAX), VOL_MISSING)
        if is_pair:
            part_s = spd[:, :ALL, :]
            w = np.where(present & (part_s != SPEED_MISSING), part_v, 0)
            wsum = w.sum(axis=1)
            spd[:, ALL, :] = np.where(wsum > 0, np.floor((w * part_s).sum(axis=1) / np.maximum(wsum, 1) + 0.5), SPEED_MISSING)
    st["duplicate_rows"] = int(dup)
    return {"keys": order, "pairs": [f"{a}-{b}" for a, b in order] if is_pair else None,
            "volume": vol.astype("<u2"), "speed": spd.astype(np.uint8) if is_pair else None, "stats": st}


def build_day(c: dict, day: str, now: datetime | None = None, lengths: dict | None = None):
    """建一天，回傳 {"entry", "meta_bytes", "bin_bytes", "stem", "pairs", "speed_all"}；原始檔不足（< MIN_SLOTS 格）回 None。
    lengths＝{門架對: 線形長度 km}（None＝讀不到，entry 的 congested_km_h 為 None）；塞車量欄位只放 index entry，不進 meta
    （meta 檔名不含 meta 內容雜湊，R2 上 immutable，改了舊檔名不會更新）。"""
    now = now or T.now()
    m5, m3 = read_day(c, "M05A", day), read_day(c, "M03A", day)
    if min(SLOTS - m5["stats"]["slots_missing"], SLOTS - m3["stats"]["slots_missing"]) < MIN_SLOTS:
        return None
    arrays, blob, off = {}, io.BytesIO(), 0

    def add(name, arr, **desc):
        nonlocal off
        if off % arr.itemsize:
            pad = arr.itemsize - off % arr.itemsize
            blob.write(b"\0" * pad)
            off += pad
        b = arr.tobytes(order="C")
        blob.write(b)
        arrays[name] = {"dtype": str(arr.dtype.name), "endian": "little", "offset": off, "length": int(arr.size),
                        "shape": list(arr.shape), **desc}
        off += len(b)

    add("m05a_speed", m5["speed"] if m5["speed"] is not None else np.zeros((0, V, SLOTS), np.uint8),
        dims=["pair", "vehicle", "slot"], unit="km/h", missing=SPEED_MISSING, clip_max=SPEED_MAX,
        note="門架間各車種中位數車速；全部車種那格是各車種中位數的車量加權平均")
    add("m05a_volume", m5["volume"], dims=["pair", "vehicle", "slot"], unit="輛／5 分鐘", missing=VOL_MISSING,
        note="用來算車速的車輛數（通過起迄兩門架）；0 = 有資料、沒車")
    add("m03a_volume", m3["volume"], dims=["gantry", "vehicle", "slot"], unit="輛／5 分鐘", missing=VOL_MISSING,
        note="門架通過量；0 = 有資料、沒車")
    raw = blob.getvalue()
    s5, s3 = m5["stats"], m3["stats"]
    ident = json.dumps([m5["pairs"], m3["keys"], s5["slot_editions"], s3["slot_editions"]]).encode()
    h = hashlib.sha256(raw + ident).hexdigest()
    gz = gzip.compress(raw, 9, mtime=0)
    final = all(s["slots_realtime"] == 0 for s in (s5, s3))
    eds = {e for s in (s5, s3) for e, n in ((T.REVISED, s["slots_revised"]), (T.REALTIME, s["slots_realtime"])) if n}
    edition = T.REVISED if eds == {T.REVISED} else T.REALTIME if eds == {T.REALTIME} else "mixed"
    stem = f"{day}.{h[:12]}"
    meta = {
        "schema": SCHEMA, "date": f"{day[:4]}-{day[4:6]}-{day[6:]}", "timezone": "Asia/Taipei",
        "slot_minutes": SLOT_MIN, "slots": SLOTS, "slot_label": "interval_start",
        "provisional": not final, "edition": edition,
        "edition_note": "revised＝官方歸戶修正後的更新版（定稿）；realtime＝即時版（初步數字，約 3 天後被更新版取代）；mixed＝兩版混合",
        "attribution": T.ATTRIBUTION, "source_url": T.TDCS_URL + "/",
        "generated_at": now.isoformat(timespec="seconds"),
        "vehicles": [{"code": str(v), "label": VEHICLE_LABELS[v]} for v in VEHICLE_TYPES] + [{"code": "all", "label": "全部車種"}],
        "bin": {"path": f"days/{stem}.bin.gz", "compression": "gzip", "bytes": len(gz), "bytes_raw": len(raw),
                "sha256_raw": hashlib.sha256(raw).hexdigest()},
        "arrays": arrays, "pairs": m5["pairs"], "gantries": m3["keys"], "source": {"M05A": s5, "M03A": s3},
    }
    meta_bytes = json.dumps(meta, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    entry = {"date": meta["date"], "provisional": meta["provisional"], "edition": edition,
             "meta": f"days/{stem}.json", "bin": meta["bin"]["path"], "bin_bytes": len(gz),
             "pairs": len(m5["pairs"]), "gantries": len(m3["keys"]),
             "slots_missing": max(s5["slots_missing"], s3["slots_missing"])}
    speed_all = m5["speed"][:, ALL, :]
    entry.update(congestion_summary(speed_all, m5["pairs"], lengths))
    return {"entry": entry, "meta_bytes": meta_bytes, "bin_bytes": gz, "stem": stem, "pairs": m5["pairs"], "speed_all": speed_all}


# ---------- index 合併 ----------
def _better(local: dict, remote: dict) -> bool:
    """本機版是否該取代 R2 版。保守：定稿不被初步蓋；同等級時缺格較多的不取代。"""
    if remote["provisional"] != local["provisional"]:
        return remote["provisional"] and not local["provisional"]
    if not local["provisional"]:      # 兩邊都定稿：只在缺格嚴格較少時取代（保留 analytics 版）
        return local["slots_missing"] < remote["slots_missing"]
    return local["slots_missing"] <= remote["slots_missing"]


def merge_index(remote: dict | None, local_entries: list, now: datetime, network=None) -> dict:
    by_date = {d["date"]: d for d in (remote or {}).get("days", [])}
    for e in local_entries:
        old = by_date.get(e["date"])
        if old is None or _better(e, old):
            by_date[e["date"]] = e
    days = [by_date[k] for k in sorted(by_date)]
    missing = []
    if days:
        have = set(by_date)
        d = datetime.strptime(days[0]["date"], "%Y-%m-%d")
        end = datetime.strptime(days[-1]["date"], "%Y-%m-%d")
        while d <= end:
            if d.strftime("%Y-%m-%d") not in have:
                missing.append(d.strftime("%Y-%m-%d"))
            d += timedelta(days=1)
    r = remote or {}
    return {"schema": INDEX_SCHEMA, "updated_at": now.isoformat(timespec="seconds"),
            "attribution": T.ATTRIBUTION, "source_url": T.TDCS_URL + "/", "timezone": "Asia/Taipei",
            "slot_minutes": SLOT_MIN, "network": network if network is not None else r.get("network"),
            "first_date": days[0]["date"] if days else None, "last_date": days[-1]["date"] if days else None,
            "final_through": max((d["date"] for d in days if not d["provisional"]), default=None),
            "days": days, "missing_dates": missing,
            "missing_note": "來源沒有這幾天的檔（官方每日資料夾已輪掉、打包檔還沒出）或尚未回補"}


# ---------- R2 ----------
def r2_get_json(r2, bucket: str, key: str):
    """存在回 dict；NoSuchKey 回 None；其他錯誤丟 IndexUnavailable（不可把「讀不到」當「沒有」）。"""
    from botocore.exceptions import ClientError
    try:
        return json.loads(r2.get_object(Bucket=bucket, Key=key)["Body"].read())
    except ClientError as e:
        if e.response["Error"]["Code"] in ("NoSuchKey", "404", "NotFound"):
            return None
        raise IndexUnavailable(f"{key}: {redact_secrets(e)}") from e
    except Exception as e:  # noqa: BLE001
        raise IndexUnavailable(f"{key}: {redact_secrets(e)}") from e


def _put_immutable(r2, bucket, key, body, ctype) -> bool:
    if T.head_size(r2, bucket, key) is not None:
        return False
    r2.put_object(Bucket=bucket, Key=key, Body=body, ContentType=ctype,
                  CacheControl="public, max-age=31536000, immutable")   # .bin.gz 不加 ContentEncoding
    return True


def read_pairs_fc(r2, bucket, prefix, remote_net):
    """讀 R2 路網 pairs geojson → (fc 或 None, 警告或 None)。讀不到就說讀不到（不當作沒問題）。"""
    path = ((remote_net or {}).get("pairs") or {}).get("path")
    if not path:
        return None, "路網資訊讀不到（R2 index 沒有 network.pairs.path）"
    try:
        fc = r2_get_json(r2, bucket, prefix + path)
    except IndexUnavailable as e:
        return None, f"路網 pairs 檔讀取失敗：{redact_secrets(e)}"
    if fc is None:
        return None, f"路網 pairs 檔不存在：{path}"
    return fc, None


def network_warnings(r2, bucket, prefix, built: list, remote_net, pairs_fc=None) -> list:
    """當日 pairs 不在 R2 路網 pairs 檔裡 → 警告。pairs_fc 給 (fc, 警告) 時不重讀。"""
    fc, warn = pairs_fc if pairs_fc is not None else read_pairs_fc(r2, bucket, prefix, remote_net)
    if fc is None:
        return [warn]
    have = {f["properties"]["pair"] for f in fc["features"]}
    out = []
    for b in built:
        new = sorted(set(b["pairs"]) - have)
        if new:
            out.append(f"{b['entry']['date']} 有 {len(new)} 個門架對不在路網檔（例 {new[:3]}）")
    return out


def _needs_congestion(d: dict, lengths) -> bool:
    """欄位沒有（舊 R2 index、或只有舊版不分 cross 的欄位）、或上次長度讀不到（km_h 為 None）而這次讀得到、
    或上次有門架對缺線形長度（congested_slots_no_length > 0）而這次路網檔讀得到 → 要補（路網重建後補上長度的日子才會被修正）。"""
    if "congested_pair_slots_cross" not in d or lengths is None:
        return "congested_pair_slots_cross" not in d
    return d.get("congested_km_h") is None or (d.get("congested_slots_no_length") or 0) > 0


def enrich_congestion(idx: dict, built: list, lengths, r2, bucket: str, prefix: str) -> list:
    """合併後的 index 每一天都要有塞車量欄位：本機剛建的直接算；R2 既有（或本機沒重建）的從 R2 的 meta＋bin 回算，
    數值對應 index 實際指向的那個 bin。算不出來就保持原樣（不寫 0），回傳警告。"""
    by_meta = {b["entry"]["meta"]: b for b in built}
    warns = []
    for d in idx["days"]:
        if not _needs_congestion(d, lengths):
            continue
        try:
            b = by_meta.get(d["meta"])
            if b is not None:
                sp, pairs = b["speed_all"], b["pairs"]
            else:
                meta = r2_get_json(r2, bucket, prefix + d["meta"])
                raw = gzip.decompress(r2.get_object(Bucket=bucket, Key=prefix + d["bin"])["Body"].read())
                a = meta["arrays"]["m05a_speed"]
                sp = np.frombuffer(raw, np.uint8, a["length"], a["offset"]).reshape(a["shape"])[:, -1, :]
                pairs = meta["pairs"]
            d.update(congestion_summary(sp, pairs, lengths))
        except Exception as e:  # noqa: BLE001
            warns.append(f"{d['date']} 塞車量欄位算不出來（沿用原值）：{redact_secrets(e)}")
    return warns


def check_gantry_table(client, c: dict) -> str | None:
    """門架座標表內容和 VM 上一份不同 → 回警告字串；第一次只記錄。比內容雜湊，不比檔名。"""
    code, body, _ = client.get(T.GANTRY_TABLE_URL)
    if code != 200 or not body.lstrip(b"\xef\xbb\xbf").startswith("國道別".encode("utf-8")):
        return f"門架表下載異常（HTTP {code}，{len(body)} bytes）"
    h = hashlib.sha256(body).hexdigest()
    p = c["state"] / "gantry_table.sha256"
    old = p.read_text().strip() if p.exists() else None
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(h)
    return None if old in (None, h) else "門架座標表內容有變動（路網可能要在 analytics 重建）"


def run(c: dict, r2, st: dict, now: datetime, client=None, init: bool = False, dry_run: bool = False,
        days: list | None = None) -> dict:
    """建最近幾天的包、合併 index、發布。回傳摘要 dict（含 warnings）。"""
    bucket, prefix = os.environ.get("R2_BUCKET", ""), c["r2_prefix"]
    if days is None:
        days = [T.day_str(now - timedelta(days=i)) for i in range(c["lookback"], -1, -1)]
    built = []
    for day in days:
        if not (tdcs.pdir(c, "M05A", day).exists() or tdcs.tar_path(c, "M05A", day).exists()):
            continue
        if st["replay_published"].get(day, {}).get("final"):
            continue
        b = build_day(c, day, now)
        if b is None:
            log.info(f"{day}: 原始檔不足（兩個產品都要至少 {MIN_SLOTS} 格），略過")
            continue
        built.append(b)
    warnings = []
    if client is not None:
        w = check_gantry_table(client, c)
        if w:
            warnings.append(w)
    remote = r2_get_json(r2, bucket, prefix + "index.json")
    if remote is None and not init:
        raise IndexUnavailable("R2 上沒有 index.json；首次請先種子（見 README），或明確加 --init 才從空開始")
    net = None
    try:
        net = r2_get_json(r2, bucket, prefix + "network/network.json")
    except IndexUnavailable:
        pass
    idx = merge_index(remote, [b["entry"] for b in built], now, network=net)
    pairs_fc = read_pairs_fc(r2, bucket, prefix, idx.get("network"))
    warnings += network_warnings(r2, bucket, prefix, built, idx.get("network"), pairs_fc)
    lengths = pair_lengths(pairs_fc[0])
    cong_warnings = enrich_congestion(idx, built, lengths, r2, bucket, prefix)
    chosen = {d["meta"] for d in idx["days"]}
    uploaded = 0
    if not dry_run:
        for b in built:
            if b["entry"]["meta"] not in chosen:
                continue
            uploaded += _put_immutable(r2, bucket, prefix + b["entry"]["bin"], b["bin_bytes"], "application/gzip")
            uploaded += _put_immutable(r2, bucket, prefix + b["entry"]["meta"], b["meta_bytes"], "application/json")
        r2.put_object(Bucket=bucket, Key=prefix + "index.json", ContentType="application/json; charset=utf-8",
                      CacheControl="public, max-age=300",
                      Body=json.dumps(idx, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        for b in built:
            day = b["entry"]["date"].replace("-", "")
            # 定稿 = 沒有即時版格子，而且原始檔齊（M03A／M05A 每格都有更新版或官方確實沒有）。
            # 只看前者會把「抓到一半停手」的日子標成 final：之後不重建、又放行刪本機原始檔。
            complete = tdcs.day_final(c, day, ("M03A", "M05A"), st, now)
            st["replay_published"][day] = {"stem": b["stem"], "final": (not b["entry"]["provisional"]) and complete}
    for w in warnings:
        log.warning(f"NETWORK_STALE: {w}")
    for w in cong_warnings:
        log.warning(f"CONGESTION: {w}")
    warnings += cong_warnings
    return {"built": len(built), "uploaded_files": uploaded, "days_in_index": len(idx["days"]),
            "final_through": idx["final_through"], "warnings": warnings}
