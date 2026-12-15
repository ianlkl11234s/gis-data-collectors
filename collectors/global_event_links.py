"""Semantic links between assessed global-event candidates (gis-platform migration 580).

After the hourly candidate write succeeds, every newly assessed candidate with a
Traditional Chinese title is embedded once (OpenRouter google/gemini-embedding-001,
3072 dims). Two candidates are linked when

    cosine >= 0.87  AND  (share a country OR share a non-empty category)
                    AND  |observed_at_a - observed_at_b| <= 48 hours.

Vectors never go to Supabase. They live in a rolling 72-hour state file under the
collector data directory and, together with the links, in immutable per-run S3
objects (the permanent copy). Links go to Supabase through
``public.ingest_global_event_candidate_links`` in chunks of at most 100.

Every external step (embedding, S3, DB) is retried next round from durable state:
un-embedded candidates, un-uploaded artifacts and unsent links each survive on disk
until they succeed or age out of the 72-hour window. Nothing here may fail the
candidate write that already happened.
"""

from __future__ import annotations

from utils.redact import redact_secrets
import base64
import json
import logging
import math
import os
import re
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

import numpy as np

logger = logging.getLogger(__name__)
UTC = timezone.utc

EMBEDDING_MODEL = "google/gemini-embedding-001"
EMBEDDING_DIM = 3072
COSINE_THRESHOLD = 0.87
LINK_WINDOW_HOURS = 48.0
STATE_RETENTION_HOURS = 72
EMBED_BATCH_SIZE = 50
RPC_BATCH_SIZE = 100
# Catch-up bound after an outage: 10 embedding requests per round at most.
MAX_EMBED_PER_ROUND = 500
MAX_PENDING_LINKS = 50000
STATE_VERSION = 1
ARTIFACT_SCHEMA_VERSION = "global-events/semantic-links/v1"
S3_PREFIX = "global_events/archives/semantic_links"
CANDIDATE_ID_RE = re.compile(r"^cand_[a-f0-9]{24}$")
LINK_FIELDS = (
    "a",
    "b",
    "a_observed_at",
    "b_observed_at",
    "cosine",
    "model",
    "computed_at",
)
LINK_RULE = {
    "cosine_min": COSINE_THRESHOLD,
    "window_hours": LINK_WINDOW_HOURS,
    "constraint": "same_country_or_same_category",
    "text": "title_zh_tw\\nsummary_zh_tw\\nsource_headline (missing parts omitted)",
}


# ──────────────────────────────────────────────────────────────── pure helpers


def embedding_text(title: Any, summary: Any, headline: Any) -> str:
    """title + summary + English headline, one per line; missing parts omitted."""
    return "\n".join(
        part for part in (title, summary, headline) if isinstance(part, str) and part.strip()
    )


def parse_ts(value: Any) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("timestamp must be a non-empty ISO 8601 string")
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp must carry a timezone")
    return parsed


def link_node(record: dict[str, Any]) -> dict[str, Any] | None:
    """Eligible candidate display record -> embedding node, else None.

    Only ``assessment_status='assessed'`` with a non-blank ``title_zh_tw``.
    Countries are the FIPS codes of the record's public places (same source the
    frontend groups by); category must be non-empty to count as "same category".
    """
    if not isinstance(record, dict) or record.get("assessment_status") != "assessed":
        return None
    title = record.get("title_zh_tw")
    if not isinstance(title, str) or not title.strip():
        return None
    candidate_id = record.get("candidate_id")
    if not isinstance(candidate_id, str) or not CANDIDATE_ID_RE.fullmatch(candidate_id):
        return None
    observed_at = record.get("observed_at")
    try:
        parse_ts(observed_at)
    except (TypeError, ValueError):
        return None
    countries = sorted(
        {
            place["country_code"]
            for place in record.get("places") or []
            if isinstance(place, dict)
            and isinstance(place.get("country_code"), str)
            and place["country_code"].strip()
        }
    )
    category = record.get("category")
    return {
        "candidate_id": candidate_id,
        "observed_at": observed_at,
        "countries": countries,
        "category": category if isinstance(category, str) and category else None,
        "text": embedding_text(title, record.get("summary_zh_tw"), record.get("source_headline")),
    }


def compute_links(
    new_ids: Iterable[str],
    nodes: dict[str, dict[str, Any]],
    vectors: dict[str, np.ndarray],
    *,
    threshold: float = COSINE_THRESHOLD,
    window_hours: float = LINK_WINDOW_HOURS,
) -> list[tuple[str, str, float]]:
    """Links between each new node and every node with a vector (new ones included).

    Generic over the node id. Returns sorted, de-duplicated ``(a, b, cosine)`` with
    ``a < b``; a node never links to itself. Vectors are L2-normalised in float32
    (the same arithmetic as the offline GNEWS-10 experiment).
    """
    all_ids = sorted(i for i in nodes if i in vectors)
    position = {node_id: k for k, node_id in enumerate(all_ids)}
    new_idx = sorted({position[i] for i in new_ids if i in position})
    if not new_idx or len(all_ids) < 2:
        return []
    matrix = np.stack([np.asarray(vectors[i], dtype=np.float32) for i in all_ids])
    matrix = matrix / np.linalg.norm(matrix, axis=1, keepdims=True)
    sims = matrix[new_idx] @ matrix.T

    hours = np.array([parse_ts(nodes[i]["observed_at"]).timestamp() / 3600 for i in all_ids])
    close = np.abs(hours[new_idx][:, None] - hours[None, :]) <= window_hours

    cats = np.array([nodes[i].get("category") or "" for i in all_ids], dtype=object)
    same_cat = (cats[new_idx][:, None] == cats[None, :]) & (cats[new_idx][:, None] != "")

    codes = sorted({c for i in all_ids for c in nodes[i].get("countries") or []})
    if codes:
        code_pos = {c: k for k, c in enumerate(codes)}
        member = np.zeros((len(all_ids), len(codes)), dtype=np.float32)
        for k, node_id in enumerate(all_ids):
            for c in nodes[node_id].get("countries") or []:
                member[k, code_pos[c]] = 1
        same_country = (member[new_idx] @ member.T) > 0
    else:
        same_country = np.zeros_like(close)

    not_self = np.ones_like(close)
    for row, col in enumerate(new_idx):
        not_self[row, col] = False

    mask = (sims >= threshold) & close & (same_country | same_cat) & not_self
    out: dict[tuple[str, str], float] = {}
    for row, col in zip(*np.nonzero(mask)):
        x, y = all_ids[new_idx[row]], all_ids[col]
        pair = (x, y) if x < y else (y, x)
        out.setdefault(pair, float(sims[row, col]))
    return [(a, b, cos) for (a, b), cos in sorted(out.items())]


def link_payload(
    a: str, b: str, cosine: float, nodes: dict[str, dict[str, Any]], model: str, computed_at: str
) -> dict[str, Any]:
    """One migration-580 link: exactly 7 keys, canonical a < b."""
    if a > b:
        a, b = b, a
    payload = {
        "a": a,
        "b": b,
        "a_observed_at": nodes[a]["observed_at"],
        "b_observed_at": nodes[b]["observed_at"],
        "cosine": min(1.0, float(cosine)),
        "model": model,
        "computed_at": computed_at,
    }
    if not valid_link(payload):
        raise ValueError(f"invalid semantic link {a}–{b}")
    return payload


def valid_link(link: Any) -> bool:
    """Mirror of the RPC's per-item checks, so one bad link never rejects a chunk."""
    if not isinstance(link, dict) or set(link) != set(LINK_FIELDS):
        return False
    a, b = link["a"], link["b"]
    if not (isinstance(a, str) and isinstance(b, str)):
        return False
    if not (CANDIDATE_ID_RE.fullmatch(a) and CANDIDATE_ID_RE.fullmatch(b)) or a >= b:
        return False
    cosine = link["cosine"]
    if isinstance(cosine, bool) or not isinstance(cosine, (int, float)):
        return False
    if not math.isfinite(cosine) or not 0 < cosine <= 1.0:
        return False
    model = link["model"]
    if not isinstance(model, str) or not model.strip() or len(model) > 100:
        return False
    try:
        ta, tb = parse_ts(link["a_observed_at"]), parse_ts(link["b_observed_at"])
        parse_ts(link["computed_at"])
    except (TypeError, ValueError):
        return False
    return abs(ta - tb) <= timedelta(days=7)


def chunked(items: Sequence[Any], size: int) -> Iterable[Sequence[Any]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


# ──────────────────────────────────────────────────────────────── durable state


def empty_state(model: str) -> dict[str, Any]:
    return {"model": model, "nodes": {}, "vectors": {}, "pending_embed": [], "pending_links": []}


def load_state(path: Path, model: str) -> dict[str, Any]:
    """Rolling vector store + retry queues. Corrupt or foreign files start empty."""
    state = empty_state(model)
    if not path.exists():
        return state
    try:
        with np.load(path, allow_pickle=False) as data:
            meta = json.loads(str(data["meta"]))
            ids = [str(i) for i in data["ids"]]
            matrix = np.asarray(data["vectors"], dtype=np.float32)
    except Exception as exc:  # noqa: BLE001 - enrichment state is never fatal
        logger.warning("global_events semantic-links state unreadable, starting empty: %s", exc)
        return state
    if meta.get("version") != STATE_VERSION:
        logger.warning("global_events semantic-links state version mismatch, starting empty")
        return state
    state["pending_embed"] = [n for n in meta.get("pending_embed") or [] if isinstance(n, dict)]
    state["pending_links"] = [link for link in meta.get("pending_links") or [] if valid_link(link)]
    if meta.get("model") != model:
        # A different model is a different vector space; keep only the queues.
        logger.warning("global_events semantic-links model changed; dropping stored vectors")
        return state
    nodes = meta.get("nodes") or {}
    if matrix.ndim != 2 or matrix.shape[0] != len(ids):
        return state
    for k, node_id in enumerate(ids):
        if node_id in nodes:
            state["nodes"][node_id] = nodes[node_id]
            state["vectors"][node_id] = matrix[k]
    return state


def save_state(path: Path, state: dict[str, Any], now: datetime) -> None:
    ids = sorted(state["vectors"])
    matrix = (
        np.stack([state["vectors"][i] for i in ids]).astype(np.float32)
        if ids
        else np.zeros((0, EMBEDDING_DIM), dtype=np.float32)
    )
    meta = {
        "version": STATE_VERSION,
        "model": state["model"],
        "updated_at": now.isoformat(),
        "retention_hours": STATE_RETENTION_HOURS,
        "nodes": {i: state["nodes"][i] for i in ids},
        "pending_embed": state["pending_embed"],
        "pending_links": state["pending_links"],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(name)
    try:
        with os.fdopen(fd, "wb") as handle:
            np.savez(
                handle,
                ids=np.array(ids, dtype="U64"),
                vectors=matrix,
                meta=np.array(json.dumps(meta, ensure_ascii=False)),
            )
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def prune_state(state: dict[str, Any], now: datetime) -> dict[str, int]:
    """Drop everything observed more than 72 hours before ``now``."""
    cutoff = now - timedelta(hours=STATE_RETENTION_HOURS)

    def fresh(value: Any) -> bool:
        try:
            return parse_ts(value) >= cutoff
        except (TypeError, ValueError):
            return False

    stale = [i for i, node in state["nodes"].items() if not fresh(node.get("observed_at"))]
    for node_id in stale:
        state["nodes"].pop(node_id, None)
        state["vectors"].pop(node_id, None)
    before_embed = len(state["pending_embed"])
    state["pending_embed"] = [n for n in state["pending_embed"] if fresh(n.get("observed_at"))]
    before_links = len(state["pending_links"])
    links = [
        link
        for link in state["pending_links"]
        if fresh(max(link["a_observed_at"], link["b_observed_at"], key=lambda v: parse_ts(v)))
    ]
    if len(links) > MAX_PENDING_LINKS:
        links = links[-MAX_PENDING_LINKS:]
    state["pending_links"] = links
    return {
        "vectors": len(stale),
        "pending_embed": before_embed - len(state["pending_embed"]),
        "pending_links": before_links - len(links),
    }


def write_artifact(
    outbox_dir: Path,
    *,
    run_id: str,
    now: datetime,
    model: str,
    embedded: dict[str, dict[str, Any]],
    vectors: dict[str, np.ndarray],
    links: list[dict[str, Any]],
) -> Path:
    """Immutable per-run S3 payload: this round's new vectors and new links."""
    relative = Path(now.strftime("%Y/%m/%d")) / f"{now.strftime('%Y%m%dT%H%M%SZ')}_{run_id}.json"
    path = outbox_dir / relative
    body = {
        "schema_version": ARTIFACT_SCHEMA_VERSION,
        "run_id": run_id,
        "computed_at": now.isoformat(),
        "model": model,
        "dim": EMBEDDING_DIM,
        "vector_encoding": "float32 little-endian, base64, as returned (not normalised)",
        "rule": LINK_RULE,
        "vectors": [
            {
                **{k: embedded[i][k] for k in ("candidate_id", "observed_at", "countries", "category", "text")},
                "vector_f32le_b64": base64.b64encode(
                    np.asarray(vectors[i], dtype="<f4").tobytes()
                ).decode("ascii"),
            }
            for i in sorted(embedded)
        ],
        "links": links,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(body, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    return path


# ──────────────────────────────────────────────────────────────── one round


def run_semantic_links(
    records: list[dict[str, Any]],
    *,
    state_path: Path,
    outbox_dir: Path,
    embed_fn: Callable[[list[str]], list[list[float]]],
    write_fn: Callable[[list[dict[str, Any]]], Any] | None,
    upload_fn: Callable[[Path, str], bool] | None,
    run_id: str,
    now: datetime | None = None,
    model: str = EMBEDDING_MODEL,
    outbox_retention_days: int = 3,
) -> dict[str, Any]:
    """Embed new candidates, link them, archive to S3, send links. Never raises for
    provider/S3/DB failures: they are reported and retried next round."""
    now = now or datetime.now(UTC)
    computed_at = now.isoformat()
    cutoff = now - timedelta(hours=STATE_RETENTION_HOURS)
    state = load_state(state_path, model)
    pruned = prune_state(state, now)
    summary: dict[str, Any] = {"status": "ok", "model": model, "pruned": pruned}

    queued = {n.get("candidate_id") for n in state["pending_embed"]}
    ineligible = stale = already = newly_queued = 0
    for record in records or []:
        node = link_node(record)
        if node is None:
            ineligible += 1
            continue
        if node["candidate_id"] in state["nodes"] or node["candidate_id"] in queued:
            already += 1
            continue
        if parse_ts(node["observed_at"]) < cutoff:
            stale += 1
            continue
        state["pending_embed"].append(node)
        queued.add(node["candidate_id"])
        newly_queued += 1
    # 上游已推進 checkpoint、不會重送這些候選：外部請求（embedding／S3）之前先落地佇列，
    # 中途重啟或例外才有東西可重試。
    if newly_queued:
        save_state(state_path, state, now)
    summary.update({"ineligible": ineligible, "already_known": already, "too_old": stale})

    # Newest first, so an outage backlog never delays the current hour.
    todo = sorted(
        state["pending_embed"],
        key=lambda n: (parse_ts(n["observed_at"]), n["candidate_id"]),
        reverse=True,
    )[:MAX_EMBED_PER_ROUND]
    embedded: dict[str, dict[str, Any]] = {}
    new_vectors: dict[str, np.ndarray] = {}
    embed_error = None
    for chunk in chunked(todo, EMBED_BATCH_SIZE):
        try:
            result = embed_fn([n["text"] for n in chunk])
            if not isinstance(result, list) or len(result) != len(chunk):
                raise ValueError(f"expected {len(chunk)} vectors, got {len(result) if isinstance(result, list) else type(result).__name__}")
            arrays = [np.asarray(v, dtype=np.float32) for v in result]
            for vec in arrays:
                if vec.shape != (EMBEDDING_DIM,) or not np.all(np.isfinite(vec)) or not np.any(vec):
                    raise ValueError(f"embedding must be {EMBEDDING_DIM} finite non-zero floats")
        except Exception as exc:  # noqa: BLE001 - retried next round
            embed_error = redact_secrets(exc)[:300]
            logger.warning("global_events semantic-links embedding failed: %s", embed_error)
            break
        for node, vec in zip(chunk, arrays):
            embedded[node["candidate_id"]] = node
            new_vectors[node["candidate_id"]] = vec

    for node_id, node in embedded.items():
        state["nodes"][node_id] = {k: node[k] for k in ("observed_at", "countries", "category")}
        state["vectors"][node_id] = new_vectors[node_id]
    state["pending_embed"] = [n for n in state["pending_embed"] if n["candidate_id"] not in embedded]

    new_links = [
        link_payload(a, b, cos, state["nodes"], model, computed_at)
        for a, b, cos in compute_links(embedded, state["nodes"], state["vectors"])
    ]
    if new_links:
        merged = {(link["a"], link["b"]): link for link in state["pending_links"]}
        merged.update({(link["a"], link["b"]): link for link in new_links})
        # 不在這裡截斷：上限只用來限制「送不出去的積壓」，要等嘗試送出之後才套用。
        state["pending_links"] = list(merged.values())
    summary.update(
        {
            "embedded": len(embedded),
            "pending_embed": len(state["pending_embed"]),
            "embed_error": embed_error,
            "new_links": len(new_links),
            "stored_vectors": len(state["vectors"]),
        }
    )

    # Artifact before state: a crash in between re-embeds (cheap) instead of
    # losing the only permanent copy of these vectors.
    if embedded or new_links:
        write_artifact(
            outbox_dir,
            run_id=run_id,
            now=now,
            model=model,
            embedded=embedded,
            vectors=new_vectors,
            links=new_links,
        )
    save_state(state_path, state, now)

    uploaded = 0
    upload_error = None
    outbox = sorted(outbox_dir.rglob("*.json")) if outbox_dir.exists() else []
    if outbox and upload_fn is None:
        upload_error = "S3 unavailable"
    for path in outbox if upload_fn is not None else []:
        key = f"{S3_PREFIX}/{path.relative_to(outbox_dir).as_posix()}"
        if upload_fn(path, key):
            path.unlink(missing_ok=True)
            uploaded += 1
        else:
            upload_error = f"upload failed: {key}"
            break
    expired = 0
    expiry = now.timestamp() - max(1, outbox_retention_days) * 86400
    for path in outbox_dir.rglob("*.json") if outbox_dir.exists() else []:
        if path.stat().st_mtime < expiry:
            path.unlink(missing_ok=True)
            expired += 1
    if expired:
        logger.error("global_events semantic-links dropped %d un-uploaded S3 artifacts", expired)
    summary.update({"s3_uploaded": uploaded, "s3_error": upload_error, "s3_expired": expired})

    sent = 0
    write_error = None
    counts = {"inserted": 0, "updated": 0, "unchanged": 0}
    pending = state["pending_links"]
    if pending and write_fn is None:
        write_error = "supabase writer unavailable"
    elif pending:
        for chunk in chunked(pending, RPC_BATCH_SIZE):
            try:
                result = write_fn(list(chunk))
            except Exception as exc:  # noqa: BLE001 - retried next round
                write_error = redact_secrets(exc)[:300]
                logger.warning("global_events semantic-links DB write failed: %s", write_error)
                break
            sent += len(chunk)
            for key in counts:
                counts[key] += int((result or {}).get(key) or 0)
        state["pending_links"] = pending[sent:]
    # 送出之後才限制剩下的積壓（DB 故障時的記憶體／state 上限）。
    if len(state["pending_links"]) > MAX_PENDING_LINKS:
        dropped = len(state["pending_links"]) - MAX_PENDING_LINKS
        logger.error("global_events semantic-links dropped %d undeliverable pending links (cap %d)",
                     dropped, MAX_PENDING_LINKS)
        state["pending_links"] = state["pending_links"][-MAX_PENDING_LINKS:]
    if pending:
        save_state(state_path, state, now)
    summary.update(
        {
            "links_sent": sent,
            "db_counts": counts,
            "pending_links": len(state["pending_links"]),
            "db_error": write_error,
        }
    )
    if embed_error or upload_error or write_error:
        summary["status"] = "partial"
    return summary
