"""One-off backfill of global-event semantic links (migration 580) for the last N days.

The hourly collector only links candidates it saw after the flag went on
(2026-11-30 16:32Z). This tool links the older assessed candidates with the
same rule, reusing ``collectors/global_event_links`` unchanged.

It never writes the live 72h state file or the live outbox: it reads a private
copy of the state, keeps its own vectors under ``--work``, and uploads its own
S3 artifacts (``..._backfill_...json``). DB writes go through the existing
idempotent writer, so a rerun only reports ``unchanged``.

Three stages, run inside the collector container (``-w /app``, ``PYTHONPATH=/app``):

  plan   no API calls: candidate counts, vectors to compute, equivalence check
         of the DB-rebuilt nodes against the live state.
  embed  OpenRouter only. Probes one batch first and stops before the rest when
         the extrapolated cost exceeds ``--max-cost``; re-embeds a few
         state candidates to prove the text recipe; saves vectors to
         ``--work``; prints the link count. No DB/S3 writes.
  apply  fresh state copy, recompute links from saved vectors, upload S3
         artifacts, then write links to the DB. Refuses to start near the
         hourly run (UTC minute 28-44) unless ``--force``.

Links are computed with ``new_ids`` = backfill-embedded candidates only, so
pairs already inside the live state (written by the hourly run) are never
recomputed.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import config  # noqa: E402
from collectors import global_event_links as gel  # noqa: E402

UTC = timezone.utc
logger = logging.getLogger("backfill_global_event_links")

MAX_LINKS = 20000
EQUIVALENCE_SAMPLE = 8
HOURLY_BUSY_MINUTES = range(28, 45)

CANDIDATE_SQL = """
SELECT DISTINCT ON (candidate_id)
       candidate_id, observed_at, available_at, assessment_status,
       title_zh_tw, summary_zh_tw, source_headline, category, places
FROM intel.global_event_candidate_observations
WHERE observed_at >= %(start)s
  AND assessment_status = 'assessed'
ORDER BY candidate_id, available_at DESC
"""


def state_path() -> Path:
    return Path(config.LOCAL_DATA_DIR) / "global_events" / "semantic_links_state.npz"


def load_state_copy(work: Path) -> tuple[dict[str, Any], datetime]:
    """Copy the live state (atomic os.replace on the writer side) and read the copy."""
    copy = work / "state_copy.npz"
    shutil.copy2(state_path(), copy)
    with np.load(copy, allow_pickle=False) as data:
        meta = json.loads(str(data["meta"]))
    state = gel.load_state(copy, gel.EMBEDDING_MODEL)
    return state, gel.parse_ts(meta["updated_at"])


def fetch_records(writer, start: datetime) -> list[dict[str, Any]]:
    with writer.with_conn(timeout=60) as conn:
        with conn.cursor() as cur:
            cur.execute("BEGIN READ ONLY")
            try:
                cur.execute(CANDIDATE_SQL, {"start": start})
                cols = [d[0] for d in cur.description]
                rows = [dict(zip(cols, row)) for row in cur.fetchall()]
            finally:
                cur.execute("ROLLBACK")
    for row in rows:
        row["observed_at"] = row["observed_at"].astimezone(UTC).isoformat()
        if isinstance(row.get("places"), str):
            row["places"] = json.loads(row["places"])
    return rows


def classify(records, state, state_updated_at):
    """Split DB candidates into (nodes needing a vector, nodes already in state, skip counts)."""
    pending = {n.get("candidate_id") for n in state["pending_embed"]}
    todo: dict[str, dict[str, Any]] = {}
    known: dict[str, dict[str, Any]] = {}
    skips: Counter = Counter()
    for row in records:
        node = gel.link_node(row)
        if node is None:
            skips["ineligible"] += 1
            continue
        cid = node["candidate_id"]
        if cid in state["vectors"]:
            known[cid] = node
        elif cid in pending:
            skips["hourly_pending_embed"] += 1
        elif row["available_at"] > state_updated_at:
            skips["newer_than_state_next_hourly_round"] += 1
        else:
            todo[cid] = node
    return todo, known, skips


def equivalence(known, state) -> dict[str, Any]:
    """DB-rebuilt node metadata vs. what the hourly run stored for the same candidate."""
    diff: Counter = Counter()
    for cid, node in known.items():
        stored = state["nodes"][cid]
        if gel.parse_ts(stored["observed_at"]) != gel.parse_ts(node["observed_at"]):
            diff["observed_at"] += 1
        if sorted(stored.get("countries") or []) != node["countries"]:
            diff["countries"] += 1
        if (stored.get("category") or None) != node["category"]:
            diff["category"] += 1
    return {"compared": len(known), "mismatches": dict(diff)}


def load_vectors(work: Path) -> tuple[dict[str, np.ndarray], dict[str, dict[str, Any]]]:
    path = work / "backfill_vectors.npz"
    if not path.exists():
        return {}, {}
    with np.load(path, allow_pickle=False) as data:
        ids = [str(i) for i in data["ids"]]
        matrix = np.asarray(data["vectors"], dtype=np.float32)
        nodes = json.loads(str(data["nodes"]))
    return {cid: matrix[k] for k, cid in enumerate(ids)}, nodes


def save_vectors(work: Path, vectors, nodes) -> None:
    ids = sorted(vectors)
    matrix = (
        np.stack([vectors[i] for i in ids]).astype(np.float32)
        if ids
        else np.zeros((0, gel.EMBEDDING_DIM), dtype=np.float32)
    )
    tmp = work / "backfill_vectors.tmp.npz"
    np.savez(
        tmp,
        ids=np.array(ids, dtype="U64"),
        vectors=matrix,
        nodes=np.array(json.dumps({i: nodes[i] for i in ids}, ensure_ascii=False)),
    )
    tmp.replace(work / "backfill_vectors.npz")


def checked_vectors(result, expected: int) -> list[np.ndarray]:
    """Same acceptance rule as run_semantic_links; float32 right away (memory)."""
    if not isinstance(result, list) or len(result) != expected:
        raise ValueError(f"expected {expected} vectors")
    arrays = [np.asarray(v, dtype=np.float32) for v in result]
    for vec in arrays:
        if vec.shape != (gel.EMBEDDING_DIM,) or not np.all(np.isfinite(vec)) or not np.any(vec):
            raise ValueError(f"embedding must be {gel.EMBEDDING_DIM} finite non-zero floats")
    return arrays


def make_links(new_ids, state, back_nodes, back_vectors, computed_at):
    nodes = {cid: dict(n) for cid, n in state["nodes"].items()}
    vectors = dict(state["vectors"])
    for cid in new_ids:
        nodes[cid] = {k: back_nodes[cid][k] for k in ("observed_at", "countries", "category")}
        vectors[cid] = back_vectors[cid]
    triples = gel.compute_links(new_ids, nodes, vectors)
    links = [
        gel.link_payload(a, b, cos, nodes, gel.EMBEDDING_MODEL, computed_at)
        for a, b, cos in triples
    ]
    both_new = sum(1 for link in links if link["a"] in new_ids and link["b"] in new_ids)
    return links, {"links": len(links), "backfill_backfill": both_new,
                   "backfill_state": len(links) - both_new}


# ──────────────────────────────────────────────────────────────── stages


def stage_inputs(args, writer):
    work = Path(args.work)
    work.mkdir(parents=True, exist_ok=True)
    state, state_updated_at = load_state_copy(work)
    start = datetime.now(UTC) - timedelta(days=args.days)
    records = fetch_records(writer, start)
    todo, known, skips = classify(records, state, state_updated_at)
    return work, state, state_updated_at, start, records, todo, known, skips


def report_inputs(state, state_updated_at, start, records, todo, known, skips):
    chars = sum(len(n["text"]) for n in todo.values())
    return {
        "window_start": start.isoformat(),
        "state_updated_at": state_updated_at.isoformat(),
        "state_vectors": len(state["vectors"]),
        "db_assessed_candidates": len(records),
        "already_in_state": len(known),
        "to_embed": len(todo),
        "to_embed_chars": chars,
        "skipped": dict(skips),
        "equivalence": equivalence(known, state),
    }


def cmd_plan(args, writer):
    work, state, upd, start, records, todo, known, skips = stage_inputs(args, writer)
    print(json.dumps(report_inputs(state, upd, start, records, todo, known, skips), ensure_ascii=False, indent=2))


def cmd_embed(args, writer, collector):
    work, state, upd, start, records, todo, known, skips = stage_inputs(args, writer)
    summary = report_inputs(state, upd, start, records, todo, known, skips)
    if summary["equivalence"]["mismatches"]:
        summary["stop"] = "DB-rebuilt nodes differ from the hourly state"
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 2

    # Text recipe check: re-embed a few state candidates from DB text.
    sample = sorted(known)[:EQUIVALENCE_SAMPLE]
    if sample:
        vecs = checked_vectors(collector._request_embeddings([known[c]["text"] for c in sample]), len(sample))
        cos = []
        for cid, vec in zip(sample, vecs):
            ref = state["vectors"][cid]
            cos.append(float(vec @ ref / (np.linalg.norm(vec) * np.linalg.norm(ref))))
        summary["recipe_check_cosine_min"] = round(min(cos), 6)
        if min(cos) < 0.995:
            summary["stop"] = "re-embedded state candidates do not match stored vectors"
            print(json.dumps(summary, ensure_ascii=False, indent=2))
            return 2

    back_vectors, back_nodes = load_vectors(work)
    queue = sorted(
        (n for cid, n in todo.items() if cid not in back_vectors),
        key=lambda n: (gel.parse_ts(n["observed_at"]), n["candidate_id"]),
    )
    total_chars = sum(len(n["text"]) for n in queue)
    probed_chars = 0
    for k, chunk in enumerate(gel.chunked(queue, gel.EMBED_BATCH_SIZE)):
        arrays = checked_vectors(collector._request_embeddings([n["text"] for n in chunk]), len(chunk))
        for node, vec in zip(chunk, arrays):
            back_vectors[node["candidate_id"]] = vec
            back_nodes[node["candidate_id"]] = node
        probed_chars += sum(len(n["text"]) for n in chunk)
        if k == 0:
            spent = collector._semantic_usage["cost_usd"]
            estimate = spent * total_chars / max(1, probed_chars) if spent else None
            summary["cost_probe"] = {"usd_so_far": spent, "estimated_total_usd": estimate,
                                      "prompt_tokens_so_far": collector._semantic_usage["input_units"]}
            if estimate is None or estimate > args.max_cost:
                save_vectors(work, back_vectors, back_nodes)
                summary["stop"] = "cost estimate missing or above --max-cost"
                print(json.dumps(summary, ensure_ascii=False, indent=2))
                return 2
        if k % 10 == 9:
            save_vectors(work, back_vectors, back_nodes)
    save_vectors(work, back_vectors, back_nodes)

    new_ids = sorted(c for c in todo if c in back_vectors)
    links, counts = make_links(new_ids, state, back_nodes, back_vectors, datetime.now(UTC).isoformat())
    summary.update({"embedded_total": len(new_ids), "usage": dict(collector._semantic_usage),
                    "estimated_links": counts})
    if counts["links"] > MAX_LINKS:
        summary["stop"] = f"link count above {MAX_LINKS}; report before apply"
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def cmd_apply(args, writer):
    now = datetime.now(UTC)
    if now.minute in HOURLY_BUSY_MINUTES and not args.force:
        print(f"refusing: UTC minute {now.minute} overlaps the hourly global_events run")
        return 2
    work, state, upd, start, records, todo, known, skips = stage_inputs(args, writer)
    back_vectors, back_nodes = load_vectors(work)
    new_ids = sorted(c for c in todo if c in back_vectors)
    missing = sorted(c for c in todo if c not in back_vectors)
    if missing:
        print(json.dumps({"stop": "candidates without a saved vector; rerun embed", "missing": len(missing)}))
        return 2
    computed_at = now.isoformat()
    links, counts = make_links(new_ids, state, back_nodes, back_vectors, computed_at)
    if counts["links"] > MAX_LINKS and not args.allow_many_links:
        print(json.dumps({"stop": f"link count above {MAX_LINKS}", **counts}))
        return 2

    from storage.s3 import S3Storage

    s3 = S3Storage()
    outbox = work / "outbox"
    shutil.rmtree(outbox, ignore_errors=True)
    tag = now.strftime("%Y%m%dT%H%M%SZ")
    by_day: dict[str, list[str]] = {}
    for cid in new_ids:
        by_day.setdefault(gel.parse_ts(back_nodes[cid]["observed_at"]).strftime("%Y%m%d"), []).append(cid)
    parts = [(f"backfill_{tag}_vectors_obs{day}", ids, []) for day, ids in sorted(by_day.items())]
    parts.append((f"backfill_{tag}_links", [], links))
    uploaded = []
    for run_id, ids, part_links in parts:
        path = gel.write_artifact(
            outbox, run_id=run_id, now=now, model=gel.EMBEDDING_MODEL,
            embedded={c: back_nodes[c] for c in ids},
            vectors={c: back_vectors[c] for c in ids},
            links=part_links,
        )
        key = f"{gel.S3_PREFIX}/{path.relative_to(outbox).as_posix()}"
        head = s3.head(key) if s3.upload_file(path, key) else None
        if not head or head.get("ContentLength") != path.stat().st_size:
            print(json.dumps({"stop": "S3 upload not confirmed; DB untouched", "key": key}))
            return 2
        uploaded.append({"key": key, "bytes": path.stat().st_size, "vectors": len(ids), "links": len(part_links)})

    db = {"inserted": 0, "updated": 0, "unchanged": 0}
    sent = 0
    for chunk in gel.chunked(links, gel.RPC_BATCH_SIZE):
        result = writer.ingest_global_event_candidate_links(list(chunk))
        sent += len(chunk)
        for key in db:
            db[key] += int(result.get(key) or 0)
    print(json.dumps({
        "computed_at": computed_at, "backfill_vectors": len(new_ids), "skipped": dict(skips),
        **counts, "links_sent": sent, "db_counts": db, "s3": uploaded,
    }, ensure_ascii=False, indent=2))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("stage", choices=("plan", "embed", "apply"))
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--work", default="/tmp/gnews_links_backfill")
    parser.add_argument("--max-cost", type=float, default=1.0)
    parser.add_argument("--force", action="store_true", help="apply even near the hourly run")
    parser.add_argument("--allow-many-links", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.days <= 7:
        parser.error("--days must be 1..7 (the link RPC rejects endpoints more than 7 days apart)")
    logging.basicConfig(level=logging.WARNING)

    from collectors.base import get_supabase_writer

    writer = get_supabase_writer()
    if writer is None:
        print("supabase writer unavailable")
        return 2
    if args.stage == "plan":
        cmd_plan(args, writer)
        return 0
    if args.stage == "embed":
        from collectors.global_events import GlobalEventsCollector

        return cmd_embed(args, writer, GlobalEventsCollector())
    return cmd_apply(args, writer)


if __name__ == "__main__":
    sys.exit(main())
