"""Semantic links (gis-platform migration 580): pure rules, durable state, flag gate.

All embeddings are fake vectors; nothing here touches the network, S3 or a DB.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

import config
from collectors import global_event_links as gl
from collectors.global_events import GlobalEventsCollector

UTC = timezone.utc
NOW = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
DIM = gl.EMBEDDING_DIM


def cid(n: int) -> str:
    return f"cand_{n:024x}"


def unit(*components: float) -> np.ndarray:
    vec = np.zeros(DIM, dtype=np.float32)
    vec[: len(components)] = components
    return vec


def vec_at_cos(cos: float) -> np.ndarray:
    """Unit vector whose cosine with e0 is ``cos``."""
    return unit(cos, float(np.sqrt(1 - cos * cos)))


def record(n, *, hours=0.0, title="標題", summary="摘要", headline="Headline",
           category="disaster", countries=("US",), status="assessed"):
    return {
        "candidate_id": cid(n),
        "observed_at": (NOW - timedelta(hours=hours)).isoformat(),
        "assessment_status": status,
        "title_zh_tw": title,
        "summary_zh_tw": summary,
        "source_headline": headline,
        "category": category,
        "places": [{"country_code": c, "name": c} for c in countries],
    }


def node(observed_hours=0.0, countries=("US",), category="disaster"):
    return {
        "observed_at": (NOW - timedelta(hours=observed_hours)).isoformat(),
        "countries": list(countries),
        "category": category,
    }


# ─────────────────────────────── text


def test_embedding_text_joins_three_parts_and_omits_missing():
    assert gl.embedding_text("標題", "摘要", "Headline") == "標題\n摘要\nHeadline"
    assert gl.embedding_text("標題", None, "Headline") == "標題\nHeadline"
    assert gl.embedding_text("標題", "  ", "") == "標題"


def test_link_node_only_assessed_with_title():
    assert gl.link_node(record(1, status="pending")) is None
    assert gl.link_node(record(1, title="")) is None
    assert gl.link_node(record(1, title="   ")) is None
    bad = record(1)
    bad["candidate_id"] = "candidate-group:x"
    assert gl.link_node(bad) is None
    got = gl.link_node(record(1, countries=("US", "CA", "US"), summary=None))
    assert got["countries"] == ["CA", "US"]
    assert got["text"] == "標題\nHeadline"
    assert gl.link_node(record(1, category=None))["category"] is None


# ─────────────────────────────── rule


def test_threshold_is_inclusive_at_087():
    nodes = {cid(1): node(), cid(2): node(), cid(3): node()}
    vectors = {cid(1): unit(1.0), cid(2): vec_at_cos(0.8705), cid(3): vec_at_cos(0.8695)}
    links = gl.compute_links([cid(1)], nodes, vectors)
    assert [(a, b) for a, b, _ in links] == [(cid(1), cid(2))]


def test_needs_same_country_or_same_category():
    nodes = {
        cid(1): node(countries=("US",), category="disaster"),
        cid(2): node(countries=("US",), category="policy"),      # same country
        cid(3): node(countries=("FR",), category="disaster"),    # same category
        cid(4): node(countries=("FR",), category="policy"),      # neither
        cid(5): node(countries=(), category=None),               # nothing to share
    }
    vectors = {k: unit(1.0) for k in nodes}
    pairs = {(a, b) for a, b, _ in gl.compute_links([cid(1)], nodes, vectors)}
    assert pairs == {(cid(1), cid(2)), (cid(1), cid(3))}


def test_null_category_never_counts_as_same_category():
    nodes = {cid(1): node(countries=("US",), category=None), cid(2): node(countries=("FR",), category=None)}
    vectors = {k: unit(1.0) for k in nodes}
    assert gl.compute_links([cid(1)], nodes, vectors) == []


def test_48_hour_window_is_inclusive():
    nodes = {cid(1): node(0), cid(2): node(48), cid(3): node(48 + 1 / 3600)}
    vectors = {k: unit(1.0) for k in nodes}
    pairs = {(a, b) for a, b, _ in gl.compute_links([cid(1)], nodes, vectors)}
    assert pairs == {(cid(1), cid(2))}


def test_no_self_link_sorted_pairs_and_dedup_between_new_nodes():
    nodes = {cid(9): node(), cid(3): node(), cid(5): node()}
    vectors = {k: unit(1.0) for k in nodes}
    links = gl.compute_links([cid(9), cid(3), cid(5)], nodes, vectors)
    assert [(a, b) for a, b, _ in links] == [(cid(3), cid(5)), (cid(3), cid(9)), (cid(5), cid(9))]
    assert all(a < b for a, b, _ in links)


def test_link_payload_has_exactly_seven_fields_and_swaps_times():
    nodes = {cid(1): node(5), cid(2): node(0)}
    link = gl.link_payload(cid(2), cid(1), 0.91, nodes, gl.EMBEDDING_MODEL, NOW.isoformat())
    assert set(link) == set(gl.LINK_FIELDS)
    assert (link["a"], link["b"]) == (cid(1), cid(2))
    assert link["a_observed_at"] == nodes[cid(1)]["observed_at"]
    assert link["b_observed_at"] == nodes[cid(2)]["observed_at"]
    assert isinstance(link["cosine"], float)


# ─────────────────────────────── one round


class Fakes:
    def __init__(self, vector_for=lambda text: unit(1.0)):
        self.vector_for = vector_for
        self.embed_calls: list[list[str]] = []
        self.write_calls: list[list[dict]] = []
        self.uploads: list[str] = []
        self.fail_embed = False
        self.fail_write = False

    def embed(self, texts):
        self.embed_calls.append(list(texts))
        if self.fail_embed:
            raise RuntimeError("provider down")
        return [self.vector_for(t).tolist() for t in texts]

    def write(self, chunk):
        if self.fail_write:
            raise RuntimeError("db down")
        self.write_calls.append(list(chunk))
        return {"inserted": len(chunk)}

    def upload(self, path, key):
        self.uploads.append(key)
        return True


def run_round(tmp_path: Path, records, fakes: Fakes, now=NOW):
    return gl.run_semantic_links(
        records,
        state_path=tmp_path / "state.npz",
        outbox_dir=tmp_path / "outbox",
        embed_fn=fakes.embed,
        write_fn=fakes.write,
        upload_fn=fakes.upload,
        run_id="run_test",
        now=now,
    )


def test_round_batches_embeddings_by_50_and_rpc_by_100(tmp_path):
    fakes = Fakes()
    records = [record(n, hours=n / 100) for n in range(1, 121)]  # 120 identical → 7,140 links
    summary = run_round(tmp_path, records, fakes)
    assert summary["status"] == "ok"
    assert [len(c) for c in fakes.embed_calls] == [50, 50, 20]
    assert summary["new_links"] == 120 * 119 // 2
    assert all(1 <= len(c) <= 100 for c in fakes.write_calls)
    sent = [link for chunk in fakes.write_calls for link in chunk]
    assert len(sent) == 7140
    assert len({(x["a"], x["b"]) for x in sent}) == 7140
    assert all(set(x) == set(gl.LINK_FIELDS) and x["a"] < x["b"] for x in sent)
    assert fakes.uploads and fakes.uploads[0].startswith("global_events/archives/semantic_links/2026/11/30/")
    assert not list((tmp_path / "outbox").rglob("*.json"))  # uploaded → removed


def test_known_candidates_are_not_re_embedded_and_link_to_stored(tmp_path):
    fakes = Fakes()
    run_round(tmp_path, [record(1), record(2, hours=1)], fakes)
    fakes.embed_calls.clear()
    fakes.write_calls.clear()
    summary = run_round(tmp_path, [record(1), record(3, hours=2)], fakes)
    assert fakes.embed_calls == [["標題\n摘要\nHeadline"]]  # only cid(3)
    assert summary["already_known"] == 1
    sent = {(x["a"], x["b"]) for chunk in fakes.write_calls for x in chunk}
    assert sent == {(cid(1), cid(3)), (cid(2), cid(3))}


def test_state_prunes_vectors_older_than_72_hours(tmp_path):
    fakes = Fakes()
    run_round(tmp_path, [record(1, hours=0), record(2, hours=60)], fakes)
    later = NOW + timedelta(hours=13)  # cid(2) is now 73h old
    summary = run_round(tmp_path, [], fakes, now=later)
    assert summary["pruned"]["vectors"] == 1
    state = gl.load_state(tmp_path / "state.npz", gl.EMBEDDING_MODEL)
    assert set(state["vectors"]) == {cid(1)}
    # a candidate already older than 72h is never embedded
    fakes.embed_calls.clear()
    summary = run_round(tmp_path, [record(7, hours=80)], fakes)
    assert summary["too_old"] == 1 and fakes.embed_calls == []


def test_embedding_failure_keeps_candidates_for_next_round(tmp_path):
    fakes = Fakes()
    fakes.fail_embed = True
    summary = run_round(tmp_path, [record(1), record(2)], fakes)
    assert summary["status"] == "partial" and summary["pending_embed"] == 2
    fakes.fail_embed = False
    summary = run_round(tmp_path, [], fakes)
    assert summary["embedded"] == 2 and summary["new_links"] == 1


def test_db_failure_keeps_links_and_resends_next_round(tmp_path):
    fakes = Fakes()
    fakes.fail_write = True
    summary = run_round(tmp_path, [record(1), record(2)], fakes)
    assert summary["pending_links"] == 1 and summary["db_error"]
    fakes.fail_write = False
    summary = run_round(tmp_path, [], fakes)
    assert summary["links_sent"] == 1 and summary["pending_links"] == 0
    assert fakes.write_calls[0][0]["a"] == cid(1)


def test_upload_failure_keeps_artifact_in_outbox(tmp_path):
    fakes = Fakes()
    fakes.upload = lambda path, key: False
    summary = run_round(tmp_path, [record(1), record(2)], fakes)
    assert summary["s3_error"]
    assert len(list((tmp_path / "outbox").rglob("*.json"))) == 1


def test_corrupt_state_is_not_fatal(tmp_path):
    (tmp_path / "state.npz").write_bytes(b"not a zip")
    summary = run_round(tmp_path, [record(1), record(2)], Fakes())
    assert summary["status"] == "ok" and summary["new_links"] == 1


# ─────────────────────────────── collector flag gate


def test_flag_off_never_calls_embedding_db_or_s3(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOCAL_DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED", False)
    collector = GlobalEventsCollector()

    def boom(*args, **kwargs):
        raise AssertionError("must not be called when the flag is off")

    monkeypatch.setattr(collector, "_request_embeddings", boom)
    monkeypatch.setattr(gl, "run_semantic_links", boom)
    assert collector._semantic_links_step({"_candidate_display_records": [record(1)]}) is None
    assert not collector.semantic_links_state_path.exists()


def test_flag_on_failure_never_raises(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOCAL_DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED", True)
    monkeypatch.setattr(config, "S3_BUCKET", None)
    collector = GlobalEventsCollector()

    def explode(*args, **kwargs):
        raise RuntimeError("unexpected")

    monkeypatch.setattr(gl, "run_semantic_links", explode)
    summary = collector._semantic_links_step({"_candidate_display_records": [record(1)]})
    assert summary["status"] == "error"
    assert collector._semantic_links_step({"error": "x"})["status"] == "skipped"


def test_collector_run_appends_semantic_summary_only_when_enabled(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOCAL_DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "GLOBAL_EVENTS_ENABLED", False)
    monkeypatch.setattr(config, "GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED", False)
    assert "semantic_links" not in GlobalEventsCollector().run()


def test_writer_rejects_oversized_or_malformed_batches():
    from storage.supabase_writer import SupabaseWriter

    writer = SupabaseWriter.__new__(SupabaseWriter)
    link = dict.fromkeys(gl.LINK_FIELDS, "x")
    with pytest.raises(ValueError):
        writer.ingest_global_event_candidate_links([link] * 101)
    with pytest.raises(ValueError):
        writer.ingest_global_event_candidate_links([{**link, "extra": 1}])
    with pytest.raises(ValueError):
        writer.ingest_global_event_candidate_links([])


# ─────────────────────────────── OpenRouter embeddings + real flag-on wiring


class FakeResponse:
    def __init__(self, status, body=None, headers=None):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = ""

    def json(self):
        return self._body

    def raise_for_status(self):
        import requests

        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}", response=self)


def embeddings_body(n, reverse=False, cost=0.0001):
    data = [{"index": i, "embedding": unit(1.0, float(i)).tolist()} for i in range(n)]
    return {"data": list(reversed(data)) if reverse else data,
            "usage": {"prompt_tokens": 10 * n, "cost": cost}}


@pytest.fixture
def collector(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOCAL_DATA_DIR", tmp_path)
    monkeypatch.setattr("collectors.global_events.time.sleep", lambda s: None)
    monkeypatch.setenv("OPENROUTER_API_KEY", "test-key")
    return GlobalEventsCollector()


def script_session(monkeypatch, collector, responses):
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs))
        return responses.pop(0)

    monkeypatch.setattr(collector._session, "post", post)
    return calls


def test_embeddings_retry_429_then_succeed_and_sort_by_index(monkeypatch, collector):
    calls = script_session(monkeypatch, collector, [
        FakeResponse(429, headers={"Retry-After": "1"}),
        FakeResponse(200, embeddings_body(3, reverse=True)),
    ])
    vectors = collector._request_embeddings(["a", "b", "c"])
    assert len(calls) == 2
    assert calls[0][0] == "https://openrouter.ai/api/v1/embeddings"
    assert calls[0][1]["json"] == {"model": gl.EMBEDDING_MODEL, "input": ["a", "b", "c"]}
    assert [v[1] for v in vectors] == [0.0, 1.0, 2.0]
    assert collector._semantic_usage["input_units"] == 30


def test_embeddings_retry_5xx_and_give_up_after_max_attempts(monkeypatch, collector):
    import requests

    script_session(monkeypatch, collector, [FakeResponse(503)] * 3)
    with pytest.raises(requests.HTTPError):
        collector._request_embeddings(["a"])


def test_embeddings_non_retryable_status_raises_once(monkeypatch, collector):
    import requests

    calls = script_session(monkeypatch, collector, [FakeResponse(401, {"error": {"message": "bad key"}})])
    with pytest.raises(requests.HTTPError):
        collector._request_embeddings(["a"])
    assert len(calls) == 1


def test_embeddings_count_mismatch_and_missing_key(monkeypatch, collector):
    script_session(monkeypatch, collector, [FakeResponse(200, embeddings_body(1))])
    with pytest.raises(ValueError):
        collector._request_embeddings(["a", "b"])
    monkeypatch.delenv("OPENROUTER_API_KEY")
    with pytest.raises(RuntimeError):
        collector._request_embeddings(["a"])


def test_flag_on_real_step_embeds_links_and_writes(monkeypatch, collector):
    monkeypatch.setattr(config, "GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED", True)
    monkeypatch.setattr(config, "S3_BUCKET", None)
    body = {"data": [{"index": i, "embedding": unit(1.0).tolist()} for i in range(2)],
            "usage": {"prompt_tokens": 20, "cost": 0.0002}}
    script_session(monkeypatch, collector, [FakeResponse(200, body)])

    class Writer:
        chunks = []

        def ingest_global_event_candidate_links(self, links):
            self.chunks.append(links)
            return {"inserted": len(links), "updated": 0, "unchanged": 0}

    collector.supabase_writer = Writer()
    now = datetime.now(UTC)
    records = [record(1), record(2, category="policy")]
    for r in records:
        r["observed_at"] = now.isoformat()
    summary = collector._semantic_links_step({"_candidate_display_records": records})
    assert summary["status"] == "partial"  # only because S3 is not configured
    assert summary["s3_error"] == "S3 unavailable"
    assert summary["embedded"] == 2 and summary["links_sent"] == 1
    assert summary["usage"]["cost_usd"] == pytest.approx(0.0002)
    assert Writer.chunks[0][0]["model"] == gl.EMBEDDING_MODEL
    assert collector.semantic_links_state_path.exists()
    assert list(collector.semantic_links_outbox_path.rglob("*.json"))  # waits for S3


# ─────────────────────────────── review 2026-12-01（#250）


class _Crash(BaseException):
    """模擬行程在外部請求中途被殺（不會被 except Exception 接住）。"""


def test_new_candidates_are_persisted_before_embedding_requests(tmp_path):
    fakes = Fakes()

    def die(texts):
        raise _Crash()

    fakes.embed = die
    with pytest.raises(_Crash):
        run_round(tmp_path, [record(1), record(2)], fakes)
    state = gl.load_state(tmp_path / "state.npz", gl.EMBEDDING_MODEL)
    assert {n["candidate_id"] for n in state["pending_embed"]} == {cid(1), cid(2)}
    # 重啟後下一輪（上游不再重送）仍會補嵌入
    fakes2 = Fakes()
    summary = run_round(tmp_path, [], fakes2)
    assert summary["embedded"] == 2 and summary["new_links"] == 1


def test_pending_link_cap_applies_after_delivery_not_before(tmp_path):
    fakes = Fakes()
    n = 318  # 318*317/2 = 50,403 > MAX_PENDING_LINKS
    records = [record(i, hours=i / 1000) for i in range(1, n + 1)]
    summary = run_round(tmp_path, records, fakes)
    assert summary["new_links"] == n * (n - 1) // 2 > gl.MAX_PENDING_LINKS
    sent = {(x["a"], x["b"]) for chunk in fakes.write_calls for x in chunk}
    assert len(sent) == summary["new_links"]
    assert summary["pending_links"] == 0 and summary["db_error"] is None


def test_pending_link_cap_still_bounds_backlog_when_db_is_down(tmp_path):
    fakes = Fakes()
    fakes.fail_write = True
    n = 318
    records = [record(i, hours=i / 1000) for i in range(1, n + 1)]
    summary = run_round(tmp_path, records, fakes)
    assert summary["db_error"] and summary["pending_links"] == gl.MAX_PENDING_LINKS
    state = gl.load_state(tmp_path / "state.npz", gl.EMBEDDING_MODEL)
    assert len(state["pending_links"]) == gl.MAX_PENDING_LINKS
