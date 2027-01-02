"""Canonical GDELT global-events metadata collector.

Private Collector -> Qwen handoffs remain the immutable research input. After
that handoff succeeds, an allowlisted AI-candidate projection is written through
platform migration 397. This is not formal event/version publication; that
remains owned by the existing Publisher workflow. Disabled by default.

Only GKG metadata is retained: URL, title, source, themes, locations, people,
organisations and tone.  Article bodies are never downloaded or persisted.
"""

from __future__ import annotations

from utils.redact import redact_secrets
import hashlib
import html
import io
import json
import logging
import math
import os
import re
import tempfile
import time
import unicodedata
import uuid
import zipfile
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import requests

import config
from collectors import global_event_links
from collectors.base import BaseCollector

logger = logging.getLogger(__name__)
UTC = timezone.utc
SCHEMA_VERSION = "global-events/compact-candidate-batch/v2"
PROFILE_VERSION = "gdelt-gkg-story-candidates-v4"
EXTRACTOR_PROFILE_VERSION = "gdelt-gkg-document-shadow-v1"
CANDIDATE_ID_VERSION = "global-events/content-family-windows/v2"
PRODUCER_NAME = "gdelt_gkg_story_candidates"
SOURCE_INDEXES = {
    "standard": "https://data.gdeltproject.org/gdeltv2/masterfilelist.txt",
    "translation": "https://data.gdeltproject.org/gdeltv2/masterfilelist-translation.txt",
}
RECORD_ID_RE = re.compile(r"^\d{14}-[A-Za-z0-9]+$")
TITLE_RE = re.compile(r"<PAGE_TITLE>(.*?)</PAGE_TITLE>", re.I | re.S)
TRACKING_KEYS = {"fbclid", "gclid", "dclid", "ref", "referrer", "oc"}
IMPACT_PATTERNS = {
    "armed_conflict": re.compile(
        r"\b(?:airstrike|bombardment|drone strike|missile strike|invasion|ceasefire|military attack)\b",
        re.I,
    ),
    "state_trade_action": re.compile(
        r"\b(?:sanction|retaliatory tariff|trade war|tariff.{0,45}(?:goods|imports|exports))\b",
        re.I,
    ),
    "national_politics": re.compile(
        r"\b(?:coup|martial law|state of emergency|presidential election|general election|referendum|peace talks)\b",
        re.I,
    ),
    "major_disaster": re.compile(
        r"\b(?:earthquake|hurricane|typhoon|cyclone|volcanic eruption|landslide|major flood|wildfire|tsunami warning)\b",
        re.I,
    ),
    "public_health": re.compile(
        r"\b(?:outbreak|pandemic|epidemic|h5n1|bird flu|public health emergency)\b",
        re.I,
    ),
    "critical_infrastructure": re.compile(
        r"\b(?:cyber ?attack|nationwide blackout|shipping lane.{0,30}(?:blocked|closed))\b",
        re.I,
    ),
    "mass_casualty_or_disruption": re.compile(
        r"\b(?:[2-9]\d|[1-9]\d{2,}|dozens|hundreds|thousands)\s+(?:people\s+)?(?:killed|dead|missing|injured|evacuated|displaced)\b",
        re.I,
    ),
}
NOISE_PATTERNS = {
    "obituary": re.compile(
        r"\b(?:obituary|dies at \d+|died at \d+|tributes paid to)\b", re.I
    ),
    "entertainment_or_sports": re.compile(
        r"\b(?:album|box office|football match|tour de france|us open)\b", re.I
    ),
}
# Per-signal vetoes, not candidate-level drops: only the accidentally matched
# signal is discarded, so a headline keeping any other impact signal is still
# routed. Measured on 507 deduplicated production candidates (2026-09-03..04):
# 32 candidates lose every signal, 28 of them were judged drop_noise (88%).
# A `cyclone` rule was measured and deliberately rejected -- a forward-only
# lookahead cannot tell "after Cyclone Narelle" (real aftermath) from
# "Cyclone Opener" (a team name), and it cost more keep_core than it saved.
IMPACT_VETOES = {
    "national_politics": (
        # French/Spanish idiom: coup de chauffe / coup de coeur / coup de theatre.
        re.compile(r"\bcoup\s+(?:de|du|d[’'])", re.I),
        # English idiom: "scores a major coup", "a rare coup for the museum".
        re.compile(r"\b(?:major|big|great|real|rare)\s+coup\b", re.I),
        re.compile(r"\bscores?\s+(?:a\s+)?(?:major\s+)?coup\b", re.I),
    ),
    "armed_conflict": (
        re.compile(r"\bhome[- ]invasion\b", re.I),
        re.compile(
            r"\b(?:raccoon|privacy|ant|weed|plastic|tourist)\s+invasion\b", re.I
        ),
    ),
    "major_disaster": (
        re.compile(r"\b(?:political|cultural|financial|seismic)\s+earthquake\b", re.I),
        # RAF Typhoon is an aircraft, not a storm.
        re.compile(r"\btyphoon\s+(?:fighter|jet|aircraft|squadron)\b", re.I),
    ),
    "public_health": (
        re.compile(
            r"\b(?:cheating|loneliness|obesity|misinformation|violence|screen)"
            r"\s+epidemic\b",
            re.I,
        ),
    ),
}


def title_impact_signals(title: str) -> list[str]:
    """Impact signals a headline still holds after its per-signal vetoes."""
    return sorted(
        name
        for name, pattern in IMPACT_PATTERNS.items()
        if pattern.search(title)
        and not any(veto.search(title) for veto in IMPACT_VETOES.get(name, ()))
    )
OPENROUTER_MAX_ATTEMPTS = 3
OPENROUTER_RETRY_FALLBACK_SECONDS = 5.0
OPENROUTER_RETRY_CAP_SECONDS = 30.0
# Transient transport failures only. 4xx other than 408/429 are deterministic
# for an unchanged request body, so retrying them only burns the run budget.
RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504, 522, 524})
HTTP_MAX_ATTEMPTS = 3
HTTP_RETRY_BASE_SECONDS = 2.0
HTTP_RETRY_CAP_SECONDS = 30.0
# A chunk that keeps failing is split, then finally released with
# assessment_status=pending so one poisoned cohort cannot stall the queue.
STAGE1_CHUNK_RELEASE_ATTEMPTS = 4
# A single candidate the provider's content inspection refuses is recorded as
# ai_rejected (published pending + explicit reason) instead of failing the run.
# More rejections than this in one round smells like an account / provider
# policy change rather than a few sensitive headlines, so the round fails loudly.
STAGE1_REJECTION_FATAL_MIN = 5
# Contract (docs/GLOBAL_EVENTS_AI_UNASSESSED.md): a candidate that will never get
# an AI assessment is published as assessment_status=pending with one of these
# exact, plain sentences in reason_zh_tw. The sentences are stable constants that
# the frontend matches verbatim; provider names and error codes stay in logs and
# the private run manifest. With GLOBAL_EVENTS_ASSESSMENT_NOTE_ENABLED (only after
# gis-platform migration 566) the same state is also sent as assessment_note.
AI_UNASSESSED_REASONS_ZH_TW = {
    "provider_rejected": (
        "AI 未判讀：這則新聞沒有通過 AI 服務的自動內容審查，所以沒有 AI 判讀，之後也不會再判；"
        "不代表不重要。"
    ),
    "model_failed": (
        "AI 未判讀：多次嘗試都沒有取得有效的 AI 判讀，之後不會再判；不代表不重要。"
    ),
}
PENDING_QUEUE_VERSION = 2
STAGE1_PROMPT_VERSION = "global-events-stage1/v3.1"
# "Aerial firing" is people shooting into the air, usually to celebrate. The
# model has rendered it as 空襲 (air raid), so a headline that says only this may
# not come back as a bombardment.
CELEBRATORY_FIRE_RE = re.compile(
    r"\b(?:aerial|areal|celebratory)\s+(?:gun\s*)?(?:fire|firing|gunshots?|shots?|shooting)\b"
    r"|\b(?:fir(?:e|ed|ing)|shots?|shoot(?:ing)?)\s+(?:\w+\s+)?in(?:to)?\s+the\s+air\b",
    re.I,
)
BOMBARDMENT_RE = re.compile(
    r"\bair[\s-]*(?:strike|raid)|\bstrikes?\b|\bbomb|\bshell(?:ing|ed|s)\b"
    r"|\bmissile|\brockets?\b|\bdrones?\b|\bwarplane",
    re.I,
)
BOMBARDMENT_ZH_RE = re.compile("空襲|轟炸|[砲炮]擊")
# Sent only with the candidates that need it. Extra rules in the shared prompt
# cost model-selected locations on every candidate
# (docs/investigations/GLOBAL_EVENTS_PROMPT_V4_EVAL.md).
CELEBRATORY_FIRE_NOTE = (
    "aerial firing、celebratory gunfire 是對空鳴槍（民眾朝天開槍），不是空襲或砲擊；"
    "標題與摘要都照此翻譯。"
)


def is_celebratory_fire_only(documents: Iterable[dict[str, Any]]) -> bool:
    """The headlines report shots into the air and no actual bombardment."""
    titles = " ".join(document.get("title") or "" for document in documents)
    return bool(CELEBRATORY_FIRE_RE.search(titles)) and not BOMBARDMENT_RE.search(
        titles
    )
STAGE1_RUN_SCHEMA_VERSION = "global-events-stage1-shadow/v3"
TRADITIONALIZATION_POLICY_VERSION = "opencc-1.4.2-s2tw-single-pass-2026-09-03.1"


@dataclass(frozen=True)
class GKGArtifact:
    stream: str
    slot: str
    expected_bytes: int
    expected_md5: str
    url: str

    @property
    def source_id(self) -> str:
        return f"gdelt_gkg_{self.stream}"


class GKGIndexGap(RuntimeError):
    def __init__(self, message: str, completed: list[GKGArtifact]):
        super().__init__(message)
        self.completed = completed


class GKGArtifactUnavailable(RuntimeError):
    """An indexed artifact is temporarily unavailable (for example, 404)."""

    def __init__(self, artifact: GKGArtifact, status_code: int):
        super().__init__(
            f"{artifact.stream}:{artifact.slot} artifact unavailable (HTTP {status_code})"
        )
        self.artifact = artifact
        self.status_code = status_code


def canonical_json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def content_sha256(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def artifact_sha256(path: Path) -> str:
    """Hash the exact immutable JSON bytes handed to object storage."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def canonical_url(raw: str | None) -> str:
    raw = (raw or "").strip()
    if not raw:
        return ""
    try:
        parsed = urlsplit(raw)
        host = (parsed.hostname or "").lower().rstrip(".")
        if host.startswith("www."):
            host = host[4:]
        port = f":{parsed.port}" if parsed.port else ""
    except ValueError:
        return ""
    query = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if not k.lower().startswith("utm_") and k.lower() not in TRACKING_KEYS
    ]
    query.sort()
    return urlunsplit(
        (
            (
                "https"
                if parsed.scheme.lower() in {"http", "https"}
                else parsed.scheme.lower()
            ),
            host + port,
            parsed.path.rstrip("/") or "/",
            urlencode(query),
            "",
        )
    )


def source_domain(source: str, url: str) -> str:
    host = (urlsplit(url).hostname or source).lower().strip(".")
    return host[4:] if host.startswith("www.") else host


def story_title_fingerprint(title: str) -> str:
    cleaned = re.sub(r"^\s*world news\s*:\s*", "", title or "", flags=re.I)
    cleaned = re.sub(
        r"\s*(?:\||-|–|—)\s*(?:national news|national|news|world|region|xinhua)\s*$",
        "",
        cleaned,
        flags=re.I,
    )
    return " ".join(re.sub(r"[^\w]+", " ", html.unescape(cleaned)).casefold().split())


def _number(raw: str, integer: bool = False) -> float | int | None:
    try:
        return int(float(raw)) if integer else float(raw)
    except (TypeError, ValueError):
        return None


def parse_gkg_locations(raw: str) -> list[dict[str, Any]]:
    out = []
    for item in (raw or "").split(";"):
        if not item:
            continue
        parts = item.split("#") + [""] * 7
        out.append(
            {
                "location_type": _number(parts[0], True),
                "name": parts[1] or None,
                "country_code": parts[2] or None,
                "adm1_code": parts[3] or None,
                "latitude": _number(parts[4]),
                "longitude": _number(parts[5]),
                "feature_id": parts[6] or None,
            }
        )
    return out


# GDELT names the article's own publisher as often as its subject, so only the
# part of a headline before the first separator is searched for place names.
HEADLINE_SEPARATOR_RE = re.compile(r"\s+[|｜]\s*|\s+[-–—]\s+|\s+[·]\s+")
# Okina and the hyphen variants are marks *inside* a word, so folding them away
# makes GDELT's "Hawaii" match a publisher's "Hawaiʻi".
GAZETTEER_MARK_RE = re.compile("[ʻʼ‘­‐‑]")
# The possessive apostrophes are word *boundaries*: without this "Egypt's South
# Sinai" folds to "egypts" and stops matching the country "Egypt" entirely.
GAZETTEER_BOUNDARY_RE = re.compile("['’]")
GAZETTEER_MIN_NAME_LENGTH = 4
GAZETTEER_RETENTION_DAYS = 7
# Masthead words that GDELT also geocodes as settlements. Matching these turns
# "… | The Independent" into a location assertion about a town.
GAZETTEER_STOP_NAMES = frozenset(
    {
        "united",
        "news",
        "post",
        "times",
        "herald",
        "mail",
        "sun",
        "star",
        "mirror",
        "independent",
        "guardian",
        "observer",
        "tribune",
        "journal",
        "chronicle",
        "gazette",
        "record",
        "review",
        "press",
        "daily",
        "today",
        "world",
        "national",
        "republic",
        "union",
        "standard",
        "express",
        "advertiser",
        "bulletin",
        "courier",
        "dispatch",
        "sentinel",
        "telegraph",
        "reporter",
        "digital",
        "online",
        "media",
        "radio",
        "network",
        "channel",
        "weekly",
        "monthly",
        "magazine",
        "live",
        "wire",
        "watch",
        "voice",
        "call",
        "life",
        "home",
        "business",
        "eagle",
        "banner",
        "beacon",
        "leader",
        "argus",
        "enterprise",
        "advance",
        "age",
        "reformer",
    }
)
# GDELT location_type -> the public place kind the platform already allows.
# Types 2 and 5 are first-level administrative areas: they carry a country code
# but their coordinates are a state centroid, so they are only ever downgraded
# to their country's own representative point, never published as-is.
GKG_LOCATION_KINDS = {1: "country_center", 3: "city_center", 4: "city_center"}
GKG_ADMIN1_LOCATION_TYPES = frozenset({2, 5})


def gazetteer_key(name: str | None) -> str:
    """Fold a place name to the form used for headline matching."""
    if not isinstance(name, str):
        return ""
    folded = unicodedata.normalize("NFKD", name)
    folded = "".join(ch for ch in folded if not unicodedata.combining(ch))
    folded = GAZETTEER_BOUNDARY_RE.sub(" ", GAZETTEER_MARK_RE.sub("", folded))
    return " ".join(folded.casefold().split())


def _gazetteer_specificity(location_type: Any) -> int:
    if location_type in (3, 4):
        return 3
    if location_type in GKG_ADMIN1_LOCATION_TYPES:
        return 2
    if location_type == 1:
        return 1
    return 0


def gazetteer_entries_from_locations(
    locations: Iterable[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Derive headline-matchable entries from GDELT's own geocoding.

    Coordinates are never synthesised: every entry is a name/point pair GDELT
    itself published for some article in the same window.
    """
    entries: dict[str, dict[str, Any]] = {}
    for location in locations or []:
        specificity = _gazetteer_specificity(location.get("location_type"))
        if not specificity:
            continue
        longitude, latitude = location.get("longitude"), location.get("latitude")
        if not all(
            type(value) in (int, float) and math.isfinite(value)
            for value in (longitude, latitude)
        ):
            continue
        if not -180 <= longitude <= 180 or not -90 <= latitude <= 90:
            continue
        full_name = location.get("name")
        if not isinstance(full_name, str) or not full_name.strip():
            continue
        # "Osoyoos, British Columbia, Canada" is only ever written as "Osoyoos"
        # in a headline.
        short_name = full_name.split(",", 1)[0].strip()
        key = gazetteer_key(short_name)
        if (
            len(key) < GAZETTEER_MIN_NAME_LENGTH
            or key in GAZETTEER_STOP_NAMES
            or not any(ch.isalpha() for ch in key)
        ):
            continue
        entry = {
            "name": short_name,
            "full_name": full_name,
            "location_type": location["location_type"],
            "country_code": location.get("country_code"),
            "longitude": longitude,
            "latitude": latitude,
        }
        existing = entries.get(key)
        if existing is None or specificity > _gazetteer_specificity(
            existing["location_type"]
        ):
            entries[key] = entry
    return entries


def gazetteer_lookup(
    headline: str, gazetteer: dict[str, dict[str, Any]]
) -> tuple[str, dict[str, Any]] | None:
    """Longest place name the searchable part of a headline states verbatim."""
    if not headline or not gazetteer:
        return None
    searchable = HEADLINE_SEPARATOR_RE.split(headline, 1)[0]
    folded = gazetteer_key(searchable)
    if not folded:
        return None
    best: tuple[str, dict[str, Any]] | None = None
    for key, entry in gazetteer.items():
        if best is not None and len(key) <= len(best[0]):
            continue
        if re.search(rf"(?<![0-9a-z]){re.escape(key)}(?![0-9a-z])", folded):
            best = (key, entry)
    if best is None:
        return None
    # The basis must quote the publisher's own words, not GDELT's spelling.
    match = re.search(
        rf"(?<![0-9A-Za-z])({re.escape(best[1]['name'])})(?![0-9A-Za-z])",
        searchable,
        re.I,
    )
    return (match.group(1) if match else best[1]["name"]), best[1]


def _names(raw: str) -> list[str]:
    values, seen = [], set()
    for item in (raw or "").split(";"):
        value = item.split(",", 1)[0].strip()
        if value and value not in seen:
            values.append(value)
            seen.add(value)
    return values


def parse_gkg_tone(raw: str) -> dict[str, Any]:
    parts = (raw or "").split(",") + [""] * 7
    return {
        "tone": _number(parts[0]),
        "positive_score": _number(parts[1]),
        "negative_score": _number(parts[2]),
        "polarity": _number(parts[3]),
        "activity_reference_density": _number(parts[4]),
        "self_group_reference_density": _number(parts[5]),
        "word_count": _number(parts[6], True),
    }


def parse_gdelt_ts(raw: str, fallback: str) -> str:
    value = (raw or fallback).strip()[:14]
    try:
        return datetime.strptime(value, "%Y%m%d%H%M%S").replace(tzinfo=UTC).isoformat()
    except ValueError:
        return (
            datetime.strptime(fallback, "%Y%m%d%H%M%S").replace(tzinfo=UTC).isoformat()
        )


def parse_master_index(text: str, stream: str) -> list[GKGArtifact]:
    suffix = ".translation.gkg.csv.zip" if stream == "translation" else ".gkg.csv.zip"
    artifacts = []
    for line in text.splitlines():
        parts = line.split()
        if len(parts) != 3 or not parts[2].endswith(suffix):
            continue
        name = parts[2].rsplit("/", 1)[-1]
        slot = name[:14]
        if not slot.isdigit():
            continue
        try:
            size = int(parts[0])
        except ValueError:
            continue
        artifacts.append(
            GKGArtifact(
                stream,
                slot,
                size,
                parts[1].lower(),
                parts[2].replace("http://", "https://", 1),
            )
        )
    return sorted(artifacts, key=lambda item: item.slot)


def selected_artifact_manifest(
    artifacts: Iterable[GKGArtifact],
) -> list[dict[str, Any]]:
    """Return the stable lineage manifest for the files actually selected."""
    return [
        {
            "stream": artifact.stream,
            "slot": artifact.slot,
            "url": artifact.url,
            "expected_bytes": artifact.expected_bytes,
            "expected_md5": artifact.expected_md5,
        }
        for artifact in artifacts
    ]


def iter_logical_rows(lines: Iterable[str]) -> Iterable[list[str]]:
    current: list[str] | None = None
    for physical in lines:
        physical = physical.rstrip("\r\n")
        parts = physical.split("\t", 26)
        if len(parts) == 27 and RECORD_ID_RE.match(parts[0]):
            if current is not None:
                yield current
            current = parts
        elif current is not None:
            current[26] += "\n" + physical
    if current is not None:
        yield current


def parse_gkg_artifact(artifact: GKGArtifact, payload: bytes) -> list[dict[str, Any]]:
    records = []
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        members = [name for name in archive.namelist() if not name.endswith("/")]
        if len(members) != 1:
            raise ValueError(
                f"{artifact.stream}:{artifact.slot} ZIP must contain one member"
            )
        with archive.open(members[0]) as binary:
            text = io.TextIOWrapper(
                binary, encoding="utf-8", errors="replace", newline=""
            )
            for row in iter_logical_rows(text):
                if len(row) != 27:
                    continue
                title_match = TITLE_RE.search(row[26] or "")
                title = (
                    re.sub(r"\s+", " ", html.unescape(title_match.group(1))).strip()
                    if title_match
                    else ""
                )
                url = canonical_url(row[4])
                if not url or not title:
                    continue
                impact = title_impact_signals(title)
                noise = sorted(
                    name
                    for name, pattern in NOISE_PATTERNS.items()
                    if pattern.search(title)
                )
                records.append(
                    {
                        "source_id": artifact.source_id,
                        "source_stream": artifact.stream,
                        "source_name": row[3].strip() or source_domain(row[3], url),
                        "source_domain": source_domain(row[3], url),
                        "source_language": (
                            "en" if artifact.stream == "standard" else None
                        ),
                        "url": row[4].strip(),
                        "url_norm": url,
                        "title": title[:500],
                        "published_ts": parse_gdelt_ts(row[1], artifact.slot),
                        "gkg_record_id": row[0],
                        "gkg_slot": artifact.slot,
                        "gkg_themes": _names(row[7]),
                        "gkg_locations": parse_gkg_locations(row[9]),
                        "gkg_persons": _names(row[11]),
                        "gkg_organizations": _names(row[13]),
                        "gkg_tone": parse_gkg_tone(row[15]),
                        "impact_signals": impact,
                        "noise_signals": noise,
                    }
                )
    return records


# Shared people / organisations (GDELT GKG Persons / Organizations). Only rows
# that already carry a title-level impact signal can be routed, so only those
# rows are counted; each group keeps a bounded counter (HOST-1: no full arrays
# retained per parsed document during catch-up rounds).
ENTITY_NAMES_PER_ROW = 5
ENTITY_COUNTER_CAP = 20
ENTITIES_PER_CANDIDATE = 5
ENTITY_NAME_MAX = 120


def add_group_entities(group: dict[str, Any], row: dict[str, Any]) -> None:
    if not row.get("impact_signals"):
        return
    counts = group.setdefault("entity_counts", {})
    for kind, field in (("person", "gkg_persons"), ("org", "gkg_organizations")):
        for name in (row.get(field) or [])[:ENTITY_NAMES_PER_ROW]:
            name = name.strip()
            if not name or len(name) > ENTITY_NAME_MAX:
                continue
            key = (kind, name)
            counts[key] = counts.get(key, 0) + 1
    if len(counts) > ENTITY_COUNTER_CAP * 2:
        keep = sorted(counts.items(), key=lambda item: (-item[1], item[0]))[
            :ENTITY_COUNTER_CAP
        ]
        group["entity_counts"] = dict(keep)


def group_entities(group: dict[str, Any]) -> list[dict[str, str]]:
    """Top shared names, most-mentioned first; deterministic for replay."""
    ranked = sorted(
        (group.get("entity_counts") or {}).items(),
        key=lambda item: (-item[1], item[0]),
    )
    return [
        {"kind": kind, "name": name}
        for (kind, name), _count in ranked[:ENTITIES_PER_CANDIDATE]
    ]


def _candidate_id(fingerprint: str, first_slot: str, last_slot: str) -> str:
    identity = {
        "candidate_id_version": CANDIDATE_ID_VERSION,
        "content_families": [
            {
                "fingerprint": fingerprint,
                "first_slot": first_slot,
                "last_slot": last_slot,
            }
        ],
    }
    return f"cand_{content_sha256(identity)[:24]}"


def build_compact_batch(
    groups: list[dict[str, Any]],
    *,
    source_manifest_sha256: str,
    source_registry_sha256: str | None,
    producer_git_commit: str,
) -> dict[str, Any]:
    if not re.fullmatch(r"[a-f0-9]{64}", source_manifest_sha256):
        raise ValueError(
            "source_manifest_sha256 must be a 64-character lower-case SHA-256"
        )
    if source_registry_sha256 is not None and not re.fullmatch(
        r"[a-f0-9]{64}", source_registry_sha256
    ):
        raise ValueError(
            "source_registry_sha256 must be a 64-character lower-case SHA-256"
        )
    if not re.fullmatch(r"[a-f0-9]{40}", producer_git_commit):
        raise ValueError(
            "production handoff requires a full 40-character producer Git SHA"
        )
    selected = []
    for rank, group in enumerate(
        sorted(
            groups,
            key=lambda item: (
                group_signal_priority(item["impact_signals"]),
                len(item["domains"]),
                item["fingerprint"],
            ),
            reverse=True,
        ),
        1,
    ):
        representatives = []
        location_evidence = []
        seen_representatives = set()
        for row in group["rows"]:
            key = (row["title"], row["url"], row["source_domain"])
            if key in seen_representatives:
                continue
            seen_representatives.add(key)
            representatives.append(
                {
                    "title": row["title"],
                    "url": row["url"],
                    "source_domain": row["source_domain"],
                    "selection_reason": "content_family_representative",
                }
            )
            for location in row.get("gkg_locations", []):
                evidence = {
                    **location,
                    "country_code_scheme": "fips10",
                    "source_url": row["url"],
                    "source_kind": "gdelt_metadata_mention",
                }
                for coordinate, bound in (("latitude", 90), ("longitude", 180)):
                    value = evidence[coordinate]
                    if (
                        type(value) not in (int, float)
                        or not math.isfinite(value)
                        or not -bound <= value <= bound
                    ):
                        evidence[coordinate] = None
                evidence["evidence_id"] = f"loc_{content_sha256(evidence)[:24]}"
                if evidence not in location_evidence and len(location_evidence) < 30:
                    location_evidence.append(evidence)
            if len(representatives) == 5:
                break
        selected.append(
            {
                "candidate_id": _candidate_id(
                    group["fingerprint"], group["first_slot"], group["last_slot"]
                ),
                "routing_rank": rank,
                "rule_tier": (
                    "A_candidate" if len(group["domains"]) >= 5 else "B_broad_signal"
                ),
                "possible_relation_group": None,
                "observation_window": {
                    "first_slot": group["first_slot"],
                    "last_slot": group["last_slot"],
                },
                "coverage": {
                    "content_families": 1,
                    "documents": group["documents"],
                    "raw_domains": len(group["domains"]),
                    "confirmed_editorial_groups": 0,
                    "known_editorial_groups": 0,
                    "unknown_source_groups": len(group["domains"]),
                    "distributor_groups": 0,
                },
                "routing_evidence": {
                    "streams": sorted(group["streams"]),
                    "categories": sorted(group["categories"]),
                    "impact_signals": sorted(group["impact_signals"]),
                    "noise_signals": sorted(group["noise_signals"]),
                },
                "representative_documents": representatives,
                # These are mentions, not confirmed occurrence coordinates.
                "location_evidence": location_evidence,
                # Display/linking metadata only; never part of the model prompt.
                "entities": group_entities(group),
            }
        )
    slots = [
        slot
        for group in selected
        for slot in (
            group["observation_window"]["first_slot"],
            group["observation_window"]["last_slot"],
        )
    ]
    payload = {
        "producer": {
            "name": PRODUCER_NAME,
            "profile_version": PROFILE_VERSION,
            "extractor_profile_version": EXTRACTOR_PROFILE_VERSION,
            "candidate_id_version": CANDIDATE_ID_VERSION,
            "git_commit": producer_git_commit,
        },
        "observation_window": {
            "first_slot": min(slots) if slots else None,
            "last_slot": max(slots) if slots else None,
        },
        "source_manifest_sha256": source_manifest_sha256,
        "source_registry_sha256": source_registry_sha256,
        "candidate_count": len(selected),
        "candidates": selected,
    }
    digest = content_sha256({"schema_version": SCHEMA_VERSION, "payload": payload})
    return {
        "schema_version": SCHEMA_VERSION,
        "batch_id": f"batch_{digest[:24]}",
        "content_sha256": digest,
        "payload": payload,
    }


def candidate_batch_slice(
    batch: dict[str, Any], candidates: list[dict[str, Any]]
) -> dict[str, Any]:
    """Keep the existing compact contract while draining a source window."""
    selected = [
        {**candidate, "routing_rank": rank}
        for rank, candidate in enumerate(candidates, 1)
    ]
    slots = [
        slot
        for candidate in selected
        for slot in candidate["observation_window"].values()
    ]
    payload = {
        **batch["payload"],
        "candidates": selected,
        "candidate_count": len(selected),
        "observation_window": {
            "first_slot": min(slots) if slots else None,
            "last_slot": max(slots) if slots else None,
        },
    }
    digest = content_sha256({"schema_version": SCHEMA_VERSION, "payload": payload})
    return {
        "schema_version": SCHEMA_VERSION,
        "batch_id": f"batch_{digest[:24]}",
        "content_sha256": digest,
        "payload": payload,
    }


# GDELT country codes are FIPS 10-4, which disagrees with ISO 3166 on the two
# Congos: FIPS "CF" is the Republic of the Congo (ISO CG, Brazzaville) and FIPS
# "CG" is the Democratic Republic of the Congo (ISO CD, Kinshasa). A headline
# that only says "Congo" is geocoded by GDELT as the country-level point
# ``1#Congo#CF`` (about 15E, 1S) even when the article is about the DRC, so a
# DRC Ebola story was published as "CF · Congo". When the same candidate also
# carries FIPS CG evidence, that bare country-level CF point is the ambiguous
# reading and is dropped; CF cities (Brazzaville, Pointe-Noire, …) and
# candidates with no CG evidence at all are left exactly as GDELT gave them.
FIPS_REPUBLIC_OF_CONGO = "CF"  # ISO 3166 CG
FIPS_DR_CONGO = "CG"  # ISO 3166 CD


def is_bare_congo_country(location: dict[str, Any]) -> bool:
    """GDELT's country-level FIPS CF point named just "Congo"."""
    name = location.get("name")
    return (
        location.get("location_type") == 1
        and location.get("country_code") == FIPS_REPUBLIC_OF_CONGO
        and isinstance(name, str)
        and name.strip().casefold() == "congo"
    )


def has_dr_congo_evidence(location_evidence: Iterable[dict[str, Any]]) -> bool:
    return any(
        evidence.get("country_code") == FIPS_DR_CONGO
        for evidence in location_evidence or []
    )


def ambiguous_congo_evidence_ids(
    location_evidence: Iterable[dict[str, Any]],
) -> set[str]:
    """Evidence ids of bare "Congo" (FIPS CF) country points to drop.

    Only non-empty when the same candidate also has FIPS CG (DRC) evidence.
    """
    location_evidence = list(location_evidence or [])
    if not has_dr_congo_evidence(location_evidence):
        return set()
    return {
        evidence["evidence_id"]
        for evidence in location_evidence
        if is_bare_congo_country(evidence)
    }


def batch_country_anchors(batch: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Country representative points GDELT published anywhere in this batch.

    A candidate that is still unlocated after the metadata fallback by
    definition has no usable country evidence of its own, so an ADM1-only
    mention can only be downgraded against a batch-wide anchor.
    """
    anchors: dict[str, dict[str, Any]] = {}
    for candidate in batch["payload"]["candidates"]:
        for evidence in candidate.get("location_evidence", []):
            if evidence.get("location_type") != 1:
                continue
            country_code = evidence.get("country_code")
            name = evidence.get("name")
            longitude, latitude = evidence.get("longitude"), evidence.get("latitude")
            if not country_code or not isinstance(name, str) or not name.strip():
                continue
            if not all(
                type(value) in (int, float) and math.isfinite(value)
                for value in (longitude, latitude)
            ):
                continue
            if not -180 <= longitude <= 180 or not -90 <= latitude <= 90:
                continue
            existing = anchors.get(country_code)
            # Lowest evidence_id wins so the same batch always anchors alike.
            if existing is None or evidence["evidence_id"] < existing["evidence_id"]:
                anchors[country_code] = {
                    "evidence_id": evidence["evidence_id"],
                    "name": name,
                    "longitude": longitude,
                    "latitude": latitude,
                }
    return anchors


def headline_place_evidence_ids(
    location_evidence: Iterable[dict[str, Any]], documents: list[dict[str, Any]]
) -> set[str]:
    """Places to keep when a headline names its city; empty when it names none.

    GDELT geocodes every place-like string in an article body, including
    people's names and districts that exist elsewhere. Another country the
    headline names stays too; the city's own country would only repeat it.
    """
    headlines = {
        document["url"]: gazetteer_key(
            HEADLINE_SEPARATOR_RE.split(document.get("title") or "", 1)[0]
        )
        for document in documents
    }
    matched: dict[str, tuple[str, dict[str, Any]]] = {}
    for evidence in location_evidence:
        if evidence.get("location_type") not in GKG_LOCATION_KINDS:
            continue
        key = gazetteer_key(str(evidence.get("name") or "").split(",", 1)[0])
        if len(key) < GAZETTEER_MIN_NAME_LENGTH or key in GAZETTEER_STOP_NAMES:
            continue
        if re.search(
            rf"(?<![0-9a-z]){re.escape(key)}(?![0-9a-z])",
            headlines.get(evidence["source_url"], ""),
        ):
            matched[evidence["evidence_id"]] = (key, evidence)
    # "York" inside a headline's "New York" is not a second city.
    names = {key for key, _ in matched.values()}
    kept = {
        evidence_id: evidence
        for evidence_id, (key, evidence) in matched.items()
        if not any(key != other and key in other for other in names)
    }
    city_countries = {
        evidence.get("country_code")
        for evidence in kept.values()
        if evidence["location_type"] != 1
    }
    if not city_countries:
        return set()
    return {
        evidence_id
        for evidence_id, evidence in kept.items()
        if evidence["location_type"] != 1
        or evidence.get("country_code") not in city_countries
    }


def headline_gazetteer_places(
    documents: list[dict[str, Any]],
    source_urls: list[str],
    gazetteer: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """Last resort for candidates GDELT never geocoded at all.

    Both the name and its coordinates come from GDELT's own geocoding of some
    other article; only the decision that this headline states that name is
    ours, and ``evidence_basis`` quotes the headline itself wherever its
    spelling allows, falling back to GDELT's spelling when the publisher used
    diacritics GDELT does not. Migration 399 allowlists this ``source_kind``
    for exactly this, and forbids it from ever claiming ``event_point``.
    """
    for document in documents:
        if document["url"] not in source_urls:
            continue
        found = gazetteer_lookup(document.get("title") or "", gazetteer)
        if found is None:
            continue
        matched, entry = found
        kind = GKG_LOCATION_KINDS.get(entry["location_type"])
        if kind is None:
            # ADM1-only entries carry a state centroid; downgrading them needs
            # a country anchor this path does not have.
            continue
        identity = (
            kind,
            entry.get("country_code"),
            entry["name"],
            entry["longitude"],
            entry["latitude"],
        )
        url = document["url"]
        # The platform's lineage grammar reserves '#' as the URL/basis
        # separator, so a URL already containing one uses the opaque form.
        lineage = (
            f"{kind}:{url}#{matched}"
            if "#" not in url
            else f"{kind}:gdelt:headline_{content_sha256(identity)[:24]}"
        )
        return [
            {
                "place_key": f"place_{content_sha256(identity)[:24]}",
                "name": entry["name"],
                "country_code": entry.get("country_code"),
                "country_code_scheme": "fips10",
                "location_kind": kind,
                "longitude": entry["longitude"],
                "latitude": entry["latitude"],
                "evidence_url": url,
                "location_lineage": lineage,
                "evidence_basis": (
                    "依標題地名比對取得的代表位置，未確認為精確發生地："
                    f"{matched}"
                ),
                "source_kind": "headline_gazetteer",
            }
        ]
    return []


def candidate_display_records(
    batch: dict[str, Any],
    stage1: dict[str, Any],
    assessed_at: str,
    assessment_times: dict[str, str] | None = None,
    gazetteer: dict[str, dict[str, Any]] | None = None,
    unassessed: dict[str, str] | None = None,
    send_assessment_note: bool = False,
) -> list[dict[str, Any]]:
    """Explicit public allowlist: AI assessments never become formal publications."""
    assessments = {item["candidate_id"]: item for item in stage1["assessments"]}
    country_anchors = batch_country_anchors(batch)
    records = []
    for candidate in batch["payload"]["candidates"]:
        documents = candidate["representative_documents"]
        # Never truncate a URL into a different document. Oversized URLs and
        # the full model response remain in the immutable private handoff;
        # an all-oversized candidate is visible as unlocated/pending publicly.
        source_urls = list(
            dict.fromkeys(
                document["url"]
                for document in documents
                if len(document["url"]) <= 8192
            )
        )
        assessment = (
            assessments.get(candidate["candidate_id"], {}) if source_urls else {}
        )
        evidence_by_id = {
            item["evidence_id"]: item for item in candidate.get("location_evidence", [])
        }
        # Checked for both model-selected and fallback evidence, so a model
        # that picked only the bare "Congo" point falls through to the
        # metadata fallback (which then carries the DRC evidence).
        ambiguous_congo_ids = ambiguous_congo_evidence_ids(evidence_by_id.values())
        headline_place_ids = headline_place_evidence_ids(
            evidence_by_id.values(), documents
        )
        places = []
        seen_places = set()
        selected_place_found = False
        location_selections = [
            (selection, False)
            for selection in assessment.get("location_evidence_ids", [])
        ] + [
            (
                {
                    "evidence_id": evidence_id,
                    "basis": "來源新聞的地理提及，僅供概略定位；未確認為精確發生地。",
                },
                True,
            )
            for evidence_id in evidence_by_id
            # A headline that names its city outranks every other mention.
            if not headline_place_ids or evidence_id in headline_place_ids
        ]
        for selection, is_fallback in location_selections:
            # Prefer usable model-selected evidence. Without one, source metadata
            # may supply explicitly approximate related places, never invented
            # coordinates or a fabricated quotation from the headline.
            if (is_fallback and selected_place_found) or len(places) >= 20:
                break
            evidence = evidence_by_id[selection["evidence_id"]]
            if evidence["source_url"] not in source_urls:
                continue
            if evidence["evidence_id"] in ambiguous_congo_ids:
                continue
            if (
                not isinstance(evidence.get("name"), str)
                or not evidence["name"].strip()
            ):
                continue
            # GKG country/city/landmark coordinates are representative only.
            kind = GKG_LOCATION_KINDS.get(evidence.get("location_type"))
            longitude, latitude = evidence.get("longitude"), evidence.get("latitude")
            name, basis = evidence["name"], selection["basis"]
            country_code = evidence.get("country_code")
            anchor = (
                country_anchors.get(country_code)
                if kind is None
                and evidence.get("location_type") in GKG_ADMIN1_LOCATION_TYPES
                else None
            )
            if anchor is not None:
                # An ADM1 mention is real evidence of the country, but its
                # coordinates are a state centroid. Publish the country point
                # GDELT itself used elsewhere in this batch, and say so.
                kind = "country_center"
                name = anchor["name"]
                longitude, latitude = anchor["longitude"], anchor["latitude"]
                basis = (
                    "來源僅提供一級行政區提及（"
                    f"{evidence['name']}），降級為國家代表點；"
                    "座標為 GDELT 在本輪其他文章中使用的該國固定質心，"
                    "非本文報導之位置。"
                )
            if kind is None or not all(
                type(value) in (int, float) and math.isfinite(value)
                for value in (longitude, latitude)
            ):
                continue
            if not -180 <= longitude <= 180 or not -90 <= latitude <= 90:
                continue
            place_identity = (kind, country_code, name, longitude, latitude)
            if place_identity in seen_places:
                continue
            seen_places.add(place_identity)
            selected_place_found = selected_place_found or not is_fallback
            lineage_id = (
                f"metadata_fallback_{evidence['evidence_id']}"
                if is_fallback or anchor is not None
                else evidence["evidence_id"]
            )
            places.append(
                {
                    "place_key": f"place_{content_sha256(place_identity)[:24]}",
                    "name": name,
                    "country_code": country_code,
                    "country_code_scheme": "fips10",
                    "location_kind": kind,
                    "longitude": longitude,
                    "latitude": latitude,
                    "evidence_url": evidence["source_url"],
                    "location_lineage": f"{kind}:gdelt:{lineage_id}",
                    "evidence_basis": basis,
                    "source_kind": "gdelt_metadata_mention",
                }
            )
        if not places and gazetteer:
            places = headline_gazetteer_places(documents, source_urls, gazetteer)
            # A headline "Congo" would map straight back to the FIPS CF country
            # point just dropped above; unlocated beats the wrong country.
            if ambiguous_congo_ids:
                places = [
                    place
                    for place in places
                    if not (
                        place["location_kind"] == "country_center"
                        and place["country_code"] == FIPS_REPUBLIC_OF_CONGO
                        and place["name"].strip().casefold() == "congo"
                    )
                ]
        record = {
            "candidate_id": candidate["candidate_id"],
            "observed_at": parse_gdelt_ts(
                candidate["observation_window"]["first_slot"], ""
            ),
            "assessed_at": (
                (assessment_times or {}).get(candidate["candidate_id"], assessed_at)
                if assessment
                else None
            ),
            "assessment_status": "assessed" if assessment else "pending",
            "ai_group_id": (
                f"aigroup_{content_sha256([batch['batch_id'], assessment['event_group']])[:24]}"
                if assessment
                else None
            ),
            "source_urls": source_urls,
            # Public preview only; the full title remains in the private batch.
            "source_headline": documents[0]["title"][:500] if documents else None,
            "places": places,
        }
        entities = candidate.get("entities") or []
        if entities:
            record["entities"] = entities[:ENTITIES_PER_CANDIDATE]
        for field in (
            "title_zh_tw",
            "summary_zh_tw",
            "category",
            "severity",
            "decision",
            "taiwan_relationship",
            "taiwan_impact_zh_tw",
            "confidence",
            "reason_zh_tw",
        ):
            record[field] = assessment.get(field)
        note = (unassessed or {}).get(candidate["candidate_id"])
        if note in AI_UNASSESSED_REASONS_ZH_TW and not assessment:
            # AI 未判讀: the DB only allows assessed|pending, so keep pending and
            # say why in plain words. Never a silent drop or a "not relevant" call.
            record["reason_zh_tw"] = AI_UNASSESSED_REASONS_ZH_TW[note]
            if send_assessment_note:
                record["assessment_note"] = note
        records.append(record)
    return records


def group_signal_priority(signals: Iterable[str]) -> int:
    return max(
        (
            {
                "armed_conflict": 7,
                "national_politics": 6,
                "state_trade_action": 5,
                "major_disaster": 5,
                "public_health": 5,
                "critical_infrastructure": 5,
                "mass_casualty_or_disruption": 3,
            }.get(signal, 0)
            for signal in signals
        ),
        default=0,
    )


_SECRET_LIKE = re.compile(r"(sk-or-[A-Za-z0-9_-]+|Bearer\s+[A-Za-z0-9._-]+)")


def _redact_secrets(value: Any) -> Any:
    """Recursively mask credential-looking strings in str/list/tuple/dict values."""
    if isinstance(value, str):
        return _SECRET_LIKE.sub("<REDACTED>", value)
    if isinstance(value, dict):
        return {key: _redact_secrets(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_secrets(item) for item in value]
    return value


class Stage1ContentRejected(Exception):
    """The provider's content inspection refused this exact cohort (HTTP 403)."""

    def __init__(self, summary: dict[str, Any]):
        self.summary = summary
        super().__init__(
            "OpenRouter Stage1 content rejected: "
            + json.dumps(summary, ensure_ascii=False, sort_keys=True)
        )


def openrouter_error_summary(response: Any, limit: int = 300) -> dict[str, Any]:
    """Bounded, secret-free view of a non-2xx OpenRouter body for logs/receipts."""
    status = getattr(response, "status_code", None)
    summary: dict[str, Any] = {"status": status}
    try:
        body = response.json()
    except Exception:  # noqa: BLE001 - non-JSON bodies (HTML gateways) are common
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    if isinstance(error, dict):
        metadata = error.get("metadata") if isinstance(error.get("metadata"), dict) else {}
        summary.update(
            {
                "code": error.get("code"),
                "message": str(error.get("message") or "")[:limit],
                "provider_name": metadata.get("provider_name"),
                "provider_error_code": metadata.get("provider_error_code"),
            }
        )
        if metadata.get("reasons"):
            # Redact before truncating so a cut can't leave a partial credential.
            summary["reasons"] = [
                _redact_secrets(str(item))[:80] for item in metadata["reasons"]
            ][:5]
    else:
        text = getattr(response, "text", "")
        summary["body"] = (text if isinstance(text, str) else "")[:limit]
    summary = _redact_secrets(summary)
    return {key: value for key, value in summary.items() if value not in (None, "")}


_CONTENT_REJECTION_MESSAGE = re.compile(
    r"inappropriate|moderation|flagged|content.?polic|safety", re.I
)


def is_content_rejection(summary: dict[str, Any]) -> bool:
    """403 from content inspection (per cohort), not from the key or account."""
    if summary.get("status") != 403:
        return False
    if summary.get("provider_error_code") == "data_inspection_failed":
        return True
    if summary.get("error_type") == "content_policy_violation":
        return True
    if summary.get("reasons"):
        return True
    return bool(_CONTENT_REJECTION_MESSAGE.search(str(summary.get("message", ""))))


def openrouter_retry_delay(response: requests.Response) -> float:
    raw = (getattr(response, "headers", None) or {}).get("Retry-After")
    try:
        delay = float(raw)
    except (TypeError, ValueError):
        return OPENROUTER_RETRY_FALLBACK_SECONDS
    if delay < 0 or delay != delay:
        return OPENROUTER_RETRY_FALLBACK_SECONDS
    return min(delay, OPENROUTER_RETRY_CAP_SECONDS)


def http_retry_delay(attempt: int, response: Any = None) -> float:
    """Exponential backoff, except that 429 keeps honouring Retry-After."""
    if getattr(response, "status_code", None) == 429:
        return openrouter_retry_delay(response)
    return min(HTTP_RETRY_CAP_SECONDS, HTTP_RETRY_BASE_SECONDS * (2**attempt))


def classify_stage1_failure(exc: BaseException) -> str:
    """Decide whether a Stage1 failure is the chunk's fault, the provider's, or ours.

    ``content``  the model returned something unusable for this exact cohort;
                 count an attempt so the cohort is split and eventually released.
    ``provider`` transport-level outage after retries; isolate the chunk but do
                 not blame it, otherwise an OpenRouter incident would burn every
                 candidate's attempt budget and release the whole queue blind.
    ``rejected`` the provider's content inspection refused this cohort (403
                 data_inspection_failed / moderation); split it now and record
                 single refusals as ai_rejected.
    ``fatal``    misconfiguration (missing key, 401/402, 403 without a content
                 inspection marker, missing OpenCC). Fail the run; retrying or
                 releasing would hide a broken deployment.
    """
    if isinstance(exc, Stage1ContentRejected):
        return "rejected"
    if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
        return "provider"
    if isinstance(exc, requests.HTTPError):
        status = getattr(exc.response, "status_code", None)
        return "provider" if status in RETRYABLE_STATUS_CODES else "fatal"
    if isinstance(exc, ValueError):
        return "content"
    return "fatal"


def stage1_chunk_size(attempt_count: int, base: int) -> int:
    """Back off the cohort size for chunks the provider keeps refusing."""
    if attempt_count >= 3:
        return max(1, base // 5)
    if attempt_count >= 2:
        return max(1, base // 2)
    return base


def validate_stage1(
    result: Any,
    candidates: list[dict[str, Any]],
    normalization_lineage: list[dict[str, Any]] | None = None,
    validation_rejections: list[dict[str, Any]] | None = None,
    validation_diagnostics: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    if (
        not isinstance(result, dict)
        or set(result) != {"assessments"}
        or not isinstance(result["assessments"], list)
    ):
        raise ValueError("Stage1 output must contain only assessments")
    expected = {item["routing_rank"]: item["candidate_id"] for item in candidates}
    candidates_by_id = {item["candidate_id"]: item for item in candidates}
    seen = set()
    valid_assessments = []
    required = {
        "candidate_id",
        "candidate_rank",
        "decision",
        "event_group",
        "title_zh_tw",
        "summary_zh_tw",
        "category",
        "severity",
        "severity_source",
        "taiwan_relationship",
        "taiwan_impact_zh_tw",
        "confidence",
        "reason_zh_tw",
    }
    enums = {
        "decision": {"keep_core", "keep_watch", "drop_noise"},
        "category": {
            "accident",
            "crime",
            "disaster",
            "traffic",
            "health",
            "policy",
            "other",
        },
        "taiwan_relationship": {"direct", "indirect", "none", "unknown"},
    }
    try:
        from opencc import OpenCC

        converter = OpenCC("s2tw.json")
    except ImportError as exc:
        raise RuntimeError(
            "OpenCC is required for the Stage1 Traditional Chinese gate"
        ) from exc

    def reject(
        item: Any,
        message: str,
        *,
        candidate_id: str | None = None,
        candidate_rank: int | None = None,
        field: str | None = None,
    ) -> None:
        if validation_rejections is None:
            raise ValueError(message)
        field_match = re.search(r"Stage1 ([a-z_]+)", message)
        validation_rejections.append(
            {
                "candidate_id": candidate_id
                or (item.get("candidate_id") if isinstance(item, dict) else None),
                "candidate_rank": (
                    candidate_rank
                    if candidate_rank is not None
                    else (
                        item.get("candidate_rank") if isinstance(item, dict) else None
                    )
                ),
                "error_code": "invalid_assessment",
                "field": field or (field_match.group(1) if field_match else None),
                "error": message,
            }
        )

    def diagnose(item: Any, message: str) -> None:
        if validation_diagnostics is None:
            raise ValueError(message)
        validation_diagnostics.append(
            {
                "reported_candidate_rank": (
                    item.get("candidate_rank") if isinstance(item, dict) else None
                ),
                "error_code": "unmapped_stage1_output",
                "error": message,
            }
        )

    for item in result["assessments"]:
        if not isinstance(item, dict):
            diagnose(item, "Stage1 assessment must be an object")
            continue
        # The source owns routing ranks. A missing rank can be recovered only
        # from the exact, unique candidate ID within this same request.
        if "candidate_rank" not in item:
            matching_ranks = [
                rank
                for rank, candidate_id in expected.items()
                if candidate_id == item.get("candidate_id")
            ]
            if len(matching_ranks) == 1 and matching_ranks[0] not in seen:
                diagnose(
                    item,
                    "Stage1 missing candidate_rank restored from exact input candidate_id",
                )
                item["candidate_rank"] = matching_ranks[0]
        rank = item.get("candidate_rank")
        if type(rank) is not int or rank not in expected or rank in seen:
            diagnose(item, "Stage1 candidate rank/id lineage mismatch")
            continue
        seen.add(rank)
        if item.get("candidate_id") != expected[rank]:
            reject(
                item,
                "Stage1 candidate rank/id lineage mismatch",
                candidate_id=expected[rank],
                candidate_rank=rank,
                field="candidate_id",
            )
            continue
        try:
            if set(item) - {"location_evidence_ids"} != required:
                raise ValueError("Stage1 assessment schema mismatch")
            selections = item.get("location_evidence_ids", [])
            if not isinstance(selections, list) or len(selections) > 8:
                diagnose(
                    item,
                    "Stage1 optional location_evidence_ids rejected: invalid array",
                )
                selections = []
            candidate = candidates_by_id[item["candidate_id"]]
            evidence_by_id = {
                evidence["evidence_id"]: evidence
                for evidence in candidate.get("location_evidence", [])
            }
            selected_ids = set()
            valid_selections = []
            for selection in selections:
                if not isinstance(selection, dict) or set(selection) != {
                    "evidence_id",
                    "role",
                    "basis",
                }:
                    diagnose(
                        item,
                        "Stage1 optional location_evidence_ids rejected: invalid schema",
                    )
                    continue
                if not isinstance(selection["evidence_id"], str):
                    diagnose(
                        item,
                        "Stage1 optional location_evidence_ids rejected: invalid evidence_id",
                    )
                    continue
                evidence = evidence_by_id.get(selection["evidence_id"])
                if selection["evidence_id"] in selected_ids:
                    diagnose(
                        item,
                        "Stage1 optional location_evidence_ids rejected: duplicate",
                    )
                    continue
                selected_ids.add(selection["evidence_id"])
                basis = selection["basis"]
                if (
                    evidence is None
                    or selection["role"] not in {"event_location", "affected_area"}
                    or not isinstance(basis, str)
                    or not 2 <= len(basis.strip()) <= 500
                    or not any(
                        basis in document["title"]
                        and document["url"] == evidence["source_url"]
                        for document in candidate["representative_documents"]
                    )
                ):
                    diagnose(
                        item,
                        "Stage1 optional location_evidence_ids rejected: source/basis",
                    )
                    continue
                valid_selections.append(selection)
            if "location_evidence_ids" in item:
                item["location_evidence_ids"] = valid_selections
            event_group = item["event_group"]
            if not isinstance(event_group, str) or not re.fullmatch(
                r"E\d{3,}", event_group
            ):
                raise ValueError("invalid Stage1 event_group")
            for field, allowed in enums.items():
                if item[field] not in allowed:
                    raise ValueError(f"invalid Stage1 {field}")
            if (
                item["severity_source"] != "inferred"
                or type(item["severity"]) is not int
                or not 0 <= item["severity"] <= 3
                or isinstance(item["confidence"], bool)
                or not isinstance(item["confidence"], (int, float))
                or not 0 <= item["confidence"] <= 1
            ):
                raise ValueError("invalid inferred severity/confidence")
            for field in (
                "title_zh_tw",
                "summary_zh_tw",
                "taiwan_impact_zh_tw",
                "reason_zh_tw",
            ):
                raw_value = item[field]
                if (
                    field == "taiwan_impact_zh_tw"
                    and item["taiwan_relationship"] == "none"
                    and isinstance(raw_value, str)
                    and not raw_value.strip()
                ):
                    raw_value = "模型判斷無臺灣關聯，未提供補充說明。"
                    if normalization_lineage is not None:
                        normalization_lineage.append(
                            {"candidate_id": item["candidate_id"], "field": field}
                        )
                if not isinstance(raw_value, str) or not raw_value.strip():
                    raise ValueError(f"Stage1 {field} is blank")
                value = raw_value.strip()
                # Use the official OpenCC s2tw character/variant policy once.
                # s2twp phrase dictionaries and repeated conversions can alter
                # already-canonical wording, so neither belongs in this gate.
                normalized = converter.convert(value).strip()
                if not normalized:
                    raise ValueError(f"Stage1 {field} is blank after normalization")
                if (
                    len(normalized)
                    > {
                        "title_zh_tw": 500,
                        "summary_zh_tw": 3000,
                        "taiwan_impact_zh_tw": 2000,
                        "reason_zh_tw": 2000,
                    }[field]
                ):
                    raise ValueError(f"Stage1 {field} exceeds display contract length")
                if normalized != value and normalization_lineage is not None:
                    normalization_lineage.append(
                        {"candidate_id": item["candidate_id"], "field": field}
                    )
                item[field] = normalized
            if is_celebratory_fire_only(
                candidate.get("representative_documents", [])
            ) and BOMBARDMENT_ZH_RE.search(item["title_zh_tw"] + item["summary_zh_tw"]):
                raise ValueError(
                    "Stage1 title_zh_tw reports a bombardment the headline does not"
                )
        except (KeyError, TypeError, ValueError) as exc:
            reject(item, str(exc))
            continue
        valid_assessments.append(item)
    if seen != set(expected):
        if validation_rejections is None:
            raise ValueError("Stage1 omitted candidates")
        for rank in sorted(set(expected) - seen):
            validation_rejections.append(
                {
                    "candidate_id": expected[rank],
                    "candidate_rank": rank,
                    "error_code": "omitted_candidate",
                    "field": None,
                    "error": "Stage1 omitted candidate",
                }
            )
    if validation_rejections is not None and (
        len(valid_assessments) + len(validation_rejections) != len(candidates)
    ):
        raise ValueError("Stage1 candidate validation reconciliation mismatch")
    result["assessments"] = sorted(
        valid_assessments, key=lambda item: item["candidate_rank"]
    )
    return result


def merge_source_manifest(
    queued: dict[str, list[dict[str, Any]]],
    fetched: dict[str, list[dict[str, Any]]],
    ttl_cutoff: str,
) -> dict[str, list[dict[str, Any]]]:
    """Accumulate slot lineage across rounds, pruned by the same TTL as the queue."""
    merged: dict[str, list[dict[str, Any]]] = {}
    for source in (queued, fetched):
        for stream, entries in (source or {}).items():
            by_slot = {item["slot"]: item for item in merged.get(stream, [])}
            by_slot.update({item["slot"]: item for item in entries})
            merged[stream] = [
                by_slot[slot] for slot in sorted(by_slot) if slot >= ttl_cutoff
            ]
    return {stream: entries for stream, entries in merged.items() if entries}


def collector_version() -> tuple[str, str]:
    """Identify the code that produced a receipt, for cross-deploy triage.

    Returns ``(version, source)``. The source label matters: the deployment
    image excludes ``.git`` (see .dockerignore), and the configured producer
    SHA is pinned by hand, so it identifies the producer profile rather than
    the running build. Without the label a receipt cannot say which it is.
    """
    for name in (
        "GIT_COMMIT_SHA",
        "SOURCE_COMMIT",
    ):
        value = (os.environ.get(name) or "").strip()
        if value:
            return value[:40], f"env:{name}"
    try:
        import subprocess  # noqa: PLC0415 - diagnostics-only, never on the hot path

        revision = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(Path(__file__).resolve().parents[1]),
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        ).stdout.strip()
        if revision:
            return revision, "git"
    except Exception:
        pass
    configured = str(
        getattr(config, "GLOBAL_EVENTS_PRODUCER_GIT_COMMIT", "") or ""
    ).strip()
    if configured:
        return configured[:40], "config:GLOBAL_EVENTS_PRODUCER_GIT_COMMIT"
    return "unknown", "unavailable"


def immutable_write(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (
        json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    ).encode("utf-8")
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(tmp, path)
        except FileExistsError:
            if path.read_bytes() != encoded:
                raise RuntimeError(f"immutable artifact collision: {path}")
    finally:
        tmp.unlink(missing_ok=True)


def atomic_replace_json(path: Path, value: object) -> None:
    """Write mutable operational state without the immutable-artifact gate."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    tmp = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


class GlobalEventsCollector(BaseCollector):
    name = "global_events"
    interval_minutes = getattr(config, "GLOBAL_EVENTS_INTERVAL", 60)
    COLLECT_TIMEOUT = 1800

    def __init__(self):
        super().__init__()
        self._session = requests.Session()
        self._session.headers.update(
            {
                "User-Agent": "mini-taiwan-pulse/global-events-metadata-collector",
                "Accept": "text/plain, application/zip",
            }
        )
        self._pending_checkpoints: dict[str, str] = {}
        self._supabase_receipts: list[dict[str, Any]] = []
        self._raw_response_sha256: str | None = None
        self._stage1_usage: dict[str, Any] = {}
        self._stage1_observation: dict[str, Any] = {}
        self._normalization_lineage: list[dict[str, Any]] = []
        self._pending_queue: dict[str, Any] | None = None
        self._pending_success_raw: list[str] = []
        self._assessment_times: dict[str, str] = {}
        self._stage1_chunk_stats: dict[str, Any] = {}
        self._stage1_failed_candidate_ids: list[str] = []
        self._stage1_rejections: dict[str, dict[str, Any]] = {}
        self._unassessed_notes: dict[str, str] = {}
        self._stage1_deferred_candidate_ids: list[str] = []
        self._semantic_usage: dict[str, Any] = {"requests": 0, "input_units": 0, "cost_usd": 0.0}

    @property
    def checkpoint_path(self) -> Path:
        return Path(config.LOCAL_DATA_DIR) / self.name / "checkpoint.json"

    @property
    def routing_pending_path(self) -> Path:
        return Path(config.LOCAL_DATA_DIR) / self.name / "routing_pending.json"

    @property
    def gazetteer_path(self) -> Path:
        # Operational state, not an artifact: it sits at the collector root so
        # neither _cleanup_local_artifacts (raw/handoff/stage1_cache only) nor
        # tasks/archive.py (numeric YYYY/MM/DD directories only) can reach it.
        # Its own rolling retention is applied in _save_gazetteer instead.
        return Path(config.LOCAL_DATA_DIR) / self.name / "gazetteer.json"

    @property
    def semantic_links_state_path(self) -> Path:
        # Operational state at the collector root (like the gazetteer): outside
        # raw/handoff/stage1_cache and the numeric archive dirs. Its own 72h
        # rolling window is applied by global_event_links.prune_state.
        return Path(config.LOCAL_DATA_DIR) / self.name / "semantic_links_state.npz"

    @property
    def semantic_links_outbox_path(self) -> Path:
        # Per-run S3 artifacts waiting for upload; deleted once uploaded.
        return Path(config.LOCAL_DATA_DIR) / self.name / "semantic_links_outbox"

    @property
    def source_registry_path(self) -> Path:
        return (
            Path(__file__).resolve().parents[1]
            / "config"
            / "global_events_source_registry.yaml"
        )

    def require_db_write(self) -> bool:
        # Enabling the production collector always requires the migration-389
        # receipt writer. This fails closed when the DB toggle/credentials are
        # absent instead of advancing a cursor without an immutable receipt.
        return bool(getattr(config, "GLOBAL_EVENTS_ENABLED", False))

    def _load_checkpoints(self) -> dict[str, str]:
        try:
            payload = json.loads(self.checkpoint_path.read_text(encoding="utf-8"))
            streams = payload.get("streams", {})
            return {
                stream: slot
                for stream, slot in streams.items()
                if stream in SOURCE_INDEXES
                and isinstance(slot, str)
                and re.fullmatch(r"\d{14}", slot)
            }
        except FileNotFoundError:
            return {}
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"invalid global_events checkpoint: {exc}") from exc

    def _save_checkpoints(self, updates: dict[str, str]) -> None:
        if not updates:
            return
        current = self._load_checkpoints()
        current.update({k: v for k, v in updates.items() if v > current.get(k, "")})
        atomic_replace_json(
            self.checkpoint_path,
            {
                "version": 1,
                "streams": current,
                "updated_at": datetime.now(UTC).isoformat(),
                "status": "succeeded",
            },
        )

    def _load_queue(self) -> dict[str, Any]:
        """Read the durable assessment queue, tolerating the v1 layout."""
        empty: dict[str, Any] = {
            "candidates": [],
            "queue_state": {},
            "source_manifest": {},
        }
        try:
            payload = json.loads(self.routing_pending_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return empty
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"invalid global_events pending queue: {exc}") from exc
        version = payload.get("version")
        if version == 1:
            # v1 kept the remaining cohort inside a sliced compact batch.
            return {
                "candidates": list(
                    payload.get("batch", {}).get("payload", {}).get("candidates", [])
                ),
                "queue_state": {},
                "source_manifest": payload.get("source_manifest") or {},
            }
        if version != PENDING_QUEUE_VERSION:
            raise RuntimeError("unsupported global_events pending routing version")
        return {
            "candidates": list(payload.get("candidates") or []),
            "queue_state": dict(payload.get("queue_state") or {}),
            "source_manifest": payload.get("source_manifest") or {},
        }

    def _save_queue(self, queue: dict[str, Any]) -> None:
        if not queue["candidates"]:
            self.routing_pending_path.unlink(missing_ok=True)
            return
        atomic_replace_json(
            self.routing_pending_path,
            {
                "version": PENDING_QUEUE_VERSION,
                "updated_at": datetime.now(UTC).isoformat(),
                **queue,
            },
        )

    def _load_gazetteer(self) -> dict[str, dict[str, Any]]:
        """Place names GDELT geocoded in recent rounds, for headline matching.

        A corrupt or unreadable file is never fatal: the gazetteer is a pure
        enrichment, and losing it only means some candidates stay unlocated.
        """
        try:
            payload = json.loads(self.gazetteer_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, json.JSONDecodeError):
            return {}
        entries = payload.get("entries")
        if payload.get("version") != 1 or not isinstance(entries, dict):
            return {}
        return {
            key: entry
            for key, entry in entries.items()
            if isinstance(entry, dict) and isinstance(key, str)
        }

    def _save_gazetteer(
        self, stored: dict[str, dict[str, Any]], observed: dict[str, dict[str, Any]]
    ) -> dict[str, dict[str, Any]]:
        """Merge this round's names in and drop names unseen for a week."""
        today = datetime.now(UTC).strftime("%Y-%m-%d")
        cutoff = (
            datetime.now(UTC) - timedelta(days=GAZETTEER_RETENTION_DAYS)
        ).strftime("%Y-%m-%d")
        merged = {
            key: entry
            for key, entry in stored.items()
            if str(entry.get("last_seen") or "") >= cutoff
        }
        for key, entry in observed.items():
            existing = merged.get(key)
            # A more specific type wins; otherwise only the freshness moves, so
            # a settled name keeps one stable coordinate across rounds.
            if existing is None or _gazetteer_specificity(
                entry["location_type"]
            ) > _gazetteer_specificity(existing.get("location_type")):
                merged[key] = {**entry, "last_seen": today}
            else:
                existing["last_seen"] = today
        if merged:
            atomic_replace_json(
                self.gazetteer_path,
                {
                    "version": 1,
                    "updated_at": datetime.now(UTC).isoformat(),
                    "retention_days": GAZETTEER_RETENTION_DAYS,
                    "entries": merged,
                },
            )
        else:
            self.gazetteer_path.unlink(missing_ok=True)
        return merged

    def _max_files_per_stream(self, checkpoint: str | None) -> int:
        """Allow a wider window while a stream is measurably behind."""
        base = max(1, int(getattr(config, "GLOBAL_EVENTS_MAX_FILES_PER_STREAM", 8)))
        if not checkpoint:
            return base
        catchup = max(
            base, int(getattr(config, "GLOBAL_EVENTS_CATCHUP_FILES_PER_STREAM", 24))
        )
        lag_hours = float(getattr(config, "GLOBAL_EVENTS_CATCHUP_LAG_HOURS", 6))
        try:
            cursor = datetime.strptime(checkpoint, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
        except ValueError:
            return base
        behind = (datetime.now(UTC) - cursor).total_seconds() / 3600.0
        return catchup if behind > lag_hours else base

    def _get_with_retry(self, url: str, timeout: Any) -> requests.Response:
        """GET with bounded exponential backoff on transient transport failures."""
        last: Exception | None = None
        for attempt in range(HTTP_MAX_ATTEMPTS):
            error_response: Any = None
            try:
                response = self._session.get(url, timeout=timeout)
                response.raise_for_status()
                return response
            except requests.HTTPError as exc:
                error_response = exc.response if exc.response is not None else None
                if getattr(error_response, "status_code", None) not in (
                    RETRYABLE_STATUS_CODES
                ):
                    raise
                last = exc
            except (requests.Timeout, requests.ConnectionError) as exc:
                last = exc
            if attempt + 1 >= HTTP_MAX_ATTEMPTS:
                break
            delay = http_retry_delay(attempt, error_response)
            logger.warning(
                "global_events GET retry %d/%d in %.1fs: %s",
                attempt + 2,
                HTTP_MAX_ATTEMPTS,
                delay,
                str(last)[:200],
            )
            time.sleep(delay)
        raise last  # type: ignore[misc]

    def _artifact_is_stale(self, artifact: GKGArtifact) -> bool:
        """An indexed slot GDELT still has not published long after the fact."""
        hours = float(getattr(config, "GLOBAL_EVENTS_ARTIFACT_STALE_HOURS", 6))
        try:
            published = datetime.strptime(artifact.slot, "%Y%m%d%H%M%S").replace(
                tzinfo=UTC
            )
        except ValueError:
            return False
        return (datetime.now(UTC) - published).total_seconds() > hours * 3600

    def _select_pending(
        self, artifacts: list[GKGArtifact], checkpoint: str | None
    ) -> tuple[list[GKGArtifact], list[str]]:
        """Return (selected, skipped_slots).

        A real hole in the GDELT master index is skipped and reported, not
        raised: a permanent gap used to freeze this stream's cursor forever.
        """
        max_files = self._max_files_per_stream(checkpoint)
        if not artifacts:
            return [], []
        if not checkpoint:
            return artifacts[
                -max(1, int(getattr(config, "GLOBAL_EVENTS_INITIAL_SLOTS", 4))) :
            ], []
        by_slot = {item.slot: item for item in artifacts}
        cursor = datetime.strptime(checkpoint, "%Y%m%d%H%M%S")
        latest = artifacts[-1].slot
        max_skips = max(0, int(getattr(config, "GLOBAL_EVENTS_MAX_SKIP_SLOTS", 96)))
        selected: list[GKGArtifact] = []
        skipped: list[str] = []
        while len(selected) < max_files and len(skipped) <= max_skips:
            cursor += timedelta(minutes=15)
            slot = cursor.strftime("%Y%m%d%H%M%S")
            if slot > latest:
                break
            if slot not in by_slot:
                skipped.append(slot)
                continue
            selected.append(by_slot[slot])
        return selected, skipped

    def _download_artifact(self, artifact: GKGArtifact) -> bytes:
        try:
            response = self._get_with_retry(
                artifact.url, timeout=(20, max(60, config.REQUEST_TIMEOUT))
            )
        except requests.HTTPError as exc:
            status_code = getattr(exc.response, "status_code", None)
            if status_code == 404:
                # GDELT can publish the index row before the ZIP is available.
                # Do not parse partial data or advance this stream cursor; the
                # next scheduled run will retry, while this remains visible as
                # an artifact-unavailable error (not an index gap).
                raise GKGArtifactUnavailable(artifact, status_code) from exc
            raise
        payload = response.content
        if len(payload) != artifact.expected_bytes:
            raise ValueError(f"{artifact.stream}:{artifact.slot} size mismatch")
        if (
            hashlib.md5(payload).hexdigest() != artifact.expected_md5
        ):  # noqa: S324 - provider checksum
            raise ValueError(f"{artifact.stream}:{artifact.slot} md5 mismatch")
        return payload

    def _save_raw(
        self, artifact: GKGArtifact, payload: bytes, *, success: bool
    ) -> Path:
        now = datetime.now(UTC)
        root = (
            Path(config.LOCAL_DATA_DIR) / self.name / "raw" / now.strftime("%Y/%m/%d")
        )
        digest = hashlib.sha256(payload).hexdigest()
        path = root / f"{artifact.stream}_{artifact.slot}_{digest[:24]}.zip"
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(payload)
        if success:
            path.with_suffix(".success").touch()
        return path

    def _cleanup_success_raw(self) -> None:
        cutoff = (
            datetime.now(UTC).timestamp()
            - max(24, int(getattr(config, "GLOBAL_EVENTS_RAW_RETENTION_HOURS", 72)))
            * 3600
        )
        root = Path(config.LOCAL_DATA_DIR) / self.name / "raw"
        for path in root.glob("**/*.zip") if root.exists() else []:
            marker = path.with_suffix(".success")
            if marker.exists() and path.stat().st_mtime < cutoff:
                path.unlink(missing_ok=True)
                marker.unlink(missing_ok=True)

    def _cleanup_local_artifacts(self) -> dict[str, int]:
        """Bound the three directories tasks/archive.py cannot see.

        ``_find_date_dirs`` only walks numeric ``YYYY/MM/DD`` roots directly
        under a collector, so ``raw/``, ``handoff/`` and ``stage1_cache/`` were
        outside every retention sweep and grew without limit. Failed raws are
        included here; only the marker-based path was ever pruned before.
        """
        self._cleanup_success_raw()
        removed = {"raw": 0, "handoff": 0, "stage1_cache": 0}
        days = max(1, int(config.get_retention_days(self.name)))
        cutoff = datetime.now(UTC).timestamp() - days * 86400
        root = Path(config.LOCAL_DATA_DIR) / self.name
        # Never prune the operational state itself. The raw ZIPs need no
        # protection: once a slot is parsed its candidates live in the queue
        # file, and the queue is bounded by a TTL shorter than this retention.
        protected = {str(self.routing_pending_path), str(self.checkpoint_path)}
        for name, patterns in (
            ("raw", ("**/*.zip", "**/*.success")),
            ("handoff", ("**/*.json",)),
            ("stage1_cache", ("*.json",)),
        ):
            directory = root / name
            if not directory.exists():
                continue
            for pattern in patterns:
                for path in directory.glob(pattern):
                    if str(path) in protected or not path.is_file():
                        continue
                    try:
                        if path.stat().st_mtime >= cutoff:
                            continue
                        path.unlink(missing_ok=True)
                    except OSError:
                        continue
                    removed[name] += 1
        return removed

    def _request_stage1(self, candidates: list[dict[str, Any]]) -> dict[str, Any]:
        key = os.environ.get("OPENROUTER_API_KEY", "").strip()
        if not key:
            raise RuntimeError(
                "OPENROUTER_API_KEY is required when global_events has candidates"
            )
        model = getattr(config, "GLOBAL_EVENTS_QWEN_MODEL", "qwen/qwen3.7-flash")
        prompt = [
            {
                "candidate_rank": c["routing_rank"],
                "candidate_id": c["candidate_id"],
                "titles": [d["title"] for d in c["representative_documents"]],
                "urls": [d["url"] for d in c["representative_documents"]],
                "coverage": c["coverage"],
                "impact_signals": c["routing_evidence"]["impact_signals"],
                "location_evidence": c.get("location_evidence", []),
                **(
                    {"translation_note": CELEBRATORY_FIRE_NOTE}
                    if is_celebratory_fire_only(c["representative_documents"])
                    else {}
                ),
            }
            for c in candidates
        ]
        output_contract = {
            "top_level_only": ["assessments"],
            "assessment_count": len(candidates),
            "assessment_additional_properties": False,
            "assessment_required_fields": [
                "candidate_id",
                "candidate_rank",
                "decision",
                "event_group",
                "title_zh_tw",
                "summary_zh_tw",
                "category",
                "severity",
                "severity_source",
                "taiwan_relationship",
                "taiwan_impact_zh_tw",
                "confidence",
                "reason_zh_tw",
            ],
            "assessment_optional_fields": {
                "location_evidence_ids": {
                    "type": "array",
                    "max_items": 8,
                    "item_fields": {
                        "evidence_id": "copy an input evidence_id",
                        "role": "event_location|affected_area",
                        "basis": "exact substring from that evidence source URL's input title",
                    },
                },
            },
            "decision_enum": ["keep_core", "keep_watch", "drop_noise"],
            "category_enum": [
                "accident",
                "crime",
                "disaster",
                "traffic",
                "health",
                "policy",
                "other",
            ],
            "taiwan_relationship_enum": ["direct", "indirect", "none", "unknown"],
            "severity_source": "inferred",
            "severity_range": [0, 3],
            "confidence_range": [0, 1],
            "event_group_pattern": "^E\\d{3,}$",
            "traditional_chinese_required": True,
            "traditional_chinese_locale": (
                "zh-TW; use 臺灣 terms and avoid Simplified Chinese"
            ),
        }
        request_kwargs = {
            "headers": {
                "Authorization": f"Bearer {key}",
                "Content-Type": "application/json",
            },
            "json": {
                "model": model,
                "temperature": 0,
                "max_tokens": min(
                    8192,
                    max(
                        256,
                        int(
                            getattr(
                                config, "GLOBAL_EVENTS_QWEN_MAX_OUTPUT_TOKENS", 8192
                            )
                        ),
                    ),
                ),
                "response_format": {"type": "json_object"},
                # Qwen3.7 Flash exposes JSON mode but not JSON-schema
                # enforcement. Disable its default reasoning so the bounded
                # response budget is reserved for the JSON object; local
                # validate_stage1 remains the final strict gate.
                "reasoning": {"effort": "none"},
                "messages": [
                    {
                        "role": "system",
                        "content": (
                            "輸入只有 GDELT 標題與 metadata；只輸出 user "
                            "output_contract 指定的 JSON，不要 markdown、解釋或額外欄位；"
                            "所有中文欄位必須使用臺灣正體中文（zh-TW，例如臺灣、資訊、影響），"
                            "不得混入簡體字。每個候選都要回傳判斷，decision 只是分類，不是刪除指令。"
                            "依事件本身的人命、生活、社會或跨境影響判斷；臺灣關聯獨立填寫，"
                            "不得僅因與臺灣無關而降級或判為 drop_noise。低重要性資料仍要完整輸出。"
                            "標題盡量40字內、摘要120字內、兩項理由各80字內，避免重複贅詞。"
                            "location_evidence_ids 只選標題明確支持的發生地或受影響地，basis 必須逐字引用"
                            "該 evidence source_url 的輸入標題片段；不得把發言者國籍、新聞來源所在地、"
                            "單純背景提及當發生地。無法支持就回傳空陣列，不猜座標。"
                        ),
                    },
                    {
                        "role": "user",
                        "content": json.dumps(
                            {"candidates": prompt, "output_contract": output_contract},
                            ensure_ascii=False,
                        ),
                    },
                ],
            },
            "timeout": max(30, int(getattr(config, "GLOBAL_EVENTS_QWEN_TIMEOUT", 90))),
        }
        # Opt-in provider routing. Empty by default, so the default request body
        # (and therefore the stage1 cache key) is byte-for-byte unchanged.
        fallbacks = [
            name.strip()
            for name in str(
                getattr(config, "GLOBAL_EVENTS_QWEN_FALLBACK_MODELS", "") or ""
            ).split(",")
            if name.strip() and name.strip() != model
        ]
        if fallbacks:
            request_kwargs["json"]["models"] = [model, *fallbacks]
        for attempt in range(OPENROUTER_MAX_ATTEMPTS):
            error_response: Any = None
            try:
                response = self._session.post(
                    "https://openrouter.ai/api/v1/chat/completions", **request_kwargs
                )
                response.raise_for_status()
                break
            except requests.HTTPError as exc:
                error_response = exc.response if exc.response is not None else None
                status = getattr(error_response, "status_code", None)
                summary = openrouter_error_summary(error_response)
                logger.warning(
                    "OpenRouter Stage1 HTTP %s (candidates=%d): %s",
                    status,
                    len(candidates),
                    json.dumps(summary, ensure_ascii=False, sort_keys=True),
                )
                if is_content_rejection(summary):
                    raise Stage1ContentRejected(summary) from exc
                if (
                    status not in RETRYABLE_STATUS_CODES
                    or attempt + 1 >= OPENROUTER_MAX_ATTEMPTS
                ):
                    raise requests.HTTPError(
                        f"OpenRouter Stage1 HTTP {status}: "
                        + json.dumps(summary, ensure_ascii=False, sort_keys=True),
                        response=error_response,
                    ) from exc
                last_error: Exception = exc
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt + 1 >= OPENROUTER_MAX_ATTEMPTS:
                    raise
                last_error = exc
            delay = http_retry_delay(attempt, error_response)
            logger.warning(
                "OpenRouter Stage1 transient failure; retrying attempt %d/%d in %.1fs: %s",
                attempt + 2,
                OPENROUTER_MAX_ATTEMPTS,
                delay,
                str(last_error)[:200],
            )
            time.sleep(delay)
        payload = response.json()
        usage = payload.get("usage") or {}
        completion_details = usage.get("completion_tokens_details")
        reasoning_units = usage.get("reasoning_tokens")
        if reasoning_units is None and isinstance(completion_details, dict):
            reasoning_units = completion_details.get("reasoning_tokens")
        self._stage1_usage = {
            "input_units": usage.get("prompt_tokens", usage.get("input_tokens")),
            "output_units": usage.get("completion_tokens", usage.get("output_tokens")),
            "reasoning_units": reasoning_units,
            "cost_usd": usage.get("cost"),
        }
        choices = payload.get("choices")
        choice = choices[0] if isinstance(choices, list) and choices else {}
        message = choice.get("message") if isinstance(choice, dict) else {}
        message = message if isinstance(message, dict) else {}
        finish_reason = (
            choice.get("finish_reason") if isinstance(choice, dict) else None
        )
        content = message.get("content")
        content_length = len(content) if isinstance(content, str) else None
        self._stage1_observation = {
            "finish_reason": finish_reason if isinstance(finish_reason, str) else None,
            "content_length": content_length,
            "usage": self._stage1_usage,
        }
        cost = usage.get("cost")
        if cost is not None and float(cost) > float(
            getattr(config, "GLOBAL_EVENTS_QWEN_MAX_COST_USD", 0.02)
        ):
            logger.warning(
                "Qwen Stage1 usage cost exceeded post-hoc alert threshold: %.6f",
                float(cost),
            )
        if isinstance(content, str):
            # Preserve only a digest of the provider bytes even when the
            # response is truncated or malformed; the raw content never
            # enters a receipt or exception message.
            self._raw_response_sha256 = hashlib.sha256(
                content.encode("utf-8")
            ).hexdigest()
        choice_error = choice.get("error") if isinstance(choice, dict) else None
        if finish_reason == "error" and isinstance(choice_error, dict):
            # Alibaba can stop a 200 stream mid-output with an inspection error
            # (2026-11-24: 10-candidate cohort, every member fine on its own).
            metadata = choice_error.get("metadata")
            metadata = metadata if isinstance(metadata, dict) else {}
            in_stream = {
                key: value
                for key, value in {
                    "status": choice_error.get("code"),
                    "message": str(choice_error.get("message") or "")[:300],
                    "provider_name": payload.get("provider"),
                    "error_type": metadata.get("error_type"),
                    "in_stream": True,
                }.items()
                if value not in (None, "")
            }
            logger.warning(
                "OpenRouter Stage1 in-stream error (candidates=%d): %s",
                len(candidates),
                json.dumps(in_stream, ensure_ascii=False, sort_keys=True),
            )
            if is_content_rejection(in_stream):
                raise Stage1ContentRejected(in_stream)
        if finish_reason != "stop":
            raise ValueError(
                "OpenRouter Stage1 incomplete response: "
                f"finish_reason={finish_reason!r}, content_length={content_length}"
            )
        if not isinstance(content, str) or not content.strip():
            raise ValueError("OpenRouter message content must be a non-empty string")
        content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content.strip(), flags=re.I)
        try:
            return json.loads(content)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "OpenRouter Stage1 JSON decode failed: "
                f"finish_reason={finish_reason!r}, content_length={content_length}, "
                f"line={exc.lineno}, column={exc.colno}, char={exc.pos}"
            ) from exc

    def _assess_in_chunks(
        self,
        candidates: list[dict[str, Any]],
        attempts_by_id: dict[str, int] | None = None,
    ) -> dict[str, Any]:
        """Bound output size, isolate poisoned chunks, and keep the queue moving.

        A chunk the provider refuses no longer fails the whole round: the other
        chunks still ship, the refused cohort records an attempt, and after
        ``STAGE1_CHUNK_RELEASE_ATTEMPTS`` the caller releases it as
        ``assessment_status=pending`` so the queue can drain.
        """
        base = min(
            10, max(1, int(getattr(config, "GLOBAL_EVENTS_QWEN_CHUNK_SIZE", 10)))
        )
        attempts_by_id = attempts_by_id or {}
        buckets: dict[int, list[dict[str, Any]]] = {}
        for candidate in candidates:
            size = stage1_chunk_size(
                attempts_by_id.get(candidate["candidate_id"], 0), base
            )
            buckets.setdefault(size, []).append(candidate)
        chunks: list[list[dict[str, Any]]] = []
        # Largest (freshest, never-failed) cohorts first: under the soft budget
        # the candidates that have not burned attempts are the ones to ship.
        for size in sorted(buckets, reverse=True):
            items = buckets[size]
            for offset in range(0, len(items), size):
                chunks.append(items[offset : offset + size])
        budget = max(
            60, int(getattr(config, "GLOBAL_EVENTS_STAGE1_BUDGET_SECONDS", 1200))
        )
        started = time.monotonic()
        results = []
        observations = []
        response_hashes = []
        chunk_failures: list[dict[str, Any]] = []
        failed_ids: list[str] = []
        deferred_ids: list[str] = []
        totals: dict[str, Any] = {}
        next_group = 1
        rejections: dict[str, dict[str, Any]] = {}
        work = deque(chunks)
        sent = 0
        while work:
            chunk = work.popleft()
            chunk_ids = [candidate["candidate_id"] for candidate in chunk]
            if sent and time.monotonic() - started > budget:
                # Stay inside COLLECT_TIMEOUT. Unsent chunks keep their attempt
                # budget intact and are picked up by the next scheduled run.
                deferred_ids.extend(chunk_ids)
                continue
            sent += 1
            cache_key = content_sha256(
                {
                    "model": getattr(
                        config, "GLOBAL_EVENTS_QWEN_MODEL", "qwen/qwen3.7-flash"
                    ),
                    "prompt_version": STAGE1_PROMPT_VERSION,
                    "candidates": chunk,
                }
            )
            cache_path = (
                Path(config.LOCAL_DATA_DIR)
                / self.name
                / "stage1_cache"
                / f"{cache_key}.json"
            )
            try:
                try:
                    cached = json.loads(cache_path.read_text(encoding="utf-8"))
                except FileNotFoundError:
                    self._stage1_usage = {}
                    self._stage1_observation = {}
                    self._raw_response_sha256 = None
                    raw_result = self._request_stage1(chunk)
                    if (
                        not isinstance(raw_result, dict)
                        or set(raw_result) != {"assessments"}
                        or not isinstance(raw_result["assessments"], list)
                    ):
                        raise ValueError("Stage1 output must contain only assessments")
                    cached = {
                        "result": raw_result,
                        "raw_response_sha256": self._raw_response_sha256,
                        "observation": self._stage1_observation,
                        "usage": self._stage1_usage,
                        "assessed_at": datetime.now(UTC).isoformat(),
                    }
                    # Only complete JSON provider outputs are cached. The strict
                    # candidate validator still runs for cached responses too.
                    immutable_write(cache_path, cached)
                    cache_hit = False
                else:
                    cache_hit = True
                rejected: list[dict[str, Any]] = []
                diagnostics: list[dict[str, Any]] = []
                validated = validate_stage1(
                    cached["result"],
                    chunk,
                    self._normalization_lineage,
                    rejected,
                    diagnostics,
                )
            except Exception as exc:
                kind = classify_stage1_failure(exc)
                if kind == "fatal":
                    # Misconfiguration must stay loud: preserve the completed
                    # chunks as evidence and let the round fail.
                    self._stage1_observation = {
                        "chunks": observations + [self._stage1_observation],
                        "completed_chunks": len(observations),
                    }
                    raise
                if kind == "rejected":
                    # Content inspection refuses a cohort, not the service:
                    # bisect now so the rest of the cohort is still assessed,
                    # and record a lone refused candidate explicitly.
                    chunk_failures.append(
                        {
                            "kind": kind,
                            "chunk_size": len(chunk),
                            "candidate_ids": chunk_ids,
                            "error": redact_secrets(exc)[:300],
                        }
                    )
                    if len(chunk) > 1:
                        middle = len(chunk) // 2
                        work.appendleft(chunk[middle:])
                        work.appendleft(chunk[:middle])
                    else:
                        rejections[chunk_ids[0]] = dict(
                            getattr(exc, "summary", {}) or {}
                        )
                    logger.warning(
                        "global_events Stage1 content rejected (size=%d, %s): %s",
                        len(chunk),
                        "split" if len(chunk) > 1 else "ai_rejected",
                        str(exc)[:200],
                    )
                    continue
                chunk_failures.append(
                    {
                        "kind": kind,
                        "chunk_size": len(chunk),
                        "candidate_ids": chunk_ids,
                        "error": redact_secrets(exc)[:300],
                        "observation": self._stage1_observation or None,
                    }
                )
                logger.warning(
                    "global_events Stage1 chunk failed (%s, size=%d): %s",
                    kind,
                    len(chunk),
                    str(exc)[:200],
                )
                (failed_ids if kind == "content" else deferred_ids).extend(chunk_ids)
                continue
            self._stage1_validation_rejections.extend(rejected)
            self._stage1_validation_diagnostics.extend(diagnostics)
            # E001 in two independent requests does not mean the same event.
            groups: dict[str, str] = {}
            for assessment in validated["assessments"]:
                self._assessment_times[assessment["candidate_id"]] = cached[
                    "assessed_at"
                ]
                local_group = assessment["event_group"]
                if local_group not in groups:
                    groups[local_group] = f"E{next_group:03d}"
                    next_group += 1
                assessment["event_group"] = groups[local_group]
                results.append(assessment)
            observation = {
                **cached["observation"],
                "candidate_count": len(chunk),
                "cache_hit": cache_hit,
                "raw_response_sha256": cached["raw_response_sha256"],
            }
            observations.append(observation)
            response_hashes.append(
                cached["raw_response_sha256"] or content_sha256(cached["result"])
            )
            for key, value in ({} if cache_hit else cached["usage"]).items():
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    totals[key] = totals.get(key, 0) + value
            self._stage1_usage = totals
        stage1 = {"assessments": results}
        # The run-level digest is derived only after the loop. A cache miss
        # resets self._raw_response_sha256 per chunk, so assigning the aggregate
        # inside the loop let a later failed chunk (e.g. "Response ended
        # prematurely") leave it None on an accepted partial run — violating
        # migration 389's accepted_lineage CHECK and pinning the write in the
        # buffer forever (2026-11-13 pulse-host incident).
        if response_hashes:
            self._raw_response_sha256 = (
                response_hashes[0]
                if len(response_hashes) == 1
                else content_sha256(response_hashes)
            )
        else:
            # Migration 389 requires every accepted run to carry a response
            # hash; with no complete provider output this is the canonical
            # digest of the (possibly empty) Stage1 artifact, never a fake one.
            self._raw_response_sha256 = content_sha256(stage1)
        if not results and len(rejections) > max(
            STAGE1_REJECTION_FATAL_MIN, len(candidates) // 2
        ):
            # Nothing got through and most of the round was refused: provider or
            # account policy most likely changed. (Any successful chunk proves the
            # service works; failing then would only re-freeze the cursor.) Fail loudly instead of publishing a
            # round of mostly-refused candidates.
            raise RuntimeError(
                f"Stage1 content rejections too broad: {len(rejections)} of "
                f"{len(candidates)} candidates refused; check provider/account policy. "
                + json.dumps(next(iter(rejections.values())), ensure_ascii=False)[:200]
            )
        self._stage1_rejections = rejections
        self._stage1_chunk_stats = {
            "chunk_count": len(chunks),
            "failed_chunk_count": len(chunk_failures),
            "content_failure_count": sum(
                1 for item in chunk_failures if item["kind"] == "content"
            ),
            "provider_failure_count": sum(
                1 for item in chunk_failures if item["kind"] == "provider"
            ),
            "rejected_candidate_count": len(rejections),
            "split_chunk_count": sum(1 for chunk in chunks if len(chunk) < base),
            "failed_candidate_count": len(failed_ids),
            "deferred_candidate_count": len(deferred_ids),
        }
        self._stage1_failed_candidate_ids = failed_ids
        self._stage1_deferred_candidate_ids = deferred_ids
        self._stage1_observation = {
            "chunks": observations,
            "completed_chunks": len(observations),
            "usage": totals,
            "chunk_failures": chunk_failures[:20],
            **self._stage1_chunk_stats,
        }
        if totals.get("cost_usd", 0) > float(
            getattr(config, "GLOBAL_EVENTS_QWEN_MAX_COST_USD", 0.02)
        ):
            logger.warning(
                "Qwen Stage1 run usage exceeded post-hoc cost alert threshold: %.6f",
                totals["cost_usd"],
            )
        return stage1

    def _upload_handoff(
        self,
        batch_path: Path,
        run_manifest_path: Path,
        manifest: dict[str, Any],
        run_id: str,
    ) -> bool:
        if not config.S3_BUCKET:
            return False
        from storage.s3 import S3Storage

        s3 = S3Storage()
        prefix = "global_events/handoff"
        uploads = [
            (batch_path, f"{prefix}/batches/{batch_path.name}"),
            (run_manifest_path, f"{prefix}/runs/{run_id}.json"),
        ]
        # GDELT raw ZIPs are L0 recovery material and stay local for the
        # configured 24-72h window. Stage1 is wrapped in the run manifest;
        # never publish a bare {"assessments": ...} object.
        for path, key in uploads:
            if not s3.upload_file(path, key):
                return False
        # Each attempt has its own immutable commit marker. A successful S3
        # upload followed by a DB outage must remain safely retryable.
        manifest_path = batch_path.parent / f"{batch_path.stem}.{run_id}.manifest.json"
        existed = manifest_path.exists()
        immutable_write(manifest_path, manifest)
        uploaded = s3.upload_file(
            manifest_path, f"{prefix}/manifests/{manifest_path.name}"
        )
        if not uploaded and not existed:
            manifest_path.unlink(missing_ok=True)
        return uploaded

    def collect(self) -> dict[str, Any]:
        if not getattr(config, "GLOBAL_EVENTS_ENABLED", False):
            return {
                "data": [],
                "status": "disabled",
                "db_contract_status": "migration_389_receipts",
            }
        started_at = datetime.now(UTC).isoformat()
        run_id = f"run_{uuid.uuid4().hex}"
        build_version, build_version_source = collector_version()
        producer_sha = getattr(config, "GLOBAL_EVENTS_PRODUCER_GIT_COMMIT", "")
        self._raw_response_sha256 = None
        self._stage1_usage = {}
        self._stage1_observation = {}
        self._normalization_lineage = []
        self._stage1_validation_rejections = []
        self._stage1_validation_diagnostics = []
        self._pending_queue = None
        self._pending_success_raw = []
        self._assessment_times = {}
        self._stage1_chunk_stats = {}
        self._stage1_failed_candidate_ids = []
        self._stage1_deferred_candidate_ids = []
        self._stage1_rejections = {}
        self._unassessed_notes = {}
        checkpoints = self._load_checkpoints()
        queue = self._load_queue()
        now = datetime.now(UTC)
        groups: dict[str, dict[str, Any]] = {}
        # Rounds that resume a queued cohort never re-parse a GKG file, so the
        # names this round would observe must survive on disk to be usable.
        stored_gazetteer = self._load_gazetteer()
        observed_gazetteer: dict[str, dict[str, Any]] = {}
        raw_paths: list[Path] = []
        raw_metadata: list[dict[str, Any]] = []
        fetched_manifest: dict[str, list[dict[str, Any]]] = {}
        index_snapshot_hashes: dict[str, str] = {}
        stream_stats: dict[str, Any] = {}
        stream_errors: dict[str, str] = {}
        pending: dict[str, str] = {}
        # Every round fetches new slots. Draining the assessment queue used to
        # suppress the fetch entirely, which is how a stuck queue turned into a
        # frozen source cursor and a 29-hour stall.
        for stream, index_url in SOURCE_INDEXES.items():
            try:
                index_response = self._get_with_retry(
                    getattr(config, f"GLOBAL_EVENTS_{stream.upper()}_INDEX", index_url),
                    timeout=config.REQUEST_TIMEOUT,
                )
                index_text = index_response.text
                index_snapshot_hashes[stream] = hashlib.sha256(
                    index_text.encode()
                ).hexdigest()
                artifacts = parse_master_index(index_text, stream)
                selected, skipped = self._select_pending(
                    artifacts, checkpoints.get(stream)
                )
                fetched_manifest[stream] = selected_artifact_manifest(selected)
                completed: list[str] = []
                interrupted: str | None = None
                for artifact in selected:
                    try:
                        payload = self._download_artifact(artifact)
                    except GKGArtifactUnavailable as exc:
                        if self._artifact_is_stale(artifact):
                            # Indexed hours ago and still not published: treat
                            # it as a hole rather than freezing this stream.
                            skipped.append(artifact.slot)
                            continue
                        # Keep whatever this stream already downloaded instead
                        # of discarding the round's earlier files.
                        interrupted = str(exc)[:300]
                        break
                    raw = self._save_raw(artifact, payload, success=False)
                    raw_paths.append(raw)
                    raw_metadata.append(
                        {
                            "stream": artifact.stream,
                            "slot": artifact.slot,
                            "source_url": artifact.url,
                            "expected_bytes": artifact.expected_bytes,
                            "expected_md5": artifact.expected_md5,
                            "sha256": hashlib.sha256(payload).hexdigest(),
                            "local_path": str(raw),
                        }
                    )
                    for row in parse_gkg_artifact(artifact, payload):
                        for key, entry in gazetteer_entries_from_locations(
                            row["gkg_locations"]
                        ).items():
                            known = observed_gazetteer.get(key)
                            if known is None or _gazetteer_specificity(
                                entry["location_type"]
                            ) > _gazetteer_specificity(known["location_type"]):
                                observed_gazetteer[key] = entry
                        fingerprint = story_title_fingerprint(row["title"])
                        group = groups.setdefault(
                            fingerprint,
                            {
                                "fingerprint": fingerprint,
                                "rows": [],
                                "domains": set(),
                                "streams": set(),
                                "categories": set(),
                                "impact_signals": set(),
                                "noise_signals": set(),
                                "first_slot": artifact.slot,
                                "last_slot": artifact.slot,
                                "documents": 0,
                            },
                        )
                        # Only these row fields are read downstream. Catch-up
                        # rounds hold up to 48 files at once, so the unused GKG
                        # arrays (themes/persons/organisations/tone) are dropped
                        # here rather than retained for every parsed document;
                        # people/orgs go into a bounded per-group counter instead.
                        group["rows"].append(
                            {
                                "title": row["title"],
                                "url": row["url"],
                                "source_domain": row["source_domain"],
                                "gkg_locations": row["gkg_locations"],
                                "noise_signals": row["noise_signals"],
                            }
                        )
                        add_group_entities(group, row)
                        group["domains"].add(row["source_domain"])
                        group["streams"].add(stream)
                        group["impact_signals"].update(row["impact_signals"])
                        group["noise_signals"].update(row["noise_signals"])
                        group["first_slot"] = min(group["first_slot"], artifact.slot)
                        group["last_slot"] = max(group["last_slot"], artifact.slot)
                        group["documents"] += 1
                    del payload
                    completed.append(artifact.slot)
                advance = completed[-1] if completed else None
                if interrupted is None and skipped:
                    latest_skip = max(skipped)
                    if advance is None or latest_skip > advance:
                        advance = latest_skip
                if advance:
                    pending[stream] = advance
                stream_stats[stream] = {
                    "checkpoint_before": checkpoints.get(stream),
                    "checkpoint_after": pending.get(stream, checkpoints.get(stream)),
                    "files_processed": len(completed),
                    "files_selected": len(selected),
                    "skipped_slots": sorted(skipped)[:32],
                    "skipped_slot_count": len(skipped),
                    "latest_slot": artifacts[-1].slot if artifacts else None,
                    "index_sha256": index_snapshot_hashes[stream],
                }
                if interrupted:
                    # Not a round-level error: the other stream is unaffected
                    # and this cursor simply retries the same slot next run.
                    stream_stats[stream]["artifact_unavailable"] = interrupted
            except Exception as exc:
                # Stream-scoped, never shared. A translation-stream outage used
                # to fail the standard stream's checkpoint with it.
                stream_errors[stream] = redact_secrets(exc)[:300]
                stream_stats[stream] = {
                    "checkpoint_before": checkpoints.get(stream),
                    "error": redact_secrets(exc)[:300],
                    "index_sha256": index_snapshot_hashes.get(stream),
                }
        # Conservative routing: title-level impact and no explicit noise only; coverage is diagnostics.
        routed = [
            group
            for group in groups.values()
            if group["impact_signals"]
            and all(not row["noise_signals"] for row in group["rows"])
        ]
        max_candidates = min(
            100, max(1, int(getattr(config, "GLOBAL_EVENTS_QWEN_MAX_CANDIDATES", 100)))
        )
        registry_hash = (
            hashlib.sha256(self.source_registry_path.read_bytes()).hexdigest()
            if self.source_registry_path.exists()
            else None
        )
        ttl_hours = max(1, int(getattr(config, "GLOBAL_EVENTS_PENDING_TTL_HOURS", 48)))
        ttl_cutoff = (now - timedelta(hours=ttl_hours)).isoformat()
        # Lineage outlives the queue entries it describes by a full day so a
        # surviving candidate can never reference a pruned slot.
        source_manifest = merge_source_manifest(
            queue["source_manifest"],
            fetched_manifest,
            (now - timedelta(hours=ttl_hours + 24)).strftime("%Y%m%d%H%M%S"),
        )
        fresh_batch = build_compact_batch(
            routed,
            source_manifest_sha256=content_sha256(source_manifest),
            source_registry_sha256=registry_hash,
            producer_git_commit=producer_sha,
        )
        merged_by_id = {
            **{
                candidate["candidate_id"]: candidate
                for candidate in queue["candidates"]
            },
            # A re-fetched slot yields the same content-addressed candidate_id;
            # the newer copy simply replaces the queued one.
            **{
                candidate["candidate_id"]: candidate
                for candidate in fresh_batch["payload"]["candidates"]
            },
        }
        queued_at = {
            candidate_id: str(
                (queue["queue_state"].get(candidate_id) or {}).get("queued_at")
                or now.isoformat()
            )
            for candidate_id in merged_by_id
        }
        # Freshness over completeness: a candidate the model could not assess
        # within the TTL is dropped with a receipt, never replayed for ever at
        # the cost of today's events.
        expired = [
            candidate_id
            for candidate_id in merged_by_id
            if queued_at[candidate_id] < ttl_cutoff
        ]
        for candidate_id in expired:
            merged_by_id.pop(candidate_id)
        # Newest first, so a backlog never delays the current hour's events.
        merged = sorted(
            merged_by_id.values(),
            key=lambda item: (
                item["observation_window"]["first_slot"],
                -item["routing_rank"],
                item["candidate_id"],
            ),
            reverse=True,
        )
        attempts_by_id = {
            candidate_id: int(state.get("attempts", 0))
            for candidate_id, state in queue["queue_state"].items()
            if candidate_id in merged_by_id
        }
        full_batch = candidate_batch_slice(fresh_batch, merged)
        # Persist the whole cohort before any model request. No source
        # checkpoint or raw-success marker exists yet.
        self._save_queue(
            {
                "candidates": merged,
                "queue_state": {
                    candidate["candidate_id"]: {
                        "attempts": attempts_by_id.get(candidate["candidate_id"], 0),
                        "queued_at": queued_at[candidate["candidate_id"]],
                    }
                    for candidate in merged
                },
                "source_manifest": source_manifest,
            }
        )
        all_candidates = full_batch["payload"]["candidates"]
        batch = candidate_batch_slice(full_batch, all_candidates[:max_candidates])
        deferred_count = max(0, len(all_candidates) - max_candidates)
        errors: list[str] = []
        if (
            len(stream_errors) == len(SOURCE_INDEXES)
            and not all_candidates
            and not queue["candidates"]
        ):
            # Nothing fetched, nothing queued: a genuine total source outage
            # still fails closed instead of writing a cheerful empty receipt.
            errors.append(
                "; ".join(f"{name}: {text}" for name, text in sorted(stream_errors.items()))
            )
        stage1: dict[str, Any] | None = None
        if batch["payload"]["candidates"] and not errors:
            try:
                stage1 = self._assess_in_chunks(
                    batch["payload"]["candidates"], attempts_by_id
                )
            except Exception as exc:
                errors.append(f"stage1: {redact_secrets(exc)[:300]}")
                # Never upload an invalid/fake Stage1 artifact. The compact
                # batch and failed manifest/receipt remain auditable instead.
                stage1 = None
        elif not errors:
            stage1 = {"assessments": []}
            # Migration 389 requires an accepted run to carry a response hash;
            # for a deterministic no-candidate run this is the canonical empty
            # Stage1 artifact rather than a fabricated model response.
            self._raw_response_sha256 = content_sha256(stage1)
        run_dir = (
            Path(config.LOCAL_DATA_DIR)
            / self.name
            / "handoff"
            / datetime.now(UTC).strftime("%Y/%m/%d")
        )
        batch_path = run_dir / f"{batch['batch_id']}.json"
        immutable_write(batch_path, batch)
        batch_object_sha256 = artifact_sha256(batch_path)
        finished_at = datetime.now(UTC).isoformat()
        run_manifest_path = run_dir / f"{run_id}.json"
        run_manifest = None
        if stage1 is not None and not errors:
            valid_count = len(stage1["assessments"])
            rejected_count = len(self._stage1_validation_rejections)
            if rejected_count == 0:
                validation_status = "accepted_all"
                traditional_chinese_gate = "canonical_all_passed"
            elif valid_count == 0:
                validation_status = "accepted_all_rejected"
                traditional_chinese_gate = "canonical_survivors_passed"
            else:
                validation_status = "accepted_partial"
                traditional_chinese_gate = "canonical_survivors_passed"
            run_manifest = {
                "schema_version": STAGE1_RUN_SCHEMA_VERSION,
                "run_id": run_id,
                "status": "accepted",
                "started_at": started_at,
                "finished_at": finished_at,
                "input_batch_id": batch["batch_id"],
                "input_content_sha256": batch["content_sha256"],
                "input_contract": "compact-candidate-batch-v2",
                "lineage_complete": True,
                "archive_eligible": True,
                "production_publishable": False,
                "candidate_count": batch["payload"]["candidate_count"],
                "valid_assessment_count": valid_count,
                "rejected_assessment_count": rejected_count,
                # valid + rejected + unassessed == candidate_count. Isolated
                # chunks are the third bucket introduced by chunk-level
                # recovery; without it the accounting no longer closes.
                "unassessed_candidate_count": (
                    batch["payload"]["candidate_count"] - valid_count - rejected_count
                ),
                "validation_status": validation_status,
                "model": getattr(
                    config, "GLOBAL_EVENTS_QWEN_MODEL", "qwen/qwen3.7-flash"
                ),
                "prompt_version": STAGE1_PROMPT_VERSION,
                "output_schema_version": "stage1-assessment-v2",
                "output_artifact_sha256": content_sha256(stage1),
                "raw_response_sha256": self._raw_response_sha256,
                "candidate_batch_sha256": batch["content_sha256"],
                "traditionalization_policy_version": TRADITIONALIZATION_POLICY_VERSION,
                "traditional_chinese_gate": traditional_chinese_gate,
                "normalization_lineage": self._normalization_lineage,
                "validation_rejections": self._stage1_validation_rejections,
                "validation_diagnostics": self._stage1_validation_diagnostics,
                "source_warning": "title and GDELT metadata only; no article full text",
                "stage1_observation": self._stage1_observation,
                "usage": self._stage1_usage,
                "result": stage1,
            }
            immutable_write(run_manifest_path, run_manifest)
        run_object_sha256 = artifact_sha256(run_manifest_path) if run_manifest else None
        batch_object_key = f"global_events/handoff/batches/{batch_path.name}"
        run_object_key = f"global_events/handoff/runs/{run_id}.json"
        manifest_object_key = (
            f"global_events/handoff/manifests/{batch_path.stem}.{run_id}.manifest.json"
        )
        manifest = {
            "schema_version": "global-events/handoff-manifest/v1",
            "batch_id": batch["batch_id"],
            "run_id": run_id,
            "run_sha256": run_object_sha256,
            "batch_object_key": batch_object_key,
            "run_object_key": run_object_key,
            "manifest_object_key": manifest_object_key,
            "batch_key": batch_object_key,
            "run_key": run_object_key,
            "batch_sha256": batch_object_sha256,
            "batch_content_sha256": batch["content_sha256"],
            "stage1_sha256": content_sha256(stage1) if stage1 is not None else None,
            # This round's downloads only. Accumulating them across a 48h queue
            # would grow every receipt row without adding lineage.
            "raw_objects": raw_metadata,
            "streams": stream_stats,
            "stream_errors": stream_errors,
            "routing": {
                "selected_count": len(all_candidates),
                "assessed_limit": max_candidates,
                "deferred_count": deferred_count,
                "expired_count": len(expired),
                "expired_sample": sorted(expired)[:10],
                "pending_ttl_hours": max(
                    1, int(getattr(config, "GLOBAL_EVENTS_PENDING_TTL_HOURS", 48))
                ),
                "released_pending_count": 0,
                "retried_candidate_count": 0,
                # Refused by provider content inspection: published as pending
                # with an explicit reason and drained (not retried forever).
                "ai_rejected_count": len(self._stage1_rejections),
                "ai_rejected": [
                    {"candidate_id": candidate_id, **summary}
                    for candidate_id, summary in sorted(self._stage1_rejections.items())
                ][:20],
            },
            "stage1_chunks": dict(self._stage1_chunk_stats),
            "stage1_observation": self._stage1_observation,
            "collector_version": build_version,
            "collector_version_source": build_version_source,
            "created_at": datetime.now(UTC).isoformat(),
            "archive_eligible": True if run_manifest is not None else False,
            "production_publishable": False,
            "db_contract_status": "migration_389_receipts",
        }
        handoff_ok = False
        source_or_stage1_failed = bool(errors)
        if run_manifest is not None:
            handoff_ok = self._upload_handoff(
                batch_path, run_manifest_path, manifest, run_id
            )
        if not handoff_ok:
            if not errors:
                errors.append("handoff: S3 manifest-last upload unavailable or failed")
        elif not errors:
            shipped = {
                candidate["candidate_id"] for candidate in batch["payload"]["candidates"]
            }
            blamed = set(self._stage1_failed_candidate_ids)
            unreached = set(self._stage1_deferred_candidate_ids)
            resolved = shipped - blamed - unreached
            released = set()
            next_attempts = dict(attempts_by_id)
            for candidate_id in blamed:
                attempts = next_attempts.get(candidate_id, 0) + 1
                next_attempts[candidate_id] = attempts
                if attempts >= STAGE1_CHUNK_RELEASE_ATTEMPTS:
                    # Already published this round as assessment_status=pending
                    # with every assessment field NULL. Letting it go is what
                    # keeps one unassessable cohort from freezing the queue.
                    released.add(candidate_id)
            drained = resolved | released
            # Both end states are final: published once with a plain reason,
            # then out of the queue (no hourly resend, no silent TTL expiry).
            self._unassessed_notes = {
                **{candidate_id: "model_failed" for candidate_id in released},
                **{
                    candidate_id: "provider_rejected"
                    for candidate_id in self._stage1_rejections
                },
            }
            manifest["routing"]["released_pending_count"] = len(released)
            manifest["routing"]["retried_candidate_count"] = len(blamed - released)
            remaining = [
                candidate
                for candidate in all_candidates
                if candidate["candidate_id"] not in drained
            ]
            self._pending_queue = {
                "candidates": remaining,
                "queue_state": {
                    candidate["candidate_id"]: {
                        "attempts": next_attempts.get(candidate["candidate_id"], 0),
                        "queued_at": queued_at[candidate["candidate_id"]],
                    }
                    for candidate in remaining
                },
                "source_manifest": source_manifest,
            }
            # The source cursor is no longer hostage to the assessment queue:
            # files that were fetched, parsed and durably queued are done.
            self._pending_checkpoints = pending
            self._pending_success_raw = [str(path) for path in raw_paths]
        manifest["archive_eligible"] = bool(handoff_ok and not errors)
        # Migration 389 deliberately exposes only terminal accepted/failed
        # states; source gaps and handoff failures are failed receipts, not a
        # third partial state.
        run_status = "failed" if errors else "accepted"
        batch_receipt = {
            "_type": "collector_batch",
            "batch_id": batch["batch_id"],
            "schema_version": batch["schema_version"],
            "content_sha256": batch["content_sha256"],
            "observation_first_slot": batch["payload"]["observation_window"][
                "first_slot"
            ],
            "observation_last_slot": batch["payload"]["observation_window"][
                "last_slot"
            ],
            "source_manifest_sha256": batch["payload"]["source_manifest_sha256"],
            "source_registry_sha256": batch["payload"]["source_registry_sha256"],
            "producer_name": batch["payload"]["producer"]["name"],
            "producer_profile_version": batch["payload"]["producer"]["profile_version"],
            "extractor_profile_version": batch["payload"]["producer"][
                "extractor_profile_version"
            ],
            "candidate_id_version": batch["payload"]["producer"][
                "candidate_id_version"
            ],
            "producer_git_commit": batch["payload"]["producer"]["git_commit"],
            "candidate_count": batch["payload"]["candidate_count"],
            "artifact_repo": "ianlkl11234s/pulse-intel-workbench",
            "artifact_path": f"batches/{datetime.now(UTC):%Y/%m/%d}/{batch['batch_id']}.json",
            "archive_eligible": bool(handoff_ok and not errors),
            "production_publishable": False,
            "receipt": manifest,
        }
        run_receipt = {
            "_type": "collector_run",
            "run_id": run_id,
            "batch_id": batch["batch_id"] if run_status == "accepted" else None,
            "status": run_status,
            "model": getattr(config, "GLOBAL_EVENTS_QWEN_MODEL", "qwen/qwen3.7-flash"),
            "prompt_version": STAGE1_PROMPT_VERSION,
            "output_schema_version": "stage1-assessment-v2",
            "started_at": started_at,
            "finished_at": finished_at,
            "candidate_count": batch["payload"]["candidate_count"],
            "input_content_sha256": batch["content_sha256"],
            "output_artifact_sha256": content_sha256(stage1) if stage1 else None,
            "raw_response_sha256": self._raw_response_sha256,
            "archive_eligible": bool(handoff_ok and not errors),
            "production_publishable": False,
            "error_type": (
                "source_or_stage1_failed"
                if source_or_stage1_failed
                else ("handoff_failed" if not handoff_ok else None)
            ),
            "error_message": "; ".join(errors) if errors else None,
            "receipt": manifest,
        }
        # A failed receipt must not reserve the content-addressed batch key;
        # retrying the same source content must be able to insert an accepted
        # batch later. Accepted runs atomically carry exactly batch + run.
        self._supabase_receipts = (
            [batch_receipt, run_receipt] if run_status == "accepted" else [run_receipt]
        )
        cleanup_stats = self._cleanup_local_artifacts()
        manifest["local_cleanup"] = cleanup_stats
        gazetteer = self._save_gazetteer(stored_gazetteer, observed_gazetteer)
        result = {
            "data": [
                {
                    "batch_id": batch["batch_id"],
                    "content_sha256": batch["content_sha256"],
                    "stage1_count": len(stage1["assessments"]) if stage1 else 0,
                    "production_publishable": False,
                }
            ],
            "streams": stream_stats,
            "candidate_count": len(batch["payload"]["candidates"]),
            "deferred_candidate_count": deferred_count,
            "_candidate_display_records": (
                candidate_display_records(
                    batch,
                    stage1,
                    finished_at,
                    self._assessment_times,
                    gazetteer,
                    unassessed=self._unassessed_notes,
                    send_assessment_note=bool(
                        getattr(config, "GLOBAL_EVENTS_ASSESSMENT_NOTE_ENABLED", False)
                    ),
                )
                if handoff_ok and stage1 is not None and not errors
                else []
            ),
            "gazetteer_size": len(gazetteer),
            "handoff_manifest": manifest,
            "_supabase_receipts": self._supabase_receipts,
            "db_contract_status": "migration_389_receipts",
            "stream_errors": stream_errors,
            "queued_candidate_count": len(all_candidates),
            "expired_candidate_count": len(expired),
            "stage1_chunks": dict(self._stage1_chunk_stats),
            "health": {
                "status": "ERROR" if errors else "OK",
                "freshness": "UNKNOWN" if not pending else "CURRENT",
            },
        }
        if errors:
            result["_collector_error"] = "; ".join(errors)
        return result

    def _request_embeddings(self, texts: list[str]) -> list[list[float]]:
        """OpenRouter embeddings for one batch (<= 50 texts), same retry policy as Stage1."""
        key = os.environ.get("OPENROUTER_API_KEY", "").strip()
        if not key:
            raise RuntimeError("OPENROUTER_API_KEY is required for semantic links")
        request_kwargs = {
            "headers": {
                "Authorization": f"Bearer {key}",
                "Content-Type": "application/json",
            },
            "json": {"model": global_event_links.EMBEDDING_MODEL, "input": texts},
            "timeout": max(30, int(getattr(config, "GLOBAL_EVENTS_QWEN_TIMEOUT", 90))),
        }
        for attempt in range(OPENROUTER_MAX_ATTEMPTS):
            error_response: Any = None
            try:
                response = self._session.post(
                    "https://openrouter.ai/api/v1/embeddings", **request_kwargs
                )
                response.raise_for_status()
                break
            except requests.HTTPError as exc:
                error_response = exc.response if exc.response is not None else None
                status = getattr(error_response, "status_code", None)
                summary = openrouter_error_summary(error_response)
                logger.warning(
                    "OpenRouter embeddings HTTP %s (texts=%d): %s",
                    status,
                    len(texts),
                    json.dumps(summary, ensure_ascii=False, sort_keys=True),
                )
                if (
                    status not in RETRYABLE_STATUS_CODES
                    or attempt + 1 >= OPENROUTER_MAX_ATTEMPTS
                ):
                    raise requests.HTTPError(
                        f"OpenRouter embeddings HTTP {status}: "
                        + json.dumps(summary, ensure_ascii=False, sort_keys=True),
                        response=error_response,
                    ) from exc
                last_error: Exception = exc
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt + 1 >= OPENROUTER_MAX_ATTEMPTS:
                    raise
                last_error = exc
            delay = http_retry_delay(attempt, error_response)
            logger.warning(
                "OpenRouter embeddings transient failure; retrying attempt %d/%d in %.1fs: %s",
                attempt + 2,
                OPENROUTER_MAX_ATTEMPTS,
                delay,
                str(last_error)[:200],
            )
            time.sleep(delay)
        payload = response.json()
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, list) or len(data) != len(texts):
            raise ValueError(
                f"OpenRouter embeddings returned {len(data) if isinstance(data, list) else 'no'} "
                f"vectors for {len(texts)} inputs"
            )
        ordered = sorted(data, key=lambda item: item.get("index", 0))
        usage = payload.get("usage") or {}
        self._semantic_usage["requests"] += 1
        self._semantic_usage["input_units"] += int(usage.get("prompt_tokens") or 0)
        self._semantic_usage["cost_usd"] += float(usage.get("cost") or 0)
        return [item.get("embedding") for item in ordered]

    def _semantic_links_step(self, stats: dict[str, Any]) -> dict[str, Any] | None:
        """Migration-580 links after the candidate write committed. Never raises.

        Runs only when the flag is on and this round succeeded, so links follow
        ingest_global_event_candidates. Every failure is logged and retried next
        round from the on-disk state; the candidate write is already done.
        """
        if not getattr(config, "GLOBAL_EVENTS_SEMANTIC_LINKS_ENABLED", False):
            return None
        if "error" in stats:
            return {"status": "skipped", "reason": "collector round failed"}
        self._semantic_usage = {"requests": 0, "input_units": 0, "cost_usd": 0.0}
        try:
            upload_fn = None
            if config.S3_BUCKET:
                from storage.s3 import S3Storage

                upload_fn = S3Storage().upload_file
            writer = self.supabase_writer
            summary = global_event_links.run_semantic_links(
                stats.get("_candidate_display_records") or [],
                state_path=self.semantic_links_state_path,
                outbox_dir=self.semantic_links_outbox_path,
                embed_fn=self._request_embeddings,
                write_fn=writer.ingest_global_event_candidate_links if writer else None,
                upload_fn=upload_fn,
                run_id=f"links_{uuid.uuid4().hex}",
                # Un-uploaded artifacts are the only permanent copy of their
                # vectors: keep two weeks (~10 MB/day) before giving up, not the
                # 3-day handoff retention.
                outbox_retention_days=max(14, int(config.get_retention_days(self.name))),
            )
        except Exception as exc:  # noqa: BLE001 - must not fail the candidate round
            logger.exception("global_events semantic links failed")
            summary = {"status": "error", "error": redact_secrets(exc)[:300]}
        summary["usage"] = dict(self._semantic_usage)
        if summary.get("status") != "ok":
            logger.warning(
                "global_events semantic links %s: %s",
                summary.get("status"),
                json.dumps(
                    {k: summary.get(k) for k in ("error", "embed_error", "s3_error", "db_error")},
                    ensure_ascii=False,
                ),
            )
        return summary

    def run(self) -> dict[str, Any]:
        stats = super().run()
        if "error" not in stats and self._pending_queue is not None:
            # Queue first, then the cursor, then the raw-success markers. A
            # crash between any two steps only re-derives candidates that are
            # content-addressed and idempotent on ingest.
            self._save_queue(self._pending_queue)
            self._save_checkpoints(self._pending_checkpoints)
            for path in self._pending_success_raw:
                marker = Path(path).with_suffix(".success")
                if Path(path).exists():
                    marker.touch()
        self._pending_checkpoints = {}
        self._pending_queue = None
        self._pending_success_raw = []
        semantic = self._semantic_links_step(stats)
        if semantic is not None:
            stats["semantic_links"] = semantic
        return stats


if __name__ == "__main__":
    print(json.dumps(GlobalEventsCollector().run(), ensure_ascii=False, indent=2))
