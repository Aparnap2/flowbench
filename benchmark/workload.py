"""Deterministic workload generator (task 2.1).

Generates the benchmark dataset from a frozen profile workload config:
unique valid leads, repeat leads (new ``event_id``, same normalized email),
and invalid events (deliberate contract violations). The dataset holds
*distinct* events — ``bench.workload_events`` is keyed by ``event_id``, so a
duplicate delivery cannot be a second row. Instead,
``duplicate_delivery_pct`` flags that share of valid events for double
delivery (``deliveries=2`` in the manifest; D8); the controller performs
the extra delivery at run time. Properties (D8, D12, D21):

* the same seed and parameters always produce a byte-identical manifest,
  on any machine and any Python version — sampling uses a local SplitMix64
  generator, never :mod:`random` (whose helper algorithms may change
  between Python versions) and never hash randomization;
* percentages convert to counts with round-half-up, so each realized share
  is within one event of the configured percentage;
* ordering is stable: events are created in a fixed consumption order,
  deterministically shuffled, then assigned ``sequence`` 0..N-1.

Each event carries a ``base-outcome/v1`` record (D76): invalid events store
the evaluator's rejected expectation; valid events store their normalized
canonical event and business key. The enriched expectation is finalized by
scenario policy plus observed enrichment at verification time (D23), so it
is intentionally not frozen here — Mockoon catalogue data (task 3.1) does
not exist yet and must not be pre-empted by generator guesses.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
import unicodedata
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final

import psycopg
from flowbench.config.models import WorkloadConfig
from flowbench.contract import (
    CONTRACT_VERSION,
    COUNTRY_CODES,
    SOURCES,
    DuplicateMode,
    canonical_dict,
    classify_duplicate_modes,
    payload_hash,
    scenario_expected_outcome,
    validate_lead_event,
)
from flowbench.contract.models import LeadEvent
from psycopg.types.json import Jsonb

__all__ = [
    "BASE_OUTCOME_SCHEMA",
    "DatasetMismatchError",
    "GeneratedEvent",
    "WorkloadDataset",
    "assert_run_matches_dataset",
    "dataset_hash",
    "generate_workload",
    "hash_manifest_text",
    "manifest_dict",
    "manifest_json",
    "persist_workload_events",
    "record_dataset_hash",
    "write_manifest",
]

BASE_OUTCOME_SCHEMA: Final = "base-outcome/v1"
_GENERATOR_ID: Final = "benchmark.workload/v1"
_BASE_TIME: Final = datetime(2026, 12, 4, 5, 0, 0, tzinfo=UTC)
_MASK64: Final = (1 << 64) - 1

FIRST_NAMES: Final[tuple[str, ...]] = (
    "Ada",
    "Alan",
    "Amara",
    "André",
    "Anita",
    "Arjun",
    "Beatriz",
    "Björn",
    "Camille",
    "Carlos",
    "Chloé",
    "David",
    "Deepa",
    "Dmitri",
    "Elena",
    "Emmanuel",
    "Fatima",
    "François",
    "Grace",
    "Hannah",
    "Hassan",
    "Ingrid",
    "Irene",
    "Javier",
    "José",
    "Kenji",
    "Kwame",
    "Lars",
    "Lucía",
    "Marta",
    "Mateo",
    "Mei",
    "Nadia",
    "Nikolai",
    "Olga",
    "Omar",
    "Priya",
    "Renée",
    "Sana",
    "Søren",
    "Stefan",
    "Tomás",
    "Ursula",
    "Viktor",
    "Wanjiru",
    "Ximena",
    "Yuki",
    "Zara",
    "Zoë",
    "Łukasz",
)
LAST_NAMES: Final[tuple[str, ...]] = (
    "Okafor",
    "Novak",
    "Garcia",
    "Müller",
    "Tanaka",
    "Haddad",
    "Kowalski",
    "Rossi",
    "Dubois",
    "Nakamura",
    "Petrov",
    "Andersen",
    "Moreau",
    "Costa",
    "Reyes",
    "Lindqvist",
    "O'Brien",
    "Sharma",
    "Ivanov",
    "Kim",
    "Mbeki",
    "Nowak",
    "Silva",
    "Ferrara",
    "Weber",
    "Ali",
    "Bergström",
    "Castillo",
    "Demir",
    "Eriksen",
    "Fischer",
    "Gomez",
    "Horvat",
    "Ionescu",
    "Jansen",
    "Kaur",
    "Lebrun",
    "Marchetti",
    "Nagy",
    "Osei",
    "Popov",
    "Quinn",
    "Rinaldi",
    "Santos",
    "Toth",
    "Urbano",
    "Varga",
    "Waweru",
    "Xu",
    "Yilmaz",
)
COMPANY_WORDS: Final[tuple[str, ...]] = (
    "Acme",
    "Northwind",
    "Analytical",
    "Riverstone",
    "Bluepeak",
    "Quantum",
    "Harbor",
    "Summit",
    "Pioneer",
    "Vertex",
    "Lumen",
    "Orbit",
    "Atlas",
    "Beacon",
    "Cobalt",
    "Delta",
    "Ember",
    "Fjord",
    "Granite",
    "Helix",
    "Juniper",
    "Lattice",
    "Meridian",
    "Nimbus",
    "Onyx",
    "Pinnacle",
    "Quartz",
    "Ridge",
    "Solstice",
    "Tundra",
    "Vector",
    "Willow",
    "Xenon",
    "Zenith",
    "Aperture",
    "Boreal",
    "Cinder",
    "Drift",
    "Everline",
    "Foundry",
    "Gateway",
    "Halcyon",
    "Intrepid",
    "Junction",
    "Keystone",
    "Lakeside",
)
COMPANY_SUFFIXES: Final[tuple[str, ...]] = (
    "Ltd",
    "Inc",
    "LLC",
    "Group",
    "Labs",
    "Systems",
    "Partners",
    "Holdings",
    "Technologies",
    "Studio",
)
TLDS: Final[tuple[str, ...]] = ("com", "io", "example", "co", "dev", "org")
JOB_TITLES: Final[tuple[str, ...]] = (
    "Head of Sales",
    "Marketing Manager",
    "Operations Lead",
    "Founder",
    "Product Manager",
    "CTO",
    "Sales Director",
    "Business Development Manager",
    "Office Manager",
    "RevOps Specialist",
)
_COUNTRIES: Final[tuple[str, ...]] = tuple(sorted(COUNTRY_CODES))
_SOURCES: Final[tuple[str, ...]] = tuple(sorted(SOURCES))
_INVALID_MUTATIONS: Final[tuple[str, ...]] = (
    "bad_email",
    "missing_email",
    "invalid_country",
    "blank_first_name",
    "bad_event_id",
    "naive_timestamp",
)


class _SplitMix64:
    """SplitMix64 PRNG: identical output on every platform/version."""

    def __init__(self, seed: int) -> None:
        self._state = (seed + 0x9E3779B97F4A7C15) & _MASK64

    def next_u64(self) -> int:
        self._state = (self._state + 0x9E3779B97F4A7C15) & _MASK64
        z = self._state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & _MASK64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & _MASK64
        return z ^ (z >> 31)

    def randint(self, low: int, high: int) -> int:
        """Inclusive integer in [low, high] (modulo reduction; deterministic)."""
        spread = high - low + 1
        return low + self.next_u64() % spread

    def choice(self, seq: Sequence[str]) -> str:
        return seq[self.randint(0, len(seq) - 1)]

    def shuffle(self, items: list[dict[str, object]]) -> None:
        for i in range(len(items) - 1, 0, -1):
            j = self.randint(0, i)
            items[i], items[j] = items[j], items[i]


@dataclass(frozen=True)
class GeneratedEvent:
    """One dataset event in final sequence order."""

    sequence: int
    event_id: str
    payload: dict[str, object]
    duplicate_mode: DuplicateMode
    deliveries: int
    payload_hash: str | None
    base_outcome: dict[str, object]

    def to_dict(self) -> dict[str, object]:
        return {
            "sequence": self.sequence,
            "event_id": self.event_id,
            "duplicate_mode": self.duplicate_mode.value,
            "deliveries": self.deliveries,
            "payload": self.payload,
            "payload_hash": self.payload_hash,
            "base_outcome": self.base_outcome,
        }


@dataclass(frozen=True)
class WorkloadDataset:
    """A complete deterministic dataset plus its generation parameters."""

    seed: int
    total_events: int
    unique_count: int
    repeat_lead_count: int
    duplicate_delivery_count: int
    invalid_count: int
    duplicate_delivery_pct: float
    repeat_lead_pct: float
    invalid_pct: float
    events: tuple[GeneratedEvent, ...]


def _count(total: int, pct: float) -> int:
    """Round-half-up percentage of ``total`` (within one event of pct)."""
    return int(total * pct / 100.0 + 0.5)


def _ascii_slug(text: str) -> str:
    folded = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()
    slug = re.sub(r"[^a-z0-9]+", "", folded.casefold())
    return slug or "lead"


def _format_ts(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _make_valid_event(
    rng: _SplitMix64,
    event_id: str,
    used_emails: set[str],
    received_at: datetime,
) -> dict[str, object]:
    first = rng.choice(FIRST_NAMES)
    last = rng.choice(LAST_NAMES)
    word = rng.choice(COMPANY_WORDS)
    suffix = rng.choice(COMPANY_SUFFIXES)
    tld = rng.choice(TLDS)
    company_name = f"{word} {suffix}"
    domain = f"{_ascii_slug(word)}.{tld}"
    local = f"{_ascii_slug(first)}.{_ascii_slug(last)}"
    email = f"{local}@{domain}"
    k = 2
    while email.strip().casefold() in used_emails:
        email = f"{local}{k}@{domain}"
        k += 1
    used_emails.add(email.strip().casefold())

    raw: dict[str, object] = {
        "event_id": event_id,
        "contract_version": CONTRACT_VERSION,
        "email": email,
        "first_name": first,
        "last_name": last,
        "company_name": company_name,
        "company_domain": domain,
        "country": rng.choice(_COUNTRIES),
        "received_at": _format_ts(received_at),
    }
    if rng.randint(0, 99) < 70:
        raw["job_title"] = rng.choice(JOB_TITLES)
    if rng.randint(0, 99) < 50:
        raw["source"] = rng.choice(_SOURCES)
    if rng.randint(0, 99) < 30:
        # Messy-but-valid variant: implementations must normalize identically.
        raw["email"] = f"  {str(raw['email']).upper()} "
        raw["country"] = str(raw["country"]).lower()
    return raw


def _apply_invalid_mutation(mutation: str, raw: dict[str, object]) -> None:
    if mutation == "bad_email":
        raw["email"] = str(raw["email"]).strip().split("@")[0]
    elif mutation == "missing_email":
        del raw["email"]
    elif mutation == "invalid_country":
        raw["country"] = "XX"
    elif mutation == "blank_first_name":
        raw["first_name"] = "   "
    elif mutation == "bad_event_id":
        raw["event_id"] = f"{raw['event_id']} bad"
    elif mutation == "naive_timestamp":
        raw["received_at"] = str(raw["received_at"]).removesuffix("Z")
    else:  # pragma: no cover - guarded by _INVALID_MUTATIONS
        raise AssertionError(f"unknown mutation {mutation!r}")


def _base_outcome(
    raw: Mapping[str, object], parsed: LeadEvent | None, errors: tuple[Any, ...]
) -> dict[str, object]:
    if parsed is None:
        outcome = scenario_expected_outcome(raw, (), "none")
        return {
            "schema": BASE_OUTCOME_SCHEMA,
            "event_valid": False,
            "business_key": None,
            "validation_codes": [e.code for e in errors],
            "normalized_event": None,
            "expected_outcome": outcome.to_dict(),
        }
    return {
        "schema": BASE_OUTCOME_SCHEMA,
        "event_valid": True,
        "business_key": parsed.business_key,
        "validation_codes": [],
        "normalized_event": canonical_dict(parsed),
        "expected_outcome": None,
    }


def generate_workload(workload: WorkloadConfig) -> WorkloadDataset:
    """Generate a deterministic dataset from a profile workload config."""
    total = workload.events
    n_dup = _count(total, workload.duplicate_delivery_pct)
    n_repeat = _count(total, workload.repeat_lead_pct)
    n_invalid = _count(total, workload.invalid_pct)
    n_valid = total - n_invalid
    n_unique = n_valid - n_repeat
    if n_unique < 0:
        raise ValueError(f"repeat_lead count ({n_repeat}) exceeds valid events ({n_valid})")
    if n_repeat > 0 and n_unique == 0:
        raise ValueError("repeat leads require at least one unique valid event")
    if n_dup > n_valid:
        raise ValueError(f"duplicate_delivery count ({n_dup}) exceeds valid events ({n_valid})")

    rng = _SplitMix64(workload.seed)
    counter = 0

    def next_event_id() -> str:
        nonlocal counter
        counter += 1
        return f"evt-{counter:06d}"

    used_emails: set[str] = set()
    created: list[dict[str, object]] = []

    uniques: list[dict[str, object]] = []
    for i in range(n_unique):
        received = _BASE_TIME + timedelta(seconds=97 * i + rng.randint(0, 60))
        raw = _make_valid_event(rng, next_event_id(), used_emails, received)
        uniques.append(raw)
        created.append(raw)

    for _ in range(n_repeat):
        source = uniques[rng.randint(0, len(uniques) - 1)]
        raw = copy.deepcopy(source)
        raw["event_id"] = next_event_id()
        source_received = datetime.fromisoformat(str(source["received_at"]).replace("Z", "+00:00"))
        raw["received_at"] = _format_ts(
            source_received + timedelta(seconds=rng.randint(3600, 86400))
        )
        if rng.randint(0, 99) < 50:
            raw["job_title"] = rng.choice(JOB_TITLES)
        created.append(raw)

    for i in range(n_invalid):
        received = _BASE_TIME + timedelta(seconds=131 * i + rng.randint(0, 60))
        raw = _make_valid_event(rng, next_event_id(), used_emails, received)
        _apply_invalid_mutation(rng.choice(_INVALID_MUTATIONS), raw)
        created.append(raw)

    # Flag a deterministic sample of valid events for double delivery.
    # Partial Fisher-Yates over indices selects n_dup distinct sources.
    valid_pool = list(uniques) + [raw for raw in created[len(uniques) : len(uniques) + n_repeat]]
    indices = list(range(len(valid_pool)))
    for i in range(n_dup):
        j = rng.randint(i, len(indices) - 1)
        indices[i], indices[j] = indices[j], indices[i]
    flagged_ids = {str(valid_pool[k].get("event_id", "")) for k in indices[:n_dup]}

    rng.shuffle(created)

    # Classify valid events in final sequence order (D8); invalid events are
    # classified by event_id identity only.
    valid_in_order: list[LeadEvent] = []
    results = []
    for raw in created:
        result = validate_lead_event(raw)
        results.append(result)
        if result.event is not None:
            valid_in_order.append(result.event)
    valid_modes = classify_duplicate_modes(valid_in_order)

    events: list[GeneratedEvent] = []
    valid_cursor = 0
    for sequence, (raw, result) in enumerate(zip(created, results, strict=True)):
        raw_event_id = str(raw.get("event_id", ""))
        deliveries = 1
        if result.event is not None:
            mode = valid_modes[valid_cursor]
            valid_cursor += 1
            if raw_event_id in flagged_ids:
                # Delivery-plan mode takes precedence: this distinct event
                # will be delivered twice (second delivery is the duplicate).
                mode = DuplicateMode.DUPLICATE_DELIVERY
                deliveries = 2
            digest: str | None = payload_hash(result.event)
            base = _base_outcome(raw, result.event, ())
        else:
            mode = DuplicateMode.NONE
            digest = None
            base = _base_outcome(raw, None, result.errors)
        events.append(
            GeneratedEvent(
                sequence=sequence,
                event_id=raw_event_id,
                payload=copy.deepcopy(raw),
                duplicate_mode=mode,
                deliveries=deliveries,
                payload_hash=digest,
                base_outcome=base,
            )
        )

    return WorkloadDataset(
        seed=workload.seed,
        total_events=total,
        unique_count=n_unique,
        repeat_lead_count=n_repeat,
        duplicate_delivery_count=n_dup,
        invalid_count=n_invalid,
        duplicate_delivery_pct=workload.duplicate_delivery_pct,
        repeat_lead_pct=workload.repeat_lead_pct,
        invalid_pct=workload.invalid_pct,
        events=tuple(events),
    )


def manifest_dict(dataset: WorkloadDataset) -> dict[str, object]:
    """Manifest as a plain dict (canonical key ordering applied on dump)."""
    return {
        "contract_version": CONTRACT_VERSION,
        "generator": _GENERATOR_ID,
        "seed": dataset.seed,
        "parameters": {
            "events": dataset.total_events,
            "duplicate_delivery_pct": dataset.duplicate_delivery_pct,
            "repeat_lead_pct": dataset.repeat_lead_pct,
            "invalid_pct": dataset.invalid_pct,
        },
        "counts": {
            "unique": dataset.unique_count,
            "repeat_lead": dataset.repeat_lead_count,
            "duplicate_delivery": dataset.duplicate_delivery_count,
            "invalid": dataset.invalid_count,
        },
        "events": [event.to_dict() for event in dataset.events],
    }


def manifest_json(dataset: WorkloadDataset) -> str:
    """Canonical manifest text: sorted keys, 2-space indent, trailing newline."""
    return json.dumps(manifest_dict(dataset), sort_keys=True, indent=2, ensure_ascii=False) + "\n"


def hash_manifest_text(text: str) -> str:
    """SHA-256 hex of exact manifest bytes (UTF-8, trailing newline included)."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def dataset_hash(dataset: WorkloadDataset) -> str:
    """Dataset hash: SHA-256 of the canonical manifest JSON (task 2.2)."""
    return hash_manifest_text(manifest_json(dataset))


class DatasetMismatchError(ValueError):
    """Raised when a stored run does not match the dataset (hash/version)."""


def record_dataset_hash(
    conn: psycopg.Connection[Any], run_id: str, dataset: WorkloadDataset
) -> str:
    """Store the dataset hash on an existing benchmark run row. Returns it."""
    digest = dataset_hash(dataset)
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE bench.benchmark_runs SET dataset_hash = %s WHERE run_id = %s",
            (digest, run_id),
        )
        if cur.rowcount != 1:
            raise DatasetMismatchError(f"benchmark run not found: {run_id!r}")
    return digest


def assert_run_matches_dataset(
    conn: psycopg.Connection[Any], run_id: str, dataset: WorkloadDataset
) -> str:
    """Refuse comparison unless stored contract version and hash match.

    Returns the verified dataset hash. Any mismatch — unknown run, wrong
    contract version, or different dataset hash — raises
    :class:`DatasetMismatchError` (D28).
    """
    row = conn.execute(
        "SELECT contract_version, dataset_hash FROM bench.benchmark_runs WHERE run_id = %s",
        (run_id,),
    ).fetchone()
    if row is None:
        raise DatasetMismatchError(f"benchmark run not found: {run_id!r}")
    stored_version, stored_hash = str(row[0]), str(row[1])
    if stored_version != CONTRACT_VERSION:
        raise DatasetMismatchError(
            f"contract version mismatch for run {run_id!r}: "
            f"stored {stored_version!r} != {CONTRACT_VERSION!r}"
        )
    computed = dataset_hash(dataset)
    if stored_hash != computed:
        raise DatasetMismatchError(
            f"dataset hash mismatch for run {run_id!r}: "
            f"stored {stored_hash!r} != computed {computed!r}"
        )
    return computed


def write_manifest(dataset: WorkloadDataset, path: Path) -> Path:
    """Write the manifest JSON to ``path`` (parent directories created)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(manifest_json(dataset), encoding="utf-8")
    return path


def persist_workload_events(
    conn: psycopg.Connection[Any], run_id: str, dataset: WorkloadDataset
) -> int:
    """Insert dataset events into ``bench.workload_events`` for an existing run.

    The caller owns the connection, role, and transaction; the benchmark
    run row must already exist (foreign key). Returns rows inserted.
    """
    rows = [
        (
            run_id,
            event.event_id,
            event.sequence,
            Jsonb(event.payload),
            json.dumps(event.base_outcome, sort_keys=True, ensure_ascii=False),
            event.duplicate_mode.value,
            "none",
        )
        for event in dataset.events
    ]
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO bench.workload_events
                (run_id, event_id, sequence, payload, base_expected_outcome,
                 duplicate_mode, fault_class)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            rows,
        )
    return len(rows)
