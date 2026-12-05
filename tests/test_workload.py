"""Unit tests for the deterministic workload generator (task 2.1)."""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime
from pathlib import Path

import pytest
from benchmark.workload import (
    WorkloadDataset,
    dataset_hash,
    generate_workload,
    hash_manifest_text,
    manifest_dict,
    manifest_json,
    write_manifest,
)
from flowbench.config.loader import load_profile
from flowbench.config.models import WorkloadConfig
from flowbench.contract import (
    DuplicateMode,
    classify_duplicate_modes,
    payload_hash,
    validate_lead_event,
)


def _config(
    *,
    events: int = 100,
    seed: int = 20261203,
    dup: float = 10.0,
    repeat: float = 5.0,
    invalid: float = 5.0,
) -> WorkloadConfig:
    return WorkloadConfig(
        events=events,
        concurrency=3,
        seed=seed,
        duplicate_delivery_pct=dup,
        repeat_lead_pct=repeat,
        invalid_pct=invalid,
        enrichment_latency_ms=25,
    )


@pytest.fixture(scope="module")
def small_dataset() -> WorkloadDataset:
    return generate_workload(load_profile("small").workload)


def test_small_profile_counts_are_exact(small_dataset: WorkloadDataset) -> None:
    assert small_dataset.total_events == 100
    assert small_dataset.unique_count == 90
    assert small_dataset.repeat_lead_count == 5
    assert small_dataset.duplicate_delivery_count == 10
    assert small_dataset.invalid_count == 5
    flagged = [e for e in small_dataset.events if e.deliveries == 2]
    assert len(flagged) == 10
    assert all(e.duplicate_mode is DuplicateMode.DUPLICATE_DELIVERY for e in flagged)
    modes = Counter(e.duplicate_mode.value for e in small_dataset.events)
    assert modes["duplicate_delivery"] == 10
    assert modes["repeat_lead"] <= small_dataset.repeat_lead_count
    assert sum(modes.values()) == 100


def test_same_seed_produces_byte_identical_manifest(
    small_dataset: WorkloadDataset,
) -> None:
    again = generate_workload(load_profile("small").workload)
    assert manifest_json(again) == manifest_json(small_dataset)
    manifest = manifest_dict(small_dataset)
    assert manifest["contract_version"] == "lead-crm/v1"
    assert manifest["seed"] == small_dataset.seed


def test_different_seed_produces_a_different_manifest() -> None:
    first = manifest_json(generate_workload(_config(seed=1)))
    second = manifest_json(generate_workload(_config(seed=2)))
    assert first != second


def test_sequences_and_event_identities(small_dataset: WorkloadDataset) -> None:
    sequences = [e.sequence for e in small_dataset.events]
    assert sequences == list(range(100))
    # Distinct dataset events: event_id is the row identity (PK), so all
    # 100 ids are unique; duplicates are delivery flags, not rows.
    assert len({e.event_id for e in small_dataset.events}) == 100


def test_validity_and_hashes(small_dataset: WorkloadDataset) -> None:
    valid = 0
    for event in small_dataset.events:
        result = validate_lead_event(event.payload)
        if result.event is not None:
            valid += 1
            assert event.payload_hash == payload_hash(result.event)
            assert event.base_outcome["event_valid"] is True
            assert event.base_outcome["business_key"] == result.event.business_key
        else:
            assert event.payload_hash is None
            assert event.base_outcome["event_valid"] is False
            assert event.base_outcome["schema"] == "base-outcome/v1"
    assert valid == 95
    assert 100 - valid == small_dataset.invalid_count


def test_modes_match_recomputed_classification(small_dataset: WorkloadDataset) -> None:
    parsed = []
    for event in small_dataset.events:
        result = validate_lead_event(event.payload)
        if result.event is not None:
            parsed.append(result.event)
    recomputed = classify_duplicate_modes(parsed)
    declared = [
        e.duplicate_mode
        for e in small_dataset.events
        if validate_lead_event(e.payload).event is not None and e.deliveries == 1
    ]
    unflagged = [
        mode
        for event, mode in zip(
            (e for e in small_dataset.events if validate_lead_event(e.payload).ok),
            recomputed,
            strict=True,
        )
        if event.deliveries == 1
    ]
    assert declared == unflagged


def test_repeat_leads_share_email_and_arrive_later(
    small_dataset: WorkloadDataset,
) -> None:
    # Construction invariant: repeats are created after all uniques
    # (event_id counters unique_count+1 .. unique_count+repeat_count) with a
    # strictly later received_at than their source lead. Classification by
    # sequence order may label the source as the repeat when shuffling puts
    # the repeat first (out-of-order delivery, B7) — that is expected.
    from flowbench.contract import LeadEvent

    parsed_by_id: dict[str, LeadEvent] = {}
    groups: dict[str, list[datetime]] = {}
    ids_by_key: dict[str, set[str]] = {}
    for event in small_dataset.events:
        result = validate_lead_event(event.payload)
        if result.event is None:
            continue
        parsed_by_id.setdefault(event.event_id, result.event)
        groups.setdefault(result.event.business_key, []).append(result.event.received_at)
        ids_by_key.setdefault(result.event.business_key, set()).add(event.event_id)

    repeats_by_mode = [
        e for e in small_dataset.events if e.duplicate_mode is DuplicateMode.REPEAT_LEAD
    ]
    assert len(repeats_by_mode) == small_dataset.repeat_lead_count

    first_repeat = small_dataset.unique_count + 1
    last_repeat = small_dataset.unique_count + small_dataset.repeat_lead_count
    for numeric_id in range(first_repeat, last_repeat + 1):
        constructed = parsed_by_id[f"evt-{numeric_id:06d}"]
        assert len(ids_by_key[constructed.business_key]) >= 2
        assert constructed.received_at > min(groups[constructed.business_key])


def test_percentages_are_within_one_event() -> None:
    for events, dup, repeat, invalid in [
        (100, 10.0, 5.0, 5.0),
        (10, 10.0, 10.0, 10.0),
        (3, 33.0, 0.0, 0.0),
        (1000, 10.0, 5.0, 5.0),
        (7, 40.0, 0.0, 40.0),
    ]:
        dataset = generate_workload(_config(events=events, dup=dup, repeat=repeat, invalid=invalid))
        assert dataset.total_events == events
        assert abs(dataset.duplicate_delivery_count - events * dup / 100) <= 1
        assert abs(dataset.repeat_lead_count - events * repeat / 100) <= 1
        assert abs(dataset.invalid_count - events * invalid / 100) <= 1


def test_zero_percentages_give_all_unique_valid_events() -> None:
    dataset = generate_workload(_config(events=20, dup=0.0, repeat=0.0, invalid=0.0))
    assert dataset.unique_count == 20
    assert all(e.duplicate_mode is DuplicateMode.NONE for e in dataset.events)
    assert all(e.deliveries == 1 for e in dataset.events)
    assert all(validate_lead_event(e.payload).ok for e in dataset.events)


def test_rounding_overflow_and_missing_unique_base_fail_explicitly() -> None:
    with pytest.raises(ValueError, match="duplicate_delivery count"):
        generate_workload(_config(events=3, dup=50.0, repeat=0.0, invalid=50.0))
    with pytest.raises(ValueError, match="repeat_lead count"):
        generate_workload(_config(events=10, dup=0.0, repeat=35.0, invalid=65.0))
    with pytest.raises(ValueError, match="at least one unique"):
        generate_workload(_config(events=10, dup=0.0, repeat=100.0, invalid=0.0))


def test_write_manifest_round_trips(tmp_path: Path) -> None:
    dataset = generate_workload(_config(events=25))
    path = write_manifest(dataset, tmp_path / "nested" / "manifest.json")
    text = path.read_text(encoding="utf-8")
    assert text == manifest_json(dataset)
    parsed = json.loads(text)
    assert len(parsed["events"]) == 25
    assert parsed["counts"] == {
        "unique": dataset.unique_count,
        "repeat_lead": dataset.repeat_lead_count,
        "duplicate_delivery": dataset.duplicate_delivery_count,
        "invalid": dataset.invalid_count,
    }
    # Canonical form: sorted top-level keys.
    keys = list(parsed.keys())
    assert keys == sorted(keys)


GOLDEN_SMALL_DATASET_HASH = "d18abaf3934198509341d27b75bb050443d2062c9874f0a6e60c07feed1a9297"


def test_dataset_hash_is_pinned_and_stable(small_dataset: WorkloadDataset) -> None:
    assert dataset_hash(small_dataset) == GOLDEN_SMALL_DATASET_HASH
    assert hash_manifest_text(manifest_json(small_dataset)) == (GOLDEN_SMALL_DATASET_HASH)
    # Reloading the manifest JSON and re-dumping canonically is byte-stable.
    parsed = json.loads(manifest_json(small_dataset))
    redumped = json.dumps(parsed, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    assert hash_manifest_text(redumped) == GOLDEN_SMALL_DATASET_HASH


def test_tampering_is_detected_by_the_hash(small_dataset: WorkloadDataset) -> None:
    from dataclasses import replace

    first = small_dataset.events[0]
    tampered_payload = dict(first.payload)
    tampered_payload["first_name"] = "Tampered"
    tampered = replace(
        small_dataset,
        events=(replace(first, payload=tampered_payload), *small_dataset.events[1:]),
    )
    assert dataset_hash(tampered) != GOLDEN_SMALL_DATASET_HASH

    text = manifest_json(small_dataset)
    flipped = text.replace("evt-000001", "evt-000099", 1)
    assert flipped != text
    assert hash_manifest_text(flipped) != GOLDEN_SMALL_DATASET_HASH


def test_dataset_hash_is_stable_across_processes_and_hash_seeds() -> None:
    import os
    import subprocess
    import sys

    code = (
        "from flowbench.config.loader import load_profile\n"
        "from benchmark.workload import dataset_hash, generate_workload\n"
        "print(dataset_hash(generate_workload(load_profile('small').workload)))\n"
    )
    hashes = set()
    for seed in ("0", "999"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        completed = subprocess.run(
            [sys.executable, "-c", code],
            cwd=Path(__file__).resolve().parents[1],
            env=env,
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
        )
        hashes.add(completed.stdout.strip())
    assert hashes == {GOLDEN_SMALL_DATASET_HASH}
