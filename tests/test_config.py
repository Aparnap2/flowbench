"""Unit tests for configuration loading, validation, and provenance."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from flowbench.config import (
    BenchmarkConfig,
    ConfigError,
    WorkloadConfig,
    config_hash,
    list_faults,
    list_profiles,
    load_benchmark_config,
    load_cost_model,
    load_profile,
    load_real_world,
    validate_all,
)
from flowbench.config.__main__ import main
from flowbench.config.models import (
    FAULT_SPEC,
    PRICED_FIELDS,
    FaultConfig,
    ProfileConfig,
    RealWorldModel,
)
from pydantic import ValidationError

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = REPO_ROOT / "configs"
RESEARCH_DOC = REPO_ROOT / "docs" / "research" / "real-world-pricing-and-limits.md"


def _read_yaml(path: Path) -> dict[str, Any]:
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def test_all_configuration_validates() -> None:
    counts = validate_all()
    assert counts["profiles"] == 3
    assert counts["faults"] == len(FAULT_SPEC)
    assert counts["cost_models"] == 1
    assert counts["real_world_prices"] == len(load_real_world().prices)


def test_profiles_are_named_and_aliased_uniquely() -> None:
    profiles = list_profiles()
    names = [profile.name for profile in profiles]
    aliases = [alias for profile in profiles for alias in profile.aliases]
    assert names == ["large", "medium", "small"]
    assert len(set(names)) == len(names)
    assert len(set(aliases)) == len(aliases)
    assert not set(names) & set(aliases)


def test_aliases_resolve_to_the_same_profile() -> None:
    assert load_profile("smoke").name == "small"
    assert load_profile("standard").name == "medium"
    assert load_profile("stress").name == "large"


def test_profiles_share_retry_and_delivery_policy() -> None:
    """Fairness guard: profiles may change load, never the recovery policy."""
    profiles = list_profiles()
    retry = {profile.retry.model_dump_json() for profile in profiles}
    delivery = {profile.delivery.model_dump_json() for profile in profiles}
    timeouts = {profile.timeouts.model_dump_json() for profile in profiles}
    assert len(retry) == 1
    assert len(delivery) == 1
    assert len(timeouts) == 1


def test_every_profile_uses_the_contract_version() -> None:
    for profile in list_profiles():
        assert profile.contract_version == "lead-crm/v1"


def test_workload_percentages_cannot_exceed_one_hundred() -> None:
    with pytest.raises(ValidationError, match="must be <= 100"):
        WorkloadConfig(
            events=10,
            concurrency=1,
            seed=1,
            duplicate_delivery_pct=60.0,
            repeat_lead_pct=30.0,
            invalid_pct=20.0,
            enrichment_latency_ms=10,
        )


def test_unknown_profile_keys_are_rejected() -> None:
    raw = _read_yaml(CONFIG_DIR / "small.yaml")
    raw["surprise"] = True
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        ProfileConfig.model_validate(raw)


def test_inconsistent_timeouts_are_rejected() -> None:
    raw = _read_yaml(CONFIG_DIR / "small.yaml")
    raw["timeouts"]["connect_ms"] = 20_000
    with pytest.raises(ValidationError, match="connect_ms must be <= total_ms"):
        ProfileConfig.model_validate(raw)


def test_contract_version_mismatch_is_rejected() -> None:
    raw = _read_yaml(CONFIG_DIR / "small.yaml")
    raw["contract_version"] = "lead-crm/v2"
    with pytest.raises(ValidationError, match="contract_version must be"):
        ProfileConfig.model_validate(raw)


def test_fault_matrix_matches_the_frozen_registry() -> None:
    faults = list_faults()
    assert {fault.name for fault in faults} == set(FAULT_SPEC)
    for fault in faults:
        assert fault.expected_behavior
        assert fault.mockoon_env


def test_async_interruption_faults_are_registered_as_implementation_faults() -> None:
    faults = {fault.name: fault for fault in list_faults()}
    for name in (
        "worker-interruption",
        "main-interruption",
        "crash-after-crm-write",
        "redis-interruption",
    ):
        fault = faults[name]
        assert fault.target == "implementation"
        assert fault.verified_outcome is True
        assert fault.parameters


def test_fault_parameter_types_are_enforced() -> None:
    raw = _read_yaml(CONFIG_DIR / "faults" / "rate-limit.yaml")
    raw["parameters"]["failure_status"] = "500"
    with pytest.raises(ValidationError, match="must be an HTTP status"):
        FaultConfig.model_validate(raw)


def test_fault_scenarios_cannot_invent_parameters() -> None:
    raw = _read_yaml(CONFIG_DIR / "faults" / "none.yaml")
    raw["parameters"]["surprise"] = 1
    with pytest.raises(ValidationError, match="unknown parameters"):
        FaultConfig.model_validate(raw)


def test_every_cost_value_has_provenance() -> None:
    model = load_cost_model()
    assert set(model.provenance) == set(PRICED_FIELDS)


def test_published_and_calculated_prices_require_a_source() -> None:
    model = load_cost_model()
    dump = model.model_dump(mode="python")
    dump["provenance"]["api.enrichment_per_call"]["source_id"] = None
    with pytest.raises(ValidationError, match="require a source_id"):
        type(model).model_validate(dump)


def test_provenance_cannot_reference_an_unknown_source() -> None:
    model = load_cost_model()
    dump = model.model_dump(mode="python")
    dump["provenance"]["api.enrichment_per_call"]["source_id"] = "not-a-source"
    with pytest.raises(ValidationError, match="unknown source_id"):
        type(model).model_validate(dump)


def test_crm_calls_are_not_given_an_invented_price() -> None:
    """Guard against reintroducing an arbitrary per-call CRM fee."""
    model = load_cost_model()
    assert model.api.crm_per_call == 0.0
    assert model.provenance["api.crm_per_call"].kind == "not_applicable"


def test_human_rates_are_labelled_as_estimates() -> None:
    model = load_cost_model()
    assert model.provenance["human.intervention_hour"].kind == "estimated"
    assert model.provenance["human.maintenance_hour"].kind == "estimated"


def test_every_cited_url_appears_in_the_research_document() -> None:
    doc = RESEARCH_DOC.read_text(encoding="utf-8")
    cost = load_cost_model()
    real_world = load_real_world()
    sources = [*cost.sources.values(), *real_world.sources.values()]
    for source in sources:
        if source.url is None:
            continue
        assert source.url in doc, f"source URL missing from research doc: {source.url}"


def test_research_document_records_the_access_date() -> None:
    doc = RESEARCH_DOC.read_text(encoding="utf-8")
    assert "2026-12-03" in doc
    assert load_real_world().accessed_on.isoformat() == "2026-12-03"


def test_unit_prices_reconcile_with_included_volume() -> None:
    real_world = load_real_world()
    by_id = {price.id: price for price in real_world.prices}
    pdl = by_id["pdl-pro"]
    assert pdl.list_price == pytest.approx(98.0)
    assert pdl.quantity_included == pytest.approx(350)
    assert pdl.effective_usd_per_unit == pytest.approx(0.28)

    tampered = pdl.model_dump(mode="python")
    tampered["effective_usd_per_unit"] = 0.99
    dump = real_world.model_dump(mode="python")
    dump["prices"] = [tampered if row["id"] == "pdl-pro" else row for row in dump["prices"]]
    with pytest.raises(ValidationError, match="does not match"):
        RealWorldModel.model_validate(dump)


def test_eur_prices_use_the_recorded_fx_rate() -> None:
    real_world = load_real_world()
    assert real_world.fx.rate == pytest.approx(1.0856)
    hetzner = next(price for price in real_world.prices if price.id == "hetzner-cpx02")
    assert hetzner.price_currency == "EUR"
    assert hetzner.effective_usd_per_unit == pytest.approx(0.0088 * 1.0856, rel=1e-3)


def test_economics_scenarios_reference_researched_prices() -> None:
    real_world = load_real_world()
    price_ids = {price.id for price in real_world.prices}
    for scenario in real_world.scenarios:
        assert scenario.unit_price_id in price_ids
        assert scenario.retry.max_attempts <= 3


def test_rate_limits_distinguish_unknown_from_unlimited() -> None:
    real_world = load_real_world()
    pdl = next(row for row in real_world.rate_limits if row.id == "pdl-per-key")
    assert pdl.requests_per_minute is None
    assert pdl.exhausted_status == 429
    hunter = next(row for row in real_world.rate_limits if row.id == "hunter-enrichment")
    assert hunter.exhausted_status == 403
    hubspot = next(row for row in real_world.rate_limits if row.id == "hubspot-private-free")
    assert hubspot.retry_after_header is False
    assert hubspot.burst_requests == 100


def test_config_hash_is_stable_and_input_sensitive() -> None:
    first = load_benchmark_config("small", "none")
    second = load_benchmark_config("small", "none")
    other = load_benchmark_config("medium", "none")
    assert config_hash(first) == config_hash(second)
    assert config_hash(first) != config_hash(other)


def test_environment_overrides_win(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLOWBENCH_EVENTS", "7")
    monkeypatch.setenv("FLOWBENCH_CONCURRENCY", "2")
    config = load_benchmark_config("small", "none")
    assert config.profile.workload.events == 7
    assert config.profile.workload.concurrency == 2
    assert config.profile.workload.seed == load_profile("small").workload.seed


def test_environment_override_is_still_validated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLOWBENCH_EVENTS", "0")
    with pytest.raises(ConfigError, match="invalid configuration"):
        load_benchmark_config("small", "none")


def test_complete_config_bundles_all_three_layers() -> None:
    config = load_benchmark_config("small", "rate-limit")
    assert isinstance(config, BenchmarkConfig)
    assert config.fault.name == "rate-limit"
    assert config.cost_model.api.enrichment_per_call > 0


def test_unknown_profile_has_an_actionable_error() -> None:
    with pytest.raises(ConfigError, match="available"):
        load_profile("does-not-exist")


def test_unknown_fault_has_an_actionable_error() -> None:
    with pytest.raises(ConfigError, match="available"):
        load_benchmark_config("small", "does-not-exist")


def test_cli_validate_reports_all_artifacts(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["validate"]) == 0
    output = capsys.readouterr().out
    assert output.startswith("OK: 3 profiles")
    assert f"{len(FAULT_SPEC)} fault scenarios" in output
    assert "researched prices" in output


def test_cli_profiles_and_faults_list_artifacts(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["profiles"]) == 0
    profiles_out = capsys.readouterr().out
    assert "small (aliases: smoke)" in profiles_out

    assert main(["faults"]) == 0
    faults_out = capsys.readouterr().out
    assert "persistent-enrichment-outage" in faults_out


def test_cli_show_resolves_alias_and_prints_hash(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["show", "--profile", "smoke"]) == 0
    output = capsys.readouterr().out
    assert "config_hash" in output
    payload = json.loads(output.split("\n\nconfig_hash:")[0])
    assert payload["profile"]["name"] == "small"


def test_cli_show_fails_loudly_on_unknown_profile(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["show", "--profile", "nope"]) == 1
    assert "error:" in capsys.readouterr().err


def test_cli_economics_is_labelled_as_modelled(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["economics"]) == 0
    output = capsys.readouterr().out
    assert "modelled, not measured" in output
    assert "apollo-basic" in output
    assert "retry cost is a subset" in output


def test_cli_economics_json_is_machine_readable(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["economics", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["layer"] == "B"
    assert payload["measured"] is False
    assert payload["currency"] == "USD"
    assert len(payload["scenarios"]) == 3


def test_cli_economics_can_filter_scenarios(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["economics", "--json", "--scenario", "pdl-pro"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert [row["scenario_id"] for row in payload["scenarios"]] == ["pdl-pro"]
