"""Typed, versioned benchmark configuration.

Every field is explicit and unknown keys are rejected. The models in this module
are the schema for the YAML files under ``configs/``.

Cost values are deliberately split into two layers:

* **Layer A** (``cost-model.yaml``) is the deterministic benchmark ledger. Each
  price must carry provenance: a source URL, access date, currency, units, and a
  statement of whether it is published, calculated, estimated, or not applicable.
* **Layer B** (``real-world.yaml``) holds researched vendor pricing, published
  rate limits, and retry-cost scenarios used for economic modelling. It never
  feeds measured benchmark runs.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from typing import Final, Literal, NamedTuple, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from flowbench.contract.version import CONTRACT_VERSION

ParamValue = str | int | float | bool
TerminalState = Literal["verified", "rejected", "superseded", "escalated"]
FaultTarget = Literal["none", "enrichment", "crm", "controller", "implementation"]
ProvenanceKind = Literal["published", "calculated", "estimated", "not_applicable"]
Confidence = Literal["published", "calculated", "estimated", "unknown"]
BillingPeriod = Literal["monthly", "annual", "hourly", "per_use"]
PriceUnit = Literal["call", "record", "credit", "hour", "gb", "gb_month", "user_month"]
Category = Literal["enrichment", "crm", "infrastructure", "platform"]

TERMINAL_STATES: Final[tuple[TerminalState, ...]] = (
    "verified",
    "rejected",
    "superseded",
    "escalated",
)

#: Field paths in :class:`CostModel` that must have provenance.
PRICED_FIELDS: Final[tuple[str, ...]] = (
    "api.enrichment_per_call",
    "api.crm_per_call",
    "api.notification_per_call",
    "api.llm_per_1k_tokens",
    "infrastructure.implementation_container_hour",
    "infrastructure.postgres_hour",
    "infrastructure.mockoon_container_hour",
    "infrastructure.crm_container_hour",
    "human.intervention_hour",
    "human.maintenance_hour",
)


class FrozenModel(BaseModel):
    """Base for immutable configuration objects with strict keys."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class WorkloadConfig(FrozenModel):
    events: int = Field(ge=1)
    concurrency: int = Field(ge=1)
    seed: int = Field(ge=0)
    duplicate_delivery_pct: float = Field(ge=0, le=100)
    repeat_lead_pct: float = Field(ge=0, le=100)
    invalid_pct: float = Field(ge=0, le=100)
    enrichment_latency_ms: int = Field(ge=0, le=60_000)

    @model_validator(mode="after")
    def _percentages_fit(self) -> Self:
        total = self.duplicate_delivery_pct + self.repeat_lead_pct + self.invalid_pct
        if total > 100:
            raise ValueError(
                "duplicate_delivery_pct + repeat_lead_pct + invalid_pct must be <= 100 "
                f"(got {total})"
            )
        return self


class TimeoutConfig(FrozenModel):
    connect_ms: int = Field(gt=0, le=60_000)
    read_ms: int = Field(gt=0, le=120_000)
    total_ms: int = Field(gt=0, le=180_000)

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.connect_ms > self.total_ms:
            raise ValueError("connect_ms must be <= total_ms")
        if self.read_ms > self.total_ms:
            raise ValueError("read_ms must be <= total_ms")
        return self


class RetryConfig(FrozenModel):
    max_attempts: int = Field(ge=1, le=5)
    base_delay_ms: int = Field(gt=0, le=60_000)
    multiplier: float = Field(ge=1.0, le=10.0)
    jitter_ms: int = Field(ge=0, le=60_000)
    max_delay_ms: int = Field(gt=0, le=120_000)
    retry_on_status: list[int] = Field(min_length=1)
    retry_on_errors: list[Literal["timeout", "connection_error"]] = Field(min_length=1)
    malformed_max_retries: int = Field(ge=0, le=3)
    honor_retry_after: bool
    max_retry_after_seconds: int = Field(ge=0, le=60)

    @model_validator(mode="after")
    def _delays(self) -> Self:
        if self.max_delay_ms < self.base_delay_ms:
            raise ValueError("max_delay_ms must be >= base_delay_ms")
        for status in self.retry_on_status:
            if not 100 <= status <= 599:
                raise ValueError(f"retry_on_status contains an invalid HTTP status: {status}")
        return self


class DeliveryConfig(FrozenModel):
    acknowledgement: Literal["after_receipt_commit"]
    redelivery_budget: int = Field(ge=0, le=10)
    drain_timeout_ms: int = Field(gt=0, le=600_000)
    terminal_states: list[TerminalState] = Field(min_length=4, max_length=4)

    @model_validator(mode="after")
    def _terminal_states_match(self) -> Self:
        if set(self.terminal_states) != set(TERMINAL_STATES):
            raise ValueError(f"terminal_states must be exactly {list(TERMINAL_STATES)}")
        return self


class ServiceResources(FrozenModel):
    cpus: float = Field(gt=0, le=16)
    memory_mb: int = Field(ge=128, le=65_536)


class InfraConfig(FrozenModel):
    implementations: ServiceResources
    postgres: ServiceResources
    mockoon: ServiceResources
    crm: ServiceResources


class ReportingConfig(FrozenModel):
    p95_min_sample: int = Field(ge=1)
    p99_min_sample: int = Field(ge=1)
    verified_outcome_unit: Literal["business_key"]

    @model_validator(mode="after")
    def _sample_order(self) -> Self:
        if self.p99_min_sample < self.p95_min_sample:
            raise ValueError("p99_min_sample must be >= p95_min_sample")
        return self


class ProfileConfig(FrozenModel):
    version: int = Field(ge=1)
    name: str = Field(pattern=r"^[a-z0-9][a-z0-9-]*$")
    aliases: list[str]
    contract_version: str
    repetitions: int = Field(ge=1, le=10)
    workload: WorkloadConfig
    timeouts: TimeoutConfig
    retry: RetryConfig
    delivery: DeliveryConfig
    infra: InfraConfig
    reporting: ReportingConfig

    @model_validator(mode="after")
    def _contract_and_aliases(self) -> Self:
        if self.contract_version != CONTRACT_VERSION:
            raise ValueError(f"contract_version must be {CONTRACT_VERSION!r}")
        if self.name in self.aliases:
            raise ValueError("a profile name cannot also be one of its aliases")
        return self


class _FaultSpec(NamedTuple):
    target: FaultTarget
    mockoon_env: str
    verified_outcome: bool
    required: frozenset[str]
    optional: frozenset[str]


FAULT_SPEC: Final[dict[str, _FaultSpec]] = {
    "none": _FaultSpec("none", "none", True, frozenset(), frozenset()),
    "temp-enrichment-outage": _FaultSpec(
        "enrichment",
        "temp-outage",
        True,
        frozenset({"fail_attempts", "failure_status"}),
        frozenset(),
    ),
    "rate-limit": _FaultSpec(
        "enrichment",
        "rate-limit",
        True,
        frozenset({"fail_attempts", "failure_status", "retry_after_seconds"}),
        frozenset(),
    ),
    "enrichment-timeout": _FaultSpec(
        "enrichment",
        "timeout",
        True,
        frozenset({"fail_attempts", "delay_ms"}),
        frozenset(),
    ),
    "crm-timeout": _FaultSpec(
        "crm",
        "none",
        True,
        frozenset({"delay_ms"}),
        frozenset({"failure_status"}),
    ),
    "duplicate-delivery": _FaultSpec(
        "controller",
        "none",
        True,
        frozenset({"duplicate_factor", "concurrent"}),
        frozenset(),
    ),
    "worker-interruption": _FaultSpec(
        "implementation",
        "none",
        True,
        frozenset({"restart_after_events", "redelivery_budget"}),
        frozenset(),
    ),
    "malformed-enrichment": _FaultSpec(
        "enrichment",
        "malformed",
        False,
        frozenset({"invalid_json"}),
        frozenset({"fail_attempts"}),
    ),
    "persistent-enrichment-outage": _FaultSpec(
        "enrichment",
        "persistent-outage",
        False,
        frozenset({"always_fail", "failure_status"}),
        frozenset(),
    ),
    "main-interruption": _FaultSpec(
        "implementation",
        "none",
        True,
        frozenset({"kill_after_ms", "events_in_flight"}),
        frozenset(),
    ),
    "crash-after-crm-write": _FaultSpec(
        "implementation",
        "none",
        True,
        frozenset({"kill_after_write", "hold_seconds"}),
        frozenset(),
    ),
    "redis-interruption": _FaultSpec(
        "implementation",
        "none",
        True,
        frozenset({"hard_kill", "hold_seconds"}),
        frozenset(),
    ),
}


def _is_int(value: ParamValue) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_bool(value: ParamValue) -> bool:
    return isinstance(value, bool)


def _status(value: ParamValue) -> bool:
    return _is_int(value) and 400 <= int(value) <= 599


def _positive_int(value: ParamValue) -> bool:
    return _is_int(value) and int(value) > 0


def _non_negative_int(value: ParamValue) -> bool:
    return _is_int(value) and int(value) >= 0


def _duplicate_factor(value: ParamValue) -> bool:
    return _is_int(value) and int(value) >= 2


_PARAM_RULES: Final[dict[str, tuple[Callable[[ParamValue], bool], str]]] = {
    "fail_attempts": (_non_negative_int, "a non-negative integer"),
    "failure_status": (_status, "an HTTP status between 400 and 599"),
    "retry_after_seconds": (_non_negative_int, "a non-negative integer"),
    "delay_ms": (_positive_int, "a positive integer"),
    "duplicate_factor": (_duplicate_factor, "an integer >= 2"),
    "concurrent": (_is_bool, "a boolean"),
    "restart_after_events": (_positive_int, "a positive integer"),
    "redelivery_budget": (_non_negative_int, "a non-negative integer"),
    "invalid_json": (_is_bool, "a boolean"),
    "always_fail": (_is_bool, "a boolean"),
    "kill_after_ms": (_positive_int, "a positive integer"),
    "events_in_flight": (_positive_int, "a positive integer"),
    "kill_after_write": (_is_bool, "a boolean"),
    "hold_seconds": (_positive_int, "a positive integer"),
    "hard_kill": (_is_bool, "a boolean"),
}


class FaultConfig(FrozenModel):
    version: int = Field(ge=1)
    name: str
    target: FaultTarget
    mockoon_env: str
    expected_behavior: str = Field(min_length=1)
    verified_outcome: bool
    parameters: dict[str, ParamValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _matches_frozen_matrix(self) -> Self:
        spec = FAULT_SPEC.get(self.name)
        if spec is None:
            raise ValueError(
                f"unknown fault scenario {self.name!r}; expected one of {sorted(FAULT_SPEC)}"
            )
        expected = (spec.target, spec.mockoon_env, spec.verified_outcome)
        actual = (self.target, self.mockoon_env, self.verified_outcome)
        if actual != expected:
            raise ValueError(
                f"{self.name!r} must declare target={spec.target!r}, "
                f"mockoon_env={spec.mockoon_env!r}, "
                f"verified_outcome={spec.verified_outcome!r}"
            )
        keys = set(self.parameters)
        missing = spec.required - keys
        unknown = keys - spec.required - spec.optional
        if missing:
            raise ValueError(f"{self.name!r} is missing parameters: {sorted(missing)}")
        if unknown:
            raise ValueError(f"{self.name!r} has unknown parameters: {sorted(unknown)}")
        for key, value in sorted(self.parameters.items()):
            rule, expectation = _PARAM_RULES[key]
            if not rule(value):
                raise ValueError(f"{self.name!r} parameter {key!r} must be {expectation}")
        return self


class SourceRef(FrozenModel):
    """A citation used by a cost value or a Layer B research row."""

    title: str = Field(min_length=1)
    publisher: str = Field(min_length=1)
    url: str | None = None
    accessed_on: date

    @model_validator(mode="after")
    def _url_shape(self) -> Self:
        if self.url is not None and not self.url.startswith(("https://", "http://")):
            raise ValueError("source url must start with http:// or https://")
        return self


class Provenance(FrozenModel):
    """Where a Layer A price came from, and how it was obtained."""

    kind: ProvenanceKind
    source_id: str | None = None
    provider: str = Field(min_length=1)
    tier: str | None = None
    currency: Literal["USD"]
    units: str = Field(min_length=1)
    notes: str | None = None


class ApiPricing(FrozenModel):
    enrichment_per_call: float = Field(ge=0)
    crm_per_call: float = Field(ge=0)
    notification_per_call: float = Field(ge=0)
    llm_per_1k_tokens: float = Field(ge=0)


class InfraPricing(FrozenModel):
    implementation_container_hour: float = Field(ge=0)
    postgres_hour: float = Field(ge=0)
    mockoon_container_hour: float = Field(ge=0)
    crm_container_hour: float = Field(ge=0)
    allocation: Literal["full_environment_per_run"]
    include_shared_services: bool
    failed_execution_infra_attribution: Literal["excluded"]


class HumanPricing(FrozenModel):
    intervention_hour: float = Field(ge=0)
    maintenance_hour: float = Field(ge=0)


class CostModel(FrozenModel):
    version: int = Field(ge=1)
    currency: Literal["USD"]
    pricing_version: str = Field(min_length=1)
    assumptions_version: str = Field(min_length=1)
    api: ApiPricing
    infrastructure: InfraPricing
    human: HumanPricing
    sources: dict[str, SourceRef] = Field(min_length=1)
    provenance: dict[str, Provenance]

    @model_validator(mode="after")
    def _every_price_has_provenance(self) -> Self:
        missing = set(PRICED_FIELDS) - set(self.provenance)
        extra = set(self.provenance) - set(PRICED_FIELDS)
        if missing:
            raise ValueError(f"cost values missing provenance: {sorted(missing)}")
        if extra:
            raise ValueError(f"provenance for unknown cost values: {sorted(extra)}")
        for field, prov in self.provenance.items():
            if prov.kind in {"published", "calculated"} and prov.source_id is None:
                raise ValueError(f"{field}: {prov.kind} values require a source_id")
            if prov.source_id is not None and prov.source_id not in self.sources:
                raise ValueError(f"{field}: unknown source_id {prov.source_id!r}")
        return self


class FxRate(FrozenModel):
    """A published FX reference rate used to normalise non-USD list prices."""

    base: Literal["EUR"]
    quote: Literal["USD"]
    rate: float = Field(gt=0)
    as_of: date
    source_id: str


class ProviderPrice(FrozenModel):
    """A researched vendor price, with an auditable unit calculation."""

    id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]*$")
    provider: str = Field(min_length=1)
    product: str = Field(min_length=1)
    category: Category
    pricing_model: str = Field(min_length=1)
    billing_period: BillingPeriod
    price_currency: Literal["USD", "EUR"] = "USD"
    list_price: float | None = Field(default=None, ge=0)
    quantity_included: float | None = Field(default=None, gt=0)
    unit: PriceUnit
    effective_usd_per_unit: float | None = Field(default=None, ge=0)
    confidence: Confidence
    source_id: str
    notes: str | None = None

    @model_validator(mode="after")
    def _has_a_price(self) -> Self:
        if self.list_price is None and self.effective_usd_per_unit is None:
            raise ValueError(f"{self.id}: provide a list price, an effective price, or both")
        return self


class ProviderRateLimit(FrozenModel):
    """Published request limits. ``None`` means "not published", never "unlimited"."""

    id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]*$")
    provider: str = Field(min_length=1)
    scope: str = Field(min_length=1)
    requests_per_minute: int | None = Field(default=None, ge=1)
    requests_per_hour: int | None = Field(default=None, ge=1)
    requests_per_day: int | None = Field(default=None, ge=1)
    burst_window_seconds: int | None = Field(default=None, ge=1)
    burst_requests: int | None = Field(default=None, ge=1)
    exhausted_status: int = Field(ge=100, le=599)
    retry_after_header: bool
    rate_limit_headers: list[str]
    source_id: str
    notes: str | None = None

    @model_validator(mode="after")
    def _burst_is_a_pair(self) -> Self:
        if (self.burst_window_seconds is None) != (self.burst_requests is None):
            raise ValueError(f"{self.id}: burst window and burst requests must be set together")
        return self


class RetryModel(FrozenModel):
    max_attempts: int = Field(ge=1, le=5)
    transient_failure_rate: float = Field(ge=0, lt=1)


class EconomicsScenario(FrozenModel):
    id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]*$")
    label: str = Field(min_length=1)
    events: int = Field(ge=1)
    unit_price_id: str
    unit_price_usd_per_call: float = Field(gt=0)
    retry: RetryModel
    verified_outcome_rate: float = Field(gt=0, le=1)
    run_hours: float = Field(gt=0)
    infra_hourly_usd: float = Field(ge=0)
    crm_seat_monthly_usd: float = Field(default=0.0, ge=0)
    rpm_limit: int | None = Field(default=None, ge=1)
    human_minutes: float = Field(default=0.0, ge=0)
    human_hourly_usd: float = Field(default=0.0, ge=0)
    recovery_minutes: float = Field(default=0.0, ge=0)
    notes: str | None = None


class RealWorldModel(FrozenModel):
    """Layer B: researched economics. Never used by measured benchmark runs."""

    version: int = Field(ge=1)
    research_version: str = Field(min_length=1)
    accessed_on: date
    currency: Literal["USD"]
    fx: FxRate
    sources: dict[str, SourceRef] = Field(min_length=1)
    prices: list[ProviderPrice] = Field(min_length=1)
    rate_limits: list[ProviderRateLimit] = Field(min_length=1)
    scenarios: list[EconomicsScenario] = Field(min_length=1)

    @model_validator(mode="after")
    def _references_resolve(self) -> Self:
        source_ids = set(self.sources)
        if self.fx.source_id not in source_ids:
            raise ValueError(f"fx: unknown source {self.fx.source_id!r}")
        for price in self.prices:
            if price.source_id not in source_ids:
                raise ValueError(f"price {price.id!r}: unknown source {price.source_id!r}")
        for limit in self.rate_limits:
            if limit.source_id not in source_ids:
                raise ValueError(f"rate limit {limit.id!r}: unknown source {limit.source_id!r}")

        price_ids = {price.id for price in self.prices}
        for scenario in self.scenarios:
            if scenario.unit_price_id not in price_ids:
                raise ValueError(
                    f"scenario {scenario.id!r}: unknown unit_price_id {scenario.unit_price_id!r}"
                )

        for collection, label in ((self.prices, "price"), (self.rate_limits, "rate limit")):
            ids = [row.id for row in collection]
            if len(ids) != len(set(ids)):
                raise ValueError(f"duplicate {label} ids: {sorted(ids)}")

        for price in self.prices:
            self._check_unit_price(price)
        return self

    def _check_unit_price(self, price: ProviderPrice) -> None:
        """Recompute list/included → effective price so units cannot drift silently."""
        if (
            price.list_price is None
            or price.quantity_included is None
            or price.effective_usd_per_unit is None
            or price.billing_period not in {"monthly", "annual"}
        ):
            return
        fx = self.fx.rate if price.price_currency == "EUR" else 1.0
        expected = (price.list_price / price.quantity_included) * fx
        if abs(expected - price.effective_usd_per_unit) > expected * 0.01 + 1e-9:
            raise ValueError(
                f"{price.id}: effective_usd_per_unit {price.effective_usd_per_unit} "
                f"does not match {price.list_price}/{price.quantity_included} "
                f"(fx {fx}) = {expected:.6f}"
            )


class BenchmarkConfig(FrozenModel):
    profile: ProfileConfig
    fault: FaultConfig
    cost_model: CostModel
