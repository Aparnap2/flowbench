"""Configuration loading, environment overrides, and reproducibility hashing."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any, Final, cast

import yaml
from pydantic import BaseModel, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from flowbench.config.models import (
    FAULT_SPEC,
    BenchmarkConfig,
    CostModel,
    FaultConfig,
    ProfileConfig,
    RealWorldModel,
)

DEFAULT_CONFIG_DIR: Final[Path] = Path(__file__).resolve().parents[2] / "configs"

#: Top-level YAML files in ``configs/`` that are not benchmark profiles.
NON_PROFILE_FILES: Final[frozenset[str]] = frozenset({"cost-model.yaml", "real-world.yaml"})


class ConfigError(Exception):
    """Raised when a configuration file cannot be read or validated."""


class _EnvOverrides(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="FLOWBENCH_",
        env_file=None,
        extra="ignore",
    )

    events: int | None = None
    concurrency: int | None = None
    seed: int | None = None
    repetitions: int | None = None


def config_dir() -> Path:
    """Return the active configuration directory."""
    return Path(os.environ.get("FLOWBENCH_CONFIG_DIR", str(DEFAULT_CONFIG_DIR)))


def _read_yaml(path: Path) -> dict[str, Any]:
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read {path}: {exc}") from exc

    try:
        data = yaml.safe_load(raw)
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {path}: {exc}") from exc

    if not isinstance(data, dict):
        raise ConfigError(f"{path} must contain a mapping at the top level")
    return cast(dict[str, Any], data)


def _validate[ModelT: BaseModel](model: type[ModelT], data: dict[str, Any], path: Path) -> ModelT:
    try:
        return model.model_validate(data)
    except ValidationError as exc:
        raise ConfigError(f"invalid configuration in {path}:\n{exc}") from exc


def _candidate_path(ref: str | Path) -> Path | None:
    path = Path(ref)
    if path.exists():
        return path
    candidate = config_dir() / path
    if candidate.exists():
        return candidate
    return None


def _profile_paths() -> list[Path]:
    root = config_dir()
    return sorted(path for path in root.glob("*.yaml") if path.name not in NON_PROFILE_FILES)


def list_profiles() -> list[ProfileConfig]:
    """Load and validate every benchmark profile."""
    return [_validate(ProfileConfig, _read_yaml(path), path) for path in _profile_paths()]


def _resolve_profile(ref: str | Path) -> Path:
    direct = _candidate_path(ref)
    if direct is not None:
        return direct

    ref_str = str(ref)
    if not ref_str.endswith((".yaml", ".yml")):
        candidate = config_dir() / f"{ref_str}.yaml"
        if candidate.exists():
            return candidate

    for path in _profile_paths():
        profile = _validate(ProfileConfig, _read_yaml(path), path)
        if ref_str == profile.name or ref_str in profile.aliases:
            return path

    available = sorted(
        {profile.name for profile in list_profiles()}
        | {alias for profile in list_profiles() for alias in profile.aliases}
    )
    raise ConfigError(f"unknown profile {ref_str!r}; available: {available}")


def load_profile(ref: str | Path = "small") -> ProfileConfig:
    """Load a profile by name, alias, or path."""
    path = _resolve_profile(ref)
    return _validate(ProfileConfig, _read_yaml(path), path)


def _fault_paths() -> list[Path]:
    return sorted((config_dir() / "faults").glob("*.yaml"))


def list_faults() -> list[FaultConfig]:
    """Load and validate every fault scenario."""
    return [_validate(FaultConfig, _read_yaml(path), path) for path in _fault_paths()]


def _resolve_fault(ref: str | Path) -> Path:
    direct = _candidate_path(ref)
    if direct is not None:
        return direct

    ref_str = str(ref)
    candidate = config_dir() / "faults" / f"{ref_str}.yaml"
    if candidate.exists():
        return candidate

    available = sorted(path.stem for path in _fault_paths())
    raise ConfigError(f"unknown fault scenario {ref_str!r}; available: {available}")


def load_fault(ref: str | Path = "none") -> FaultConfig:
    """Load a fault scenario by name or path."""
    path = _resolve_fault(ref)
    return _validate(FaultConfig, _read_yaml(path), path)


def load_cost_model(path: str | Path | None = None) -> CostModel:
    """Load the cost model, defaulting to ``configs/cost-model.yaml``."""
    target = Path(path) if path is not None else config_dir() / "cost-model.yaml"
    return _validate(CostModel, _read_yaml(target), target)


def load_real_world(path: str | Path | None = None) -> RealWorldModel:
    """Load Layer B researched economics, defaulting to ``configs/real-world.yaml``."""
    target = Path(path) if path is not None else config_dir() / "real-world.yaml"
    return _validate(RealWorldModel, _read_yaml(target), target)


def _apply_env_overrides(profile: ProfileConfig) -> ProfileConfig:
    overrides = _EnvOverrides()
    updates: dict[str, Any] = {}

    workload_updates: dict[str, Any] = {}
    if overrides.events is not None:
        workload_updates["events"] = overrides.events
    if overrides.concurrency is not None:
        workload_updates["concurrency"] = overrides.concurrency
    if overrides.seed is not None:
        workload_updates["seed"] = overrides.seed
    if workload_updates:
        updates["workload"] = {**profile.workload.model_dump(), **workload_updates}
    if overrides.repetitions is not None:
        updates["repetitions"] = overrides.repetitions

    if not updates:
        return profile

    merged: dict[str, Any] = {**profile.model_dump(), **updates}
    return _validate(ProfileConfig, merged, Path("<environment overrides>"))


def load_benchmark_config(
    profile_ref: str | Path = "small",
    fault_ref: str | Path = "none",
    cost_model_path: str | Path | None = None,
) -> BenchmarkConfig:
    """Load a complete, validated benchmark configuration."""
    profile = _apply_env_overrides(load_profile(profile_ref))
    fault = load_fault(fault_ref)
    cost_model = load_cost_model(cost_model_path)
    return BenchmarkConfig(profile=profile, fault=fault, cost_model=cost_model)


def config_hash(config: BenchmarkConfig) -> str:
    """Return a stable SHA-256 over the fully resolved configuration."""
    canonical = json.dumps(
        config.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_all() -> dict[str, int]:
    """Validate every profile, fault scenario, cost model, and research file together."""
    profiles = list_profiles()
    faults = list_faults()
    cost_model = load_cost_model()
    real_world = load_real_world()

    names = [profile.name for profile in profiles]
    if len(names) != len(set(names)):
        raise ConfigError(f"duplicate profile names: {names}")

    aliases = [alias for profile in profiles for alias in profile.aliases]
    if len(aliases) != len(set(aliases)):
        raise ConfigError(f"duplicate profile aliases: {aliases}")

    overlap = set(names) & set(aliases)
    if overlap:
        raise ConfigError(f"profile names reused as aliases: {sorted(overlap)}")

    fault_names = {fault.name for fault in faults}
    expected = set(FAULT_SPEC)
    if missing := expected - fault_names:
        raise ConfigError(f"missing fault scenarios: {sorted(missing)}")
    if extra := fault_names - expected:
        raise ConfigError(f"unexpected fault scenarios: {sorted(extra)}")

    for profile in profiles:
        for fault in faults:
            BenchmarkConfig(profile=profile, fault=fault, cost_model=cost_model)

    return {
        "profiles": len(profiles),
        "faults": len(faults),
        "cost_models": 1,
        "real_world_prices": len(real_world.prices),
        "real_world_rate_limits": len(real_world.rate_limits),
        "real_world_scenarios": len(real_world.scenarios),
    }
