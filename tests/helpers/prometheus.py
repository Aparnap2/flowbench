"""Read Prometheus exposition text the way a scraper does.

Tests assert on rendered output rather than on collector internals, so a metric
rename or a label change fails the test that claims to check it.
"""

from __future__ import annotations

from collections.abc import Mapping

__all__ = ["samples", "value"]


def samples(text: bytes | str) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    """Parse exposition text into ``{(name, sorted_labels): value}``."""

    if isinstance(text, bytes):
        text = text.decode()
    parsed: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        name_part, _, raw_value = line.rpartition(" ")
        name, _, label_part = name_part.partition("{")
        labels: tuple[tuple[str, str], ...] = ()
        if label_part:
            body = label_part.rstrip("}")
            pairs: list[tuple[str, str]] = []
            for chunk in body.split(","):
                key, _, raw = chunk.partition("=")
                pairs.append((key, raw.strip().strip('"')))
            labels = tuple(sorted(pairs))
        parsed[(name, labels)] = float(raw_value)
    return parsed


def value(text: bytes | str, name: str, **labels: str) -> float:
    """Sum ``name`` samples whose labels contain every given pair.

    Summing over unspecified labels keeps assertions stable when a counter also
    carries a dimension the test does not care about (for example ``outcome``).
    """

    wanted: Mapping[str, str] = labels
    total = 0.0
    for (sample_name, sample_labels), sample_value in samples(text).items():
        if sample_name != name:
            continue
        present = dict(sample_labels)
        if all(present.get(key) == expected for key, expected in wanted.items()):
            total += sample_value
    return total
