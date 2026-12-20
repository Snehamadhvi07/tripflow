"""Data-quality checks run on each date before it is published."""

from dataclasses import dataclass

from tripflow.silver import DateStats


@dataclass
class Failure:
    check: str
    observed: float
    threshold: float


class ReconciliationError(AssertionError):
    """Rows were lost or invented between bronze and silver. This is a bug, never bad data."""


def check(stats: DateStats, max_quarantine_rate: float) -> list[Failure]:
    accounted = stats.silver_rows + stats.quarantined_rows + stats.duplicate_rows
    if accounted != stats.bronze_rows:
        raise ReconciliationError(
            f"{stats.pickup_date}: bronze={stats.bronze_rows} but silver+quarantine+duplicates={accounted}"
        )

    failures = []
    if stats.quarantine_rate > max_quarantine_rate:
        failures.append(Failure("quarantine_rate", round(stats.quarantine_rate, 4), max_quarantine_rate))
    if stats.bronze_rows and not stats.silver_rows:
        failures.append(Failure("empty_output", 0, 1))
    return failures
