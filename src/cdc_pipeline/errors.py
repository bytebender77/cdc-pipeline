"""Exception hierarchy and process exit codes (docs/INTERFACES.md §3.3)."""

from __future__ import annotations

from collections.abc import Sequence

from cdc_pipeline.types import GateResult


class CdcError(Exception):
    """Base class for every error raised deliberately by this project."""


class ConfigError(CdcError):
    """Missing or invalid configuration."""


class ContractError(CdcError):
    """Bad contract file or contract registry."""


class EnvelopeError(CdcError):
    """Malformed Debezium message (caught and quarantined by the pipeline)."""


class BatchNotFoundError(CdcError):
    """No batch_metadata row for the requested batch_id."""


class BatchStateError(CdcError):
    """The batch is in the wrong status for the requested step."""


class EmptyBatchSignal(CdcError):
    """Not an error: the batch has no events, so downstream steps should be skipped."""


class GateBlockedError(CdcError):
    """A BLOCK gate or invariant failed."""

    batch_id: str
    failures: tuple[GateResult, ...]

    def __init__(self, batch_id: str, failures: Sequence[GateResult]) -> None:
        self.batch_id = batch_id
        self.failures = tuple(failures)
        gate_ids = ", ".join(f.gate_id for f in self.failures)
        super().__init__(f"batch {batch_id} blocked by gates: {gate_ids}")


class KafkaIOError(CdcError):
    """Kafka failure; wraps confluent_kafka.KafkaException."""


class ExtractTimeoutError(KafkaIOError):
    """The planned offset ranges were not fully read within the timeout."""


class OffsetOutOfRangeError(KafkaIOError):
    """Committed offset is below the low watermark: Kafka retention removed unread events."""


class WarehouseError(CdcError):
    """Warehouse operation failed."""


class WarehouseLockedError(WarehouseError):
    """The DuckDB file stayed locked after all retries."""


class InvariantViolationError(WarehouseError):
    """An invariant check failed and the publish transaction was rolled back."""

    check_ids: tuple[str, ...]

    def __init__(self, check_ids: Sequence[str]) -> None:
        self.check_ids = tuple(check_ids)
        super().__init__(f"invariant checks failed: {', '.join(self.check_ids)}")


class ConnectorError(CdcError):
    """Kafka Connect REST failure."""


# The most specific class in an exception's MRO wins; anything not listed exits with 1.
EXIT_CODES: dict[type[BaseException], int] = {
    ConfigError: 2,
    ContractError: 2,
    GateBlockedError: 3,
    BatchNotFoundError: 4,
    BatchStateError: 4,
    EmptyBatchSignal: 99,
    KafkaIOError: 1,
    WarehouseError: 1,
}


def exit_code_for(exc: BaseException) -> int:
    for cls in type(exc).__mro__:
        if cls in EXIT_CODES:
            return EXIT_CODES[cls]
    return 1
