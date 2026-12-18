"""Pure-Python V4.0 telemetry contract validator and DLQ record builder."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, Tuple, Union

import jsonschema
import yaml

_V4_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_SCHEMA_PATH = _V4_ROOT / "configs" / "schemas" / "telemetry.v4.json"
_DEFAULT_CONTRACT_PATH = _V4_ROOT / "configs" / "v4_contract.yaml"


def _parse_iso8601_utc(value: str) -> datetime:
    """Parse an ISO-8601 timestamp string and normalize it to UTC."""
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class ContractValidator:
    """Validates raw telemetry payloads against telemetry.v4.json and v4_contract.yaml."""

    def __init__(
        self,
        schema_path: Union[str, Path] = _DEFAULT_SCHEMA_PATH,
        contract_path: Union[str, Path] = _DEFAULT_CONTRACT_PATH,
    ) -> None:
        with open(schema_path, "r", encoding="utf-8") as f:
            self.schema: dict[str, Any] = json.load(f)
        with open(contract_path, "r", encoding="utf-8") as f:
            self.contract: dict[str, Any] = yaml.safe_load(f)

        self.validator = jsonschema.Draft7Validator(self.schema)
        ingestion = self.contract.get("ingestion", {})
        self.bounds_hours_past = int(ingestion.get("bounds_hours_past", 24))
        self.bounds_seconds_future = int(ingestion.get("bounds_seconds_future", 5))

        region = self.contract.get("deployment_region", {})
        self.min_cell_index = int(region.get("min_cell_index", 0))
        self.max_cell_index = int(region.get("max_cell_index", 41))

    def validate(
        self,
        raw_payload: Union[str, bytes, dict[str, Any]],
        log_append_time: Union[datetime, str],
    ) -> Tuple[bool, Optional[str], Optional[dict[str, Any]]]:
        """Validate a telemetry payload and return (is_valid, error_code, parsed_record)."""
        if isinstance(raw_payload, bytes):
            try:
                raw_payload = raw_payload.decode("utf-8")
            except UnicodeDecodeError:
                return False, "MALFORMED_JSON", None

        if isinstance(raw_payload, str):
            try:
                record = json.loads(raw_payload)
            except (json.JSONDecodeError, TypeError):
                return False, "MALFORMED_JSON", None
        elif isinstance(raw_payload, dict):
            record = dict(raw_payload)
        else:
            return False, "MALFORMED_JSON", None

        if not isinstance(record, dict):
            return False, "SCHEMA_VALIDATION_FAILED", None

        required_fields = self.schema.get("required", [])
        if any(field not in record for field in required_fields):
            return False, "MISSING_REQUIRED_FIELDS", None

        errors = sorted(self.validator.iter_errors(record), key=lambda e: list(e.path))
        if errors:
            return False, "SCHEMA_VALIDATION_FAILED", None

        # Verify event_uuid is a canonical UUID (never a payload hash).
        try:
            uuid.UUID(str(record["event_uuid"]))
        except (ValueError, TypeError):
            return False, "INVALID_EVENT_UUID", None

        # Verify cell_id belongs to the 42 An Giang - Dong Thap deployment cells.
        cell_id = str(record["cell_id"])
        try:
            cell_idx = int(cell_id.split("_", 1)[1])
        except (IndexError, ValueError):
            return False, "UNKNOWN_CELL_ID", None
        if not (self.min_cell_index <= cell_idx <= self.max_cell_index):
            return False, "UNKNOWN_CELL_ID", None

        # Parse timestamps and enforce [-24h, +5s] bounds relative to LogAppendTime.
        try:
            raw_event_dt = _parse_iso8601_utc(str(record["raw_event_time"]))
        except (ValueError, TypeError):
            return False, "SCHEMA_VALIDATION_FAILED", None

        if isinstance(log_append_time, str):
            append_dt = _parse_iso8601_utc(log_append_time)
        else:
            append_dt = (
                log_append_time.replace(tzinfo=timezone.utc)
                if log_append_time.tzinfo is None
                else log_append_time.astimezone(timezone.utc)
            )

        lower_bound = append_dt - timedelta(hours=self.bounds_hours_past)
        upper_bound = append_dt + timedelta(seconds=self.bounds_seconds_future)
        if raw_event_dt < lower_bound or raw_event_dt > upper_bound:
            return False, "OUT_OF_BOUNDS_TIMESTAMP", None

        return True, None, record


_DEFAULT_VALIDATOR: Optional[ContractValidator] = None


def get_default_validator() -> ContractValidator:
    """Return a lazily initialized singleton ContractValidator."""
    global _DEFAULT_VALIDATOR
    if _DEFAULT_VALIDATOR is None:
        _DEFAULT_VALIDATOR = ContractValidator()
    return _DEFAULT_VALIDATOR


def validate_telemetry_record(
    raw_payload: Union[str, bytes, dict[str, Any]],
    log_append_time: Union[datetime, str],
) -> Tuple[bool, Optional[str], Optional[dict[str, Any]]]:
    """Validate a telemetry payload using the default V4.0 contract."""
    return get_default_validator().validate(raw_payload, log_append_time)


def build_dlq_record(
    error_code: str,
    source_topic: str,
    source_partition: int,
    source_offset: int,
    log_append_time: Union[datetime, str],
    raw_payload: Union[str, dict[str, Any]],
    rejection_reason: Optional[str] = None,
) -> dict[str, Any]:
    """Construct a dlq_record.v4.json-compliant dictionary for Q2 DLQ output."""
    if isinstance(log_append_time, datetime):
        append_dt = (
            log_append_time.replace(tzinfo=timezone.utc)
            if log_append_time.tzinfo is None
            else log_append_time.astimezone(timezone.utc)
        )
        append_iso = append_dt.isoformat()
    else:
        append_iso = str(log_append_time)

    parsed_hint: dict[str, Any] = {}
    if isinstance(raw_payload, dict):
        parsed_hint = raw_payload
    elif isinstance(raw_payload, str):
        try:
            candidate = json.loads(raw_payload)
            if isinstance(candidate, dict):
                parsed_hint = candidate
        except json.JSONDecodeError:
            parsed_hint = {}

    cell_val = parsed_hint.get("cell_id")
    station_val = parsed_hint.get("station_id")
    uuid_val = parsed_hint.get("event_uuid")

    return {
        "error_code": error_code,
        "rejection_reason": rejection_reason or error_code,
        "source_topic": source_topic,
        "source_partition": int(source_partition),
        "source_offset": int(source_offset),
        "log_append_time": append_iso,
        "cell_id": str(cell_val) if cell_val is not None else None,
        "station_id": str(station_val) if station_val is not None else None,
        "event_uuid": str(uuid_val) if uuid_val is not None else None,
        "raw_payload": raw_payload,
    }
