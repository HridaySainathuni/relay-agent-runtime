"""Journal client interface and the local journal client.

The interface mirrors the ``relay.v1`` gRPC service in
``proto/relay/v1/coordinator.proto`` one method per RPC, so the SDK
runtime does not care whether records land in the Go coordinator
(:class:`relay.grpc_client.GrpcJournalClient`) or in the local file
journal below. Both clients implement the DESIGN.md semantics:
deduplicating appends that return the stored record, divergence
rejection on name or input-hash mismatch, first-writer-wins
outcomes, the ``failed_no_effect`` effect-epoch path, run leases
with fencing tokens, and the 256 KiB payload cap.

The local client is a real durable journal, not a network stub: it
persists to a JSON file with atomic replace and fsync, and separate
client instances (or processes on the same host) observe each
other's appends. It is single-node and single-host. It does not
replicate, and it is not wire-compatible with the coordinator's
BoltDB file; it is semantics-compatible, which is what the SDK
protocol depends on.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Iterator, Protocol, runtime_checkable

from .errors import (
    DivergenceError,
    IdempotencyConflictError,
    InvalidRecordError,
    JournalError,
    LeaseHeldError,
    NoIntentError,
    OutcomeConflictError,
    PayloadTooLargeError,
    RunExistsError,
    RunNotFoundError,
    RunTerminalError,
    SerializationError,
    StaleFencingTokenError,
)

SCHEMA_VERSION = 1
MAX_PAYLOAD_BYTES = 256 * 1024
DEFAULT_LEASE_DURATION_MS = 30_000
MAX_LEASE_DURATION_MS = 600_000
DEFAULT_JOURNAL_PAGE_SIZE = 100
MAX_JOURNAL_PAGE_SIZE = 1000

JsonValue = Any


class RecordKind(str, Enum):
    RUN_STARTED = "RUN_STARTED"
    STEP_COMPLETED = "STEP_COMPLETED"
    STEP_FAILED = "STEP_FAILED"
    TOOL_INTENT = "TOOL_INTENT"
    TOOL_OUTCOME = "TOOL_OUTCOME"
    LLM_INTENT = "LLM_INTENT"
    LLM_COMPLETED = "LLM_COMPLETED"
    RUN_COMPLETED = "RUN_COMPLETED"
    RUN_FAILED = "RUN_FAILED"
    RUN_HALTED = "RUN_HALTED"

    @property
    def is_intent(self) -> bool:
        return self in (RecordKind.TOOL_INTENT, RecordKind.LLM_INTENT)

    @property
    def is_outcome(self) -> bool:
        return self in (RecordKind.TOOL_OUTCOME, RecordKind.LLM_COMPLETED)

    @property
    def is_terminal(self) -> bool:
        return self in (
            RecordKind.RUN_COMPLETED,
            RecordKind.RUN_FAILED,
            RecordKind.RUN_HALTED,
        )

    @property
    def is_step_record(self) -> bool:
        return (
            self
            in (RecordKind.STEP_COMPLETED, RecordKind.STEP_FAILED)
            or self.is_intent
            or self.is_outcome
        )


class ToolIdempotencyMode(str, Enum):
    """Reconciliation mode declared when a tool is registered."""

    LOOKUP_BY_KEY = "LOOKUP_BY_KEY"
    IDEMPOTENT_EXECUTE = "IDEMPOTENT_EXECUTE"
    TRANSACTIONAL = "TRANSACTIONAL"
    NONE_HALT = "NONE_HALT"
    NONE_AT_LEAST_ONCE = "NONE_AT_LEAST_ONCE"
    NONE_AT_MOST_ONCE = "NONE_AT_MOST_ONCE"


class ToolOutcomeStatus(str, Enum):
    SUCCEEDED = "succeeded"
    FAILED_NO_EFFECT = "failed_no_effect"


@dataclass(frozen=True)
class AppendHeader:
    """Fields every journal append carries, per the proto sketch."""

    run_id: str
    step_id: str = ""
    parent_step_id: str = ""
    attempt: int = 0
    name: str = ""
    input_hash: str = ""
    fencing_token: int = 0
    trace_id: str = ""
    span_id: str = ""


@dataclass(frozen=True)
class JournalRecord:
    schema_version: int
    run_id: str
    seq: int
    step_id: str
    parent_step_id: str
    kind: RecordKind
    attempt: int
    name: str
    input_hash: str
    idempotency_key: str
    fencing_token: int
    trace_id: str
    span_id: str
    created_at_unix_ms: int
    payload: JsonValue = None


@dataclass(frozen=True)
class AppendResult:
    record: JournalRecord
    deduplicated: bool = False


@dataclass(frozen=True)
class StartRunResult:
    run_id: str
    deduplicated: bool
    status: str


@dataclass(frozen=True)
class Lease:
    fencing_token: int
    lease_expires_at_unix_ms: int
    journal_length: int


@dataclass(frozen=True)
class RunState:
    run_id: str
    status: str
    journal_length: int
    lease_owner_id: str = ""
    fencing_token: int = 0


@dataclass(frozen=True)
class JournalPage:
    records: list[JournalRecord] = field(default_factory=list)
    next_after_seq: int = -1
    has_more: bool = False


@runtime_checkable
class JournalClient(Protocol):
    """One method per ``relay.v1.RelayCoordinator`` RPC.

    Append methods are safe to retry with the identical request:
    deduplication returns the stored record. Tool and LLM intent
    appends must return before the SDK executes anything; that
    ordering is what makes "no intent in the journal" proof that
    the effect did not happen.
    """

    def start_run(
        self,
        *,
        run_id: str,
        start_idempotency_key: str,
        agent_name: str,
        code_version: str,
        input: JsonValue,
        trace_id: str = "",
    ) -> StartRunResult: ...

    def acquire_run_lease(
        self, run_id: str, owner_id: str, lease_duration_ms: int
    ) -> Lease: ...

    def renew_run_lease(
        self,
        run_id: str,
        owner_id: str,
        fencing_token: int,
        lease_duration_ms: int,
    ) -> int: ...

    def release_run_lease(
        self, run_id: str, owner_id: str, fencing_token: int
    ) -> None: ...

    def get_journal(
        self, run_id: str, after_seq: int = -1, page_size: int = 0
    ) -> JournalPage: ...

    def get_run(self, run_id: str) -> RunState: ...

    def append_step_completed(
        self, header: AppendHeader, output: JsonValue
    ) -> AppendResult: ...

    def append_step_failed(
        self,
        header: AppendHeader,
        *,
        error_type: str,
        error_message: str,
        retryable: bool,
    ) -> AppendResult: ...

    def append_tool_intent(
        self,
        header: AppendHeader,
        *,
        tool_call_id: str,
        tool_name: str,
        idempotency_key: str,
        effect_epoch: int,
        arguments: JsonValue,
        idempotency_mode: ToolIdempotencyMode,
    ) -> AppendResult: ...

    def append_tool_outcome(
        self,
        header: AppendHeader,
        *,
        tool_call_id: str,
        idempotency_key: str,
        status: ToolOutcomeStatus,
        result: JsonValue,
        error_type: str = "",
        error_message: str = "",
        reconciled: bool = False,
    ) -> AppendResult: ...

    def append_llm_intent(
        self,
        header: AppendHeader,
        *,
        provider: str,
        model: str,
        request_hash: str,
        idempotency_key: str,
        request: JsonValue,
    ) -> AppendResult: ...

    def append_llm_completed(
        self,
        header: AppendHeader,
        *,
        idempotency_key: str,
        response: JsonValue,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        provider_request_id: str = "",
        latency_ms: int = 0,
    ) -> AppendResult: ...

    def complete_run(
        self, header: AppendHeader, output: JsonValue
    ) -> AppendResult: ...

    def fail_run(
        self,
        header: AppendHeader,
        *,
        error_type: str,
        error_message: str,
        last_step_id: str = "",
    ) -> AppendResult: ...

    def halt_run(
        self, header: AppendHeader, *, reason: str, detail: str = ""
    ) -> AppendResult: ...


def validate_json_value(value: JsonValue, path: str = "value") -> JsonValue:
    """Return a deep copy of ``value`` if it is a JSON value.

    Only ``None``, booleans, finite numbers, strings, lists, and
    dicts with string keys are accepted, per DESIGN.md. Tuples,
    sets, bytes, and arbitrary objects are rejected here, at journal
    time, rather than stored in a form resume cannot read back.
    """
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise SerializationError(
                f"{path} contains unpaired surrogates and is not "
                "valid JSON text"
            ) from exc
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SerializationError(f"{path} is not a finite JSON number")
        return value
    if isinstance(value, list):
        return [
            validate_json_value(item, f"{path}[{index}]")
            for index, item in enumerate(value)
        ]
    if isinstance(value, dict):
        out: dict[str, JsonValue] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise SerializationError(
                    f"{path} has a non-string object key {key!r}; "
                    "JSON object keys must be strings"
                )
            validate_json_value(key, f"{path} key")
            out[key] = validate_json_value(item, f"{path}.{key}")
        return out
    raise SerializationError(
        f"{path} of type {type(value).__name__} is not JSON-serializable; "
        "Relay journals JSON values only"
    )


def canonical_json(value: JsonValue) -> bytes:
    """Canonical JSON encoding: sorted keys, no insignificant space.

    The escaping matches Go's ``encoding/json`` (the coordinator's
    canonical form), so a hash computed in Python matches the hash
    the coordinator computes over the same value.
    """
    checked = validate_json_value(value)
    text = json.dumps(
        checked,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    text = (
        text.replace("&", "\\u0026")
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )
    return text.encode("utf-8")


def hash_json(value: JsonValue) -> str:
    """SHA-256 of the canonical encoding, hex encoded."""
    return hashlib.sha256(canonical_json(value)).hexdigest()


def derive_idempotency_key(
    run_id: str, call_id: str, name: str, effect_epoch: int
) -> str:
    """Derive a tool or LLM idempotency key exactly as DESIGN.md says.

    The key depends on the identity of the logical call, never on
    its arguments and never on the attempt, so every retry of the
    same logical call carries the same key.
    """
    material = "\x00".join([run_id, call_id, name, str(effect_epoch)])
    return "relay:v1:" + hashlib.sha256(material.encode("utf-8")).hexdigest()


def _lease_duration_ms(value: int) -> int:
    if value < 0:
        raise InvalidRecordError("lease_duration_ms must not be negative")
    if value == 0:
        return DEFAULT_LEASE_DURATION_MS
    if value > MAX_LEASE_DURATION_MS:
        raise InvalidRecordError(
            f"lease_duration_ms exceeds maximum {MAX_LEASE_DURATION_MS}"
        )
    return value


def _page_size(value: int) -> int:
    if value < 0:
        raise InvalidRecordError("page_size must not be negative")
    if value == 0:
        return DEFAULT_JOURNAL_PAGE_SIZE
    return min(value, MAX_JOURNAL_PAGE_SIZE)


class LocalJournalClient:
    """A durable single-host journal with coordinator semantics.

    State lives in one JSON file. Every operation reloads the file
    under an advisory lock, applies the same checks the Go journal
    store applies, and saves with an atomic replace plus fsync, so
    a killed process leaves either the old or the new state, never
    a torn file. Pass ``path=None`` for an in-memory journal (tests
    that do not exercise restart survival).
    """

    def __init__(
        self,
        path: str | os.PathLike[str] | None,
        *,
        now_ms: Callable[[], int] | None = None,
    ) -> None:
        self._path = Path(path) if path is not None else None
        self._now_ms = now_ms or (lambda: int(time.time() * 1000))
        self._lock = threading.RLock()
        self._memory: dict[str, Any] | None = None
        if self._path is not None:
            self._path.parent.mkdir(parents=True, exist_ok=True)

    # -- state handling -------------------------------------------------

    @staticmethod
    def _empty_state() -> dict[str, Any]:
        return {"version": 1, "runs": {}, "records": {}, "idempotency": {}}

    def _load_locked(self) -> dict[str, Any]:
        if self._path is None:
            if self._memory is None:
                self._memory = self._empty_state()
            return copy.deepcopy(self._memory)
        try:
            raw = self._path.read_bytes()
        except FileNotFoundError:
            return self._empty_state()
        try:
            state = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise JournalError(
                f"local journal {self._path} is corrupt: {exc}"
            ) from exc
        if not isinstance(state, dict) or state.get("version") != 1:
            raise JournalError(
                f"local journal {self._path} has an unsupported format"
            )
        return state

    def _save_locked(self, state: dict[str, Any]) -> None:
        if self._path is None:
            self._memory = copy.deepcopy(state)
            return
        raw = json.dumps(state, ensure_ascii=False, sort_keys=True).encode(
            "utf-8"
        )
        tmp = self._path.with_name(self._path.name + ".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self._path)
        except BaseException:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise
        dir_fd = os.open(self._path.parent, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    @contextmanager
    def _transaction(self) -> Iterator[dict[str, Any]]:
        """Load state, yield it, and save only if the body succeeds."""
        with self._lock:
            lock_handle = None
            if self._path is not None:
                lock_path = self._path.with_name(self._path.name + ".lock")
                lock_handle = open(lock_path, "a+b")
                try:
                    import fcntl

                    fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
                except (ImportError, OSError):
                    # Advisory locking is best-effort on platforms
                    # without fcntl; the in-process lock still holds.
                    pass
            try:
                state = self._load_locked()
                yield state
                self._save_locked(state)
            finally:
                if lock_handle is not None:
                    lock_handle.close()

    @contextmanager
    def _read(self) -> Iterator[dict[str, Any]]:
        with self._lock:
            yield self._load_locked()

    # -- record helpers --------------------------------------------------

    @staticmethod
    def _record_from_dict(raw: dict[str, Any]) -> JournalRecord:
        return JournalRecord(
            schema_version=raw["schema_version"],
            run_id=raw["run_id"],
            seq=raw["seq"],
            step_id=raw.get("step_id", ""),
            parent_step_id=raw.get("parent_step_id", ""),
            kind=RecordKind(raw["kind"]),
            attempt=raw.get("attempt", 0),
            name=raw.get("name", ""),
            input_hash=raw.get("input_hash", ""),
            idempotency_key=raw.get("idempotency_key", ""),
            fencing_token=raw.get("fencing_token", 0),
            trace_id=raw.get("trace_id", ""),
            span_id=raw.get("span_id", ""),
            created_at_unix_ms=raw["created_at_unix_ms"],
            payload=copy.deepcopy(raw.get("payload")),
        )

    @staticmethod
    def _record_to_dict(record: JournalRecord) -> dict[str, Any]:
        return {
            "schema_version": record.schema_version,
            "run_id": record.run_id,
            "seq": record.seq,
            "step_id": record.step_id,
            "parent_step_id": record.parent_step_id,
            "kind": record.kind.value,
            "attempt": record.attempt,
            "name": record.name,
            "input_hash": record.input_hash,
            "idempotency_key": record.idempotency_key,
            "fencing_token": record.fencing_token,
            "trace_id": record.trace_id,
            "span_id": record.span_id,
            "created_at_unix_ms": record.created_at_unix_ms,
            "payload": copy.deepcopy(record.payload),
        }

    @staticmethod
    def _get_run(state: dict[str, Any], run_id: str) -> dict[str, Any]:
        run = state["runs"].get(run_id)
        if run is None:
            raise RunNotFoundError(f"journal: run {run_id!r} not found")
        return run

    @staticmethod
    def _records(state: dict[str, Any], run_id: str) -> list[dict[str, Any]]:
        return state["records"].get(run_id, [])

    def _put_record(
        self, state: dict[str, Any], record: JournalRecord
    ) -> None:
        state["records"].setdefault(record.run_id, []).append(
            self._record_to_dict(record)
        )
        # Index the first record that used a key. An outcome carries
        # the same key as its intent and must not move the pointer.
        if record.idempotency_key and (
            record.idempotency_key not in state["idempotency"]
        ):
            state["idempotency"][record.idempotency_key] = {
                "run_id": record.run_id,
                "seq": record.seq,
            }

    # -- run lifecycle ---------------------------------------------------

    def start_run(
        self,
        *,
        run_id: str,
        start_idempotency_key: str,
        agent_name: str,
        code_version: str,
        input: JsonValue,
        trace_id: str = "",
    ) -> StartRunResult:
        if not run_id or not start_idempotency_key:
            raise InvalidRecordError(
                "run_id and start idempotency key are required"
            )
        checked_input = validate_json_value(input, "input")
        payload = {
            "agent_name": agent_name,
            "code_version": code_version,
            "start_idempotency_key": start_idempotency_key,
            "input": checked_input,
        }
        if len(canonical_json(payload)) > MAX_PAYLOAD_BYTES:
            raise PayloadTooLargeError("journal: payload exceeds size cap")
        with self._transaction() as state:
            pointer = state["idempotency"].get(start_idempotency_key)
            if pointer is not None:
                records = self._records(state, pointer["run_id"])
                stored = records[pointer["seq"]]
                if stored["kind"] != RecordKind.RUN_STARTED.value:
                    raise IdempotencyConflictError(
                        "start key already used by a "
                        f"{stored['kind']} record"
                    )
                run = self._get_run(state, pointer["run_id"])
                return StartRunResult(
                    run_id=pointer["run_id"],
                    deduplicated=True,
                    status=run["status"],
                )
            if run_id in state["runs"]:
                raise RunExistsError(
                    "journal: run already exists with a different "
                    "start idempotency key"
                )
            now = self._now_ms()
            state["runs"][run_id] = {
                "run_id": run_id,
                "status": "running",
                "start_idempotency_key": start_idempotency_key,
                "agent_name": agent_name,
                "next_seq": 1,
                "lease_owner": "",
                "fencing_token": 0,
                "lease_expires_at_unix_ms": 0,
                "created_at_unix_ms": now,
                "updated_at_unix_ms": now,
            }
            self._put_record(
                state,
                JournalRecord(
                    schema_version=SCHEMA_VERSION,
                    run_id=run_id,
                    seq=0,
                    step_id="",
                    parent_step_id="",
                    kind=RecordKind.RUN_STARTED,
                    attempt=0,
                    name=agent_name,
                    input_hash=hash_json(checked_input),
                    idempotency_key=start_idempotency_key,
                    fencing_token=0,
                    trace_id=trace_id,
                    span_id="",
                    created_at_unix_ms=now,
                    payload=payload,
                ),
            )
            return StartRunResult(
                run_id=run_id, deduplicated=False, status="running"
            )

    def acquire_run_lease(
        self, run_id: str, owner_id: str, lease_duration_ms: int
    ) -> Lease:
        if not owner_id:
            raise InvalidRecordError("lease owner is required")
        duration = _lease_duration_ms(lease_duration_ms)
        with self._transaction() as state:
            run = self._get_run(state, run_id)
            now = self._now_ms()
            if (
                run["lease_owner"]
                and run["lease_owner"] != owner_id
                and now < run["lease_expires_at_unix_ms"]
            ):
                raise LeaseHeldError(
                    f"journal: run lease held by {run['lease_owner']!r} "
                    f"until {run['lease_expires_at_unix_ms']}"
                )
            run["lease_owner"] = owner_id
            run["fencing_token"] += 1
            run["lease_expires_at_unix_ms"] = now + duration
            run["updated_at_unix_ms"] = now
            return Lease(
                fencing_token=run["fencing_token"],
                lease_expires_at_unix_ms=run["lease_expires_at_unix_ms"],
                journal_length=run["next_seq"],
            )

    def renew_run_lease(
        self,
        run_id: str,
        owner_id: str,
        fencing_token: int,
        lease_duration_ms: int,
    ) -> int:
        duration = _lease_duration_ms(lease_duration_ms)
        with self._transaction() as state:
            run = self._get_run(state, run_id)
            if (
                run["lease_owner"] != owner_id
                or run["fencing_token"] != fencing_token
            ):
                raise StaleFencingTokenError(
                    f"journal: renew by {owner_id!r} token {fencing_token}, "
                    f"run owner {run['lease_owner']!r} "
                    f"token {run['fencing_token']}"
                )
            now = self._now_ms()
            run["lease_expires_at_unix_ms"] = now + duration
            run["updated_at_unix_ms"] = now
            return run["lease_expires_at_unix_ms"]

    def release_run_lease(
        self, run_id: str, owner_id: str, fencing_token: int
    ) -> None:
        with self._transaction() as state:
            run = self._get_run(state, run_id)
            if (
                run["lease_owner"] != owner_id
                or run["fencing_token"] != fencing_token
            ):
                raise StaleFencingTokenError(
                    f"journal: release by {owner_id!r} token {fencing_token}, "
                    f"run owner {run['lease_owner']!r} "
                    f"token {run['fencing_token']}"
                )
            run["lease_owner"] = ""
            run["lease_expires_at_unix_ms"] = 0
            run["updated_at_unix_ms"] = self._now_ms()

    def get_journal(
        self, run_id: str, after_seq: int = -1, page_size: int = 0
    ) -> JournalPage:
        if after_seq < -1:
            raise InvalidRecordError("after_seq must be -1 or greater")
        size = _page_size(page_size)
        with self._read() as state:
            self._get_run(state, run_id)
            records = [
                self._record_from_dict(raw)
                for raw in self._records(state, run_id)
                if raw["seq"] > after_seq
            ]
            page = records[:size]
            return JournalPage(
                records=page,
                next_after_seq=page[-1].seq if page else after_seq,
                has_more=len(records) > size,
            )

    def get_run(self, run_id: str) -> RunState:
        with self._read() as state:
            run = self._get_run(state, run_id)
            return RunState(
                run_id=run_id,
                status=run["status"],
                journal_length=run["next_seq"],
                lease_owner_id=run["lease_owner"],
                fencing_token=run["fencing_token"],
            )

    # -- appends ----------------------------------------------------------

    def _append(
        self,
        header: AppendHeader,
        kind: RecordKind,
        idempotency_key: str,
        payload: JsonValue,
    ) -> AppendResult:
        if not header.run_id:
            raise InvalidRecordError("header.run_id is required")
        if header.attempt < 0:
            raise InvalidRecordError("header.attempt must not be negative")
        attempt = header.attempt
        if kind.is_step_record:
            if not header.step_id:
                raise InvalidRecordError(
                    f"step_id is required for {kind.value}"
                )
            if attempt == 0:
                attempt = 1
        if kind.is_intent:
            if not idempotency_key:
                raise InvalidRecordError(
                    f"idempotency_key is required for {kind.value}"
                )
            if not header.input_hash:
                raise InvalidRecordError(
                    f"input_hash is required for {kind.value}"
                )
        if kind.is_outcome and not idempotency_key:
            raise InvalidRecordError(
                f"idempotency_key is required for {kind.value}"
            )
        checked_payload = validate_json_value(payload, "payload")
        payload_bytes = canonical_json(checked_payload)
        if len(payload_bytes) > MAX_PAYLOAD_BYTES:
            raise PayloadTooLargeError("journal: payload exceeds size cap")
        # Store the canonical round-trip so equality checks and
        # replay see exactly what was journaled.
        checked_payload = json.loads(payload_bytes.decode("utf-8"))

        with self._transaction() as state:
            run = self._get_run(state, header.run_id)
            self._check_fencing(run, header.fencing_token)
            records = self._records(state, header.run_id)
            step_records = [
                raw for raw in records if raw.get("step_id") == header.step_id
            ] if kind.is_step_record else []
            if kind.is_step_record:
                self._check_step_identity(step_records, header)
            duplicate = self._check_duplicate(
                run, records, step_records, header, kind,
                idempotency_key, checked_payload, attempt,
            )
            if duplicate is not None:
                return AppendResult(
                    record=self._record_from_dict(duplicate),
                    deduplicated=True,
                )
            if run["status"] != "running":
                raise RunTerminalError(
                    f"journal: run is in a terminal state: {run['status']}"
                )
            if idempotency_key:
                pointer = state["idempotency"].get(idempotency_key)
                if pointer is not None:
                    existing = self._records(state, pointer["run_id"])[
                        pointer["seq"]
                    ]
                    same_step_outcome = (
                        kind.is_outcome
                        and RecordKind(existing["kind"]).is_intent
                        and existing["run_id"] == header.run_id
                        and existing.get("step_id") == header.step_id
                    )
                    if not same_step_outcome:
                        raise IdempotencyConflictError(
                            "journal: idempotency key already used by "
                            f"run {pointer['run_id']} seq {pointer['seq']}"
                        )
            now = self._now_ms()
            record = JournalRecord(
                schema_version=SCHEMA_VERSION,
                run_id=header.run_id,
                seq=run["next_seq"],
                step_id=header.step_id,
                parent_step_id=header.parent_step_id,
                kind=kind,
                attempt=attempt,
                name=header.name,
                input_hash=header.input_hash,
                idempotency_key=idempotency_key,
                fencing_token=header.fencing_token,
                trace_id=header.trace_id,
                span_id=header.span_id,
                created_at_unix_ms=now,
                payload=checked_payload,
            )
            self._put_record(state, record)
            run["next_seq"] += 1
            run["updated_at_unix_ms"] = now
            if kind is RecordKind.RUN_COMPLETED:
                run["status"] = "completed"
            elif kind is RecordKind.RUN_FAILED:
                run["status"] = "failed"
            elif kind is RecordKind.RUN_HALTED:
                run["status"] = "halted"
            return AppendResult(record=record, deduplicated=False)

    @staticmethod
    def _check_fencing(run: dict[str, Any], token: int) -> None:
        if not run["lease_owner"] and run["fencing_token"] == 0 and token == 0:
            return
        if run["lease_owner"] and token == run["fencing_token"]:
            return
        raise StaleFencingTokenError(
            f"journal: append carries token {token}, run is at token "
            f"{run['fencing_token']} (owner {run['lease_owner']!r})"
        )

    @staticmethod
    def _check_step_identity(
        step_records: list[dict[str, Any]], header: AppendHeader
    ) -> None:
        for raw in step_records:
            if raw.get("name") and header.name and raw["name"] != header.name:
                raise DivergenceError(
                    f"journal: step {header.step_id} journaled as "
                    f"{raw['name']!r}, append says {header.name!r}"
                )
            if (
                raw.get("input_hash")
                and header.input_hash
                and raw["input_hash"] != header.input_hash
            ):
                raise DivergenceError(
                    f"journal: step {header.step_id} input hash changed"
                )

    @staticmethod
    def _latest(
        step_records: list[dict[str, Any]], kinds: tuple[RecordKind, ...]
    ) -> dict[str, Any] | None:
        found = None
        for raw in step_records:
            if RecordKind(raw["kind"]) in kinds:
                found = raw
        return found

    def _check_duplicate(
        self,
        run: dict[str, Any],
        records: list[dict[str, Any]],
        step_records: list[dict[str, Any]],
        header: AppendHeader,
        kind: RecordKind,
        idempotency_key: str,
        payload: JsonValue,
        attempt: int,
    ) -> dict[str, Any] | None:
        """Return the stored record for a deduplicated retry, else None."""
        if kind.is_intent:
            intent = self._latest(
                step_records,
                (RecordKind.TOOL_INTENT, RecordKind.LLM_INTENT),
            )
            if intent is None:
                return None
            if intent.get("idempotency_key") == idempotency_key:
                return intent
            outcome = self._outcome_after(step_records, intent)
            if outcome is not None and self._outcome_status(outcome) == (
                ToolOutcomeStatus.FAILED_NO_EFFECT.value
            ):
                return None
            raise DivergenceError(
                f"journal: step {header.step_id} already has an intent "
                "under a different idempotency key"
            )
        if kind.is_outcome:
            intent = self._latest(
                step_records,
                (RecordKind.TOOL_INTENT, RecordKind.LLM_INTENT),
            )
            if intent is None:
                raise NoIntentError(f"journal: step {header.step_id}")
            if intent.get("idempotency_key") != idempotency_key:
                raise DivergenceError(
                    "journal: outcome key does not match intent key "
                    f"for step {header.step_id}"
                )
            outcome = self._outcome_after(step_records, intent)
            if outcome is None:
                return None
            if outcome.get("payload") == payload:
                return outcome
            raise OutcomeConflictError(f"journal: step {header.step_id}")
        if kind is RecordKind.STEP_COMPLETED:
            completed = self._latest(
                step_records, (RecordKind.STEP_COMPLETED,)
            )
            if completed is None:
                return None
            if completed.get("payload") == payload:
                return completed
            raise DivergenceError(
                f"journal: step {header.step_id} already completed "
                "with a different output"
            )
        if kind is RecordKind.STEP_FAILED:
            for raw in step_records:
                if raw["kind"] != RecordKind.STEP_FAILED.value:
                    continue
                if raw.get("attempt", 0) != attempt:
                    continue
                if raw.get("payload") == payload:
                    return raw
                raise DivergenceError(
                    f"journal: step {header.step_id} attempt {attempt} "
                    "already failed with a different error"
                )
            return None
        if kind.is_terminal:
            if run["status"] == "running":
                return None
            # The terminal record is last: nothing appends after it.
            return records[run["next_seq"] - 1]
        return None

    @staticmethod
    def _outcome_after(
        step_records: list[dict[str, Any]], intent: dict[str, Any]
    ) -> dict[str, Any] | None:
        found = None
        for raw in step_records:
            if raw["seq"] <= intent["seq"]:
                continue
            if RecordKind(raw["kind"]).is_outcome:
                found = raw
        return found

    @staticmethod
    def _outcome_status(record: dict[str, Any]) -> str:
        if record["kind"] == RecordKind.LLM_COMPLETED.value:
            return ToolOutcomeStatus.SUCCEEDED.value
        payload = record.get("payload") or {}
        return payload.get("status") or ToolOutcomeStatus.SUCCEEDED.value

    def append_step_completed(
        self, header: AppendHeader, output: JsonValue
    ) -> AppendResult:
        return self._append(
            header, RecordKind.STEP_COMPLETED, "", {"output": output}
        )

    def append_step_failed(
        self,
        header: AppendHeader,
        *,
        error_type: str,
        error_message: str,
        retryable: bool,
    ) -> AppendResult:
        return self._append(
            header,
            RecordKind.STEP_FAILED,
            "",
            {
                "error_type": error_type,
                "error_message": error_message,
                "retryable": retryable,
            },
        )

    def append_tool_intent(
        self,
        header: AppendHeader,
        *,
        tool_call_id: str,
        tool_name: str,
        idempotency_key: str,
        effect_epoch: int,
        arguments: JsonValue,
        idempotency_mode: ToolIdempotencyMode,
    ) -> AppendResult:
        if not tool_name:
            raise InvalidRecordError("tool_name is required")
        if effect_epoch < 0:
            raise InvalidRecordError("effect_epoch must not be negative")
        header = self._intent_header(header, arguments)
        return self._append(
            header,
            RecordKind.TOOL_INTENT,
            idempotency_key,
            {
                "tool_call_id": tool_call_id,
                "tool_name": tool_name,
                "effect_epoch": effect_epoch,
                "arguments": arguments,
                "idempotency_mode": ToolIdempotencyMode(
                    idempotency_mode
                ).value,
            },
        )

    def append_tool_outcome(
        self,
        header: AppendHeader,
        *,
        tool_call_id: str,
        idempotency_key: str,
        status: ToolOutcomeStatus,
        result: JsonValue,
        error_type: str = "",
        error_message: str = "",
        reconciled: bool = False,
    ) -> AppendResult:
        return self._append(
            header,
            RecordKind.TOOL_OUTCOME,
            idempotency_key,
            {
                "status": ToolOutcomeStatus(status).value,
                "tool_call_id": tool_call_id,
                "result": result,
                "error_type": error_type,
                "error_message": error_message,
                "reconciled": reconciled,
            },
        )

    def append_llm_intent(
        self,
        header: AppendHeader,
        *,
        provider: str,
        model: str,
        request_hash: str,
        idempotency_key: str,
        request: JsonValue,
    ) -> AppendResult:
        if not header.input_hash and request_hash:
            header = AppendHeader(
                **{**header.__dict__, "input_hash": request_hash}
            )
        header = self._intent_header(header, request)
        return self._append(
            header,
            RecordKind.LLM_INTENT,
            idempotency_key,
            {
                "provider": provider,
                "model": model,
                "request_hash": request_hash,
                "request": request,
                "effect_epoch": 0,
            },
        )

    def append_llm_completed(
        self,
        header: AppendHeader,
        *,
        idempotency_key: str,
        response: JsonValue,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        provider_request_id: str = "",
        latency_ms: int = 0,
    ) -> AppendResult:
        if prompt_tokens < 0 or completion_tokens < 0 or latency_ms < 0:
            raise InvalidRecordError(
                "token counts and latency_ms must not be negative"
            )
        return self._append(
            header,
            RecordKind.LLM_COMPLETED,
            idempotency_key,
            {
                "response": response,
                "provider_request_id": provider_request_id,
                "latency_ms": latency_ms,
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            },
        )

    def complete_run(
        self, header: AppendHeader, output: JsonValue
    ) -> AppendResult:
        return self._append(
            header, RecordKind.RUN_COMPLETED, "", {"output": output}
        )

    def fail_run(
        self,
        header: AppendHeader,
        *,
        error_type: str,
        error_message: str,
        last_step_id: str = "",
    ) -> AppendResult:
        return self._append(
            header,
            RecordKind.RUN_FAILED,
            "",
            {
                "error_type": error_type,
                "error_message": error_message,
                "last_step_id": last_step_id,
            },
        )

    def halt_run(
        self, header: AppendHeader, *, reason: str, detail: str = ""
    ) -> AppendResult:
        return self._append(
            header,
            RecordKind.RUN_HALTED,
            "",
            {"reason": reason, "detail": detail},
        )

    @staticmethod
    def _intent_header(
        header: AppendHeader, arguments: JsonValue
    ) -> AppendHeader:
        if header.input_hash:
            return header
        return AppendHeader(
            **{**header.__dict__, "input_hash": hash_json(arguments)}
        )
