"""Relay runtime: runs, ``@step``, ``@tool``, and recorded LLM calls.

Agent code runs inside ``with relay.run(...) as run:`` (or
``relay.execute(fn, ...)``). Decorated functions called inside the
run are journaled under deterministic step IDs derived from their
position in the run, per DESIGN.md:

- A pure ``@step`` journals ``STEP_COMPLETED`` after it returns.
  On resume the recorded output is returned and the function does
  not run again.
- A ``@tool(side_effect=True)`` journals ``TOOL_INTENT`` before it
  executes and ``TOOL_OUTCOME`` after. The tool receives a derived
  idempotency key. On resume, an intent with no outcome is
  reconciled by key (lookup, idempotent re-execution, or the
  declared no-support policy) before anything re-executes, and a
  recorded outcome is replayed without calling the tool.
- ``run.llm_call(client, request, ...)`` journals ``LLM_INTENT``
  before the provider call and ``LLM_COMPLETED`` with the full
  response before agent code sees it. On resume the recorded
  response replays with no provider call and no tokens re-spent.

Step inputs, outputs, tool arguments and results, and LLM requests
and responses must be JSON values. Control flow must depend only
on journaled values; wall-clock or random reads that affect which
step comes next must themselves be steps. Execution is sequential
in v1: parallel branches are reserved in the step ID scheme but
not implemented.
"""

from __future__ import annotations

import copy
import functools
import inspect
import threading
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable, Optional, TypeVar

from .errors import (
    DefinitiveToolFailure,
    DivergenceError,
    JournalError,
    LLMCallError,
    RelayError,
    RunTerminalError,
    SerializationError,
    SimulatedCrash,
    StaleFencingTokenError,
    UnknownToolOutcomeError,
    UnreconciledIntentError,
)
from .journal import (
    AppendHeader,
    AppendResult,
    JournalClient,
    JournalRecord,
    JsonValue,
    RecordKind,
    ToolIdempotencyMode,
    ToolOutcomeStatus,
    derive_idempotency_key,
    hash_json,
    validate_json_value,
)

F = TypeVar("F", bound=Callable[..., Any])

_active_run: ContextVar[Optional["RunContext"]] = ContextVar(
    "relay_active_run", default=None
)


@dataclass(frozen=True)
class Lookup:
    """Result of a tool lookup by idempotency key.

    Return ``Lookup.found(result)`` when the effect already
    happened under the key, and ``Lookup.not_found()`` only when
    the answer is authoritative: a lagging not-found followed by
    re-execution is exactly how duplicates happen.
    """

    found: bool
    result: JsonValue = None

    @classmethod
    def found_result(cls, result: JsonValue) -> "Lookup":
        return cls(found=True, result=result)

    @classmethod
    def not_found(cls) -> "Lookup":
        return cls(found=False, result=None)


# ``Lookup.found`` reads better at call sites than ``found_result``;
# the dataclass field keeps the plain name, so alias the constructor.
Lookup.found = Lookup.found_result  # type: ignore[attr-defined]


_MODE_ALIASES = {
    "lookup": ToolIdempotencyMode.LOOKUP_BY_KEY,
    "lookup_by_key": ToolIdempotencyMode.LOOKUP_BY_KEY,
    "idempotent_execute": ToolIdempotencyMode.IDEMPOTENT_EXECUTE,
    "idempotent": ToolIdempotencyMode.IDEMPOTENT_EXECUTE,
    "transactional": ToolIdempotencyMode.TRANSACTIONAL,
    "none_halt": ToolIdempotencyMode.NONE_HALT,
    "halt": ToolIdempotencyMode.NONE_HALT,
    "none_at_least_once": ToolIdempotencyMode.NONE_AT_LEAST_ONCE,
    "at_least_once": ToolIdempotencyMode.NONE_AT_LEAST_ONCE,
    "none_at_most_once": ToolIdempotencyMode.NONE_AT_MOST_ONCE,
    "at_most_once": ToolIdempotencyMode.NONE_AT_MOST_ONCE,
}


def _normalize_mode(
    mode: str | ToolIdempotencyMode,
) -> ToolIdempotencyMode:
    if isinstance(mode, ToolIdempotencyMode):
        return mode
    try:
        return _MODE_ALIASES[mode]
    except KeyError:
        raise ValueError(
            f"unknown tool idempotency mode {mode!r}; expected one of "
            f"{sorted(_MODE_ALIASES)}"
        ) from None


def _bound_arguments(
    fn: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    step_name: str,
    drop: tuple[str, ...] = (),
) -> dict[str, JsonValue]:
    """Bind call arguments to parameter names for hashing.

    ``self``/``cls`` and dropped names (the injected idempotency
    key) are excluded. Defaults are applied, so calling with and
    without an explicit default hashes the same.
    """
    signature = inspect.signature(fn)
    if drop:
        # Dropped parameters (the injected idempotency key) are not
        # supplied by the caller, so bind partially and check the
        # remaining required parameters explicitly.
        bound = signature.bind_partial(*args, **kwargs)
        missing = [
            name
            for name, parameter in signature.parameters.items()
            if name not in bound.arguments
            and name not in drop
            and parameter.default is inspect.Parameter.empty
            and parameter.kind
            not in (
                inspect.Parameter.VAR_POSITIONAL,
                inspect.Parameter.VAR_KEYWORD,
            )
        ]
        if missing:
            raise TypeError(
                f"{fn.__name__} missing required argument(s): "
                + ", ".join(missing)
            )
    else:
        bound = signature.bind(*args, **kwargs)
    bound.apply_defaults()
    arguments: dict[str, JsonValue] = {}
    for name, value in bound.arguments.items():
        if name in ("self", "cls") or name in drop:
            continue
        parameter = signature.parameters[name]
        if parameter.kind is inspect.Parameter.VAR_POSITIONAL:
            value = list(value)
        elif parameter.kind is inspect.Parameter.VAR_KEYWORD:
            value = dict(value)
        arguments[name] = value
    try:
        return validate_json_value(arguments, f"step {step_name!r} input")
    except SerializationError as exc:
        raise SerializationError(
            f"step {step_name!r} input is not journalable: {exc}"
        ) from exc


def _accepts_idempotency_key(fn: Callable[..., Any]) -> bool:
    signature = inspect.signature(fn)
    for parameter in signature.parameters.values():
        if parameter.name == "idempotency_key":
            return parameter.kind in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                inspect.Parameter.KEYWORD_ONLY,
            )
        if parameter.kind is inspect.Parameter.VAR_KEYWORD:
            return True
    return False


def _call_with_key(
    fn: Callable[..., Any],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    idempotency_key: str,
) -> Any:
    if "idempotency_key" in kwargs:
        raise RelayError(
            "idempotency_key is supplied by Relay; do not pass it "
            "to a tool or LLM client call yourself"
        )
    if _accepts_idempotency_key(fn):
        return fn(*args, **kwargs, idempotency_key=idempotency_key)
    return fn(*args, **kwargs)


class Relay:
    """Entry point: binds a journal client to an agent identity."""

    def __init__(
        self,
        journal: JournalClient,
        *,
        agent_name: str,
        code_version: str = "dev",
        owner_id: str | None = None,
        lease_duration_ms: int = 30_000,
        heartbeat: bool = True,
        trace_id: str = "",
    ) -> None:
        self.journal = journal
        self.agent_name = agent_name
        self.code_version = code_version
        # The owner ID is the worker identity that may re-acquire
        # the lease after a crash, fencing its previous incarnation.
        # Keep it stable across process lifetimes of one worker and
        # distinct between concurrent workers.
        self.owner_id = owner_id or agent_name
        self.lease_duration_ms = lease_duration_ms
        self.heartbeat = heartbeat
        self.trace_id = trace_id

    def run(
        self,
        *,
        run_id: str | None = None,
        start_idempotency_key: str | None = None,
        input: JsonValue = None,
    ) -> "RunContext":
        """Start or resume one run as a context manager.

        Supply a stable ``run_id`` (and ideally a stable
        ``start_idempotency_key``) for any run that must resume
        after a crash: resume is calling ``run`` again with the
        same IDs and the same code path.
        """
        return RunContext(
            self,
            run_id=run_id,
            start_idempotency_key=start_idempotency_key,
            input=input,
        )

    def execute(
        self,
        fn: Callable[["RunContext"], JsonValue],
        *,
        run_id: str | None = None,
        start_idempotency_key: str | None = None,
        input: JsonValue = None,
    ) -> JsonValue:
        """Run ``fn(run)`` and journal its return value as run output."""
        with self.run(
            run_id=run_id,
            start_idempotency_key=start_idempotency_key,
            input=input,
        ) as run:
            output = fn(run)
            run.set_output(output)
            return output


class _Frame:
    """One nesting scope for deterministic ordinal step IDs."""

    __slots__ = ("path", "counter")

    def __init__(self, path: tuple[int, ...]) -> None:
        self.path = path
        self.counter = 0


class RunContext:
    """One process lifetime of one run."""

    def __init__(
        self,
        relay: Relay,
        *,
        run_id: str | None,
        start_idempotency_key: str | None,
        input: JsonValue,
    ) -> None:
        self.relay = relay
        self.journal = relay.journal
        self._requested_run_id = run_id or str(uuid.uuid4())
        self._start_key = start_idempotency_key or (
            f"relay:start:{self._requested_run_id}"
        )
        self.input = validate_json_value(input, "run input")
        self.run_id = self._requested_run_id
        self.fencing_token = 0
        self.output: JsonValue = None
        self.llm_replay_hits = 0
        self._records: list[JournalRecord] = []
        self._by_step: dict[str, list[JournalRecord]] = {}
        self._frames: list[_Frame] = [_Frame(())]
        self._last_step_id = ""
        self._context_token = None
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None
        self._heartbeat_error: Exception | None = None
        self._entered = False

    # -- lifecycle --------------------------------------------------------

    def __enter__(self) -> "RunContext":
        if self._entered:
            raise RelayError("run context entered twice")
        self._entered = True
        started = self.journal.start_run(
            run_id=self._requested_run_id,
            start_idempotency_key=self._start_key,
            agent_name=self.relay.agent_name,
            code_version=self.relay.code_version,
            input=self.input,
            trace_id=self.relay.trace_id,
        )
        # A deduplicated start returns the stored run; its ID is the
        # identity from here on.
        self.run_id = started.run_id
        lease = self.journal.acquire_run_lease(
            self.run_id, self.relay.owner_id, self.relay.lease_duration_ms
        )
        self.fencing_token = lease.fencing_token
        try:
            self._load_journal()
            state = self.journal.get_run(self.run_id)
            if state.status in ("failed", "halted"):
                raise RunTerminalError(
                    f"run {self.run_id} is {state.status} and cannot resume"
                )
            self._check_run_input()
        except BaseException:
            self._release_quietly()
            raise
        self._context_token = _active_run.set(self)
        self._start_heartbeat()
        return self

    def __exit__(self, exc_type, exc, traceback) -> bool:
        try:
            if exc is None:
                self._complete()
            elif isinstance(exc, SimulatedCrash) or not isinstance(
                exc, Exception
            ):
                # Process death (real or simulated): no terminal
                # record, no lease release. The next lifetime
                # re-acquires as the same owner and reconciles.
                self._stop_heartbeat()
                return False
            elif isinstance(
                exc,
                (
                    DivergenceError,
                    UnreconciledIntentError,
                    UnknownToolOutcomeError,
                ),
            ):
                self._halt_for(exc)
            elif isinstance(exc, (JournalError, LLMCallError)):
                # Infrastructure failure or a pending LLM intent:
                # leave the run running so resume can reconcile.
                pass
            else:
                self._fail_for(exc)
            self._stop_heartbeat()
            self._release_quietly()
            return False
        finally:
            self._stop_heartbeat()
            if self._context_token is not None:
                _active_run.reset(self._context_token)
                self._context_token = None

    def set_output(self, output: JsonValue) -> None:
        self.output = validate_json_value(output, "run output")

    def _complete(self) -> None:
        self._check_heartbeat()
        existing = self._terminal_record()
        if existing is not None:
            recorded = (existing.payload or {}).get("output")
            if existing.kind is RecordKind.RUN_COMPLETED and (
                recorded != self.output
            ):
                raise DivergenceError(
                    f"run {self.run_id} already completed with a "
                    "different output"
                )
            return
        result = self.journal.complete_run(
            self._header(name=self.relay.agent_name), self.output
        )
        self._index(result)

    def _fail_for(self, exc: BaseException) -> None:
        if self._terminal_record() is not None:
            return
        try:
            result = self.journal.fail_run(
                self._header(name=self.relay.agent_name),
                error_type=type(exc).__name__,
                error_message=str(exc),
                last_step_id=self._last_step_id,
            )
            self._index(result)
        except JournalError:
            # The original exception is the one that matters; a
            # failed RUN_FAILED append leaves the run resumable,
            # which is the safe direction.
            pass

    def _halt_for(self, exc: BaseException) -> None:
        if self._terminal_record() is not None:
            return
        reason = (
            "divergence"
            if isinstance(exc, DivergenceError)
            else "unreconciled_intent"
        )
        try:
            result = self.journal.halt_run(
                self._header(name=self.relay.agent_name),
                reason=reason,
                detail=str(exc),
            )
            self._index(result)
        except JournalError:
            pass

    def _release_quietly(self) -> None:
        try:
            self.journal.release_run_lease(
                self.run_id, self.relay.owner_id, self.fencing_token
            )
        except JournalError:
            pass

    def _start_heartbeat(self) -> None:
        if not self.relay.heartbeat:
            return
        interval = max(0.05, self.relay.lease_duration_ms / 3000.0)

        def renew() -> None:
            while not self._heartbeat_stop.wait(interval):
                try:
                    self.journal.renew_run_lease(
                        self.run_id,
                        self.relay.owner_id,
                        self.fencing_token,
                        self.relay.lease_duration_ms,
                    )
                except Exception as exc:  # surfaced on next append
                    self._heartbeat_error = exc
                    return

        self._heartbeat_thread = threading.Thread(
            target=renew, name=f"relay-heartbeat-{self.run_id}", daemon=True
        )
        self._heartbeat_thread.start()

    def _stop_heartbeat(self) -> None:
        self._heartbeat_stop.set()
        thread = self._heartbeat_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2.0)
        self._heartbeat_thread = None

    def _check_heartbeat(self) -> None:
        if self._heartbeat_error is not None:
            raise StaleFencingTokenError(
                f"run lease heartbeat failed: {self._heartbeat_error}"
            ) from self._heartbeat_error

    # -- journal snapshot --------------------------------------------------

    def _load_journal(self) -> None:
        after_seq = -1
        while True:
            page = self.journal.get_journal(
                self.run_id, after_seq=after_seq, page_size=1000
            )
            for record in page.records:
                self._index_record(record)
            if not page.has_more:
                return
            after_seq = page.next_after_seq

    def _index(self, result: AppendResult) -> None:
        self._index_record(result.record)

    def _index_record(self, record: JournalRecord) -> None:
        if any(existing.seq == record.seq for existing in self._records):
            return
        self._records.append(record)
        if record.step_id:
            self._by_step.setdefault(record.step_id, []).append(record)

    def _check_run_input(self) -> None:
        for record in self._records:
            if record.kind is RecordKind.RUN_STARTED:
                recorded = (record.payload or {}).get("input")
                if recorded != self.input:
                    raise DivergenceError(
                        f"run {self.run_id} started with a different input"
                    )
                return

    def _terminal_record(self) -> JournalRecord | None:
        for record in reversed(self._records):
            if record.kind.is_terminal:
                return record
        return None

    def _header(
        self,
        *,
        step_id: str = "",
        parent_step_id: str = "",
        attempt: int = 0,
        name: str = "",
        input_hash: str = "",
    ) -> AppendHeader:
        return AppendHeader(
            run_id=self.run_id,
            step_id=step_id,
            parent_step_id=parent_step_id,
            attempt=attempt,
            name=name,
            input_hash=input_hash,
            fencing_token=self.fencing_token,
            trace_id=self.relay.trace_id,
        )

    def _allocate_step(self) -> tuple[str, str, tuple[int, ...]]:
        frame = self._frames[-1]
        ordinal = frame.counter
        frame.counter += 1
        path = frame.path + (ordinal,)
        step_id = f"{self.run_id}:" + ".".join(str(p) for p in path)
        parent_step_id = (
            f"{self.run_id}:" + ".".join(str(p) for p in frame.path)
            if frame.path
            else ""
        )
        self._last_step_id = step_id
        return step_id, parent_step_id, path

    def _step_records(self, step_id: str) -> list[JournalRecord]:
        return self._by_step.get(step_id, [])

    def _check_identity(
        self, step_id: str, name: str, input_hash: str
    ) -> None:
        for record in self._step_records(step_id):
            if record.name and record.name != name:
                raise DivergenceError(
                    f"step {step_id} journaled as {record.name!r}, "
                    f"program says {name!r}"
                )
            if record.input_hash and record.input_hash != input_hash:
                raise DivergenceError(
                    f"step {step_id} input changed under a live run"
                )

    @staticmethod
    def _latest(
        records: list[JournalRecord], kinds: tuple[RecordKind, ...]
    ) -> JournalRecord | None:
        found = None
        for record in records:
            if record.kind in kinds:
                found = record
        return found

    @staticmethod
    def _outcome_after(
        records: list[JournalRecord], intent: JournalRecord
    ) -> JournalRecord | None:
        found = None
        for record in records:
            if record.seq > intent.seq and record.kind.is_outcome:
                found = record
        return found

    # -- pure steps ---------------------------------------------------------

    def _run_pure_step(
        self,
        fn: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        *,
        name: str,
        max_attempts: int,
        retry_backoff_seconds: float,
        retry_on: tuple[type[BaseException], ...],
    ) -> JsonValue:
        self._check_heartbeat()
        step_id, parent_step_id, path = self._allocate_step()
        arguments = _bound_arguments(fn, args, kwargs, step_name=name)
        input_hash = hash_json(arguments)
        self._check_identity(step_id, name, input_hash)
        records = self._step_records(step_id)
        completed = self._latest(records, (RecordKind.STEP_COMPLETED,))
        if completed is not None:
            return copy.deepcopy((completed.payload or {}).get("output"))
        failures = [
            r for r in records if r.kind is RecordKind.STEP_FAILED
        ]
        attempt = len(failures) + 1
        if attempt > max_attempts:
            last = failures[-1].payload or {}
            raise RelayError(
                f"step {name!r} already failed {len(failures)} times "
                f"(max_attempts={max_attempts}); last error: "
                f"{last.get('error_type')}: {last.get('error_message')}"
            )
        while True:
            self._frames.append(_Frame(path))
            try:
                output = fn(*args, **kwargs)
            except BaseException as exc:
                self._frames.pop()
                if not isinstance(exc, Exception):
                    raise
                retryable = isinstance(exc, retry_on)
                result = self.journal.append_step_failed(
                    self._header(
                        step_id=step_id,
                        parent_step_id=parent_step_id,
                        attempt=attempt,
                        name=name,
                        input_hash=input_hash,
                    ),
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    retryable=retryable and attempt < max_attempts,
                )
                self._index(result)
                if retryable and attempt < max_attempts:
                    attempt += 1
                    if retry_backoff_seconds > 0:
                        time.sleep(
                            retry_backoff_seconds * (2 ** (attempt - 2))
                        )
                    continue
                raise
            self._frames.pop()
            try:
                checked = validate_json_value(
                    output, f"step {name!r} output"
                )
            except SerializationError as exc:
                raise SerializationError(
                    f"step {name!r} output is not journalable: {exc}"
                ) from exc
            result = self.journal.append_step_completed(
                self._header(
                    step_id=step_id,
                    parent_step_id=parent_step_id,
                    attempt=attempt,
                    name=name,
                    input_hash=input_hash,
                ),
                checked,
            )
            self._index(result)
            return copy.deepcopy(checked)

    # -- tools ---------------------------------------------------------------

    def _run_tool(
        self,
        fn: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        *,
        name: str,
        mode: ToolIdempotencyMode,
        lookup: Callable[..., Any] | None,
        max_attempts: int,
    ) -> JsonValue:
        self._check_heartbeat()
        if "idempotency_key" in kwargs:
            raise RelayError(
                "idempotency_key is supplied by Relay; do not pass it "
                "to a tool call yourself"
            )
        step_id, parent_step_id, path = self._allocate_step()
        arguments = _bound_arguments(
            fn, args, kwargs, step_name=name, drop=("idempotency_key",)
        )
        input_hash = hash_json(arguments)
        self._check_identity(step_id, name, input_hash)
        tool_call_id = f"{step_id}/tool/0"

        while True:
            records = self._step_records(step_id)
            intent = self._latest(
                records,
                (RecordKind.TOOL_INTENT, RecordKind.LLM_INTENT),
            )
            outcome = (
                self._outcome_after(records, intent)
                if intent is not None
                else None
            )
            if outcome is not None:
                status = (outcome.payload or {}).get("status")
                if status == ToolOutcomeStatus.SUCCEEDED.value:
                    return copy.deepcopy(
                        (outcome.payload or {}).get("result")
                    )
                # Definitive failure: the next attempt is a new
                # logical effect with a fresh epoch and key.
                epoch = int((intent.payload or {}).get("effect_epoch", 0)) + 1
                if epoch >= max_attempts:
                    error = outcome.payload or {}
                    raise DefinitiveToolFailure(
                        f"tool {name!r} failed with no effect "
                        f"{epoch} times; last error: "
                        f"{error.get('error_type')}: "
                        f"{error.get('error_message')}"
                    )
                key = derive_idempotency_key(
                    self.run_id, tool_call_id, name, epoch
                )
                self._append_tool_intent(
                    step_id, parent_step_id, name, input_hash,
                    tool_call_id, key, epoch, arguments, mode,
                    attempt=epoch + 1,
                )
                reconciled = False
            elif intent is not None:
                # Intent with no outcome: the effect may or may not
                # have happened. Reconcile by key before executing.
                epoch = int((intent.payload or {}).get("effect_epoch", 0))
                key = intent.idempotency_key
                expected = derive_idempotency_key(
                    self.run_id, tool_call_id, name, epoch
                )
                if key != expected:
                    raise DivergenceError(
                        f"step {step_id} intent key does not match "
                        "the derived key for this tool call"
                    )
                found, result = self._reconcile(
                    name, mode, lookup, key, arguments
                )
                if found:
                    self._append_tool_outcome(
                        step_id, parent_step_id, name, input_hash,
                        tool_call_id, key,
                        ToolOutcomeStatus.SUCCEEDED, result,
                        reconciled=True, attempt=epoch + 1,
                    )
                    return copy.deepcopy(result)
                if mode is ToolIdempotencyMode.NONE_AT_MOST_ONCE:
                    self._append_tool_outcome(
                        step_id, parent_step_id, name, input_hash,
                        tool_call_id, key,
                        ToolOutcomeStatus.SUCCEEDED, None,
                        reconciled=True, attempt=epoch + 1,
                    )
                    return None
                reconciled = True
            else:
                epoch = 0
                key = derive_idempotency_key(
                    self.run_id, tool_call_id, name, epoch
                )
                self._append_tool_intent(
                    step_id, parent_step_id, name, input_hash,
                    tool_call_id, key, epoch, arguments, mode,
                    attempt=1,
                )
                reconciled = False

            # Journal-before-execute: the intent above has committed
            # (or was already committed) before this call runs.
            self._frames.append(_Frame(path))
            try:
                result = _call_with_key(fn, args, kwargs, key)
            except DefinitiveToolFailure as exc:
                self._frames.pop()
                self._append_tool_outcome(
                    step_id, parent_step_id, name, input_hash,
                    tool_call_id, key,
                    ToolOutcomeStatus.FAILED_NO_EFFECT, None,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    reconciled=reconciled, attempt=epoch + 1,
                )
                if epoch + 1 < max_attempts:
                    continue
                raise
            except BaseException as exc:
                self._frames.pop()
                if not isinstance(exc, Exception):
                    raise
                raise UnknownToolOutcomeError(
                    f"tool {name!r} raised {type(exc).__name__}: {exc}; "
                    "the effect may or may not have happened, so no "
                    "outcome was journaled and the run halts for "
                    "reconciliation"
                ) from exc
            self._frames.pop()
            try:
                checked = validate_json_value(
                    result, f"tool {name!r} result"
                )
            except SerializationError as exc:
                raise UnknownToolOutcomeError(
                    f"tool {name!r} result is not journalable: {exc}; "
                    "the effect happened but its outcome cannot be "
                    "recorded, so the run halts for reconciliation"
                ) from exc
            self._append_tool_outcome(
                step_id, parent_step_id, name, input_hash,
                tool_call_id, key, ToolOutcomeStatus.SUCCEEDED, checked,
                reconciled=reconciled, attempt=epoch + 1,
            )
            return copy.deepcopy(checked)

    def _reconcile(
        self,
        name: str,
        mode: ToolIdempotencyMode,
        lookup: Callable[..., Any] | None,
        key: str,
        arguments: dict[str, JsonValue],
    ) -> tuple[bool, JsonValue]:
        """Resolve a pending intent. Returns (found, result)."""
        if mode in (
            ToolIdempotencyMode.LOOKUP_BY_KEY,
            ToolIdempotencyMode.TRANSACTIONAL,
        ):
            if lookup is None:  # guarded at decoration time
                raise RelayError(f"tool {name!r} declares lookup mode "
                                 "without a lookup callable")
            try:
                if len(inspect.signature(lookup).parameters) >= 2:
                    found = lookup(key, copy.deepcopy(arguments))
                else:
                    found = lookup(key)
            except BaseException as exc:
                if not isinstance(exc, Exception):
                    raise
                raise UnknownToolOutcomeError(
                    f"lookup for tool {name!r} failed: {exc}"
                ) from exc
            if isinstance(found, Lookup):
                if found.found:
                    return True, validate_json_value(
                        found.result, f"tool {name!r} lookup result"
                    )
                return False, None
            if found is None:
                return False, None
            return True, validate_json_value(
                found, f"tool {name!r} lookup result"
            )
        if mode is ToolIdempotencyMode.NONE_HALT:
            raise UnreconciledIntentError(
                f"tool {name!r} has a journaled intent with no outcome "
                "and no idempotency support; an operator must decide "
                "whether the effect happened"
            )
        # IDEMPOTENT_EXECUTE, NONE_AT_LEAST_ONCE, NONE_AT_MOST_ONCE:
        # execution (or the assumed-done record) happens in the caller.
        return False, None

    def _append_tool_intent(
        self,
        step_id: str,
        parent_step_id: str,
        name: str,
        input_hash: str,
        tool_call_id: str,
        key: str,
        epoch: int,
        arguments: JsonValue,
        mode: ToolIdempotencyMode,
        *,
        attempt: int,
    ) -> None:
        self._check_heartbeat()
        result = self.journal.append_tool_intent(
            self._header(
                step_id=step_id,
                parent_step_id=parent_step_id,
                attempt=attempt,
                name=name,
                input_hash=input_hash,
            ),
            tool_call_id=tool_call_id,
            tool_name=name,
            idempotency_key=key,
            effect_epoch=epoch,
            arguments=arguments,
            idempotency_mode=mode,
        )
        self._index(result)

    def _append_tool_outcome(
        self,
        step_id: str,
        parent_step_id: str,
        name: str,
        input_hash: str,
        tool_call_id: str,
        key: str,
        status: ToolOutcomeStatus,
        result: JsonValue,
        *,
        error_type: str = "",
        error_message: str = "",
        reconciled: bool = False,
        attempt: int,
    ) -> None:
        self._check_heartbeat()
        appended = self.journal.append_tool_outcome(
            self._header(
                step_id=step_id,
                parent_step_id=parent_step_id,
                attempt=attempt,
                name=name,
                input_hash=input_hash,
            ),
            tool_call_id=tool_call_id,
            idempotency_key=key,
            status=status,
            result=result,
            error_type=error_type,
            error_message=error_message,
            reconciled=reconciled,
        )
        self._index(appended)

    # -- LLM calls -------------------------------------------------------------

    def llm_call(
        self,
        client: Any,
        request: JsonValue,
        *,
        provider: str,
        model: str,
        name: str | None = None,
        redact: Callable[[JsonValue], JsonValue] | None = None,
    ) -> JsonValue:
        """Record or replay one LLM call.

        ``client`` is a callable ``client(request, *,
        idempotency_key)`` or an object with a ``complete`` method
        of that shape. It must return a JSON value (a dict with
        ``content``, ``usage``, and ``provider_request_id`` fields
        is the expected shape; usage and request ID are extracted
        into the journal record when present). The full request is
        journaled after ``redact`` runs, and the request hash is
        computed over the redacted form, per DESIGN.md. Credentials
        must never be part of ``request``.
        """
        self._check_heartbeat()
        step_name = name or f"llm:{provider}:{model}"
        step_id, parent_step_id, path = self._allocate_step()
        checked_request = validate_json_value(request, "LLM request")
        stored_request = (
            validate_json_value(redact(copy.deepcopy(checked_request)),
                                "redacted LLM request")
            if redact is not None
            else checked_request
        )
        request_hash = hash_json(stored_request)
        self._check_identity(step_id, step_name, request_hash)
        records = self._step_records(step_id)
        completed = self._latest(records, (RecordKind.LLM_COMPLETED,))
        if completed is not None:
            self.llm_replay_hits += 1
            return copy.deepcopy((completed.payload or {}).get("response"))
        intent = self._latest(records, (RecordKind.LLM_INTENT,))
        call_id = f"{step_id}/llm/0"
        key = derive_idempotency_key(self.run_id, call_id, step_name, 0)
        if intent is None:
            result = self.journal.append_llm_intent(
                self._header(
                    step_id=step_id,
                    parent_step_id=parent_step_id,
                    attempt=1,
                    name=step_name,
                    input_hash=request_hash,
                ),
                provider=provider,
                model=model,
                request_hash=request_hash,
                idempotency_key=key,
                request=stored_request,
            )
            self._index(result)
        elif intent.idempotency_key != key:
            raise DivergenceError(
                f"step {step_id} LLM intent key does not match the "
                "derived key for this call"
            )
        # An intent with no completion means the crash landed during
        # the call or before the outcome commit. Re-send under the
        # same key; a provider that dedupes will not charge twice.
        call = client if callable(client) else getattr(client, "complete")
        started = time.monotonic()
        self._frames.append(_Frame(path))
        try:
            response = _call_with_key(call, (checked_request,), {}, key)
        except BaseException as exc:
            self._frames.pop()
            if not isinstance(exc, Exception):
                raise
            raise LLMCallError(
                f"LLM call {step_name!r} failed after its intent was "
                f"journaled: {type(exc).__name__}: {exc}; resume the "
                "same run to re-send under the same idempotency key"
            ) from exc
        self._frames.pop()
        latency_ms = int((time.monotonic() - started) * 1000)
        try:
            checked_response = validate_json_value(response, "LLM response")
        except SerializationError as exc:
            raise LLMCallError(
                f"LLM response for {step_name!r} is not journalable: "
                f"{exc}; the intent stays pending for resume"
            ) from exc
        prompt_tokens, completion_tokens, provider_request_id = (
            _response_metadata(checked_response)
        )
        result = self.journal.append_llm_completed(
            self._header(
                step_id=step_id,
                parent_step_id=parent_step_id,
                attempt=1,
                name=step_name,
                input_hash=request_hash,
            ),
            idempotency_key=key,
            response=checked_response,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            provider_request_id=provider_request_id,
            latency_ms=latency_ms,
        )
        self._index(result)
        return copy.deepcopy(checked_response)


def _response_metadata(response: JsonValue) -> tuple[int, int, str]:
    if not isinstance(response, dict):
        return 0, 0, ""
    usage = response.get("usage") or {}
    if not isinstance(usage, dict):
        usage = {}
    prompt = usage.get("prompt_tokens", usage.get("input_tokens", 0))
    completion = usage.get(
        "completion_tokens", usage.get("output_tokens", 0)
    )
    request_id = response.get("provider_request_id", response.get("id", ""))
    return (
        prompt if isinstance(prompt, int) and prompt > 0 else 0,
        completion if isinstance(completion, int) and completion > 0 else 0,
        request_id if isinstance(request_id, str) else "",
    )


def _active() -> RunContext:
    run = _active_run.get()
    if run is None:
        raise RelayError(
            "Relay step called outside a run; wrap agent code in "
            "`with relay.run(...) as run:` so every step is journaled"
        )
    return run


def _reject_async(fn: Callable[..., Any], decorator: str) -> None:
    if inspect.iscoroutinefunction(fn):
        raise TypeError(
            f"@{decorator} does not support async functions in v1; "
            "Relay execution is sequential"
        )


def step(
    _fn: F | None = None,
    *,
    name: str | None = None,
    max_attempts: int = 1,
    retry_backoff_seconds: float = 0.0,
    retry_on: tuple[type[BaseException], ...] = (Exception,),
) -> F | Callable[[F], F]:
    """Mark a pure function as a journaled step.

    Pure means no side effects: if the process dies before
    ``STEP_COMPLETED`` commits, resume re-executes the function.
    Anything with a side effect must be ``@tool(side_effect=True)``.
    """

    def decorate(fn: F) -> F:
        _reject_async(fn, "step")
        step_name = name or fn.__name__

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> JsonValue:
            return _active()._run_pure_step(
                fn,
                args,
                kwargs,
                name=step_name,
                max_attempts=max_attempts,
                retry_backoff_seconds=retry_backoff_seconds,
                retry_on=retry_on,
            )

        wrapper.__relay_step__ = {"kind": "step", "name": step_name}  # type: ignore[attr-defined]
        return wrapper  # type: ignore[return-value]

    return decorate(_fn) if _fn is not None else decorate


def tool(
    _fn: F | None = None,
    *,
    side_effect: bool = False,
    name: str | None = None,
    idempotency: str | ToolIdempotencyMode = "lookup",
    lookup: Callable[..., Any] | None = None,
    max_attempts: int = 1,
) -> F | Callable[[F], F]:
    """Mark a function as a tool call.

    With ``side_effect=True`` the call follows journal-before-
    execute: ``TOOL_INTENT`` commits before the function runs, the
    function receives the derived ``idempotency_key`` (declare it
    as a parameter), and ``TOOL_OUTCOME`` commits after. Declare
    how the tool reconciles an intent with no outcome:

    - ``idempotency="lookup"`` (default): pass ``lookup=`` a
      callable taking the idempotency key and returning
      ``Lookup.found(result)`` or ``Lookup.not_found()`` with an
      authoritative answer.
    - ``idempotency="idempotent_execute"``: the provider dedupes
      on the key, so resume re-executes with the same key.
    - ``idempotency="transactional"``: like lookup, where the
      lookup reads a dedupe row committed with the effect.
    - ``idempotency="none_halt"``: no idempotency support; an
      unreconciled intent halts the run for an operator. Declare
      this explicitly for tools that cannot dedupe; omitting
      ``lookup=`` in lookup mode is an error, not a downgrade.
    - ``idempotency="none_at_least_once"`` / ``"none_at_most_once"``:
      explicit opt-ins that accept a possible duplicate or a
      possible lost effect. Both are excluded from the
      exactly-once claim.

    Raise :class:`DefinitiveToolFailure` from the tool only when
    the provider proves no effect happened; that outcome is
    journaled and the next attempt uses a fresh effect epoch.
    """

    def decorate(fn: F) -> F:
        _reject_async(fn, "tool")
        tool_name = name or fn.__name__
        if not side_effect:
            return step(fn, name=tool_name)  # type: ignore[return-value]
        mode = _normalize_mode(idempotency)
        if mode in (
            ToolIdempotencyMode.LOOKUP_BY_KEY,
            ToolIdempotencyMode.TRANSACTIONAL,
        ) and lookup is None:
            raise ValueError(
                f"tool {tool_name!r} declares idempotency="
                f"{idempotency!r} but no lookup callable; pass lookup= "
                "or choose a mode that matches what the tool supports"
            )
        if mode in (
            ToolIdempotencyMode.LOOKUP_BY_KEY,
            ToolIdempotencyMode.IDEMPOTENT_EXECUTE,
            ToolIdempotencyMode.TRANSACTIONAL,
        ) and not _accepts_idempotency_key(fn):
            raise ValueError(
                f"tool {tool_name!r} must accept an idempotency_key "
                "parameter so the provider can dedupe on it"
            )

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> JsonValue:
            return _active()._run_tool(
                fn,
                args,
                kwargs,
                name=tool_name,
                mode=mode,
                lookup=lookup,
                max_attempts=max_attempts,
            )

        wrapper.__relay_step__ = {  # type: ignore[attr-defined]
            "kind": "tool",
            "name": tool_name,
            "mode": mode,
        }
        return wrapper  # type: ignore[return-value]

    return decorate(_fn) if _fn is not None else decorate
