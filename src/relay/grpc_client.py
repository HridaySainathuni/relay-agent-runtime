"""gRPC journal client for the Go coordinator.

This is the network path from DESIGN.md: the SDK talks to the
``relay.v1.RelayCoordinator`` service (``cmd/relay-coordinator``)
and every append is a real RPC. Append RPCs are safe to retry with
the identical request because the coordinator deduplicates and
returns the stored record, so this client retries transient
failures (``UNAVAILABLE``, ``DEADLINE_EXCEEDED``) with backoff and
never changes a step ID, key, or hash on retry. A divergence or
stale-fencing error is never retried.

Requires the optional ``grpc`` extra::

    pip install "relay-agent-runtime[grpc]"

There is no auth or TLS in v1, matching the coordinator: bind to
localhost or a private network only.
"""

from __future__ import annotations

import json
import time
from typing import Any, Callable

from .errors import (
    DivergenceError,
    IdempotencyConflictError,
    InvalidRecordError,
    JournalError,
    JournalTimeoutError,
    JournalUnavailableError,
    LeaseHeldError,
    NoIntentError,
    OutcomeConflictError,
    PayloadTooLargeError,
    RunExistsError,
    RunNotFoundError,
    RunTerminalError,
    StaleFencingTokenError,
)
from .journal import (
    AppendHeader,
    AppendResult,
    JournalPage,
    JournalRecord,
    JsonValue,
    Lease,
    RecordKind,
    RunState,
    StartRunResult,
    ToolIdempotencyMode,
    ToolOutcomeStatus,
    canonical_json,
)


class GrpcJournalClient:
    """JournalClient over a gRPC channel to the coordinator."""

    def __init__(
        self,
        target: str = "127.0.0.1:50051",
        *,
        channel: Any | None = None,
        timeout_seconds: float = 10.0,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.05,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        try:
            import grpc
            from relay.v1 import coordinator_pb2, coordinator_pb2_grpc
        except ImportError as exc:
            raise ImportError(
                "GrpcJournalClient requires the grpc extra: "
                'pip install "relay-agent-runtime[grpc]"'
            ) from exc
        self._grpc = grpc
        self._pb2 = coordinator_pb2
        self._owns_channel = channel is None
        self._channel = channel or grpc.insecure_channel(target)
        self._stub = coordinator_pb2_grpc.RelayCoordinatorStub(self._channel)
        self._timeout = timeout_seconds
        self._max_retries = max(0, max_retries)
        self._backoff = retry_backoff_seconds
        self._sleep = sleep

    def close(self) -> None:
        if self._owns_channel:
            self._channel.close()

    def __enter__(self) -> "GrpcJournalClient":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # -- transport ---------------------------------------------------------

    def _call(self, method: str, request: Any, *, retry: bool = True) -> Any:
        rpc = getattr(self._stub, method)
        attempts = self._max_retries + 1 if retry else 1
        for attempt in range(attempts):
            try:
                return rpc(request, timeout=self._timeout)
            except self._grpc.RpcError as exc:
                error = self._map_error(exc)
                transient = isinstance(
                    error, (JournalUnavailableError, JournalTimeoutError)
                )
                if not transient or attempt == attempts - 1:
                    raise error from exc
                self._sleep(self._backoff * (2**attempt))
        raise AssertionError("unreachable")

    def _map_error(self, exc: Any) -> JournalError:
        code = exc.code()
        detail = exc.details() or str(exc)
        codes = self._grpc.StatusCode
        if code is codes.NOT_FOUND:
            return RunNotFoundError(detail)
        if code is codes.RESOURCE_EXHAUSTED:
            return PayloadTooLargeError(detail)
        if code is codes.INVALID_ARGUMENT:
            return InvalidRecordError(detail)
        if code is codes.UNAVAILABLE:
            return JournalUnavailableError(detail)
        if code is codes.DEADLINE_EXCEEDED:
            return JournalTimeoutError(detail)
        if code is codes.FAILED_PRECONDITION:
            # The coordinator maps several journal errors to
            # FAILED_PRECONDITION; the detail carries the journal
            # error text, which distinguishes them.
            if any(
                phrase in detail
                for phrase in (
                    "diverges",
                    "input hash changed",
                    "journaled as",
                    "already has an intent",
                    "outcome key does not match",
                    "already completed with a different output",
                    "already failed with a different error",
                )
            ):
                return DivergenceError(detail)
            if "stale fencing token" in detail:
                return StaleFencingTokenError(detail)
            if "lease held" in detail:
                return LeaseHeldError(detail)
            if "terminal state" in detail:
                return RunTerminalError(detail)
            if "already exists" in detail:
                return RunExistsError(detail)
            if "no journaled intent" in detail:
                return NoIntentError(detail)
            if "conflicting outcome" in detail:
                return OutcomeConflictError(detail)
            if "idempotency key" in detail:
                return IdempotencyConflictError(detail)
            return DivergenceError(detail)
        return JournalError(f"{code.name}: {detail}")

    def _header(self, header: AppendHeader) -> Any:
        return self._pb2.AppendHeader(
            run_id=header.run_id,
            step_id=header.step_id,
            parent_step_id=header.parent_step_id,
            attempt=header.attempt,
            name=header.name,
            input_hash=header.input_hash,
            fencing_token=header.fencing_token,
            trace_id=header.trace_id,
            span_id=header.span_id,
        )

    def _record(self, raw: Any) -> JournalRecord:
        payload = (
            json.loads(raw.payload_json.decode("utf-8"))
            if raw.payload_json
            else None
        )
        return JournalRecord(
            schema_version=raw.schema_version,
            run_id=raw.run_id,
            seq=raw.seq,
            step_id=raw.step_id,
            parent_step_id=raw.parent_step_id,
            kind=RecordKind(self._pb2.RecordKind.Name(raw.kind)),
            attempt=raw.attempt,
            name=raw.name,
            input_hash=raw.input_hash,
            idempotency_key=raw.idempotency_key,
            fencing_token=raw.fencing_token,
            trace_id=raw.trace_id,
            span_id=raw.span_id,
            created_at_unix_ms=raw.created_at_unix_ms,
            payload=payload,
        )

    def _append_result(self, response: Any) -> AppendResult:
        return AppendResult(
            record=self._record(response.stored_record),
            deduplicated=response.deduplicated,
        )

    @staticmethod
    def _status_name(value: int, enum: Any) -> str:
        return enum.Name(value).lower()

    # -- RPCs ---------------------------------------------------------------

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
        response = self._call(
            "StartRun",
            self._pb2.StartRunRequest(
                run_id=run_id,
                start_idempotency_key=start_idempotency_key,
                agent_name=agent_name,
                code_version=code_version,
                input_json=canonical_json(input),
                trace_id=trace_id,
            ),
        )
        return StartRunResult(
            run_id=response.run_id,
            deduplicated=response.deduplicated,
            status=self._status_name(response.status, self._pb2.RunStatus),
        )

    def acquire_run_lease(
        self, run_id: str, owner_id: str, lease_duration_ms: int
    ) -> Lease:
        response = self._call(
            "AcquireRunLease",
            self._pb2.AcquireRunLeaseRequest(
                run_id=run_id,
                owner_id=owner_id,
                lease_duration_ms=lease_duration_ms,
            ),
        )
        return Lease(
            fencing_token=response.fencing_token,
            lease_expires_at_unix_ms=response.lease_expires_at_unix_ms,
            journal_length=response.journal_length,
        )

    def renew_run_lease(
        self,
        run_id: str,
        owner_id: str,
        fencing_token: int,
        lease_duration_ms: int,
    ) -> int:
        response = self._call(
            "RenewRunLease",
            self._pb2.RenewRunLeaseRequest(
                run_id=run_id,
                owner_id=owner_id,
                fencing_token=fencing_token,
                lease_duration_ms=lease_duration_ms,
            ),
        )
        return response.lease_expires_at_unix_ms

    def release_run_lease(
        self, run_id: str, owner_id: str, fencing_token: int
    ) -> None:
        # Not retried: if the first release landed and the response
        # was lost, a retry is a stale-token error, not a success.
        self._call(
            "ReleaseRunLease",
            self._pb2.ReleaseRunLeaseRequest(
                run_id=run_id,
                owner_id=owner_id,
                fencing_token=fencing_token,
            ),
            retry=False,
        )

    def get_journal(
        self, run_id: str, after_seq: int = -1, page_size: int = 0
    ) -> JournalPage:
        response = self._call(
            "GetJournal",
            self._pb2.GetJournalRequest(
                run_id=run_id, after_seq=after_seq, page_size=page_size
            ),
        )
        return JournalPage(
            records=[self._record(raw) for raw in response.records],
            next_after_seq=response.next_after_seq,
            has_more=response.has_more,
        )

    def get_run(self, run_id: str) -> RunState:
        response = self._call(
            "GetRun", self._pb2.GetRunRequest(run_id=run_id)
        )
        return RunState(
            run_id=response.run_id,
            status=self._status_name(response.status, self._pb2.RunStatus),
            journal_length=response.journal_length,
            lease_owner_id=response.lease_owner_id,
            fencing_token=response.fencing_token,
        )

    def append_step_completed(
        self, header: AppendHeader, output: JsonValue
    ) -> AppendResult:
        return self._append_result(
            self._call(
                "AppendStepCompleted",
                self._pb2.AppendStepCompletedRequest(
                    header=self._header(header),
                    output_json=canonical_json(output),
                ),
            )
        )

    def append_step_failed(
        self,
        header: AppendHeader,
        *,
        error_type: str,
        error_message: str,
        retryable: bool,
    ) -> AppendResult:
        return self._append_result(
            self._call(
                "AppendStepFailed",
                self._pb2.AppendStepFailedRequest(
                    header=self._header(header),
                    error_type=error_type,
                    error_message=error_message,
                    retryable=retryable,
                ),
            )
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
        return self._append_result(
            self._call(
                "AppendToolIntent",
                self._pb2.AppendToolIntentRequest(
                    header=self._header(header),
                    tool_call_id=tool_call_id,
                    tool_name=tool_name,
                    idempotency_key=idempotency_key,
                    effect_epoch=effect_epoch,
                    arguments_json=canonical_json(arguments),
                    idempotency_mode=self._pb2.ToolIdempotencyMode.Value(
                        ToolIdempotencyMode(idempotency_mode).value
                    ),
                ),
            )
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
        proto_status = (
            self._pb2.ToolOutcomeStatus.SUCCEEDED
            if ToolOutcomeStatus(status) is ToolOutcomeStatus.SUCCEEDED
            else self._pb2.ToolOutcomeStatus.FAILED_NO_EFFECT
        )
        return self._append_result(
            self._call(
                "AppendToolOutcome",
                self._pb2.AppendToolOutcomeRequest(
                    header=self._header(header),
                    tool_call_id=tool_call_id,
                    idempotency_key=idempotency_key,
                    status=proto_status,
                    result_json=canonical_json(result),
                    error_type=error_type,
                    error_message=error_message,
                    reconciled=reconciled,
                ),
            )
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
        return self._append_result(
            self._call(
                "AppendLLMIntent",
                self._pb2.AppendLLMIntentRequest(
                    header=self._header(header),
                    provider=provider,
                    model=model,
                    request_hash=request_hash,
                    idempotency_key=idempotency_key,
                    request_json=canonical_json(request),
                ),
            )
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
        return self._append_result(
            self._call(
                "AppendLLMCompleted",
                self._pb2.AppendLLMCompletedRequest(
                    header=self._header(header),
                    idempotency_key=idempotency_key,
                    response_json=canonical_json(response),
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    provider_request_id=provider_request_id,
                    latency_ms=latency_ms,
                ),
            )
        )

    def complete_run(
        self, header: AppendHeader, output: JsonValue
    ) -> AppendResult:
        return self._append_result(
            self._call(
                "CompleteRun",
                self._pb2.CompleteRunRequest(
                    header=self._header(header),
                    output_json=canonical_json(output),
                ),
            )
        )

    def fail_run(
        self,
        header: AppendHeader,
        *,
        error_type: str,
        error_message: str,
        last_step_id: str = "",
    ) -> AppendResult:
        return self._append_result(
            self._call(
                "FailRun",
                self._pb2.FailRunRequest(
                    header=self._header(header),
                    error_type=error_type,
                    error_message=error_message,
                    last_step_id=last_step_id,
                ),
            )
        )

    def halt_run(
        self, header: AppendHeader, *, reason: str, detail: str = ""
    ) -> AppendResult:
        return self._append_result(
            self._call(
                "HaltRun",
                self._pb2.HaltRunRequest(
                    header=self._header(header), reason=reason, detail=detail
                ),
            )
        )
