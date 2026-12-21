"""Relay: durable execution for LLM agents.

The Python SDK journals every agent step so a crashed run resumes
instead of restarting: pure steps replay their recorded output,
tool side effects happen exactly once under a derived idempotency
key, and LLM calls replay their recorded response with no tokens
re-spent. See DESIGN.md for the protocol and README.md for usage.
"""

from .errors import (
    DefinitiveToolFailure,
    DivergenceError,
    IdempotencyConflictError,
    InvalidRecordError,
    JournalError,
    JournalTimeoutError,
    JournalUnavailableError,
    LeaseHeldError,
    LLMCallError,
    NoIntentError,
    OutcomeConflictError,
    PayloadTooLargeError,
    RelayError,
    RunExistsError,
    RunNotFoundError,
    RunTerminalError,
    SerializationError,
    SimulatedCrash,
    StaleFencingTokenError,
    UnknownToolOutcomeError,
    UnreconciledIntentError,
)
from .grpc_client import GrpcJournalClient
from .journal import (
    AppendHeader,
    AppendResult,
    JournalClient,
    JournalPage,
    JournalRecord,
    Lease,
    LocalJournalClient,
    RecordKind,
    RunState,
    StartRunResult,
    ToolIdempotencyMode,
    ToolOutcomeStatus,
    canonical_json,
    derive_idempotency_key,
    hash_json,
)
from .runtime import Lookup, Relay, RunContext, step, tool

__version__ = "0.1.0"

__all__ = [
    "AppendHeader",
    "AppendResult",
    "DefinitiveToolFailure",
    "DivergenceError",
    "GrpcJournalClient",
    "IdempotencyConflictError",
    "InvalidRecordError",
    "JournalClient",
    "JournalError",
    "JournalPage",
    "JournalRecord",
    "JournalTimeoutError",
    "JournalUnavailableError",
    "Lease",
    "LeaseHeldError",
    "LLMCallError",
    "LocalJournalClient",
    "Lookup",
    "NoIntentError",
    "OutcomeConflictError",
    "PayloadTooLargeError",
    "RecordKind",
    "Relay",
    "RelayError",
    "RunContext",
    "RunExistsError",
    "RunNotFoundError",
    "RunState",
    "RunTerminalError",
    "SerializationError",
    "SimulatedCrash",
    "StaleFencingTokenError",
    "StartRunResult",
    "ToolIdempotencyMode",
    "ToolOutcomeStatus",
    "UnknownToolOutcomeError",
    "UnreconciledIntentError",
    "__version__",
    "canonical_json",
    "derive_idempotency_key",
    "hash_json",
    "step",
    "tool",
]
