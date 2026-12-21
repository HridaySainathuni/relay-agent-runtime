"""Exceptions raised by the Relay Python SDK."""

from __future__ import annotations


class RelayError(Exception):
    """Base class for Relay SDK errors."""


class JournalError(RelayError):
    """Base class for journal-client errors."""


class InvalidRecordError(JournalError):
    """A journal record or request is malformed."""


class RunNotFoundError(JournalError):
    """The named run does not exist in the journal."""


class RunExistsError(JournalError):
    """The run ID already exists under a different start key."""


class RunTerminalError(JournalError):
    """The run is already completed, failed, or halted."""


class DivergenceError(JournalError):
    """Code or inputs changed under a live run.

    Divergence is never retried as-is. The SDK halts the run instead
    of reusing a recorded result for a different logical step.
    """


class StaleFencingTokenError(JournalError):
    """The writer no longer owns the run lease."""


class LeaseHeldError(JournalError):
    """Another owner holds an unexpired run lease."""


class PayloadTooLargeError(JournalError):
    """A journal payload exceeds the 256 KiB v1 cap."""


class NoIntentError(JournalError):
    """An outcome was appended without a journaled intent."""


class OutcomeConflictError(JournalError):
    """A second, different outcome was appended for one step."""


class IdempotencyConflictError(JournalError):
    """An idempotency key was reused by a different record."""


class JournalUnavailableError(JournalError):
    """The coordinator is unavailable or is not the leader."""


class JournalTimeoutError(JournalError):
    """A journal RPC timed out; the append may or may not have landed."""


class SerializationError(RelayError, TypeError):
    """A step input, output, tool value, or LLM value is not JSON."""


class UnreconciledIntentError(RelayError):
    """A tool intent has no outcome and cannot be reconciled safely."""


class UnknownToolOutcomeError(RelayError):
    """A tool call failed in a way that may or may not have had an effect."""


class LLMCallError(RelayError):
    """An LLM call failed after its intent was journaled.

    The intent stays pending. Resuming the same run re-sends the call
    under the same idempotency key.
    """


class DefinitiveToolFailure(RelayError):
    """Raise from a tool when the provider proves no effect happened.

    Only this failure is journaled as ``failed_no_effect``. The next
    attempt increments the effect epoch and derives a fresh
    idempotency key. Any other tool exception is treated as an
    unknown outcome, because the effect may already have happened.
    """


class SimulatedCrash(BaseException):
    """Simulate process death in tests and demos.

    This deliberately inherits from :class:`BaseException`, not
    :class:`Exception`: a real crash does not run failure handlers,
    does not journal a terminal record, and does not release the run
    lease. Raising it leaves the journal exactly where a killed
    process would leave it, so a later resume exercises the real
    reconciliation path.
    """
