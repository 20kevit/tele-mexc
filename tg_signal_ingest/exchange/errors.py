"""Exchange-neutral error hierarchy.

Every exchange adapter (MEXC — retired — and Toobit) maps its native failures
onto these classes.  The strategy layer catches *these* names, so it never
imports exchange-specific error types (D8).

The MEXC hierarchy in ``tg_signal_ingest.mexc.errors`` subclasses the classes
defined here, so legacy ``except MexcX`` sites and legacy tests that raise
``MexcX`` keep working unchanged while the strategy migrates to neutral names.

Classification contract (mirrors the old MEXC docs-derived taxonomy):
- ``ExchangeRateLimitError`` / ``ExchangeWafError`` carry ``retry_after_s``;
- ``ExchangeOrderStateUncertain`` means "create-order outcome unknown —
  reconcile read-only, never resend";
- ``ExchangeDuplicateOrder`` carries ``client_order_id``;
- ``AccidentalOrderRiskError`` is a *local* guard raised by the engine before
  any request leaves the process (never by an exchange client).
"""

from __future__ import annotations


class ExchangeError(Exception):
    """Base class: message is safe to log (never contains secrets)."""

    def __init__(self, message: str, *, http_status: int | None = None, code: int | None = None):
        super().__init__(message)
        self.http_status = http_status
        self.code = code
        self.cooldown_set_s: float | None = None


class ExchangeConfigError(ExchangeError):
    """Missing/invalid client configuration or credentials."""


class ExchangeAuthError(ExchangeError):
    """Invalid key/secret or bad signature parameters."""


class ExchangePermissionError(ExchangeError):
    """Key lacks the required permission for this operation."""


class ExchangeSymbolError(ExchangeError):
    """Symbol invalid / not tradable / suspended."""


class ExchangePrecisionError(ExchangeError):
    """Quantity/price precision or min/max violation."""


class ExchangeInsufficientBalance(ExchangeError):
    """Insufficient balance / position."""


class ExchangeRateLimitError(ExchangeError):
    """HTTP 429 rate limit; honour ``retry_after_s`` when present."""

    def __init__(self, message: str, *, retry_after_s: float | None = None, **kw):
        super().__init__(message, **kw)
        self.retry_after_s = retry_after_s


class ExchangeWafError(ExchangeError):
    """HTTP 403 WAF / 418 auto-ban; stop and back off, never fight it."""

    def __init__(self, message: str, *, retry_after_s: float | None = None, **kw):
        super().__init__(message, **kw)
        self.retry_after_s = retry_after_s


class ExchangeTimestampError(ExchangeError):
    """Timestamp outside the server recvWindow; needs a clock check."""


class ExchangeClockError(ExchangeError):
    """Local exchange-clock synchronization problem.

    Raised *before* a signed write is sent when no trustworthy fresh server
    time sample is available.  No order reached the exchange on this path, so
    callers may treat it as a safe local rejection rather than an uncertain
    submission.
    """


class ExchangeClockUnavailable(ExchangeClockError):
    """No recent, low-RTT server-time sample is available."""


class ExchangeNetworkError(ExchangeError):
    """Timeout, DNS, connection reset — request MAY have been sent."""


class ExchangeServerError(ExchangeError):
    """HTTP 5xx — outcome ambiguous; for orders, reconcile before retrying."""


class ExchangeUnexpectedResponse(ExchangeError):
    """Malformed JSON / unexpected response shape."""


class ExchangeOrderRejected(ExchangeError):
    """Exchange-level order rejection (terminal, not retryable)."""


class ExchangeOrderNotFound(ExchangeError):
    """Order query or cancel target is not currently visible."""


class ExchangeOrderStateUncertain(ExchangeError):
    """A *create-order* response said the order was not visible.

    "Not currently visible" is a definitive answer to a query or a cancel,
    but it is not a safe rejection for a create request: the submission may
    have landed and only the response is ambiguous.  Callers must keep the
    submission ``unknown_requires_reconciliation`` and reconcile read-only;
    they must never treat this as a terminal local rejection or resend the
    order under a new id.
    """


class ExchangeDuplicateOrder(ExchangeOrderRejected):
    """The exchange reported a duplicate ``clientOrderId``.

    The previous placement reached the exchange, so the outcome is ambiguous
    from the caller's point of view and must be reconciled, never retried
    under a new id.
    """

    def __init__(self, message: str, *, client_order_id: str | None = None, **kw):
        super().__init__(message, **kw)
        self.client_order_id = client_order_id


class AccidentalOrderRiskError(ExchangeError):
    """Internal guard: a code path attempted a live order without authorization."""


class SymbolValidationError(ExchangeSymbolError):
    """Symbol metadata rejected an order shape (precision, min qty, notional...).

    Raised by adapter symbol registries during quantization/validation.  The
    legacy MEXC ``SymbolValidationError`` subclasses both this class and
    ``MexcSymbolError`` so old ``pytest.raises`` sites keep passing.
    """
