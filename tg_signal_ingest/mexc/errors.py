"""Typed errors for the MEXC Spot client.

Classification follows the official error-code documentation:
- HTTP 4XX family with documented codes (signature, timestamp, perms, symbol...)
- HTTP 403 -> WAF, HTTP 429/418 -> rate limit (Retry-After honoured)
- HTTP 5XX -> server errors; outcome may still have succeeded (for trades)

RETIRED (Toobit migration): MEXC is no longer a supported live venue.  Every
class here subclasses its exchange-neutral counterpart in
``tg_signal_ingest.exchange.errors`` so strategy code can catch neutral names
while legacy ``MexcX`` raise/catch sites and tests keep working.
"""

from __future__ import annotations

from ..exchange.errors import AccidentalOrderRiskError as _NeutralAccidentalOrderRiskError  # noqa: F401
from ..exchange.errors import (
    ExchangeAuthError,
    ExchangeClockError,
    ExchangeClockUnavailable,
    ExchangeConfigError,
    ExchangeDuplicateOrder,
    ExchangeError,
    ExchangeInsufficientBalance,
    ExchangeNetworkError,
    ExchangeOrderNotFound,
    ExchangeOrderRejected,
    ExchangeOrderStateUncertain,
    ExchangePermissionError,
    ExchangePrecisionError,
    ExchangeRateLimitError,
    ExchangeServerError,
    ExchangeSymbolError,
    ExchangeTimestampError,
    ExchangeUnexpectedResponse,
    ExchangeWafError,
)


class MexcError(ExchangeError):
    """Base class: message is safe to log (never contains secrets).

    Constructor signature (``message, *, http_status, code``) and the
    ``cooldown_set_s`` attribute are inherited from ``ExchangeError``.
    """


class MexcConfigError(ExchangeConfigError, MexcError):
    """Missing/invalid client configuration or credentials."""


class MexcAuthError(ExchangeAuthError, MexcError):
    """Invalid key/secret or bad signature parameters."""


class MexcPermissionError(ExchangePermissionError, MexcError):
    """Key lacks the required permission (700007, 401 No authority...)."""


class MexcSymbolError(ExchangeSymbolError, MexcError):
    """Symbol invalid / not tradable / suspended (10007, 30014, 30016...)."""


class MexcPrecisionError(ExchangePrecisionError, MexcError):
    """Quantity/price precision or min/max violation (10096, 10097, 30002...)."""


class MexcInsufficientBalance(ExchangeInsufficientBalance, MexcError):
    """Insufficient balance / position (10101, 30004, 30005)."""


class MexcRateLimitError(ExchangeRateLimitError, MexcError):
    """429 (with Retry-After seconds) or repeated 403 escalation."""


class MexcWafError(ExchangeWafError, MexcError):
    """HTTP 403 WAF / 418 auto-ban; stop and back off, never fight it."""


class MexcTimestampError(ExchangeTimestampError, MexcError):
    """Timestamp outside recvWindow (700003/10073); needs clock check."""


class MexcClockError(ExchangeClockError, MexcError):
    """Local exchange-clock synchronization problem.

    Raised *before* a signed write is sent when no trustworthy fresh server
    time sample is available.  No order reached the exchange on this path, so
    callers may treat it as a safe local rejection rather than an uncertain
    submission.
    """


class MexcClockUnavailable(ExchangeClockUnavailable, MexcClockError):
    """No recent, low-RTT server-time sample is available."""


class MexcNetworkError(ExchangeNetworkError, MexcError):
    """Timeout, DNS, connection reset — request MAY have been sent."""


class MexcServerError(ExchangeServerError, MexcError):
    """HTTP 5xx — outcome ambiguous; for orders, reconcile before retrying."""


class MexcUnexpectedResponse(ExchangeUnexpectedResponse, MexcError):
    """Malformed JSON / unexpected response shape."""


class MexcOrderRejected(ExchangeOrderRejected, MexcError):
    """Exchange-level order rejection (terminal, not retryable)."""


class MexcOrderNotFound(ExchangeOrderNotFound, MexcError):
    """-2011/-2013 order query or cancel target is not currently visible."""


class MexcOrderStateUncertain(ExchangeOrderStateUncertain, MexcError):
    """A *create-order* response said the order was not visible.

    ``-2011``/``-2013`` are definitive "not currently visible" answers to a
    query or a cancel, but they are not a safe rejection for a create request:
    the submission may have landed and only the response is ambiguous.  Callers
    must keep the submission ``unknown_requires_reconciliation`` and reconcile
    read-only; they must never treat this as a terminal local rejection or
    resend the order.
    """


# Local engine guard, not an exchange error: the neutral class *is* the class,
# so ``pytest.raises`` / ``except`` with either import path match identically.
AccidentalOrderRiskError = _NeutralAccidentalOrderRiskError


class MexcCliError(MexcConfigError):
    """Local MEXC CLI problem (missing binary, bad profile/version).

    These failures happen before an order can reach the exchange and are
    therefore terminal/safe to report.
    """


class MexcCliUnavailable(MexcCliError):
    """The configured ``mexc`` binary is missing or not executable."""


class MexcCliIncompatible(MexcCliError):
    """The installed CLI version/schema does not expose the required operations."""


class MexcCliConfirmationRequired(MexcOrderRejected):
    """The CLI refused a write because non-interactive confirmation is disabled.

    No request reached the exchange; re-running is safe only after an explicit
    operator decision.
    """


class MexcDuplicateOrder(ExchangeDuplicateOrder, MexcOrderRejected):
    """The CLI reported a duplicate ``clientOrderId``.

    The previous placement reached the exchange, so the outcome is ambiguous
    from the caller's point of view and must be reconciled, never retried under
    a new id.
    """


# convenience classifiers -------------------------------------------------------------
# Codes verified against https://www.mexc.com/api-docs/spot-v3/error-code on
# 2026-10-23. Unlisted HTTP 4xx codes intentionally fall back to a terminal
# MexcOrderRejected (never retried, safe default).

_CRED_CODES = {400, 700001, 10072}
_PERM_CODES = {700007, 700011, 70011, 60005, 730100, 401}
_TIMESTAMP_CODES = {700003, 10073}
_SYMBOL_CODES = {
    10007, 30014, 30016, 30000, 30020, 30021, 730001,
    # 30001 side not allowed, 30018/30019 market orders disabled for symbol
    30001, 30018, 30019,
}
_PRECISION_CODES = {10096, 10097, 10095, 10102, 30002, 30003}
_BALANCE_CODES = {10101, 30004, 30005}


def credentials(msg: str, code: int | None = None) -> MexcAuthError:
    return MexcAuthError(msg, code=code)


def permission(msg: str, code: int | None = None) -> MexcPermissionError:
    return MexcPermissionError(msg, code=code)


def signature(msg: str, code: int | None = None) -> MexcAuthError:
    return MexcAuthError(msg, code=code)


def timestamp(msg: str, code: int | None = None) -> MexcTimestampError:
    return MexcTimestampError(msg, code=code)


def symbol_invalid(msg: str, code: int | None = None) -> MexcSymbolError:
    return MexcSymbolError(msg, code=code)


def precision(msg: str, code: int | None = None) -> MexcPrecisionError:
    return MexcPrecisionError(msg, code=code)


def insufficient_balance(msg: str, code: int | None = None) -> MexcInsufficientBalance:
    return MexcInsufficientBalance(msg, code=code)


def not_found(msg: str, code: int | None = -2011) -> MexcOrderNotFound:
    return MexcOrderNotFound(msg, code=code)


def order_state_uncertain(msg: str, code: int | None = None) -> MexcOrderStateUncertain:
    return MexcOrderStateUncertain(msg, code=code)


def order_rejected(msg: str, code: int | None = None) -> MexcOrderRejected:
    return MexcOrderRejected(msg, code=code)


def unsupported(msg: str) -> MexcOrderRejected:
    return MexcOrderRejected(msg, code=None)
