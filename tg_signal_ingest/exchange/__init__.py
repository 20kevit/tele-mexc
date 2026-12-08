"""Exchange-neutral trading interface (D8).

Strategy modules import from here — never from a venue package.  Concrete
adapters: ``tg_signal_ingest.toobit`` (live venue) and the offline
``FakeExchange`` used by dry-run tests.  ``tg_signal_ingest.mexc`` is retired
and kept only so legacy tests/tools keep importing; its error classes
subclass the neutral ones below.

This package must not import any venue package (it is imported *by* them).
"""

from .base import (
    CANCELED,
    EXPIRED,
    FILLED,
    NEW,
    OPEN_STATUSES,
    PARTIALLY_CANCELED,
    PARTIALLY_FILLED,
    PENDING_CANCEL,
    REJECTED,
    TERMINAL_STATUSES,
    Balance,
    BatchItemResult,
    ExchangeAdapter,
    Fill,
    FillCallback,
    LimitOrderRequest,
    OrderInfo,
    chunk_batch,
    normalize_status,
)
from .errors import (
    AccidentalOrderRiskError,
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
    SymbolValidationError,
)
from .symbols import SymbolFilters, SymbolRules, SymbolRulesRegistry, floor_to_step


def client_supports(client: object, capability: str, *, legacy_default: bool) -> bool:
    """Read a capability flag, defaulting for pre-interface (legacy MEXC) clients.

    ``legacy_default`` exists because the retired MEXC clients predate the
    flags: e.g. ``supports_oco`` must default to ``True`` there (their OCO
    path is what legacy tests exercise) while every neutral adapter declares
    the flag explicitly.
    """

    if isinstance(client, ExchangeAdapter):
        return bool(getattr(client, capability, False))
    return bool(getattr(client, capability, legacy_default))


__all__ = [
    "AccidentalOrderRiskError",
    "Balance",
    "BatchItemResult",
    "CANCELED",
    "EXPIRED",
    "ExchangeAdapter",
    "ExchangeAuthError",
    "ExchangeClockError",
    "ExchangeClockUnavailable",
    "ExchangeConfigError",
    "ExchangeDuplicateOrder",
    "ExchangeError",
    "ExchangeInsufficientBalance",
    "ExchangeNetworkError",
    "ExchangeOrderNotFound",
    "ExchangeOrderRejected",
    "ExchangeOrderStateUncertain",
    "ExchangePermissionError",
    "ExchangePrecisionError",
    "ExchangeRateLimitError",
    "ExchangeServerError",
    "ExchangeSymbolError",
    "ExchangeTimestampError",
    "ExchangeUnexpectedResponse",
    "ExchangeWafError",
    "FILLED",
    "Fill",
    "FillCallback",
    "LimitOrderRequest",
    "NEW",
    "OPEN_STATUSES",
    "OrderInfo",
    "PARTIALLY_CANCELED",
    "PARTIALLY_FILLED",
    "PENDING_CANCEL",
    "REJECTED",
    "SymbolFilters",
    "SymbolRules",
    "SymbolRulesRegistry",
    "SymbolValidationError",
    "TERMINAL_STATUSES",
    "chunk_batch",
    "client_supports",
    "floor_to_step",
    "normalize_status",
]
