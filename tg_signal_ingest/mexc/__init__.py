"""Official MEXC Spot v3 REST client (documented endpoints only) — RETIRED.

RETIRED: the bot now trades on Toobit through the exchange-neutral interface
in ``tg_signal_ingest.exchange``.  This package is kept, unchanged in
behaviour, only so legacy tests and operator tooling keep importing; new code
must not import it.  Its error classes subclass the neutral
``tg_signal_ingest.exchange.errors`` hierarchy.

References (verified against the official docs on 2026-10-19):
- https://www.mexc.com/api-docs/spot-v3/introduction (signing, buckets, limits)
- https://www.mexc.com/api-docs/spot-v3/market-data-endpoints/
- https://www.mexc.com/api-docs/spot-v3/spot-account-trade/new-order
- https://www.mexc.com/api-docs/spot-v3/spot-account-trade/query-order
- https://www.mexc.com/api-docs/spot-v3/error-code

Transport: stdlib urllib over HTTPS with TLS verification ON; injectable for
deterministic tests. No new third-party dependencies.
"""

from .cli import (
    DEFAULT_MIN_VERSION,
    KNOWN_LINUX_BINARY,
    CliHealth,
    MexcCliAdapter,
    discover_binary,
    parse_version,
)
from .client import MexcSpotClient, SharedWeightedRateGate, WeightedRateGate
from .clock import ClockSample, ServerClock
from .credentials import (
    REQUIRED_SPOT_PERMISSIONS,
    WRITE_PERMISSION,
    ApiKeyStatus,
    parse_api_key_info,
    validate_credentials,
)
from .errors import (
    AccidentalOrderRiskError,
    MexcAuthError,
    MexcCliConfirmationRequired,
    MexcCliError,
    MexcCliIncompatible,
    MexcCliUnavailable,
    MexcClockError,
    MexcClockUnavailable,
    MexcConfigError,
    MexcDuplicateOrder,
    MexcError,
    MexcInsufficientBalance,
    MexcNetworkError,
    MexcOrderNotFound,
    MexcOrderRejected,
    MexcOrderStateUncertain,
    MexcPermissionError,
    MexcPrecisionError,
    MexcRateLimitError,
    MexcServerError,
    MexcSymbolError,
    MexcTimestampError,
    MexcUnexpectedResponse,
    MexcWafError,
    credentials,
    not_found,
    order_rejected,
    order_state_uncertain,
    permission,
    signature,
    symbol_invalid,
    timestamp,
    unsupported,
)
from .hybrid import HybridMexcClient
from .markets import (
    DepthValidationError,
    OrderBookSnapshot,
    parse_depth,
)
from .symbols import SymbolMeta, SymbolRegistry, SymbolValidationError

__all__ = [
    "MexcSpotClient",
    "SharedWeightedRateGate",
    "WeightedRateGate",
    "ServerClock",
    "ClockSample",
    "MexcError",
    "MexcConfigError",
    "MexcAuthError",
    "MexcPermissionError",
    "MexcSymbolError",
    "MexcPrecisionError",
    "MexcInsufficientBalance",
    "MexcTimestampError",
    "MexcClockError",
    "MexcClockUnavailable",
    "MexcNetworkError",
    "MexcRateLimitError",
    "MexcServerError",
    "MexcWafError",
    "MexcUnexpectedResponse",
    "MexcOrderRejected",
    "MexcOrderNotFound",
    "MexcOrderStateUncertain",
    "AccidentalOrderRiskError",
    "MexcCliError",
    "MexcCliUnavailable",
    "MexcCliIncompatible",
    "MexcCliConfirmationRequired",
    "MexcDuplicateOrder",
    "MexcCliAdapter",
    "HybridMexcClient",
    "CliHealth",
    "DEFAULT_MIN_VERSION",
    "KNOWN_LINUX_BINARY",
    "discover_binary",
    "parse_version",
    "SymbolValidationError",
    "credentials",
    "permission",
    "signature",
    "symbol_invalid",
    "timestamp",
    "unsupported",
    "not_found",
    "order_state_uncertain",
    "order_rejected",
    "SymbolMeta",
    "SymbolRegistry",
    "ApiKeyStatus",
    "parse_api_key_info",
    "validate_credentials",
    "REQUIRED_SPOT_PERMISSIONS",
    "WRITE_PERMISSION",
    "DepthValidationError",
    "OrderBookSnapshot",
    "parse_depth",
]
