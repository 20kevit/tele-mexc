"""Exchange-neutral adapter interface (D8).

Strategy code (signal → order → protection → reconcile) must depend only on
:class:`ExchangeAdapter` and the neutral errors in
:mod:`tg_signal_ingest.exchange.errors`; it must never import a venue package.

Two layers live on every adapter:

1. **Neutral primitives** (abstract): typed, Decimal-based, venue-agnostic —
   ``get_price``, ``get_prices``, ``get_symbol_filters``, ``place_limit``,
   ``place_market``, ``place_batch_limits``, ``cancel``, ``get_order``,
   ``get_open_orders``, ``get_balances``, ``get_trades``, ``subscribe_fills``.
2. **Legacy compatibility layer** (concrete): the dict-shaped call surface the
   current engine/trade manager already use (``ticker_price``, ``account``,
   ``open_orders``, ``place_order``, ``cancel_order``, ``query_order``,
   ``my_trades``, ``all_orders``, ``symbols``).  It is implemented *once*, here,
   on top of the primitives, so a new venue only implements layer 1 and the
   existing strategy keeps working byte-for-byte while it is migrated.

Capabilities are explicit class flags, never inferred from ``hasattr``:
``supports_oco`` (no spot OCO on Toobit), ``supports_attached_protection``,
``supports_fill_stream``, ``supports_order_test``.  Legacy clients that predate
the flags are read with ``getattr(client, "supports_oco", True)`` by callers.

Safety contracts every implementation must honour:
- a create-order call whose outcome is unknown (timeout, 5xx, ambiguous
  "not found") raises :class:`ExchangeOrderStateUncertain` / network / server
  errors — callers reconcile read-only by ``client_order_id``, never resend;
- clock problems detected *before* a signed write raise ``ExchangeClockError``
  (no request left the process);
- error messages never contain API keys, secrets or signatures.
"""

from __future__ import annotations

import abc
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from .errors import ExchangeError, ExchangeOrderNotFound, ExchangeUnexpectedResponse
from .symbols import SymbolFilters, SymbolRulesRegistry

# ------------------------------------------------------------------ statuses

NEW = "NEW"
PARTIALLY_FILLED = "PARTIALLY_FILLED"
FILLED = "FILLED"
CANCELED = "CANCELED"
PARTIALLY_CANCELED = "PARTIALLY_CANCELED"
REJECTED = "REJECTED"
EXPIRED = "EXPIRED"
PENDING_CANCEL = "PENDING_CANCEL"

TERMINAL_STATUSES = frozenset({FILLED, CANCELED, PARTIALLY_CANCELED, REJECTED, EXPIRED})
OPEN_STATUSES = frozenset({NEW, PARTIALLY_FILLED, PENDING_CANCEL})

_STATUS_ALIASES = {
    "CANCELLED": CANCELED,
    "PARTIALLY_CANCELLED": PARTIALLY_CANCELED,
    "PENDING_CANCELED": PENDING_CANCEL,
    "PARTIAL_FILLED": PARTIALLY_FILLED,
}


def normalize_status(raw: Any) -> str:
    """Map a venue status string onto the neutral vocabulary (unknown → as-is, upper)."""

    text = str(raw or "").strip().upper()
    if not text:
        return NEW
    return _STATUS_ALIASES.get(text, text)


# ------------------------------------------------------------------ records


def _s(value: Decimal | None) -> str | None:
    """Decimal → plain-notation string for legacy dicts (``None`` passes through)."""

    if value is None:
        return None
    return format(value, "f")


@dataclass(frozen=True)
class OrderInfo:
    """Neutral order snapshot (create/cancel/query/open-orders responses)."""

    symbol: str
    order_id: str | None
    client_order_id: str | None
    side: str
    order_type: str
    status: str
    price: Decimal | None = None
    orig_qty: Decimal | None = None
    executed_qty: Decimal = Decimal("0")
    cumulative_quote_qty: Decimal = Decimal("0")
    time_in_force: str | None = None
    stop_price: Decimal | None = None
    time_ms: int | None = None
    update_time_ms: int | None = None
    raw: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_STATUSES

    @property
    def average_price(self) -> Decimal | None:
        if self.executed_qty > 0 and self.cumulative_quote_qty > 0:
            return self.cumulative_quote_qty / self.executed_qty
        return None

    def to_legacy(self) -> dict[str, Any]:
        """MEXC/Binance-shaped dict consumed by the current engine."""

        out: dict[str, Any] = {
            "symbol": self.symbol,
            "orderId": self.order_id,
            "clientOrderId": self.client_order_id,
            "side": self.side,
            "type": self.order_type,
            "status": self.status,
            "price": _s(self.price),
            "origQty": _s(self.orig_qty),
            "executedQty": _s(self.executed_qty),
            "cumulativeQuoteQty": _s(self.cumulative_quote_qty),
        }
        if self.time_in_force is not None:
            out["timeInForce"] = self.time_in_force
        if self.stop_price is not None:
            out["stopPrice"] = _s(self.stop_price)
        if self.time_ms is not None:
            out["time"] = self.time_ms
        if self.update_time_ms is not None:
            out["updateTime"] = self.update_time_ms
        return out


@dataclass(frozen=True)
class Balance:
    asset: str
    free: Decimal
    locked: Decimal = Decimal("0")

    @property
    def total(self) -> Decimal:
        return self.free + self.locked


@dataclass(frozen=True)
class Fill:
    """One execution (trade) of one order."""

    symbol: str
    order_id: str
    trade_id: str | None
    side: str
    price: Decimal
    qty: Decimal
    quote_qty: Decimal | None = None
    commission: Decimal = Decimal("0")
    commission_asset: str | None = None
    is_maker: bool | None = None
    time_ms: int | None = None
    client_order_id: str | None = None
    raw: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)

    def to_legacy(self) -> dict[str, Any]:
        """Shape expected by ``TradeStore.add_fill`` (``isBuyer``/``isMaker`` synthesized)."""

        quote = self.quote_qty if self.quote_qty is not None else self.price * self.qty
        out: dict[str, Any] = {
            "symbol": self.symbol,
            "orderId": self.order_id,
            "price": _s(self.price),
            "qty": _s(self.qty),
            "quoteQty": _s(quote),
            "commission": _s(self.commission),
            "commissionAsset": self.commission_asset,
            "isBuyer": self.side.upper() == "BUY",
            "isMaker": bool(self.is_maker),
            "time": self.time_ms,
        }
        if self.trade_id is not None:
            out["id"] = self.trade_id
        if self.client_order_id is not None:
            out["clientOrderId"] = self.client_order_id
        return out


@dataclass(frozen=True)
class LimitOrderRequest:
    symbol: str
    side: str
    quantity: Decimal
    price: Decimal
    client_order_id: str
    time_in_force: str = "GTC"


@dataclass(frozen=True)
class BatchItemResult:
    """Per-item batch outcome.  Exactly one of ``order`` / ``error`` is set."""

    request: LimitOrderRequest
    order: OrderInfo | None = None
    error: Exception | None = None

    @property
    def ok(self) -> bool:
        return self.order is not None and self.error is None


FillCallback = Callable[[Fill], None]


# ------------------------------------------------------------------ adapter


class ExchangeAdapter(abc.ABC):
    """Base class for every venue adapter (and the offline ``FakeExchange``)."""

    #: Short venue identifier used in logs/evidence ("toobit", "fake", ...).
    name: str = "exchange"
    #: Native exchange-side OCO (Toobit spot: none — D2).
    supports_oco: bool = False
    #: Protection attached to the entry order itself (none on Toobit spot).
    supports_attached_protection: bool = False
    #: A push fill stream exists; polling reconcile remains the safety net.
    supports_fill_stream: bool = False
    #: A validate-only order endpoint exists (Toobit ``orderTest``).
    supports_order_test: bool = False
    #: Max orders per batch call (Toobit ``batchOrders``: 20, same symbol).
    max_batch_orders: int = 20
    #: Legacy hint read by the engine; neutral adapters own their retries.
    retries_timestamp_reads: bool = False
    #: Engine evidence ``operation_type`` → venue endpoint label for logs/evidence.
    ENDPOINT_LABELS: dict[str, str] = {}

    def endpoint_label(self, operation: str) -> str:
        """Exchange-specific endpoint label for an engine operation (never a MEXC path)."""

        return self.ENDPOINT_LABELS.get(operation, f"{self.name}:{operation}")

    def __init__(self) -> None:
        self._symbols: Any = None
        self._trade_permission_verified = False

    # ---------------------------------------------------- neutral primitives

    @abc.abstractmethod
    def get_price(self, symbol: str) -> Decimal:
        """Last traded price; raises on failure (never returns a non-positive)."""

    @abc.abstractmethod
    def get_prices(self) -> dict[str, Decimal]:
        """All last prices in one request (weight-friendly batch)."""

    @abc.abstractmethod
    def get_symbol_filters(self, symbol: str) -> SymbolFilters:
        """Normalised constraints; raises ``ExchangeSymbolError`` if unlisted."""

    @abc.abstractmethod
    def place_limit(
        self,
        *,
        symbol: str,
        side: str,
        quantity: Decimal,
        price: Decimal,
        client_order_id: str,
        time_in_force: str = "GTC",
    ) -> OrderInfo:
        """Submit one LIMIT order (live write)."""

    @abc.abstractmethod
    def place_market(
        self,
        *,
        symbol: str,
        side: str,
        client_order_id: str,
        quantity: Decimal | None = None,
        quote_amount: Decimal | None = None,
    ) -> OrderInfo:
        """Submit one MARKET order.  BUY is sized by ``quote_amount``, SELL by ``quantity``."""

    @abc.abstractmethod
    def place_batch_limits(self, orders: Sequence[LimitOrderRequest]) -> list[BatchItemResult]:
        """Submit up to ``max_batch_orders`` same-symbol LIMIT orders; per-item results."""

    @abc.abstractmethod
    def cancel(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderInfo:
        """Cancel by exchange id or client id; ``ExchangeOrderNotFound`` if not visible."""

    @abc.abstractmethod
    def get_order(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderInfo:
        """Query one order; ``ExchangeOrderNotFound`` if not visible."""

    @abc.abstractmethod
    def get_open_orders(self, symbol: str | None = None) -> list[OrderInfo]:
        """Currently open orders (all symbols when ``symbol`` is None)."""

    @abc.abstractmethod
    def get_balances(self) -> list[Balance]:
        """Spot balances."""

    @abc.abstractmethod
    def get_trades(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        limit: int = 1000,
    ) -> list[Fill]:
        """Account fills for ``symbol`` (optionally one order)."""

    @abc.abstractmethod
    def subscribe_fills(self, callback: FillCallback) -> Callable[[], None]:
        """Register a push fill callback; returns an unsubscribe function.

        Adapters with ``supports_fill_stream = False`` must raise
        ``ExchangeConfigError``.  Even when supported, the stream is an
        accelerator only: polling reconcile stays authoritative.
        """

    # ----------------------------------------------- optional primitives

    def get_order_history(
        self,
        *,
        symbol: str,
        limit: int = 500,
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
    ) -> list[OrderInfo]:
        """Recent orders incl. terminal ones (used by read-only reconcile)."""

        raise ExchangeUnexpectedResponse(f"{self.name} adapter does not expose order history")

    def test_order(
        self,
        *,
        symbol: str,
        side: str,
        order_type: str,
        quantity: Decimal | None = None,
        price: Decimal | None = None,
        quote_amount: Decimal | None = None,
    ) -> None:
        """Validate an order without sending it (raises on rejection)."""

        raise ExchangeUnexpectedResponse(f"{self.name} adapter has no validate-only order endpoint")

    def cancel_many(self, *, symbol: str, order_ids: Sequence[str]) -> dict[str, ExchangeError]:
        """Cancel several orders by exchange id; returns ``{order_id: error}`` for failures only."""

        failures: dict[str, ExchangeError] = {}
        for order_id in order_ids:
            if not order_id:
                continue
            try:
                self.cancel(symbol=symbol, order_id=str(order_id))
            except ExchangeError as exc:
                failures[str(order_id)] = exc
        return failures

    def cancel_all_open(self, symbol: str) -> None:
        """Cancel every open order for exactly one symbol (account-wide is refused)."""

        wanted = symbol.strip().upper()
        if not wanted:
            raise ValueError("cancel_all_open requires a symbol (account-wide cancel is refused)")
        for order in self.get_open_orders(wanted):
            try:
                self.cancel(symbol=wanted, order_id=order.order_id, client_order_id=order.client_order_id)
            except ExchangeOrderNotFound:
                continue

    # ----------------------------------------------- trade permission gate

    @property
    def trade_permission_verified(self) -> bool:
        return self._trade_permission_verified

    def mark_trade_permission(self, verified: bool) -> None:
        """Record the outcome of a write-permission preflight (e.g. ``orderTest``).

        Toobit exposes no "canTrade" flag, so the legacy ``account()`` view
        reports ``canTrade`` = this value: fail-closed until proven.
        """

        self._trade_permission_verified = bool(verified)

    # ----------------------------------------------- legacy compat layer

    @property
    def symbols(self) -> Any:
        """Registry whose ``get(symbol)`` returns strategy-facing symbol rules."""

        if self._symbols is None:
            self._symbols = SymbolRulesRegistry(self)
        return self._symbols

    @symbols.setter
    def symbols(self, registry: Any) -> None:
        self._symbols = registry

    def ticker_price(self, symbol: str | None = None) -> dict[str, str] | list[dict[str, str]]:
        if symbol is not None:
            wanted = symbol.strip().upper()
            return {"symbol": wanted, "price": _s(self.get_price(wanted)) or ""}
        return [{"symbol": sym, "price": _s(px) or ""} for sym, px in self.get_prices().items()]

    def account(self) -> dict[str, Any]:
        return {
            "canTrade": self.trade_permission_verified,
            "permissions": ["SPOT"],
            "balances": [
                {"asset": b.asset, "free": _s(b.free), "locked": _s(b.locked)}
                for b in self.get_balances()
            ],
        }

    def open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return [order.to_legacy() for order in self.get_open_orders(symbol)]

    def place_order(
        self,
        *,
        symbol: str,
        side: str,
        order_type: str,
        client_order_id: str | None = None,
        quantity: Decimal | None = None,
        price: Decimal | None = None,
        quote_amount: Decimal | None = None,
        time_in_force: str | None = None,
        **_ignored: Any,
    ) -> dict[str, Any]:
        if not client_order_id:
            # Without a client id an ambiguous outcome cannot be reconciled.
            raise ValueError("client_order_id is mandatory for every order")
        kind = order_type.upper()
        if kind == "LIMIT":
            if quantity is None or price is None:
                raise ValueError("LIMIT orders require quantity and price")
            info = self.place_limit(
                symbol=symbol,
                side=side.upper(),
                quantity=Decimal(quantity),
                price=Decimal(price),
                client_order_id=client_order_id,
                time_in_force=time_in_force or "GTC",
            )
        elif kind == "MARKET":
            info = self.place_market(
                symbol=symbol,
                side=side.upper(),
                client_order_id=client_order_id,
                quantity=Decimal(quantity) if quantity is not None else None,
                quote_amount=Decimal(quote_amount) if quote_amount is not None else None,
            )
        else:
            raise ValueError(f"unsupported order type {order_type!r}")
        return info.to_legacy()

    def cancel_order(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        orig_client_order_id: str | None = None,
    ) -> dict[str, Any]:
        return self.cancel(
            symbol=symbol,
            order_id=str(order_id) if order_id else None,
            client_order_id=orig_client_order_id or None,
        ).to_legacy()

    def query_order(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        orig_client_order_id: str | None = None,
    ) -> dict[str, Any]:
        return self.get_order(
            symbol=symbol,
            order_id=str(order_id) if order_id else None,
            client_order_id=orig_client_order_id or None,
        ).to_legacy()

    def my_trades(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        limit: int = 1000,
        **_ignored: Any,
    ) -> list[dict[str, Any]]:
        return [
            fill.to_legacy()
            for fill in self.get_trades(
                symbol=symbol, order_id=str(order_id) if order_id else None, limit=limit
            )
        ]

    def all_orders(
        self,
        *,
        symbol: str,
        limit: int = 500,
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
        **_ignored: Any,
    ) -> list[dict[str, Any]]:
        return [
            order.to_legacy()
            for order in self.get_order_history(
                symbol=symbol, limit=limit, start_time_ms=start_time_ms, end_time_ms=end_time_ms
            )
        ]


def chunk_batch(orders: Iterable[LimitOrderRequest], size: int) -> list[list[LimitOrderRequest]]:
    """Split requests into per-symbol chunks of at most ``size`` (batch endpoint limits)."""

    if size < 1:
        raise ValueError("batch size must be >= 1")
    by_symbol: dict[str, list[LimitOrderRequest]] = {}
    for order in orders:
        by_symbol.setdefault(order.symbol.upper(), []).append(order)
    out: list[list[LimitOrderRequest]] = []
    for group in by_symbol.values():
        out.extend(group[i : i + size] for i in range(0, len(group), size))
    return out
