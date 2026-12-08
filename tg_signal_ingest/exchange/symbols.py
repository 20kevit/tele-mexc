"""Exchange-neutral symbol filters, quantization and local order validation.

Adapters translate their native ``exchangeInfo`` payloads into
:class:`SymbolFilters`; the strategy only ever talks to the neutral
:class:`SymbolRules` object, which exposes the exact surface the engine and
trade manager use (``quantize_quantity`` / ``quantize_price`` /
``validate_order``) plus ``tradable`` / ``symbol``.

Quantization is *floor to a multiple of the step* (not "round to the step's
exponent"), because some venues publish tick sizes such as ``0.5`` or ``5``.
Floors always round toward zero so a quantized SELL never exceeds the held
quantity and a quantized BUY never exceeds the budget.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import ROUND_DOWN, Decimal
from typing import Any, Protocol

from .errors import SymbolValidationError

#: Order kinds the strategy may ever submit (D2/D7: LIMIT entries and exits,
#: MARKET only for the bot-managed stop-loss SELL).
SUPPORTED_ORDER_TYPES = frozenset({"LIMIT", "MARKET"})


def floor_to_step(value: Decimal, step: Decimal) -> Decimal:
    """Largest multiple of ``step`` that is ``<= value`` (for value >= 0)."""

    if step <= 0:
        return value
    units = (value / step).to_integral_value(rounding=ROUND_DOWN)
    result = units * step
    # Pin the exponent to the step's (never positive) so the value always
    # renders in plain notation ("10", "0.120") — never "1E+1".
    exponent = min(int(step.as_tuple().exponent), 0)
    return result.quantize(Decimal(1).scaleb(exponent))


@dataclass(frozen=True)
class SymbolFilters:
    """Normalised exchange constraints for one spot symbol.

    ``None`` means "the venue does not publish this constraint".
    """

    symbol: str
    base_asset: str
    quote_asset: str
    tradable: bool
    tick_size: Decimal
    step_size: Decimal
    min_qty: Decimal = Decimal("0")
    max_qty: Decimal | None = None
    min_notional: Decimal | None = None
    #: Quote-amount bounds for MARKET BUY by amount (Toobit TRADE_AMOUNT).
    min_amount: Decimal | None = None
    max_amount: Decimal | None = None
    order_types: frozenset[str] = field(default_factory=lambda: SUPPORTED_ORDER_TYPES)
    raw: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)

    def __post_init__(self) -> None:
        if self.tick_size <= 0 or self.step_size <= 0:
            raise SymbolValidationError(f"{self.symbol}: tick/step size must be positive")


class SymbolRules:
    """Strategy-facing view over :class:`SymbolFilters` (duck-types MEXC ``SymbolMeta``)."""

    def __init__(self, filters: SymbolFilters):
        self.filters = filters

    # attribute aliases the strategy/readiness code may read
    @property
    def symbol(self) -> str:
        return self.filters.symbol

    @property
    def tradable(self) -> bool:
        return self.filters.tradable

    @property
    def base_asset(self) -> str:
        return self.filters.base_asset

    @property
    def quote_asset(self) -> str:
        return self.filters.quote_asset

    @property
    def min_qty(self) -> Decimal:
        return self.filters.min_qty

    @property
    def price_step(self) -> Decimal:
        return self.filters.tick_size

    @property
    def qty_step(self) -> Decimal:
        return self.filters.step_size

    def quantize_quantity(self, quantity: Decimal) -> Decimal:
        return floor_to_step(Decimal(quantity), self.filters.step_size)

    def quantize_price(self, price: Decimal) -> Decimal:
        return floor_to_step(Decimal(price), self.filters.tick_size)

    def supports(self, order_type: str, side: str | None = None) -> bool:  # noqa: ARG002 - parity
        return order_type.upper() in self.filters.order_types

    def validate_order(
        self,
        *,
        side: str,
        order_type: str,
        quantity: Decimal | None,
        quote_amount: Decimal | None,
        price: Decimal | None,
    ) -> None:
        f = self.filters
        kind = order_type.upper()
        side_u = side.upper()
        if not f.tradable:
            raise SymbolValidationError(f"{f.symbol} is not enabled for spot API trading")
        if side_u not in ("BUY", "SELL"):
            raise SymbolValidationError(f"unsupported side {side!r}")
        if kind not in SUPPORTED_ORDER_TYPES or not self.supports(kind, side_u):
            raise SymbolValidationError(f"{f.symbol} does not support {kind} {side_u}")
        if kind == "LIMIT":
            if quantity is None or price is None:
                raise SymbolValidationError("LIMIT orders require quantity and price")
            self._check_qty(quantity)
            if price <= 0:
                raise SymbolValidationError(f"price {price} must be positive")
            if floor_to_step(price, f.tick_size) != price:
                raise SymbolValidationError(f"price {price} is not a multiple of tick size {f.tick_size}")
            notional = quote_amount if quote_amount is not None else quantity * price
            self._check_notional(notional)
            return
        # MARKET
        if side_u == "BUY":
            # Toobit MARKET BUY is sized by quote amount.
            if quote_amount is None:
                raise SymbolValidationError("MARKET BUY requires a quote amount")
            if quote_amount <= 0:
                raise SymbolValidationError(f"quote amount {quote_amount} must be positive")
            if f.min_amount is not None and quote_amount < f.min_amount:
                raise SymbolValidationError(
                    f"quote amount {quote_amount} is below minimum {f.min_amount} for {f.symbol}"
                )
            if f.max_amount is not None and f.max_amount > 0 and quote_amount > f.max_amount:
                raise SymbolValidationError(
                    f"quote amount {quote_amount} exceeds maximum {f.max_amount} for {f.symbol}"
                )
            self._check_notional(quote_amount)
            return
        if quantity is None:
            raise SymbolValidationError("MARKET SELL requires a base quantity")
        self._check_qty(quantity)
        if quote_amount is not None:
            self._check_notional(quote_amount)

    def _check_qty(self, quantity: Decimal) -> None:
        f = self.filters
        if quantity <= 0:
            raise SymbolValidationError(f"quantity {quantity} must be positive")
        if quantity < f.min_qty:
            raise SymbolValidationError(f"quantity {quantity} is below minimum {f.min_qty} for {f.symbol}")
        if f.max_qty is not None and f.max_qty > 0 and quantity > f.max_qty:
            raise SymbolValidationError(f"quantity {quantity} exceeds maximum {f.max_qty} for {f.symbol}")
        if floor_to_step(quantity, f.step_size) != quantity:
            raise SymbolValidationError(f"quantity {quantity} is not a multiple of step size {f.step_size}")

    def _check_notional(self, notional: Decimal) -> None:
        f = self.filters
        if f.min_notional is not None and notional < f.min_notional:
            raise SymbolValidationError(
                f"quote amount {notional} is below minimum {f.min_notional} for {f.symbol}"
            )


class _FiltersSource(Protocol):
    def get_symbol_filters(self, symbol: str) -> SymbolFilters: ...


class SymbolRulesRegistry:
    """TTL cache of :class:`SymbolRules` backed by ``adapter.get_symbol_filters``.

    Exposes ``get(symbol)`` — the only registry method the strategy calls.
    """

    def __init__(
        self,
        source: _FiltersSource,
        *,
        ttl_s: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.source = source
        self.ttl_s = ttl_s
        self._clock = clock
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[float, SymbolRules]] = {}

    def get(self, symbol: str) -> SymbolRules:
        wanted = symbol.strip().upper()
        if not wanted:
            raise SymbolValidationError("symbol is empty")
        now = self._clock()
        with self._lock:
            hit = self._cache.get(wanted)
            if hit is not None and now - hit[0] <= self.ttl_s:
                return hit[1]
        rules = SymbolRules(self.source.get_symbol_filters(wanted))
        with self._lock:
            self._cache[wanted] = (now, rules)
        return rules

    def invalidate(self, symbol: str | None = None) -> None:
        with self._lock:
            if symbol is None:
                self._cache.clear()
            else:
                self._cache.pop(symbol.strip().upper(), None)
