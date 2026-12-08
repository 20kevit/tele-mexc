"""Dry-run venue: real market data and ``orderTest`` validation, simulated fills.

``DryRunExchange`` wraps a real adapter (Toobit with ``live_writes_enabled=False``)
and a local :class:`FakeExchange`:

* reads of public market data (prices, exchangeInfo filters) go to the venue.
  Every price observed is also fed into the simulator, which fills crossed
  resting orders;
* every order is first validated by the venue's ``orderTest`` when API keys
  are configured, so the signature, filters and permissions are exercised.
  Then it is placed on the simulator **only**;
* balances, orders, trades and cancels live in the simulator.  Its state is
  saved to ``state_path`` after each change, so a restarted bot reconciles
  against the same simulated account.

No code path in this class can create a real order: the wrapped venue is
constructed with live writes disabled, and only ``test_order`` / reads are
called on it.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

from .base import Balance, BatchItemResult, ExchangeAdapter, Fill, FillCallback, LimitOrderRequest, OrderInfo
from .errors import ExchangeConfigError, ExchangeNetworkError, ExchangeSymbolError
from .fake import FakeExchange, FakeExchangeState
from .symbols import SymbolFilters

log = logging.getLogger(__name__)


class DryRunExchange(ExchangeAdapter):
    supports_oco = False
    supports_attached_protection = False
    supports_fill_stream = True
    supports_order_test = True

    def __init__(
        self,
        venue: ExchangeAdapter,
        sim: FakeExchange,
        *,
        state_path: Path | None = None,
        validate_orders: bool = True,
    ) -> None:
        super().__init__()
        if bool(getattr(venue, "live_writes_enabled", False)):
            raise ExchangeConfigError("dry-run requires the wrapped venue to have live writes disabled")
        self.venue = venue
        self.sim = sim
        self.state_path = state_path
        self.name = f"dryrun-{venue.name}"
        self.max_batch_orders = venue.max_batch_orders
        self.live_writes_enabled = False
        has_creds = bool(getattr(venue, "has_credentials", False))
        self.validate_orders = bool(validate_orders and has_creds and venue.supports_order_test)
        self.order_tests = 0
        self._lock = threading.RLock()
        self.mark_trade_permission(True)  # simulated account always trades

    @classmethod
    def with_state_file(
        cls,
        venue: ExchangeAdapter,
        state_path: Path,
        *,
        quote_asset: str = "USDT",
        quote_balance: Decimal = Decimal("1000"),
        fee_rate: Decimal = Decimal("0.001"),
        validate_orders: bool = True,
    ) -> DryRunExchange:
        if state_path.is_file():
            state = FakeExchangeState.load(state_path)
        else:
            state = FakeExchangeState()
            state.free[quote_asset.upper()] = Decimal(quote_balance)
        sim = FakeExchange(state, fee_rate=fee_rate)
        return cls(venue, sim, state_path=state_path, validate_orders=validate_orders)

    # ------------------------------------------------------------ helpers

    def endpoint_label(self, operation: str) -> str:
        return f"dry-run {self.venue.endpoint_label(operation)}"

    def _save(self) -> None:
        if self.state_path is None:
            return
        try:
            self.sim.state.save(self.state_path)
        except OSError as exc:  # pragma: no cover - disk issues are reported, not fatal
            log.warning("dry-run state could not be saved (%s)", exc.__class__.__name__)

    def _ensure_symbol(self, symbol: str) -> SymbolFilters:
        sym = symbol.upper()
        with self._lock:
            if sym in self.sim.state.filters:
                return self.sim.state.filters[sym]
        filters = self.venue.get_symbol_filters(sym)
        price = self.venue.get_price(sym)
        with self._lock:
            if sym not in self.sim.state.filters:
                self.sim.add_symbol(filters, price)
                self._save()
        return filters

    def _validate(self, **kw: Any) -> None:
        if not self.validate_orders:
            return
        test = getattr(self.venue, "test_order", None)
        if not callable(test):
            return
        test(**kw)
        self.order_tests += 1

    # ------------------------------------------------------------ market data (venue)

    def get_price(self, symbol: str) -> Decimal:
        self._ensure_symbol(symbol)
        price = self.venue.get_price(symbol)
        with self._lock:
            self.sim.set_price(symbol, price)
            self._save()
        return price

    def get_prices(self) -> dict[str, Decimal]:
        prices = self.venue.get_prices()
        with self._lock:
            for sym in list(self.sim.state.filters):
                if sym in prices:
                    self.sim.set_price(sym, prices[sym])
            self._save()
        return prices

    def get_symbol_filters(self, symbol: str) -> SymbolFilters:
        try:
            return self._ensure_symbol(symbol)
        except ExchangeNetworkError:
            raise
        except ExchangeSymbolError:
            raise

    # ------------------------------------------------------------ writes (orderTest, then simulator)

    def place_limit(self, *, symbol: str, side: str, quantity: Decimal, price: Decimal, client_order_id: str,
                    time_in_force: str = "GTC") -> OrderInfo:
        self._ensure_symbol(symbol)
        self._validate(symbol=symbol, side=side, order_type="LIMIT", quantity=quantity, price=price)
        with self._lock:
            info = self.sim.place_limit(symbol=symbol, side=side, quantity=quantity, price=price,
                                        client_order_id=client_order_id, time_in_force=time_in_force)
            self._save()
        return info

    def place_market(self, *, symbol: str, side: str, client_order_id: str, quantity: Decimal | None = None,
                     quote_amount: Decimal | None = None) -> OrderInfo:
        self._ensure_symbol(symbol)
        self._validate(symbol=symbol, side=side, order_type="MARKET", quantity=quantity, quote_amount=quote_amount)
        with self._lock:
            info = self.sim.place_market(symbol=symbol, side=side, client_order_id=client_order_id,
                                         quantity=quantity, quote_amount=quote_amount)
            self._save()
        return info

    def place_batch_limits(self, orders: Sequence[LimitOrderRequest]) -> list[BatchItemResult]:
        if not orders:
            return []
        self._ensure_symbol(orders[0].symbol)
        results: list[BatchItemResult] = []
        valid: list[LimitOrderRequest] = []
        for req in orders:
            try:
                self._validate(symbol=req.symbol, side=req.side, order_type="LIMIT", quantity=req.quantity,
                               price=req.price)
                valid.append(req)
            except Exception as exc:  # noqa: BLE001 - per-item outcome, like the venue
                results.append(BatchItemResult(request=req, error=exc))
        if valid:
            with self._lock:
                results.extend(self.sim.place_batch_limits(valid))
                self._save()
        order = {id(req): i for i, req in enumerate(orders)}
        return sorted(results, key=lambda r: order.get(id(r.request), 0))

    def cancel(self, *, symbol: str, order_id: str | None = None, client_order_id: str | None = None) -> OrderInfo:
        with self._lock:
            try:
                return self.sim.cancel(symbol=symbol, order_id=order_id, client_order_id=client_order_id)
            finally:
                self._save()

    def test_order(self, *, symbol: str, side: str, order_type: str, quantity: Decimal | None = None,
                   price: Decimal | None = None, quote_amount: Decimal | None = None) -> None:
        self._ensure_symbol(symbol)
        if self.validate_orders:
            self._validate(symbol=symbol, side=side, order_type=order_type, quantity=quantity, price=price,
                           quote_amount=quote_amount)
            return
        self.sim.test_order(symbol=symbol, side=side, order_type=order_type, quantity=quantity, price=price,
                            quote_amount=quote_amount)

    # ------------------------------------------------------------ simulated account

    def get_order(self, *, symbol: str, order_id: str | None = None,
                  client_order_id: str | None = None) -> OrderInfo:
        return self.sim.get_order(symbol=symbol, order_id=order_id, client_order_id=client_order_id)

    def get_open_orders(self, symbol: str | None = None) -> list[OrderInfo]:
        return self.sim.get_open_orders(symbol)

    def get_order_history(self, *, symbol: str, limit: int = 500, start_time_ms: int | None = None,
                          end_time_ms: int | None = None) -> list[OrderInfo]:
        return self.sim.get_order_history(symbol=symbol, limit=limit, start_time_ms=start_time_ms,
                                          end_time_ms=end_time_ms)

    def get_balances(self) -> list[Balance]:
        return self.sim.get_balances()

    def get_trades(self, *, symbol: str, order_id: str | None = None, limit: int = 1000) -> list[Fill]:
        return self.sim.get_trades(symbol=symbol, order_id=order_id, limit=limit)

    def subscribe_fills(self, callback: FillCallback) -> Callable[[], None]:
        return self.sim.subscribe_fills(callback)


__all__ = ["DryRunExchange"]
