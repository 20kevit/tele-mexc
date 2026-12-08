"""Offline fake exchange implementing :class:`ExchangeAdapter` (no network).

Used by the dry-run mode and by the adapter contract tests.  It models the
parts of a Spot venue the strategy depends on:

* LIMIT orders rest until the simulated price crosses them (BUY fills when
  ``price <= limit``, SELL when ``price >= limit``); marketable LIMITs fill
  immediately at the better of limit/last;
* MARKET BUY by quote amount (Toobit semantics) and MARKET SELL by base qty;
* partial fills (``partial_fill_fraction`` per price cross, or explicit
  :meth:`fill`);
* balances with free/locked, base-asset fee on BUY fills and quote fee on SELL
  fills (Toobit charges the received asset), commission reported on fills;
* ``newClientOrderId`` unique among *open* orders (Toobit semantics);
* injected faults per operation — ``network_before`` (nothing happened),
  ``network_after`` (effect applied, response lost), ``hidden_after`` (effect
  applied, order invisible for N queries), ``rate_limit`` (HTTP 429, nothing
  happened), ``server_error`` (5xx, nothing happened);
* restart: the venue state lives in :class:`FakeExchangeState`, which survives
  a bot restart (:meth:`restart`) and can be saved/loaded as JSON.

Create-order fault handling mirrors the real adapter contract: when the
outcome is unknown the fake *queries by client order id first* and returns the
order if it is visible, else raises :class:`ExchangeOrderStateUncertain`.
"""

from __future__ import annotations

import itertools
import json
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

from .base import (
    CANCELED,
    FILLED,
    NEW,
    PARTIALLY_FILLED,
    Balance,
    BatchItemResult,
    ExchangeAdapter,
    Fill,
    FillCallback,
    LimitOrderRequest,
    OrderInfo,
)
from .errors import (
    ExchangeDuplicateOrder,
    ExchangeError,
    ExchangeInsufficientBalance,
    ExchangeNetworkError,
    ExchangeOrderNotFound,
    ExchangeOrderStateUncertain,
    ExchangeRateLimitError,
    ExchangeServerError,
    ExchangeSymbolError,
)
from .symbols import SymbolFilters, SymbolRules, floor_to_step

FAULT_KINDS = frozenset({"network_before", "network_after", "hidden_after", "rate_limit", "server_error"})
WRITE_OPS = frozenset({"place", "batch", "cancel"})


@dataclass
class FakeOrder:
    order_id: str
    client_order_id: str
    symbol: str
    side: str
    order_type: str
    price: Decimal | None
    orig_qty: Decimal
    quote_amount: Decimal | None = None
    executed_qty: Decimal = Decimal("0")
    cumulative_quote: Decimal = Decimal("0")
    status: str = NEW
    locked: Decimal = Decimal("0")  # remaining locked amount (quote for BUY, base for SELL)
    time_ms: int = 0
    update_time_ms: int = 0

    @property
    def remaining(self) -> Decimal:
        return self.orig_qty - self.executed_qty

    @property
    def is_open(self) -> bool:
        return self.status in (NEW, PARTIALLY_FILLED)

    def info(self) -> OrderInfo:
        return OrderInfo(
            symbol=self.symbol,
            order_id=self.order_id,
            client_order_id=self.client_order_id,
            side=self.side,
            order_type=self.order_type,
            status=self.status,
            price=self.price,
            orig_qty=self.orig_qty,
            executed_qty=self.executed_qty,
            cumulative_quote_qty=self.cumulative_quote,
            time_in_force="GTC" if self.order_type == "LIMIT" else None,
            time_ms=self.time_ms,
            update_time_ms=self.update_time_ms,
        )


@dataclass
class FakeExchangeState:
    """Venue-side state that survives a bot restart."""

    filters: dict[str, SymbolFilters] = field(default_factory=dict)
    prices: dict[str, Decimal] = field(default_factory=dict)
    free: dict[str, Decimal] = field(default_factory=dict)
    locked: dict[str, Decimal] = field(default_factory=dict)
    orders: dict[str, FakeOrder] = field(default_factory=dict)
    fills: list[Fill] = field(default_factory=list)
    next_order_id: int = 1_000_001
    next_trade_id: int = 5_000_001

    # ------------------------------------------------------------ persistence

    def to_json(self) -> str:
        def d(v: Decimal | None) -> str | None:
            return None if v is None else format(v, "f")

        return json.dumps(
            {
                "filters": {
                    s: {
                        "symbol": f.symbol, "base_asset": f.base_asset, "quote_asset": f.quote_asset,
                        "tradable": f.tradable, "tick_size": d(f.tick_size), "step_size": d(f.step_size),
                        "min_qty": d(f.min_qty), "max_qty": d(f.max_qty), "min_notional": d(f.min_notional),
                        "min_amount": d(f.min_amount), "max_amount": d(f.max_amount),
                    }
                    for s, f in self.filters.items()
                },
                "prices": {k: d(v) for k, v in self.prices.items()},
                "free": {k: d(v) for k, v in self.free.items()},
                "locked": {k: d(v) for k, v in self.locked.items()},
                "orders": {
                    oid: {
                        "order_id": o.order_id, "client_order_id": o.client_order_id, "symbol": o.symbol,
                        "side": o.side, "order_type": o.order_type, "price": d(o.price), "orig_qty": d(o.orig_qty),
                        "quote_amount": d(o.quote_amount), "executed_qty": d(o.executed_qty),
                        "cumulative_quote": d(o.cumulative_quote), "status": o.status, "locked": d(o.locked),
                        "time_ms": o.time_ms, "update_time_ms": o.update_time_ms,
                    }
                    for oid, o in self.orders.items()
                },
                "fills": [
                    {
                        "symbol": f.symbol, "order_id": f.order_id, "trade_id": f.trade_id, "side": f.side,
                        "price": d(f.price), "qty": d(f.qty), "quote_qty": d(f.quote_qty),
                        "commission": d(f.commission), "commission_asset": f.commission_asset,
                        "is_maker": f.is_maker, "time_ms": f.time_ms, "client_order_id": f.client_order_id,
                    }
                    for f in self.fills
                ],
                "next_order_id": self.next_order_id,
                "next_trade_id": self.next_trade_id,
            },
            indent=1,
            sort_keys=True,
        )

    @classmethod
    def from_json(cls, text: str) -> FakeExchangeState:
        raw = json.loads(text)

        def D(v: Any) -> Decimal | None:  # noqa: N802
            return None if v is None else Decimal(str(v))

        state = cls(next_order_id=int(raw["next_order_id"]), next_trade_id=int(raw["next_trade_id"]))
        for sym, f in raw["filters"].items():
            state.filters[sym] = SymbolFilters(
                symbol=f["symbol"], base_asset=f["base_asset"], quote_asset=f["quote_asset"],
                tradable=bool(f["tradable"]), tick_size=Decimal(f["tick_size"]), step_size=Decimal(f["step_size"]),
                min_qty=Decimal(f["min_qty"] or "0"), max_qty=D(f["max_qty"]), min_notional=D(f["min_notional"]),
                min_amount=D(f["min_amount"]), max_amount=D(f["max_amount"]),
            )
        state.prices = {k: Decimal(v) for k, v in raw["prices"].items()}
        state.free = {k: Decimal(v) for k, v in raw["free"].items()}
        state.locked = {k: Decimal(v) for k, v in raw["locked"].items()}
        for oid, o in raw["orders"].items():
            state.orders[oid] = FakeOrder(
                order_id=o["order_id"], client_order_id=o["client_order_id"], symbol=o["symbol"], side=o["side"],
                order_type=o["order_type"], price=D(o["price"]), orig_qty=Decimal(o["orig_qty"]),
                quote_amount=D(o["quote_amount"]), executed_qty=Decimal(o["executed_qty"]),
                cumulative_quote=Decimal(o["cumulative_quote"]), status=o["status"], locked=Decimal(o["locked"]),
                time_ms=int(o["time_ms"]), update_time_ms=int(o["update_time_ms"]),
            )
        for f in raw["fills"]:
            state.fills.append(Fill(
                symbol=f["symbol"], order_id=f["order_id"], trade_id=f["trade_id"], side=f["side"],
                price=Decimal(f["price"]), qty=Decimal(f["qty"]), quote_qty=D(f["quote_qty"]),
                commission=Decimal(f["commission"]), commission_asset=f["commission_asset"],
                is_maker=f["is_maker"], time_ms=f["time_ms"], client_order_id=f["client_order_id"],
            ))
        return state

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(self.to_json(), encoding="utf-8")
        tmp.replace(path)

    @classmethod
    def load(cls, path: Path) -> FakeExchangeState:
        return cls.from_json(path.read_text(encoding="utf-8"))


def default_symbol(
    symbol: str = "ETHUSDT",
    *,
    base: str | None = None,
    quote: str = "USDT",
    tick: str = "0.01",
    step: str = "0.0001",
    min_qty: str = "0.0001",
    min_notional: str = "5",
) -> SymbolFilters:
    sym = symbol.upper()
    return SymbolFilters(
        symbol=sym,
        base_asset=(base or sym[: -len(quote)]).upper(),
        quote_asset=quote.upper(),
        tradable=True,
        tick_size=Decimal(tick),
        step_size=Decimal(step),
        min_qty=Decimal(min_qty),
        min_notional=Decimal(min_notional),
        min_amount=Decimal(min_notional),
    )


class FakeExchange(ExchangeAdapter):
    """Deterministic in-memory venue; see module docstring."""

    name = "fake"
    supports_oco = False
    supports_attached_protection = False
    supports_fill_stream = True
    supports_order_test = True

    def __init__(
        self,
        state: FakeExchangeState | None = None,
        *,
        fee_rate: Decimal = Decimal("0.001"),
        partial_fill_fraction: Decimal = Decimal("1"),
        clock: Callable[[], float] = time.time,
        trade_permission: bool = True,
    ) -> None:
        super().__init__()
        self.state = state or FakeExchangeState()
        self.fee_rate = Decimal(fee_rate)
        self.partial_fill_fraction = Decimal(partial_fill_fraction)
        self._clock = clock
        self._lock = threading.RLock()
        self._faults: dict[str, list[dict[str, Any]]] = {}
        self._hidden: dict[str, int] = {}
        self._callbacks: list[FillCallback] = []
        self.calls: list[str] = []
        self.live_writes_enabled = True  # offline: nothing can reach a venue
        self.mark_trade_permission(trade_permission)

    # ------------------------------------------------------------ set-up API

    def add_symbol(self, filters: SymbolFilters, price: Decimal | str | None = None) -> None:
        with self._lock:
            self.state.filters[filters.symbol] = filters
            if price is not None:
                self.state.prices[filters.symbol] = Decimal(str(price))

    def set_balance(self, asset: str, free: Decimal | str, locked: Decimal | str = "0") -> None:
        with self._lock:
            self.state.free[asset.upper()] = Decimal(str(free))
            self.state.locked[asset.upper()] = Decimal(str(locked))

    def inject(self, op: str, kind: str, *, times: int = 1, hidden_queries: int = 1) -> None:
        if kind not in FAULT_KINDS:
            raise ValueError(f"unknown fault kind {kind!r}")
        with self._lock:
            self._faults.setdefault(op, []).extend(
                {"kind": kind, "hidden_queries": hidden_queries} for _ in range(times)
            )

    def clear_faults(self) -> None:
        with self._lock:
            self._faults.clear()
            self._hidden.clear()

    def restart(self) -> FakeExchange:
        """New adapter instance over the same venue state (simulates a bot restart)."""

        return FakeExchange(
            self.state, fee_rate=self.fee_rate, partial_fill_fraction=self.partial_fill_fraction,
            clock=self._clock, trade_permission=self.trade_permission_verified,
        )

    def set_price(self, symbol: str, price: Decimal | str) -> list[Fill]:
        """Move the market and match every resting order the new price crosses."""

        sym = symbol.upper()
        px = Decimal(str(price))
        produced: list[Fill] = []
        with self._lock:
            self.state.prices[sym] = px
            for order in list(self.state.orders.values()):
                if order.symbol != sym or not order.is_open or order.order_type != "LIMIT":
                    continue
                assert order.price is not None
                crossed = (order.side == "BUY" and px <= order.price) or (order.side == "SELL" and px >= order.price)
                if not crossed:
                    continue
                qty = order.remaining
                if self.partial_fill_fraction < 1:
                    step = self.state.filters[sym].step_size
                    part = floor_to_step(order.orig_qty * self.partial_fill_fraction, step)
                    qty = min(qty, part) if part > 0 else qty
                produced.append(self._execute(order, qty, order.price, maker=True))
        self._emit(produced)
        return produced

    def fill(self, *, order_id: str | None = None, client_order_id: str | None = None,
             qty: Decimal | None = None, price: Decimal | None = None) -> Fill:
        """Force a (partial) fill of a resting order — deterministic test control."""

        with self._lock:
            order = self._find(order_id=order_id, client_order_id=client_order_id)
            if not order.is_open:
                raise ExchangeOrderNotFound(f"order {order.order_id} is not open")
            amount = order.remaining if qty is None else min(Decimal(qty), order.remaining)
            px = Decimal(price) if price is not None else (order.price or self.state.prices[order.symbol])
            produced = self._execute(order, amount, px, maker=True)
        self._emit([produced])
        return produced

    # ------------------------------------------------------------ internals

    def _now_ms(self) -> int:
        return int(self._clock() * 1000)

    def _fault(self, op: str) -> dict[str, Any] | None:
        self.calls.append(op)
        queue = self._faults.get(op)
        if not queue:
            return None
        fault = queue.pop(0)
        kind = fault["kind"]
        if kind == "rate_limit":
            raise ExchangeRateLimitError(f"fake 429 on {op}", retry_after_s=1.0, http_status=429, code=-1003)
        if kind == "server_error":
            raise ExchangeServerError(f"fake 5xx on {op}", http_status=503)
        if kind == "network_before" and op not in ("place", "batch"):
            raise ExchangeNetworkError(f"fake timeout on {op} (nothing applied)")
        if op not in WRITE_OPS:
            # Reads have no side effect: any network fault is a plain timeout.
            raise ExchangeNetworkError(f"fake timeout on {op}")
        return fault

    def _filters(self, symbol: str) -> SymbolFilters:
        f = self.state.filters.get(symbol.upper())
        if f is None:
            raise ExchangeSymbolError(f"{symbol} is not listed on the fake exchange")
        return f

    def _find(self, *, order_id: str | None = None, client_order_id: str | None = None,
              for_query: bool = False) -> FakeOrder:
        order: FakeOrder | None = None
        if order_id:
            order = self.state.orders.get(str(order_id))
        elif client_order_id:
            # Newest order with this client id (ids are unique among open orders only).
            matches = [o for o in self.state.orders.values() if o.client_order_id == client_order_id]
            order = max(matches, key=lambda o: int(o.order_id)) if matches else None
        if order is None:
            raise ExchangeOrderNotFound("fake: order does not exist", code=-2013)
        if for_query and self._hidden.get(order.order_id, 0) > 0:
            self._hidden[order.order_id] -= 1
            raise ExchangeOrderNotFound("fake: order not visible yet", code=-2013)
        return order

    def _bal(self, asset: str) -> tuple[Decimal, Decimal]:
        return self.state.free.get(asset, Decimal("0")), self.state.locked.get(asset, Decimal("0"))

    def _move(self, asset: str, *, free: Decimal = Decimal("0"), locked: Decimal = Decimal("0")) -> None:
        f, lk = self._bal(asset)
        self.state.free[asset] = f + free
        self.state.locked[asset] = lk + locked

    def _execute(self, order: FakeOrder, qty: Decimal, price: Decimal, *, maker: bool) -> Fill:
        f = self._filters(order.symbol)
        base, quote = f.base_asset, f.quote_asset
        quote_qty = qty * price
        if order.side == "BUY":
            fee = qty * self.fee_rate
            fee_asset = base
            if order.order_type == "LIMIT":
                assert order.price is not None
                reserved = qty * order.price
                order.locked -= reserved
                self._move(quote, locked=-reserved, free=reserved - quote_qty)  # refund price improvement
            else:
                self._move(quote, free=-quote_qty)
            self._move(base, free=qty - fee)
        else:
            fee = quote_qty * self.fee_rate
            fee_asset = quote
            if order.order_type == "LIMIT":
                order.locked -= qty
                self._move(base, locked=-qty)
            else:
                self._move(base, free=-qty)
            self._move(quote, free=quote_qty - fee)
        order.executed_qty += qty
        order.cumulative_quote += quote_qty
        order.status = FILLED if order.remaining <= 0 else PARTIALLY_FILLED
        order.update_time_ms = self._now_ms()
        fill = Fill(
            symbol=order.symbol, order_id=order.order_id, trade_id=str(self.state.next_trade_id),
            side=order.side, price=price, qty=qty, quote_qty=quote_qty, commission=fee,
            commission_asset=fee_asset, is_maker=maker, time_ms=self._now_ms(),
            client_order_id=order.client_order_id,
        )
        self.state.next_trade_id += 1
        self.state.fills.append(fill)
        return fill

    def _emit(self, fills: Sequence[Fill]) -> None:
        for fill in fills:
            for cb in list(self._callbacks):
                try:
                    cb(fill)
                except Exception:  # noqa: BLE001
                    pass

    def _new_order(self, **kw: Any) -> FakeOrder:
        order = FakeOrder(order_id=str(self.state.next_order_id), time_ms=self._now_ms(),
                          update_time_ms=self._now_ms(), **kw)
        self.state.next_order_id += 1
        self.state.orders[order.order_id] = order
        return order

    def _create_effect(self, *, symbol: str, side: str, order_type: str, client_order_id: str,
                       quantity: Decimal | None, price: Decimal | None,
                       quote_amount: Decimal | None) -> tuple[FakeOrder, list[Fill]]:
        sym = symbol.upper()
        side_u = side.upper()
        f = self._filters(sym)
        if any(o.is_open and o.client_order_id == client_order_id for o in self.state.orders.values()):
            raise ExchangeDuplicateOrder("fake: duplicate clientOrderId", client_order_id=client_order_id,
                                         code=-1141)
        SymbolRules(f).validate_order(side=side_u, order_type=order_type, quantity=quantity,
                                      quote_amount=quote_amount, price=price)
        last = self.state.prices.get(sym)
        produced: list[Fill] = []
        if order_type == "LIMIT":
            assert quantity is not None and price is not None
            if side_u == "BUY":
                need, asset = quantity * price, f.quote_asset
            else:
                need, asset = quantity, f.base_asset
            if self._bal(asset)[0] < need:
                raise ExchangeInsufficientBalance("fake: balance insufficient", code=-1131)
            self._move(asset, free=-need, locked=need)
            order = self._new_order(client_order_id=client_order_id, symbol=sym, side=side_u, order_type="LIMIT",
                                    price=price, orig_qty=quantity, locked=need)
            marketable = last is not None and (
                (side_u == "BUY" and last <= price) or (side_u == "SELL" and last >= price)
            )
            if marketable:
                fill_px = min(price, last) if side_u == "BUY" else max(price, last)
                produced.append(self._execute(order, quantity, fill_px, maker=False))
            return order, produced
        if last is None:
            raise ExchangeServerError(f"fake: no price for {sym}")
        if side_u == "BUY":
            assert quote_amount is not None
            if self._bal(f.quote_asset)[0] < quote_amount:
                raise ExchangeInsufficientBalance("fake: balance insufficient", code=-1131)
            qty = floor_to_step(quote_amount / last, f.step_size)
            order = self._new_order(client_order_id=client_order_id, symbol=sym, side="BUY", order_type="MARKET",
                                    price=None, orig_qty=qty, quote_amount=quote_amount)
        else:
            assert quantity is not None
            if self._bal(f.base_asset)[0] < quantity:
                raise ExchangeInsufficientBalance("fake: balance insufficient", code=-1131)
            order = self._new_order(client_order_id=client_order_id, symbol=sym, side="SELL", order_type="MARKET",
                                    price=None, orig_qty=quantity)
        if order.orig_qty > 0:
            produced.append(self._execute(order, order.orig_qty, last, maker=False))
        else:
            order.status = CANCELED
        return order, produced

    def _place(self, op: str, **kw: Any) -> OrderInfo:
        client_order_id = kw["client_order_id"]
        if not client_order_id or len(client_order_id) > 32:
            raise ValueError("client_order_id must be 1..32 characters")
        produced: list[Fill] = []
        hidden = False
        with self._lock:
            fault = self._fault(op)
            kind = fault["kind"] if fault else None
            if kind == "network_before":
                # Nothing applied; resolution query finds nothing.
                raise ExchangeOrderStateUncertain(
                    f"fake: create outcome unknown and {client_order_id} not visible; reconcile, never resend",
                )
            try:
                order, produced = self._create_effect(**kw)
            except ExchangeDuplicateOrder:
                existing = self._find(client_order_id=client_order_id)
                return existing.info()  # adapter contract: resolve the duplicate
            if kind == "hidden_after" and fault is not None:
                self._hidden[order.order_id] = int(fault["hidden_queries"])
                hidden = True
            info = order.info()
        self._emit(produced)
        if hidden:
            raise ExchangeOrderStateUncertain(
                f"fake: create outcome unknown and {client_order_id} not visible yet; reconcile, never resend",
            )
        # ``network_after``: response lost, adapter resolves by client id → visible.
        return info

    # ------------------------------------------------------- neutral primitives

    def get_price(self, symbol: str) -> Decimal:
        with self._lock:
            self._fault("get_price")
            px = self.state.prices.get(symbol.upper())
        if px is None or px <= 0:
            raise ExchangeSymbolError(f"fake: no price for {symbol}")
        return px

    def get_prices(self) -> dict[str, Decimal]:
        with self._lock:
            self._fault("get_price")
            return dict(self.state.prices)

    def get_symbol_filters(self, symbol: str) -> SymbolFilters:
        with self._lock:
            return self._filters(symbol)

    def place_limit(self, *, symbol: str, side: str, quantity: Decimal, price: Decimal, client_order_id: str,
                    time_in_force: str = "GTC") -> OrderInfo:
        return self._place("place", symbol=symbol, side=side, order_type="LIMIT", client_order_id=client_order_id,
                           quantity=Decimal(quantity), price=Decimal(price), quote_amount=None)

    def place_market(self, *, symbol: str, side: str, client_order_id: str, quantity: Decimal | None = None,
                     quote_amount: Decimal | None = None) -> OrderInfo:
        side_u = side.upper()
        if side_u == "BUY" and (quote_amount is None or quantity is not None):
            raise ValueError("MARKET BUY is sized by quote_amount only")
        if side_u == "SELL" and (quantity is None or quote_amount is not None):
            raise ValueError("MARKET SELL is sized by base quantity only")
        return self._place("place", symbol=symbol, side=side_u, order_type="MARKET", client_order_id=client_order_id,
                           quantity=Decimal(quantity) if quantity is not None else None, price=None,
                           quote_amount=Decimal(quote_amount) if quote_amount is not None else None)

    def place_batch_limits(self, orders: Sequence[LimitOrderRequest]) -> list[BatchItemResult]:
        if len(orders) > self.max_batch_orders:
            raise ValueError(f"batch accepts at most {self.max_batch_orders} orders")
        if len({o.symbol.upper() for o in orders}) > 1:
            raise ValueError("batch requires one symbol")
        with self._lock:
            fault = self._fault("batch")
        kind = fault["kind"] if fault else None
        results: list[BatchItemResult] = []
        for req in orders:
            try:
                if kind == "network_before":
                    raise ExchangeOrderStateUncertain(f"fake: batch outcome unknown; {req.client_order_id} not visible")
                info = self.place_limit(symbol=req.symbol, side=req.side, quantity=req.quantity, price=req.price,
                                        client_order_id=req.client_order_id, time_in_force=req.time_in_force)
                results.append(BatchItemResult(request=req, order=info))
            except ExchangeError as exc:
                results.append(BatchItemResult(request=req, error=exc))
        return results

    def cancel(self, *, symbol: str, order_id: str | None = None, client_order_id: str | None = None) -> OrderInfo:
        if not order_id and not client_order_id:
            raise ValueError("cancel requires order_id or client_order_id")
        with self._lock:
            fault = self._fault("cancel")
            order = self._find(order_id=order_id, client_order_id=client_order_id)
            if not order.is_open:
                raise ExchangeOrderNotFound(f"fake: order {order.order_id} is not open ({order.status})", code=-2013)
            f = self._filters(order.symbol)
            asset = f.quote_asset if order.side == "BUY" else f.base_asset
            self._move(asset, free=order.locked, locked=-order.locked)
            order.locked = Decimal("0")
            order.status = CANCELED
            order.update_time_ms = self._now_ms()
            info = order.info()
        if fault and fault["kind"] in ("network_after", "hidden_after"):
            raise ExchangeNetworkError("fake: cancel response lost (cancel was applied)")
        return info

    def get_order(self, *, symbol: str, order_id: str | None = None,
                  client_order_id: str | None = None) -> OrderInfo:
        with self._lock:
            self._fault("get_order")
            return self._find(order_id=order_id, client_order_id=client_order_id, for_query=True).info()

    def get_open_orders(self, symbol: str | None = None) -> list[OrderInfo]:
        with self._lock:
            self._fault("get_open_orders")
            sym = symbol.upper() if symbol else None
            return [
                o.info() for o in self.state.orders.values()
                if o.is_open and (sym is None or o.symbol == sym) and self._hidden.get(o.order_id, 0) <= 0
            ]

    def get_order_history(self, *, symbol: str, limit: int = 500, start_time_ms: int | None = None,
                          end_time_ms: int | None = None) -> list[OrderInfo]:
        with self._lock:
            self._fault("get_order_history")
            rows = [
                o for o in self.state.orders.values()
                if o.symbol == symbol.upper()
                and (start_time_ms is None or o.time_ms >= start_time_ms)
                and (end_time_ms is None or o.time_ms <= end_time_ms)
            ]
            rows.sort(key=lambda o: int(o.order_id), reverse=True)
            return [o.info() for o in rows[:limit]]

    def get_balances(self) -> list[Balance]:
        with self._lock:
            self._fault("get_balances")
            assets = sorted(set(self.state.free) | set(self.state.locked))
            return [Balance(asset=a, free=self._bal(a)[0], locked=self._bal(a)[1]) for a in assets]

    def get_trades(self, *, symbol: str, order_id: str | None = None, limit: int = 1000) -> list[Fill]:
        with self._lock:
            self._fault("get_trades")
            rows = [
                f for f in self.state.fills
                if f.symbol == symbol.upper() and (order_id is None or f.order_id == str(order_id))
            ]
            return list(itertools.islice(reversed(rows), limit))[::-1]

    def subscribe_fills(self, callback: FillCallback) -> Callable[[], None]:
        with self._lock:
            self._callbacks.append(callback)

        def _unsubscribe() -> None:
            with self._lock:
                if callback in self._callbacks:
                    self._callbacks.remove(callback)

        return _unsubscribe

    def test_order(self, *, symbol: str, side: str, order_type: str, quantity: Decimal | None = None,
                   price: Decimal | None = None, quote_amount: Decimal | None = None) -> None:
        with self._lock:
            self._fault("test_order")
            f = self._filters(symbol)
            SymbolRules(f).validate_order(side=side, order_type=order_type, quantity=quantity,
                                          quote_amount=quote_amount, price=price)

    # --------------------------------------------------------------- helpers

    def free(self, asset: str) -> Decimal:
        with self._lock:
            return self._bal(asset.upper())[0]

    def locked_balance(self, asset: str) -> Decimal:
        with self._lock:
            return self._bal(asset.upper())[1]

    def order(self, *, order_id: str | None = None, client_order_id: str | None = None) -> FakeOrder:
        with self._lock:
            return self._find(order_id=order_id, client_order_id=client_order_id)
