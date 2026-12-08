"""Exchange-neutral fill detection: push stream + REST polling + stale fault.

Contract
--------
* **REST polling is authoritative.**  The push stream (Toobit user-data
  WebSocket) only accelerates detection; when it is healthy the poll interval
  is relaxed, when it is silent the detector polls at the fast interval.
* **Monotonic.**  An order's executed quantity never decreases and a terminal
  status never reverts; out-of-order or duplicate stream reports are ignored.
* **Stale-data fault.**  While at least one order is watched, if neither a
  successful REST poll nor any stream message has been seen for
  ``stale_after_s``, the detector enters a *fault*: ``on_fault(reason)`` fires
  once per transition and :attr:`fault` stays set until fresh data arrives
  (``on_recover`` fires then).  Callers must not open new positions while the
  fault is active, because protection state can no longer be confirmed.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from ..exchange.base import TERMINAL_STATUSES, OrderInfo
from ..exchange.errors import ExchangeError, ExchangeOrderNotFound

log = logging.getLogger("ingest.trading.fills")

UpdateCallback = Callable[[OrderInfo], None]


@dataclass
class WatchedOrder:
    symbol: str
    order_id: str | None = None
    client_order_id: str | None = None
    status: str | None = None
    executed_qty: Decimal = Decimal("0")
    not_found_count: int = 0
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def key(self) -> str:
        return str(self.client_order_id or self.order_id)


class FillDetector:
    def __init__(
        self,
        adapter: Any,
        *,
        on_update: UpdateCallback,
        on_fault: Callable[[str], None] | None = None,
        on_recover: Callable[[], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
        stale_after_s: float = 60.0,
        poll_interval_s: float = 5.0,
        stream_poll_interval_s: float = 30.0,
    ) -> None:
        if stale_after_s <= poll_interval_s:
            raise ValueError("stale_after_s must exceed poll_interval_s")
        self.adapter = adapter
        self.on_update = on_update
        self.on_fault = on_fault
        self.on_recover = on_recover
        self._clock = clock
        self.stale_after_s = float(stale_after_s)
        self.poll_interval_s = float(poll_interval_s)
        self.stream_poll_interval_s = float(stream_poll_interval_s)
        self._lock = threading.RLock()
        self._orders: dict[str, WatchedOrder] = {}
        self._by_exchange_id: dict[str, str] = {}
        self.last_poll_ok_at: float | None = None
        self.last_stream_at: float | None = None
        self._last_poll_attempt_at: float | None = None
        self._watch_started_at: float | None = None
        self.fault: str | None = None
        self.poll_failures = 0

    # --------------------------------------------------------------- watch

    def watch(
        self,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
        executed_qty: Decimal = Decimal("0"),
        status: str | None = None,
        meta: dict[str, Any] | None = None,
    ) -> WatchedOrder:
        if not order_id and not client_order_id:
            raise ValueError("watch requires order_id or client_order_id")
        with self._lock:
            order = WatchedOrder(
                symbol=symbol.upper(),
                order_id=str(order_id) if order_id else None,
                client_order_id=client_order_id,
                status=status,
                executed_qty=Decimal(executed_qty),
                meta=dict(meta or {}),
            )
            existing = self._orders.get(order.key)
            if existing is not None:
                return existing
            self._orders[order.key] = order
            if order.order_id:
                self._by_exchange_id[order.order_id] = order.key
            if self._watch_started_at is None:
                self._watch_started_at = self._clock()
            return order

    def unwatch(self, key: str) -> None:
        with self._lock:
            order = self._orders.pop(key, None)
            if order is None and key in self._by_exchange_id:
                order = self._orders.pop(self._by_exchange_id[key], None)
            if order is not None and order.order_id:
                self._by_exchange_id.pop(order.order_id, None)
            if not self._orders:
                self._watch_started_at = None
                self._clear_fault()

    def watched(self) -> list[WatchedOrder]:
        with self._lock:
            return list(self._orders.values())

    def _lookup(self, info: OrderInfo) -> WatchedOrder | None:
        if info.client_order_id and info.client_order_id in self._orders:
            return self._orders[info.client_order_id]
        if info.order_id and info.order_id in self._by_exchange_id:
            return self._orders.get(self._by_exchange_id[info.order_id])
        return None

    # ------------------------------------------------------------- updates

    def _apply(self, order: WatchedOrder, info: OrderInfo, *, source: str) -> bool:
        if order.status in TERMINAL_STATUSES and info.status not in TERMINAL_STATUSES:
            return False  # stale report after a terminal state
        changed = False
        if info.executed_qty > order.executed_qty:
            order.executed_qty = info.executed_qty
            changed = True
        elif info.executed_qty < order.executed_qty:
            log.debug("ignoring non-monotonic %s report for %s", source, order.key)
            info = _with_executed(info, order.executed_qty)
        if info.status != order.status:
            order.status = info.status
            changed = True
        if info.order_id and not order.order_id:
            order.order_id = info.order_id
            self._by_exchange_id[info.order_id] = order.key
        order.not_found_count = 0
        if changed:
            try:
                self.on_update(info)
            except Exception as exc:  # noqa: BLE001 - consumer failures must not stop detection
                log.error("fill update handler failed for %s (%s)", order.key, exc.__class__.__name__)
        return changed

    def on_stream_report(self, info: OrderInfo) -> bool:
        with self._lock:
            self.note_stream_alive()
            order = self._lookup(info)
            if order is None:
                return False
            return self._apply(order, info, source="stream")

    def note_stream_alive(self) -> None:
        with self._lock:
            self.last_stream_at = self._clock()
            self._clear_fault()

    # ------------------------------------------------------------- polling

    @property
    def stream_healthy(self) -> bool:
        return self.last_stream_at is not None and self._clock() - self.last_stream_at <= self.stale_after_s

    def current_poll_interval(self) -> float:
        return self.stream_poll_interval_s if self.stream_healthy else self.poll_interval_s

    def poll_due(self) -> bool:
        with self._lock:
            if not self._orders:
                return False
            if self._last_poll_attempt_at is None:
                return True
            return self._clock() - self._last_poll_attempt_at >= self.current_poll_interval()

    def poll_once(self) -> int:
        """Query every watched order once; returns the number of changes emitted."""

        with self._lock:
            orders = list(self._orders.values())
            self._last_poll_attempt_at = self._clock()
        changes = 0
        any_ok = False
        for order in orders:
            try:
                info = self.adapter.get_order(
                    symbol=order.symbol, order_id=order.order_id, client_order_id=order.client_order_id
                )
            except ExchangeOrderNotFound:
                # A query answer (the venue is reachable) — but not a terminal
                # verdict; reconciliation decides what an invisible order means.
                any_ok = True
                with self._lock:
                    order.not_found_count += 1
                continue
            except ExchangeError as exc:
                log.warning("fill poll failed for %s (%s)", order.key, exc.__class__.__name__)
                continue
            any_ok = True
            with self._lock:
                if self._apply(order, info, source="poll"):
                    changes += 1
        with self._lock:
            if any_ok or not orders:
                self.last_poll_ok_at = self._clock()
                self.poll_failures = 0
                self._clear_fault()
            else:
                self.poll_failures += 1
        return changes

    # --------------------------------------------------------------- fault

    def last_data_at(self) -> float | None:
        stamps = [t for t in (self.last_poll_ok_at, self.last_stream_at) if t is not None]
        return max(stamps) if stamps else None

    def check_stale(self) -> str | None:
        with self._lock:
            if not self._orders:
                self._clear_fault()
                return None
            now = self._clock()
            stamps = [t for t in (self.last_data_at(), self._watch_started_at) if t is not None]
            age = now - max(stamps) if stamps else 0.0
            if age <= self.stale_after_s:
                self._clear_fault()
                return None
            reason = (
                f"fill data stale: no successful order poll or stream message for {age:.0f}s "
                f"(limit {self.stale_after_s:.0f}s, {len(self._orders)} watched order(s), "
                f"{self.poll_failures} consecutive poll failure(s))"
            )
            if self.fault is None:
                self.fault = reason
                log.error(reason)
                if self.on_fault is not None:
                    try:
                        self.on_fault(reason)
                    except Exception as exc:  # noqa: BLE001
                        log.error("fill fault handler failed (%s)", exc.__class__.__name__)
            return self.fault

    def _clear_fault(self) -> None:
        if self.fault is None:
            return
        self.fault = None
        log.info("fill data fresh again; stale-data fault cleared")
        if self.on_recover is not None:
            try:
                self.on_recover()
            except Exception as exc:  # noqa: BLE001
                log.error("fill recover handler failed (%s)", exc.__class__.__name__)

    def tick(self) -> int:
        """One scheduler step: poll when due, then evaluate staleness."""

        changes = self.poll_once() if self.poll_due() else 0
        self.check_stale()
        return changes

    def health(self) -> dict[str, Any]:
        now = self._clock()
        last = self.last_data_at()
        return {
            "watched": len(self._orders),
            "stream_healthy": self.stream_healthy,
            "poll_interval_s": self.current_poll_interval(),
            "last_data_age_s": None if last is None else round(now - last, 3),
            "fault": self.fault,
        }


def _with_executed(info: OrderInfo, executed: Decimal) -> OrderInfo:
    from dataclasses import replace

    return replace(info, executed_qty=executed)
