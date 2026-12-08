"""Toobit Spot user-data stream (listenKey + executionReport), stdlib only.

* ``POST /api/v1/userDataStream`` creates a listenKey (valid 60 minutes);
  ``PUT`` extends it — the docs recommend roughly every 30 minutes; ``DELETE``
  closes it.  On any keepalive failure the stream drops the key and opens a
  fresh one.
* Socket: ``wss://stream.toobit.com/api/v1/ws/<listenKey>``.  The server drops
  idle connections after 5 minutes, so the client sends ``{"ping": <ms>}`` while
  idle (default every 60 s) and treats any message, including ``pong``, as proof
  of liveness.
* ``executionReport`` fields used: ``s`` symbol, ``c`` clientOrderId, ``S`` side,
  ``o`` type, ``f`` timeInForce, ``q`` qty, ``p`` price, ``X`` status, ``i``
  orderId, ``l`` last filled qty, ``z`` cumulative filled qty, ``L`` last fill
  price, ``n`` commission, ``N`` commission asset, ``m`` maker, ``O`` created,
  ``Z`` cumulative quote, ``E`` event time.

The docs state that user feeds are **not guaranteed during busy times**.  The
stream therefore only *accelerates* detection: :class:`FillDetector` (in
``trading/fills.py``) keeps polling REST, and authoritative fill/fee accounting
always comes from ``GET /api/v1/account/trades``.

The listenKey is a bearer credential for the account feed, so it is never
logged and is redacted from error messages.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from typing import Any

from .base import Fill, OrderInfo, normalize_status
from .ws import RawWebSocket

log = logging.getLogger("ingest.exchange.toobit.stream")

TOOBIT_STREAM_HOST = "stream.toobit.com"
TOOBIT_USER_STREAM_PATH = "/api/v1/ws/{listen_key}"

ReportCallback = Callable[[OrderInfo], None]


def _dec(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return d if d.is_finite() else None


def _int(value: Any) -> int | None:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return None


def parse_execution_report(event: dict[str, Any]) -> tuple[OrderInfo, Fill | None]:
    """Translate one ``executionReport`` into an order snapshot and an optional fill."""

    if not isinstance(event, dict) or event.get("e") != "executionReport":
        raise ValueError("not an executionReport")
    symbol = str(event.get("s") or "").upper()
    order_id = event.get("i")
    if not symbol or order_id in (None, ""):
        raise ValueError("executionReport is missing symbol/orderId")
    cum_quote = _dec(event.get("Z"))
    info = OrderInfo(
        symbol=symbol,
        order_id=str(order_id),
        client_order_id=str(event["c"]) if event.get("c") not in (None, "") else None,
        side=str(event.get("S") or "").upper(),
        order_type=str(event.get("o") or "").upper(),
        status=normalize_status(event.get("X")),
        price=_dec(event.get("p")),
        orig_qty=_dec(event.get("q")),
        executed_qty=_dec(event.get("z")) or Decimal("0"),
        cumulative_quote_qty=cum_quote if cum_quote is not None and cum_quote > 0 else Decimal("0"),
        time_in_force=str(event["f"]) if event.get("f") else None,
        time_ms=_int(event.get("O")),
        update_time_ms=_int(event.get("E")),
        raw=dict(event),
    )
    fill: Fill | None = None
    last_qty = _dec(event.get("l"))
    last_price = _dec(event.get("L"))
    if last_qty is not None and last_qty > 0 and last_price is not None and last_price > 0:
        asset = event.get("N")
        trade_id = event.get("d") if event.get("d") not in (None, "") else event.get("t")
        fill = Fill(
            symbol=symbol,
            order_id=str(order_id),
            trade_id=str(trade_id) if trade_id not in (None, "") else None,
            side=info.side,
            price=last_price,
            qty=last_qty,
            quote_qty=last_price * last_qty,
            commission=_dec(event.get("n")) or Decimal("0"),
            commission_asset=str(asset).upper() if asset else None,
            is_maker=event.get("m") if isinstance(event.get("m"), bool) else None,
            time_ms=_int(event.get("E")),
            client_order_id=info.client_order_id,
            raw=dict(event),
        )
    return info, fill


def iter_events(message: Any) -> list[dict[str, Any]]:
    """Toobit pushes either one event object or a JSON array of events."""

    if isinstance(message, list):
        return [m for m in message if isinstance(m, dict)]
    if isinstance(message, dict):
        return [message]
    return []


class ToobitUserDataStream:
    """Keeps one user-data WebSocket alive and pushes order updates.

    ``adapter`` must provide ``create_listen_key``/``keepalive_listen_key``/
    ``close_listen_key`` (and optionally ``emit_fill``).  Blocking REST calls
    run in a worker thread so the event loop never stalls.
    """

    def __init__(
        self,
        adapter: Any,
        *,
        on_report: ReportCallback,
        host: str = TOOBIT_STREAM_HOST,
        keepalive_s: float = 1800.0,
        ping_s: float = 60.0,
        connect_timeout_s: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
        open_connection: Callable[..., Any] | None = None,
        use_tls: bool = True,
        port: int = 443,
        max_backoff_s: float = 60.0,
    ) -> None:
        self.adapter = adapter
        self.on_report = on_report
        self.host = host
        self.keepalive_s = keepalive_s
        self.ping_s = ping_s
        self.connect_timeout_s = connect_timeout_s
        self._clock = clock
        self._open_connection = open_connection
        self._use_tls = use_tls
        self._port = port
        self._max_backoff_s = max_backoff_s
        self.listen_key: str | None = None
        self._key_refreshed_at: float | None = None
        self.last_message_at: float | None = None
        self.connected = False
        self.reports_received = 0
        self.reconnects = 0
        self._ws: RawWebSocket | None = None

    # ------------------------------------------------------------- helpers

    def _redact(self, text: str) -> str:
        return text.replace(self.listen_key, "<listenKey>") if self.listen_key else text

    async def _ensure_listen_key(self) -> str:
        if self.listen_key is None:
            self.listen_key = await asyncio.to_thread(self.adapter.create_listen_key)
            self._key_refreshed_at = self._clock()
        return self.listen_key

    async def _keepalive_if_due(self) -> bool:
        """Returns False when the key had to be dropped (caller reconnects)."""

        if self.listen_key is None or self._key_refreshed_at is None:
            return False
        if self._clock() - self._key_refreshed_at < self.keepalive_s:
            return True
        try:
            await asyncio.to_thread(self.adapter.keepalive_listen_key, self.listen_key)
        except Exception as exc:  # noqa: BLE001 - recreate the key on any failure
            log.warning("toobit listenKey keepalive failed (%s); reconnecting with a new key", exc.__class__.__name__)
            self.listen_key = None
            self._key_refreshed_at = None
            return False
        self._key_refreshed_at = self._clock()
        return True

    def handle_text(self, text: str) -> int:
        """Parse one message; returns the number of executionReports dispatched."""

        self.last_message_at = self._clock()
        try:
            message = json.loads(text)
        except (ValueError, TypeError):
            return 0
        count = 0
        for event in iter_events(message):
            if event.get("e") != "executionReport":
                continue  # pong / outboundAccountInfo / ticketInfo
            try:
                info, fill = parse_execution_report(event)
            except ValueError:
                continue
            count += 1
            self.reports_received += 1
            try:
                self.on_report(info)
            except Exception as exc:  # noqa: BLE001
                log.error("execution report handler failed (%s)", exc.__class__.__name__)
            emit = getattr(self.adapter, "emit_fill", None)
            if fill is not None and callable(emit):
                emit(fill)
        return count

    # ----------------------------------------------------------------- run

    async def run_once(self, stop: asyncio.Event) -> None:
        """One connection lifetime: key → connect → read until close/error/stop."""

        key = await self._ensure_listen_key()
        ws = RawWebSocket(
            self.host,
            TOOBIT_USER_STREAM_PATH.format(listen_key=key),
            port=self._port,
            timeout_s=self.connect_timeout_s,
            open_connection=self._open_connection,
            use_tls=self._use_tls,
        )
        self._ws = ws
        try:
            await ws.connect()
            self.connected = True
            self.last_message_at = self._clock()
            log.info("toobit user-data stream connected")
            while not stop.is_set():
                if not await self._keepalive_if_due():
                    return
                try:
                    text = await ws.recv_text(timeout_s=self.ping_s)
                except TimeoutError:
                    await ws.send_text(json.dumps({"ping": int(time.time() * 1000)}))
                    continue
                if text is None:
                    return
                self.handle_text(text)
        finally:
            self.connected = False
            ws.close()
            self._ws = None

    async def run(self, stop: asyncio.Event) -> None:
        backoff = 1.0
        while not stop.is_set():
            try:
                await self.run_once(stop)
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - polling fallback covers outages
                log.warning(
                    "toobit user-data stream interrupted (%s: %s); REST polling continues",
                    exc.__class__.__name__,
                    self._redact(str(exc))[:120],
                )
            if stop.is_set():
                break
            self.reconnects += 1
            delay = min(backoff, self._max_backoff_s) + random.uniform(0, backoff / 4)
            backoff = min(backoff * 2, self._max_backoff_s)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=delay)
        await self.close()

    async def close(self) -> None:
        if self._ws is not None:
            self._ws.close()
        key, self.listen_key = self.listen_key, None
        if key:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(self.adapter.close_listen_key, key)
