"""Toobit Spot REST adapter (stdlib only).

Implements :class:`~tg_signal_ingest.exchange.base.ExchangeAdapter` against the
official Toobit Spot API (https://api-docs.toobit.com, verified 2026-12-06/08).

Endpoints used (all paths relative to ``https://api.toobit.com``)::

    GET    /api/v1/time                      server time (clock offset)
    GET    /api/v1/exchangeInfo              symbol filters (tick/step/minNotional/amount)
    GET    /quote/v1/ticker/price            last price ([{s, p}])
    POST   /api/v1/spot/orderTest            validate-only order (never matched)
    POST   /api/v1/spot/order                new LIMIT / MARKET order (form body)
    POST   /api/v1/spot/batchOrders          <=20 same-symbol orders (JSON list body)
    DELETE /api/v1/spot/order                cancel by orderId | clientOrderId
    DELETE /api/v1/spot/cancelOrderByIds     cancel <=100 by exchange ids (per-item codes)
    DELETE /api/v1/spot/openOrders           cancel all open orders (optionally one symbol)
    GET    /api/v1/spot/order                query by orderId | origClientOrderId
    GET    /api/v1/spot/openOrders           open orders
    GET    /api/v1/spot/tradeOrders          order history (default: last 3 days)
    GET    /api/v1/account                   balances [{asset|coin, free, locked}]
    GET    /api/v1/account/trades            fills (symbol REQUIRED) with commission/commissionAsset

Signing: HMAC-SHA256 (hex) of the exact ``k=v&k=v`` string that is sent, in
insertion order, with ``timestamp`` (ms) and ``recvWindow``; the API key goes in
the ``X-BB-APIKEY`` header.  GET/DELETE carry the parameters in the query
string; POST carries them form-urlencoded in the body.  ``batchOrders`` sends a
JSON list body, and per the official curl example the ``timestamp``/
``signature`` travel in the query string (the JSON body is not part of the
signed string).  That last point is documented only by example, so a
signature rejection on a batch (which proves nothing was placed) falls back to
sequential single orders.

Safety contracts (see :mod:`.base`):

* **Unknown outcome is never retried blindly.**  A create-order that times out,
  returns HTTP 5xx, or returns ``-1006/-1007/-1146`` is resolved by querying the
  order by ``client_order_id`` first.  If the order is visible it is returned;
  otherwise :class:`ExchangeOrderStateUncertain` is raised so the caller keeps
  the submission ``unknown_requires_reconciliation``.
* **429 / -1003 / -1015** put the whole adapter in a cooldown until the
  ``X-Api-Limit-Reset-Timestamp`` (or an exponential backoff when the header is
  absent).  Reads wait (bounded) and retry; writes raise
  :class:`ExchangeRateLimitError` and are never auto-resent.
* **Live write guard.**  Order placement and cancellation raise
  :class:`AccidentalOrderRiskError` *before any request* unless
  ``live_writes_enabled`` is True.  ``orderTest`` and all reads are allowed.
* API key, secret and signature never appear in logs or exception messages.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol

from .base import (
    Balance,
    BatchItemResult,
    ExchangeAdapter,
    Fill,
    FillCallback,
    LimitOrderRequest,
    OrderInfo,
    normalize_status,
)
from .errors import (
    AccidentalOrderRiskError,
    ExchangeAuthError,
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
from .symbols import SymbolFilters

log = logging.getLogger("ingest.exchange.toobit")

DEFAULT_TOOBIT_BASE_URL = "https://api.toobit.com"
API_KEY_HEADER = "X-BB-APIKEY"
RATE_LIMIT_RESET_HEADER = "X-Api-Limit-Reset-Timestamp"
MAX_BATCH_ORDERS = 20
MAX_CANCEL_BY_IDS = 100
MAX_RECV_WINDOW_MS = 60000


# --------------------------------------------------------------------- transport


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes


class TransportTimeout(Exception):
    """The request may have reached the server; no response was read."""


class TransportConnectError(Exception):
    """DNS/connect/TLS failure (the request may or may not have been sent)."""


class Transport(Protocol):
    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes | None,
        timeout_s: float,
    ) -> HttpResponse: ...


class UrllibTransport:
    """Minimal HTTPS transport on ``urllib`` (no third-party dependency)."""

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        body: bytes | None,
        timeout_s: float,
    ) -> HttpResponse:
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:  # noqa: S310 - https only
                return HttpResponse(
                    status=int(resp.status),
                    headers={k.lower(): v for k, v in resp.headers.items()},
                    body=resp.read(),
                )
        except urllib.error.HTTPError as exc:
            try:
                payload = exc.read()
            except Exception:  # noqa: BLE001
                payload = b""
            return HttpResponse(
                status=int(exc.code),
                headers={k.lower(): v for k, v in (exc.headers or {}).items()},
                body=payload,
            )
        except (TimeoutError, socket.timeout) as exc:
            raise TransportTimeout(exc.__class__.__name__) from None
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, (TimeoutError, socket.timeout)):
                raise TransportTimeout("timeout") from None
            raise TransportConnectError(exc.reason.__class__.__name__) from None
        except OSError as exc:
            raise TransportConnectError(exc.__class__.__name__) from None


# --------------------------------------------------------------------- helpers


def fmt_decimal(value: Decimal | int | str) -> str:
    """Plain-notation decimal string without trailing zeros ("0.10" -> "0.1")."""

    d = Decimal(str(value))
    text = format(d, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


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


def sign_payload(secret: str, payload: str) -> str:
    return hmac.new(secret.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()


# Error-code taxonomy (official "Error Codes" page; the spot page 404s and the
# codes are shared).  ``context`` distinguishes create / cancel / query, because
# "order not found" is definitive for a query or cancel but *not* for a create.
_RATE_LIMIT_CODES = {-1003, -1015, -1193}
_AUTH_CODES = {-1002, -1022, -1107, -2014, -2015}
_PERMISSION_CODES = {-1005, -1023, -1204}
_SYMBOL_CODES = {-1121, -1151, -1157, -2016, -1031}
_PRECISION_CODES = {
    -1013, -1111, -1132, -1133, -1134, -1135, -1136, -1137, -1138, -1140, -1148, -1156,
    -1195, -1196, -1197, -1198, -1199, -1200, -1201, -1202, -1203, -1206,
}
_BALANCE_CODES = {-1131}
_UNKNOWN_OUTCOME_CODES = {-1000, -1001, -1006, -1007, -1016, -1146}
_NOT_OPEN_ON_CANCEL = {-2013, -2011, -1139, -1142, -1143}
_CANCEL_UNCERTAIN = {-1147, -1150, -1144}


def map_error(
    code: int | None,
    msg: str,
    *,
    http_status: int | None = None,
    context: str = "read",
    client_order_id: str | None = None,
    retry_after_s: float | None = None,
) -> ExchangeError:
    """Translate a Toobit ``{code, msg}`` into the neutral hierarchy."""

    text = f"toobit error {code}: {msg}" if code is not None else f"toobit HTTP {http_status}: {msg}"
    kw: dict[str, Any] = {"http_status": http_status, "code": code}
    if code in _RATE_LIMIT_CODES or http_status == 429:
        return ExchangeRateLimitError(text, retry_after_s=retry_after_s, **kw)
    if http_status in (403, 418):
        return ExchangeWafError(text, retry_after_s=retry_after_s, **kw)
    if code == -1021:
        return ExchangeTimestampError(text, **kw)
    if code in _AUTH_CODES:
        return ExchangeAuthError(text, **kw)
    if code in _PERMISSION_CODES:
        return ExchangePermissionError(text, **kw)
    if code == -1141:
        return ExchangeDuplicateOrder(text, client_order_id=client_order_id, **kw)
    if code in _UNKNOWN_OUTCOME_CODES:
        return ExchangeServerError(text, **kw)
    if context == "cancel":
        if code in _NOT_OPEN_ON_CANCEL:
            return ExchangeOrderNotFound(text, **kw)
        if code in _CANCEL_UNCERTAIN:
            return ExchangeServerError(text, **kw)
        if code == -1145:
            return ExchangeOrderRejected(text, **kw)
    if code in (-2013, -2011, -1143):
        if context == "create":
            return ExchangeOrderStateUncertain(text, **kw)
        return ExchangeOrderNotFound(text, **kw)
    if code in _SYMBOL_CODES:
        return ExchangeSymbolError(text, **kw)
    if code in _PRECISION_CODES:
        return ExchangePrecisionError(text, **kw)
    if code in _BALANCE_CODES:
        return ExchangeInsufficientBalance(text, **kw)
    if code == -2010:
        if "balance" in msg.lower():
            return ExchangeInsufficientBalance(text, **kw)
        return ExchangeOrderRejected(text, **kw)
    if code in (-1149, -1194, -1158, -1014, -1020, -1145, -1139, -1142):
        return ExchangeOrderRejected(text, **kw)
    if http_status is not None and http_status >= 500:
        return ExchangeServerError(text, **kw)
    if context == "create" and code is not None and -1199 <= code <= -1100:
        # Parameter errors (-11xx) are definitive pre-acceptance rejections.
        return ExchangeOrderRejected(text, **kw)
    if code is not None and -1199 <= code <= -1100:
        return ExchangeConfigError(text, **kw)
    return ExchangeUnexpectedResponse(text, **kw)


def parse_order(raw: dict[str, Any], *, symbol: str | None = None) -> OrderInfo:
    if not isinstance(raw, dict):
        raise ExchangeUnexpectedResponse("toobit order payload is not an object")
    order_id = raw.get("orderId")
    cum_quote = _dec(raw.get("cumulativeQuoteQty"))
    if cum_quote is None or cum_quote < 0:
        # Docs: "for some historical orders cumulativeQuoteQty will be < 0".
        cum_quote = Decimal("0")
    return OrderInfo(
        symbol=str(raw.get("symbol") or symbol or "").upper(),
        order_id=str(order_id) if order_id not in (None, "") else None,
        client_order_id=(str(raw["clientOrderId"]) if raw.get("clientOrderId") not in (None, "") else None),
        side=str(raw.get("side") or "").upper(),
        order_type=str(raw.get("type") or "").upper(),
        status=normalize_status(raw.get("status")),
        price=_dec(raw.get("price")),
        orig_qty=_dec(raw.get("origQty")),
        executed_qty=_dec(raw.get("executedQty")) or Decimal("0"),
        cumulative_quote_qty=cum_quote,
        time_in_force=(str(raw["timeInForce"]) if raw.get("timeInForce") else None),
        stop_price=_dec(raw.get("stopPrice")) or None,
        time_ms=_int(raw.get("time") or raw.get("transactTime")),
        update_time_ms=_int(raw.get("updateTime")),
        raw=dict(raw),
    )


def parse_fill(raw: dict[str, Any]) -> Fill:
    if not isinstance(raw, dict):
        raise ExchangeUnexpectedResponse("toobit trade payload is not an object")
    price = _dec(raw.get("price"))
    qty = _dec(raw.get("qty"))
    if price is None or qty is None or raw.get("orderId") in (None, ""):
        raise ExchangeUnexpectedResponse("toobit trade is missing price/qty/orderId")
    commission = _dec(raw.get("commission"))
    asset = raw.get("commissionAsset")
    if commission is None:
        fee = raw.get("fee") if isinstance(raw.get("fee"), dict) else {}
        commission = _dec(raw.get("feeAmount")) or _dec(fee.get("fee")) or Decimal("0")
        asset = asset or raw.get("feeCoinId") or fee.get("feeCoinId")
    is_buyer = raw.get("isBuyer")
    if not isinstance(is_buyer, bool):
        raise ExchangeUnexpectedResponse("toobit trade is missing isBuyer")
    return Fill(
        symbol=str(raw.get("symbol") or "").upper(),
        order_id=str(raw["orderId"]),
        trade_id=str(raw["id"]) if raw.get("id") not in (None, "") else None,
        side="BUY" if is_buyer else "SELL",
        price=price,
        qty=qty,
        quote_qty=price * qty,
        commission=commission,
        commission_asset=str(asset).upper() if asset else None,
        is_maker=raw.get("isMaker") if isinstance(raw.get("isMaker"), bool) else None,
        time_ms=_int(raw.get("time")),
        raw=dict(raw),
    )


def parse_symbol_filters(entry: dict[str, Any]) -> SymbolFilters:
    filters = {str(f.get("filterType")): f for f in entry.get("filters") or [] if isinstance(f, dict)}
    price_f = filters.get("PRICE_FILTER", {})
    lot_f = filters.get("LOT_SIZE", {})
    notional_f = filters.get("MIN_NOTIONAL", {})
    amount_f = filters.get("TRADE_AMOUNT", {})
    tick = _dec(price_f.get("tickSize")) or _dec(entry.get("quotePrecision"))
    step = _dec(lot_f.get("stepSize")) or _dec(entry.get("baseAssetPrecision"))
    symbol = str(entry.get("symbol") or "").upper()
    if tick is None or step is None or tick <= 0 or step <= 0:
        raise ExchangeSymbolError(f"{symbol}: exchangeInfo has no usable tickSize/stepSize")
    min_notional = _dec(notional_f.get("minNotional"))
    min_amount = _dec(amount_f.get("minAmount"))
    # Conservative: a LIMIT order must satisfy both MIN_NOTIONAL and the
    # TRADE_AMOUNT minimum (-1140 "transaction amount lower than the minimum").
    effective_min = max((v for v in (min_notional, min_amount) if v is not None), default=None)
    return SymbolFilters(
        symbol=symbol,
        base_asset=str(entry.get("baseAsset") or "").upper(),
        quote_asset=str(entry.get("quoteAsset") or "").upper(),
        tradable=str(entry.get("status") or "").upper() == "TRADING",
        tick_size=tick,
        step_size=step,
        min_qty=_dec(lot_f.get("minQty")) or Decimal("0"),
        max_qty=_dec(lot_f.get("maxQty")),
        min_notional=effective_min,
        min_amount=min_amount,
        max_amount=_dec(amount_f.get("maxAmount")),
        raw=dict(entry),
    )


# --------------------------------------------------------------------- adapter


class ToobitSpotAdapter(ExchangeAdapter):
    """Toobit Spot adapter; see the module docstring for the safety contract."""

    name = "toobit"
    supports_oco = False
    supports_attached_protection = False
    supports_fill_stream = True  # via ToobitUserDataStream; polling stays authoritative
    ENDPOINT_LABELS = {
        "place_order": "POST /api/v1/spot/order",
        "place_batch": "POST /api/v1/spot/batchOrders",
        "test_order": "POST /api/v1/spot/orderTest",
        "cancel_order": "DELETE /api/v1/spot/order",
        "query_order": "GET /api/v1/spot/order",
        "query_trade_order": "GET /api/v1/spot/order",
        "query_open_orders": "GET /api/v1/spot/openOrders",
        "query_all_orders": "GET /api/v1/spot/tradeOrders",
        "query_my_trades": "GET /api/v1/account/trades",
        "account": "GET /api/v1/account",
        "place_oco": "toobit:unsupported(no spot OCO)",
    }
    supports_order_test = True
    max_batch_orders = MAX_BATCH_ORDERS
    retries_timestamp_reads = True

    def __init__(
        self,
        api_key: str | None,
        api_secret: str | None,
        *,
        base_url: str = DEFAULT_TOOBIT_BASE_URL,
        recv_window_ms: int = 5000,
        timeout_s: float = 10.0,
        transport: Transport | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        live_writes_enabled: bool = False,
        exchange_info_ttl_s: float = 300.0,
        clock_resync_s: float = 600.0,
        max_read_retries: int = 2,
        max_rate_limit_wait_s: float = 5.0,
    ) -> None:
        super().__init__()
        if not base_url.startswith("https://"):
            raise ExchangeConfigError("toobit base_url must be https://")
        if not 0 < int(recv_window_ms) <= MAX_RECV_WINDOW_MS:
            raise ExchangeConfigError("toobit recvWindow must be in (0, 60000] ms")
        self._api_key = api_key or None
        self._api_secret = api_secret or None
        self.base_url = base_url.rstrip("/")
        self.recv_window_ms = int(recv_window_ms)
        self.timeout_s = float(timeout_s)
        self._transport: Transport = transport or UrllibTransport()
        self._clock = clock
        self._sleep = sleep
        self.live_writes_enabled = bool(live_writes_enabled)
        self._info_ttl_s = float(exchange_info_ttl_s)
        self._clock_resync_s = float(clock_resync_s)
        self._max_read_retries = int(max_read_retries)
        self._max_rate_limit_wait_s = float(max_rate_limit_wait_s)
        self._lock = threading.Lock()
        self._info: dict[str, SymbolFilters] = {}
        self._info_at: float | None = None
        self._offset_ms = 0
        self._offset_at: float | None = None
        self._cooldown_until = 0.0
        self._consecutive_429 = 0
        self._fill_callbacks: list[FillCallback] = []

    # ------------------------------------------------------------ repr/safety

    def __repr__(self) -> str:  # never leak credentials
        return f"ToobitSpotAdapter(base_url={self.base_url!r}, live_writes_enabled={self.live_writes_enabled})"

    @property
    def has_credentials(self) -> bool:
        return bool(self._api_key and self._api_secret)

    def _require_credentials(self) -> None:
        if not self.has_credentials:
            raise ExchangeConfigError("Toobit API key/secret are not configured (TOOBIT_API_KEY / TOOBIT_API_SECRET)")

    def _guard_write(self, what: str) -> None:
        if not self.live_writes_enabled:
            raise AccidentalOrderRiskError(
                f"live Toobit write blocked ({what}): live writes are disabled (dry-run); no request was sent"
            )

    # ------------------------------------------------------------------ clock

    def server_time_ms(self) -> int:
        payload = self._public("GET", "/api/v1/time")
        value = _int(payload.get("serverTime")) if isinstance(payload, dict) else None
        if value is None:
            raise ExchangeUnexpectedResponse("toobit /api/v1/time has no serverTime")
        return value

    def sync_clock(self) -> int:
        before = self._clock()
        server = self.server_time_ms()
        after = self._clock()
        local_mid_ms = int(((before + after) / 2) * 1000)
        with self._lock:
            self._offset_ms = server - local_mid_ms
            self._offset_at = after
        return self._offset_ms

    def _timestamp_ms(self, *, for_write: bool) -> int:
        now = self._clock()
        stale = self._offset_at is None or now - self._offset_at > self._clock_resync_s
        if stale:
            try:
                self.sync_clock()
            except ExchangeError as exc:
                if for_write:
                    # No request has left the process: a safe local rejection.
                    raise ExchangeClockUnavailable(
                        f"toobit server time unavailable before a signed write ({exc.__class__.__name__})"
                    ) from None
                log.warning("toobit clock sync failed (%s); using local clock", exc.__class__.__name__)
        return int(self._clock() * 1000) + self._offset_ms

    # -------------------------------------------------------------- transport

    def _wait_for_cooldown(self, *, write: bool) -> None:
        remaining = self._cooldown_until - self._clock()
        if remaining <= 0:
            return
        if write or remaining > self._max_rate_limit_wait_s:
            raise ExchangeRateLimitError(
                f"toobit rate-limit cooldown active for {remaining:.1f}s; request not sent",
                retry_after_s=remaining,
            )
        self._sleep(remaining)

    def _note_rate_limit(self, headers: dict[str, str]) -> float:
        self._consecutive_429 += 1
        now = self._clock()
        wait: float | None = None
        raw = headers.get(RATE_LIMIT_RESET_HEADER.lower())
        if raw:
            try:
                value = float(raw)
            except ValueError:
                value = 0.0
            if value > 1e12:  # epoch milliseconds
                wait = value / 1000.0 - now
            elif value > 1e9:  # epoch seconds
                wait = value - now
            elif value > 0:  # relative seconds
                wait = value
        if wait is None or wait <= 0:
            wait = min(60.0, 1.0 * (2 ** (self._consecutive_429 - 1)))
        self._cooldown_until = max(self._cooldown_until, now + wait)
        return wait

    def _send(
        self,
        method: str,
        path: str,
        *,
        query: str = "",
        body: bytes | None = None,
        content_type: str | None = None,
        signed: bool,
        write: bool,
    ) -> HttpResponse:
        self._wait_for_cooldown(write=write)
        url = f"{self.base_url}{path}" + (f"?{query}" if query else "")
        headers = {"Accept": "application/json", "User-Agent": "tg-signal-ingest/toobit"}
        if signed:
            headers[API_KEY_HEADER] = str(self._api_key)
        if content_type:
            headers["Content-Type"] = content_type
        try:
            resp = self._transport.request(method, url, headers=headers, body=body, timeout_s=self.timeout_s)
        except TransportTimeout:
            raise ExchangeNetworkError(f"toobit {method} {path}: timeout; outcome unknown") from None
        except TransportConnectError as exc:
            raise ExchangeNetworkError(f"toobit {method} {path}: connection failed ({exc})") from None
        log.debug("toobit %s %s -> HTTP %s", method, path, resp.status)
        return resp

    def _decode(self, resp: HttpResponse, *, method: str, path: str, context: str,
                client_order_id: str | None = None) -> Any:
        payload: Any = None
        if resp.body:
            try:
                payload = json.loads(resp.body.decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                payload = None
        code = _int(payload.get("code")) if isinstance(payload, dict) and "code" in payload else None
        msg = str(payload.get("msg") or "") if isinstance(payload, dict) else ""
        if resp.status == 429 or code in _RATE_LIMIT_CODES:
            wait = self._note_rate_limit(resp.headers)
            raise map_error(code, msg or "rate limited", http_status=resp.status, context=context,
                            retry_after_s=wait)
        if resp.status in (403, 418):
            wait = self._note_rate_limit(resp.headers)
            raise map_error(code, msg or "forbidden / banned", http_status=resp.status, context=context,
                            retry_after_s=wait)
        if resp.status >= 500:
            raise map_error(code, msg or f"{method} {path} server error", http_status=resp.status, context=context)
        if code not in (None, 0, 200):
            raise map_error(code, msg, http_status=resp.status, context=context, client_order_id=client_order_id)
        if resp.status >= 400:
            raise map_error(code, msg or f"{method} {path} HTTP {resp.status}", http_status=resp.status,
                            context=context, client_order_id=client_order_id)
        if payload is None:
            raise ExchangeUnexpectedResponse(f"toobit {method} {path}: response is not JSON")
        self._consecutive_429 = 0
        return payload

    def _public(self, method: str, path: str, params: dict[str, Any] | None = None) -> Any:
        query = urllib.parse.urlencode({k: v for k, v in (params or {}).items() if v is not None})
        attempts = 0
        while True:
            try:
                resp = self._send(method, path, query=query, signed=False, write=False)
                return self._decode(resp, method=method, path=path, context="read")
            except ExchangeRateLimitError as exc:
                attempts += 1
                if attempts > self._max_read_retries or (exc.retry_after_s or 0) > self._max_rate_limit_wait_s:
                    raise
                self._sleep(max(0.0, self._cooldown_until - self._clock()))

    def _signed(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        context: str = "read",
        write: bool = False,
        json_body: Any = None,
        client_order_id: str | None = None,
    ) -> Any:
        self._require_credentials()
        attempts = 0
        timestamp_retried = False
        while True:
            ordered: dict[str, Any] = {k: v for k, v in (params or {}).items() if v is not None}
            ordered["recvWindow"] = self.recv_window_ms
            ordered["timestamp"] = self._timestamp_ms(for_write=write)
            encoded = urllib.parse.urlencode(ordered)
            signature = sign_payload(str(self._api_secret), encoded)
            signed_str = f"{encoded}&signature={signature}"
            try:
                if json_body is not None:
                    resp = self._send(method, path, query=signed_str,
                                      body=json.dumps(json_body, separators=(",", ":")).encode("utf-8"),
                                      content_type="application/json", signed=True, write=write)
                elif method == "POST":
                    resp = self._send(method, path, body=signed_str.encode("utf-8"),
                                      content_type="application/x-www-form-urlencoded", signed=True, write=write)
                else:
                    resp = self._send(method, path, query=signed_str, signed=True, write=write)
                return self._decode(resp, method=method, path=path, context=context,
                                    client_order_id=client_order_id)
            except ExchangeTimestampError:
                # -1021 is a definitive pre-acceptance rejection: resync once.
                with self._lock:
                    self._offset_at = None
                if write or timestamp_retried:
                    raise
                timestamp_retried = True
            except ExchangeRateLimitError as exc:
                if write:
                    raise
                attempts += 1
                if attempts > self._max_read_retries or (exc.retry_after_s or 0) > self._max_rate_limit_wait_s:
                    raise
                self._sleep(max(0.0, self._cooldown_until - self._clock()))

    # -------------------------------------------------------- market data

    def get_price(self, symbol: str) -> Decimal:
        wanted = symbol.strip().upper()
        payload = self._public("GET", "/quote/v1/ticker/price", {"symbol": wanted})
        rows = payload if isinstance(payload, list) else [payload]
        for row in rows:
            if isinstance(row, dict) and str(row.get("s") or row.get("symbol") or "").upper() == wanted:
                price = _dec(row.get("p") if row.get("p") is not None else row.get("price"))
                if price is not None and price > 0:
                    return price
        raise ExchangeUnexpectedResponse(f"toobit ticker has no positive price for {wanted}")

    def get_prices(self) -> dict[str, Decimal]:
        payload = self._public("GET", "/quote/v1/ticker/price")
        if not isinstance(payload, list):
            raise ExchangeUnexpectedResponse("toobit ticker list is not an array")
        out: dict[str, Decimal] = {}
        for row in payload:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("s") or "").upper()
            price = _dec(row.get("p"))
            if sym and price is not None and price > 0:
                out[sym] = price
        return out

    def _load_exchange_info(self, *, force: bool = False) -> dict[str, SymbolFilters]:
        now = self._clock()
        with self._lock:
            fresh = self._info_at is not None and now - self._info_at <= self._info_ttl_s
            if fresh and not force:
                return self._info
        payload = self._public("GET", "/api/v1/exchangeInfo")
        symbols = payload.get("symbols") if isinstance(payload, dict) else None
        if not isinstance(symbols, list):
            raise ExchangeUnexpectedResponse("toobit exchangeInfo has no symbols list")
        parsed: dict[str, SymbolFilters] = {}
        for entry in symbols:
            if not isinstance(entry, dict) or not entry.get("symbol"):
                continue
            try:
                f = parse_symbol_filters(entry)
            except ExchangeError:
                continue
            parsed[f.symbol] = f
        with self._lock:
            self._info = parsed
            self._info_at = now
        return parsed

    def get_symbol_filters(self, symbol: str) -> SymbolFilters:
        wanted = symbol.strip().upper()
        info = self._load_exchange_info()
        if wanted not in info:
            info = self._load_exchange_info(force=True)
        if wanted not in info:
            raise ExchangeSymbolError(f"{wanted} is not listed on Toobit spot")
        return info[wanted]

    # ------------------------------------------------------------- orders

    @staticmethod
    def _order_params(
        *, symbol: str, side: str, order_type: str, quantity: Decimal | None, price: Decimal | None,
        client_order_id: str | None, time_in_force: str | None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "symbol": symbol.strip().upper(),
            "side": side.upper(),
            "type": order_type.upper(),
        }
        if time_in_force and order_type.upper() == "LIMIT":
            params["timeInForce"] = time_in_force
        if quantity is not None:
            params["quantity"] = fmt_decimal(quantity)
        if price is not None:
            params["price"] = fmt_decimal(price)
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        return params

    @staticmethod
    def _check_client_id(client_order_id: str) -> None:
        if not client_order_id or len(client_order_id) > 32 or not client_order_id.isascii():
            raise ValueError("client_order_id must be 1..32 ASCII characters")

    def _create(self, params: dict[str, Any], *, symbol: str, client_order_id: str) -> OrderInfo:
        try:
            raw = self._signed("POST", "/api/v1/spot/order", params, context="create", write=True,
                               client_order_id=client_order_id)
        except (ExchangeNetworkError, ExchangeServerError, ExchangeDuplicateOrder,
                ExchangeOrderStateUncertain) as exc:
            return self._resolve_uncertain_create(symbol, client_order_id, exc)
        return parse_order(raw, symbol=symbol)

    def _resolve_uncertain_create(self, symbol: str, client_order_id: str, exc: ExchangeError) -> OrderInfo:
        """Unknown create outcome: query by client id first; never resend."""

        log.warning(
            "toobit create outcome unknown for %s (%s); querying by client order id",
            client_order_id, exc.__class__.__name__,
        )
        try:
            order = self.get_order(symbol=symbol, client_order_id=client_order_id)
        except ExchangeOrderNotFound:
            raise ExchangeOrderStateUncertain(
                f"toobit create outcome unknown ({exc.__class__.__name__}) and order {client_order_id} "
                "is not visible yet; reconcile read-only, never resend",
                code=exc.code,
                http_status=exc.http_status,
            ) from exc
        except ExchangeError:
            raise exc from None
        log.info("toobit uncertain create resolved: %s exists (%s)", client_order_id, order.status)
        return order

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
        self._check_client_id(client_order_id)
        self._guard_write("place_limit")
        params = self._order_params(symbol=symbol, side=side, order_type="LIMIT", quantity=quantity, price=price,
                                    client_order_id=client_order_id, time_in_force=time_in_force)
        return self._create(params, symbol=symbol, client_order_id=client_order_id)

    def place_market(
        self,
        *,
        symbol: str,
        side: str,
        client_order_id: str,
        quantity: Decimal | None = None,
        quote_amount: Decimal | None = None,
    ) -> OrderInfo:
        self._check_client_id(client_order_id)
        side_u = side.upper()
        # Toobit: MARKET BUY ``quantity`` is the QUOTE amount; MARKET SELL is base.
        if side_u == "BUY":
            if quote_amount is None or quantity is not None:
                raise ValueError("Toobit MARKET BUY is sized by quote_amount only")
            size = quote_amount
        elif side_u == "SELL":
            if quantity is None or quote_amount is not None:
                raise ValueError("Toobit MARKET SELL is sized by base quantity only")
            size = quantity
        else:
            raise ValueError(f"unsupported side {side!r}")
        self._guard_write("place_market")
        params = self._order_params(symbol=symbol, side=side_u, order_type="MARKET", quantity=size, price=None,
                                    client_order_id=client_order_id, time_in_force=None)
        return self._create(params, symbol=symbol, client_order_id=client_order_id)

    def place_batch_limits(self, orders: Sequence[LimitOrderRequest]) -> list[BatchItemResult]:
        if not orders:
            return []
        if len(orders) > self.max_batch_orders:
            raise ValueError(f"toobit batchOrders accepts at most {self.max_batch_orders} orders")
        symbols = {o.symbol.strip().upper() for o in orders}
        if len(symbols) != 1:
            raise ValueError("toobit batchOrders requires one symbol per batch")
        for o in orders:
            self._check_client_id(o.client_order_id)
        if len({o.client_order_id for o in orders}) != len(orders):
            raise ValueError("duplicate client_order_id inside one batch")
        self._guard_write("place_batch_limits")
        symbol = symbols.pop()
        body = [
            {
                "newClientOrderId": o.client_order_id,
                "symbol": symbol,
                "side": o.side.upper(),
                "type": "LIMIT",
                "timeInForce": o.time_in_force,
                "price": fmt_decimal(o.price),
                "quantity": fmt_decimal(o.quantity),
            }
            for o in orders
        ]
        try:
            payload = self._signed("POST", "/api/v1/spot/batchOrders", {}, context="create", write=True,
                                   json_body=body)
        except ExchangeAuthError as exc:
            if exc.code != -1022:
                raise
            # Signature rejected: provably nothing was placed.  The JSON-body
            # signing scheme is only documented by example, so fall back.
            log.warning("toobit batchOrders signature rejected; falling back to sequential orders")
            return [self._single_from_batch(o) for o in orders]
        except (ExchangeNetworkError, ExchangeServerError) as exc:
            return [self._resolve_batch_item(o, exc) for o in orders]
        results = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(results, list) or len(results) != len(orders):
            # Malformed response after the write: resolve every item read-only.
            err = ExchangeUnexpectedResponse("toobit batchOrders result does not match request")
            return [self._resolve_batch_item(o, err) for o in orders]
        out: list[BatchItemResult] = []
        for req, item in zip(orders, results, strict=True):
            code = _int(item.get("code")) if isinstance(item, dict) else None
            if isinstance(item, dict) and code in (0, None) and isinstance(item.get("order"), dict):
                out.append(BatchItemResult(request=req, order=parse_order(item["order"], symbol=symbol)))
                continue
            msg = str(item.get("msg") or "") if isinstance(item, dict) else "malformed batch item"
            err = map_error(code, msg, context="create", client_order_id=req.client_order_id)
            if isinstance(err, (ExchangeDuplicateOrder, ExchangeServerError, ExchangeOrderStateUncertain,
                                ExchangeUnexpectedResponse)):
                out.append(self._resolve_batch_item(req, err))
            else:
                out.append(BatchItemResult(request=req, error=err))
        return out

    def _single_from_batch(self, req: LimitOrderRequest) -> BatchItemResult:
        try:
            return BatchItemResult(request=req, order=self.place_limit(
                symbol=req.symbol, side=req.side, quantity=req.quantity, price=req.price,
                client_order_id=req.client_order_id, time_in_force=req.time_in_force,
            ))
        except ExchangeError as exc:
            return BatchItemResult(request=req, error=exc)

    def _resolve_batch_item(self, req: LimitOrderRequest, exc: ExchangeError) -> BatchItemResult:
        try:
            order = self._resolve_uncertain_create(req.symbol, req.client_order_id, exc)
        except ExchangeError as err:
            return BatchItemResult(request=req, error=err)
        return BatchItemResult(request=req, order=order)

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
        """``POST /api/v1/spot/orderTest``: validates (incl. signature) but never matches."""

        kind = order_type.upper()
        size = quote_amount if (kind == "MARKET" and side.upper() == "BUY") else quantity
        params = self._order_params(symbol=symbol, side=side, order_type=kind, quantity=size, price=price,
                                    client_order_id=None, time_in_force="GTC" if kind == "LIMIT" else None)
        self._signed("POST", "/api/v1/spot/orderTest", params, context="create", write=False)

    # ------------------------------------------------------------- cancel

    def cancel(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderInfo:
        if not order_id and not client_order_id:
            raise ValueError("cancel requires order_id or client_order_id")
        self._guard_write("cancel")
        params: dict[str, Any] = {"orderId": order_id} if order_id else {"clientOrderId": client_order_id}
        raw = self._signed("DELETE", "/api/v1/spot/order", params, context="cancel", write=True)
        return parse_order(raw, symbol=symbol)

    def cancel_many(self, *, symbol: str, order_ids: Sequence[str]) -> dict[str, ExchangeError]:
        """Cancel by exchange ids; returns ``{order_id: error}`` for the failures only.

        The top-level ``code`` is always 0; per-item failures come back in
        ``result``.  An empty result means every cancel was accepted.
        """

        ids = [str(i) for i in order_ids if i]
        if not ids:
            return {}
        self._guard_write("cancel_many")
        failures: dict[str, ExchangeError] = {}
        for start in range(0, len(ids), MAX_CANCEL_BY_IDS):
            chunk = ids[start : start + MAX_CANCEL_BY_IDS]
            payload = self._signed("DELETE", "/api/v1/spot/cancelOrderByIds", {"ids": ",".join(chunk)},
                                   context="cancel", write=True)
            for item in (payload.get("result") if isinstance(payload, dict) else None) or []:
                if not isinstance(item, dict) or not item.get("orderId"):
                    continue
                code = _int(item.get("code"))
                failures[str(item["orderId"])] = map_error(code, str(item.get("msg") or "cancel failed"),
                                                           context="cancel")
        return failures

    def cancel_all_open(self, symbol: str) -> None:
        """``DELETE /api/v1/spot/openOrders`` for exactly one symbol (never account-wide)."""

        wanted = symbol.strip().upper()
        if not wanted:
            raise ValueError("cancel_all_open requires a symbol (account-wide cancel is refused)")
        self._guard_write("cancel_all_open")
        payload = self._signed("DELETE", "/api/v1/spot/openOrders", {"symbol": wanted}, context="cancel", write=True)
        if isinstance(payload, dict) and payload.get("success") is False:
            raise ExchangeServerError(f"toobit cancel-all for {wanted} reported success=false")

    # -------------------------------------------------------------- reads

    def get_order(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderInfo:
        if not order_id and not client_order_id:
            raise ValueError("get_order requires order_id or client_order_id")
        params: dict[str, Any] = {"orderId": order_id} if order_id else {"origClientOrderId": client_order_id}
        raw = self._signed("GET", "/api/v1/spot/order", params, context="query")
        if not isinstance(raw, dict) or not raw.get("orderId"):
            raise ExchangeOrderNotFound("toobit order query returned no order", code=-2013)
        return parse_order(raw, symbol=symbol)

    def get_open_orders(self, symbol: str | None = None) -> list[OrderInfo]:
        params: dict[str, Any] = {"limit": 1000}
        if symbol:
            params["symbol"] = symbol.strip().upper()
        payload = self._signed("GET", "/api/v1/spot/openOrders", params)
        if not isinstance(payload, list):
            raise ExchangeUnexpectedResponse("toobit openOrders is not an array")
        return [parse_order(row) for row in payload]

    def get_order_history(
        self,
        *,
        symbol: str,
        limit: int = 500,
        start_time_ms: int | None = None,
        end_time_ms: int | None = None,
    ) -> list[OrderInfo]:
        params: dict[str, Any] = {
            "symbol": symbol.strip().upper(),
            "startTime": start_time_ms,
            "endTime": end_time_ms,
            "limit": max(1, min(int(limit), 1000)),
        }
        payload = self._signed("GET", "/api/v1/spot/tradeOrders", params)
        if not isinstance(payload, list):
            raise ExchangeUnexpectedResponse("toobit tradeOrders is not an array")
        return [parse_order(row) for row in payload]

    def get_balances(self) -> list[Balance]:
        payload = self._signed("GET", "/api/v1/account")
        rows = payload.get("balances") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            raise ExchangeUnexpectedResponse("toobit account has no balances list")
        out: list[Balance] = []
        seen: set[str] = set()
        for row in rows:
            if not isinstance(row, dict):
                continue
            asset = str(row.get("asset") or row.get("coin") or "").upper()
            free = _dec(row.get("free"))
            locked = _dec(row.get("locked")) or Decimal("0")
            if not asset or free is None:
                raise ExchangeUnexpectedResponse("toobit balance row is missing asset/free")
            if asset in seen:
                raise ExchangeUnexpectedResponse(f"toobit balances contain duplicate asset {asset}")
            seen.add(asset)
            out.append(Balance(asset=asset, free=free, locked=locked))
        return out

    def get_trades(self, *, symbol: str, order_id: str | None = None, limit: int = 1000) -> list[Fill]:
        # Toobit has no orderId filter on account/trades: fetch by symbol and
        # filter locally.  ``limit`` bounds the window (newest first).
        params = {"symbol": symbol.strip().upper(), "limit": max(1, min(int(limit), 1000))}
        payload = self._signed("GET", "/api/v1/account/trades", params)
        if not isinstance(payload, list):
            raise ExchangeUnexpectedResponse("toobit account/trades is not an array")
        fills = [parse_fill(row) for row in payload]
        if order_id:
            fills = [f for f in fills if f.order_id == str(order_id)]
        return fills

    # ----------------------------------------------------------- streams

    def create_listen_key(self) -> str:
        """``POST /api/v1/userDataStream`` → listenKey (valid 60 min)."""

        payload = self._signed("POST", "/api/v1/userDataStream")
        key = payload.get("listenKey") if isinstance(payload, dict) else None
        if not key:
            raise ExchangeUnexpectedResponse("toobit userDataStream returned no listenKey")
        return str(key)

    def keepalive_listen_key(self, listen_key: str) -> None:
        """``PUT /api/v1/userDataStream`` (docs: extend ~every 30 min)."""

        self._signed("PUT", "/api/v1/userDataStream", {"listenKey": listen_key})

    def close_listen_key(self, listen_key: str) -> None:
        self._signed("DELETE", "/api/v1/userDataStream", {"listenKey": listen_key})

    def subscribe_fills(self, callback: FillCallback) -> Callable[[], None]:
        """Register a fill callback fed by :class:`ToobitUserDataStream`.

        The stream is an accelerator only; REST polling/reconcile remains
        authoritative (the docs say user feeds are not guaranteed when busy).
        """

        with self._lock:
            self._fill_callbacks.append(callback)

        def _unsubscribe() -> None:
            with self._lock:
                if callback in self._fill_callbacks:
                    self._fill_callbacks.remove(callback)

        return _unsubscribe

    def emit_fill(self, fill: Fill) -> None:
        with self._lock:
            callbacks = list(self._fill_callbacks)
        for cb in callbacks:
            try:
                cb(fill)
            except Exception as exc:  # noqa: BLE001 - one bad consumer must not stop the stream
                log.error("fill callback failed (%s)", exc.__class__.__name__)
